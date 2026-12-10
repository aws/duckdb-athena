// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <chrono>
#include <filesystem>
#include <fstream>
#include <thread>

#include "aws/athena_client.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/main/relation.hpp"
#include "duckdb/parser/parser.hpp"
#include "engine/catalog.hpp"
#include "mock_athena.hpp"

using namespace fedtest;
using duckdb::Identifier;
using std::string;

namespace {

const char ORDERS[] = "SELECT count(*) FROM ath.sales.orders";
const char RETURNS[] = "SELECT id FROM ath.sales.returns";
const char QUALIFIED_COLUMN_DECLINE[] =
    "Athena query: pushdown declined on ath: a column reference beginning with the catalog name; use a distinct table "
    "alias to preserve STRUCT field binding";

struct LoadedSales {
  explicit LoadedSales(const std::function<void(MockAthena &)> &prepare = nullptr) : athena(t) {
    AddOrders(athena);
    if (prepare) {
      prepare(athena);
    }
    FastPolling(t);
    t.Query("SET catalog_error_max_schemas = 0");
    t.Query("CALL enable_logging('athena')");
    AttachAthena(t);
    CheckEq(t.Scalar(ORDERS), "3", "the sales listing is loaded by a read");
  }
  void Appears(const string &name, const string &fill = "SELECT 9::BIGINT AS id") {
    athena.AddTable("sales", Table(name, {{"id", "bigint"}}), fill);
  }
  string Fetches() { return fedtest::Fetches(athena); }
  string Reads() { return ReadsOf(athena); }
  FedTestDB t;
  MockAthena athena;
};

struct WritableSales : WritableWorkGroup {
  explicit WritableSales(const string &options = "", const std::function<void(MockAthena &)> &prepare = nullptr)
      : WritableWorkGroup("duckdb_csv", options, prepare) {
    t.Query("SET catalog_error_max_schemas = 0");
    CheckEq(t.Scalar(ORDERS), "3", "the sales listing is loaded by a read");
    athena.AddTable("sales", Table("refunds", {{"id", "bigint"}}), "SELECT 9::BIGINT AS id");
  }
  void Ddl() {
    ExpectUpdateCountStatement(athena, "", "", ".csv", DUCKDB_COUNT_HEADER_ONLY_RESULTS);
    athena.csv_body = "\"Count\"\n";
    athena.rewrite_stream = [this](const string &, const string &) {
      return athena.StoreIpc("SELECT 0::BIGINT AS Count WHERE false");
    };
  }
  string Fetches() { return fedtest::Fetches(athena); }
  string Reads() { return ReadsOf(athena); }
};

FED_TEST(TableLifecycleDdlRefreshKeepsLateTableDiscovery) {
  for (const bool managed : {false, true}) {
    for (const bool lazy : {false, true}) {
      for (const bool single : {false, true}) {
        const string label =
            string(managed ? "managed" : "bucket") + (lazy ? ", lazy" : ", listed") + (single ? ", single" : ", full");
        AttachedWorkGroup f(managed, {string("SET athena_lazy_schema_listing = ") + (lazy ? "true" : "false"),
                                      string("SET athena_single_table_lookup = ") + (single ? "true" : "false"),
                                      "SET catalog_error_max_schemas = 0"});
        f.athena.accept_writes = true;
        CheckEq(f.t.Scalar(ORDERS), "3", label + ": the initial table is readable");
        f.t.Query("CREATE TABLE IF NOT EXISTS ath.sales.orders (id BIGINT)");
        CheckEq(f.t.Scalar(ORDERS), "3", label + ": the refreshed schema is loaded");
        f.athena.AddTable("sales", Table("returns", {{"id", "bigint"}}), "SELECT 9::BIGINT AS id");
        for (idx_t attempt = 0; attempt < 2; attempt++) {
          auto result = f.t.con.Query(RETURNS);
          Check(!result->HasError(), label + ": a table created after the refresh is found: " + result->GetError());
          if (!result->HasError()) {
            CheckEq(Joined(RenderRows(*result)), "9", label + ": the new table returns its value");
          }
        }
      }
    }
  }
}

FED_TEST(TableLifecycleCorrectedRefusedMetadataIsReadOnTheNextQuery) {
  for (const bool managed : {false, true}) {
    AttachedWorkGroup f(
        managed,
        {"SET athena_lazy_schema_listing = true", "SET athena_single_table_lookup = true",
         "SET catalog_error_max_schemas = 0"},
        "athena://us-east-1", "", [](MockAthena &athena) {
          athena.AddTable("sales", Table("broken", {{"id", "bigint"}, {"ID", "bigint"}}), "SELECT 9::BIGINT AS id");
        });
    f.t.Query("SHOW TABLES FROM ath.sales");
    const auto before = f.athena.Count("GetTableMetadata");
    const auto error = f.t.QueryError("SELECT id FROM ath.sales.broken");
    Check(Contains(error, "column \"id\" more than once"), "the direct read still refuses duplicate columns: " + error);
    Check(f.athena.Count("GetTableMetadata") == before + 1,
          "the first direct read revalidates a name refused by the listing");
    f.athena.databases["AwsDataCatalog"]["sales"].back().columns.pop_back();
    for (idx_t attempt = 0; attempt < 2; attempt++) {
      auto result = f.t.con.Query("SELECT id FROM ath.sales.broken");
      Check(!result->HasError(), "corrected metadata is readable without clearing the cache: " + result->GetError());
      if (!result->HasError()) {
        CheckEq(Joined(RenderRows(*result)), "9", "the recovered table returns its value");
      }
    }
  }
}

FED_TEST(TableLifecycleATableNamedPast128CharactersIsFoundThroughTheListing) {
  LoadedSales f;
  const string name(130, 'n');
  f.Appears(name);
  CheckEq(f.t.Scalar("SELECT id FROM ath.sales." + name), "9",
          "a table whose name the metadata read cannot take is found through the listing");
  CheckEq(f.Fetches(), "0", "without a GetTableMetadata call");
  CheckEq(std::to_string(f.athena.Count("ListTableMetadata")), "2", "at the cost of one more listing");
}

FED_TEST(TableLifecycleATypoPast128CharactersIsAMissThroughTheListing) {
  LoadedSales f;
  const string typo(130, 'z');
  const auto error = f.t.QueryError("SELECT id FROM ath.sales." + typo);
  Check(Contains(error, "does not exist"), "a long typo reads as a miss, not as the service's refusal: " + error);
  CheckEq(f.Fetches(), "0", "without a GetTableMetadata call");
  CheckEq(std::to_string(f.athena.Count("ListTableMetadata")), "2", "after one listing");
}

static string PassthroughRuns(MockAthena &athena) {
  idx_t runs = 0;
  for (const auto &submission : athena.Submissions()) {
    runs += submission.query == "SELECT 1 AS x";
  }
  return std::to_string(runs);
}

FED_TEST(TableLifecycleAPassthroughReadPairedWithANewTableRunsOnce) {
  WritableSales f;
  CheckEq(f.t.Scalar("SELECT count(*) FROM athena_query('ath', 'SELECT 1 AS x') q, ath.sales.refunds r"), "1",
          "the statement binds on its first run");
  CheckEq(PassthroughRuns(f.athena), "1",
          "the passthrough ran once across the planning, the admission bind and the rebind");
  CheckEq(f.Fetches(), "1", "and the new table was read once");
}

FED_TEST(TableLifecycleAPassthroughReadRunsAgainInTheNextStatement) {
  WritableSales f;
  f.t.Query("SELECT count(*) FROM athena_query('ath', 'SELECT 1 AS x') q, ath.sales.refunds r");
  f.t.Query("SELECT count(*) FROM athena_query('ath', 'SELECT 1 AS x') q, ath.sales.refunds r");
  CheckEq(PassthroughRuns(f.athena), "2", "each statement runs the passthrough once");
}

FED_TEST(TableLifecycleAMacroExpandedForTwoCatalogsRunsItsPassthroughPerCatalog) {
  WritableSales f;
  f.t.Query("ATTACH 'athena://us-east-1' AS other (TYPE athena)");
  f.t.Query("CREATE MACRO q(c) AS TABLE SELECT * FROM athena_query(c, 'SELECT 1 AS x')");
  CheckEq(f.t.Scalar("SELECT count(*) FROM (SELECT * FROM q('ath') UNION ALL SELECT * FROM q('other'))"), "2",
          "a macro body's passthrough answers for each catalog it is expanded for");
  CheckEq(PassthroughRuns(f.athena), "2", "one run per catalog, since the memo keys the call by its catalog as well");
}

FED_TEST(TableLifecycleARetypedColumnBehindAStaleEntryNamesTheRemedyOnTheCustomerBucketRoute) {
  WritableSales f;
  f.athena.DropTable("sales", "orders");
  f.athena.AddTable("sales",
                    Table("orders", {{"id", "bigint"}, {"name", "string"}, {"amount", "string"}, {"day", "date"}}),
                    "SELECT 7::BIGINT AS id, 'a' AS name, 'x' AS amount, DATE '2024-01-01' AS day");
  const auto error = f.t.QueryError("SELECT amount FROM ath.sales.orders");
  Check(Contains(error, "athena_clear_cache"),
        "a column retyped behind the catalog's entry names the clear as its remedy: " + error);
}

FED_TEST(TableLifecycleADeniedListingForALongNameIsTheServiceError) {
  LoadedSales f;
  f.athena.override_op["ListTableMetadata"] = FakeResponse::Error(403, "AccessDeniedException", "denied");
  const auto error = f.t.QueryError("SELECT id FROM ath.sales." + string(130, 'n'));
  Check(Contains(error, "AccessDeniedException"),
        "a listing the service refuses fails the statement with its error: " + error);
  CheckEq(f.Fetches(), "0", "and no GetTableMetadata was tried for the long name");
}

FED_TEST(TableLifecycleAMacroExpandedTwiceInOneStatementRunsItsPassthroughPerCall) {
  WritableSales f;
  f.t.Query("CREATE MACRO q(c) AS TABLE SELECT * FROM athena_query(c, 'SELECT 1 AS x')");
  CheckEq(f.t.Scalar("SELECT count(*) FROM q('ath') a, q('ath') b, ath.sales.refunds r"), "1",
          "two expansions of one macro beside a new table's first reference bind on the first run");
  CheckEq(PassthroughRuns(f.athena), "2",
          "each expansion ran once across the planning, the admission bind and the rebind");
}

FED_TEST(TableLifecycleARelationBoundOutsideAStatementSubmitsItsPassthroughAgain) {
  WritableSales f;
  const char *sql = "SELECT * FROM athena_query('ath', 'SELECT 1 AS x')";
  Check(f.t.con.RelationFromQuery(sql)->Columns().size() == 1, "a relation binds the passthrough");
  Check(f.t.con.RelationFromQuery(sql)->Columns().size() == 1, "and so does a second one");
  CheckEq(PassthroughRuns(f.athena), "2",
          "each relation bound outside a statement submits its own execution instead of reusing the last one");
}

struct ProbeFile {
  ProbeFile() {
    path =
        std::filesystem::temp_directory_path() /
        ("fedtest-lifecycle-" + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()) + ".csv");
    std::ofstream(path) << "a,b\n1,2\n";
  }
  ~ProbeFile() {
    std::error_code ignored;
    std::filesystem::remove(path, ignored);
  }
  string Quoted() const { return "'" + path.string() + "'"; }
  std::filesystem::path path;
};

}

FED_TEST(TableLifecycleAnInsertIntoATableCreatedAfterTheListingBindsAgain) {
  WritableSales f;
  AnswerWriteCount(f.athena, 1);
  CheckEq(Joined(f.t.Rows("INSERT INTO ath.sales.refunds VALUES (9)")), "1",
          "an INSERT into a table created after the listing reads the table on its own and binds again");
  CheckEq(f.Reads(), "1 fetches, 1 loads", "at the cost of one read of its metadata");
  Check(Contains(f.athena.LastQuery(), "INSERT INTO sales.refunds"), "and ships: " + f.athena.LastQuery());
  CheckEq(Joined(f.t.Rows("INSERT INTO ath.sales.refunds VALUES (10)")), "1", "the next INSERT binds at once");
  CheckEq(f.Fetches(), "1", "without another read");
}

FED_TEST(TableLifecycleAPreparedInsertIntoANewTableBindsAgain) {
  WritableSales f;
  AnswerWriteCount(f.athena, 1);
  f.t.Query("PREPARE ins AS INSERT INTO ath.sales.refunds VALUES (?)");
  CheckEq(f.Fetches(), "1", "PREPARE of an INSERT into a table created after the listing reads it once");
  CheckEq(Joined(f.t.Rows("EXECUTE ins(7)")), "1", "EXECUTE ships the INSERT");
  CheckEq(Joined(f.t.Rows("EXECUTE ins(8)")), "1", "twice");
  CheckEq(f.Fetches(), "1", "without another read");
}

FED_TEST(TableLifecycleAnUpdateOfATableCreatedAfterTheListingBindsAgain) {
  WritableSales f;
  AnswerWriteCount(f.athena, 1);
  CheckEq(Joined(f.t.Rows("UPDATE ath.sales.refunds SET id = 10 WHERE id = 9")), "1",
          "an UPDATE of a table created after the listing reads the table on its own and binds again");
  CheckEq(f.Fetches(), "1", "at the cost of one read of its metadata");
  Check(Contains(f.athena.LastQuery(), "UPDATE sales.refunds"), "and ships: " + f.athena.LastQuery());
}

FED_TEST(TableLifecycleTwoTablesCreatedAfterTheListingBindOnTheFirstRun) {
  LoadedSales f;
  f.Appears("returns");
  f.Appears("refunds");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.returns r JOIN ath.sales.refunds d ON r.id = d.id"), "1",
          "a statement naming two tables created after the listing binds on its first run");
  Check(Contains(f.athena.LastQuery(), "count(*)"), "shipped whole: " + f.athena.LastQuery());
  CheckEq(f.Reads(), "2 fetches, 1 loads", "after one read of each table's metadata");
  f.Appears("credits");
  f.Appears("debits");
  f.Appears("fees");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.credits, ath.sales.debits, ath.sales.fees"), "1",
          "as does one naming three");
  CheckEq(f.Fetches(), "5", "with one read per table");
}

FED_TEST(TableLifecycleAStatementRunWithParameterValuesOverANewTableIsPushedWholeFirstTime) {
  LoadedSales f;
  f.Appears("returns");
  const string read = "SELECT count(*) FROM ath.sales.returns WHERE id = $1";
  const auto before = f.athena.Submissions().size();
  auto first = f.t.con.Query(read, duckdb::Value::BIGINT(9));
  Check(!first->HasError() && Joined(RenderRows(*first)) == "1",
        "a statement run with parameter values over a table created after the listing admits it and answers first "
        "time: " +
            first->GetError());
  CheckEq(f.Fetches(), "1", "after one read of its metadata");
  Check(Contains(f.athena.LastQuery(), "count(*)") && Contains(f.athena.LastQuery(), "CAST(9 AS BIGINT)"),
        "shipped whole on that first run, the bound value folded in: " + f.athena.LastQuery());
  CheckEq(std::to_string(f.athena.Submissions().size() - before), "1", "in one submission");
  CheckEq(Joined(LogLines(f.t, "Athena query: pushdown declined")), "", "without a declined pushdown");
  auto again = f.t.con.Query(read, duckdb::Value::BIGINT(9));
  Check(!again->HasError() && Joined(RenderRows(*again)) == "1", "the next run answers: " + again->GetError());
  Check(Contains(f.athena.LastQuery(), "count(*)"), "shipped whole: " + f.athena.LastQuery());
  CheckEq(f.Fetches(), "1", "without another read");
}

FED_TEST(TableLifecycleAStatementWithParameterValuesNamingTwoNewTablesIsPushedWholeFirstTime) {
  LoadedSales f;
  f.Appears("returns");
  f.Appears("refunds");
  const string both =
      "SELECT count(*) FROM ath.sales.returns r WHERE r.id = $1 AND EXISTS (SELECT 1 FROM ath.sales.refunds d WHERE "
      "d.id = r.id)";
  const auto before = f.athena.Submissions().size();
  auto first = f.t.con.Query(both, duckdb::Value::BIGINT(9));
  Check(!first->HasError() && Joined(RenderRows(*first)) == "1",
        "the first run admits both tables, the parameter binding as unresolved in the admission binds, and answers: " +
            first->GetError());
  Check(Contains(f.athena.LastQuery(), "count(*)") && Contains(f.athena.LastQuery(), "EXISTS") &&
            Contains(f.athena.LastQuery(), "CAST(9 AS BIGINT)"),
        "shipped whole, the nested read included: " + f.athena.LastQuery());
  CheckEq(std::to_string(f.athena.Submissions().size() - before), "1", "in one submission");
  CheckEq(f.Fetches(), "2", "after one read of each table's metadata");
  auto again = f.t.con.Query(both, duckdb::Value::BIGINT(9));
  Check(!again->HasError() && Joined(RenderRows(*again)) == "1", "and the next run answers: " + again->GetError());
  CheckEq(f.Fetches(), "2", "without another read");
}

FED_TEST(TableLifecycleAParameterBoundBeforeTwoNewTablesStillAnswersFirstTime) {
  LoadedSales f;
  f.Appears("returns");
  f.Appears("refunds");
  const string both = "SELECT count(*) FROM range($1) g, ath.sales.returns r, ath.sales.refunds d";
  auto first = f.t.con.Query(both, duckdb::Value::BIGINT(3));
  Check(!first->HasError() && Joined(RenderRows(*first)) == "3", "the first run answers: " + first->GetError());
  CheckEq(f.Fetches(), "2", "after both tables were read, a null standing in for the parameter in the admission binds");
  auto again = f.t.con.Query(both, duckdb::Value::BIGINT(3));
  Check(!again->HasError() && Joined(RenderRows(*again)) == "3", "and the next run answers: " + again->GetError());
}

FED_TEST(TableLifecycleAParameterizedRunInsideATransactionBindsFirstTimeAndKeepsItUsable) {
  LoadedSales f;
  f.Appears("returns");
  f.t.Query("BEGIN");
  const string read = "SELECT count(*) FROM ath.sales.returns WHERE id = $1";
  auto first = f.t.con.Query(read, duckdb::Value::BIGINT(9));
  Check(!first->HasError() && Joined(RenderRows(*first)) == "1",
        "inside BEGIN the first run admits the table and answers: " + first->GetError());
  Check(Contains(f.athena.LastQuery(), "count(*)"), "shipped whole: " + f.athena.LastQuery());
  auto again = f.t.con.Query(read, duckdb::Value::BIGINT(9));
  Check(!again->HasError() && Joined(RenderRows(*again)) == "1",
        "the transaction stays usable and the next run answers: " + again->GetError());
  Check(Contains(f.athena.LastQuery(), "count(*)"), "shipped whole: " + f.athena.LastQuery());
  f.t.Query("COMMIT");
  CheckEq(f.Fetches(), "1", "with the first run's one read");
}

FED_TEST(TableLifecycleAWriteWithParameterValuesOverANewTableReportsItOnceThenShips) {
  WritableSales f;
  f.Ddl();
  const string write = "UPDATE ath.sales.refunds SET id = $1";
  auto first = f.t.con.Query(write, duckdb::Value::BIGINT(1));
  Check(first->HasError() && Contains(first->GetError(), "run the statement again") &&
            !Contains(first->GetError(), "mismatch"),
        "a write run with parameter values over a table created after the listing admits it and asks for a rerun, "
        "since a write is shipped whole and the engine's second plan would lose its parameter count: " +
            first->GetError());
  CheckEq(f.Fetches(), "1", "after one read of its metadata");
  auto again = f.t.con.Query(write, duckdb::Value::BIGINT(1));
  Check(!again->HasError(), "and the second run ships: " + again->GetError());
  Check(Contains(f.athena.LastQuery(), "UPDATE sales.refunds"), "to Athena: " + f.athena.LastQuery());
}

FED_TEST(TableLifecycleAParameterizedWriteInsideATransactionReportsOnceThenIsRefusedThere) {
  WritableSales f;
  AnswerWriteCount(f.athena, 1);
  f.t.Query("BEGIN");
  const string write = "UPDATE ath.sales.refunds SET id = $1";
  auto first = f.t.con.Query(write, duckdb::Value::BIGINT(1));
  Check(first->HasError() && Contains(first->GetError(), "run the statement again"),
        "inside BEGIN a write with a bound value over a table created after the listing reports the admission: " +
            first->GetError());
  auto again = f.t.con.Query(write, duckdb::Value::BIGINT(1));
  Check(again->HasError() && Contains(again->GetError(), "inside an explicit transaction"),
        "and the next run meets the refusal every write meets inside BEGIN, the transaction still usable: " +
            again->GetError());
  f.t.Query("ROLLBACK");
  auto after = f.t.con.Query(write, duckdb::Value::BIGINT(1));
  Check(!after->HasError(), "after ROLLBACK the write ships: " + after->GetError());
  CheckEq(f.Fetches(), "1", "with the first run's one read");
}

FED_TEST(TableLifecycleExecuteOfAPrepareThatNeverReachedTwoNewTablesAdmitsBothInOneRun) {
  LoadedSales f;
  f.Appears("returns");
  f.Appears("refunds");
  f.t.Query("PREPARE p AS SELECT count(*) FROM range($1) g, ath.sales.returns r, ath.sales.refunds d");
  CheckEq(f.Fetches(), "0", "a PREPARE whose parameter stops the binder before the tables admits nothing");
  CheckEq(f.t.Scalar("EXECUTE p(3)"), "3",
          "EXECUTE admits both tables created after the listing and answers first time");
  CheckEq(f.Fetches(), "2", "after one read of each");
}

FED_TEST(TableLifecyclePrepareWithAParameterBetweenTwoNewTablesAdmitsBothAtPrepare) {
  LoadedSales f;
  f.Appears("returns");
  f.Appears("refunds");
  f.t.Query("PREPARE q AS SELECT count(*) FROM ath.sales.returns r, range($1) g, ath.sales.refunds d");
  CheckEq(f.Fetches(), "2",
          "PREPARE gives up on the first table and admits both, a null standing in for its own parameter in the "
          "admission binds");
  CheckEq(f.t.Scalar("EXECUTE q(2)"), "2", "and EXECUTE answers first time");
  CheckEq(f.Fetches(), "2", "without another read");
}

FED_TEST(TableLifecycleAnInsertIntoAMissingTableIsStillMissing) {
  WritableSales f;
  const auto before = f.athena.Submissions().size();
  const auto error = f.t.QueryError("INSERT INTO ath.sales.nope VALUES (1)");
  Check(Contains(error, "does not exist"), "an INSERT into a name the service lacks is missing: " + error);
  CheckEq(f.Reads(), "1 fetches, 1 loads", "after one read of the name");
  Check(f.athena.Submissions().size() == before, "and nothing was submitted");
}

FED_TEST(TableLifecycleCreateTableIfNotExistsOfATableCreatedBehindShipsWithoutALookup) {
  WritableSales f;
  f.Ddl();
  CheckEq(Joined(f.t.Rows("CREATE TABLE IF NOT EXISTS ath.sales.refunds (id BIGINT)")), "",
          "CREATE TABLE IF NOT EXISTS of a table created behind the catalog ships");
  Check(Contains(f.athena.LastQuery(), "IF NOT EXISTS sales.refunds"), "as written: " + f.athena.LastQuery());
  CheckEq(f.Fetches(), "0", "without reading its target on its own");
  CheckEq(Tables(f.t, "sales"), "orders;refunds", "the listing read after the DDL has the table");
  CheckEq(f.Fetches(), "0", "and no read of its own follows");
}

FED_TEST(TableLifecycleABareDropTableUnderUseShipsInTheNamespaceInUse) {
  WritableSales f;
  f.Ddl();
  f.t.Query("USE ath.sales");
  CheckEq(Joined(f.t.Rows("DROP TABLE refunds")), "", "a bare DROP of a table created after the listing ships");
  CheckEq(f.athena.LastQuery(), "DROP TABLE sales.refunds;", "in the namespace in use");
  CheckEq(f.Fetches(), "1", "after the one read that qualifies the bare name");
}

FED_TEST(TableLifecycleAUnionWithANewTableOnTheCsvRouteSubmitsThePushedSideAgain) {
  WritableSales f;
  const auto before = f.athena.Count("StartQueryExecution");
  CheckEq(
      f.t.Scalar("SELECT count(*) FROM (SELECT id FROM ath.sales.orders UNION ALL SELECT id FROM ath.sales.refunds)"),
      "4", "a union of a listed table and a table created after the listing reads both");
  CheckEq(f.Fetches(), "1", "after one read of the new table");
  CheckEq(std::to_string(f.athena.Count("StartQueryExecution") - before), "2",
          "the pushed side was submitted before the statement gave up and the whole union after the admission");
}

FED_TEST(TableLifecycleAParameterizedUnionWithANewTableOnTheCsvRouteSubmitsOnceAfterTheAdmission) {
  WritableSales f;
  const auto before = f.athena.Count("StartQueryExecution");
  auto result = f.t.con.Query(
      "SELECT count(*) FROM (SELECT id FROM ath.sales.orders UNION ALL SELECT id FROM ath.sales.refunds WHERE id = $1)",
      duckdb::Value::BIGINT(9));
  const auto rows = result->HasError() ? result->GetError() : Joined(RenderRows(*result));
  CheckEq(rows, "4",
          "a parameterized union of a listed table and a table created after the listing answers first time");
  Check(Contains(f.athena.LastQuery(), "UNION ALL") && Contains(f.athena.LastQuery(), "CAST(9 AS BIGINT)"),
        "shipped whole after the admission with the value folded in: " + f.athena.LastQuery());
  CheckEq(std::to_string(f.athena.Count("StartQueryExecution") - before), "2",
          "the listed side was submitted before the first plan gave up, then the whole union once");
  CheckEq(f.Fetches(), "1", "after one read of the new table");
}

FED_TEST(TableLifecycleAParameterizedUnionDeclinedBesideALocalSiblingLogsEachDeclineOnce) {
  WritableSales f;
  auto local_first = f.t.con.Query(
      "SELECT count(*) FROM (SELECT i FROM range(1) t(i) UNION ALL SELECT id FROM ath.sales.refunds WHERE id = $1)",
      duckdb::Value::BIGINT(9));
  const auto rows = local_first->HasError() ? local_first->GetError() : Joined(RenderRows(*local_first));
  CheckEq(rows, "2", "a union of a local table function and a parameterized read of a new table answers first time");
  idx_t table_function_declines = 0;
  for (const auto &line : LogLines(f.t, "Athena query: pushdown declined")) {
    table_function_declines += line == "Athena query: pushdown declined on ath: a table function in FROM";
  }
  CheckEq(std::to_string(table_function_declines), "1",
          "the decline the first plan never reached is logged once by the plan after the admission");
  f.athena.AddTable("sales", Table("credits", {{"id", "bigint"}}), "SELECT 9::BIGINT AS id");
  auto listed_first = f.t.con.Query(
      "SELECT count(*) FROM (SELECT id FROM ath.sales.orders WHERE ath.sales.orders.id > 0 UNION ALL SELECT id FROM "
      "ath.sales.credits WHERE id = $1)",
      duckdb::Value::BIGINT(9));
  const auto more = listed_first->HasError() ? listed_first->GetError() : Joined(RenderRows(*listed_first));
  CheckEq(more, "4", "a union whose listed side the catalog refuses beside a new table answers first time");
  idx_t listed_declines = 0;
  for (const auto &line : LogLines(f.t, "Athena query: pushdown declined")) {
    listed_declines += line == QUALIFIED_COLUMN_DECLINE;
  }
  CheckEq(std::to_string(listed_declines), "1", "the second statement adds one decline line for its catalog");
}

FED_TEST(TableLifecycleBindingAloneTwiceLogsTheDeclineEachTime) {
  LoadedSales f;
  const string sql = "SELECT count(*) FROM ath.sales.orders WHERE ath.sales.orders.id > 0";
  for (idx_t round = 0; round < 2; round++) {
    auto signature = f.t.con.context->BindStatement(std::move(f.t.con.ExtractStatements(sql)[0]));
    CheckEq(signature.names.size() == 1 ? signature.names[0].GetIdentifierName() : "", "count_star()",
            "binding alone reports the schema");
  }
  idx_t declines = 0;
  for (const auto &line : LogLines(f.t, "Athena query: pushdown declined")) {
    declines += line == QUALIFIED_COLUMN_DECLINE;
  }
  CheckEq(std::to_string(declines), "2", "each bind alone logs the decline it meets, as a run of its own would");
}

FED_TEST(TableLifecycleAParameterizedUnionWhoseRewriteFailsToSubmitReportsThatFailureOnce) {
  WritableSales f;
  const string sql =
      "SELECT count(*) FROM (SELECT id FROM ath.sales.orders UNION ALL SELECT i FROM range(1) t(i) UNION ALL SELECT id "
      "FROM ath.sales.refunds WHERE id = $1)";
  idx_t submits = 0;
  f.athena.shape_start = [&](FakeResponse &answer, const MockSubmission &) {
    if (submits++ == 1) {
      answer = FakeResponse::Error(400, "InvalidRequestException", "the rewrite's submit was refused");
    }
  };
  const auto before = f.athena.Count("StartQueryExecution");
  auto first = f.t.con.Query(sql, duckdb::Value::BIGINT(9));
  Check(first->HasError() && Contains(first->GetError(), "the rewrite's submit was refused"),
        "a listed side the rewrite submits again after the admission fails the run with the service's error: " +
            first->GetError());
  CheckEq(std::to_string(f.athena.Count("StartQueryExecution") - before), "2",
          "the first plan's submission of the listed side, then the rewrite's refused one");
  CheckEq(f.Fetches(), "1", "after one read of the new table");
  auto again = f.t.con.Query(sql, duckdb::Value::BIGINT(9));
  const auto rows = again->HasError() ? again->GetError() : Joined(RenderRows(*again));
  CheckEq(rows, "5", "and the next run answers");
  CheckEq(f.Fetches(), "1", "without another read");
}

FED_TEST(TableLifecycleAViewBodyNamesATableCreatedBehindBareOrWithItsDatabase) {
  WritableSales f;
  f.Ddl();
  f.t.Query("USE ath.sales");
  CheckEq(Joined(f.t.Rows("CREATE VIEW ath.sales.recent_v AS SELECT id FROM refunds")), "",
          "a view body naming a table created after the listing by its bare name ships");
  CheckEq(f.athena.LastQuery(), "CREATE VIEW sales.recent_v AS SELECT id FROM sales.refunds;",
          "with the database named");
  CheckEq(f.Fetches(), "1", "after one read of the table, since qualifying the bare name gives up on the listing once");
  CheckEq(Joined(f.t.Rows("CREATE VIEW ath.sales.recent_q AS SELECT id FROM sales.refunds")), "",
          "named with its database the view ships");
  CheckEq(f.athena.LastQuery(), "CREATE VIEW sales.recent_q AS SELECT id FROM sales.refunds;", "as written");
  CheckEq(f.Fetches(), "1", "without a local lookup");
}

FED_TEST(TableLifecycleAViewBodyBareNameWithoutADatabaseInUseResolvesInTheViewsDatabase) {
  WritableSales f;
  f.Ddl();
  f.t.Query("USE ath");
  CheckEq(Joined(f.t.Rows("CREATE VIEW ath.sales.recent_v AS SELECT id FROM refunds")), "",
          "with no database of the catalog in use a bare body name is resolved in the view's own database");
  CheckEq(f.athena.LastQuery(), "CREATE VIEW sales.recent_v AS SELECT id FROM sales.refunds;",
          "and ships named with it");
  CheckEq(f.Fetches(), "1", "after one read there");
  const auto missing = f.t.QueryError("CREATE VIEW ath.sales.recent_w AS SELECT id FROM nope");
  Check(Contains(missing, "Name the database"),
        "a bare body name the view's database lacks keeps the remedy, since no database is in use: " + missing);
  CheckEq(f.Fetches(), "2", "after one read of the missing name from the refreshed schema");
}

FED_TEST(TableLifecycleEXPLAINOfAWriteWithParameterValuesOverANewTableShipsThePlan) {
  WritableSales f;
  f.Ddl();
  auto plan = f.t.con.Query("EXPLAIN UPDATE ath.sales.refunds SET id = $1", duckdb::Value::BIGINT(1));
  Check(!plan->HasError(),
        "EXPLAIN of a write with a bound value over a table created after the listing plans first time: " +
            plan->GetError());
  Check(Contains(Joined(RenderRows(*plan)), "Athena"),
        "and the write stays pushed, since a write cannot plan locally: " + Joined(RenderRows(*plan)).substr(0, 160));
  CheckEq(f.Fetches(), "1", "after one read of the table");
}

FED_TEST(TableLifecycleEXPLAINANALYZEOfAWriteWithParameterValuesOverANewTableRunsFirstTime) {
  WritableSales f;
  AnswerWriteCount(f.athena, 1);
  auto run = f.t.con.Query("EXPLAIN ANALYZE UPDATE ath.sales.refunds SET id = $1", duckdb::Value::BIGINT(1));
  Check(!run->HasError(),
        "EXPLAIN ANALYZE of a write with a bound value over a table created after the listing runs first time: " +
            run->GetError());
  CheckEq(f.Fetches(), "1", "after one read of the table");
  Check(Contains(f.athena.LastQuery(), "UPDATE sales.refunds"), "and the write shipped: " + f.athena.LastQuery());
}

FED_TEST(TableLifecycleAViewBodyBareNameGivesUpInEveryDatabaseOnTheSearchPath) {
  WritableSales f("", [](MockAthena &athena) { athena.AddDatabase("marketing"); });
  f.Ddl();
  f.t.Query("SET search_path = 'ath.marketing,ath.sales'");
  CheckEq(Joined(f.t.Rows("CREATE VIEW ath.sales.recent_v AS SELECT id FROM refunds")), "",
          "a bare body name is found in the second database of the search path");
  CheckEq(f.athena.LastQuery(), "CREATE VIEW sales.recent_v AS SELECT id FROM sales.refunds;",
          "with its database named");
  CheckEq(f.Fetches(), "1", "after one read, in the view's own database, which has it");
}

FED_TEST(TableLifecycleAViewBodyBareNameSkipsThePlaceholderOnTheSearchPath) {
  for (const string path : {"ath.main,ath.sales", "ath,ath.sales"}) {
    WritableSales f;
    f.Ddl();
    f.t.Query("SET search_path = '" + path + "'");
    CheckEq(Joined(f.t.Rows("CREATE VIEW ath.sales.recent_v AS SELECT id FROM refunds")), "",
            "a bare body name reaches the database after the placeholder: " + path);
    CheckEq(f.athena.LastQuery(), "CREATE VIEW sales.recent_v AS SELECT id FROM sales.refunds;",
            "with the source database named");
    CheckEq(f.Fetches(), "1", "after one metadata read");
  }
}

FED_TEST(TableLifecycleAViewBodyBareNameAdmitsATableInAnEmptyRemoteMain) {
  WritableSales f("", [](MockAthena &athena) { athena.AddDatabase("main"); });
  CheckEq(Tables(f.t, "main"), "", "the real main database has an empty table listing");
  f.athena.AddTable("main", Table("returns", {{"id", "bigint"}}), "SELECT 9::BIGINT AS id");
  f.Ddl();
  f.t.Query("USE ath.main");
  CheckEq(Joined(f.t.Rows("CREATE VIEW ath.sales.recent_v AS SELECT id FROM returns")), "",
          "a bare body name admits a table created in the real main database");
  CheckEq(f.athena.LastQuery(), "CREATE VIEW sales.recent_v AS SELECT id FROM main.\"returns\";",
          "with the real main database named");
  CheckEq(f.Fetches(), "2", "after one read in the view's database and one in the database in use");
}

FED_TEST(TableLifecycleAViewBodyBareNameResolvesInTheAttachDatabaseWithoutUse) {
  WritableSales f("Database 'sales'");
  f.Ddl();
  CheckEq(Joined(f.t.Rows("CREATE VIEW ath.sales.recent_v AS SELECT id FROM refunds")), "",
          "with the ATTACH database in use by default a bare body name is found there");
  CheckEq(f.athena.LastQuery(), "CREATE VIEW sales.recent_v AS SELECT id FROM sales.refunds;",
          "with its database named");
  CheckEq(f.Fetches(), "1", "after one read");
}

FED_TEST(TableLifecycleAViewBodyBareNameResolvesInTheAttachDatabaseThroughMain) {
  WritableSales f("Database 'sales'");
  f.Ddl();
  f.t.Query("USE ath.main");
  CheckEq(Joined(f.t.Rows("CREATE VIEW ath.sales.recent_v AS SELECT id FROM refunds")), "",
          "the placeholder maps a bare body name to the ATTACH database");
  CheckEq(f.athena.LastQuery(), "CREATE VIEW sales.recent_v AS SELECT id FROM sales.refunds;",
          "with the ATTACH database named");
  CheckEq(f.Fetches(), "1", "after one metadata read");
}

FED_TEST(TableLifecycleAViewBodyBareTypoUnderUseIsAMissAfterOneRead) {
  WritableSales f("", [](MockAthena &athena) { athena.AddDatabase("marketing"); });
  f.t.Query("USE ath.sales");
  const auto typo = f.t.QueryError("CREATE VIEW ath.sales.recent_t AS SELECT id FROM refundz");
  Check(Contains(typo, "does not exist"),
        "a bare typo in a view body under USE of a database is a miss, as in any other statement: " + typo);
  CheckEq(f.Reads(), "1 fetches, 1 loads", "after the one read every miss costs, no other listing at max schemas 0");
  f.t.Query("RESET catalog_error_max_schemas");
  const auto suggested = f.t.QueryError("CREATE VIEW ath.sales.recent_t AS SELECT id FROM refundx");
  Check(Contains(suggested, "does not exist"), "at the default the miss is the same: " + suggested);
  CheckEq(f.Reads(), "2 fetches, 1 loads",
          "and the suggestion walk reads the database names once without loading a database the path lacks");
}

FED_TEST(TableLifecycleAWriteBodyNamingANewTableBareUnderUseShips) {
  WritableSales f;
  AnswerWriteCount(f.athena, 1);
  f.t.Query("USE ath.sales");
  CheckEq(Joined(f.t.Rows("INSERT INTO ath.sales.refunds SELECT id FROM refunds")), "1",
          "a write whose query names a table created after the listing by its bare name ships");
  Check(Contains(f.athena.LastQuery(), "FROM sales.refunds"), "with the database named: " + f.athena.LastQuery());
  CheckEq(f.Fetches(), "1", "after one read of the table");
}

FED_TEST(TableLifecycleANamedParameterRunOverANewTableBindsFirstTime) {
  LoadedSales f;
  f.Appears("returns");
  duckdb::identifier_map_t<duckdb::BoundParameterData> named;
  named.emplace(duckdb::Identifier("id"), duckdb::BoundParameterData(duckdb::Value::BIGINT(9)));
  auto result = f.t.con.Submit("SELECT count(*) FROM ath.sales.returns WHERE id = $id", named);
  Check(!result->HasError() && Joined(RenderRows(*result)) == "1",
        "a run with a named parameter value over a table created after the listing answers first time: " +
            result->GetError());
  CheckEq(f.Fetches(), "1", "after one read of its metadata");
}

FED_TEST(TableLifecycleAParameterizedRunOverTwoCatalogsAdmitsTheNewTableFirstTime) {
  LoadedSales f;
  f.t.Query("ATTACH 'athena://us-east-1' AS other (TYPE athena)");
  f.Appears("returns");
  auto result = f.t.con.Query("SELECT count(*) FROM ath.sales.returns r, other.sales.orders o WHERE r.id = $1",
                              duckdb::Value::BIGINT(9));
  Check(!result->HasError() && Joined(RenderRows(*result)) == "3",
        "a run with a parameter value over two catalogs answers first time: " + result->GetError());
  CheckEq(f.Fetches(), "1", "after one read of the new table");
  idx_t scans = 0;
  for (const auto &submission : f.athena.Submissions()) {
    scans += Contains(submission.query, "sales.returns") || Contains(submission.query, "sales.orders");
  }
  CheckEq(std::to_string(scans), "2", "each table read once through its own scan, nothing submitted twice");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "and the next statement is pushed whole");
  Check(Contains(f.athena.LastQuery(), "count(*)"), "as its query shows: " + f.athena.LastQuery());
}

FED_TEST(TableLifecycleAParameterizedUnionOverTwoCatalogsKeepsTheOtherBranchPushed) {
  LoadedSales f;
  f.t.Query("ATTACH 'athena://us-east-1' AS other (TYPE athena)");
  f.Appears("returns");
  auto result = f.t.con.Query(
      "SELECT count(*) FROM other.sales.orders UNION ALL SELECT count(*) FROM ath.sales.returns WHERE id = $1",
      duckdb::Value::BIGINT(9));
  Check(!result->HasError() && Joined(RenderRows(*result)) == "3;1",
        "a parameterized set operation over two catalogs answers first time: " + result->GetError());
  CheckEq(f.Fetches(), "1", "after one read of the new table");
  Check(Contains(f.athena.LastQuery(), "count(*)") && Contains(f.athena.LastQuery(), "CAST(9 AS BIGINT)"),
        "the branch with the bound value is pushed as its own query with the value folded: " + f.athena.LastQuery());
}

FED_TEST(TableLifecycleEXPLAINANALYZEOfAParameterizedReadOverANewTableRunsPushed) {
  LoadedSales f;
  f.Appears("returns");
  auto run =
      f.t.con.Query("EXPLAIN ANALYZE SELECT count(*) FROM ath.sales.returns WHERE id = $1", duckdb::Value::BIGINT(9));
  Check(!run->HasError(), "EXPLAIN ANALYZE with a bound value over a new table runs first time: " + run->GetError());
  CheckEq(f.Fetches(), "1", "after one read of the table");
  Check(Contains(f.athena.LastQuery(), "count(*)"), "with the statement pushed whole: " + f.athena.LastQuery());
}

FED_TEST(TableLifecycleAParameterizedJoinOfANewTableWithAListedOneIsPushedWholeFirstTime) {
  LoadedSales f;
  f.Appears("returns", "SELECT * FROM (VALUES (1::BIGINT), (2::BIGINT), (3::BIGINT)) v(id)");
  const auto before = f.athena.Submissions().size();
  auto result = f.t.con.Query(
      "SELECT count(*), sum(o.amount) FROM ath.sales.returns r JOIN ath.sales.orders o ON r.id = o.id WHERE r.id >= $1",
      duckdb::Value::BIGINT(2));
  const auto rows = result->HasError() ? result->GetError() : Joined(RenderRows(*result));
  CheckEq(rows, "2|50.25",
          "a parameterized join of a table created after the listing with a listed one answers first time");
  CheckEq(result->GetTypes()[0].ToString() + "," + result->GetTypes()[1].ToString(), "BIGINT,DECIMAL(38,2)",
          "with the engine's result types");
  Check(Contains(f.athena.LastQuery(), "JOIN") && Contains(f.athena.LastQuery(), "sum(") &&
            Contains(f.athena.LastQuery(), "CAST(2 AS BIGINT)"),
        "the join and the aggregate shipped whole with the bound value folded in: " + f.athena.LastQuery());
  CheckEq(std::to_string(f.athena.Submissions().size() - before), "1", "in one submission");
  CheckEq(f.Fetches(), "1", "after one read of the new table's metadata");
  CheckEq(Joined(LogLines(f.t, "Athena query: pushdown declined")), "", "without a declined pushdown");
}

FED_TEST(TableLifecycleAListedFirstJoinInputWithTwoNewTablesIsPushedWholeFirstTime) {
  LoadedSales f;
  f.Appears("returns", "SELECT * FROM (VALUES (1::BIGINT), (2::BIGINT), (3::BIGINT)) v(id)");
  f.Appears("refunds", "SELECT * FROM (VALUES (2::BIGINT), (3::BIGINT)) v(id)");
  const auto before = f.athena.Submissions().size();
  auto result = f.t.con.Query(
      "SELECT count(*), sum(o.amount) FROM ath.sales.orders o JOIN ath.sales.returns r ON o.id = r.id JOIN "
      "ath.sales.refunds d ON d.id = r.id WHERE o.id >= $1",
      duckdb::Value::BIGINT(1));
  const auto rows = result->HasError() ? result->GetError() : Joined(RenderRows(*result));
  CheckEq(rows, "2|50.25", "a join whose first input is listed and whose other two tables are new answers first time");
  Check(Contains(f.athena.LastQuery(), "sum(") && Contains(f.athena.LastQuery(), "refunds") &&
            Contains(f.athena.LastQuery(), "CAST(1 AS BIGINT)"),
        "shipped whole with both new tables and the bound value: " + f.athena.LastQuery());
  CheckEq(std::to_string(f.athena.Submissions().size() - before), "1", "in one submission");
  CheckEq(f.Fetches(), "2", "after one read of each new table's metadata");
}

FED_TEST(TableLifecycleEveryParameterShapeOverANewTableIsPushedWholeFirstTime) {
  struct Shape {
    const char *table;
    const char *sql;
    duckdb::vector<duckdb::Value> values;
    const char *answer;
    duckdb::vector<const char *> folded;
  };
  const Shape shapes[] = {
      {"repeated",
       "SELECT count(*) FROM ath.sales.repeated WHERE id BETWEEN $1 AND $1",
       {duckdb::Value::BIGINT(9)},
       "1",
       {"BETWEEN CAST(9 AS BIGINT) AND CAST(9 AS BIGINT)"}},
      {"several",
       "SELECT count(*) FROM ath.sales.several WHERE id = $1 AND name = $2",
       {duckdb::Value::BIGINT(10), duckdb::Value("b")},
       "1",
       {"(id = CAST(10 AS BIGINT))", "(\"name\" = 'b')"}},
      {"nulled",
       "SELECT count(*) FROM ath.sales.nulled WHERE id = $1 OR $2 IS NULL",
       {duckdb::Value::BIGINT(9), duckdb::Value()},
       "2",
       {"NULL IS NULL"}},
      {"anonymous",
       "SELECT count(*) FROM ath.sales.anonymous WHERE id = ? AND name = ?",
       {duckdb::Value::BIGINT(9), duckdb::Value("a")},
       "1",
       {"(id = CAST(9 AS BIGINT))", "(\"name\" = 'a')"}},
  };
  LoadedSales f;
  idx_t fetches = 0;
  for (const auto &shape : shapes) {
    f.athena.AddTable("sales", Table(shape.table, {{"id", "bigint"}, {"name", "string"}}),
                      "SELECT * FROM (VALUES (9::BIGINT, 'a'), (10::BIGINT, 'b')) v(id, name)");
    auto values = shape.values;
    auto result = f.t.con.Submit(shape.sql, values);
    Check(!result->HasError() && Joined(RenderRows(*result)) == shape.answer,
          string(shape.table) +
              ": a run with parameter values over a table created after the listing answers first "
              "time: " +
              result->GetError());
    bool folded = Contains(f.athena.LastQuery(), "count(*)");
    for (const auto *needle : shape.folded) {
      folded = folded && Contains(f.athena.LastQuery(), needle);
    }
    Check(folded, string(shape.table) + ": shipped whole with every value folded in: " + f.athena.LastQuery());
    CheckEq(f.Fetches(), std::to_string(++fetches), string(shape.table) + ": after one read of the table");
  }
  f.Appears("named", "SELECT * FROM (VALUES (9::BIGINT), (10::BIGINT)) v(id)");
  duckdb::identifier_map_t<duckdb::BoundParameterData> named;
  named.emplace(duckdb::Identifier("id"), duckdb::BoundParameterData(duckdb::Value::BIGINT(10)));
  auto by_name = f.t.con.Submit("SELECT id FROM ath.sales.named WHERE id = $id AND id >= $id", named);
  Check(!by_name->HasError() && Joined(RenderRows(*by_name)) == "10",
        "a named parameter used twice answers first time: " + by_name->GetError());
  Check(
      Contains(f.athena.LastQuery(), "= CAST(10 AS BIGINT)") && Contains(f.athena.LastQuery(), ">= CAST(10 AS BIGINT)"),
      "shipped whole with the value folded into both places: " + f.athena.LastQuery());
  CheckEq(f.Fetches(), std::to_string(++fetches), "after one read of the table");
}

FED_TEST(TableLifecycleAParameterCountMismatchOverANewTableIsRefusedBeforeTheRead) {
  LoadedSales f;
  f.Appears("returns");
  const string two = "SELECT count(*) FROM ath.sales.returns WHERE id = $1 AND id <= $2";
  auto missing = f.t.con.Query(two, duckdb::Value::BIGINT(9));
  Check(missing->HasError() && Contains(missing->GetError(), "parameter"),
        "a missing argument is refused: " + missing->GetError());
  auto extra = f.t.con.Query("SELECT count(*) FROM ath.sales.returns WHERE id = $1", duckdb::Value::BIGINT(9),
                             duckdb::Value::BIGINT(1));
  Check(extra->HasError() && Contains(extra->GetError(), "parameter"),
        "an extra argument is refused: " + extra->GetError());
  CheckEq(f.Fetches(), "0", "by the engine's argument check, before any read or admission");
  auto exact = f.t.con.Query(two, duckdb::Value::BIGINT(9), duckdb::Value::BIGINT(9));
  Check(!exact->HasError() && Joined(RenderRows(*exact)) == "1",
        "and the right number of arguments answers first time: " + exact->GetError());
  Check(Contains(f.athena.LastQuery(), "count(*)"), "shipped whole: " + f.athena.LastQuery());
  CheckEq(f.Fetches(), "1", "after one read");
}

FED_TEST(TableLifecycleAPreparedReadOverANewTableShipsEachExecutionWithItsValue) {
  LoadedSales f;
  f.Appears("returns", "SELECT * FROM (VALUES (9::BIGINT), (10::BIGINT)) v(id)");
  auto prepared = f.t.con.Prepare("SELECT count(*) FROM ath.sales.returns WHERE id = $1");
  Check(!prepared->HasError(), "preparing over a table created after the listing admits it: " + prepared->GetError());
  CheckEq(Joined(RenderRows(*prepared->Execute(duckdb::Value::BIGINT(9)))), "1", "the first execution answers");
  Check(Contains(f.athena.LastQuery(), "count(*)") && Contains(f.athena.LastQuery(), "CAST(9 AS BIGINT)"),
        "shipped whole with its value: " + f.athena.LastQuery());
  CheckEq(Joined(RenderRows(*prepared->Execute(duckdb::Value::BIGINT(11)))), "0",
          "the second execution answers for its own value");
  Check(Contains(f.athena.LastQuery(), "CAST(11 AS BIGINT)"), "shipped whole with that value: " + f.athena.LastQuery());
  CheckEq(f.Fetches(), "1", "after one read of the table");
}

FED_TEST(TableLifecycleConcurrentParameterizedRunsOverANewTableEachShipWhole) {
  LoadedSales f;
  f.Appears("returns");
  std::vector<string> answers(4);
  std::vector<std::thread> runs;
  for (idx_t i = 0; i < answers.size(); i++) {
    runs.emplace_back([&f, &answers, i] {
      duckdb::Connection con(f.t.db);
      auto result = con.Query("SELECT count(*) FROM ath.sales.returns WHERE id = $1", duckdb::Value::BIGINT(9));
      answers[i] = result->HasError() ? "ERROR " + result->GetError() : Joined(RenderRows(*result));
    });
  }
  for (auto &run : runs) {
    run.join();
  }
  CheckEq(Joined(answers), "1;1;1;1", "four connections running the same parameterized statement at once all answer");
  idx_t whole = 0;
  idx_t reads = 0;
  for (const auto &submission : f.athena.Submissions()) {
    if (Contains(submission.query, "returns")) {
      reads++;
      whole += Contains(submission.query, "count(*)");
    }
  }
  CheckEq(std::to_string(whole) + " of " + std::to_string(reads), "4 of 4", "each shipped whole");
}

FED_TEST(TableLifecycleAParameterizedRunOverANewTableWithPushdownOffReadsThroughAScan) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  t.Query("SET catalog_error_max_schemas = 0");
  t.Query("CALL enable_logging('athena')");
  t.Query("SET athena_enable_remote_pushdown = false");
  AttachAthena(t);
  CheckEq(t.Scalar(ORDERS), "3", "the sales listing is loaded by a read");
  const auto declines_before = LogLines(t, "Athena query: pushdown declined on ath").size();
  athena.AddTable("sales", Table("returns", {{"id", "bigint"}}), "SELECT 9::BIGINT AS id");
  auto result = t.con.Query("SELECT count(*) FROM ath.sales.returns WHERE id = $1", duckdb::Value::BIGINT(9));
  Check(!result->HasError() && Joined(RenderRows(*result)) == "1",
        "with remote pushdown off a run with a parameter value over a table created after the listing answers first "
        "time: " +
            result->GetError());
  Check(!Contains(athena.LastQuery(), "count(*)"), "through a scan of the table: " + athena.LastQuery());
  idx_t declines = 0;
  for (const auto &line : LogLines(t, "Athena query: pushdown declined")) {
    declines += line == "Athena query: pushdown declined on ath: athena_enable_remote_pushdown = false at ATTACH";
  }
  CheckEq(std::to_string(declines - declines_before), "1",
          "the opt-out declined the statement, logged once by the plan that ran");
  CheckEq(fedtest::Fetches(athena), "1", "after one read");
}

FED_TEST(TableLifecycleAParameterizedReadTheCatalogRefusesOverANewTableRunsLocallyFirstTime) {
  LoadedSales f;
  f.Appears("returns");
  auto result =
      f.t.con.Query("SELECT count(*) FROM ath.sales.returns WHERE ath.sales.returns.id = $1", duckdb::Value::BIGINT(9));
  Check(!result->HasError() && Joined(RenderRows(*result)) == "1",
        "a read the catalog refuses, run with a parameter value over a table created after the listing, answers first "
        "time: " +
            result->GetError());
  idx_t declines = 0;
  for (const auto &line : LogLines(f.t, "Athena query: pushdown declined")) {
    declines += line == QUALIFIED_COLUMN_DECLINE;
  }
  CheckEq(std::to_string(declines), "1", "the catalog declined the qualified column, logged once by the plan that ran");
  Check(!Contains(f.athena.LastQuery(), "count(*)"),
        "so the table was read through a scan and counted locally: " + f.athena.LastQuery());
  CheckEq(f.Fetches(), "1", "after one read");
}

FED_TEST(TableLifecycleAReplacementScanUnderUseCostsNothing) {
  LoadedSales f;
  ProbeFile probe;
  const string file = probe.Quoted();
  CheckEq(f.t.Scalar("SELECT count(*) FROM " + file), "1", "a file reads without USE");
  f.t.Query("USE ath.sales");
  CheckEq(f.t.Scalar("SELECT count(*) FROM " + file), "1", "the file reads under USE");
  CheckEq(f.t.Scalar("SELECT count(*) FROM " + file), "1", "and again");
  CheckEq(f.t.Scalar("SELECT count(*) FROM read_csv(" + file + ")"), "1", "a table function reads");
  f.t.Scalar("SELECT count(*) FROM duckdb_logs");
  f.t.Scalar("SELECT count(*) FROM duckdb_logs()");
  CheckEq(f.Reads(), "0 fetches, 1 loads",
          "a name the engine resolves elsewhere is looked up once in the namespace and never read on its own");
  RefuseFetches(f.athena);
  CheckEq(f.t.Scalar("SELECT count(*) FROM " + file), "1", "the file reads while the service refuses lookups");
  f.t.Scalar("SELECT count(*) FROM duckdb_logs");
  CheckEq(f.Reads(), "0 fetches, 1 loads", "since the statements never reach the service");
  AllowFetches(f.athena);
}

FED_TEST(TableLifecycleASearchPathOverTwoNamespacesReadsTheFirstBeforeTheSecondAnswers) {
  LoadedSales f;
  f.athena.AddTable("archive", Table("old_orders", {{"id", "bigint"}}), "SELECT 1::BIGINT AS id");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.archive.old_orders"), "1", "the second namespace is loaded");
  f.t.Query("SET search_path = 'ath.sales,ath.archive'");
  CheckEq(f.t.Scalar("SELECT count(*) FROM old_orders"), "1", "a bare name of the second namespace reads");
  CheckEq(f.Reads(), "1 fetches, 2 loads",
          "after one read of the name in the first namespace, which the listing lacks");
  CheckEq(f.t.Scalar("SELECT count(*) FROM old_orders"), "1", "and reads again");
  CheckEq(f.t.Scalar("SELECT count(*) FROM orders"), "3", "a bare name of the first namespace reads");
  CheckEq(f.Reads(), "2 fetches, 2 loads",
          "the first namespace read once more in the next transaction, the known name not at all");
  Check(Contains(f.t.QueryError("SELECT count(*) FROM nope"), "does not exist"), "a bare missing name is missing");
  CheckEq(f.Fetches(), "4", "after one read of the name in each namespace on the path");
  f.t.Query("RESET search_path");
}

FED_TEST(TableLifecycleATableCreatedAfterTheListingIsReadBeforeALaterNamespaceAnswersInTheBinder) {
  LoadedSales f;
  f.athena.AddTable("archive", Table("old_orders", {{"id", "bigint"}}), "SELECT 1::BIGINT AS id");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.archive.old_orders"), "1", "the second namespace is loaded");
  f.t.Query("CREATE TABLE memory.main.local_ids AS SELECT 5::BIGINT AS id");
  f.t.Query("SET search_path = 'ath.sales,ath.archive'");
  f.Appears("old_orders", "SELECT 5::BIGINT AS id");
  CheckEq(f.t.Scalar("SELECT max(o.id) FROM old_orders o JOIN memory.main.local_ids USING (id)"), "5",
          "a statement the engine binds itself takes the namespace in use once its new table is read");
  CheckEq(f.Fetches(), "1", "after one read of the name in the namespace in use");
  CheckEq(f.t.Scalar("SELECT max(id) FROM old_orders"), "5", "the pushed shape reads the same table");
  f.t.Query("RESET search_path");
}

FED_TEST(TableLifecycleATableCreatedAfterTheListingIsReadBeforeALaterLocalSchemaAnswers) {
  LoadedSales f;
  f.t.Query("CREATE TABLE memory.main.old_orders AS SELECT 1::BIGINT AS id");
  f.t.Query("CREATE TABLE memory.main.only_local AS SELECT 2::BIGINT AS id");
  f.t.Query("SET search_path = 'ath.sales,memory.main'");
  f.Appears("old_orders", "SELECT 5::BIGINT AS id");
  CheckEq(f.t.Scalar("SELECT max(id) FROM old_orders"), "5",
          "the namespace in use is read before a later local schema answers the bare name");
  CheckEq(f.Fetches(), "1", "after one read of the name");
  CheckEq(f.t.Scalar("SELECT max(id) FROM old_orders"), "5", "and the next statement finds the table held");
  CheckEq(f.t.Scalar("SELECT max(id) FROM only_local"), "2", "a name only the local schema has reads locally");
  CheckEq(f.Fetches(), "2", "after one read of that name in the namespace in use");
  CheckEq(f.t.Scalar("SELECT count(*) FROM orders"), "3", "a name the namespace in use holds costs nothing");
  CheckEq(f.Fetches(), "2", "still");
  f.t.Query("RESET search_path");
}

FED_TEST(TableLifecycleAViewBodyNamingAFileUnderUseCostsOneReadBeforeTheRefusal) {
  LoadedSales f;
  ProbeFile probe;
  f.t.Query("USE ath.sales");
  const auto error = f.t.QueryError("CREATE VIEW ath.sales.file_v AS SELECT * FROM " + probe.Quoted());
  Check(Contains(error, "client-side object"), "a view body naming a file is refused: " + error);
  CheckEq(f.Reads(), "1 fetches, 1 loads",
          "after one read of the file's name in the namespace in use, which the engine's own probes never pay");
}

FED_TEST(TableLifecycleALongNameListedTwiceWithDisagreeingColumnsIsRefusedLikeTheListing) {
  LoadedSales f;
  const string lower(130, 'n');
  const string upper(130, 'N');
  f.athena.AddTable("sales", Table(lower, {{"id", "bigint"}}), "SELECT 9::BIGINT AS id");
  f.athena.AddTable("sales", Table(upper, {{"v", "varchar"}}), "SELECT 'x' AS v");
  const auto error = f.t.QueryError("SELECT * FROM ath.sales." + lower);
  Check(Contains(error, "more than once"),
        "a long name the listing holds twice with disagreeing columns is refused as on the listing path: " + error);
  CheckEq(f.Fetches(), "0", "without a GetTableMetadata call");
}

FED_TEST(TableLifecycleALongTypoInAViewBodyUnderUseListsTheDatabaseOnce) {
  LoadedSales f;
  const string typo(130, 'z');
  f.t.Query("USE ath.sales");
  const auto error = f.t.QueryError("CREATE VIEW ath.sales.long_v AS SELECT id FROM " + typo);
  Check(Contains(error, "does not exist"), "a long bare typo in a view body under USE is a miss: " + error);
  const auto reads = f.Reads();
  CheckEq(reads, "0 fetches, 2 loads",
          "the long name is read through the listing once in the transaction, not once per lookup: " + reads);
}

FED_TEST(TableLifecycleAParameterizedCsvJoinOverNewTablesAnswersFirstTime) {
  for (const bool managed : {false, true}) {
    for (const bool single : {false, true}) {
      for (const bool transaction : {false, true}) {
        FixtureOptions options;
        options.large_catalog_settings = true;
        FedTestDB t(options);
        MockAthena athena(t);
        WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, managed);
        AddOrders(athena);
        FastPolling(t);
        t.Query("SET catalog_error_max_schemas = 0");
        if (!single) {
          t.Query("SET athena_single_table_lookup = false");
        }
        AttachAthena(t);
        CheckEq(t.Scalar(ORDERS), "3", "a short name warms the catalog");
        athena.AddTable("sales", Table("returns", {{"id", "bigint"}}), "SELECT 9::BIGINT AS id");
        athena.AddTable("sales", Table("refunds", {{"id", "bigint"}}), "SELECT 11::BIGINT AS id");
        ProbeFile probe;
        if (transaction) {
          t.Query("BEGIN");
        }
        const string query =
            "SELECT r.id + g.a + g.b + d.id FROM ath.sales.returns r, read_csv($1) g, "
            "ath.sales.refunds d";
        auto first = t.con.Query(query, duckdb::Value(probe.path.string()));
        Check(!first->HasError(), "a valid CSV join admits both new tables on its first call: " + first->GetError());
        if (!first->HasError()) {
          CheckEq(Joined(RenderRows(*first)), "23", "the result combines the CSV and both remote rows");
        }
        for (const auto &submission : athena.Submissions()) {
          Check(!Contains(submission.query, "read_csv") && !Contains(submission.query, probe.path.string()),
                "the CSV remains local: " + submission.query);
        }
        auto next = t.con.Query("SELECT 1");
        Check(!next->HasError() && Joined(RenderRows(*next)) == "1",
              "the connection remains usable without a rollback: " + next->GetError());
        if (transaction) {
          auto commit = t.con.Query("COMMIT");
          Check(!commit->HasError(), "the transaction commits without recovery: " + commit->GetError());
        }
      }
    }
  }
}

FED_TEST(TableLifecyclePrepareOverATableNotYetCreatedThenExecute) {
  LoadedSales f;
  const auto error = f.t.QueryError("PREPARE later AS " + string(RETURNS));
  Check(Contains(error, "does not exist"),
        "PREPARE over a table the service does not list yet fails to bind: " + error);
  CheckEq(f.Fetches(), "1", "after one read of the name");
  f.Appears("returns");
  f.t.Query("PREPARE later AS " + string(RETURNS));
  CheckEq(f.Fetches(), "2", "PREPARE after the table appears reads it once and binds");
  CheckEq(f.t.Scalar("EXECUTE later"), "9", "EXECUTE reads it");
  CheckEq(f.t.Scalar("EXECUTE later"), "9", "and again");
  CheckEq(f.Reads(), "2 fetches, 1 loads", "the rebind finds the admitted table");
}

FED_TEST(TableLifecycleAServiceFailureOnTheFetchIsRetriedThenReported) {
  LoadedSales f;
  for (const auto &answer :
       {std::make_pair(FakeResponse::Error(400, "ThrottlingException", "slow down"), "slow down"),
        std::make_pair(FakeResponse::Error(500, "InternalServerException", "service hiccup"), "service hiccup")}) {
    f.athena.override_op["GetTableMetadata"] = answer.first;
    const auto before = f.athena.Count("GetTableMetadata");
    const auto error = f.t.QueryError("SELECT * FROM ath.sales.nope");
    Check(Contains(error, answer.second), "the miss fails with the service's answer: " + error);
    Check(f.athena.Count("GetTableMetadata") == before + duckdb::FEDERATION_ATHENA_ATTEMPTS,
          "after the metadata retries: " + std::to_string(f.athena.Count("GetTableMetadata") - before));
    AllowFetches(f.athena);
    CheckEq(f.t.Scalar(ORDERS), "3", "the loaded listing still reads");
  }
  f.Appears("returns");
  CheckEq(f.t.Scalar(RETURNS), "9", "and the next miss reads the new table on its own and finds it");
}

FED_TEST(TableLifecycleAPagedNamespaceIsNotPagedForAFetch) {
  LoadedSales f;
  for (int i = 0; i < 4; i++) {
    f.Appears("t" + std::to_string(i), "SELECT " + std::to_string(i) + "::BIGINT AS id");
  }
  f.athena.page_size = 2;
  CheckEq(f.t.Scalar("SELECT id FROM ath.sales.t3"), "3", "a miss in a namespace the service pages reads the table");
  CheckEq(f.Reads(), "1 fetches, 1 loads", "with one read of its metadata and no page");
  CheckEq(Tables(f.t, "sales"), "orders;t3", "the listing holds the tables it listed and the one admitted");
  ClearAthenaCache(f.t);
  CheckEq(f.t.Scalar("SELECT id FROM ath.sales.t0"), "0", "after the clear the fresh listing holds them all");
  CheckEq(f.Reads(), "1 fetches, 4 loads", "following three pages of two tables");
  CheckEq(Tables(f.t, "sales"), "orders;t0;t1;t2;t3", "and lists them");
}

FED_TEST(TableLifecycleACompoundS3TablesNamespaceFetchesThroughItsOwnCatalog) {
  FedTestDB t;
  MockAthena athena(t);
  AddS3TablesGoodsBucket(athena);
  AddOrders(athena);
  FastPolling(t);
  t.Query("SET catalog_error_max_schemas = 0");
  AttachAthena(t, "S3Tables '*'");
  const string schema =
      t.Scalar("SELECT schema_name FROM duckdb_schemas() WHERE database_name = 'ath' AND schema_name LIKE '%goods%'");
  Check(!schema.empty(), "the table bucket's namespace is a compound schema");
  CheckEq(t.Scalar("SELECT count(*) FROM ath.\"" + schema + "\".region_targets"), "3", "its table reads");
  const auto loads = athena.Count("ListTableMetadata");
  athena.AddTable("tour", Table("late", {{"id", "bigint"}}), "SELECT 4::BIGINT AS id", "s3tablescatalog/goods",
                  "s3tablescatalog/goods");
  CheckEq(t.Scalar("SELECT id FROM ath.\"" + schema + "\".late"), "4",
          "a table created after the listing in the compound namespace is found by a read of its own");
  Check(athena.Count("ListTableMetadata") == loads && athena.Count("GetTableMetadata") == 1,
        "one read through its own catalog and no listing");
  Check(Contains(athena.Bodies("GetTableMetadata").back(), "\"CatalogName\":\"s3tablescatalog/goods\"") &&
            Contains(athena.Bodies("GetTableMetadata").back(), "\"DatabaseName\":\"tour\""),
        "which names the table bucket's catalog and database: " + athena.Bodies("GetTableMetadata").back());
}

FED_TEST(TableLifecycleAnAthenaQueryBodyNamesANewTableWithoutALocalLookup) {
  LoadedSales f;
  f.Appears("returns");
  CheckEq(f.t.Scalar("SELECT count(*) FROM athena_query('ath', 'SELECT id FROM sales.returns')"), "1",
          "a statement shipped as text reads a table created after the listing");
  CheckEq(f.Reads(), "0 fetches, 1 loads", "without a local lookup of the name");
}

FED_TEST(TableLifecycleARelationBoundOutsideAStatementBindsOnItsSecondTry) {
  LoadedSales f;
  f.Appears("returns");
  string error;
  try {
    f.t.con.RelationFromQuery(RETURNS);
  } catch (std::exception &ex) {
    error = ex.what();
  }
  Check(Contains(error, "run the statement again"),
        "a relation bound outside a statement cannot bind again by itself, so its first try reports the admission: " +
            error);
  CheckEq(f.Fetches(), "1", "which read the table on its own");
  Check(f.t.con.RelationFromQuery(RETURNS) != nullptr, "and the second try binds");
  CheckEq(f.Fetches(), "1", "without another read");
}

FED_TEST(TableLifecycleDirectTableApisBindAfterSqlDiscovery) {
  for (const bool managed : {false, true}) {
    for (const bool single : {false, true}) {
      for (const bool explicit_transaction : {false, true}) {
        const string label = string(managed ? "managed" : "bucket") + (single ? ", single" : ", listed") +
                             (explicit_transaction ? ", transaction" : ", autocommit");
        AttachedWorkGroup f(managed, {string("SET athena_lazy_schema_listing = ") + (single ? "true" : "false"),
                                      string("SET athena_single_table_lookup = ") + (single ? "true" : "false"),
                                      "SET catalog_error_max_schemas = 0"});
        CheckEq(f.t.Scalar(ORDERS), "3", label + ": the initial table is readable");
        f.athena.AddTable("sales", Table("returns", {{"id", "bigint"}}), "SELECT 9::BIGINT AS id");
        f.athena.AddTable("sales", Table("returns_info", {{"id", "bigint"}}), "SELECT 10::BIGINT AS id");
        if (explicit_transaction) {
          f.t.Query("BEGIN");
        }
        CheckEq(f.t.Scalar(RETURNS), "9", label + ": SQL discovers the new table");
        for (idx_t attempt = 0; attempt < 2; attempt++) {
          try {
            auto relation = f.t.con.Table(Identifier("ath"), Identifier("sales"), Identifier("returns"));
            Check(relation && relation->Columns().size() == 1,
                  label + ": Table binds using metadata discovered by SQL");
          } catch (const std::exception &ex) {
            Check(false, label + ": Table rejected the new table: " + ex.what());
          }
        }
        CheckEq(f.t.Scalar("SELECT id FROM ath.sales.returns_info"), "10",
                label + ": SQL discovers the other new table");
        try {
          auto table = f.t.con.TableInfo(Identifier("ath"), Identifier("sales"), Identifier("returns_info"));
          Check(table && table->columns.size() == 1, label + ": TableInfo returns metadata discovered by SQL");
        } catch (const std::exception &ex) {
          Check(false, label + ": TableInfo rejected the new table: " + ex.what());
        }
        CheckEq(f.t.Scalar("SELECT 1"), "1", label + ": the transaction remains usable");
        if (explicit_transaction) {
          f.t.Query("ROLLBACK");
        }
      }
    }
  }
}

FED_TEST(TableLifecycleNameExtractionDoesNotReadNewTableMetadata) {
  for (const bool single : {false, true}) {
    AttachedWorkGroup f(false, {string("SET athena_lazy_schema_listing = ") + (single ? "true" : "false"),
                                string("SET athena_single_table_lookup = ") + (single ? "true" : "false"),
                                "SET catalog_error_max_schemas = 0"});
    f.t.Query(ORDERS);
    f.athena.AddTable("sales", Table("returns", {{"id", "bigint"}}), "SELECT 9::BIGINT AS id");
    const auto fetches = f.athena.Count("GetTableMetadata");
    const auto listings = f.athena.Count("ListTableMetadata");
    Check(f.t.con.GetTableNames(RETURNS, true).size() == 1, "name extraction reports the table reference");
    Check(f.athena.Count("GetTableMetadata") == fetches, "name extraction does not read the table metadata");
    Check(f.athena.Count("ListTableMetadata") == listings, "name extraction does not refresh the table listing");
  }
}

namespace {

struct ShippedSales {
  static FixtureOptions Options() {
    FixtureOptions options;
    options.large_catalog_settings = true;
    return options;
  }
  ShippedSales() : t(Options()), athena(t) {
    WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, true);
    AddOrders(athena);
    FastPolling(t);
    t.Query("SET catalog_error_max_schemas = 0");
    AttachAthena(t);
  }
  string Fetches() { return fedtest::Fetches(athena); }
  FedTestDB t;
  MockAthena athena;
};

}

FED_TEST(TableLifecycleShippedSettingsAFilePathUnderUseReadsNoTable) {
  ShippedSales f;
  ProbeFile probe;
  f.t.Query("USE ath.sales");
  CheckEq(f.t.Scalar("SELECT count(*) FROM orders"), "3", "a bare table name reads under USE of a lazy catalog");
  const auto fetches = f.Fetches();
  const auto databases = f.athena.Count("GetDatabase");
  CheckEq(f.t.Scalar("SELECT count(*) FROM " + probe.Quoted()), "1", "so does a file");
  CheckEq(f.t.Scalar("SELECT count(*) FROM read_csv(" + probe.Quoted() + ")"), "1", "and a table function");
  CheckEq(f.Fetches(), fetches, "with neither name read as a table");
  CheckEq(std::to_string(f.athena.Count("GetDatabase") - databases), "0", "and no database asked for");
}

FED_TEST(TableLifecycleShippedSettingsTheNamespaceInUseIsReadBeforeTheMainDatabase) {
  ShippedSales f;
  f.athena.AddTable("main", Table("orders", {{"id", "bigint"}}), "SELECT 9::BIGINT AS id");
  f.t.Query("USE ath.sales");
  CheckEq(f.t.Scalar("SELECT count(*) FROM orders"), "3",
          "a bare name under USE reads the namespace in use, not the main database that also has the table");
  CheckEq(ReadsOf(f.athena), "2 fetches, 0 loads",
          "with one read of each database the search path names, as the engine's pushdown asks main first");
  CheckEq(f.t.Scalar("SELECT count(*) FROM main.orders"), "1", "the main database's table is read when it is named");
}

FED_TEST(TableLifecycleShippedSettingsAHeldTableOfTheMainDatabaseDoesNotShadowTheNamespaceInUse) {
  ShippedSales f;
  f.athena.AddTable("main", Table("orders", {{"id", "bigint"}}), "SELECT 9::BIGINT AS id");
  f.t.Query("USE ath.sales");
  CheckEq(f.t.Scalar("SELECT count(*) FROM main.orders"), "1", "the main database's table is read when it is named");
  CheckEq(f.t.Scalar("SELECT count(*) FROM orders"), "3",
          "a bare name under USE reads the namespace in use before the held table of the main database answers");
  CheckEq(ReadsOf(f.athena), "3 fetches, 0 loads",
          "the held table re-read once in the next transaction, then the namespace in use read once");
}

FED_TEST(TableLifecycleShippedSettingsATableIsReadWhenAStatementGivesUpOnIt) {
  ShippedSales f;
  CheckEq(f.t.Scalar(ORDERS), "3", "the first reference of a database reads its table with the database's lookup");
  CheckEq(ReadsOf(f.athena), "1 fetches, 0 loads", "with one read and no listing");
  CheckEq(f.t.Scalar(ORDERS), "3", "the next statement finds the entry");
  CheckEq(ReadsOf(f.athena), "2 fetches, 0 loads", "and re-reads its definition once per transaction");
  f.athena.AddTable("sales", Table("returns", {{"id", "bigint"}}), "SELECT 9::BIGINT AS id");
  CheckEq(f.t.Scalar(RETURNS), "9",
          "a table created after the database was admitted is read when the statement gives up");
  CheckEq(ReadsOf(f.athena), "2 fetches, 1 loads",
          "through the one listing page the second unknown name of a database reads, no read of its own");
}

FED_TEST(TableLifecycleShippedSettingsARelationBoundOutsideAStatementBindsOnItsSecondTry) {
  ShippedSales f;
  Check(f.t.con.RelationFromQuery(ORDERS) != nullptr, "a relation over an unadmitted database binds on its first try");
  f.athena.AddTable("sales", Table("returns", {{"id", "bigint"}}), "SELECT 9::BIGINT AS id");
  string error;
  try {
    f.t.con.RelationFromQuery(RETURNS);
  } catch (std::exception &ex) {
    error = ex.what();
  }
  Check(Contains(error, "run the statement again"),
        "a relation over a table created after the database was admitted reports the admission on its first try: " +
            error);
  Check(f.t.con.RelationFromQuery(RETURNS) != nullptr, "and the second try binds");
}

namespace {

struct LongNames {
  static FixtureOptions Options() {
    FixtureOptions options;
    options.large_catalog_settings = true;
    return options;
  }
  explicit LongNames(bool managed) : t(Options()), athena(t) {
    WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, managed);
    AddOrders(athena);
    FastPolling(t);
    t.Query("SET catalog_error_max_schemas = 0");
    AttachAthena(t);
    CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the schema is admitted by a short name");
  }
  string Fetches() { return fedtest::Fetches(athena); }
  string Listings() { return std::to_string(athena.Count("ListTableMetadata")); }
  FedTestDB t;
  MockAthena athena;
};

}

FED_TEST(TableLifecycleShippedSettingsLongNamesRefreshOncePerTransaction) {
  for (const bool managed : {false, true}) {
    LongNames f(managed);
    const string name(130, 'n');
    const string relation = "ath.sales." + name;
    f.athena.AddTable("sales", Table(name, {{"id", "bigint"}}), "SELECT 9::BIGINT AS id");
    const auto fetches = f.Fetches();
    f.t.Query("BEGIN");
    CheckEq(f.t.Scalar("SELECT id FROM " + relation), "9", "the first reference binds through a listing");
    CheckEq(f.t.Scalar("SELECT id FROM " + relation), "9", "the held entry binds again in the same transaction");
    CheckEq(f.Listings(), "1", "the initial bind, rebind and repeated statement share one listing");
    CheckEq(f.Fetches(), fetches, "the long name is never sent to GetTableMetadata");
    f.t.Query("COMMIT");
    f.athena.DropTable("sales", name);
    f.athena.AddTable("sales", Table(name, {{"id", "bigint"}, {"added", "bigint"}}),
                      "SELECT 9::BIGINT AS id, 10::BIGINT AS added");
    CheckEq(f.t.Scalar("SELECT added FROM " + relation), "10", "the next transaction refreshes the held definition");
    CheckEq(f.Listings(), "2", "the next transaction performs one fresh listing");
    f.athena.DropTable("sales", name);
    const auto error = f.t.QueryError("SELECT id FROM " + relation);
    Check(Contains(error, "does not exist"), "a later listing retires a disappeared table: " + error);
    CheckEq(f.Listings(), "3", "a disappearance is checked once");
    CheckEq(f.Fetches(), fetches, "refresh and disappearance also avoid GetTableMetadata");
  }
}

FED_TEST(TableLifecycleShippedSettingsLongNameCollisionsRequireTheWholeListing) {
  for (const bool managed : {false, true}) {
    LongNames f(managed);
    const string lower(130, 'n');
    const string upper(130, 'N');
    f.athena.AddTable("sales", Table(lower, {{"id", "bigint"}}), "SELECT 9::BIGINT AS id");
    f.athena.databases["AwsDataCatalog"]["sales"].push_back(Table(upper, {{"v", "varchar"}}));
    f.athena.AddTable("sales", Table("returns", {{"id", "bigint"}}), "SELECT 7::BIGINT AS id");
    f.athena.page_size = 2;
    f.t.Query("BEGIN");
    CheckEq(f.t.Scalar("SELECT id FROM ath.sales.returns"), "7", "another lookup primes the first listing page");
    CheckEq(f.Listings(), "1", "that page contains only one spelling of the long name");
    const auto fetches = f.Fetches();
    const auto error = f.t.QueryError("SELECT id FROM ath.sales." + lower);
    Check(Contains(error, "disagreeing columns"), "the other page's conflicting spelling refuses the name: " + error);
    CheckEq(f.Listings(), "3", "both pages are read before the long name can be admitted");
    CheckEq(f.Fetches(), fetches, "the collision is detected without a direct metadata request");
    f.t.Query("ROLLBACK");
  }
}

FED_TEST(TableLifecyclePreparedCsvFirstUseKeepsTransaction) {
  for (const bool managed : {false, true}) {
    for (const bool single : {false, true}) {
      FedTestDB t;
      MockAthena athena(t);
      WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, managed);
      AddOrders(athena);
      FastPolling(t);
      t.Query("SET catalog_error_max_schemas = 0");
      if (!single) {
        t.Query("SET athena_single_table_lookup = false");
      }
      AttachAthena(t);
      CheckEq(t.Scalar(ORDERS), "3", "warm initial catalog");
      ProbeFile probe;
      t.Query(
          "PREPARE p AS SELECT r.id + g.a + g.b + d.id "
          "FROM read_csv($1) g, ath.sales.returns r, ath.sales.refunds d");
      athena.AddTable("sales", Table("returns", {{"id", "bigint"}}), "SELECT 9::BIGINT AS id");
      athena.AddTable("sales", Table("refunds", {{"id", "bigint"}}), "SELECT 11::BIGINT AS id");
      t.Query("BEGIN");
      auto first = t.con.Query("EXECUTE p('" + probe.path.string() + "')");
      Check(!first->HasError(), "prepared CSV first call: " + first->GetError());
      if (!first->HasError()) {
        CheckEq(Joined(RenderRows(*first)), "23", "prepared CSV correct result");
      }
      auto next = t.con.Query("SELECT 1");
      Check(!next->HasError(), "prepared CSV leaves BEGIN usable: " + next->GetError());
      auto commit = t.con.Query("COMMIT");
      Check(!commit->HasError(), "prepared CSV commits: " + commit->GetError());
    }
  }
}

FED_TEST(TableLifecyclePreparedCsvCaptureResetsAcrossQueries) {
  for (const bool managed : {false, true}) {
    for (const bool single : {false, true}) {
      FedTestDB t;
      MockAthena athena(t);
      WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, managed);
      AddOrders(athena);
      FastPolling(t);
      t.Query("SET catalog_error_max_schemas = 0");
      if (!single) {
        t.Query("SET athena_single_table_lookup = false");
      }
      AttachAthena(t);
      CheckEq(t.Scalar(ORDERS), "3", "warm initial catalog");
      for (int round = 0; round < 2; ++round) {
        ProbeFile probe;
        std::ofstream(probe.path) << "a,b\n" << (round + 1) * 10 << ",2\n";
        const auto suffix = std::to_string(round);
        const auto first_name = "returns" + suffix;
        const auto second_name = "refunds" + suffix;
        const auto prepared = "p" + suffix;
        t.Query("PREPARE " + prepared +
                " AS SELECT r.id + g.a + g.b + d.id "
                "FROM read_csv($filename) g, ath.sales." +
                first_name + " r, ath.sales." + second_name + " d");
        athena.AddTable("sales", Table(first_name, {{"id", "bigint"}}), "SELECT 9::BIGINT AS id");
        athena.AddTable("sales", Table(second_name, {{"id", "bigint"}}), "SELECT 11::BIGINT AS id");
        t.Query("BEGIN");
        auto result = t.con.Query("EXECUTE " + prepared + "(filename := " + probe.Quoted() + ")");
        Check(!result->HasError(), "nested named CSV call: " + result->GetError());
        if (!result->HasError()) {
          CheckEq(Joined(RenderRows(*result)), std::to_string(32 + round * 10), "current query filename is retained");
        }
        auto next = t.con.Query("SELECT 1");
        Check(!next->HasError(), "query leaves BEGIN usable: " + next->GetError());
        auto commit = t.con.Query("COMMIT");
        Check(!commit->HasError(), "query commits: " + commit->GetError());
      }
    }
  }
}

FED_TEST(TableLifecycleBindStatementDoesNotFetchFileMetadata) {
  ProbeFile probe;
  for (const bool single : {false, true}) {
    AttachedWorkGroup f(false, {string("SET athena_lazy_schema_listing = ") + (single ? "true" : "false"),
                                string("SET athena_single_table_lookup = ") + (single ? "true" : "false"),
                                "SET catalog_error_max_schemas = 0"});
    f.t.Query(ORDERS);
    f.t.Query("USE ath.sales");
    RefuseFetches(f.athena);
    const auto before = Fetches(f.athena);
    duckdb::Parser parser(f.t.Context());
    parser.ParseQuery("SELECT count(*) FROM " + probe.Quoted());
    try {
      auto signature = f.t.Context().BindStatement(std::move(parser.statements[0]));
      Check(signature.names.size() == 1, "BindStatement can inspect a local file");
    } catch (const std::exception &ex) {
      Check(false, string("BindStatement rejected the local file: ") + ex.what());
    }
    CheckEq(Fetches(f.athena), before, "BindStatement does not fetch a file name from Athena");
  }
}

FED_TEST(TableLifecycleSessionVariableCsvKeepsTransaction) {
  for (const bool managed : {false, true}) {
    for (const bool single : {false, true}) {
      AttachedWorkGroup f(managed, {string("SET athena_single_table_lookup = ") + (single ? "true" : "false"),
                                    "SET catalog_error_max_schemas = 0"});
      CheckEq(f.t.Scalar(ORDERS), "3", "warm the original catalog");
      for (int round = 0; round < 2; ++round) {
        ProbeFile file;
        std::ofstream(file.path) << "a,b\n" << (round + 1) * 10 << ",2\n";
        const auto first_name = "variable_returns" + std::to_string(round);
        const auto second_name = "variable_refunds" + std::to_string(round);
        f.athena.AddTable("sales", Table(first_name, {{"id", "bigint"}}), "SELECT 9::BIGINT AS id");
        f.athena.AddTable("sales", Table(second_name, {{"id", "bigint"}}), "SELECT 11::BIGINT AS id");
        f.t.Query("SET VARIABLE filename = " + file.Quoted());
        f.t.Query("BEGIN");
        auto result = f.t.con.Query("SELECT r.id + g.a + g.b + d.id FROM ath.sales." + first_name +
                                    " r, read_csv($filename) g, ath.sales." + second_name + " d");
        Check(!result->HasError(), "the session-variable CSV join answers on its first call: " + result->GetError());
        if (!result->HasError()) {
          CheckEq(Joined(RenderRows(*result)), std::to_string(32 + round * 10),
                  "the current variable supplies the file");
        }
        auto next = f.t.con.Query("SELECT 1");
        Check(!next->HasError() && Joined(RenderRows(*next)) == "1",
              "the transaction remains usable without rollback: " + next->GetError());
        auto commit = f.t.con.Query("COMMIT");
        Check(!commit->HasError(), "the transaction commits: " + commit->GetError());
        bool local_file = true;
        for (const auto &submission : f.athena.Submissions()) {
          local_file =
              local_file && !Contains(submission.query, "read_csv") && !Contains(submission.query, file.path.string());
        }
        Check(local_file, "the CSV remains local");
      }
    }
  }
}

FED_TEST(TableLifecycleExplicitCsvParametersOverrideSessionVariables) {
  for (const bool explicit_null : {false, true}) {
    AttachedWorkGroup f(true, {"SET athena_single_table_lookup = true", "SET catalog_error_max_schemas = 0"});
    CheckEq(f.t.Scalar(ORDERS), "3", "warm the original catalog");
    ProbeFile backup;
    ProbeFile chosen;
    std::ofstream(chosen.path) << "a,b\n10,2\n";
    f.t.Query("SET VARIABLE filename = '" + chosen.path.string() + ".absent'");
    f.athena.AddTable("sales", Table("returns", {{"id", "bigint"}}), "SELECT 9::BIGINT AS id");
    f.athena.AddTable("sales", Table("refunds", {{"id", "bigint"}}), "SELECT 11::BIGINT AS id");
    duckdb::identifier_map_t<duckdb::BoundParameterData> values;
    values.emplace("filename",
                   duckdb::BoundParameterData(explicit_null ? duckdb::Value() : duckdb::Value(chosen.path.string())));
    auto result = f.t.con.Submit(
        "SELECT r.id + g.a + g.b + d.id FROM ath.sales.returns r, "
        "read_csv(COALESCE($filename, " +
            backup.Quoted() + ")) g, ath.sales.refunds d",
        values);
    Check(!result->HasError(), "the explicit parameter wins during first-use admission: " + result->GetError());
    if (!result->HasError()) {
      CheckEq(Joined(RenderRows(*result)), explicit_null ? "23" : "32",
              explicit_null ? "explicit NULL selects the SQL fallback" : "the explicit value selects its file");
    }
  }
}

FED_TEST(TableLifecyclePreparedCsvUsesTheCurrentSessionVariable) {
  AttachedWorkGroup f(true, {"SET athena_single_table_lookup = true", "SET catalog_error_max_schemas = 0"});
  CheckEq(f.t.Scalar(ORDERS), "3", "warm the original catalog");
  ProbeFile first;
  ProbeFile second;
  std::ofstream(second.path) << "a,b\n10,2\n";
  f.t.Query("SET VARIABLE filename = '" + first.path.string() + ".absent'");
  f.t.Query(
      "PREPARE variable_csv AS SELECT r.id + g.a + g.b + d.id "
      "FROM read_csv($filename) g, ath.sales.returns r, ath.sales.refunds d");
  f.athena.AddTable("sales", Table("returns", {{"id", "bigint"}}), "SELECT 9::BIGINT AS id");
  f.athena.AddTable("sales", Table("refunds", {{"id", "bigint"}}), "SELECT 11::BIGINT AS id");
  f.t.Query("SET VARIABLE filename = " + second.Quoted());
  CheckEq(f.t.Scalar("EXECUTE variable_csv"), "32", "EXECUTE uses the variable set after PREPARE");
  f.t.Query("SET VARIABLE filename = " + first.Quoted());
  CheckEq(f.t.Scalar("EXECUTE variable_csv"), "23", "the next execution reads the variable again");
}
