// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <atomic>

#include "engine/catalog.hpp"
#include "mock_athena.hpp"

using namespace fedtest;
using std::string;

namespace {

const string ICE_FILL =
    "SELECT 1 AS id, TIME '12:34:56.789' AS tm, '6ba7b810-9dad-11d1-80b4-00c04fd430c8'::UUID AS u, TIMESTAMP "
    "'2024-01-02 03:04:05' AS ts";
const char GLUE_DECLARED[] = "id:INTEGER;tm:VARCHAR;u:VARCHAR;ts:TIMESTAMP";
const char ENGINE_DECLARED[] = "id:INTEGER;tm:TIME;u:UUID;ts:TIMESTAMP";
const char ENGINE_DESCRIBED[] = "id|INTEGER;tm|TIME;u|UUID;ts|TIMESTAMP";
const char DESCRIBED[] = "SELECT column_name || '|' || column_type FROM (DESCRIBE ath.ice.lifecycle)";
const char READ[] = "SELECT id, tm, u, ts FROM ath.ice.lifecycle WHERE id = 1";
const char ICEBERG[] = "{\"table_type\":\"iceberg\"}";
const duckdb::vector<MockColumn> GLUE_COLUMNS = {{"id", "int"}, {"tm", "string"}, {"u", "string"}, {"ts", "timestamp"}};

MockTable Lifecycle(const string &name = "lifecycle") {
  MockTable table;
  table.name = name;
  table.columns = GLUE_COLUMNS;
  table.parameters_json = ICEBERG;
  return table;
}

string Route(bool customer_bucket) { return customer_bucket ? "customer bucket: " : "managed results: "; }

string Rendered(duckdb::Connection &con, const string &sql) {
  auto result = con.Query(sql);
  if (result->HasError()) {
    return "error: " + result->GetError();
  }
  string types;
  for (const auto &type : LocalTypesOf(*result)) {
    types += (types.empty() ? "" : ";") + type;
  }
  return Joined(RenderRows(*result)) + "|" + types;
}

struct TypedTable {
  explicit TypedTable(bool customer_bucket = false) : athena(t), route(Route(customer_bucket)) {
    WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, !customer_bucket);
    athena.Gen("SET arrow_lossless_conversion = true");
    athena.AddTable("ice", Lifecycle(), ICE_FILL);
    FastPolling(t);
    t.Query("CALL enable_logging('athena')");
    AttachAthena(t);
    CheckEq(Declared(), GLUE_DECLARED, route + "before any bind the catalog shows the Glue types");
    CheckEq(t.Described("ath.ice.lifecycle"), ENGINE_DESCRIBED, route + "the first bind reads the engine's types");
    CheckEq(Declared(), ENGINE_DECLARED, route + "and the catalog adopts them");
    typed = Executions();
    Check(typed == 1, route + "through one execution: " + SubmittedQueries(athena));
  }
  void Admit(const string &name = "late") {
    athena.AddTable("ice", Table(name, {{"id", "bigint"}}), "SELECT 1::BIGINT AS id");
    CheckEq(t.Scalar("SELECT id FROM ath.ice." + name), "1",
            route + "a table created after the listing is admitted by a read of its own metadata");
    CheckEq(ListingReads(athena), "1 listings, 1 schema loads", route + "without listing the namespace again");
  }
  string Declared(const string &table = "lifecycle") { return DeclaredColumns(t, table); }
  string Read() { return Rendered(t.con, READ); }
  size_t Executions() { return athena.Submissions().size(); }
  FedTestDB t;
  MockAthena athena;
  string route;
  size_t typed = 0;
};

}

FED_TEST(TypeCarryOverAnAdmissionLeavesTheAdoptedTypesInPlace) {
  for (const bool customer_bucket : {false, true}) {
    TypedTable f(customer_bucket);
    const auto &route = f.route;
    const auto before = f.Read();
    const auto first = f.Executions();
    CheckEq(f.Read(), before, route + "a repeated read answers the same");
    const auto repeat = f.Executions() - first;
    f.Admit();
    CheckEq(f.Declared(), ENGINE_DECLARED, route + "the typed table still shows the adopted types");
    const auto described = f.Executions();
    CheckEq(f.t.Described("ath.ice.lifecycle"), ENGINE_DESCRIBED, route + "DESCRIBE answers the engine's types");
    Check(f.Executions() == described, route + "without a typing execution: " + SubmittedQueries(f.athena));
    const auto read = f.Executions();
    CheckEq(f.Read(), before, route + "a read answers as it did before the admission");
    Check(f.Executions() - read == repeat, route + "at the cost of a repeated read, " + std::to_string(repeat) +
                                               " execution(s): " + SubmittedQueries(f.athena));
  }
}

FED_TEST(TypeCarryOverTypesAdoptedWhileATableIsReadOnItsOwnAreKept) {
  FedTestDB t;
  MockAthena athena(t);
  WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, true);
  athena.Gen("SET arrow_lossless_conversion = true");
  athena.AddTable("ice", Lifecycle(), ICE_FILL);
  FastPolling(t);
  AttachAthena(t);
  CheckEq(DeclaredColumns(t, "lifecycle"), GLUE_DECLARED, "the namespace is listed before its table is typed");
  athena.AddTable("ice", Table("late", {{"id", "bigint"}}), "SELECT 1::BIGINT AS id");
  std::atomic<bool> typed{false};
  athena.on_rpc = [&](const string &op, const RecordedRequest &) {
    if (op == "GetTableMetadata" && !typed.exchange(true)) {
      CheckEq(t.Described("ath.ice.lifecycle"), ENGINE_DESCRIBED,
              "another connection types the table while the read of the new one is in flight");
    }
  };
  duckdb::Connection reading(t.db);
  const auto answer = Answer(reading, "SELECT id FROM ath.ice.late");
  athena.on_rpc = nullptr;
  Check(typed.load(), "the new table was read on its own");
  CheckEq(answer, "1", "and found");
  CheckEq(DeclaredColumns(t, "lifecycle"), ENGINE_DECLARED, "and the types adopted meanwhile are kept");
}

FED_TEST(TypeCarryOverASecondConnectionReadsTheAdoptedTypesAfterAnAdmission) {
  for (const bool customer_bucket : {false, true}) {
    TypedTable f(customer_bucket);
    f.Admit();
    duckdb::Connection other(f.t.db);
    auto described = other.Query(DESCRIBED);
    Check(!described->HasError() && Joined(RenderRows(*described)) == ENGINE_DESCRIBED,
          f.route + "a second connection describes the typed table with the adopted types: " + described->GetError());
    Check(f.Executions() == f.typed + 1,
          f.route + "with the admitted table's read as the only execution since: " + SubmittedQueries(f.athena));
  }
}

FED_TEST(TypeCarryOverAnAdmittedTableReadsItsEngineTypesOnce) {
  for (const bool customer_bucket : {false, true}) {
    TypedTable f(customer_bucket);
    const auto &route = f.route;
    f.athena.AddTable("ice", Lifecycle("later"), ICE_FILL);
    CheckEq(f.t.Described("ath.ice.later"), ENGINE_DESCRIBED,
            route + "a table created after the listing is admitted and its first bind reads the engine's types");
    Check(f.athena.Count("GetTableMetadata") == 1 && f.Executions() == f.typed + 1,
          route + "through one read of its metadata and one typing execution: " + SubmittedQueries(f.athena));
    CheckEq(f.Declared("later"), ENGINE_DECLARED, route + "which the catalog adopts");
    CheckEq(f.t.Described("ath.ice.later"), ENGINE_DESCRIBED, route + "DESCRIBE answers them again");
    duckdb::Connection other(f.t.db);
    auto described = other.Query("SELECT column_name || '|' || column_type FROM (DESCRIBE ath.ice.later)");
    Check(!described->HasError() && Joined(RenderRows(*described)) == ENGINE_DESCRIBED,
          route + "as does a second connection: " + described->GetError());
    Check(f.Executions() == f.typed + 1, route + "without another typing execution: " + SubmittedQueries(f.athena));
  }
}

FED_TEST(TypeCarryOverAnAdmittedTableIsReadWithoutATypingExecution) {
  for (const bool customer_bucket : {false, true}) {
    TypedTable f(customer_bucket);
    f.athena.AddTable("ice", Lifecycle("other"), ICE_FILL);
    ClearAthenaCache(f.t);
    const auto before = f.Executions();
    const auto expected = Rendered(f.t.con, "SELECT id, tm, u, ts FROM ath.ice.other WHERE id = 1");
    const auto listed_read = f.Executions() - before;
    f.athena.AddTable("ice", Lifecycle("later"), ICE_FILL);
    const auto start = f.Executions();
    CheckEq(Rendered(f.t.con, "SELECT id, tm, u, ts FROM ath.ice.later WHERE id = 1"), expected,
            f.route + "a read of a table created after the listing answers like a listed table's");
    Check(
        f.athena.Count("GetTableMetadata") == 1 && f.Executions() - start == listed_read &&
            !Contains(SubmittedQueries(f.athena), "ice.later WHERE 1 = 0"),
        f.route + "through one read of its metadata and the " + std::to_string(listed_read) +
            " execution(s) a listed table's first read takes, with no typing execution: " + SubmittedQueries(f.athena));
  }
}

FED_TEST(TypeCarryOverPrepareOverAnAdmittedTableSubmitsWhatPrepareOverAListedTableSubmits) {
  for (const bool customer_bucket : {false, true}) {
    TypedTable f(customer_bucket);
    f.athena.AddTable("ice", Lifecycle("other"), ICE_FILL);
    ClearAthenaCache(f.t);
    const auto before = f.Executions();
    Check(!f.t.Query("PREPARE q AS SELECT id, tm, u, ts FROM ath.ice.other WHERE id = 1")->HasError(),
          f.route + "PREPARE over a listed table awaiting its engine types");
    const auto listed_prepare = f.Executions() - before;
    f.athena.AddTable("ice", Lifecycle("later"), ICE_FILL);
    const auto start = f.Executions();
    Check(!f.t.Query("PREPARE p AS SELECT id, tm, u, ts FROM ath.ice.later WHERE id = 1")->HasError(),
          f.route + "PREPARE over a table created after the listing");
    Check(f.athena.Count("GetTableMetadata") == 1 && f.Executions() - start == listed_prepare,
          f.route + "reads its metadata once and submits what the listed table's PREPARE submitted, " +
              std::to_string(listed_prepare) + ": " + SubmittedQueries(f.athena));
    CheckEq(Rendered(f.t.con, "EXECUTE p"), Rendered(f.t.con, "EXECUTE q"), f.route + "and EXECUTE answers alike");
  }
}

FED_TEST(TypeCarryOverAnInterruptInsideTheAdmissionBindLeavesTheNextBindItsTyping) {
  TypedTable f(true);
  f.athena.AddTable("ice", Lifecycle("other"), ICE_FILL);
  ClearAthenaCache(f.t);
  CheckEq(f.Declared("other"), GLUE_DECLARED, "a listed table awaits its engine types");
  f.athena.AddTable("ice", Table("returns", {{"id", "bigint"}}), "SELECT 9::BIGINT AS id");
  f.athena.AddTable("ice", Table("refunds", {{"id", "bigint"}}), "SELECT 9::BIGINT AS id");
  f.t.Query("PREPARE p AS SELECT count(*) FROM range($1) g, ath.ice.returns r, ath.ice.refunds d");
  int fetches = 0;
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
    if (op == "GetTableMetadata" && ++fetches == 1) {
      f.t.con.Interrupt();
    }
  };
  const auto error = f.t.QueryError("EXECUTE p(3)");
  Check(Contains(error, "Interrupt"), "an interrupt during the admission's reads fails the statement: " + error);
  f.athena.on_rpc = nullptr;
  auto relation = f.t.con.RelationFromQuery("SELECT tm FROM ath.ice.other");
  CheckEq(relation->Columns()[0].Type().ToString(), "TIME",
          "a relation bound right after it, outside any statement, still reads the engine's types");
  CheckEq(f.t.Scalar("EXECUTE p(3)"), "3", "and the next run binds");
}

FED_TEST(TypeCarryOverAnAdmittedTableIsListedAfreshAfterTheClearCall) {
  TypedTable f;
  f.athena.AddTable("ice", Lifecycle("later"), ICE_FILL);
  CheckEq(f.t.Described("ath.ice.later"), ENGINE_DESCRIBED, "an admitted table reads its engine types");
  ClearAthenaCache(f.t);
  CheckEq(f.Declared("later"), GLUE_DECLARED, "after CALL athena_clear_cache() the fresh listing shows its Glue types");
  CheckEq(f.t.Described("ath.ice.later"), ENGINE_DESCRIBED, "and the next bind reads the engine's types");
  Check(f.athena.Count("GetTableMetadata") == 1, "the fresh listing has the table, so it is not read on its own again");
}

FED_TEST(TypeCarryOverATableDroppedAndRecreatedBehindTheCatalogIsAdmittedWithTheCarriedTypes) {
  TypedTable f;
  f.athena.DropTable("ice", "lifecycle");
  Rediscover(f.t);
  Check(!Contains(Tables(f.t, "ice"), "lifecycle"),
        "a relist after the table was dropped behind the catalog leaves it out: " + Tables(f.t, "ice"));
  f.athena.AddTable("ice", Lifecycle(), ICE_FILL);
  CheckEq(f.t.Described("ath.ice.lifecycle"), ENGINE_DESCRIBED,
          "re-created behind the catalog, a reference admits it with the types carried over the relist");
  CheckEq(f.Declared(), ENGINE_DECLARED, "which the catalog shows");
  Check(f.athena.Count("GetTableMetadata") == 1 && f.Executions() == f.typed,
        "through one read of its metadata and no typing execution: " + SubmittedQueries(f.athena));
}

FED_TEST(TypeCarryOverTheClearCallDropsThem) {
  TypedTable f;
  ClearAthenaCache(f.t);
  CheckEq(f.Declared(), GLUE_DECLARED, "after CALL athena_clear_cache() the catalog shows the Glue types again");
  CheckEq(f.t.Described("ath.ice.lifecycle"), ENGINE_DESCRIBED, "and the next bind reads the engine's types");
  Check(f.Executions() == f.typed + 1, "through one more typing execution: " + SubmittedQueries(f.athena));
}

FED_TEST(TypeCarryOverATableListedWithoutColumnsKeepsItsEngineDeclarationAcrossAnAdmission) {
  AttachedWorkGroup f(true);
  MockTable ledger;
  ledger.name = "ledger";
  ledger.parameters_json =
      "{\"table_type\":\"ICEBERG\",\"metadata_location\":\"s3://warehouse/ledger/metadata/00000-a.metadata.json\"}";
  f.athena.AddTable("sales", ledger, "SELECT 5::INTEGER AS id, 'five' AS name");
  CheckEq(f.t.Described("ath.sales.ledger"), "id|INTEGER;name|VARCHAR", "the engine declares the columns");
  Check(f.athena.Submissions().size() == 1, "through one execution: " + SubmittedQueries(f.athena));
  f.athena.AddTable("sales", Table("late", {{"id", "bigint"}}), "SELECT 1::BIGINT AS id");
  CheckEq(f.t.Scalar("SELECT id FROM ath.sales.late"), "1", "a table created after the listing is admitted");
  CheckEq(DeclaredColumns(f.t, "ledger"), "id:INTEGER;name:VARCHAR",
          "and the column-less table keeps the columns the engine declared");
  duckdb::Connection other(f.t.db);
  auto described = other.Query("SELECT column_name || '|' || column_type FROM (DESCRIBE ath.sales.ledger)");
  Check(!described->HasError() && Joined(RenderRows(*described)) == "id|INTEGER;name|VARCHAR",
        "which another connection describes: " + described->GetError());
  Check(f.athena.Submissions().size() == 2,
        "without declaring them again, the admitted table's read being the only execution since: " +
            SubmittedQueries(f.athena));
  CheckEq(f.t.Scalar("SELECT name FROM ath.sales.ledger WHERE id = 5"), "five", "and the table reads");
}

FED_TEST(TypeCarryOverAHiveTableKeepsItsDiscoveredTimestampTypesAcrossAnAdmission) {
  AttachedWorkGroup f(false);
  f.athena.AddTable("sales", Table("stamps", {{"id", "int"}, {"ts", "timestamp"}}),
                    "SELECT 1::INTEGER AS id, TIMESTAMP '2024-01-02 03:04:05' AS ts");
  NoPushdown(f.t);
  const string read = "SELECT ts FROM ath.sales.stamps";
  CheckEq(f.t.Scalar(read), "2024-01-02 03:04:05", "a Hive table with a timestamp column reads");
  const auto first = f.athena.Submissions().size();
  CheckEq(f.t.Scalar(read), "2024-01-02 03:04:05", "and reads again");
  const auto repeat = f.athena.Submissions().size() - first;
  f.athena.AddTable("sales", Table("late", {{"id", "bigint"}}), "SELECT 1::BIGINT AS id");
  CheckEq(f.t.Scalar("SELECT id FROM ath.sales.late"), "1", "a table created after the listing is admitted");
  const auto before = f.athena.Submissions().size();
  CheckEq(f.t.Scalar(read), "2024-01-02 03:04:05", "after the admission the table reads");
  Check(f.athena.Submissions().size() - before == repeat,
        "at the cost of a repeated read, without reading its types again: " + SubmittedQueries(f.athena));
}

FED_TEST(TypeCarryOverAFailedHiveTypingReadStaysUntilTheClear) {
  AttachedWorkGroup f(false);
  f.athena.AddTable("sales", Table("stamps", {{"id", "int"}, {"ts", "timestamp"}}),
                    "SELECT 1::INTEGER AS id, TIMESTAMP '2024-01-02 03:04:05' AS ts");
  f.athena.force_state = "FAILED";
  f.athena.force_reason = "service outage";
  CheckEq(f.t.Described("ath.sales.stamps"), "id|INTEGER;ts|TIMESTAMP",
          "while the type query fails a Hive table keeps its Glue declaration");
  Check(f.athena.Submissions().size() == 1, "after one failed type query: " + SubmittedQueries(f.athena));
  f.athena.force_state.clear();
  f.athena.force_reason.clear();
  f.athena.AddTable("sales", Table("late", {{"id", "bigint"}}), "SELECT 1::BIGINT AS id");
  CheckEq(f.t.Scalar("SELECT id FROM ath.sales.late"), "1", "a table created after the listing is admitted");
  CheckEq(f.t.Described("ath.sales.stamps"), "id|INTEGER;ts|TIMESTAMP", "the typed table keeps the Glue declaration");
  Check(f.athena.Submissions().size() == 2,
        "without asking the engine again, as the failed read promised until the catalog is attached again: " +
            SubmittedQueries(f.athena));
  ClearAthenaCache(f.t);
  CheckEq(f.t.Described("ath.sales.stamps"), "id|INTEGER;ts|TIMESTAMP", "after CALL athena_clear_cache() it binds");
  Check(f.athena.Submissions().size() == 3, "through a fresh type query: " + SubmittedQueries(f.athena));
}

FED_TEST(TypeCarryOverAViewKeepsItsBoundTypesAcrossAnAdmission) {
  AttachedWorkGroup f(false);
  auto view = Table("recent", {{"id", "bigint"}, {"ts", "timestamp"}});
  view.table_type = "VIRTUAL_VIEW";
  f.athena.AddView("sales", view, "SELECT 1::BIGINT AS id, TIMESTAMP '2024-01-02 03:04:05' AS ts");
  NoPushdown(f.t);
  const string read = "SELECT ts FROM ath.sales.recent";
  CheckEq(f.t.Scalar(read), "2024-01-02 03:04:05", "a view with a timestamp column reads");
  const auto first = f.athena.Submissions().size();
  CheckEq(f.t.Scalar(read), "2024-01-02 03:04:05", "and reads again");
  const auto repeat = f.athena.Submissions().size() - first;
  f.athena.AddTable("sales", Table("late", {{"id", "bigint"}}), "SELECT 1::BIGINT AS id");
  CheckEq(f.t.Scalar("SELECT id FROM ath.sales.late"), "1", "a table created after the listing is admitted");
  const auto before = f.athena.Submissions().size();
  CheckEq(f.t.Scalar(read), "2024-01-02 03:04:05", "after the admission the view reads");
  Check(f.athena.Submissions().size() - before == repeat,
        "at the cost of a repeated read, since the admission leaves the view's binding alone: " +
            SubmittedQueries(f.athena));
}
