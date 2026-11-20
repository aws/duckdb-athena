// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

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

MockTable Lifecycle(duckdb::vector<MockColumn> columns = GLUE_COLUMNS, const string &parameters = ICEBERG) {
  MockTable table;
  table.name = "lifecycle";
  table.columns = std::move(columns);
  table.parameters_json = parameters;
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
  void Recreate(duckdb::vector<MockColumn> columns, const string &fill, const string &parameters = ICEBERG) {
    athena.DropTable("ice", "lifecycle");
    athena.AddTable("ice", Lifecycle(std::move(columns), parameters), fill);
  }
  void Miss() {
    athena.AddTable("ice", Table("late", {{"id", "bigint"}}), "SELECT 1::BIGINT AS id");
    Check(Contains(t.QueryError("SELECT * FROM ath.ice.nope"), "does not exist"),
          route + "a miss in the namespace lists its tables again and finds a table created since");
  }
  string Declared() { return DeclaredColumns(t, "lifecycle"); }
  string Read() { return Rendered(t.con, READ); }
  size_t Executions() { return athena.Submissions().size(); }
  size_t Carried() { return LogLines(t, "Athena: table lifecycle of namespace ice keeps").size(); }
  FedTestDB t;
  MockAthena athena;
  string route;
  size_t typed = 0;
};

string Replaced(const string &text, const string &from, const string &to) {
  return duckdb::StringUtil::Replace(text, from, to);
}

}

FED_TEST(TypeCarryOverAReReadKeepsTheAdoptedTypes) {
  for (const bool customer_bucket : {false, true}) {
    TypedTable f(customer_bucket);
    const auto &route = f.route;
    const auto before = f.Read();
    const auto first = f.Executions();
    CheckEq(f.Read(), before, route + "a repeated read answers the same");
    const auto repeat = f.Executions() - first;
    f.Miss();
    CheckEq(ListingReads(f.athena), "1 listings, 2 schema loads", route + "the namespace's tables were listed again");
    CheckEq(f.Declared(), ENGINE_DECLARED,
            route + "before any bind of the new generation the catalog shows the adopted types");
    CheckEq(std::to_string(f.Carried()), "1", route + "one log line names the table that kept its types");
    const auto described = f.Executions();
    CheckEq(f.t.Described("ath.ice.lifecycle"), ENGINE_DESCRIBED, route + "DESCRIBE answers the engine's types");
    Check(f.Executions() == described, route + "without a typing execution: " + SubmittedQueries(f.athena));
    const auto read = f.Executions();
    CheckEq(f.Read(), before, route + "a read answers as it did before the re-read");
    Check(f.Executions() - read == repeat, route + "at the cost of a repeated read, " + std::to_string(repeat) +
                                               " execution(s): " + SubmittedQueries(f.athena));
  }
}

FED_TEST(TypeCarryOverASecondConnectionReadsTheCarriedTypes) {
  for (const bool customer_bucket : {false, true}) {
    TypedTable f(customer_bucket);
    f.Miss();
    duckdb::Connection other(f.t.db);
    auto described = other.Query(DESCRIBED);
    Check(!described->HasError() && Joined(RenderRows(*described)) == ENGINE_DESCRIBED,
          f.route + "a second connection describes the table with the carried types: " + described->GetError());
    Check(f.Executions() == f.typed, f.route + "without a typing execution of its own: " + SubmittedQueries(f.athena));
  }
}

FED_TEST(TypeCarryOverAChangedGlueDeclarationReadsTheTypesAgain) {
  struct Change {
    const char *what;
    duckdb::vector<MockColumn> columns;
    string fill;
    string parameters;
    string declared;
    string described;
  };
  const duckdb::vector<Change> changes = {
      {"an added column",
       {{"id", "int"}, {"tm", "string"}, {"u", "string"}, {"ts", "timestamp"}, {"note", "string"}},
       ICE_FILL + ", 'n' AS note",
       ICEBERG,
       "id:INTEGER;tm:VARCHAR;u:VARCHAR;ts:TIMESTAMP;note:VARCHAR",
       "id|INTEGER;tm|TIME;u|UUID;ts|TIMESTAMP;note|VARCHAR"},
      {"a retyped column",
       {{"id", "int"}, {"tm", "string"}, {"u", "int"}, {"ts", "timestamp"}},
       Replaced(ICE_FILL, "'6ba7b810-9dad-11d1-80b4-00c04fd430c8'::UUID AS u", "7 AS u"),
       ICEBERG,
       "id:INTEGER;tm:VARCHAR;u:INTEGER;ts:TIMESTAMP",
       "id|INTEGER;tm|TIME;u|INTEGER;ts|TIMESTAMP"},
      {"a renamed column",
       {{"id", "int"}, {"tm2", "string"}, {"u", "string"}, {"ts", "timestamp"}},
       Replaced(ICE_FILL, " AS tm,", " AS tm2,"),
       ICEBERG,
       "id:INTEGER;tm2:VARCHAR;u:VARCHAR;ts:TIMESTAMP",
       "id|INTEGER;tm2|TIME;u|UUID;ts|TIMESTAMP"},
      {"a column whose Glue type this catalog cannot type",
       {{"id", "int"}, {"tm", "string"}, {"u", "no_such_hive_type"}, {"ts", "timestamp"}},
       ICE_FILL,
       ICEBERG,
       GLUE_DECLARED,
       "id|INTEGER;tm|TIME;u|VARCHAR;ts|TIMESTAMP"},
      {"a table no longer marked Iceberg", GLUE_COLUMNS,
       "SELECT 1 AS id, 'a' AS tm, 'b' AS u, TIMESTAMP '2024-01-02 03:04:05' AS ts", "{}", GLUE_DECLARED,
       "id|INTEGER;tm|VARCHAR;u|VARCHAR;ts|TIMESTAMP"},
  };
  for (const auto &change : changes) {
    const string what = string(change.what) + ": ";
    TypedTable f;
    f.Recreate(change.columns, change.fill, change.parameters);
    f.Miss();
    CheckEq(f.Declared(), change.declared, what + "the table takes the fresh Glue declaration");
    CheckEq(std::to_string(f.Carried()), "0", what + "and keeps nothing from the old generation");
    CheckEq(f.t.Described("ath.ice.lifecycle"), change.described, what + "it reads its engine types again");
    Check(f.Executions() == f.typed + 1, what + "through one more typing execution: " + SubmittedQueries(f.athena));
  }
}

FED_TEST(TypeCarryOverATableRecreatedBehindAnUnchangedDeclarationKeepsItsTypeUntilTheClear) {
  TypedTable f(true);
  f.Recreate(GLUE_COLUMNS, Replaced(ICE_FILL, "TIME '12:34:56.789' AS tm", "'plain' AS tm"));
  f.Miss();
  CheckEq(f.Declared(), ENGINE_DECLARED,
          "a table dropped and created again with columns Glue lists the same keeps the types it had read");
  NoPushdown(f.t);
  const auto error = f.t.QueryError("SELECT tm FROM ath.ice.lifecycle");
  Check(Contains(error, "could not be read as TIME"),
        "so a read of the column the new table holds as text fails instead of answering: " + error);
  ClearAthenaCache(f.t);
  CheckEq(Rendered(f.t.con, "SELECT tm FROM ath.ice.lifecycle"), "plain|VARCHAR",
          "after CALL athena_clear_cache() the column is typed again and reads");
}

FED_TEST(TypeCarryOverTheClearCallDropsThem) {
  TypedTable f;
  ClearAthenaCache(f.t);
  CheckEq(f.Declared(), GLUE_DECLARED, "after CALL athena_clear_cache() the catalog shows the Glue types again");
  CheckEq(f.t.Described("ath.ice.lifecycle"), ENGINE_DESCRIBED, "and the next bind reads the engine's types");
  Check(f.Executions() == f.typed + 1, "through one more typing execution: " + SubmittedQueries(f.athena));
}

FED_TEST(TypeCarryOverATableListedWithoutColumnsIsDeclaredAgainAfterAReRead) {
  AttachedWorkGroup f(true);
  MockTable ledger;
  ledger.name = "ledger";
  ledger.parameters_json =
      "{\"table_type\":\"ICEBERG\",\"metadata_location\":\"s3://warehouse/ledger/metadata/00000-a.metadata.json\"}";
  f.athena.AddTable("sales", ledger, "SELECT 5::INTEGER AS id, 'five' AS name");
  CheckEq(f.t.Described("ath.sales.ledger"), "id|INTEGER;name|VARCHAR", "the engine declares the columns");
  Check(f.athena.Submissions().size() == 1, "through one execution: " + SubmittedQueries(f.athena));
  Check(Contains(f.t.QueryError("SELECT * FROM ath.sales.nope"), "does not exist"),
        "a miss in the namespace lists its tables again");
  CheckEq(DeclaredColumns(f.t, "ledger"), "id:INTEGER;name:VARCHAR",
          "the listing came back unchanged, so the generation and its engine columns stay");
  f.athena.AddTable("sales", Table("late", {{"id", "bigint"}}), "SELECT 1::BIGINT AS id");
  Check(Contains(f.t.QueryError("SELECT * FROM ath.sales.nope"), "does not exist"),
        "a miss that finds a table created since rebuilds the namespace");
  CheckEq(DeclaredColumns(f.t, "ledger"), "",
          "a table Glue lists without columns is listed without them again, since its listing row cannot tell a "
          "change apart");
  duckdb::Connection other(f.t.db);
  auto described = other.Query("SELECT column_name || '|' || column_type FROM (DESCRIBE ath.sales.ledger)");
  Check(!described->HasError() && Joined(RenderRows(*described)) == "id|INTEGER;name|VARCHAR",
        "another connection's bind declares them again: " + described->GetError());
  Check(f.athena.Submissions().size() == 2,
        "through one more execution, since that connection has no cached schema for the table: " +
            SubmittedQueries(f.athena));
  CheckEq(f.t.Scalar("SELECT name FROM ath.sales.ledger WHERE id = 5"), "five", "and the table reads");
}

FED_TEST(TypeCarryOverAHiveTableKeepsItsDiscoveredTimestampTypes) {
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
  Check(Contains(f.t.QueryError("SELECT * FROM ath.sales.nope"), "does not exist"),
        "a miss in the namespace lists its tables again and finds a table created since");
  const auto before = f.athena.Submissions().size();
  CheckEq(f.t.Scalar(read), "2024-01-02 03:04:05", "after the re-read the table reads");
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
  Check(Contains(f.t.QueryError("SELECT * FROM ath.sales.nope"), "does not exist"),
        "a miss in the namespace lists its tables again and finds a table created since");
  CheckEq(f.t.Described("ath.sales.stamps"), "id|INTEGER;ts|TIMESTAMP", "the re-read table keeps the Glue declaration");
  Check(f.athena.Submissions().size() == 1,
        "without asking the engine again, as the failed read promised until the catalog is attached again: " +
            SubmittedQueries(f.athena));
  ClearAthenaCache(f.t);
  CheckEq(f.t.Described("ath.sales.stamps"), "id|INTEGER;ts|TIMESTAMP", "after CALL athena_clear_cache() it binds");
  Check(f.athena.Submissions().size() == 2, "through a fresh type query: " + SubmittedQueries(f.athena));
}

FED_TEST(TypeCarryOverAViewTypesAgainAfterAReRead) {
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
  Check(Contains(f.t.QueryError("SELECT * FROM ath.sales.nope"), "does not exist"),
        "a miss in the namespace lists its tables again and finds a table created since");
  const auto before = f.athena.Submissions().size();
  CheckEq(f.t.Scalar(read), "2024-01-02 03:04:05", "after the re-read the view reads");
  Check(f.athena.Submissions().size() - before == repeat + 1,
        "and reads its types again, since a view keeps nothing across a re-read: " + SubmittedQueries(f.athena));
}

FED_TEST(TypeCarryOverATableWhoseTypingChangedNothingKeepsItsReadState) {
  FedTestDB t;
  MockAthena athena(t);
  WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, true);
  MockTable plain;
  plain.name = "plain";
  plain.columns = {{"id", "int"}, {"name", "string"}};
  plain.parameters_json = ICEBERG;
  athena.AddTable("ice", plain, "SELECT 1 AS id, 'a' AS name");
  FastPolling(t);
  t.Query("CALL enable_logging('athena')");
  AttachAthena(t);
  CheckEq(t.Described("ath.ice.plain"), "id|INTEGER;name|VARCHAR", "the engine confirms the Glue types");
  CheckEq(DeclaredColumns(t, "plain"), "id:INTEGER;name:VARCHAR", "so nothing is retyped");
  athena.AddTable("ice", Table("late", {{"id", "bigint"}}), "SELECT 1::BIGINT AS id");
  Check(Contains(t.QueryError("SELECT * FROM ath.ice.nope"), "does not exist"),
        "a miss in the namespace lists its tables again and finds a table created since");
  CheckEq(std::to_string(LogLines(t, "Athena: table plain of namespace ice keeps").size()), "1",
          "the table keeps the read it made and says so, though no type changed");
}
