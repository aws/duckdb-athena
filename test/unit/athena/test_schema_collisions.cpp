// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/types/uhugeint.hpp"
#include "engine/catalog.hpp"
#include "mock_athena.hpp"
#include "source/type_registry.hpp"

using namespace fedtest;
using std::string;

namespace {

void AddCollidingOrders(MockAthena &athena, const string &database) {
  athena.AddTable(database, Table("Orders", {{"id", "int"}}), "SELECT 1 AS id");
  athena.databases["AwsDataCatalog"][database].push_back(Table("orders", {{"label", "string"}}));
}

}

FED_TEST(SourceCaseCollidingTableNamesKeepTheFirstSpelling) {
  FedTestDB t;
  MockAthena athena(t);
  athena.AddTable("dupdb", Table("Orders", {{"id", "int"}}), "SELECT 1 AS id");
  athena.AddTable("dupdb", Table("orders", {{"id", "int"}}), "SELECT 1 AS id");
  FastPolling(t);
  AttachAthena(t);
  auto rows =
      t.Rows("SELECT table_name FROM duckdb_tables() WHERE database_name = 'ath' AND schema_name = 'dupdb' ORDER BY 1");
  CheckEq(std::to_string(rows.size()), "1", "a case-colliding pair lists exactly once");
  if (!rows.empty()) {
    CheckEq(rows[0], "Orders", "the first advertised spelling survives");
  }
  CheckEq(t.Scalar("SELECT id FROM ath.dupdb.orders"), "1", "the other spelling answers from the surviving entry");
  auto error = t.QueryError("SELECT id FROM ath.dupdb.ordrs");
  Check(Contains(error, "Orders"), "the similar-name walk reads live entries: " + error);
}

FED_TEST(SourceDisagreeingCollisionDropsTheName) {
  FedTestDB t;
  MockAthena athena(t);
  athena.AddTable("dupdb", Table("safe", {{"id", "int"}}), "SELECT 2 AS id");
  AddCollidingOrders(athena, "dupdb");
  FastPolling(t);
  AttachAthena(t);
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_tables() WHERE database_name = 'ath' AND schema_name = 'dupdb' AND "
                   "lower(table_name) = 'orders'"),
          "0", "a collision with disagreeing columns registers no row of that name");
  auto error = t.QueryError("SELECT id FROM ath.dupdb.orders");
  Check(Contains(error, "disagreeing columns"), "the error says why neither spelling answers: " + error);
  Check(Contains(error, "\"Orders\""), "the error spells the name as the source first listed it: " + error);
  Check(Contains(error, "CALL athena_clear_cache()"), "and how to make the source's listing visible again: " + error);
  auto function_error = t.QueryError("SELECT ath.dupdb.orders(1)");
  Check(!function_error.empty() && !Contains(function_error, "disagreeing columns"),
        "a non-table lookup of the refused name is not answered with the table's refusal: " + function_error);
  CheckEq(t.Scalar("SELECT id FROM ath.dupdb.safe"), "2", "the sibling table is unaffected");
}

FED_TEST(SourceUnmappedDuplicateSpellingDropsTheDisagreeingName) {
  FedTestDB t;
  MockAthena athena(t);
  athena.AddTable("dupdb", Table("safe", {{"id", "int"}}), "SELECT 2 AS id");
  athena.AddTable("dupdb", Table("orders", {{"id", "frobnicate"}}), "SELECT 1 AS id");
  athena.databases["AwsDataCatalog"]["dupdb"].push_back(Table("ORDERS", {{"id", "int"}}));
  FastPolling(t);
  AttachAthena(t);
  CheckEq(t.Scalar("SELECT id FROM ath.dupdb.safe"), "2", "the schema really loaded");
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_tables() WHERE database_name = 'ath' AND schema_name = 'dupdb' AND "
                   "lower(table_name) = 'orders'"),
          "0", "an unusable first spelling does not hand the name to a disagreeing duplicate");
}

FED_TEST(SourceDuplicateListingsDisagreeingOnlyInTheMirrorSpellingDropTheName) {
  FedTestDB t;
  MockAthena athena(t);
  athena.AddTable("dupdb", Table("safe", {{"id", "int"}}), "SELECT 2 AS id");
  athena.AddTable("dupdb", Table("tagged", {{"id", "int"}, {"tags", "list<string>"}}), "SELECT 1 AS id, ['a'] AS tags");
  athena.databases["AwsDataCatalog"]["dupdb"].push_back(Table("tagged", {{"id", "int"}, {"tags", "array<string>"}}));
  FastPolling(t);
  AttachAthena(t);
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_tables() WHERE database_name = 'ath' AND schema_name = 'dupdb' AND "
                   "table_name = 'tagged'"),
          "0",
          "two listings of one name whose list spellings map to one type but differ in the mirror's ambiguity are "
          "declared differently, so neither is registered");
  Check(Contains(t.QueryError("SELECT id FROM ath.dupdb.tagged"), "disagreeing columns"), "and the name says why");
  CheckEq(t.Scalar("SELECT id FROM ath.dupdb.safe"), "2", "the sibling table is unaffected");
}

FED_TEST(SourceRecoveredDeclaredTypesAreExposedTypedOnAthenaDuckDb) {
  FedTestDB t;
  MockAthena athena(t);
  athena.AddTable("recdb", Table("safe", {{"id", "int"}}), "SELECT 2 AS id");
  MockTable idents = Table("idents", {{"id", "uuid"}, {"h", "hugeint"}, {"uh", "uhugeint"}, {"ttz", "timetz"}});
  const string h_max = duckdb::Hugeint::ToString(duckdb::NumericLimits<duckdb::hugeint_t>::Maximum());
  const string uh_max = duckdb::Uhugeint::ToString(duckdb::NumericLimits<duckdb::uhugeint_t>::Maximum());
  const string values = "'0f0e9d8c-7b6a-4f3e-9d2c-1b0a9f8e7d6c'::UUID AS id, '" + h_max + "'::HUGEINT AS h, '" +
                        uh_max + "'::UHUGEINT AS uh, '12:34:56+02' AS ttz";
  athena.AddTable("recdb", idents, "SELECT " + values);
  duckdb::DuckDB writer_db(nullptr);
  duckdb::Connection writer(writer_db);
  athena.rewrite_stream = [&](const string &query, const string &bytes) {
    if (!Contains(query, "idents")) {
      return bytes;
    }
    return fedtest::ArrowIpcFromQuery(
        writer, "SELECT " + values,
        fedtest::FieldMetadata{{"id", {{duckdb::ATHENA_TYPE_DETAILS_KEY, "UUID"}}},
                               {"h", {{duckdb::ATHENA_TYPE_DETAILS_KEY, "HUGEINT"}}},
                               {"uh", {{duckdb::ATHENA_TYPE_DETAILS_KEY, "UHUGEINT"}}},
                               {"ttz", {{duckdb::ATHENA_TYPE_DETAILS_KEY, "TIME WITH TIME ZONE"}}}});
  };
  FastPolling(t);
  AttachAthena(t);
  CheckEq(t.Scalar("SELECT id FROM ath.recdb.safe"), "2", "the schema really loaded");
  CheckEq(
      DeclaredColumns(t, "idents"), "id:UUID;h:HUGEINT;uh:UHUGEINT;ttz:TIME WITH TIME ZONE",
      "a Glue table whose column types the registry restates is exposed on Athena DuckDB with the registry's types, "
      "instead of being skipped as never recovered");
  t.Query("CREATE TABLE idents_local AS SELECT * FROM ath.recdb.idents");
  CheckEq(Joined(t.Rows("SELECT typeof(id), id, typeof(h), h, typeof(uh), uh, typeof(ttz), ttz FROM idents_local")),
          "UUID|0f0e9d8c-7b6a-4f3e-9d2c-1b0a9f8e7d6c|HUGEINT|" + h_max + "|UHUGEINT|" + uh_max +
              "|TIME WITH TIME ZONE|12:34:56+02",
          "and the stream the engine writes for them arrives typed through the type restatement");
}

FED_TEST(SourceCaseVariantTypeSpellingsStayFirstWins) {
  FedTestDB t;
  MockAthena athena(t);
  athena.AddTable("dupdb", Table("Orders", {{"id", "int"}}), "SELECT 1 AS id");
  athena.databases["AwsDataCatalog"]["dupdb"].push_back(Table("orders", {{"ID", " INT "}}));
  athena.AddTable("dupdb", Table("Prices", {{"amount", "decimal(10,2)"}}),
                  "SELECT CAST(1.50 AS DECIMAL(10,2)) AS amount");
  athena.databases["AwsDataCatalog"]["dupdb"].push_back(Table("prices", {{"amount", "decimal(10, 2)"}}));
  FastPolling(t);
  AttachAthena(t);
  CheckEq(t.Scalar("SELECT table_name FROM duckdb_tables() WHERE database_name = 'ath' AND schema_name = 'dupdb' AND "
                   "lower(table_name) = 'orders'"),
          "Orders", "a case-or-spacing-only type difference stays in the first-wins bucket");
  CheckEq(t.Scalar("SELECT id FROM ath.dupdb.orders"), "1", "the surviving entry answers either spelling");
  CheckEq(t.Scalar("SELECT table_name FROM duckdb_tables() WHERE database_name = 'ath' AND schema_name = 'dupdb' AND "
                   "lower(table_name) = 'prices'"),
          "Prices", "internal whitespace in a parameterized type is a mapper-identical shape, not a disagreement");
  CheckEq(t.Scalar("SELECT amount FROM ath.dupdb.prices"), "1.50", "the surviving decimal entry answers");
}

FED_TEST(SourceStructFieldNameCaseStaysFirstWins) {
  FedTestDB t;
  MockAthena athena(t);
  athena.AddTable("dupdb", Table("Events", {{"payload", "struct<Id:int>"}}), "SELECT {'Id': 1} AS payload");
  athena.databases["AwsDataCatalog"]["dupdb"].push_back(Table("events", {{"payload", "struct<id:int>"}}));
  FastPolling(t);
  AttachAthena(t);
  CheckEq(t.Scalar("SELECT table_name FROM duckdb_tables() WHERE database_name = 'ath' AND schema_name = 'dupdb' AND "
                   "lower(table_name) = 'events'"),
          "Events", "a struct field-name case difference is a mapper-identical shape, not a disagreement");
  CheckEq(t.Scalar("SELECT payload.Id FROM ath.dupdb.events"), "1",
          "the surviving entry keeps the first field spelling");
}

FED_TEST(SourceDuplicateColumnNamesRefuseTheTable) {
  FedTestDB t;
  MockAthena athena(t);
  athena.AddTable("dupdb", Table("broken", {{"id", "int"}, {"id", "int"}}), "SELECT 1 AS placeholder");
  athena.AddTable("dupdb", Table("healthy", {{"id", "int"}}), "SELECT 7 AS id");
  FastPolling(t);
  AttachAthena(t);
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_tables() WHERE database_name = 'ath' AND schema_name = 'dupdb' AND "
                   "table_name = 'broken'"),
          "0", "a table that declares one column name twice is skipped, not thrown on");
  auto error = t.QueryError("SELECT id FROM ath.dupdb.broken");
  Check(Contains(error, "table \"broken\" in database \"dupdb\"") &&
            Contains(error, "column \"id\" more than once. After"),
        "naming the skipped table says which column Glue declares twice: " + error);
  Check(Contains(error, "CALL athena_clear_cache()"), "and how to make the source's listing visible again: " + error);
  Check(!Contains(error, "\n"), "the reason is one line with no query position marker: " + error);
  CheckEq(t.Scalar("SELECT id FROM ath.dupdb.healthy"), "7", "the sibling table still loads");
  athena.DropTable("dupdb", "broken");
  ClearAthenaCache(t);
  error = t.QueryError("SELECT id FROM ath.dupdb.broken");
  Check(Contains(error, "does not exist") && !Contains(error, "more than once"),
        "the refusal does not outlive the listing that produced it: " + error);
  athena.AddTable("dupdb", Table("broken", {{"id", "int"}}), "SELECT 1 AS id");
  ClearAthenaCache(t);
  CheckEq(t.Scalar("SELECT id FROM ath.dupdb.broken"), "1",
          "once Glue declares the column once, the clear admits the table");
}

FED_TEST(SourceRepeatedPartitionKeyRefusesTheTable) {
  FedTestDB t;
  MockAthena athena(t);
  MockTable parted = Table("parted", {{"id", "int"}});
  parted.partition_keys = {{"id", "string"}};
  athena.AddTable("dupdb", parted, "SELECT 1 AS id");
  athena.AddTable("dupdb", Table("healthy", {{"id", "int"}}), "SELECT 7 AS id");
  MockTable parted_case = Table("parted_case", {{"id", "int"}});
  parted_case.partition_keys = {{"ID", "string"}};
  athena.AddTable("dupdb", parted_case, "SELECT 1 AS id");
  FastPolling(t);
  AttachAthena(t);
  auto error = t.QueryError("SELECT id FROM ath.dupdb.parted");
  Check(Contains(error, "column \"id\" more than once (\"id\" is also a partition key)"),
        "a partition key that repeats a data column is named as the partition key: " + error);
  error = t.QueryError("SELECT id FROM ath.dupdb.parted_case");
  Check(Contains(error, "column \"id\" more than once (also spelled \"ID\"; \"ID\" is also a partition key)"),
        "a case-different partition key carries both notes: " + error);
  CheckEq(t.Scalar("SELECT id FROM ath.dupdb.healthy"), "7", "the sibling table still loads");
}

FED_TEST(SourceTwoPartNameUnderUseKeepsTheGenericError) {
  FedTestDB t;
  MockAthena athena(t);
  athena.AddTable("dupdb", Table("broken", {{"id", "int"}, {"id", "int"}}), "SELECT 1 AS placeholder");
  athena.AddTable("dupdb", Table("healthy", {{"id", "int"}}), "SELECT 7 AS id");
  FastPolling(t);
  AttachAthena(t, "Database 'dupdb'");
  t.Query("USE ath");
  auto error = t.QueryError("SELECT id FROM dupdb.broken");
  Check(Contains(error, "does not exist") && !Contains(error, "more than once"),
        "a two-part name under USE keeps DuckDB's generic error: " + error);
  CheckEq(t.Scalar("SELECT id FROM dupdb.healthy"), "7", "the two-part name of a listed sibling resolves");
  Check(Contains(t.QueryError("SELECT id FROM ath.dupdb.broken"), "more than once"),
        "while the fully qualified name is explained");
}

FED_TEST(SourceBareNameUnderUseKeepsTheGenericError) {
  FedTestDB t;
  MockAthena athena(t);
  athena.AddTable("dupdb", Table("broken", {{"id", "int"}, {"id", "int"}}), "SELECT 1 AS placeholder");
  athena.AddTable("dupdb", Table("healthy", {{"id", "int"}}), "SELECT 7 AS id");
  FastPolling(t);
  AttachAthena(t);
  t.Query("USE ath.dupdb");
  auto error = t.QueryError("SELECT id FROM broken");
  Check(Contains(error, "does not exist") && !Contains(error, "more than once"),
        "a bare name under USE keeps DuckDB's generic error: " + error);
  CheckEq(t.Scalar("SELECT id FROM healthy"), "7", "the bare name of a listed sibling resolves");
}

FED_TEST(SourceRepeatedRowsKeepTheFirstRefusal) {
  FedTestDB t;
  MockAthena athena(t);
  athena.AddTable("dupdb", Table("Broken", {{"id", "int"}, {"ID", "int"}}), "SELECT 1 AS placeholder");
  athena.databases["AwsDataCatalog"]["dupdb"].push_back(Table("broken", {{"id", "int"}, {"id", "int"}}));
  FastPolling(t);
  AttachAthena(t);
  auto error = t.QueryError("SELECT id FROM ath.dupdb.broken");
  Check(Contains(error, "table \"Broken\"") && Contains(error, "column \"id\" more than once (also spelled \"ID\")"),
        "a case-colliding pair on a plain table is refused under the first-listed row's spelling and reason: " + error);
}

FED_TEST(SourceDuplicateRowMetadataComesFromTheFirstRow) {
  FedTestDB t;
  MockAthena athena(t);
  MockTable first = Table("orders", {{"id", "int"}});
  first.parameters_json = "{\"recordCount\":\"5\"}";
  athena.AddTable("sales", first, "SELECT 7 AS id");
  MockTable repeat = Table("orders", {{"id", "int"}});
  repeat.parameters_json = "{\"recordCount\":\"9\"}";
  athena.databases["AwsDataCatalog"]["sales"].push_back(std::move(repeat));
  FastPolling(t);
  t.Query("CALL enable_logging('athena')");
  AttachAthena(t);
  CheckEq(t.Scalar("SELECT estimated_size FROM duckdb_tables() WHERE database_name = 'ath' AND schema_name = 'sales'"),
          "5", "the declared row count comes from the first row, not the repeat");
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_logs WHERE type = 'athena' AND message LIKE "
                   "'%database ''sales'' lists ''orders'' more than once, so the first is kept%'"),
          "1", "the repeat with the same shape is logged once as kept");
}

FED_TEST(SourceDuplicateTableAcrossMetadataPagesListsOnce) {
  FedTestDB t;
  MockAthena athena(t);
  athena.AddTable("sales", Table("orders", {{"id", "int"}}), "SELECT 7 AS id");
  athena.databases["AwsDataCatalog"]["sales"].push_back(Table("orders", {{"id", "int"}}));
  athena.page_size = 1;
  FastPolling(t);
  AttachAthena(t);
  auto rows =
      t.Rows("SELECT table_name FROM duckdb_tables() WHERE database_name = 'ath' AND schema_name = 'sales' ORDER BY 1");
  CheckEq(std::to_string(rows.size()), "1", "a name repeated across metadata pages lists exactly once");
  Check(athena.Bodies("ListTableMetadata").size() >= 2, "the mock really served the list across pages");
  CheckEq(t.Scalar("SELECT id FROM ath.sales.orders"), "7", "the surviving entry scans");
}

FED_TEST(SourceTimeColumnScans) {
  FedTestDB t;
  MockAthena athena(t);
  athena.AddTable("tdb", Table("shifts", {{"starts", "time"}}), "SELECT TIME '12:34:56' AS starts");
  FastPolling(t);
  AttachAthena(t);
  CheckEq(t.Scalar("SELECT starts FROM ath.tdb.shifts"), "12:34:56", "a Glue 'time' column registers and scans");
}

FED_TEST(SourceIntervalColumnScans) {
  FedTestDB t;
  MockAthena athena(t);
  athena.AddTable("tdb", Table("leases", {{"span", "interval"}}), "SELECT INTERVAL '1 day 02:03:04' AS span");
  FastPolling(t);
  AttachAthena(t);
  CheckEq(t.Scalar("SELECT span FROM ath.tdb.leases"), "1 day 02:03:04",
          "a Glue 'interval' column registers and scans");
}

FED_TEST(SourceTimestampTzColumnScans) {
  FedTestDB t;
  MockAthena athena(t);
  athena.AddTable("tdb", Table("events", {{"occurred", "timestamp with time zone"}}),
                  "SELECT TIMESTAMPTZ '2026-01-02 03:04:05+00' AS occurred");
  FastPolling(t);
  AttachAthena(t);
  CheckEq(t.Scalar("SELECT epoch(occurred) FROM ath.tdb.events"), "1767323045.0",
          "a Glue 'timestamp with time zone' column registers and scans");
}

FED_TEST(SourceTimestampColumnArrivingZonedDeclaresAsTheEngineDoes) {
  FedTestDB t;
  MockAthena athena(t);
  const string instant = "2024-01-02 03:04:05";
  const string fill = "SELECT TIMESTAMPTZ '" + instant + "+00' AS modstamp, TIMESTAMP '" + instant + "' AS created";
  athena.AddTable("tdb", Table("events", {{"modstamp", "timestamp"}, {"created", "timestamp"}}), fill);
  FastPolling(t);
  AttachAthena(t);
  CheckEq(t.Described("ath.tdb.events"), "modstamp|TIMESTAMP WITH TIME ZONE;created|TIMESTAMP",
          "DESCRIBE declares the Glue 'timestamp' column as the engine does, zoned or naive");
  Check(athena.Submissions().size() == 1 && Contains(athena.LastQuery(), "LIMIT 0"),
        "DESCRIBE submits only a metadata query");
  CheckEq(Joined(t.Rows("SELECT modstamp, typeof(modstamp) FROM ath.tdb.events")),
          instant + "+00|TIMESTAMP WITH TIME ZONE", "a pushed fragment returns the same instant and type");
  Check(athena.Submissions().size() == 2 && Contains(athena.LastQuery(), "typeof"),
        "through its data execution alone, typed from the adopted entry: " + athena.LastQuery());
  t.Query("SET disabled_optimizers = 'remote_pushdown'");
  CheckEq(Joined(t.Rows("SELECT modstamp, created FROM ath.tdb.events")), instant + "+00|" + instant,
          "the whole-table scan reads the zoned instant and the naive value as declared");
}

FED_TEST(SourceUnsignedColumnScans) {
  FedTestDB t;
  MockAthena athena(t);
  athena.AddTable("tdb", Table("counters", {{"hits", "uinteger"}}), "SELECT 4000000000::UINTEGER AS hits");
  FastPolling(t);
  AttachAthena(t);
  CheckEq(t.Scalar("SELECT hits FROM ath.tdb.counters"), "4000000000", "a Glue 'uinteger' column registers and scans");
}

FED_TEST(SourceRefusedNameInMainDoesNotFailASpeculativeLookup) {
  FedTestDB t;
  MockAthena athena(t);
  AddCollidingOrders(athena, "main");
  athena.AddTable("sales", Table("orders", {{"id", "int"}}), "SELECT 7 AS id");
  FastPolling(t);
  AttachAthena(t, "Database 'sales'");
  CheckEq(t.Scalar("SELECT id FROM ath.orders"), "7",
          "a bare name resolves in the default database although 'main' refused the same name");
  auto error = t.QueryError("SELECT id FROM ath.main.orders");
  Check(Contains(error, "disagreeing columns"),
        "naming the refused table directly still explains the refusal: " + error);
}

FED_TEST(SourceRefusedNameExplainsOnlyItsOwnSchema) {
  FedTestDB t;
  MockAthena athena(t);
  AddCollidingOrders(athena, "warehouse");
  athena.AddTable("sales", Table("orderz", {{"id", "int"}}), "SELECT 7 AS id");
  FastPolling(t);
  AttachAthena(t, "Database 'sales'");
  t.Query("CREATE TABLE orderz AS SELECT 1 AS id");
  auto local_error = t.QueryError("SELECT * FROM orders");
  Check(!local_error.empty() && !Contains(local_error, "disagreeing columns"),
        "a missing local table is not explained with another catalog's refusal: " + local_error);
  auto other_schema_error = t.QueryError("SELECT * FROM ath.sales.orders");
  Check(!other_schema_error.empty() && !Contains(other_schema_error, "disagreeing columns"),
        "a miss in a sibling database is not explained with the refused one's reason: " + other_schema_error);
  Check(Contains(other_schema_error, "orderz"),
        "and still gets its own similar-name suggestion: " + other_schema_error);
  auto own_error = t.QueryError("SELECT * FROM ath.warehouse.orders");
  Check(Contains(own_error, "disagreeing columns"), "naming the refused schema gets the explanation: " + own_error);
  t.Query("CREATE SCHEMA warehouse");
  t.Query("CREATE TABLE warehouse.orderz AS SELECT 1 AS id");
  auto local_schema_error = t.QueryError("SELECT * FROM warehouse.orders");
  Check(!local_schema_error.empty() && !Contains(local_schema_error, "disagreeing columns"),
        "a same-named local schema keeps its own miss when the catalog is omitted: " + local_schema_error);
  for (const char *path : {"ath.sales", "ath.sales,memory.warehouse", "memory.main,ath.warehouse"}) {
    t.Query(string("SET search_path = '") + path + "'");
    auto omitted_catalog_error = t.QueryError("SELECT * FROM warehouse.orders");
    Check(!omitted_catalog_error.empty() && !Contains(omitted_catalog_error, "disagreeing columns"),
          string("an omitted catalog never resolves to the refusal, whatever the search path (") + path +
              "): " + omitted_catalog_error);
  }
}

FED_TEST(SourceRefusedNameDoesNotLeakIntoAViewBoundUnderItsOwnSearchPath) {
  FedTestDB t;
  MockAthena athena(t);
  AddCollidingOrders(athena, "warehouse");
  athena.AddTable("sales", Table("orders", {{"id", "int"}}), "SELECT 7 AS id");
  FastPolling(t);
  AttachAthena(t, "Database 'sales'");
  t.Query("CREATE SCHEMA warehouse");
  t.Query("CREATE TABLE warehouse.orders AS SELECT 1 AS id");
  t.Query("CREATE VIEW v AS SELECT * FROM warehouse.orders");
  t.Query("DROP TABLE warehouse.orders");
  t.Query("USE ath");
  auto error = t.QueryError("SELECT * FROM memory.main.v");
  Check(!error.empty() && !Contains(error, "disagreeing columns"),
        "a view body bound under the view's own search path keeps its local miss: " + error);
}
