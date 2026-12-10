// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <algorithm>
#include <atomic>
#include <thread>

#include "aws/athena_client.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/main/appender.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/column_data_ref.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "engine/catalog.hpp"
#include "engine/engine_compat.hpp"
#include "fixture_options.hpp"
#include "mock_athena.hpp"
#include "source/athena_source.hpp"
#include "source/type_registry.hpp"

using namespace fedtest;
using std::string;
using std::vector;

namespace {

const char ENGINE_READ[] = "SELECT count(*) FROM athena_query('ath', 'SELECT * FROM sales.orders')";

struct EngineLog {
  FedTestDB t;
  MockAthena athena;

  EngineLog() : athena(t) {
    WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, false);
    AddOrders(athena);
    FastPolling(t);
    t.Query("CALL enable_logging('athena')");
    AttachAthena(t);
  }
};

struct BooleanTable {
  FedTestDB t;
  MockAthena athena;

  explicit BooleanTable(bool csv) : athena(t) {
    if (csv) {
      athena.workgroups["primary"].managed_results = false;
      athena.workgroups["primary"].output_location = "s3://results-bucket/prefix/";
    }
    athena.AddTable("db", Table("booleans", {{"id", "int"}, {"b", "bool"}, {"s", "struct<a:bool>"}}),
                    "SELECT * FROM (VALUES (7, true, {'a': false}), (8, false, {'a': true}), "
                    "(9, NULL, NULL::STRUCT(a BOOLEAN)), (10, NULL, {'a': NULL::BOOLEAN})) v(id, b, s)");
    FastPolling(t);
    AttachAthena(t);
  }
};

struct AthenaFixture {
  explicit AthenaFixture(const string &options = "", const string &path = "athena://us-east-1") : athena(t) {
    AddOrders(athena);
    FastPolling(t);
    AttachAthena(t, options, path);
  }
  FedTestDB t;
  MockAthena athena;
};

}

FED_TEST(SourceAttachCostsTwoCalls) {
  AthenaFixture f;
  auto requests = f.t.http->Requests();
  Check(requests.size() == 2, "GetWorkGroup, ListDatabases and nothing else - ListDataCatalogs is gone");
  if (requests.size() == 2) {
    CheckEq(requests[0].Operation(), "GetWorkGroup", "workgroup first");
    CheckEq(requests[1].Operation(), "ListDatabases", "then the ListDatabases call");
  }
  CheckEq(f.t.Scalar("SELECT type FROM duckdb_databases() WHERE database_name = 'ath'"), "athena",
          "duckdb_databases reports TYPE athena");
}

FED_TEST(SourceSchemasAndTablesVisible) {
  AthenaFixture f;
  f.athena.AddDatabase("empty_db");
  f.t.Query("ATTACH 'athena://us-east-1' AS ath2 (TYPE athena)");
  auto schemas = f.t.Rows("SELECT schema_name FROM duckdb_schemas() WHERE database_name = 'ath2' ORDER BY 1");
  CheckEq(Joined(schemas), "empty_db;main;sales", "every database is a schema, plus main");
  CheckEq(Joined(f.t.Rows("SELECT table_name FROM duckdb_tables() WHERE database_name = 'ath2' ORDER BY 1")), "orders",
          "tables of every schema are listed");
  CheckEq(DeclaredColumns(f.t, "orders", "ath2"), "id:BIGINT;name:VARCHAR;amount:DECIMAL(10,2);day:DATE",
          "Hive types map to DuckDB column types");
  CheckEq(f.t.Scalar("SELECT count(*) FROM duckdb_tables() WHERE database_name = 'ath2' AND schema_name = 'empty_db'"),
          "0", "an empty database has no tables");
}

FED_TEST(SourceSchemaLoadsLazilyOnce) {
  AthenaFixture f;
  Check(f.athena.Count("ListTableMetadata") == 0, "no table is read at ATTACH");
  f.t.Query("SELECT * FROM ath.sales.orders");
  f.t.Query("SELECT * FROM ath.sales.orders");
  Check(f.athena.Count("ListTableMetadata") == 1, "the schema loads on first reference, once");
  auto bodies = f.athena.Bodies("ListTableMetadata");
  Check(!bodies.empty() && Contains(bodies[0], "\"DatabaseName\":\"sales\""), "the right database was read");
}

FED_TEST(SourceAttachWithWorkgroupAndCatalogOptions) {
  FedTestDB t;
  MockAthena athena(t);
  athena.workgroups["analytics"] = MockWorkGroup();
  athena.catalogs = {"AwsDataCatalog", "lake"};
  MockTable events;
  events.name = "events";
  events.columns = {{"n", "int"}};
  athena.AddTable("logs", events, "SELECT 5 AS n", "lake");
  FastPolling(t);
  t.Query("ATTACH 'athena://us-east-1' AS ath (TYPE athena, WorkGroup 'analytics', \"CATALOG\" 'lake')");
  CheckEq(t.Scalar("SELECT n FROM ath.logs.events"), "5", "rows come from the named catalog's table");
  auto wg = athena.Bodies("GetWorkGroup");
  Check(!wg.empty() && wg[0] == "{\"WorkGroup\":\"analytics\"}", "the WorkGroup option is the workgroup checked");
  auto dbs = athena.Bodies("ListDatabases");
  Check(!dbs.empty() && Contains(dbs[0], "\"CatalogName\":\"lake\""), "the catalog name goes out as given");
  auto submissions = athena.Submissions();
  Check(!submissions.empty() && submissions[0].workgroup == "analytics", "fragments go to the option's workgroup");
}

FED_TEST(SourceAttachPathWorkgroup) {
  FedTestDB t;
  MockAthena athena(t);
  athena.workgroups["wg_a"] = MockWorkGroup();
  t.Query("ATTACH 'athena://us-east-1/wg_a' AS ath (TYPE athena)");
  auto wg = athena.Bodies("GetWorkGroup");
  Check(!wg.empty() && wg[0] == "{\"WorkGroup\":\"wg_a\"}", "the path segment is the workgroup");
}

FED_TEST(SourceAttachRefusesContradictoryPaths) {
  FedTestDB t;
  MockAthena athena(t);
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, Region 'eu-west-1')");
  Check(Contains(error, "Region 'eu-west-1'"), "a contradicting Region option is refused: " + error);
  error = t.QueryError("ATTACH 'athena://us-east-1/a,b' AS ath (TYPE athena)");
  Check(Contains(error, "lists databases after the region"), "the old database list is refused: " + error);
  error = t.QueryError("ATTACH 'athena://us-east-1/primary/extra' AS ath (TYPE athena)");
  Check(Contains(error, "more than one path segment"), "a second path segment is refused by shape: " + error);
  Check(t.http->Requests().empty(), "refused before any request");
}

FED_TEST(SourceAttachEngineVersionRidesOnSubmissions) {
  AthenaFixture f("EngineVersion 'DuckDB'");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the override matching the workgroup attaches");
  auto bodies = f.athena.Bodies("StartQueryExecution");
  Check(!bodies.empty() && MockAthena::Field(bodies[0], "EngineVersion") == "DuckDB",
        "the ATTACH option rides as-is on StartQueryExecution");
  f.t.Query("DETACH ath");
  f.t.Query("SET athena_engine_version = 'DuckDB'");
  AttachAthena(f.t);
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the setting matching the workgroup attaches");
  bodies = f.athena.Bodies("StartQueryExecution");
  Check(bodies.size() == 2 && MockAthena::Field(bodies.back(), "EngineVersion") == "DuckDB",
        "the session setting rides as-is too");
}

FED_TEST(SourceAttachDatabaseRidesAsQueryExecutionContext) {
  AthenaFixture f("Database 'sales'");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "a pushed fragment still reads");
  CheckEq(f.t.Scalar("SELECT count(*) FROM athena_query('ath', 'SELECT * FROM orders')"), "3",
          "an unqualified name in athena_query resolves through the ATTACH Database");
  auto bodies = f.athena.Bodies("StartQueryExecution");
  Check(bodies.size() == 2, "the fragment's data execution, then athena_query's execution");
  for (auto &body : bodies) {
    CheckEq(MockAthena::NestedField(body, "QueryExecutionContext", "Database"), "sales",
            "the ATTACH Database rides as QueryExecutionContext.Database: " + body);
  }
  AthenaFixture bare;
  CheckEq(bare.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "a pushed fragment reads without a Database");
  bodies = bare.athena.Bodies("StartQueryExecution");
  Check(!bodies.empty() && !Contains(bodies[0], "\"Database\""),
        "an ATTACH naming no Database sends no Database: " + (bodies.empty() ? string() : bodies[0]));
}

FED_TEST(SourceAttachPreservesDatabaseNameWhitespace) {
  for (const auto *options :
       {"Database ' padded_db '", "Schema ' padded_db '", "Database ' padded_db ', Schema ' padded_db '"}) {
    FedTestDB t;
    MockAthena athena(t);
    athena.AddTable(" padded_db ", MockTable{"events", {{"n", "int"}}}, "SELECT 7 AS n");
    athena.AddTable("padded_db", MockTable{"events", {{"n", "int"}}}, "SELECT 99 AS n");
    FastPolling(t);
    AttachAthena(t, options);
    CheckEq(t.Scalar("SELECT n FROM ath.events"), "7", "the literal database name selects the default schema");
    CheckEq(t.Scalar("SELECT n FROM athena_query('ath', 'SELECT n FROM events')"), "7",
            "the literal database name selects the query context");
    const auto bodies = athena.Bodies("StartQueryExecution");
    Check(!bodies.empty(), "the reads submit queries");
    for (const auto &body : bodies) {
      CheckEq(MockAthena::NestedField(body, "QueryExecutionContext", "Database"), " padded_db ",
              "the query context preserves the database name");
    }
    t.http->ClearRequests();
    const auto error =
        t.QueryError("ATTACH 'athena://us-east-1' AS other (TYPE athena, Database ' padded_db ', Schema 'padded_db')");
    Check(Contains(error, "disagree"), "different literal Database and Schema names disagree");
    Check(t.http->Requests().empty(), "conflicting names are refused before any request");
  }
}

FED_TEST(SourceAttachDatabaseRidesInTheServiceSpelling) {
  AthenaFixture f("Database 'SALES'");
  CheckEq(f.t.Scalar("SELECT count(*) FROM athena_query('ath', 'SELECT * FROM orders')"), "3",
          "a Database matched without regard to case still resolves the unqualified name");
  auto bodies = f.athena.Bodies("StartQueryExecution");
  Check(!bodies.empty() && MockAthena::NestedField(bodies[0], "QueryExecutionContext", "Database") == "sales",
        "the Database rides in the service's spelling: " + (bodies.empty() ? string() : bodies[0]));
}

FED_TEST(SourceAttachesDifferingInDatabaseDoNotShareExecutions) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  athena.AddTable("hr", MockTable{"orders", {{"id", "bigint"}, {"region", "string"}}},
                  "SELECT 7 AS id, 'west' AS region");
  FastPolling(t);
  t.Query("ATTACH 'athena://us-east-1' AS a (TYPE athena, Database 'sales')");
  t.Query("ATTACH 'athena://us-east-1' AS b (TYPE athena, Database 'hr')");
  CheckEq(t.Scalar("SELECT count(*) FROM athena_query('a', 'SELECT * FROM orders')"), "3",
          "the first catalog reads its own database");
  CheckEq(t.Scalar("SELECT region FROM athena_query('b', 'SELECT * FROM orders')"), "west",
          "the same text on a second ATTACH binds and reads against its own Database, not the first one's cache");
  auto bodies = athena.Bodies("StartQueryExecution");
  Check(bodies.size() == 2 && MockAthena::NestedField(bodies[0], "QueryExecutionContext", "Database") == "sales" &&
            MockAthena::NestedField(bodies[1], "QueryExecutionContext", "Database") == "hr",
        "an execution per catalog, each with its own Database");
  CheckEq(t.Scalar("SELECT string_agg(id, ',' ORDER BY id) FROM (SELECT id FROM athena_query('a', 'SELECT * FROM "
                   "orders') UNION ALL SELECT id FROM athena_query('b', 'SELECT * FROM orders'))"),
          "1,2,3,7", "one statement over both catalogs reads the first one's three rows and the second one's row");
  bodies = athena.Bodies("StartQueryExecution");
  Check(bodies.size() == 4 && MockAthena::NestedField(bodies[2], "QueryExecutionContext", "Database") !=
                                  MockAthena::NestedField(bodies[3], "QueryExecutionContext", "Database"),
        "the statement's two cached fragments submitted once per catalog, each with its own Database");
}

FED_TEST(SourceQueryExecutionContextRidesAcrossStatementLifecycles) {
  AthenaFixture f("Database 'sales'");
  auto &t = f.t;
  t.Query("CALL enable_logging('athena')");
  auto submitted = [&]() { return f.athena.Bodies("StartQueryExecution").size(); };
  const string count = "SELECT count(*) FROM athena_query('ath', 'SELECT * FROM orders')";
  t.Query("PREPARE p AS " + count);
  CheckEq(t.Scalar("EXECUTE p"), "3", "PREPARE then EXECUTE reads through the ATTACH Database");
  CheckEq(t.Scalar("EXECUTE p"), "3", "a second EXECUTE reads again");
  Check(!t.Rows("DESCRIBE SELECT * FROM athena_query('ath', 'SELECT * FROM orders')").empty(), "DESCRIBE binds");
  Check(!t.Rows("EXPLAIN " + count).empty(), "EXPLAIN binds");
  CheckEq(t.Scalar(count), "3", "the statement itself");
  CheckEq(t.Scalar(count), "3", "and repeated");
  const auto before_two_scans = submitted();
  CheckEq(t.Scalar("SELECT count(*) FROM athena_query('ath', 'SELECT * FROM orders') x JOIN athena_query('ath', "
                   "'SELECT * FROM orders') y ON x.id = y.id"),
          "3", "two scans of one fragment in one statement");
  CheckEq(std::to_string(submitted() - before_two_scans), "2",
          "the twice-bound fragment submits nothing at bind, its schema is cached; each scan opens its own execution");
  t.Query("SET athena_engine_version = 'DuckDB'");
  CheckEq(t.Scalar("EXECUTE p"), "3", "the prepared statement executed again after the SET");
  Check(MockAthena::Field(f.athena.Bodies("StartQueryExecution").back(), "EngineVersion") == "DuckDB",
        "and its submission carries the engine the setting now names");
  CheckEq(t.Scalar(count), "3", "the same statement after a SET between two statements");
  auto bodies = f.athena.Bodies("StartQueryExecution");
  Check(bodies.size() >= 8, "every lifecycle submitted: " + std::to_string(bodies.size()));
  for (auto &body : bodies) {
    CheckEq(MockAthena::NestedField(body, "QueryExecutionContext", "Database"), "sales",
            "every submission carries the ATTACH Database: " + body);
  }
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_logs WHERE message LIKE 'Athena query: "
                   "fragment%[AwsDataCatalog.sales], % SQL bytes'"),
          std::to_string(bodies.size()),
          "every fragment log line, metadata queries included, names the catalog and database it was submitted under");
}

FED_TEST(SourceEngineSettingChangeRescopesTheCache) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  t.Query("CALL enable_logging('athena')");
  AttachAthena(t);
  const string count = "SELECT count(*) FROM athena_query('ath', 'SELECT * FROM sales.orders')";
  CheckEq(t.Scalar(count), "3", "a scan under the workgroup's engine");
  Check(!t.Rows("EXPLAIN " + count).empty() && athena.Bodies("StartQueryExecution").size() == 1,
        "binding the same text again under the same engine serves the cached schema and submits nothing beyond the "
        "first statement's execution");
  t.Query("SET athena_engine_version = 'DuckDB'");
  Check(!t.Rows("EXPLAIN " + count).empty(), "EXPLAIN binds under the engine the setting names");
  auto bodies = athena.Bodies("StartQueryExecution");
  Check(bodies.size() == 2 && MockAthena::Field(bodies[1], "EngineVersion") == "DuckDB",
        "the named engine is another scope: that bind misses the cache and submits under the setting");
  CheckEq(t.Scalar(count), "3", "the same text with the engine named by the setting");
  bodies = athena.Bodies("StartQueryExecution");
  Check(bodies.size() == 3 && !Contains(bodies[0], "EngineVersion") &&
            MockAthena::Field(bodies[1], "EngineVersion") == "DuckDB" &&
            MockAthena::Field(bodies[2], "EngineVersion") == "DuckDB",
        "one submission per cache miss and per execution, the later two under the setting");
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_logs WHERE message LIKE 'Athena query: fragment streamed%'"), "3",
          "every submission logged a streamed fragment");
}

FED_TEST(SourceAttachesDifferingInEndpointDoNotShareTheCache) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  t.Query("ATTACH 'athena://us-east-1' AS a (TYPE athena)");
  t.Query("SET athena_endpoint = 'https://athena-fips.us-east-1.amazonaws.com'");
  t.Query("ATTACH 'athena://us-east-1' AS b (TYPE athena)");
  const string count = "SELECT count(*) FROM athena_query('%s', 'SELECT * FROM sales.orders')";
  CheckEq(t.Scalar(duckdb::StringUtil::Format(count, "a")), "3",
          "a scan through the ATTACH made under the default endpoint");
  Check(!t.Rows("EXPLAIN " + duckdb::StringUtil::Format(count, "a")).empty() &&
            athena.Bodies("StartQueryExecution").size() == 1,
        "the same text binds again from the cached schema and submits nothing");
  Check(!t.Rows("EXPLAIN " + duckdb::StringUtil::Format(count, "b")).empty() &&
            athena.Bodies("StartQueryExecution").size() == 2,
        "the ATTACH made under another endpoint is another scope: its bind misses the cache and submits");
}

FED_TEST(SourceAttachesDifferingInEncryptionSubmitTheirOwnResultConfiguration) {
  FedTestDB t;
  MockAthena athena(t);
  WorkGroupOn(athena, "DuckDB", false);
  AddOrders(athena);
  FastPolling(t);
  t.Query("ATTACH 'athena://us-east-1' AS a (TYPE athena)");
  t.Query("ATTACH 'athena://us-east-1' AS b (TYPE athena, EncryptionOption 'sse_s3')");
  const string count = "SELECT count(*) FROM athena_query('%s', 'SELECT * FROM sales.orders')";
  CheckEq(t.Scalar(duckdb::StringUtil::Format(count, "a")), "3",
          "a scan through the ATTACH without encryption on a bucket workgroup");
  CheckEq(t.Scalar(duckdb::StringUtil::Format(count, "b")), "3", "and through the encrypting ATTACH");
  auto submissions = athena.Submissions();
  Check(submissions.size() == 2 && submissions[0].encryption_option.empty() &&
            submissions[1].encryption_option == "SSE_S3",
        "an execution per scan, each ATTACH with its own result configuration");
}

FED_TEST(SourceAttachRefusesEngineVersionContradictingWorkgroup) {
  FedTestDB t;
  MockAthena athena(t);
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, " +
                            EngineOption(duckdb::ATHENA_ENGINE_VERSION_3) + ")");
  Check(Contains(error, "EngineVersion 'Athena engine version 3' is not supported"),
        "a parseable override contradicting the workgroup's engine is refused: " + error);
  Check(athena.Count("ListDataCatalogs") == 0, "nothing listed after the refusal");
  athena.workgroups["primary"].effective_engine = "Athena engine version 3";
  AddOrders(athena);
  FastPolling(t);
  AttachAthena(t, EngineOption(duckdb::ATHENA_ENGINE_DUCKDB));
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders WHERE id > 1"), "2",
          "the other direction attaches: an engine version 3 workgroup that does not enforce its configuration takes "
          "the DuckDB selection");
  Check(Contains(athena.LastQuery(), "WHERE") && athena.Submissions().back().engine_version == "DuckDB",
        "with the V4 dialect and the engine named on the submission: " + athena.LastQuery());
}

FED_TEST(SourceSettingEngineVersionIsNotCheckedAtAttach) {
  FedTestDB t;
  MockAthena athena(t);
  athena.workgroups["primary"].managed_results = false;
  athena.workgroups["primary"].output_location = "s3://results-bucket/prefix/";
  AddOrders(athena);
  FastPolling(t);
  t.Query("SET athena_engine_version = 'Athena engine version 3'");
  AttachAthena(t);
  Check(athena.Count("ListDataCatalogs") == 0, "a session setting naming another engine does not refuse the ATTACH");
  const string sql = "SELECT count(*) FROM athena_query('ath', 'SELECT * FROM sales.orders')";
  const auto error = t.QueryError(sql);
  Check(Contains(error, "the catalog attached on DuckDB") && athena.Submissions().empty(),
        "a statement in the user's own SQL is refused while the setting routes the catalog to engine version 3: " +
            error);
  t.Query("RESET athena_engine_version");
  CheckEq(t.Scalar(sql), "3", "and runs after the RESET");
}

FED_TEST(SourceAttachEngineVersionOptionWinsOverSetting) {
  AthenaFixture f("EngineVersion 'DuckDB'");
  f.t.Query("SET athena_engine_version = 'Athena engine version 3'");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the pinned catalog still scans");
  auto submissions = f.athena.Submissions();
  Check(submissions.size() == 1 && submissions[0].engine_version == "DuckDB",
        "the ATTACH option pins the catalog: the setting does not reach its submission");
}

FED_TEST(SourceAttachBooleanOptionValueRefusedBySpelling) {
  FedTestDB t;
  MockAthena athena(t);
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, Secret false)");
  Check(Contains(error, "option Secret is set to the boolean 'false'"),
        "an explicit boolean value is refused naming the value it carried: " + error);
  Check(t.http->Requests().empty(), "refused before any request");
}

FED_TEST(SourceEngineVersionSettingIsReadAtSubmission) {
  FedTestDB t;
  MockAthena athena(t);
  athena.workgroups["primary"].managed_results = false;
  athena.workgroups["primary"].output_location = "s3://results-bucket/prefix/";
  AddOrders(athena);
  FastPolling(t);
  AttachAthena(t);
  const string sql = "SELECT count(*) FROM athena_query('ath', 'SELECT * FROM sales.orders')";
  CheckEq(t.Scalar(sql), "3", "the statement works before the SET");
  t.Query("SET athena_engine_version = 'Athena engine version 3'");
  Check(Contains(t.QueryError(sql), "the catalog attached on DuckDB"),
        "a SET between two statements on one ATTACH reaches the next statement, which is refused");
  t.Query("RESET athena_engine_version");
  CheckEq(t.Scalar(sql), "3", "the statement works after the RESET");
  auto bodies = athena.Bodies("StartQueryExecution");
  Check(bodies.size() == 2, "two StartQueryExecution on one ATTACH, none for the refused statement");
  if (bodies.size() == 2) {
    Check(!Contains(bodies[0], "EngineVersion") && !Contains(bodies[1], "EngineVersion"),
          "unset, no field rides: " + bodies[0] + " " + bodies[1]);
  }
}

FED_TEST(SourceAttachDialectNeverReachesTheOtherEngine) {
  FedTestDB t;
  MockAthena athena(t);
  athena.workgroups["primary"].managed_results = false;
  athena.workgroups["primary"].output_location = "s3://results-bucket/prefix/";
  AddOrders(athena);
  FastPolling(t);
  AttachAthena(t);
  t.Query("SET athena_engine_version = 'Athena engine version 3'");
  auto error = t.QueryError("SELECT name FROM ath.sales.orders WHERE id = 2");
  Check(Contains(error, "the catalog attached on DuckDB"),
        "a catalog attached to a DuckDB workgroup is refused instead of sent to engine version 3: " + error);
  Check(athena.Submissions().empty(), "nothing was submitted");
}

FED_TEST(SourceExecutionEngineIsReadBackPerExecution) {
  EngineLog f;
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "a scan under the workgroup's engine");
  f.t.Query("SET athena_engine_version = 'DuckDB'");
  CheckEq(f.t.Scalar(ENGINE_READ), "3", "a statement under the named engine");
  Check(f.athena.S3Gets().size() == 2, "each successful execution read its result once");
  CheckEq(Joined(LogLines(f.t, "Athena query: execution ")),
          "Athena query: execution qid-1 ran on 'DuckDB';Athena query: execution qid-2 ran on 'DuckDB'",
          "each execution logs the engine GetQueryExecution reports for it");
}

FED_TEST(SourceExecutionWhoseReadBackNamesAnotherEngineIsRefused) {
  EngineLog f;
  f.t.Query("SET athena_engine_version = 'DuckDB'");
  f.athena.query_execution_body =
      "{\"QueryExecution\":{\"Status\":{\"State\":\"SUCCEEDED\"},\"EngineVersion\":{\"EffectiveEngineVersion\":"
      "\"Athena engine version 3\"},\"ResultConfiguration\":{\"OutputLocation\":\"s3://results-bucket/prefix/"
      "qid-1.csv\"}}}";
  const auto error = f.t.QueryError(ENGINE_READ);
  Check(Contains(error, "ran on 'Athena engine version 3' although the submission named EngineVersion 'DuckDB'") &&
            f.athena.S3Gets().empty(),
        "a statement whose read-back disagrees with the request is refused before its result is read: " + error);
  CheckEq(Joined(LogLines(f.t, "Athena query: execution qid-1")),
          "Athena query: execution qid-1 ran on 'Athena engine version 3'",
          "the log reports the engine that ran the statement, not the one the setting asked for");
  f.athena.query_execution_body.clear();
  CheckEq(f.t.Scalar(ENGINE_READ), "3", "the connection runs its next statement after the refusal");
}

FED_TEST(SourceFailedExecutionLogsItsEngineAndThenItsFailure) {
  EngineLog f;
  f.t.Query("SET athena_engine_version = 'DuckDB'");
  f.athena.force_state = "FAILED";
  f.athena.force_reason = "SYNTAX_ERROR: line 1:8: mismatched input";
  const auto error = f.t.QueryError(ENGINE_READ);
  Check(Contains(error, "ended FAILED: SYNTAX_ERROR"), "the failed statement reports its reason: " + error);
  CheckEq(Joined(LogLines(f.t, "Athena query: execution qid-1")),
          "Athena query: execution qid-1 ran on 'DuckDB';Athena query: execution qid-1 did not succeed",
          "a FAILED execution logs its engine and outcome without the service failure text");
  f.athena.force_state.clear();
  CheckEq(f.t.Scalar(ENGINE_READ), "3", "the connection runs its next statement after the failure");
}

FED_TEST(SourceExecutionWithoutAReportedEngineLogsThat) {
  EngineLog f;
  f.t.Query("SET athena_engine_version = 'DuckDB'");
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &request) {
    if (op == "GetQueryExecution") {
      f.athena.query_execution_body =
          "{\"QueryExecution\":{\"Status\":{\"State\":\"SUCCEEDED\"},\"ResultConfiguration\":{\"OutputLocation\":"
          "\"s3://results-bucket/prefix/" +
          MockAthena::Field(request.body, "QueryExecutionId") + ".csv\"}}}";
    }
  };
  CheckEq(f.t.Scalar(ENGINE_READ), "3", "a statement whose read-back names no engine");
  CheckEq(Joined(LogLines(f.t, "Athena query: execution qid-1")),
          "Athena query: execution qid-1 ran on no reported engine", "an answer without EngineVersion says so");
}

FED_TEST(SourceAttachUnknownEngineVersionRefused) {
  FedTestDB t;
  MockAthena athena(t);
  auto error =
      t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, EngineVersion 'Athena engine version 27')");
  Check(Contains(error, "EngineVersion 'Athena engine version 27' names no engine this extension knows") &&
            Contains(error, "'DuckDB' and 'Athena engine version 3'"),
        "an option the extension does not know is refused naming the value and canonical engine names: " + error);
  error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, EngineVersion 'athena duckdb')");
  Check(Contains(error, "EngineVersion 'athena duckdb' names no engine this extension knows"),
        "a different case remains unsupported: " + error);
  Check(t.http->Requests().empty(), "refused before any request");
}

FED_TEST(SourceEngineVersionSettingRefusesUnknownNamesWhenSet) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  auto error = t.QueryError("SET athena_engine_version = 'Athena engine version 4'");
  Check(Contains(error, "EngineVersion 'Athena engine version 4' names no engine this extension knows") &&
            Contains(error, "'DuckDB' and 'Athena engine version 3'"),
        "the setting refuses the numbered engine spelling, naming canonical engine names: " + error);
  error = t.QueryError("SET athena_engine_version = 'Athena DuckDB '");
  Check(Contains(error, "EngineVersion 'Athena DuckDB ' names no engine this extension knows"),
        "the alias with trailing whitespace remains unsupported: " + error);
  CheckEq(t.Scalar("SELECT current_setting('athena_engine_version')"), "", "a refused SET stored nothing");
  t.Query("SET athena_engine_version = ''");
  FastPolling(t);
  AttachAthena(t);
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "an empty setting means no field and attaches");
}

FED_TEST(SourceAttachFoldsRegionCaseIntoSigning) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  t.Query("ATTACH 'athena://US-EAST-1' AS ath (TYPE athena)");
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "an uppercased path region attaches and reads");
  auto requests = t.http->RequestsFor("GetWorkGroup");
  Check(!requests.empty() && Contains(requests[0].Header("Authorization"), "/us-east-1/athena/aws4_request"),
        "the credential scope carries the folded lowercase region");
}

FED_TEST(SourceAttachIgnoresOuterPathWhitespaceOnly) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  auto refused = t.con.Query("ATTACH 'athena:// US-EAST-1 ' AS ath (TYPE athena)");
  Check(refused->HasError() && Contains(refused->GetError(), "has whitespace inside it"),
        "whitespace between the scheme and the region is refused: " + refused->GetError());
  Check(t.http->RequestsFor("GetWorkGroup").empty(), "and nothing was sent for it");
  t.Query("ATTACH ' athena://US-EAST-1 ' AS ath (TYPE athena)");
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3",
          "a path with surrounding whitespace is claimed, attaches and reads");
  auto requests = t.http->RequestsFor("GetWorkGroup");
  Check(!requests.empty() && Contains(requests[0].Header("Authorization"), "/us-east-1/athena/aws4_request"),
        "the credential scope carries the folded region");
}

FED_TEST(SourceAttachWhitespaceOnlyRegionTakesTheSecretRegion) {
  AthenaFixture f("", "athena://   ");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "a whitespace-only region is no region");
  for (const auto &request : f.t.http->Requests()) {
    Check(Contains(request.url, "athena.us-east-1.amazonaws.com"), "the secret's region: " + request.url);
  }
}

FED_TEST(SourceAttachByArnReadsTables) {
  AthenaFixture f("", "arn:aws:athena");
  CheckEq(f.t.Scalar("SELECT type FROM duckdb_databases() WHERE database_name = 'ath'"), "athena",
          "arn:aws:athena attaches an Athena catalog");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "and reads its tables");
  const auto requests = f.t.http->Requests();
  Check(!requests.empty() && requests[0].Operation() == "GetWorkGroup", "ATTACH reads the workgroup first");
  for (const auto &request : requests) {
    Check(Contains(request.url, "athena.us-east-1.amazonaws.com"), "in the secret's region: " + request.url);
  }
  if (!requests.empty()) {
    CheckEq(MockAthena::Field(requests[0].body, "WorkGroup"), "primary", "the primary workgroup");
  }
}

FED_TEST(SourceAttachByArnTakesRegionWorkGroupAndCatalogOptions) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  athena.workgroups["wg_a"] = athena.workgroups["primary"];
  athena.databases["other_cat"] = athena.databases["AwsDataCatalog"];
  FastPolling(t);
  AttachAthena(t, "Region 'us-west-2', WorkGroup 'wg_a', Catalog 'other_cat'", "arn:aws:athena");
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3",
          "the bare ARN with every option attaches and reads its tables");
  const auto requests = t.http->Requests();
  Check(requests.size() >= 2 && requests[0].Operation() == "GetWorkGroup", "ATTACH reads the workgroup first");
  if (requests.size() >= 2) {
    CheckEq(MockAthena::Field(requests[0].body, "WorkGroup"), "wg_a", "the WorkGroup option");
    CheckEq(MockAthena::Field(requests[1].body, "CatalogName"), "other_cat",
            "the Catalog option names the catalog listed");
  }
  for (const auto &request : requests) {
    Check(Contains(request.url, "athena.us-west-2.amazonaws.com"), "the Region option: " + request.url);
  }
}

FED_TEST(SourceAttachByArnRefusesRegionInTheArn) {
  FedTestDB t;
  MockAthena athena(t);
  auto error = t.QueryError("ATTACH 'arn:aws:athena:us-east-1' AS ath (TYPE athena)");
  Check(Contains(error, "is not an ARN this extension attaches") && Contains(error, "Region '<region>'"),
        "a region alone in the ARN points to the Region option: " + error);
  Check(t.http->Requests().empty(), "refused before any request");
}

FED_TEST(SourceAttachByWorkgroupArnReadsTables) {
  FedTestDB t;
  MockAthena athena(t);
  athena.workgroups["wg_a"] = athena.workgroups["primary"];
  AddOrders(athena);
  FastPolling(t);
  AttachAthena(t, "", "arn:aws:athena:us-east-1:123456789012:workgroup/wg_a");
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "a workgroup ARN attaches and reads tables");
  const auto requests = t.http->Requests();
  Check(!requests.empty() && requests[0].Operation() == "GetWorkGroup", "ATTACH reads the workgroup first");
  if (!requests.empty()) {
    CheckEq(MockAthena::Field(requests[0].body, "WorkGroup"), "wg_a", "the ARN's workgroup");
  }
  for (const auto &request : requests) {
    Check(Contains(request.url, "athena.us-east-1.amazonaws.com"), "in the ARN's region: " + request.url);
    Check(request.Operation() != "GetCallerIdentity", "no STS call: the account is not checked");
  }
}

FED_TEST(SourceAttachByArnTwiceAndFromASecondConnection) {
  AthenaFixture f("", "arn:aws:athena");
  f.t.Query("ATTACH 'arn:aws:athena:us-east-1:123456789012:workgroup/primary' AS again (TYPE athena)");
  CheckEq(f.t.Scalar("SELECT count(*) FROM again.sales.orders"), "3",
          "the workgroup ARN attaches the same workgroup again under another alias");
  duckdb::Connection second(f.t.db);
  auto result = second.Query("SELECT count(*) FROM ath.sales.orders");
  Check(
      !result->HasError() && ValueAt(*result, 0, 0).ToString() == "3",
      "a second connection reads the catalog attached by ARN: " + (result->HasError() ? result->GetError() : string()));
}

FED_TEST(SourceAttachBareArnTwiceWithDifferentRegions) {
  AthenaFixture f("Region 'us-east-1'", "arn:aws:athena");
  f.t.Query("ATTACH 'arn:aws:athena' AS west (TYPE athena, Region 'us-west-2')");
  CheckEq(f.t.Scalar("SELECT count(*) FROM west.sales.orders"), "3",
          "a second bare-ARN catalog reads tables in its own region");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "and the first keeps reading in its own");
  bool east = false, west = false;
  for (const auto &request : f.t.http->Requests()) {
    east = east || Contains(request.url, "athena.us-east-1.amazonaws.com");
    west = west || Contains(request.url, "athena.us-west-2.amazonaws.com");
  }
  Check(east && west, "each catalog signs for its own regional endpoint");
}

FED_TEST(SourceAttachEmptyOptionValueRefused) {
  FedTestDB t;
  MockAthena athena(t);
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, Secret '')");
  Check(Contains(error, "option Secret is an empty string"),
        "an explicit empty Secret is refused, not read as unset: " + error);
  error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, EngineVersion '')");
  Check(Contains(error, "option EngineVersion is an empty string"),
        "an explicit empty EngineVersion is refused: " + error);
  error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, S3OutputLocation '')");
  Check(Contains(error, "OutputLocation '(empty)' is set from SQL") && Contains(error, "another account"),
        "an empty client location is refused like any other, never asked for a value: " + error);
  Check(t.http->Requests().empty(), "all three refused before any request");
}

FED_TEST(SourceAttachBareFlagOptionRefused) {
  FedTestDB t;
  MockAthena athena(t);
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, Secret)");
  Check(Contains(error, "option Secret is set to the boolean 'true'"),
        "a bare-flag option is refused, and the error names it, not read as the string 'true': " + error);
  Check(t.http->Requests().empty(), "refused before any request");
}

FED_TEST(SourceWorkgroupNameIsNeverCaseFolded) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  auto error = t.QueryError("ATTACH 'athena://us-east-1/PRIMARY' AS ath (TYPE athena)");
  Check(Contains(error, "WorkGroup is not found"),
        "the service matches workgroup names case-sensitively and the client does not fold them: " + error);
  auto wg = athena.Bodies("GetWorkGroup");
  Check(!wg.empty() && MockAthena::Field(wg[0], "WorkGroup") == "PRIMARY",
        "GetWorkGroup carries the ATTACH spelling unchanged");
  Check(athena.Count("ListDataCatalogs") == 0, "the refusal stops at GetWorkGroup");
}

FED_TEST(SourceCatalogNameCarriedAsTyped) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  t.Query("ATTACH 'athena://us-east-1' AS ath (TYPE athena, Catalog 'AwsDataCatalog')");
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the default catalog reads");
  auto dbs = athena.Bodies("ListDatabases");
  Check(!dbs.empty() && MockAthena::Field(dbs[0], "CatalogName") == "AwsDataCatalog",
        "ListDatabases carries the catalog name the ATTACH gave");
  auto tables = athena.Bodies("ListTableMetadata");
  Check(!tables.empty() && MockAthena::Field(tables[0], "CatalogName") == "AwsDataCatalog",
        "ListTableMetadata carries the same name");
}

FED_TEST(SourceAttachWithoutCredentials) {
  FedTestDB t(NoDefaultSecret());
  MockAthena athena(t);
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena)");
  Check(!error.empty(), "no credentials fails the ATTACH: " + error);
  Check(t.http->Requests().empty(), "nothing unsigned is sent");
}

FED_TEST(SourceUnmappedGlueColumnsAreTextOnTheStreamRoute) {
  FedTestDB t;
  MockAthena athena(t);
  auto good = Table("good", {{"a", "int"}});
  good.partition_keys = {{"dt", "string"}};
  athena.AddTable("db", good, "SELECT 1 AS a, '2026' AS dt");
  auto odd = Table("odd", {{"a", "int"}, {"b", "no_such_hive_type"}});
  athena.AddTable("db", odd, "SELECT 1 AS a, 'x' AS b");
  athena.AddTable("db", Table("nocols", {}), "SELECT 1 AS a");
  FastPolling(t);
  t.Query("CALL enable_logging('athena')");
  AttachAthena(t);
  CheckEq(Joined(t.Rows("SELECT table_name FROM duckdb_tables() WHERE database_name = 'ath' ORDER BY 1")),
          "good;nocols;odd",
          "a table with a Glue column the registry cannot type is listed on DuckDB, and so is one with no column");
  CheckEq(DeclaredColumns(t, "odd"), "a:INTEGER;b:VARCHAR", "the column is declared text");
  CheckEq(Joined(t.Rows("SELECT * FROM ath.db.odd")), "1|x", "and read as text");
  Check(Contains(athena.LastQuery(), "CAST(b AS VARCHAR)"),
        "because the fragment asks the engine for the column's text: " + athena.LastQuery());
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_logs WHERE type = 'athena' AND message LIKE "
                   "'%declares column ''b'' as ''no_such_hive_type''%read as text%'"),
          "1", "the catalog logs the column and its Glue type");
}

void CheckBooleanAliasesStayNative(BooleanTable &f, bool csv, const char *disabled) {
  f.t.Query(string("SET disabled_optimizers = '") + disabled + "'");
  CheckEq(Joined(f.t.Rows("SELECT id, b, s.a, s IS NULL FROM db.booleans ORDER BY id")),
          "7|true|false|false;8|false|true|false;9|NULL|NULL|true;10|NULL|NULL|false",
          "native values distinguish null structs from null children");
  Check(!Contains(f.athena.LastQuery(), "CAST(b AS VARCHAR)") && !Contains(f.athena.LastQuery(), "CAST(s AS VARCHAR)"),
        "known types do not request an implicit text projection");
  CheckEq(Joined(f.t.Rows("SELECT id FROM db.booleans WHERE b AND NOT s.a ORDER BY id")), "7",
          "Boolean predicates use native fields");
  CheckEq(Joined(f.t.Rows("SELECT typeof(db.booleans), (db.booleans).s.a FROM db.booleans WHERE id = 8")),
          "STRUCT(id INTEGER, b BOOLEAN, s STRUCT(a BOOLEAN))|true",
          "qualified whole rows preserve their nested Boolean type");
  if (csv && string(disabled).empty()) {
    f.athena.override_metadata = true;
    f.athena.metadata = {{"r", "STRUCT(id INTEGER, b BOOLEAN, s STRUCT(a BOOLEAN))"}};
  }
  auto whole = f.t.Query("SELECT db.booleans AS r FROM db.booleans ORDER BY id");
  CheckEq(whole->GetTypes()[0].ToString(), "STRUCT(id INTEGER, b BOOLEAN, s STRUCT(a BOOLEAN))",
          "whole-row result metadata preserves the native struct");
  if (f.athena.override_metadata) {
    f.athena.metadata = {{"items", "STRUCT(a BOOLEAN)[]"}};
  }
  auto grouped = f.t.Query("SELECT list(s ORDER BY id) AS items FROM db.booleans");
  CheckEq(grouped->GetTypes()[0].ToString(), "STRUCT(a BOOLEAN)[]",
          "computed nested results preserve their element type");
  f.athena.override_metadata = false;
}

FED_TEST(SourceBooleanAliasesStayNativeOnBothRoutes) {
  for (const bool csv : {false, true}) {
    BooleanTable f(csv);
    CheckEq(DeclaredColumns(f.t, "booleans"), "id:INTEGER;b:BOOLEAN;s:STRUCT(a BOOLEAN)",
            "known Boolean aliases preserve scalar and nested declarations");
    f.t.Query("USE ath");
    for (const char *disabled : {"", "remote_pushdown"}) {
      CheckBooleanAliasesStayNative(f, csv, disabled);
    }
  }
}

FED_TEST(SourcePrecisionTimestampColumnsAreTypedOnAthenaDuckDb) {
  FedTestDB t;
  MockAthena athena(t);
  MockTable precise = Table("precise", {{"id", "int"},
                                        {"ts_s", "timestamp_s"},
                                        {"ts_ms", "timestamp_ms"},
                                        {"ts_ns", "timestamp_ns"},
                                        {"t_ns", "time_ns"}});
  athena.AddTable(
      "db", precise,
      "SELECT 1 AS id, '2026-01-01 12:00:00'::TIMESTAMP_S AS ts_s, '2026-01-01 12:00:00.123'::TIMESTAMP_MS AS "
      "ts_ms, '2026-01-01 12:00:00.123456789'::TIMESTAMP_NS AS ts_ns, '12:34:56.123456789'::TIME_NS AS t_ns");
  FastPolling(t);
  AttachAthena(t);
  CheckEq(DeclaredColumns(t, "precise"),
          "id:INTEGER;ts_s:TIMESTAMP_S;ts_ms:TIMESTAMP_MS;ts_ns:TIMESTAMP_NS;t_ns:TIME_NS",
          "the engine's precision spellings are listed typed on DuckDB by the one decision per type and engine");
  CheckEq(Joined(t.Rows("SELECT id, ts_s, ts_ms, ts_ns, t_ns FROM ath.db.precise")),
          "1|2026-01-01 12:00:00|2026-01-01 12:00:00.123|2026-01-01 12:00:00.123456789|12:34:56.123456789",
          "and read through the Arrow stream the local writer produces, every unit kept");
}

FED_TEST(SourceIcebergMirrorSpellingsAreTypedOnTheStreamRoute) {
  FedTestDB t;
  MockAthena athena(t);
  auto mirrored = Table(
      "mirrored",
      {{"id", "int"}, {"bl", "varbyte"}, {"l", "list<int>"}, {"c", "char"}, {"z", "timestamp_with_local_time_zone"}});
  athena.AddTable("db", mirrored,
                  "SELECT 1 AS id, '\\x01\\x02'::BLOB AS bl, [1, 2]::INTEGER[] AS l, 'x' AS c, "
                  "'2026-01-01 12:00:00+00'::TIMESTAMPTZ AS z");
  FastPolling(t);
  t.Query("CALL enable_logging('athena')");
  AttachAthena(t);
  CheckEq(DeclaredColumns(t, "mirrored"), "id:INTEGER;bl:BLOB;l:INTEGER[];c:VARCHAR;z:TIMESTAMP WITH TIME ZONE",
          "the Glue mirror spellings of Iceberg binary and list columns, bare char and the engine's local time zone "
          "timestamp are listed typed");
  CheckEq(Joined(t.Rows("SELECT id, bl, l, c, z FROM ath.db.mirrored")), "1|\\x01\\x02|[1, 2]|x|2026-01-01 12:00:00+00",
          "and their values arrive native through the Arrow stream");
  CheckEq(Joined(t.Rows("SELECT typeof(bl), typeof(l), typeof(c), typeof(z) FROM ath.db.mirrored")),
          "BLOB|INTEGER[]|VARCHAR|TIMESTAMP WITH TIME ZONE", "typed on the pushed read");
  Check(!Contains(athena.LastQuery(), "CAST("), "with no text projection asked of the engine: " + athena.LastQuery());
  CheckEq(Joined(t.Rows("SELECT column_name || ':' || column_type FROM (DESCRIBE ath.db.mirrored)")),
          "id:INTEGER;bl:BLOB;l:INTEGER[];c:VARCHAR;z:TIMESTAMP WITH TIME ZONE", "and DESCRIBE agrees");
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_logs WHERE type = 'athena' AND message LIKE '%cannot type%'"), "0",
          "and no column is logged as one the catalog cannot type");
}

FED_TEST(SourceUnmarkedListMirrorsStayText) {
  FedTestDB t;
  MockAthena athena(t);
  auto lists = Table("lists", {{"id", "int"}, {"lt", "list<string>"}, {"lz", "list<timestamp>"}, {"li", "list<int>"}});
  athena.AddTable("db", lists,
                  "SELECT 1 AS id, ['12:34:56'::TIME] AS lt, ['2026-01-01 12:00:00+00'::TIMESTAMPTZ] AS lz, [7] AS li");
  FastPolling(t);
  AttachAthena(t);
  t.Query("CALL enable_logging('athena')");
  CheckEq(
      DeclaredColumns(t, "lists"), "id:INTEGER;lt:VARCHAR;lz:VARCHAR;li:INTEGER[]",
      "a list whose Glue element the Iceberg mirror also writes for time, uuid or timestamptz stays text on a table "
      "without the Iceberg marker");
  Check(AnyContains(LogLines(t, "Athena ATTACH: table 'db.lists' declares column 'lt' as 'list<string>'"),
                    "which only an Iceberg table read can type, so the column is declared and read as text"),
        "and the schema load says why");
  CheckEq(Joined(t.Rows("SELECT id, lt, lz, li FROM ath.db.lists")), "1|['12:34:56']|['2026-01-01 12:00:00+00']|[7]",
          "so the engine's values still arrive as their text instead of a refused mismatch");
  Check(Contains(athena.LastQuery(), "CAST(lt AS VARCHAR)") && Contains(athena.LastQuery(), "CAST(lz AS VARCHAR)") &&
            !Contains(athena.LastQuery(), "CAST(li AS VARCHAR)"),
        "through the text projection, which the exact list keeps out of: " + athena.LastQuery());
  CheckEq(Joined(t.Rows("SELECT column_name || ':' || column_type FROM (DESCRIBE ath.db.lists)")),
          "id:INTEGER;lt:VARCHAR;lz:VARCHAR;li:INTEGER[]", "and DESCRIBE still answers");
}

FED_TEST(SourceHiveNestedStringColumnsStayTypedWithoutTheMarker) {
  FedTestDB t;
  MockAthena athena(t);
  athena.AddTable(
      "db",
      Table("nested",
            {{"id", "int"}, {"tags", "array<string>"}, {"st", "struct<u:string>"}, {"mp", "map<string,timestamp>"}}),
      "SELECT 1 AS id, ['a'] AS tags, {'u': 'x'} AS st, MAP {'k': TIMESTAMP '2024-01-02 03:04:05'} AS mp");
  FastPolling(t);
  AttachAthena(t);
  CheckEq(DeclaredColumns(t, "nested"), "id:INTEGER;tags:VARCHAR[];st:STRUCT(u VARCHAR);mp:MAP(VARCHAR, TIMESTAMP)",
          "a Hive spelling holding string and timestamp nodes keeps its Glue type on a table without the Iceberg "
          "marker");
  CheckEq(Joined(t.Rows("SELECT tags[1], st.u, mp['k'] FROM ath.db.nested")), "a|x|2024-01-02 03:04:05",
          "and reads under it");
  Check(!Contains(SubmittedQueries(athena), "WHERE 1 = 0") && !Contains(SubmittedQueries(athena), "CAST("),
        "with no type query and no text cast: " + SubmittedQueries(athena));
}

FED_TEST(SourceTypedMirrorColumnBesideAnAdoptedStringSiblingReads) {
  FedTestDB t;
  MockAthena athena(t);
  auto mixed = Table("mixed", {{"id", "int"}, {"payload", "varbyte"}, {"tm", "string"}});
  mixed.parameters_json = "{\"table_type\":\"ICEBERG\"}";
  athena.AddTable("db", mixed, "SELECT 1 AS id, '\\x01'::BLOB AS payload, '12:00:00'::TIME AS tm");
  FastPolling(t);
  AttachAthena(t);
  CheckEq(Joined(t.Rows("SELECT * FROM ath.db.mixed")), "1|\\x01|12:00:00",
          "a typed mirror column beside a time column the Iceberg mirror spells string reads on a marked table");
  auto typed = t.Query("SELECT payload, tm FROM ath.db.mixed");
  CheckEq(typed->GetTypes()[0].ToString() + "|" + typed->GetTypes()[1].ToString(), "BLOB|TIME",
          "with the registry's type for the binary column and the engine's adopted type for the time column");
}

FED_TEST(SourceUnknownGlueTypeArrivingNestedIsReadAsTextOnTheStreamRoute) {
  FedTestDB t;
  MockAthena athena(t);
  auto rowed = Table("rowed", {{"id", "int"}, {"s", "row(a int)"}});
  athena.AddTable("db", rowed, "SELECT 1 AS id, {'a': 1} AS s");
  FastPolling(t);
  AttachAthena(t);
  CheckEq(DeclaredColumns(t, "rowed"), "id:INTEGER;s:VARCHAR",
          "a Trino-spelled row column the registry cannot type is listed as text");
  t.Query("CREATE TABLE rowed_local AS SELECT id, s FROM ath.db.rowed");
  CheckEq(Joined(t.Rows("SELECT id, typeof(s), s FROM rowed_local")), "1|VARCHAR|{'a': 1}",
          "and a pushed read returns the engine's own text rendering of the value, never the engine's type");
}

FED_TEST(SourceUnmappedGlueColumnIsTextUnderTheAttachDatabase) {
  FedTestDB t;
  MockAthena athena(t);
  auto rowed = Table("rowed", {{"id", "int"}, {"s", "row(a int)"}});
  athena.AddTable("db", rowed, "SELECT 1 AS id, {'a': 1} AS s");
  FastPolling(t);
  AttachAthena(t, "Database 'db'");
  t.Query("USE ath");
  CheckEq(Joined(t.Rows("SELECT typeof(s), s FROM rowed")), "VARCHAR|{'a': 1}",
          "a bare table name under the attach database reads the column as text");
  Check(Contains(athena.LastQuery(), "CAST(s AS VARCHAR)"), "through the projection: " + athena.LastQuery());
}

FED_TEST(SourceCteNamedLikeATableOfTheMainDatabaseIsNotWrapped) {
  FedTestDB t;
  MockAthena athena(t);
  t.Query("CALL enable_logging('athena')");
  auto rowed = Table("rowed", {{"id", "int"}, {"s", "row(a int)"}});
  athena.AddTable("main", rowed, "SELECT 1 AS id, {'a': 1} AS s");
  auto typed = Table("typed", {{"id", "int"}, {"s", "string"}});
  athena.AddTable("db", typed, "SELECT 1 AS id, 'plain' AS s");
  FastPolling(t);
  AttachAthena(t);
  CheckEq(Joined(t.Rows("SELECT typeof(s) FROM ath.main.rowed")), "VARCHAR", "the main database's table reads as text");
  CheckEq(Joined(t.Rows("WITH rowed AS (SELECT 1 AS id, 5 AS s) SELECT rowed.s, typeof(rowed.s) FROM ath.db.typed JOIN "
                        "rowed USING (id)")),
          "5|INTEGER", "a CTE named like that table is the CTE, its column untouched");
  Check(!Contains(athena.LastQuery(), "CAST("), "and no projection is wrapped around it: " + athena.LastQuery());
  t.Query("USE ath");
  CheckEq(Joined(t.Rows("WITH rowed AS (SELECT id, s FROM rowed WHERE id = 1) SELECT s, typeof(s) FROM rowed")),
          "{'a': 1}|VARCHAR", "a CTE's own body still names the table, which keeps reading as text");
  CheckEq(t.Scalar("WITH rowed AS (SELECT 1 AS id) SELECT count(*) FROM ath.rowed"), "1",
          "a two-part name shadowed by a CTE still answers");
  const auto declined = Joined(LogLines(t, "Athena query: pushdown declined"));
  Check(Contains(declined, "pushdown declined on ath: a CTE named like a table of the catalog") &&
            !Contains(declined, "rowed"),
        "the decline names the construct, never the table: " + declined);
  CheckEq(Joined(t.Rows("WITH a AS (SELECT id, s FROM rowed), rowed AS (SELECT 1 AS id, 5 AS s) SELECT s, typeof(s) "
                        "FROM a")),
          "{'a': 1}|VARCHAR", "as does an earlier sibling's body, which cannot see the later CTE");
}

FED_TEST(SourceZonedTimeColumnReadsThroughItsTextOnTheScanAndStaysTheEnginesOnFragments) {
  FedTestDB t;
  MockAthena athena(t);
  auto zoned = Table("zoned", {{"id", "int"}, {"ttz", "timetz"}});
  athena.AddTable("db", zoned, "SELECT 1 AS id, '12:34:56+02'::TIMETZ AS ttz");
  FastPolling(t);
  AttachAthena(t);
  t.Query("CREATE TABLE ids AS SELECT 1 AS id");
  CheckEq(Joined(t.Rows("SELECT typeof(z.ttz), z.ttz FROM ath.db.zoned z JOIN ids USING (id)")),
          "TIME WITH TIME ZONE|12:34:56+02",
          "the whole-table scan asks the engine for the zoned time's text and reads it back typed");
  Check(Contains(athena.LastQuery(), "CAST(ttz AS VARCHAR) AS ttz"),
        "through the scan's projection, the one text predicate's whole-table arm: " + athena.LastQuery());
  t.Query("CREATE TABLE pushed_default AS SELECT ttz FROM ath.db.zoned WHERE id = 1");
  Check(Contains(athena.LastQuery(), "SELECT ttz FROM db.zoned") && !Contains(athena.LastQuery(), "CAST("),
        "a pushed fragment leaves a restated type to the engine's stream: " + athena.LastQuery());
  CheckEq(Joined(t.Rows("SELECT typeof(ttz), ttz FROM pushed_default")), "TIME|12:34:56",
          "an engine writing Arrow without lossless conversion drops the offset, the limit of a flag-off engine");
  duckdb::DuckDB writer_db(nullptr);
  duckdb::Connection writer(writer_db);
  writer.Query("SET arrow_lossless_conversion = true");
  athena.rewrite_stream = [&](const string &query, const string &bytes) {
    if (!Contains(query, "zoned") || Contains(query, "CAST(")) {
      return bytes;
    }
    return fedtest::ArrowIpcFromQuery(
        writer, "SELECT '12:34:56+02'::TIMETZ AS ttz",
        fedtest::FieldMetadata{{"ttz", {{duckdb::ATHENA_TYPE_DETAILS_KEY, "TIME WITH TIME ZONE"}}}});
  };
  t.Query("CREATE TABLE pushed_lossless AS SELECT ttz FROM ath.db.zoned WHERE id >= 1");
  CheckEq(Joined(t.Rows("SELECT typeof(ttz), ttz FROM pushed_lossless")), "TIME WITH TIME ZONE|12:34:56+02",
          "and the lossless Arrow the DuckDB stream writes today arrives typed with its offset, untouched by "
          "the type restatement");
}

FED_TEST(SourceCorrelatedSchemaQualifiedColumnKeepsItsSchema) {
  FedTestDB t;
  MockAthena athena(t);
  auto rowed = Table("rowed", {{"id", "int"}, {"dt", "string"}});
  athena.AddTable("db", rowed, "SELECT 1 AS id, '2026' AS dt");
  athena.AddTable("db2", rowed, "SELECT 1 AS id, '2027' AS dt");
  auto plain = Table("plain", {{"id", "int"}, {"n", "int"}});
  athena.AddTable("db", plain, "SELECT 1 AS id, 7 AS n");
  FastPolling(t);
  AttachAthena(t);
  CheckEq(
      Joined(t.Rows("SELECT dt FROM ath.db.rowed WHERE EXISTS (SELECT 1 FROM ath.db2.rowed WHERE db2.rowed.dt = "
                    "db.rowed.dt)")),
      "",
      "the outer table's column keeps its schema inside the subquery, so the two tables compare and no row matches");
  Check(Contains(athena.LastQuery(), "db.rowed.dt"),
        "the fragment keeps the outer reference qualified where a same-named table provides the column: " +
            athena.LastQuery());
  CheckEq(Joined(t.Rows("SELECT dt FROM ath.db.rowed WHERE EXISTS (SELECT 1 FROM ath.db.plain WHERE plain.id = 1 AND "
                        "db.rowed.dt = '2026')")),
          "2026", "a reference to a column the inner scope does not declare still binds to the outer table");
  Check(Contains(athena.LastQuery(), "db.rowed.dt = "), "and ships as written rather than bare: " + athena.LastQuery());
}

struct UnmappedShapeFixture {
  explicit UnmappedShapeFixture(bool csv = false) : athena(t) {
    if (csv) {
      athena.workgroups["primary"].managed_results = false;
      athena.workgroups["primary"].output_location = "s3://results-bucket/prefix/";
    }
    auto rowed = Table("rowed", {{"id", "int"}, {"s", "row(a int)"}});
    rowed.partition_keys = {{"dt", "string"}};
    athena.AddTable("db", rowed, "SELECT 1 AS id, {'a': 1} AS s, '2026' AS dt");
    athena.AddTable("db", Table("typed", {{"id", "int"}, {"s", "string"}}), "SELECT 1 AS id, 'plain' AS s");
    athena.AddTable("db", Table("plain", {{"id", "int"}, {"n", "int"}}), "SELECT 1 AS id, 7 AS n");
    FastPolling(t);
    AttachAthena(t);
  }
  string Local(const string &sql) {
    t.Query("CREATE OR REPLACE TABLE scratch AS " + sql);
    return Joined(t.Rows("SELECT column_name || ':' || column_type FROM (DESCRIBE scratch)")) + " = " +
           Joined(t.Rows("SELECT * FROM scratch"));
  }
  FedTestDB t;
  MockAthena athena;
};

FED_TEST(SourceUnmappedGlueColumnIsTextThroughAliasesAndQualifiersOnTheStreamRoute) {
  UnmappedShapeFixture f;
  CheckEq(f.Local("SELECT * FROM ath.db.rowed"), "id:INTEGER;s:VARCHAR;dt:VARCHAR = 1|{'a': 1}|2026",
          "a star over the table reads every column, the one the registry cannot type as text");
  Check(Contains(f.athena.LastQuery(), "CAST(s AS VARCHAR) AS s"),
        "because the fragment reads the table through a projection that asks the engine for the column's text: " +
            f.athena.LastQuery());
  CheckEq(f.Local("SELECT s AS payload FROM ath.db.rowed"), "payload:VARCHAR = {'a': 1}", "an alias keeps the text");
  CheckEq(f.Local("SELECT id AS s FROM ath.db.rowed"), "s:INTEGER = 1",
          "a typed column aliased to that column's name keeps its type");
  CheckEq(f.Local("SELECT r.s, t.s AS ts FROM ath.db.rowed r JOIN ath.db.typed t ON r.id = t.id"),
          "s:VARCHAR;ts:VARCHAR = {'a': 1}|plain",
          "a qualified column keeps the text where another table of the fragment types the same name");
}

FED_TEST(SourceUnmappedGlueColumnIsTextThroughNestedShapesOnTheStreamRoute) {
  UnmappedShapeFixture f;
  CheckEq(f.Local("SELECT * FROM ath.db.rowed JOIN ath.db.plain USING (id)"),
          "id:INTEGER;s:VARCHAR;dt:VARCHAR;n:INTEGER = 1|{'a': 1}|2026|7", "a star over a join");
  CheckEq(f.Local("SELECT * EXCLUDE (id, dt) FROM ath.db.rowed"), "s:VARCHAR = {'a': 1}", "a star with EXCLUDE");
  CheckEq(f.Local("SELECT s FROM (SELECT s FROM ath.db.rowed) sub"), "s:VARCHAR = {'a': 1}", "a subquery");
  CheckEq(f.Local("WITH c AS (SELECT s FROM ath.db.rowed) SELECT s FROM c"), "s:VARCHAR = {'a': 1}", "a CTE");
  CheckEq(f.Local("SELECT s FROM ath.db.rowed UNION ALL SELECT s FROM ath.db.rowed"), "s:VARCHAR = {'a': 1};{'a': 1}",
          "a set operation");
  CheckEq(f.Local("SELECT id, (SELECT s FROM ath.db.rowed) AS nested FROM ath.db.plain"),
          "id:INTEGER;nested:VARCHAR = 1|{'a': 1}", "a scalar subquery");
  CheckEq(f.Local("WITH rowed AS (SELECT * FROM ath.db.rowed) SELECT s FROM rowed"), "s:VARCHAR = {'a': 1}",
          "a CTE named after the table it reads is fine");
  Check(
      Contains(f.t.QueryError("WITH rowed AS (SELECT 1 AS id) SELECT * FROM ath.db.rowed JOIN rowed USING (id)"),
               "Alias the table"),
      "a relation sharing the table's name in one FROM is refused with the remedy, never read with the engine's type");
}

FED_TEST(SourceUnmappedGlueColumnIsTextUnderPushedExpressionsOnTheStreamRoute) {
  UnmappedShapeFixture f;
  CheckEq(f.Local("SELECT upper(s) AS u FROM ath.db.rowed WHERE s LIKE '%a%'"), "u:VARCHAR = {'A': 1}",
          "a pushed expression over the column runs on its text");
  CheckEq(f.Local("SELECT id FROM ath.db.plain ORDER BY (SELECT upper(s) FROM ath.db.rowed)"), "id:INTEGER = 1",
          "so does one inside a result modifier");
  CheckEq(f.Local("SELECT x FROM (VALUES ((SELECT s FROM ath.db.rowed))) v(x)"), "x:VARCHAR = {'a': 1}",
          "and one inside a VALUES list");
}

FED_TEST(SourceUnmappedGlueColumnKeepsSchemaQualifiedReferencesOnTheStreamRoute) {
  UnmappedShapeFixture f;
  f.t.Query("USE ath");
  CheckEq(Joined(f.t.Rows("SELECT typeof(db.rowed.s), typed.s FROM db.rowed JOIN db.typed ON rowed.id = typed.id")),
          "VARCHAR|plain", "a schema-qualified column of the wrapped table resolves through the table's name");
  Check(Contains(f.athena.LastQuery(), "rowed.s") && !Contains(f.athena.LastQuery(), "db.rowed.s"),
        "because the fragment drops the schema the wrapper cannot carry: " + f.athena.LastQuery());
  CheckEq(Joined(f.t.Rows("SELECT typeof(db.rowed.s) FROM db.rowed JOIN db.typed USING (id) WHERE db.rowed.id = 1")),
          "VARCHAR", "also through a USING join, where no qualifier is redundant");
  CheckEq(Joined(f.t.Rows("SELECT id FROM db.rowed WHERE EXISTS (SELECT 1 FROM db.plain WHERE plain.id = db.rowed.id "
                          "AND db.rowed.s IS NOT NULL)")),
          "1", "and from a correlated subquery");
}

FED_TEST(SourceUnmappedGlueColumnRefusesAShadowedSchemaQualifiedReferenceOnTheStreamRoute) {
  UnmappedShapeFixture f;
  f.t.Query("USE ath");
  const auto submitted = f.athena.Submissions().size();
  Check(Contains(f.t.QueryError("SELECT id FROM db.rowed WHERE EXISTS (SELECT 1 FROM db.typed AS rowed WHERE rowed.id "
                                "= db.rowed.id)"),
                 "Alias the table"),
        "a nested FROM binding the table's name is refused with the remedy");
  Check(Contains(f.t.QueryError("SELECT id FROM db.rowed WHERE EXISTS (SELECT 1 FROM db.typed AS rowed WHERE EXISTS "
                                "(SELECT 1 FROM db.plain WHERE plain.id = db.rowed.id))"),
                 "Alias the table"),
        "as is a reference below the FROM that binds the name");
  Check(f.athena.Submissions().size() == submitted + 1 && f.athena.MetadataQueryCount() == 1,
        "only the table's schema read reached the service, and once; no fragment: " + SubmittedQueries(f.athena));
  CheckEq(Joined(f.t.Rows("SELECT id FROM db.rowed AS r WHERE EXISTS (SELECT 1 FROM db.typed AS rowed WHERE rowed.id = "
                          "r.id)")),
          "1", "the remedy runs");
}

FED_TEST(SourceUnmappedGlueColumnKeepsSchemaQualifiedWholeRows) {
  for (const bool csv : {false, true}) {
    UnmappedShapeFixture f(csv);
    f.t.Query("USE ath");
    const vector<string> queries = {"SELECT typeof(db.rowed), db.rowed FROM db.rowed",
                                    "SELECT list(db.rowed) FROM db.rowed",
                                    "SELECT typeof(ath.db.rowed), ath.db.rowed FROM ath.db.rowed",
                                    "SELECT list(ath.db.rowed) FROM ath.db.rowed",
                                    "SELECT (SELECT db.rowed) FROM db.rowed",
                                    "SELECT l.r FROM db.rowed, LATERAL (SELECT db.rowed AS r) l",
                                    "SELECT list_transform([42], lambda rowed: db.rowed) FROM db.rowed",
                                    "SELECT db.rowed FROM db.rowed JOIN db.plain USING (id)",
                                    "SELECT db.rowed FROM db.rowed UNION ALL SELECT db.rowed FROM db.rowed"};
    for (const auto &sql : queries) {
      CheckNoThrow(
          [&] {
            f.t.Query("SET disabled_optimizers = 'remote_pushdown'");
            const auto expected = Joined(f.t.Rows(sql));
            f.t.Query("SET disabled_optimizers = ''");
            CheckEq(Joined(f.t.Rows(sql)), expected, "whole-row binding and text fields survive: " + sql);
          },
          sql);
    }
  }
}

FED_TEST(SourceUnmappedGlueColumnKeepsWholeRowNameCollisions) {
  for (const bool csv : {false, true}) {
    FedTestDB t;
    MockAthena athena(t);
    if (csv) {
      athena.workgroups["primary"].managed_results = false;
      athena.workgroups["primary"].output_location = "s3://results-bucket/prefix/";
    }
    athena.AddTable("db", Table("rowed", {{"rowed", "int"}, {"s", "row(a int)"}}), "SELECT 7 AS rowed, {'a': 1} AS s");
    athena.AddTable("db", Table("fields", {{"db", "struct<rowed:int>"}, {"rowed", "int"}}),
                    "SELECT {'rowed': 42} AS db, 9 AS rowed");
    FastPolling(t);
    AttachAthena(t);
    t.Query("USE ath");
    const vector<string> queries = {"SELECT typeof(db.rowed), db.rowed FROM db.rowed",
                                    "SELECT db.rowed FROM db.rowed CROSS JOIN db.fields",
                                    "SELECT db.rowed FROM db.rowed CROSS JOIN db.fields AS db",
                                    "SELECT list_transform([42], lambda rowed: db.rowed) FROM db.rowed"};
    for (const auto &sql : queries) {
      CheckNoThrow(
          [&] {
            t.Query("SET disabled_optimizers = 'remote_pushdown'");
            const auto expected = Joined(t.Rows(sql));
            t.Query("SET disabled_optimizers = ''");
            CheckEq(Joined(t.Rows(sql)), expected, "columns, fields and whole rows keep their binding order: " + sql);
          },
          sql);
    }
  }
}

FED_TEST(SourceUnmappedGlueColumnDropsTheSchemaInsideLambdasAsTheEngineBindsThem) {
  UnmappedShapeFixture f;
  f.t.Query("USE ath");
  CheckEq(Joined(f.t.Rows("SELECT typeof(l[1]), l[1] FROM (SELECT list_transform([{'rowed': {'s': 42}}], lambda db: "
                          "db.rowed.s) AS l FROM db.rowed)")),
          "VARCHAR|{'a': 1}",
          "a qualified reference inside a lambda binds the FROM table before a parameter named like the schema, as the "
          "engine binds it, so it reads the table's text");
  Check(Contains(f.athena.LastQuery(), "lambda db: rowed.s") && !Contains(f.athena.LastQuery(), "db.rowed.s"),
        "because the fragment drops the schema inside the lambda too: " + f.athena.LastQuery());
  CheckEq(Joined(f.t.Rows("SELECT list_transform([1], lambda rowed: db.rowed.id) FROM db.rowed")), "[1]",
          "a parameter named like the table captures nothing either, the FROM wins");
  CheckEq(Joined(f.t.Rows("SELECT list_transform([1], lambda x: x + db.rowed.id) FROM db.rowed")), "[2]",
          "and a lambda body's arithmetic over the table column reads it");
  CheckEq(Joined(f.t.Rows("SELECT list_transform([{'rowed': {'zz': 42}}], lambda db: db.rowed.zz) FROM db.rowed")),
          "[42]", "a field that names no column of the table stays the parameter's, as the engine binds it");
  Check(Contains(f.athena.LastQuery(), "db.rowed.zz"),
        "so the fragment leaves that reference as written: " + f.athena.LastQuery());
}

FED_TEST(SourceUnmappedGlueColumnDropsTheSchemaOfAStructFieldReferenceOnTheStreamRoute) {
  FedTestDB t;
  MockAthena athena(t);
  athena.AddTable("db", Table("rowed", {{"id", "int"}, {"v", "struct<p:int>"}, {"s", "row(a int)"}}),
                  "SELECT 1 AS id, {'p': 7} AS v, {'a': 1} AS s");
  athena.AddTable("db", Table("plain", {{"id", "int"}, {"n", "int"}}), "SELECT 1 AS id, 7 AS n");
  FastPolling(t);
  AttachAthena(t);
  t.Query("USE ath");
  CheckEq(Joined(t.Rows("SELECT db.rowed.v.p FROM db.rowed JOIN db.plain USING (id)")), "7",
          "a struct field reached through the table's schema reads where a USING join keeps the qualifier");
  Check(Contains(athena.LastQuery(), "rowed.v.p") && !Contains(athena.LastQuery(), "db.rowed.v.p"),
        "because the fragment drops the schema from a four-part reference too: " + athena.LastQuery());
}

FED_TEST(SourceUnmappedGlueColumnDropsTheSchemaInsideALateralSubqueryOnTheStreamRoute) {
  UnmappedShapeFixture f;
  f.t.Query("USE ath");
  CheckEq(Joined(f.t.Rows("SELECT l.x FROM db.rowed CROSS JOIN LATERAL (SELECT db.rowed.s AS x) l")), "{'a': 1}",
          "a correlated reference inside a lateral subquery reads the text");
  Check(Contains(f.athena.LastQuery(), "rowed.s AS x") && !Contains(f.athena.LastQuery(), "db.rowed.s"),
        "because the fragment drops the schema below the FROM too: " + f.athena.LastQuery());
  CheckEq(Joined(f.t.Rows("SELECT l.x FROM db.rowed, LATERAL (SELECT db.rowed.s AS x) l")), "{'a': 1}",
          "as it does for the comma form");
}

FED_TEST(SourceUnmappedGlueColumnDropsTheSchemaInsideACteOfASubqueryOnTheStreamRoute) {
  UnmappedShapeFixture f;
  f.t.Query("USE ath");
  CheckEq(Joined(f.t.Rows("SELECT (WITH c AS (SELECT db.rowed.s AS v) SELECT v FROM c) FROM db.rowed JOIN db.plain "
                          "USING (id)")),
          "{'a': 1}", "a correlated reference inside a CTE of a scalar subquery reads the text");
  Check(Contains(f.athena.LastQuery(), "WITH c AS (SELECT rowed.s AS v)") &&
            !Contains(f.athena.LastQuery(), "db.rowed.s"),
        "because the CTE body drops the schema like the select around it: " + f.athena.LastQuery());
  CheckEq(Joined(f.t.Rows("SELECT l.v FROM db.rowed, LATERAL (WITH c AS (SELECT db.rowed.s AS v) SELECT v FROM c) l")),
          "{'a': 1}", "as does one inside a lateral subquery");
  CheckEq(Joined(f.t.Rows("SELECT (SELECT (WITH c AS (SELECT db.rowed.s AS v) SELECT v FROM c)) FROM db.rowed JOIN "
                          "db.plain USING (id)")),
          "{'a': 1}", "and one two subqueries down");
  CheckEq(
      Joined(f.t.Rows("SELECT (WITH rowed AS (SELECT db.rowed.s AS v) SELECT v FROM rowed) FROM db.rowed")), "{'a': 1}",
      "a CTE named like the table binds nothing inside its own body, which the binder reads in the enclosing scope, "
      "so the reference still drops the schema");
  Check(Contains(f.t.QueryError("SELECT (SELECT (WITH c AS (SELECT db.rowed.s AS v) SELECT v FROM c) FROM db.typed AS "
                                "rowed) FROM db.rowed"),
                 "Alias the table"),
        "a FROM between the table and the CTE body that binds the name is refused with the remedy");
  Check(
      Contains(f.t.QueryError("SELECT (WITH c AS (SELECT db.rowed.s AS v FROM db.typed AS rowed) SELECT v FROM c) FROM "
                              "db.rowed JOIN db.plain USING (id)"),
               "Alias the table"),
      "a CTE body that binds the table's name itself is refused with the remedy");
}

FED_TEST(SourceUnmappedGlueColumnRewritesTheJsonArrowOperandOnTheStreamRoute) {
  FedTestDB t;
  MockAthena athena(t);
  athena.AddTable("db", Table("jt", {{"id", "int"}, {"db", "string"}, {"jt", "string"}, {"s", "row(a int)"}}),
                  "SELECT 1 AS id, '{\"x\": 11}' AS db, '{\"x\": 22}' AS jt, {'a': 1} AS s");
  athena.AddTable("db", Table("plain", {{"id", "int"}, {"n", "int"}}), "SELECT 1 AS id, 7 AS n");
  FastPolling(t);
  AttachAthena(t);
  t.Query("USE ath");
  CheckEq(Joined(t.Rows("SELECT db.jt.db -> '$.x' FROM db.jt JOIN db.plain USING (id)")), "11",
          "the JSON arrow's operand, a lambda to the parser, drops the schema like any other reference");
  Check(Contains(athena.LastQuery(), "jt.db -> ") && !Contains(athena.LastQuery(), "db.jt.db"),
        "and the fragment ships the rewritten operand: " + athena.LastQuery());
  CheckEq(Joined(t.Rows("SELECT db.jt.jt -> '$.x' FROM db.jt JOIN db.plain USING (id)")), "22",
          "whatever the column is named");
}

FED_TEST(SourceScanStreamedEndToEnd) {
  AthenaFixture f;
  auto rows = f.t.Rows("SELECT id, name, amount, day FROM ath.sales.orders ORDER BY id");
  CheckEq(Joined(rows), "1|ann|10.50|2026-01-01;2|bob|20.00|2026-01-02;3|cy|30.25|2026-01-03", "every row");
  Check(f.athena.Submissions().size() == 1, "one data execution per fragment");
  Check(f.athena.Count("GetQueryResults") == 0, "the schema comes off the fragment's own result stream");
  auto gets = f.athena.StreamGets();
  Check(gets.size() == 1 && gets[0] == "qid-1", "the scan reads its data execution");
  auto get = f.t.http->Requests().back();
  Check(Contains(get.Header("Authorization"), "AWS4-HMAC-SHA256"), "the result stream GET is signed");
  CheckEq(get.url, "https://athena.us-east-1.amazonaws.com/query-executions/qid-1/result-stream", "result-stream URL");
}

FED_TEST(SourceStreamedScanInChunks) {
  AthenaFixture f;
  f.athena.chunk_bytes = 7;
  CheckEq(f.t.Scalar("SELECT sum(id) FROM ath.sales.orders"), "6", "a body delivered in small pieces decodes");
}

FED_TEST(SourceStreamedLargeResult) {
  FedTestDB t;
  MockAthena athena(t);
  MockTable big;
  big.name = "big";
  big.columns = {{"i", "bigint"}, {"s", "string"}};
  athena.AddTable("db", big, "SELECT range AS i, 'row' || range AS s FROM range(50000)");
  athena.chunk_bytes = 4096;
  FastPolling(t);
  AttachAthena(t);
  CheckEq(t.Scalar("SELECT count(*) FROM ath.db.big"), "50000", "every row of a multi-batch result");
  CheckEq(t.Scalar("SELECT max(s) FROM (SELECT * FROM ath.db.big)"), "row9999", "string values intact");
}

FED_TEST(SourcePushedDownFragmentSql) {
  AthenaFixture f;
  f.t.Query("SELECT name FROM ath.sales.orders WHERE amount > 15 ORDER BY name LIMIT 1");
  auto sql = f.athena.LastQuery();
  Check(Contains(sql, "FROM sales.orders"), "the table is qualified with its database only: " + sql);
  Check(!Contains(sql, "ath."), "the DuckDB alias never reaches Athena: " + sql);
  Check(Contains(sql, "amount > 15") || Contains(sql, "(amount > 15"), "the filter is pushed: " + sql);
  Check(Contains(sql, "LIMIT 1"), "the limit is pushed: " + sql);
  auto submissions = f.athena.Submissions();
  Check(!submissions.empty() && submissions[0].workgroup == "primary", "the fragment goes to the workgroup");
}

FED_TEST(SourceJoinAcrossSchemasPushedAsOne) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  MockTable customers;
  customers.name = "customers";
  customers.columns = {{"id", "bigint"}, {"city", "string"}};
  athena.AddTable("crm", customers, "SELECT * FROM (VALUES (1::BIGINT, 'oslo'), (3::BIGINT, 'rome')) v(id, city)");
  FastPolling(t);
  AttachAthena(t);
  auto rows = t.Rows(
      "SELECT o.name, c.city FROM ath.sales.orders o JOIN ath.crm.customers c ON o.id = c.id "
      "ORDER BY o.name");
  CheckEq(Joined(rows), "ann|oslo;cy|rome", "join result");
  auto sql = athena.LastQuery();
  Check(Contains(sql, "sales.orders") && Contains(sql, "crm.customers"), "one fragment names both: " + sql);
  Check(athena.Submissions().size() == 1, "one data execution for the joined columns");
}

FED_TEST(SourceDuckDbWorkgroupSelectsTheV4Dialect) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  AttachAthena(t, EngineOption(duckdb::ATHENA_ENGINE_DUCKDB));
  CheckEq(Joined(t.Rows("SELECT name FROM ath.sales.orders WHERE id = 2")), "bob", "the filter answers");
  Check(Contains(athena.LastQuery(), "WHERE"), "the filter is pushed down in the V4 dialect: " + athena.LastQuery());
}

FED_TEST(SourceSelectedEngineBacksMissingEffective) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  athena.workgroups["primary"].effective_engine = "";
  athena.workgroups["primary"].selected_engine = "AUTO";
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena)");
  Check(Contains(error, "workgroup 'primary' reports 'AUTO', which this extension does not support"),
        "with no effective engine the selected one is checked, and AUTO is refused: " + error);
  Check(athena.Count("ListDataCatalogs") == 0, "nothing listed after the refusal");
  athena.workgroups["primary"].selected_engine = "DuckDB";
  AttachAthena(t);
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders WHERE id > 1"), "2", "a selected DuckDB engine attaches");
  Check(Contains(athena.LastQuery(), "WHERE"), "and selects the V4 dialect: " + athena.LastQuery());
}

FED_TEST(SourceUnknownWorkgroupEngineRefused) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  athena.workgroups["primary"].effective_engine = "Athena engine version 4";
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena)");
  Check(
      Contains(error, "workgroup 'primary' reports 'Athena engine version 4', which this extension does not support") &&
          Contains(error, "Use a workgroup on 'DuckDB' or 'Athena engine version 3'"),
      "a workgroup on an engine the extension does not know is refused at ATTACH: " + error);
  Check(athena.Count("ListDataCatalogs") == 0, "nothing listed after the refusal");
  athena.workgroups["primary"].effective_engine = "athena duckdb";
  error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena)");
  Check(Contains(error, "workgroup 'primary' reports 'athena duckdb', which this extension does not support") &&
            Contains(error, "Use a workgroup on 'DuckDB' or 'Athena engine version 3'") &&
            athena.Count("ListDataCatalogs") == 0 && athena.Submissions().empty(),
        "a workgroup reporting a different case is refused the same way: " + error);
  athena.workgroups["primary"].effective_engine = "DuckDB";
  FastPolling(t);
  AttachAthena(t, EngineOption(duckdb::ATHENA_ENGINE_DUCKDB));
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3",
          "the same workgroup attaches and reads once it reports the DuckDB engine");
}

FED_TEST(SourceUnreportedEngineVersionRefused) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  athena.override_op["GetWorkGroup"] =
      FakeResponse::Json("{\"WorkGroup\":{\"Name\":\"primary\",\"State\":\"ENABLED\"}}");
  FastPolling(t);
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena)");
  Check(Contains(error, "workgroup 'primary' reports no engine version, which this extension does not support"),
        "a workgroup reporting no engine at all is refused at ATTACH: " + error);
  athena.override_op.erase("GetWorkGroup");
  t.Query("CALL enable_logging('athena')");
  AttachAthena(t);
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders WHERE id > 1"), "2", "readable once the engine is known");
  auto lines = LogLines(t, "Athena query: fragment streamed ");
  CheckEq(std::to_string(lines.size()), "1", "the streamed fragment logs one line");
  Check(lines.size() == 1 && Contains(lines[0], " us-east-1 [AwsDataCatalog], ") && Contains(lines[0], " SQL bytes") &&
            !Contains(lines[0], "SELECT"),
        "the line names the region, catalog and byte count without SQL content: " + Joined(lines));
}

FED_TEST(SourceLogsTheConstructThatDeclinedPushdown) {
  AthenaFixture f;
  f.athena.AddTable("sales", Table("structs", {{"id", "bigint"}, {"s", "struct<n:int>"}}),
                    "SELECT 1::BIGINT AS id, {'n': 7} AS s");
  f.t.Query("CALL enable_logging('athena')");
  CheckEq(f.t.Scalar("SELECT ath.sales.structs.s.n FROM ath.sales.structs"), "7",
          "a column reference qualified down to the catalog and into a struct field answers through the table scan");
  const auto first = LogLines(f.t, "Athena query: pushdown declined");
  Check(!first.empty() && Contains(first[0],
                                   "Athena query: pushdown declined on ath: a column reference qualified "
                                   "down to the catalog and into a struct field"),
        "the expression gate logs the construct: " + Joined(first));
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders WHERE ath.sales.orders.id > 1"), "2",
          "a column reference beginning with the catalog name answers through the table scan");
  const auto lines = LogLines(f.t, "Athena query: pushdown declined");
  Check(lines.size() == first.size() + 1 &&
            Contains(lines.back(),
                     "Athena query: pushdown declined on ath: a column reference beginning with the "
                     "catalog name"),
        "the node gate logs the construct once: " + Joined(lines));
  for (auto &submission : f.athena.Submissions()) {
    Check(!Contains(submission.query, ".n") && !Contains(submission.query, "count"),
          "only reads of the table reached the source: " + submission.query);
  }
}

FED_TEST(SourceColumnDataRefIsDeclined) {
  AthenaFixture f;
  f.t.Query("CALL enable_logging('athena')");
  auto tags = f.t.Query("SELECT * FROM (VALUES (1::BIGINT, 'L1'), (3::BIGINT, 'L3')) AS v(id, tag)");
  auto parser = duckdb::FederationBuiltinParser();
  parser.ParseQuery("SELECT o.name, l.tag FROM ath.sales.orders AS o JOIN l USING (id) ORDER BY o.id");
  auto &join = parser.statements[0]
                   ->Cast<duckdb::SelectStatement>()
                   .node->Cast<duckdb::SelectNode>()
                   .from_table->Cast<duckdb::JoinRef>();
  join.right = duckdb::make_uniq<duckdb::ColumnDataRef>(
      tags->Collection(), duckdb::vector<duckdb::Identifier>{duckdb::Identifier("id"), duckdb::Identifier("tag")});
  join.right->alias = "l";
  auto result = f.t.con.Query(std::move(parser.statements[0]));
  auto rows = result->HasError() ? nullptr : result->Fetch();
  Check(rows && rows->size() == 2 && rows->GetValue(1, 0).ToString() == "L1" && rows->GetValue(1, 1).ToString() == "L3",
        "a join onto in-memory rows answers locally: " + result->ToString());
  auto lines = LogLines(f.t, "Athena query: pushdown declined");
  CheckEq(Joined(lines), "Athena query: pushdown declined on ath: in-memory rows",
          "the walker logs the declined construct");
  auto submissions = f.athena.Submissions();
  Check(submissions.size() == 1 && !Contains(submissions[0].query, "ColumnDataCollection"),
        "only the remote data query reached the source");
}

FED_TEST(SourceAppendedRowsAreDeclined) {
  AthenaFixture f;
  f.t.Query("CALL enable_logging('athena')");
  duckdb::Appender appender(f.t.con, "ath", "sales", "orders");
  appender.AppendRow(int64_t(4), "dee", duckdb::Value::DECIMAL(int64_t(4000), 10, 2), duckdb::Value::DATE(2026, 1, 4));
  string error;
  try {
    appender.Close();
  } catch (std::exception &ex) {
    error = ex.what();
  }
  Check(Contains(error, "INSERT cannot run on catalog") && Contains(error, "reads no table") &&
            Contains(error,
                     "the catalog declined it, which a pushdown declined log line reports after CALL enable_logging("),
        "the appended rows stay local and the refusal points at the log line: " + error);
  auto lines = LogLines(f.t, "Athena query: pushdown declined");
  CheckEq(Joined(lines), "Athena query: pushdown declined on ath: in-memory rows",
          "the walker logs the declined construct without appended rows");
  Check(f.athena.Submissions().empty(), "nothing reached the source: " + f.athena.LastQuery());
}

namespace {

struct ShippedConstruct {
  const char *construct;
  const char *sql;
  const char *wire;
  const char *answer;
};

const ShippedConstruct SHIPPED_CONSTRUCTS[] = {
    {"USING SAMPLE", "SELECT count(*) FROM ath.sales.orders USING SAMPLE 100%", "USING SAMPLE", "3"},
    {"TABLESAMPLE", "SELECT count(*) FROM ath.sales.orders TABLESAMPLE 100%", "TABLESAMPLE", "3"},
    {"a percentage LIMIT", "SELECT count(*) FROM (SELECT id FROM ath.sales.orders LIMIT 100%)", "%", "3"},
    {"a percentage LIMIT with OFFSET", "SELECT count(*) FROM (SELECT id FROM ath.sales.orders LIMIT 100% OFFSET 1)",
     "% OFFSET 1", "2"},
    {"a CTE materialization hint", "WITH c AS MATERIALIZED (SELECT id FROM ath.sales.orders) SELECT count(*) FROM c",
     "MATERIALIZED", "3"},
    {"a CTE materialization hint",
     "WITH c AS NOT MATERIALIZED (SELECT id FROM ath.sales.orders) SELECT count(*) FROM c", "NOT MATERIALIZED", "3"},
    {"ASOF JOIN", "SELECT count(*) FROM ath.sales.orders AS a ASOF JOIN ath.sales.orders AS b ON a.id >= b.id", "ASOF",
     "3"},
    {"POSITIONAL JOIN", "SELECT count(*) FROM ath.sales.orders AS a POSITIONAL JOIN ath.sales.orders AS b",
     "POSITIONAL JOIN", "3"},
    {"CAST to UHUGEINT", "SELECT CAST(CAST(5 AS UHUGEINT) + 1 AS VARCHAR) FROM ath.sales.orders LIMIT 1", "UHUGEINT",
     "6"},
    {"the literal",
     "SELECT CAST(340282366920938463463374607431768211455 - CAST(id AS UHUGEINT) AS VARCHAR) FROM ath.sales.orders "
     "WHERE id = 3",
     "340282366920938463463374607431768211455", "340282366920938463463374607431768211452"},
    {"md5_number()", "SELECT count(*) FROM ath.sales.orders WHERE md5_number(name) IS NOT NULL", "md5_number(", "3"},
};

}

FED_TEST(SourceLossyExpressionsStayLocalAcrossResultRoutes) {
  const struct {
    const char *construct;
    const char *sql;
    const char *answer;
  } expressions[] = {
      {"TIMETZ", "SELECT TIMETZ '07:08:09+03' FROM ath.sales.orders LIMIT 1", "07:08:09+03"},
      {"BIT cast", "SELECT CAST(repeat('1', id::INTEGER) AS BIT) FROM ath.sales.orders WHERE id = 3", "111"},
      {"BIT literal", "SELECT B'1001' FROM ath.sales.orders LIMIT 1", "1001"},
      {"bitstring", "SELECT bitstring('10', 4) FROM ath.sales.orders LIMIT 1", "0010"},
      {"bitstring_agg", "SELECT bitstring_agg(id, 1, 3) FROM ath.sales.orders", "111"},
      {"TIMETZ null", "SELECT CAST(NULL AS TIMETZ) FROM ath.sales.orders LIMIT 1", "NULL"},
      {"BIT null", "SELECT CAST(NULL AS BIT) FROM ath.sales.orders LIMIT 1", "NULL"},
  };
  for (const char *fetcher : {"auto", "GetQueryResults"}) {
    AthenaFixture f;
    f.t.Query("SET athena_result_fetcher = '" + string(fetcher) + "'");
    f.t.Query("CALL enable_logging('athena')");
    for (const auto &c : expressions) {
      const string label = string(fetcher) + ": " + c.construct;
      CheckEq(f.t.Scalar(c.sql), c.answer, label + " preserves the value");
      f.t.Query("PREPARE local_value AS " + string(c.sql));
      CheckEq(f.t.Scalar("EXECUTE local_value"), c.answer, label + " stays local when prepared");
      CheckEq(f.t.Scalar("EXECUTE local_value"), c.answer, label + " stays local on repeated execution");
      f.t.Query("DEALLOCATE local_value");
    }
    f.t.Query("CREATE TABLE zoned_literal AS SELECT TIMETZ '07:08:09+03' AS t FROM ath.sales.orders LIMIT 1");
    CheckEq(Joined(f.t.Rows("SELECT typeof(t), t FROM zoned_literal")), "TIME WITH TIME ZONE|07:08:09+03",
            string(fetcher) + ": CTAS preserves the type and offset");
    for (const auto &submission : f.athena.Submissions()) {
      Check(!Contains(submission.query, "TIMETZ") && !Contains(submission.query, "BIT") &&
                !Contains(submission.query, "bitstring"),
            string(fetcher) + ": only the table scan is shipped: " + submission.query);
    }
    Check(!LogLines(f.t, "Athena query: pushdown declined").empty(), "the type refusal is logged");
    Check(string(fetcher) == "auto" ? !f.athena.StreamGets().empty() : f.athena.Count("GetQueryResults") > 0,
          string(fetcher) + ": the table scan uses the selected result route");
  }
}

FED_TEST(SourceAthenaRejectionOfAShippedConstructReachesTheCallerOnce) {
  AthenaFixture f;
  f.athena.force_state = "FAILED";
  f.athena.force_reason = "SYNTAX_ERROR: line 1:40: mismatched input 'SAMPLE'";
  const auto before = f.athena.Submissions().size();
  const auto error = f.t.QueryError("SELECT count(*) FROM ath.sales.orders USING SAMPLE 100%");
  Check(Contains(error, f.athena.force_reason) && f.athena.Submissions().size() == before + 1,
        "Athena's rejection of a shipped construct reaches the caller after one submission: " + error);
}

FED_TEST(SourceFormerlyRefusedConstructsShipWhole) {
  AthenaFixture f;
  f.t.Query("CALL enable_logging('athena')");
  const auto data_statements = [&] { return f.athena.Submissions().size() - f.athena.MetadataQueryCount(); };
  for (const auto &c : SHIPPED_CONSTRUCTS) {
    const auto before = data_statements();
    CheckEq(f.t.Scalar(c.sql), c.answer, string(c.construct) + " answers through the shipped statement");
    const auto wire = f.athena.LastQuery();
    Check(data_statements() == before + 1 && Contains(wire, c.wire), string(c.construct) + " ships whole as " +
                                                                         std::to_string(data_statements() - before) +
                                                                         " data statement: " + wire);
  }
  CheckEq(Joined(LogLines(f.t, "Athena query: pushdown declined")), "", "nothing was declined");
}

FED_TEST(SourceATableFunctionNamedLikeABuiltinBindsTheSessionMacro) {
  AthenaFixture f;
  f.t.Query("CALL enable_logging('athena')");
  f.t.Query("CREATE MACRO range(n) AS TABLE SELECT 1 AS r");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders, range(3)"), "3",
          "the one-row session macro binds instead of the source's builtin");
  Check(!Contains(f.athena.LastQuery(), "range"),
        "the table function never reaches the source: " + f.athena.LastQuery());
  CheckEq(Joined(LogLines(f.t, "Athena query: pushdown declined")),
          "Athena query: pushdown declined on ath: a table function in FROM", "the table function declines pushdown");
}

FED_TEST(SourceFailedFragmentReportsReason) {
  AthenaFixture f;
  f.athena.force_state = "FAILED";
  f.athena.force_reason = "SYNTAX_ERROR: line 1:8: Column 'x' cannot be resolved";
  auto error = f.t.QueryError("SELECT * FROM ath.sales.orders");
  Check(Contains(error, "ended FAILED: SYNTAX_ERROR: line 1:8: Column 'x' cannot be resolved"),
        "Athena's error message reaches SQL: " + error);
  Check(f.athena.StreamGets().empty(), "no result is read for a failed execution");
}

FED_TEST(SourcePollSettingIsReadPerStatement) {
  AthenaFixture f;
  f.athena.running_polls = PollsToReachCeiling(100);
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders WHERE id > 1"), "2", "a pushed fragment before the SET");
  f.t.Query("SET athena_poll_ms = 100");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders WHERE id > 1"), "2", "the same fragment after it");
  Check(f.athena.Submissions().size() == 2, "one data execution per statement");
  const auto second = f.athena.Submissions().back().id;
  Check(f.athena.LastPollGapMs(second) >= 100,
        "a SET between two statements on one ATTACH paces the next statement's polls: " + PacedAt(f.athena, second));
}

FED_TEST(SourcePollSettingIsLocalToEachConnectionSharingAnAttach) {
  AthenaFixture f;
  f.athena.running_polls = PollsToReachCeiling(400);
  duckdb::Connection other(f.t.db);
  auto check_polling = [&](duckdb::Connection &connection, int64_t expected_ms) {
    auto setting = connection.Query("SELECT current_setting('athena_poll_ms')");
    Check(!setting->HasError(), "read the connection's polling setting");
    if (setting->HasError()) {
      return;
    }
    CheckEq(ValueAt(*setting, 0, 0).ToString(), std::to_string(expected_ms), "the connection's polling setting");
    auto metadata = connection.Query("EXPLAIN SELECT count(*) FROM ath.sales.orders WHERE id > 1");
    Check(!metadata->HasError(), "discover the statement schema");
    if (metadata->HasError()) {
      return;
    }
    const auto before = f.athena.Submissions().size();
    auto result = connection.Query("SELECT count(*) FROM ath.sales.orders WHERE id > 1");
    Check(!result->HasError(), "read through the shared attachment");
    if (result->HasError()) {
      return;
    }
    CheckEq(ValueAt(*result, 0, 0).ToString(), "2", "the shared attachment returns the filtered rows");
    const auto submissions = f.athena.Submissions();
    Check(submissions.size() == before + 1, "one execution for this connection's statement");
    if (submissions.size() != before + 1) {
      return;
    }
    const auto &id = submissions.back().id;
    Check(f.athena.LastPollGapMs(id) >= expected_ms,
          "the execution settles on its connection's polling ceiling: " + PacedAt(f.athena, id));
    Check(f.athena.TotalPollGapMs(id) <= static_cast<int64_t>(f.athena.running_polls * expected_ms + 300),
          "the execution's waits total within its connection's ceiling times the polls: " + PacedAt(f.athena, id));
  };
  check_polling(f.t.con, 1);
  check_polling(other, 200);
  f.t.Query("SET GLOBAL athena_poll_ms = 400");
  check_polling(other, 400);
  check_polling(f.t.con, 1);
}

FED_TEST(SourcePreparedStatementPollsAtTheExecutesSetting) {
  AthenaFixture f;
  f.athena.running_polls = PollsToReachCeiling(100);
  f.t.Query("PREPARE p AS SELECT count(*) FROM athena_query('ath', 'SELECT * FROM sales.orders')");
  Check(f.athena.Submissions().size() == 1, "PREPARE submits once to bind");
  f.t.Query("SET athena_poll_ms = 100");
  CheckEq(f.t.Scalar("EXECUTE p"), "3", "the first EXECUTE");
  CheckEq(f.t.Scalar("EXECUTE p"), "3", "the second EXECUTE");
  auto submissions = f.athena.Submissions();
  Check(submissions.size() == 3, "PREPARE submitted once to bind and each EXECUTE submitted anew: " +
                                     std::to_string(submissions.size()) + " submissions");
  for (size_t i = 1; i < submissions.size(); i++) {
    Check(f.athena.LastPollGapMs(submissions[i].id) >= 100,
          "an execution submitted by EXECUTE polls at the setting in force at EXECUTE, not at PREPARE: " +
              PacedAt(f.athena, submissions[i].id));
  }
}

FED_TEST(SourceLifecyclePollsAtTheSettingInForceAtEachSubmission) {
  AthenaFixture f;
  f.t.Query("ATTACH 'athena://us-east-1' AS ath2 (TYPE athena)");
  f.athena.running_polls = PollsToReachCeiling(200);
  f.t.Query("SET athena_poll_ms = 100");
  const string sql = "SELECT count(*) FROM athena_query('ath', 'SELECT id FROM sales.orders')";
  f.t.Query("DESCRIBE ath.sales.orders");
  Check(f.athena.Submissions().empty(), "DESCRIBE of known table columns submits no result query");
  f.t.Query("EXPLAIN " + sql);
  Check(f.athena.Submissions().size() == 1, "EXPLAIN binds athena_query through its own metadata query");
  CheckEq(f.t.Scalar(sql), "3", "the statement");
  Check(f.athena.Submissions().size() == 2, "its bind serves the cached schema and its scan submits the data query");
  CheckEq(f.t.Scalar(sql), "3", "the statement repeated");
  Check(f.athena.Submissions().size() == 3, "the repeat submits anew");
  f.t.Query("SET athena_poll_ms = 200");
  CheckEq(f.t.Scalar("SELECT (SELECT count(*) FROM ath.sales.orders WHERE id > 1) + "
                     "(SELECT count(*) FROM ath2.sales.orders WHERE id < 3)"),
          "4", "two scans of two catalogs in one statement");
  auto submissions = f.athena.Submissions();
  Check(submissions.size() == 5, "two whole-table scans bind from the catalog and submit one data execution each: " +
                                     std::to_string(submissions.size()) + " submissions");
  for (size_t i = 0; i < submissions.size(); i++) {
    const int64_t pace = i < 3 ? 100 : 200;
    Check(f.athena.LastPollGapMs(submissions[i].id) >= pace,
          "every execution polls at the pace in force when it was submitted: " + PacedAt(f.athena, submissions[i].id));
  }
}

FED_TEST(SourcePollWaitsRampFromTwentyMsUpToTheSetting) {
  AthenaFixture f;
  f.athena.running_polls = 5;
  auto waited_under = [&](const string &ceiling, const vector<int64_t> &at_least, int64_t at_most) {
    f.t.Query("SET athena_poll_ms = " + ceiling);
    CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3",
            "the statement under a ceiling of " + ceiling + " ms");
    const auto id = f.athena.Submissions().back().id;
    const auto gaps = f.athena.PollGapsMs(id);
    Check(gaps.size() == at_least.size(),
          "five waits between six polls under a ceiling of " + ceiling + " ms: " + PacedAt(f.athena, id));
    for (size_t i = 0; i < gaps.size() && i < at_least.size(); i++) {
      Check(gaps[i] >= at_least[i] && gaps[i] <= at_least[i] + 100,
            "wait " + std::to_string(i + 1) + " under a ceiling of " + ceiling + " ms lasts " +
                std::to_string(at_least[i]) + " ms plus at most 100 ms of overhead: " + PacedAt(f.athena, id));
    }
    Check(f.athena.TotalPollGapMs(id) < at_most, "five waits under a ceiling of " + ceiling + " ms take less than " +
                                                     std::to_string(at_most) + " ms in all: " + PacedAt(f.athena, id));
  };
  waited_under("200", {20, 40, 80, 160, 200}, 900);
  waited_under("100", {20, 40, 80, 100, 100}, 700);
  waited_under("1", {1, 1, 1, 1, 1}, 300);
}

namespace {

const char HELD_THEN_BACKED_OFF_AT_200[] = "20,40,80,160,200*24,400,800,1600,2000*3";
const char HELD_THEN_BACKED_OFF_AT_100[] = "20,40,80,100*49,200,400,800,1600,2000*2";

void CheckEachNewExecutionPaced(AthenaFixture &f, const string &sql, duckdb::idx_t submissions, const string &gaps) {
  const auto before = f.athena.Submissions().size();
  auto result = f.t.Query(sql);
  Check(!result->HasError(), sql + " runs: " + result->GetError());
  const auto after = f.athena.Submissions();
  Check(after.size() == before + submissions, sql + " submits " + std::to_string(submissions) + " execution(s), not " +
                                                  std::to_string(after.size() - before));
  for (auto i = before; i < after.size(); i++) {
    CheckEq(RunsOf(f.athena.PollGapsMs(after[i].id)), gaps,
            sql + ": execution " + after[i].id + " holds its setting through its own first 5 s, then backs off");
  }
}

}

FED_TEST(SourcePollWaitsHoldTheSettingThenBackOffInEachExecution) {
  AthenaFixture f;
  f.t.Query("SET athena_poll_ms = 200");
  f.t.Query("SET threads = 1");
  NoPushdown(f.t);
  f.athena.running_polls = 34;
  CheckEachNewExecutionPaced(f, "SELECT count(*) FROM ath.sales.orders", 1, HELD_THEN_BACKED_OFF_AT_200);
  CheckEachNewExecutionPaced(f, "SELECT count(*) FROM ath.sales.orders", 1, HELD_THEN_BACKED_OFF_AT_200);
  CheckEachNewExecutionPaced(
      f, "SELECT count(*) FROM (SELECT id FROM ath.sales.orders UNION ALL SELECT id FROM ath.sales.orders)", 2,
      HELD_THEN_BACKED_OFF_AT_200);
}

FED_TEST(SourcePollHoldRestartsForEveryBindAndExecute) {
  AthenaFixture f;
  f.t.Query("SET athena_poll_ms = 200");
  f.athena.running_polls = 34;
  const string described = "SELECT count(*) FROM athena_query('ath', 'SELECT id FROM sales.orders')";
  const string explained = "SELECT count(*) FROM athena_query('ath', 'SELECT name FROM sales.orders')";
  CheckEachNewExecutionPaced(f, "DESCRIBE " + described, 1, HELD_THEN_BACKED_OFF_AT_200);
  CheckEachNewExecutionPaced(f, "EXPLAIN " + explained, 1, HELD_THEN_BACKED_OFF_AT_200);
  CheckEachNewExecutionPaced(f, "PREPARE p AS " + described, 0, HELD_THEN_BACKED_OFF_AT_200);
  CheckEachNewExecutionPaced(f, "EXECUTE p", 1, HELD_THEN_BACKED_OFF_AT_200);
  f.t.Query("SET athena_poll_ms = 100");
  f.athena.running_polls = 58;
  CheckEachNewExecutionPaced(f, "EXECUTE p", 1, HELD_THEN_BACKED_OFF_AT_100);
}

FED_TEST(SourcePollScheduleDoublesFromTwentyMsToTheCeiling) {
  CheckEq(RunsOf(PollSchedule(200, 7)), "20,40,80,160,200*3",
          "the default ceiling is reached after four doublings and held");
  CheckEq(RunsOf(PollSchedule(1000, 8)), "20,40,80,160,320,640,1000*2", "a higher ceiling takes more doublings");
  CheckEq(RunsOf(PollSchedule(100, 5)), "20,40,80,100*2", "a ceiling between two steps cuts the last doubling short");
  CheckEq(RunsOf(PollSchedule(25, 3)), "20,25*2", "a ceiling just above the first step");
  CheckEq(RunsOf(PollSchedule(1, 3)), "1*3", "a ceiling below the first step is the whole schedule");
  CheckEq(RunsOf(PollSchedule(60000, 14)), "20,40,80,160,320,640,1280,2560,5120,10240,20480,40960,60000*2",
          "the one-minute cap is reached after twelve doublings");
}

FED_TEST(SourcePollScheduleHoldsTheSettingThenDoublesToTwoSeconds) {
  CheckEq(RunsOf(PollSchedule(200, 34)), HELD_THEN_BACKED_OFF_AT_200,
          "the default setting is held through the first 5 s, then each wait doubles up to 2 s and stays there");
  CheckEq(RunsOf(PollSchedule(100, 58)), HELD_THEN_BACKED_OFF_AT_100,
          "a lower setting is held for more waits in the same 5 s, then doubles from itself");
  CheckEq(RunsOf(PollSchedule(1, 5012)), "1*5000,2,4,8,16,32,64,128,256,512,1024,2000*2",
          "a setting below the first step is held for 5 s, then doubles from itself up to 2 s");
  CheckEq(RunsOf(PollSchedule(2000, 11)), "20,40,80,160,320,640,1280,2000*4",
          "a setting equal to the backed-off wait does not change after the hold");
  CheckEq(RunsOf(PollSchedule(5000, 11)), "20,40,80,160,320,640,1280,2560,5000*3",
          "a setting above the backed-off wait is kept after the hold, never shortened to 2 s");
  CheckEq(std::to_string(duckdb::FederationAthenaNextPollMs(0, 200, 4999)) + "," +
              std::to_string(duckdb::FederationAthenaNextPollMs(0, 200, 5000)) + "," +
              std::to_string(duckdb::FederationAthenaNextPollMs(0, 5000, 5000)) + "," +
              std::to_string(duckdb::FederationAthenaNextPollMs(40, 200, 6060)) + "," +
              std::to_string(duckdb::FederationAthenaNextPollMs(0, 1, 5000)),
          "20,200,2000,200,1",
          "after the hold a wait never falls below the setting or 2 s, whichever is lower, even right after a stall");
}

FED_TEST(SourceTimeoutZeroAndNearMaxStillComplete) {
  for (const string value : {"0", "18446744073709551615"}) {
    FedTestDB t;
    MockAthena athena(t);
    AddOrders(athena);
    FastPolling(t);
    t.Query("SET athena_timeout_seconds = " + value);
    athena.running_polls = 2;
    AttachAthena(t);
    CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3",
            "timeout_seconds " + value + " lets a finishing query complete");
    Check(athena.Stopped().empty(), "nothing is stopped under timeout_seconds " + value);
  }
}

FED_TEST(SourceInterruptDuringPollStops) {
  AthenaFixture f;
  f.athena.never_finish = true;
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
    if (op == "GetQueryExecution") {
      f.t.con.Interrupt();
    }
  };
  auto error = f.t.QueryError("SELECT * FROM ath.sales.orders");
  Check(Contains(error, "nterrupt"), "the statement is interrupted: " + error);
  auto stopped = f.athena.Stopped();
  Check(stopped.size() == 1 && stopped[0] == "qid-1", "the running execution is stopped");
  Check(f.athena.Count("GetQueryExecution") == 1, "polling stopped at the interrupt");
  f.athena.on_rpc = nullptr;
  f.athena.never_finish = false;
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the connection is usable afterwards");
}

FED_TEST(SourceResultStreamFailuresThroughSql) {
  AthenaFixture f;
  f.athena.stream_status = 500;
  f.athena.stream_error_body = "{\"Message\":\"internal\"}";
  auto error = f.t.QueryError("SELECT * FROM ath.sales.orders");
  Check(Contains(error, "500"), "a failing stream GET fails the statement: " + error);
  f.athena.stream_status = 200;
  f.athena.content_length = "omit";
  error = f.t.QueryError("SELECT * FROM ath.sales.orders WHERE id = 1");
  Check(Contains(error, "no Content-Length"), "an unframed stream is refused: " + error);
  f.athena.content_length = "100000";
  error = f.t.QueryError("SELECT * FROM ath.sales.orders WHERE id = 2");
  Check(Contains(error, "declared 100000 bytes"), "a short stream is refused: " + error);
  f.athena.content_length = "many";
  error = f.t.QueryError("SELECT * FROM ath.sales.orders WHERE id = 3");
  Check(Contains(error, "no Content-Length this extension could read"),
        "a Content-Length that is not a count is refused as unreadable, not parsed: " + error);
  f.athena.content_length = "";
  f.athena.stream_status = 403;
  f.athena.stream_error_body = "{\"__type\":\"AccessDeniedException\"}";
  error = f.t.QueryError("SELECT * FROM ath.sales.orders WHERE id = 2");
  Check(Contains(error, "HTTP 403") && Contains(error, "AccessDeniedException") &&
            Contains(error, f.athena.Submissions().back().id) &&
            Contains(error, "signed with DuckDB secret 'fedtest_identity'"),
        "a failing stream GET quotes the body, names the execution and the secret the resolver signed with: " + error);
  f.athena.stream_status = 200;
  f.athena.stream_transport_error = true;
  error = f.t.QueryError("SELECT * FROM ath.sales.orders WHERE id = 3");
  Check(Contains(error, "result stream") && Contains(error, f.athena.Submissions().back().id),
        "a GET that did not answer fails the statement naming the execution: " + error);
  Check(f.athena.Stopped().empty(), "the GET is issued after SUCCEEDED, so there is nothing left to stop");
  f.athena.stream_transport_error = false;
  f.athena.rewrite_stream = [](const string &, const string &) { return string(); };
  error = f.t.QueryError("SELECT * FROM ath.sales.orders WHERE id = 1");
  Check(Contains(error, "Arrow IPC stream is empty"), "an empty body is refused, not read as no rows: " + error);
}

FED_TEST(SourceLazyWalkLoadsEachSchemaOnce) {
  AthenaFixture f;
  Check(f.athena.Count("ListTableMetadata") == 0, "a fresh ATTACH reads no table metadata");
  f.t.Query("SHOW ALL TABLES");
  Check(f.athena.Count("ListTableMetadata") == 1, "SHOW ALL TABLES loads each schema once with no prior reference");
  f.t.Query("SELECT * FROM information_schema.tables");
  Check(f.athena.Count("ListTableMetadata") == 1, "a later walk reuses the loaded schema");
}

FED_TEST(SourceInformationSchemaWalkLoadsLazily) {
  AthenaFixture f;
  f.t.Query("SELECT * FROM information_schema.tables");
  Check(f.athena.Count("ListTableMetadata") == 1,
        "the information_schema walk loads each schema once with no prior reference");
}

FED_TEST(SourceObjectAnswersAndGuards) {
  AthenaFixture f("Database 'sales'");
  f.t.InTransaction([&](duckdb::ClientContext &context) {
    auto &catalog = duckdb::Catalog::GetCatalog(context, duckdb::Identifier("ath")).Cast<duckdb::FederationCatalog>();
    duckdb::AthenaRemoteSource source("athena://us-east-1", &context, nullptr);
    CheckEq(source.Kind(), "athena", "source kind");
    CheckEq(source.CatalogTypeName(), "athena", "catalog type name");
    Check(!source.RecoversDeclaredTypes(), "no declared-type recovery");
    CheckEq(source.DefaultSchema(), "", "no Database option on this source");
    CheckThrows([&] { source.Discover(catalog, nullptr); }, "can only be discovered from a connection",
                "discovery needs a connection");
    duckdb::SelectNode node;
    CheckThrows([&] { source.RenderFragment(node); }, "before the catalog selected an engine profile",
                "the dialect is not consulted before discovery picked a profile");
  });
}

namespace {

const char LEDGER_FILL[] =
    "SELECT * FROM (VALUES (4, 'four', 'x', 12.50::DECIMAL(10,2), DATE '2026-01-04'), "
    "(5, 'five', 'y', 20.00::DECIMAL(10,2), DATE '2026-01-05')) v(id, name, note, amount, day)";
const char LEDGER_DESCRIBED[] = "id|INTEGER;name|VARCHAR;note|VARCHAR;amount|DECIMAL(10,2);day|DATE";
const char LEDGER_DECLARED[] = "id:INTEGER;name:VARCHAR;note:VARCHAR;amount:DECIMAL(10,2);day:DATE";
const char LEDGER_ROWS[] = "4|four|x|12.50|2026-01-04;5|five|y|20.00|2026-01-05";
const char READ_LEDGER[] = "SELECT * FROM ath.sales.ledger ORDER BY id";
const char DESCRIBE_LEDGER[] = "SELECT column_name || '|' || column_type FROM (DESCRIBE ath.sales.ledger)";

MockTable IcebergTableListedWithoutColumns(const string &name) {
  MockTable table;
  table.name = name;
  table.parameters_json = "{\"table_type\":\"ICEBERG\",\"metadata_location\":\"s3://warehouse/" + name +
                          "/metadata/00000-a.metadata.json\"}";
  return table;
}

struct LedgerFixture : AttachedWorkGroup {
  explicit LedgerFixture(bool managed) : AttachedWorkGroup(managed, {"CALL enable_logging('athena')"}) {
    athena.AddTable("sales", IcebergTableListedWithoutColumns("ledger"), LEDGER_FILL);
  }
  string Logged(const string &like) {
    return t.Scalar("SELECT count(*) FROM duckdb_logs WHERE type = 'athena' AND message LIKE '" + like + "'");
  }
};

template <class BODY>
void OnBothRoutes(BODY body) {
  for (const bool managed : {true, false}) {
    LedgerFixture f(managed);
    body(managed ? string("stream route: ") : string("bucket route: "), f);
  }
}

}

FED_TEST(SourceTableListedWithoutColumnsIsDeclaredFromTheEngineOnFirstUse) {
  OnBothRoutes([](const string &route, LedgerFixture &f) {
    NoPushdown(f.t);
    CheckEq(Tables(f.t, "sales"), "ledger;orders",
            route + "a table Glue lists without columns is listed beside its siblings");
    CheckEq(DeclaredColumns(f.t, "ledger"), "", route + "with no columns before it is first used");
    Check(f.athena.Submissions().empty(),
          route + "and the listing asked the engine nothing: " + SubmittedQueries(f.athena));
    CheckEq(f.Logged("%ledger%lists no columns%"), "1", route + "the schema load logs the table");
    CheckEq(f.t.Described("ath.sales.ledger"), LEDGER_DESCRIBED,
            route + "DESCRIBE declares the columns the engine reads");
    Check(f.athena.Submissions().size() == 1 && f.athena.MetadataQueryCount() == 1,
          route + "through one metadata query: " + SubmittedQueries(f.athena));
    CheckEq(DeclaredColumns(f.t, "ledger"), LEDGER_DECLARED, route + "duckdb_columns shows the engine's columns");
    CheckEq(f.Logged("%table ledger%engine declares%"), "1", route + "the declaration is logged once");
    CheckEq(Joined(f.t.Rows(READ_LEDGER)), LEDGER_ROWS, route + "the table reads");
    Check(f.athena.Submissions().size() == 2 && f.athena.MetadataQueryCount() == 1,
          route + "the scan plans from the declared columns and submits only its data query: " +
              SubmittedQueries(f.athena));
    Pushdown(f.t);
    CheckEq(f.t.Scalar("SELECT name FROM ath.sales.ledger WHERE id = 5"), "five", route + "a pushed read answers");
    Check(Contains(f.athena.LastQuery(), "id = 5"), route + "and was pushed: " + f.athena.LastQuery());
  });
}

FED_TEST(SourceTableListedWithoutColumnsIsDeclaredByItsFirstScan) {
  OnBothRoutes([](const string &route, LedgerFixture &f) {
    NoPushdown(f.t);
    CheckEq(Joined(f.t.Rows(READ_LEDGER)), LEDGER_ROWS, route + "a scan is the first use and reads the rows");
    Check(f.athena.Submissions().size() == 2 && f.athena.MetadataQueryCount() == 1,
          route + "through one metadata query and one data query: " + SubmittedQueries(f.athena));
    CheckEq(DeclaredColumns(f.t, "ledger"), LEDGER_DECLARED, route + "and the catalog shows the declared columns");
  });
}

FED_TEST(SourceTableListedWithoutColumnsIsDeclaredOnceForEveryConnection) {
  LedgerFixture f(true);
  NoPushdown(f.t);
  CheckEq(f.t.Described("ath.sales.ledger"), LEDGER_DESCRIBED, "the first connection declares the columns");
  duckdb::Connection second(f.t.db);
  auto described = second.Query(DESCRIBE_LEDGER);
  Check(!described->HasError() && Joined(RenderRows(*described)) == LEDGER_DESCRIBED,
        "a second connection describes the same columns: " + described->GetError());
  auto rows = second.Query(READ_LEDGER);
  Check(!rows->HasError() && Joined(RenderRows(*rows)) == LEDGER_ROWS, "and reads them: " + rows->GetError());
  Check(f.athena.MetadataQueryCount() == 1 && f.athena.Submissions().size() == 2,
        "from the columns the first connection declared, with no second metadata query: " + SubmittedQueries(f.athena));
}

FED_TEST(SourceTableListedWithoutColumnsIsDeclaredOnceUnderConcurrentFirstBinds) {
  LedgerFixture f(true);
  NoPushdown(f.t);
  duckdb::Connection second(f.t.db);
  std::thread other;
  std::atomic<bool> spawned{false};
  string other_rows;
  string other_error;
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
    if (op != "StartQueryExecution" || spawned.exchange(true)) {
      return;
    }
    other = std::thread([&] {
      auto rows = second.Query(READ_LEDGER);
      other_error = rows->GetError();
      other_rows = rows->HasError() ? string() : Joined(RenderRows(*rows));
    });
  };
  CheckEq(Joined(f.t.Rows(READ_LEDGER)), LEDGER_ROWS,
          "the first bind declares the columns while a second connection waits");
  Check(other.joinable(), "the second connection bound during the first bind's metadata query");
  if (other.joinable()) {
    other.join();
  }
  f.athena.on_rpc = nullptr;
  CheckEq(other_rows, LEDGER_ROWS, "the waiting bind plans from the declared columns and reads: " + other_error);
  Check(f.athena.MetadataQueryCount() == 1 && f.athena.Submissions().size() == 3,
        "one metadata query and two data queries in all: " + SubmittedQueries(f.athena));
}

FED_TEST(SourceTableListedWithoutColumnsIsDeclaredOnceForPushedStatements) {
  OnBothRoutes([](const string &route, LedgerFixture &f) {
    CheckEq(Joined(f.t.Rows("SELECT name FROM ath.sales.ledger ORDER BY id")), "four;five",
            route + "a pushed statement reads the table");
    Check(f.athena.Submissions().size() == 2 && f.athena.MetadataQueryCount() == 1 &&
              Contains(f.athena.LastQuery(), "ORDER BY id"),
          route + "one metadata query declared the columns, then the statement itself was pushed: " +
              SubmittedQueries(f.athena));
    CheckEq(Joined(f.t.Rows("SELECT name FROM ath.sales.ledger ORDER BY id DESC")), "five;four",
            route + "another pushed statement reads");
    CheckEq(Joined(f.t.Rows("SELECT * FROM ath.sales.ledger")), LEDGER_ROWS, route + "and so does a pushed SELECT *");
    Check(f.athena.Submissions().size() == 4 && f.athena.MetadataQueryCount() == 1,
          route +
              "each planned from the declared columns, with no further metadata query: " + SubmittedQueries(f.athena));
    CheckEq(DeclaredColumns(f.t, "ledger"), LEDGER_DECLARED, route + "and the catalog shows the declared columns");
  });
}

FED_TEST(SourceTableListedWithoutColumnsKeepsItsColumnsAcrossStatementLifecycles) {
  LedgerFixture f(true);
  NoPushdown(f.t);
  f.t.Query("PREPARE ledger_name AS SELECT name FROM ath.sales.ledger WHERE id = $1");
  Check(f.athena.MetadataQueryCount() == 1, "PREPARE declares the columns through one metadata query");
  CheckEq(f.t.Scalar("EXECUTE ledger_name(5)"), "five", "EXECUTE reads");
  CheckEq(f.t.Scalar("EXECUTE ledger_name(4)"), "four", "and reads again");
  Check(!f.t.Query(string("EXPLAIN ") + READ_LEDGER)->HasError(), "EXPLAIN binds");
  CheckEq(f.t.Described("ath.sales.ledger"), LEDGER_DESCRIBED, "DESCRIBE answers the declared columns");
  CheckEq(Joined(f.t.Rows(READ_LEDGER)), LEDGER_ROWS, "the statement reads");
  CheckEq(Joined(f.t.Rows(READ_LEDGER)), LEDGER_ROWS, "and repeats");
  f.t.Query("SET athena_poll_ms = 2");
  CheckEq(Joined(f.t.Rows(READ_LEDGER)), LEDGER_ROWS, "and reads after a SET");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.ledger a JOIN ath.sales.ledger b USING (id)"), "2",
          "two scans of the table in one statement read");
  Check(f.athena.MetadataQueryCount() == 1, "all from the PREPARE's one metadata query: " + SubmittedQueries(f.athena));
  Pushdown(f.t);
  f.t.Query("PREPARE pushed_name AS SELECT name FROM ath.sales.ledger WHERE id = $1");
  CheckEq(f.t.Scalar("EXECUTE pushed_name(5)"), "five", "a prepared statement under pushdown reads");
  CheckEq(f.t.Scalar("EXECUTE pushed_name(4)"), "four", "and reads again");
  NoPushdown(f.t);
  f.t.Query("SET athena_result_fetcher = 'GetQueryResults'");
  CheckEq(Joined(f.t.Rows(READ_LEDGER)), LEDGER_ROWS,
          "a SET that moves the connection to the paged route reads the declared columns");
  Check(Contains(f.athena.LastQuery(), "amount, \"day\""),
        "through the row route's projection: " + f.athena.LastQuery());
  f.t.Query("RESET athena_result_fetcher");
  Check(f.athena.MetadataQueryCount() == 1, "still from the one metadata query: " + SubmittedQueries(f.athena));
}

FED_TEST(SourceTableListedWithoutColumnsIsNotDeclaredFromLabelsThePagedFetcherServesAsText) {
  LedgerFixture f(true);
  NoPushdown(f.t);
  f.athena.AddTable("sales", IcebergTableListedWithoutColumns("nested"), "SELECT 1 AS id, [1, 2]::INTEGER[] AS li");
  f.t.Query("SET athena_result_fetcher = 'GetQueryResults'");
  auto paged = f.t.con.Query("SELECT * FROM ath.sales.nested");
  Check(
      paged->HasError() && Contains(paged->GetError(), "Not implemented Error") &&
          Contains(paged->GetError(), "\"li\" of nested as 'array'") &&
          Contains(paged->GetError(), "RESET athena_result_fetcher to declare nested over the default stream route") &&
          Contains(paged->GetError(), "athena_query") && !Contains(paged->GetError(), "could not describe"),
      "the paged fetcher of a managed workgroup refuses to declare a column it describes only as text, unwrapped: " +
          paged->GetError());
  CheckEq(DeclaredColumns(f.t, "nested"), "", "so nothing is declared");
  Pushdown(f.t);
  auto pushed = f.t.con.Query("SELECT id FROM ath.sales.nested");
  Check(pushed->HasError() && Contains(pushed->GetError(), "RESET athena_result_fetcher"),
        "a pushed statement declares the table first and meets the same refusal: " + pushed->GetError());
  NoPushdown(f.t);
  f.t.Query("SET athena_result_fetcher = 'S3'");
  auto setting = f.t.con.Query("SELECT * FROM ath.sales.nested");
  Check(setting->HasError() && Contains(setting->GetError(), "table \"nested\"") &&
            Contains(setting->GetError(), "listed no columns") && Contains(setting->GetError(), "result fetcher 'S3'"),
        "a setting error on the declaring bind is wrapped with the table's name: " + setting->GetError());
  CheckEq(f.Logged("%nested%could not be declared from the engine"), "1", "and the declaration failure is logged");
  f.t.Query("RESET athena_result_fetcher");
  CheckEq(Joined(f.t.Rows("SELECT id, li FROM ath.sales.nested")), "1|[1, 2]",
          "the stream route declares the table and reads the nested column");
  CheckEq(DeclaredColumns(f.t, "nested"), "id:INTEGER;li:INTEGER[]", "with the engine's exact types");
  Check(f.athena.MetadataQueryCount() == 3,
        "two refused and one adopted metadata query: " + SubmittedQueries(f.athena));
}

FED_TEST(SourceTableListedWithoutColumnsNeedNotBeIceberg) {
  OnBothRoutes([](const string &route, LedgerFixture &f) {
    NoPushdown(f.t);
    f.athena.AddTable("sales", Table("shell", {}), "SELECT 7 AS k, 'seven' AS v");
    CheckEq(Joined(f.t.Rows("SELECT k, v FROM ath.sales.shell")), "7|seven", route + "a column-less Hive table reads");
    CheckEq(DeclaredColumns(f.t, "shell"), "k:INTEGER;v:VARCHAR", route + "with the engine's columns");
    CheckEq(f.Logged("%shell%lists no columns%"), "1", route + "the listing logs it");
    CheckEq(f.Logged("%shell%TBLPROPERTIES%"), "0", route + "without the Iceberg remedy");
    CheckEq(f.Logged("%ledger%TBLPROPERTIES%"), "1", route + "which the Iceberg table gets");
  });
}

FED_TEST(SourceTableListedWithoutColumnsRefusesARepeatedEngineName) {
  LedgerFixture f(false);
  NoPushdown(f.t);
  f.athena.AddTable("sales", IcebergTableListedWithoutColumns("dup"), "SELECT 1 AS a, 2 AS b");
  f.athena.override_metadata = true;
  f.athena.metadata = {{"a", "integer"}, {"a", "integer"}};
  const auto error = f.t.QueryError("SELECT * FROM ath.sales.dup");
  Check(Contains(error, "table \"dup\"") && Contains(error, "listed no columns") && Contains(error, "already exists"),
        "an answer with a repeated name fails the bind by name: " + error);
  CheckEq(DeclaredColumns(f.t, "dup"), "", "nothing is declared");
  CheckEq(f.Logged("%dup%engine declares%"), "0", "and no adoption is logged");
  f.athena.override_metadata = false;
  CheckEq(Joined(f.t.Rows("SELECT a, b FROM ath.sales.dup")), "1|2", "the next bind declares from a sound answer");
  CheckEq(DeclaredColumns(f.t, "dup"), "a:INTEGER;b:INTEGER", "with both columns");
}

FED_TEST(SourceTableListedWithoutColumnsTheEngineCannotDescribeFailsByNameAndRetriesOnTheNextBind) {
  OnBothRoutes([](const string &route, LedgerFixture &f) {
    NoPushdown(f.t);
    f.athena.force_state = "FAILED";
    f.athena.force_reason = "PERMISSION_ERROR: the caller may not read sales.ledger";
    const auto error = f.t.QueryError(READ_LEDGER);
    Check(Contains(error, "table \"ledger\"") && Contains(error, "listed no columns") &&
              Contains(error, "the caller may not read sales.ledger") && Contains(error, "tries again"),
          route + "the error names the table, the missing columns, the engine's answer and the retry: " + error);
    Pushdown(f.t);
    const auto pushed = f.t.QueryError(READ_LEDGER);
    Check(Contains(pushed, "table \"ledger\"") && Contains(pushed, "listed no columns") &&
              Contains(pushed, "the caller may not read sales.ledger"),
          route + "a pushed statement declares first and fails the same way: " + pushed);
    NoPushdown(f.t);
    duckdb::Connection second(f.t.db);
    auto other = second.Query(READ_LEDGER);
    Check(other->HasError() && Contains(other->GetError(), "listed no columns") && f.athena.Submissions().size() == 3 &&
              f.athena.MetadataQueryCount() == 3,
          route + "a second connection asks the engine itself and sees the same error: " + other->GetError());
    CheckEq(Tables(f.t, "sales"), "ledger;orders", route + "the table stays listed");
    CheckEq(DeclaredColumns(f.t, "ledger"), "", route + "with no columns");
    CheckEq(f.Logged("%ledger%could not be declared from the engine"), "3", route + "each failed bind is logged");
    CheckEq(f.Logged("%may not read sales.ledger%"), "0", route + "the service's answer stays out of the logs");
    f.athena.force_state.clear();
    f.athena.force_reason.clear();
    CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", route + "the sibling table reads");
    CheckEq(f.t.Described("ath.sales.ledger"), LEDGER_DESCRIBED,
            route + "once the engine answers, the next bind declares the columns");
    Check(f.athena.MetadataQueryCount() == 4, route + "through a fresh metadata query: " + SubmittedQueries(f.athena));
    CheckEq(Joined(f.t.Rows(READ_LEDGER)), LEDGER_ROWS, route + "and the table reads");
  });
}

FED_TEST(SourceTableListedWithoutColumnsDeclaresEachSnapshotFromTheEngine) {
  OnBothRoutes([](const string &route, LedgerFixture &f) {
    NoPushdown(f.t);
    f.athena.store_query_rewrite = [](const string &sql) {
      return duckdb::StringUtil::Replace(sql, " AT (VERSION => 1)", "");
    };
    CheckEq(Joined(f.t.Rows("SELECT * FROM ath.sales.ledger AT (VERSION => 1) ORDER BY id")), LEDGER_ROWS,
            route + "a snapshot read declares its columns from the engine");
    const auto sent = f.athena.Submissions();
    Check(sent.size() == 2 && f.athena.MetadataQueryCount() == 1 && Contains(sent[0].query, "AT (VERSION => 1)"),
          route + "through one metadata query naming the snapshot: " + SubmittedQueries(f.athena));
    CheckEq(DeclaredColumns(f.t, "ledger"), "", route + "the current table keeps no columns until it is read itself");
  });
}

FED_TEST(SourceTableListedWithoutColumnsIsDeclaredAgainAfterAClearCache) {
  LedgerFixture f(true);
  NoPushdown(f.t);
  CheckEq(f.t.Described("ath.sales.ledger"), LEDGER_DESCRIBED, "the first bind declares the columns");
  ClearAthenaCache(f.t);
  CheckEq(DeclaredColumns(f.t, "ledger"), "", "the re-read entry carries Glue's empty column list again");
  CheckEq(f.t.Described("ath.sales.ledger"), LEDGER_DESCRIBED, "and the next bind declares it again");
  Check(f.athena.MetadataQueryCount() == 2, "through a second metadata query: " + SubmittedQueries(f.athena));
}

FED_TEST(SourceTableListedWithoutColumnsKeepsTheEngineColumnsAcrossARelist) {
  LedgerFixture f(true);
  NoPushdown(f.t);
  CheckEq(f.t.Described("ath.sales.ledger"), LEDGER_DESCRIBED, "the first bind declares the columns");
  CheckEq(DeclaredColumns(f.t, "ledger"), LEDGER_DECLARED, "and the catalog entry carries them");
  f.athena.AddTable("late", Table("t2", {{"k", "int"}}), "SELECT 1 AS k");
  CheckEq(f.t.Scalar("SELECT k FROM ath.late.t2"), "1", "a schema new to the listing is admitted");
  CheckEq(DeclaredColumns(f.t, "ledger"), LEDGER_DECLARED, "the kept entry still carries the engine's columns");
  CheckEq(f.t.Described("ath.sales.ledger"), LEDGER_DESCRIBED, "and the next bind reads them");
  Check(f.athena.MetadataQueryCount() == 1, "without a second metadata query: " + SubmittedQueries(f.athena));
}

FED_TEST(SourceTableListedWithoutColumnsAcceptsAPushedWriteBeforeItsFirstRead) {
  OnBothRoutes([](const string &route, LedgerFixture &f) {
    f.athena.accept_writes = true;
    Check(!f.t.Query("INSERT INTO ath.sales.ledger VALUES (9, 'nine', 'z')")->HasError(),
          route + "a pushed INSERT needs no declared columns");
    Check(Contains(f.athena.LastQuery(), "INSERT INTO sales.ledger") && f.athena.MetadataQueryCount() == 0,
          route + "and ships without a metadata query: " + SubmittedQueries(f.athena));
    CheckEq(DeclaredColumns(f.t, "ledger"), "", route + "the table is still undeclared");
  });
}

FED_TEST(SourceEngineDeclaredFallbackKeepsTextSemanticsWithPushdown) {
  for (const bool columnless : {true, false}) {
    AttachedWorkGroup f(false);
    auto table =
        Table("nested", columnless ? duckdb::vector<MockColumn>{} : duckdb::vector<MockColumn>{{"li", "array"}});
    table.parameters_json = "{\"table_type\":\"ICEBERG\"}";
    f.athena.AddTable("sales", table, "SELECT [1,2]::INTEGER[] AS li");
    NoPushdown(f.t);
    CheckEq(f.t.Described("ath.sales.nested"), "li|VARCHAR", "the unsupported column is declared as text");
    CheckEq(f.t.Scalar("SELECT length(li) FROM ath.sales.nested"), "6", "a local expression reads its text value");
    Pushdown(f.t);
    CheckEq(f.t.Scalar("SELECT length(li) FROM ath.sales.nested"), "6",
            "a pushed expression reads the same text value");
    Check(Contains(f.athena.LastQuery(), "CAST(li AS VARCHAR)"), "the pushed table projects the text contract");
    CheckEq(f.t.Scalar("SELECT typeof(li) FROM ath.sales.nested"), "VARCHAR", "the engine sees the declared text type");
  }
}

FED_TEST(SourceEngineDeclaredTimestampAdoptsTheStreamTypeAfterPages) {
  for (const bool columnless : {true, false}) {
    AttachedWorkGroup f(true);
    NoPushdown(f.t);
    auto table =
        Table("clock", columnless ? duckdb::vector<MockColumn>{} : duckdb::vector<MockColumn>{{"ts", "timestamp"}});
    table.parameters_json = "{\"table_type\":\"ICEBERG\"}";
    f.athena.AddTable("sales", table, "SELECT TIMESTAMPTZ '2026-01-01 03:04:05+02' AS ts");
    f.t.Query("SET athena_result_fetcher = 'GetQueryResults'");
    f.athena.override_metadata = true;
    f.athena.metadata = {{"ts", "timestamp"}};
    CheckEq(f.t.Described("ath.sales.clock"), "ts|TIMESTAMP", "the page route declares the plain timestamp label");
    CheckEq(f.t.Described("ath.sales.clock"), "ts|TIMESTAMP", "a repeated describe keeps the page declaration");
    if (columnless) {
      Check(f.athena.MetadataQueryCount() == 1, "the page route reuses the columns it already discovered");
    }
    f.athena.override_metadata = false;
    f.t.Query("RESET athena_result_fetcher");
    CheckEq(Joined(f.t.Rows("SELECT ts, typeof(ts) FROM ath.sales.clock")),
            "2026-01-01 01:04:05+00|TIMESTAMP WITH TIME ZONE",
            "the stream route adopts the zoned timestamp and reads it");
    CheckEq(f.t.Described("ath.sales.clock"), "ts|TIMESTAMP WITH TIME ZONE", "later statements see the adopted type");
    duckdb::Connection other(f.t.db);
    auto setting = other.Query("SET disabled_optimizers = 'remote_pushdown'");
    Check(!setting->HasError(), "the other connection disables pushdown");
    auto read = other.Query("SELECT ts FROM ath.sales.clock");
    Check(!read->HasError() && Joined(RenderRows(*read)) == "2026-01-01 01:04:05+00",
          "another connection reads the adopted type");
  }
}

namespace {

const char LIST_12_FILL[] = "SELECT [1,2]::INTEGER[] AS li";
const char LIST_12_TEXT[] = "[1, 2]";
const char LIST_345_TEXT[] = "[3, 4, 5]";
const std::string LIST_12_ELEMENTS = "2";
const std::string LIST_345_ELEMENTS = "3";
const std::string LIST_12_TEXT_LENGTH = std::to_string(std::string(LIST_12_TEXT).size());
const std::string LIST_345_TEXT_LENGTH = std::to_string(std::string(LIST_345_TEXT).size());
const std::string TWICE_LIST_12_TEXT_LENGTH = std::to_string(2 * std::string(LIST_12_TEXT).size());

struct ColdQuery {
  std::string sql;
  std::string rows;
};

MockTable IcebergTableListed(const std::string &name, duckdb::vector<MockColumn> columns) {
  auto table = IcebergTableListedWithoutColumns(name);
  table.columns = std::move(columns);
  return table;
}

void RewriteSnapshotReads(MockAthena &athena, const std::string &table) {
  athena.store_query_rewrite = [table](const std::string &sql) {
    return duckdb::StringUtil::Replace(sql, table + " AT (VERSION => 1)", table + "_v1");
  };
}

void FailQueriesMentioning(MockAthena &athena, const std::string &needle, const std::string &reason) {
  athena.on_rpc = [&athena, needle, reason](const std::string &operation, const RecordedRequest &request) {
    if (operation == "StartQueryExecution") {
      athena.force_state = Contains(MockAthena::Field(request.body, "QueryString"), needle) ? "FAILED" : "";
      athena.force_reason = reason;
    }
  };
}

struct ColdCatalog {
  template <class POPULATE>
  explicit ColdCatalog(POPULATE populate, bool managed = false, const std::string &options = "") : athena(t) {
    WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, managed);
    populate(athena);
    FastPolling(t);
    AttachAthena(t, options);
  }
  FedTestDB t;
  MockAthena athena;
};

void AddColdLists(MockAthena &athena) {
  for (const auto *name : {"nested", "q"}) {
    athena.AddTable("main", IcebergTableListedWithoutColumns(name), LIST_12_FILL);
  }
  athena.AddTable("sales", IcebergTableListedWithoutColumns("nested"), LIST_12_FILL);
}

struct ColumnDiscoveryFixture : ColdCatalog {
  explicit ColumnDiscoveryFixture(bool managed = false) : ColdCatalog(AddColdLists, managed) {}
};

void AddColdSnapshots(MockAthena &athena) {
  athena.AddTable("sales", IcebergTableListedWithoutColumns("nested"), std::string(LIST_12_FILL) + ", 42 AS added");
  athena.AddTable("sales", Table("nested_v1", {}), "SELECT [3,4,5]::INTEGER[] AS li, 7 AS removed");
  RewriteSnapshotReads(athena, "nested");
}

struct SnapshotColumnDiscoveryFixture : ColdCatalog {
  explicit SnapshotColumnDiscoveryFixture(bool managed) : ColdCatalog(AddColdSnapshots, managed) {}
};

duckdb::idx_t Declarations(MockAthena &athena, const std::string &table) {
  const auto sent = athena.Submissions();
  const std::string head = "SELECT * FROM (SELECT * FROM " + table;
  return std::count_if(sent.begin(), sent.end(),
                       [&](const MockSubmission &submission) { return submission.query.rfind(head, 0) == 0; });
}

const char *const DECLINED = "Athena query: pushdown declined";

std::string LastRefusal(FedTestDB &t) {
  const auto lines = LogLines(t, DECLINED);
  return lines.empty() ? std::string() : lines.back();
}

}

FED_TEST(SourceColdQueriesUseDiscoveredTextColumns) {
  for (const auto &query : {
           ColdQuery{"SELECT length(li) FROM ath.sales.nested", LIST_12_TEXT_LENGTH},
           ColdQuery{"WITH q AS (SELECT li FROM ath.sales.nested) SELECT length(li) FROM q", LIST_12_TEXT_LENGTH},
           ColdQuery{"SELECT length(li) FROM (SELECT li FROM ath.sales.nested) q", LIST_12_TEXT_LENGTH},
           ColdQuery{"SELECT length(li) FROM ath.sales.nested UNION ALL SELECT length(li) FROM ath.sales.nested",
                     LIST_12_TEXT_LENGTH + ";" + LIST_12_TEXT_LENGTH},
           ColdQuery{"SELECT (SELECT length(li) FROM ath.sales.nested)", LIST_12_TEXT_LENGTH},
           ColdQuery{"SELECT length(v) FROM ath.sales.nested AS t(v)", LIST_12_TEXT_LENGTH},
           ColdQuery{"SELECT 1 WHERE (SELECT length(li) FROM ath.sales.nested) = " + LIST_12_TEXT_LENGTH, "1"},
           ColdQuery{"SELECT n FROM (VALUES (2), (5)) v(n) "
                     "ORDER BY abs(n - (SELECT length(li) FROM ath.sales.nested))",
                     "5;2"},
       }) {
    ColumnDiscoveryFixture f;
    CheckEq(Joined(f.t.Rows(query.sql)), query.rows, query.sql + ": the first query reads text");
    Check(Contains(f.athena.LastQuery(), "CAST(li AS VARCHAR)"),
          "the first shipped query applies the discovered text declaration: " + f.athena.LastQuery());
    Check(f.athena.MetadataQueryCount() == 1,
          "only the referenced base table is discovered once: " + SubmittedQueries(f.athena));
    NoPushdown(f.t);
    CheckEq(f.t.Described("ath.sales.nested"), "li|VARCHAR", "the first query already declared the column");
    Pushdown(f.t);
    CheckEq(Joined(f.t.Rows(query.sql)), query.rows, "the same query keeps its result after DESCRIBE");
    Check(f.athena.MetadataQueryCount() == 1, "the later query reuses the declaration");
  }
}

FED_TEST(SourceColumnDiscoveryKeepsCteScopesSeparate) {
  ColumnDiscoveryFixture f;
  const std::string sql =
      "SELECT length(li) FROM (WITH nested AS (SELECT li FROM ath.sales.nested), "
      "q AS (SELECT li FROM nested) SELECT li FROM q) scoped "
      "UNION ALL SELECT length(li) FROM ath.main.q";
  CheckEq(Joined(f.t.Rows(sql)), LIST_12_TEXT_LENGTH + ";" + LIST_12_TEXT_LENGTH,
          "nested CTEs and the table outside their scope each keep their declaration");
  Check(f.athena.MetadataQueryCount() == 2,
        "only the two real base tables are discovered: " + SubmittedQueries(f.athena));
  const auto queries = SubmittedQueries(f.athena);
  Check(!Contains(queries, "main.nested"), "a CTE does not discover the same-named table: " + queries);
  Check(Contains(f.athena.LastQuery(), "CAST(li AS VARCHAR)"), "the remote expressions consume the declared text");
}

FED_TEST(SourceColumnDiscoveryPreservesRecursiveCteBinding) {
  for (const bool same_name : {false, true}) {
    ColumnDiscoveryFixture f;
    f.t.Query("USE ath.main");
    const std::string body = same_name ? "nested" : "ath.sales.nested";
    const std::string name = same_name ? "nested" : "q";
    const std::string sql = "WITH RECURSIVE " + name + " AS (SELECT li, 1 AS n FROM " + body +
                            " UNION ALL SELECT li, n + 1 FROM " + name + " WHERE n < 2) SELECT length(li) FROM " + name;
    CheckEq(Joined(f.t.Rows(sql)), LIST_12_TEXT_LENGTH + ";" + LIST_12_TEXT_LENGTH,
            "the recursive anchor and reference keep the engine's name binding");
    Check(!Contains(f.athena.LastQuery(), "RECURSIVE"),
          "a recursive CTE over the catalog is not pushed whole, so the scan path declares: " + f.athena.LastQuery());
    Check(f.athena.MetadataQueryCount() == 1, "the anchor's base table alone needs discovery");
    Check(!Contains(SubmittedQueries(f.athena), "main.q"),
          "the recursive reference does not discover a shadowed table");
  }
}

FED_TEST(SourceColumnDiscoveryUsesEachCteDefinitionScope) {
  for (const auto *sql : {
           "WITH nested AS (SELECT li FROM nested), q AS (SELECT li FROM nested) SELECT length(li) FROM q",
           "WITH q AS (SELECT li FROM ath.sales.nested) "
           "SELECT length(li) FROM (WITH q AS (SELECT li FROM q) SELECT li FROM q) scoped",
       }) {
    ColumnDiscoveryFixture f;
    f.t.Query("USE ath.main");
    CheckEq(f.t.Scalar(sql), LIST_12_TEXT_LENGTH, "a CTE definition resolves names before its own name enters scope");
    Check(f.athena.MetadataQueryCount() == 1, "the resolved base table is discovered once");
    Check(!Contains(SubmittedQueries(f.athena), "main.q"), "a CTE reference does not resolve to the same-named table");
  }
}

FED_TEST(SourceColdColumnDiscoveryPreservesNativeManagedTypes) {
  ColumnDiscoveryFixture f(true);
  const std::string sql = "WITH q AS (SELECT li FROM ath.sales.nested) SELECT length(li) FROM q";
  CheckEq(f.t.Scalar(sql), LIST_12_ELEMENTS, "the managed route retains the native array type");
  Check(!Contains(f.athena.LastQuery(), "CAST(li AS VARCHAR)"), "native arrays do not acquire a text projection");
  NoPushdown(f.t);
  CheckEq(f.t.Described("ath.sales.nested"), "li|INTEGER[]", "the discovered column keeps its native type");
  Pushdown(f.t);
  CheckEq(f.t.Scalar(sql), LIST_12_ELEMENTS, "the same managed query agrees after DESCRIBE");
}

FED_TEST(SourceColumnDiscoverySkipsUnusedCtes) {
  ColumnDiscoveryFixture f;
  FailQueriesMentioning(f.athena, "LIMIT 0", "the unused table cannot be read");
  CheckEq(f.t.Scalar("WITH q AS (SELECT li FROM ath.main.q) SELECT 1"), "1",
          "an unused CTE does not force its column declaration");
  Check(f.athena.MetadataQueryCount() == 0, "an unused CTE does not submit a metadata query");
}

FED_TEST(SourceColdQueryRetriesFailedColumnDiscovery) {
  ColumnDiscoveryFixture f;
  const std::string sql = "WITH q AS (SELECT li FROM ath.sales.nested) SELECT length(li) FROM q";
  f.athena.force_state = "FAILED";
  f.athena.force_reason = "the caller may not read sales.nested";
  const auto error = f.t.QueryError(sql);
  Check(Contains(error, "table \"nested\"") && Contains(error, "listed no columns") &&
            Contains(error, "the caller may not read sales.nested"),
        "the first query preserves the declaration failure: " + error);
  Check(f.athena.Submissions().size() == 1 && f.athena.MetadataQueryCount() == 1,
        "a failed declaration prevents the expression query from shipping: " + SubmittedQueries(f.athena));
  f.athena.force_state.clear();
  f.athena.force_reason.clear();
  CheckEq(f.t.Scalar(sql), LIST_12_TEXT_LENGTH, "the next query discovers the column and applies its text declaration");
  Check(f.athena.MetadataQueryCount() == 2, "the failed discovery is retried once");
}

FED_TEST(SourceColumnDiscoveryResolvesBareNames) {
  for (const auto *database : {"main", "sales"}) {
    for (const auto *path : {"ath.sales", "ath.empty_db,ath.sales"}) {
      ColdCatalog c(
          [](MockAthena &athena) {
            athena.AddTable("main", IcebergTableListedWithoutColumns("nested"), "SELECT 99 AS li");
            athena.AddTable("sales", IcebergTableListedWithoutColumns("nested"), LIST_12_FILL);
            athena.AddDatabase("empty_db");
          },
          false, std::string("Database '") + database + "'");
      c.t.Query(std::string("SET search_path = '") + path + "'");
      FailQueriesMentioning(c.athena, "main.nested", "the caller may not read main.nested");
      const std::string sql = "WITH q AS (SELECT li FROM nested) SELECT length(li) FROM q";
      CheckEq(c.t.Scalar(sql), LIST_12_TEXT_LENGTH, "the first query uses the declared text in the resolved schema");
      Check(c.athena.MetadataQueryCount() == 1, "the resolved table is discovered once");
      Check(!Contains(SubmittedQueries(c.athena), "main.nested"), "the shadowed schema is never read");
      Check(
          Contains(c.athena.LastQuery(), "FROM sales.nested") && Contains(c.athena.LastQuery(), "CAST(li AS VARCHAR)"),
          "the text projection reads the resolved table by its database: " + c.athena.LastQuery());
      CheckEq(c.t.Scalar(sql), LIST_12_TEXT_LENGTH, "the warm query keeps the resolved schema and text declaration");
      Check(c.athena.MetadataQueryCount() == 1, "the warm query reuses the resolved table's declaration");
    }
  }
  ColumnDiscoveryFixture f;
  f.t.Query("CREATE TABLE memory.main.nested AS SELECT [3,4,5]::INTEGER[] AS li");
  f.t.Query("SET search_path = 'memory.main,ath.sales'");
  CheckEq(f.t.Scalar("WITH q AS (SELECT li FROM nested) SELECT length(li) FROM q"), LIST_345_ELEMENTS,
          "a matching local table remains local");
  Check(f.athena.Submissions().empty(), "local name resolution does not discover or query the remote table");
  CheckEq(f.t.Scalar("SELECT length(li) FROM ath.sales.nested"), LIST_12_TEXT_LENGTH,
          "an explicit remote table still discovers its own declaration");
}

FED_TEST(SourceColumnDiscoveryKeepsMixedSnapshotSchemasSeparate) {
  for (const bool managed : {false, true}) {
    for (const auto &query : {
             ColdQuery{"SELECT count(*) FROM ath.sales.nested "
                       "UNION ALL SELECT count(*) FROM ath.sales.nested AT (VERSION => 1)",
                       "1;1"},
             ColdQuery{"SELECT count(*) FROM ath.sales.nested AT (VERSION => 1) "
                       "UNION ALL SELECT count(*) FROM ath.sales.nested",
                       "1;1"},
             ColdQuery{"SELECT (SELECT count(*) FROM ath.sales.nested), "
                       "count(*) FROM ath.sales.nested AT (VERSION => 1)",
                       "1|1"},
             ColdQuery{"SELECT (SELECT count(*) FROM ath.sales.nested AT (VERSION => 1)), "
                       "count(*) FROM ath.sales.nested",
                       "1|1"},
         }) {
      SnapshotColumnDiscoveryFixture f(managed);
      CheckEq(Joined(f.t.Rows(query.sql)), query.rows,
              "a cold query keeps the current and historical schemas separate");
      CheckEq(f.t.Scalar("SELECT sum(removed) FROM ath.sales.nested AT (VERSION => 1)"), "7",
              "the historical schema retains a column absent from the current table");
      CheckEq(f.t.Scalar("SELECT length(li) FROM ath.sales.nested"), managed ? LIST_12_ELEMENTS : LIST_12_TEXT_LENGTH,
              "the current table retains its own column projection");
      CheckEq(Joined(f.t.Rows(query.sql)), query.rows,
              "a warm query keeps the current and historical schemas separate");
    }
  }
}

FED_TEST(SourceSnapshotReadsKeepTheirOwnColumnsUnderTheTextContract) {
  for (const bool managed : {false, true}) {
    SnapshotColumnDiscoveryFixture f(managed);
    const std::string sql = "SELECT length(li), removed FROM ath.sales.nested AT (VERSION => 1)";
    const std::string snapshot_rows = (managed ? LIST_345_ELEMENTS : LIST_345_TEXT_LENGTH) + "|7";
    CheckEq(Joined(f.t.Rows(sql)), snapshot_rows,
            "a cold historical read keeps the snapshot's columns under the route's text contract");
    Check(
        Contains(f.athena.LastQuery(), "length(") && f.athena.MetadataQueryCount() == 1 &&
            f.athena.Submissions().size() == 2,
        "the cold snapshot query discovers once and evaluates its expression remotely: " + SubmittedQueries(f.athena));
    NoPushdown(f.t);
    CheckEq(f.t.Described("ath.sales.nested"), managed ? "li|INTEGER[];added|INTEGER" : "li|VARCHAR;added|INTEGER",
            "DESCRIBE shows the current table's distinct schema");
    Pushdown(f.t);
    CheckEq(Joined(f.t.Rows(sql)), snapshot_rows, "the warm historical read agrees");
    Check(
        Contains(f.athena.LastQuery(), "length(") && f.athena.MetadataQueryCount() == 2,
        "the warm snapshot reuses its declaration after the current table is described: " + SubmittedQueries(f.athena));
    CheckEq(Joined(f.t.Rows("SELECT * FROM ath.sales.nested AT (VERSION => 1)")), std::string(LIST_345_TEXT) + "|7",
            "a historical star keeps the snapshot's columns");
    if (!managed) {
      CheckEq(f.t.Scalar("SELECT sales.nested.removed FROM ath.sales.nested AT (VERSION => 1)"), "7",
              "a schema-qualified reference to a snapshot-only column binds through the scan");
    }
    CheckEq(f.t.Scalar("SELECT length(li) FROM ath.sales.nested"), managed ? LIST_12_ELEMENTS : LIST_12_TEXT_LENGTH,
            "current reads use the discovered current declaration");
    f.t.Query("USE ath.sales");
    CheckEq(Joined(f.t.Rows("SELECT length(li), removed FROM nested AT (VERSION => 1)")), snapshot_rows,
            "a bare snapshot reference under USE agrees");
  }
}

FED_TEST(SourceSnapshotsKeepDifferentHistoricalTypesAndColumns) {
  for (const bool managed : {false, true}) {
    ColdCatalog c(
        [](MockAthena &athena) {
          athena.AddTable("sales", IcebergTableListed("nested", {{"current", "int"}}), "SELECT 42 AS current");
          athena.AddTable("sales", Table("nested_v1", {}), "SELECT [3,4,5]::INTEGER[] AS li, 7 AS removed");
          athena.AddTable("sales", Table("nested_v2", {}), "SELECT 'past' AS li, 11::HUGEINT AS other");
          athena.store_query_rewrite = [](const std::string &sql) {
            auto query = sql;
            for (const std::string alias : {"", " AS a", " AS b"}) {
              for (const auto *version : {"1", "2"}) {
                query = duckdb::StringUtil::Replace(query, "nested" + alias + " AT (VERSION => " + version + ")",
                                                    "nested_v" + std::string(version) + alias);
              }
            }
            return query;
          };
        },
        managed);
    const std::string sql =
        "SELECT a.li AS first, b.li AS second, a.removed, b.other FROM ath.sales.nested a AT (VERSION => 1) "
        "CROSS JOIN ath.sales.nested b AT (VERSION => 2)";
    for (size_t attempt = 1; attempt <= 2; attempt++) {
      CheckEq(Joined(c.t.Rows(sql)), "[3, 4, 5]|past|7|11", "each historical relation keeps its own schema");
      Check(c.athena.MetadataQueryCount() == 2, "each snapshot is declared once");
      Check(Contains(c.athena.LastQuery(), "VERSION => 1") && Contains(c.athena.LastQuery(), "VERSION => 2") &&
                Contains(c.athena.LastQuery(), "JOIN"),
            "the historical join executes remotely: " + c.athena.LastQuery());
    }
    NoPushdown(c.t);
    CheckEq(Joined(c.t.Rows(sql)), "[3, 4, 5]|past|7|11", "local execution agrees for both historical schemas");
    CheckEq(c.t.Scalar("SELECT current FROM ath.sales.nested"), "42", "the current table retains its own schema");
  }
}

FED_TEST(SourceSnapshotRecoveryFallbackPreservesValuesAndResolution) {
  for (const bool managed : {false, true}) {
    for (const auto &query : {
             ColdQuery{"SELECT sum(removed)::HUGEINT AS amount, count(*) AS amount "
                       "FROM ath.sales.nested AT (VERSION => 1)",
                       "7|1"},
             ColdQuery{"SELECT sum(removed)::HUGEINT AS __amount FROM ath.sales.nested AT (VERSION => 1)", "7"},
             ColdQuery{"SELECT sum(removed)::HUGEINT AS amount, 'text' AS prefix__amount "
                       "FROM ath.sales.nested AT (VERSION => 1)",
                       "7|text"},
         }) {
      SnapshotColumnDiscoveryFixture f(managed);
      DebugLogging(f.t);
      f.t.Query("CREATE SCHEMA memory.sales");
      f.t.Query("CREATE TABLE memory.sales.nested AS SELECT 999 AS removed");
      for (size_t attempt = 1; attempt <= 2; attempt++) {
        CheckEq(Joined(f.t.Rows(query.sql)), query.rows, "the ambiguous snapshot outputs retain their values");
        Check(!Contains(f.athena.LastQuery(), "sum("), "the ambiguous aggregate is evaluated locally");
        Check(Contains(LastRefusal(f.t), "pushdown declined on ath"), "the narrow fallback logs its catalog");
        Check(f.athena.MetadataQueryCount() == 1, "the fallback reuses the snapshot declaration");
      }
      NoPushdown(f.t);
      CheckEq(Joined(f.t.Rows(query.sql)), query.rows, "disabled pushdown agrees");
    }
  }
}

FED_TEST(SourceSnapshotInsertsKeepRemoteExecutionAndHistoricalValues) {
  for (const bool managed : {false, true}) {
    SnapshotColumnDiscoveryFixture f(managed);
    f.athena.AddTable("sales", Table("sink", {{"n", "hugeint"}, {"m", "bigint"}}),
                      "SELECT 0::HUGEINT AS n, 0::BIGINT AS m WHERE false");
    f.athena.accept_writes = true;
    size_t writes = 0;
    f.athena.on_rpc = [&](const std::string &operation, const RecordedRequest &request) {
      if (operation == "StartQueryExecution") {
        const auto sql = MockAthena::Field(request.body, "QueryString");
        if (sql.rfind("INSERT INTO ", 0) == 0) {
          f.athena.Gen(f.athena.StoreQuery(sql));
          ++writes;
          AnswerWriteCount(f.athena, 1);
        }
      }
    };
    for (size_t attempt = 1; attempt <= 2; attempt++) {
      CheckEq(f.t.Scalar("INSERT INTO ath.sales.sink SELECT sum(removed)::HUGEINT AS n, count(*) AS n "
                         "FROM ath.sales.nested AT (VERSION => 1)"),
              "1", "the snapshot INSERT succeeds");
      Check(writes == attempt && Contains(f.athena.LastQuery(), "INSERT INTO sales.sink"),
            "each INSERT executes remotely exactly once");
      Check(f.athena.MetadataQueryCount() == 0, "remote writes need no client snapshot discovery");
    }
    CheckNoThrow(
        [&] {
          f.athena.Gen(
              "SELECT CASE WHEN count(*)=2 AND min(n)=7 AND max(n)=7 AND min(m)=1 AND max(m)=1 THEN 1 "
              "ELSE error('wrong write result') END FROM sales.sink");
        },
        "both writes apply the historical values");
  }
}

FED_TEST(SourceColumnDiscoveryCoversJoinSidesAndConditions) {
  ColumnDiscoveryFixture f;
  CheckEq(f.t.Scalar("SELECT length(a.li) + length(b.li) FROM ath.main.q a JOIN ath.sales.nested b ON a.li = b.li"),
          TWICE_LIST_12_TEXT_LENGTH, "both join sides read their discovered text");
  Check(f.athena.MetadataQueryCount() == 2, "each cold join side is discovered once: " + SubmittedQueries(f.athena));
  CheckEq(f.t.Scalar("SELECT count(*) FROM (VALUES (" + LIST_12_TEXT_LENGTH +
                     ")) v(n) JOIN (VALUES (1)) w(m) "
                     "ON n = (SELECT length(li) FROM ath.main.nested)"),
          "1", "a join condition's subquery reads the discovered text");
  Check(f.athena.MetadataQueryCount() == 3, "the table inside the join condition is discovered once");
}

FED_TEST(SourceColumnDiscoveryBindsViewsInsideCtes) {
  for (const auto *sql : {
           "WITH q AS (SELECT li FROM ath.sales.nested_view) SELECT length(li) FROM q",
           "WITH nested_view AS (SELECT li FROM ath.sales.nested_view) SELECT length(li) FROM nested_view",
           "SELECT (SELECT length(li) FROM ath.sales.nested_view)",
       }) {
    AttachedWorkGroup f(false);
    f.athena.AddTable("sales", Table("nested_base", {{"li", "array"}}), LIST_12_FILL);
    f.athena.AddTable("sales", Table("__fed_view_nested_view", {{"id", "int"}}), "SELECT 1 AS id");
    auto view = Table("nested_view", {});
    view.table_type = "VIRTUAL_VIEW";
    f.athena.AddView("sales", view, "SELECT li FROM sales.nested_base");
    CheckEq(f.t.Scalar(sql), LIST_12_TEXT_LENGTH,
            std::string(sql) + ": a cold view inside the query reads its declared text");
    CheckEq(f.t.Scalar(sql), LIST_12_TEXT_LENGTH, "the warm query agrees");
  }
}

FED_TEST(SourceColumnDiscoveryRunsAtBind) {
  const std::string sql = "WITH q AS (SELECT li FROM ath.sales.nested) SELECT length(li) FROM q";
  for (const bool managed : {false, true}) {
    ColumnDiscoveryFixture f(managed);
    const std::string &rows = managed ? LIST_12_ELEMENTS : LIST_12_TEXT_LENGTH;
    f.t.Query("PREPARE cold AS " + sql);
    Check(Declarations(f.athena, "sales.nested") == 1,
          "PREPARE declares the column once: " + SubmittedQueries(f.athena));
    const auto bound = f.athena.Submissions().size();
    CheckEq(f.t.Scalar("EXECUTE cold"), rows, "the first execution reads the declared column");
    CheckEq(f.t.Scalar("EXECUTE cold"), rows, "a repeated execution agrees");
    Check(Declarations(f.athena, "sales.nested") == 1 && f.athena.Submissions().size() == bound + 2,
          "the executions reuse the declaration and ship one read each: " + SubmittedQueries(f.athena));
  }
  for (const auto *prefix : {"EXPLAIN ", "DESCRIBE "}) {
    ColumnDiscoveryFixture f;
    f.t.Query(prefix + sql);
    Check(Declarations(f.athena, "sales.nested") == 1,
          std::string(prefix) + "declares the column once: " + SubmittedQueries(f.athena));
    CheckEq(f.t.Scalar(sql), LIST_12_TEXT_LENGTH, std::string(prefix) + "leaves the later read warm");
    Check(Declarations(f.athena, "sales.nested") == 1, "the later read reuses the declaration");
  }
}

FED_TEST(SourceColumnDiscoveryIsSharedAcrossConnections) {
  ColumnDiscoveryFixture f;
  CheckEq(f.t.Scalar("WITH q AS (SELECT li FROM ath.sales.nested) SELECT length(li) FROM q"), LIST_12_TEXT_LENGTH,
          "the first connection declares the column through a CTE");
  duckdb::Connection other(f.t.db);
  auto read = other.Query("SELECT length(li) FROM (SELECT li FROM ath.sales.nested) q");
  Check(!read->HasError() && Joined(RenderRows(*read)) == LIST_12_TEXT_LENGTH,
        "another connection reads the declared text through a derived table");
  auto declared = other.Query("SELECT (SELECT length(li) FROM ath.main.q)");
  Check(!declared->HasError() && Joined(RenderRows(*declared)) == LIST_12_TEXT_LENGTH,
        "the other connection declares a second table through a scalar subquery");
  CheckEq(f.t.Scalar("SELECT length(li) FROM ath.main.q"), LIST_12_TEXT_LENGTH,
          "the first connection reads that declaration");
  Check(f.athena.MetadataQueryCount() == 2, "each table is discovered once across connections");
}

FED_TEST(SourceColumnDiscoveryFollowsSearchPathChanges) {
  ColumnDiscoveryFixture f;
  f.t.Query("USE ath.sales");
  CheckEq(f.t.Scalar("SELECT length(li) FROM nested"), LIST_12_TEXT_LENGTH,
          "a bare name resolves through the current schema");
  Check(Contains(f.athena.LastQuery(), "sales.nested"), "the shipped read names the resolved schema");
  f.t.Query("USE ath.main");
  CheckEq(f.t.Scalar("SELECT length(li) FROM nested"), LIST_12_TEXT_LENGTH,
          "the same bare name follows the new schema");
  Check(Contains(f.athena.LastQuery(), "main.nested") && !Contains(f.athena.LastQuery(), "sales.nested"),
        "a read in the default database ships that database's name: " + f.athena.LastQuery());
  Check(f.athena.MetadataQueryCount() == 2, "each resolved table is discovered once: " + SubmittedQueries(f.athena));
}

FED_TEST(SourceColumnDiscoveryCoversEveryNameFormInEveryPosition) {
  struct Cell {
    const char *setup;
    const char *sql;
    duckdb::idx_t metadata;
  };
  for (const auto &cell : {
           Cell{"USE ath.sales", "SELECT length(li) FROM nested", 1},
           Cell{"USE ath", "SELECT length(li) FROM sales.nested", 1},
           Cell{"USE ath", "SELECT length(li) FROM main.q", 1},
           Cell{"", "SELECT length(li) FROM ath.q", 1},
           Cell{"", "SELECT length(li) FROM ath.main.q", 1},
           Cell{"", "SELECT length(t.li) FROM ath.sales.nested AS t", 1},
           Cell{"USE ath.sales", "SELECT length(nested.li) FROM nested", 1},
           Cell{"USE ath", "SELECT length(sales.nested.li) FROM sales.nested", 1},
           Cell{"USE ath", "SELECT length(main.q.li) FROM main.q", 1},
           Cell{"", "SELECT length(ath.main.q.li) FROM ath.main.q", 1},
           Cell{"", "SELECT length(t.v) FROM ath.main.q t(v)", 1},
           Cell{"USE ath.sales", "SELECT (SELECT length(li) FROM nested)", 1},
           Cell{"USE ath", "SELECT (SELECT length(li) FROM sales.nested)", 1},
           Cell{"USE ath", "SELECT n FROM (SELECT length(li) AS n FROM main.q) s", 1},
           Cell{"", "SELECT (SELECT length(li) FROM ath.q)", 1},
           Cell{"", "SELECT (SELECT length(t.li) FROM ath.sales.nested t)", 1},
           Cell{"USE ath.sales", "SELECT length(a.li) FROM nested a JOIN ath.main.q b ON a.li = b.li", 2},
           Cell{"USE ath", "SELECT length(b.li) FROM main.q a JOIN sales.nested b ON a.li = b.li", 2},
           Cell{"", "SELECT length(b.li) FROM ath.q a JOIN ath.sales.nested b ON a.li = b.li", 2},
           Cell{"", "SELECT length(b.v) FROM ath.main.q a(u) JOIN ath.sales.nested b(v) ON a.u = b.v", 2},
           Cell{"USE ath.sales", "WITH nested AS (SELECT li FROM nested) SELECT length(li) FROM nested", 1},
           Cell{"USE ath", "WITH nested AS (SELECT li FROM sales.nested) SELECT length(li) FROM nested", 1},
           Cell{"USE ath", "WITH q AS (SELECT li FROM main.q) SELECT length(li) FROM q", 1},
           Cell{"", "WITH q AS (SELECT li FROM ath.q) SELECT length(li) FROM q", 1},
           Cell{"", "WITH nested AS (SELECT li FROM ath.main.nested) SELECT length(li) FROM nested", 1},
           Cell{"", "WITH q AS (SELECT t.li FROM ath.sales.nested t) SELECT length(q.li) FROM q", 1},
       }) {
    ColumnDiscoveryFixture f;
    if (*cell.setup) {
      f.t.Query(cell.setup);
    }
    const std::string label = std::string(cell.setup) + "; " + cell.sql;
    CheckEq(Joined(f.t.Rows(cell.sql)), LIST_12_TEXT_LENGTH, label + ": the cold read uses the discovered text");
    Check(f.athena.MetadataQueryCount() == cell.metadata,
          label + ": each named table is discovered once: " + SubmittedQueries(f.athena));
    CheckEq(Joined(f.t.Rows(cell.sql)), LIST_12_TEXT_LENGTH, label + ": the warm read agrees");
    Check(f.athena.MetadataQueryCount() == cell.metadata, label + ": the warm read reuses the declaration");
  }
}

FED_TEST(SourceColumnDiscoverySkipsWriteTargets) {
  ColumnDiscoveryFixture f;
  f.athena.accept_writes = true;
  f.t.Query("INSERT INTO ath.main.q WITH c AS (SELECT li FROM ath.sales.nested) SELECT li FROM c");
  Check(f.athena.MetadataQueryCount() == 0 && Contains(f.athena.LastQuery(), "INSERT INTO main.q WITH c AS"),
        "a write ships whole without discovering its target or its source: " + SubmittedQueries(f.athena));
  CheckEq(f.t.Scalar("WITH q AS (SELECT li FROM ath.main.q) SELECT length(li) FROM q"), LIST_12_TEXT_LENGTH,
          "the first read after the write discovers the target's columns");
  Check(f.athena.MetadataQueryCount() == 1, "the read discovers the written table once");
}

FED_TEST(SourceBareNamesShipQualifiedForListedTables) {
  ColdCatalog c([](MockAthena &athena) {
    athena.AddTable("main", Table("orders", {{"id", "int"}}), "SELECT 1 AS id");
    athena.AddTable("sales", Table("orders", {{"id", "int"}}), "SELECT 7 AS id");
  });
  c.t.Query("USE ath.sales");
  CheckEq(c.t.Scalar("SELECT max(id) FROM orders"), "7", "a bare listed name reads the table the search path names");
  Check(Contains(c.athena.LastQuery(), "sales.orders"),
        "the shipped read names the resolved schema: " + c.athena.LastQuery());
  CheckEq(c.t.Scalar("WITH o AS (SELECT id FROM orders) SELECT max(id) FROM o"), "7", "the same holds inside a CTE");
  CheckEq(c.t.Scalar("SELECT (SELECT max(id) FROM orders)"), "7", "and inside a scalar subquery");
  Check(c.athena.MetadataQueryCount() == 0, "listed tables need no discovery: " + SubmittedQueries(c.athena));
}

FED_TEST(SourceSnapshotReadsKeepTheListedTextContract) {
  AttachedWorkGroup f(false);
  f.athena.AddTable("sales", IcebergTableListed("odd", {{"id", "bigint"}, {"blob", "no_such_hive_type"}}),
                    "SELECT 1::BIGINT AS id, 'current' AS blob");
  f.athena.AddTable("sales", Table("odd_v1", {{"id", "bigint"}, {"blob", "no_such_hive_type"}}),
                    "SELECT 1::BIGINT AS id, 'old' AS blob");
  RewriteSnapshotReads(f.athena, "odd");
  CheckEq(f.t.Scalar("SELECT blob FROM ath.sales.odd AT (VERSION => 1)"), "old",
          "a snapshot read returns the untyped column as text");
  Check(Contains(f.athena.LastQuery(), "odd AT (VERSION => 1)") && f.athena.MetadataQueryCount() == 1,
        "the snapshot uses its discovered string column instead of the current type hint: " + f.athena.LastQuery());
  CheckEq(f.t.Scalar("SELECT blob FROM ath.sales.odd"), "current", "the current read keeps its text contract");
  Check(Contains(f.athena.LastQuery(), "CAST(blob AS VARCHAR)"),
        "the current read projects the untyped column as text: " + f.athena.LastQuery());
}

FED_TEST(SourceColumnDiscoveryCoversValuesGroupingAndQualify) {
  for (const auto &query : {
           ColdQuery{"SELECT x FROM (VALUES ((SELECT length(li) FROM ath.sales.nested))) v(x)", LIST_12_TEXT_LENGTH},
           ColdQuery{"SELECT count(*) FROM (VALUES (1)) v(n) GROUP BY (SELECT length(li) FROM ath.sales.nested)", "1"},
           ColdQuery{"SELECT count(*) FROM (VALUES (" + LIST_12_TEXT_LENGTH +
                         ")) v(n) GROUP BY n HAVING n = (SELECT length(li) FROM ath.sales.nested)",
                     "1"},
           ColdQuery{"SELECT n FROM (VALUES (" + LIST_12_TEXT_LENGTH +
                         "), (5)) v(n) QUALIFY row_number() OVER (ORDER BY n DESC) = 1 "
                         "AND n = (SELECT length(li) FROM ath.sales.nested)",
                     LIST_12_TEXT_LENGTH},
       }) {
    ColumnDiscoveryFixture f;
    CheckEq(Joined(f.t.Rows(query.sql)), query.rows, query.sql + ": the cold read uses the discovered text");
    Check(
        f.athena.MetadataQueryCount() == 1 && Contains(f.athena.LastQuery(), "CAST(li AS VARCHAR)"),
        query.sql + ": the pushed read discovers once and applies the text declaration: " + SubmittedQueries(f.athena));
  }
}

FED_TEST(SourceColumnDiscoveryReadsABareNameOnlyInTheCurrentSchema) {
  ColdCatalog c([](MockAthena &athena) {
    athena.AddTable("sales", IcebergTableListedWithoutColumns("solo"), LIST_12_FILL);
    athena.AddTable("main", Table("other", {{"id", "int"}}), "SELECT 1 AS id");
  });
  c.t.Query("USE ath.sales");
  const std::string sql = "WITH q AS (SELECT li FROM solo) SELECT length(li) FROM q";
  CheckEq(c.t.Scalar(sql), LIST_12_TEXT_LENGTH,
          "a bare name that exists only in the current schema reads its discovered text");
  CheckEq(c.t.Scalar(sql), LIST_12_TEXT_LENGTH, "the warm read agrees");
  Check(c.athena.MetadataQueryCount() == 1, "the table is discovered once: " + SubmittedQueries(c.athena));
}

FED_TEST(SourceColumnDiscoveryRunsAtTheFirstParameterizedExecution) {
  ColumnDiscoveryFixture f;
  f.t.Query("PREPARE cold AS SELECT length(li) FROM (SELECT li FROM ath.sales.nested WHERE li <> ?) d");
  Check(f.athena.MetadataQueryCount() == 0, "a parameterized PREPARE defers discovery: " + SubmittedQueries(f.athena));
  CheckEq(f.t.Scalar("EXECUTE cold('x')"), LIST_12_TEXT_LENGTH,
          "the first execution discovers and reads the declared text");
  CheckEq(f.t.Scalar("EXECUTE cold('y')"), LIST_12_TEXT_LENGTH, "a repeated execution agrees");
  Check(f.athena.MetadataQueryCount() == 1, "the executions discover once: " + SubmittedQueries(f.athena));
}

FED_TEST(SourceColumnDiscoveryRepeatsOnceAfterClearCache) {
  ColumnDiscoveryFixture f;
  const std::string sql = "WITH q AS (SELECT li FROM ath.sales.nested) SELECT length(li) FROM q";
  CheckEq(f.t.Scalar(sql), LIST_12_TEXT_LENGTH, "the cold read discovers the column");
  f.t.Query("CALL athena_clear_cache()");
  CheckEq(f.t.Scalar(sql), LIST_12_TEXT_LENGTH, "the read after the cache clear agrees");
  CheckEq(f.t.Scalar(sql), LIST_12_TEXT_LENGTH, "the next read is warm again");
  Check(f.athena.MetadataQueryCount() == 2, "the cache clear costs one rediscovery: " + SubmittedQueries(f.athena));
}

FED_TEST(SourceSnapshotReadsAgreeWithAndWithoutPushdown) {
  for (const auto *kind : {"cold", "cold-after-describe", "listed", "evolved", "evolved-after-describe"}) {
    AttachedWorkGroup f(false);
    const bool listed = std::string(kind) == "listed";
    const bool evolved = Contains(kind, "evolved");
    f.athena.AddTable(
        "sales", listed ? IcebergTableListed("nested", {{"li", "array"}}) : IcebergTableListedWithoutColumns("nested"),
        evolved ? "SELECT 1 AS id" : LIST_12_FILL);
    f.athena.AddTable("sales", listed ? Table("nested_v1", {{"li", "array"}}) : Table("nested_v1", {}),
                      "SELECT [3,4,5]::INTEGER[] AS li");
    RewriteSnapshotReads(f.athena, "nested");
    if (Contains(kind, "after-describe")) {
      NoPushdown(f.t);
      f.t.Described("ath.sales.nested");
      Pushdown(f.t);
    }
    const std::string sql = "SELECT length(li) FROM ath.sales.nested AT (VERSION => 1)";
    CheckEq(f.t.Scalar(sql), LIST_345_TEXT_LENGTH, std::string(kind) + ": the snapshot read follows the text contract");
    NoPushdown(f.t);
    CheckEq(f.t.Scalar(sql), LIST_345_TEXT_LENGTH, std::string(kind) + ": the same read without pushdown agrees");
  }
}

FED_TEST(SourceBareSnapshotReferencesUseOnlyTheSelectedSchema) {
  ColdCatalog c([](MockAthena &athena) {
    athena.AddTable("main", Table("nested", {{"id", "int"}}), "SELECT 1 AS id");
    AddColdSnapshots(athena);
    athena.AddDatabase("archive");
  });
  DebugLogging(c.t);
  c.t.Query("USE ath.sales");
  for (const auto *sql : {
           "SELECT length(li) FROM nested AT (VERSION => 1)",
           "SELECT length(li) FROM ath.nested AT (VERSION => 1)",
           "SELECT length(li) FROM sales.nested AT (VERSION => 1)",
       }) {
    CheckEq(c.t.Scalar(sql), LIST_345_TEXT_LENGTH, "the snapshot reads the selected database: " + std::string(sql));
    Check(Contains(c.athena.LastQuery(), "length(") && Contains(c.athena.LastQuery(), "sales.nested"),
          "the expression executes remotely against the selected snapshot: " + c.athena.LastQuery());
    Check(c.athena.MetadataQueryCount() == 1, "the name forms share one snapshot declaration");
  }
  Check(!Contains(SubmittedQueries(c.athena), "main.nested"), "the default-schema twin is never read");
  Check(LogLines(c.t, DECLINED).empty(), "an untouched database does not prevent snapshot pushdown");
  NoPushdown(c.t);
  CheckEq(c.t.Scalar("SELECT length(li) FROM nested AT (VERSION => 1)"), LIST_345_TEXT_LENGTH,
          "local evaluation follows the same snapshot text contract");
}

FED_TEST(SourceListedSnapshotsDiscoverOnceAndStayRemote) {
  ColdCatalog c([](MockAthena &athena) {
    athena.AddTable("main", Table("nested", {{"id", "int"}}), "SELECT 1 AS id");
    athena.AddTable("sales", Table("nested", {{"id", "int"}}), "SELECT 2 AS id");
    athena.AddTable("sales", Table("nested_v1", {{"id", "int"}}), "SELECT 3 AS id");
    athena.AddDatabase("archive");
    RewriteSnapshotReads(athena, "nested");
  });
  DebugLogging(c.t);
  c.t.Query("USE ath.sales");
  const std::string sql = "SELECT max(id) FROM nested AT (VERSION => 1)";
  for (size_t attempt = 1; attempt <= 2; attempt++) {
    const auto before = c.athena.Submissions().size();
    CheckEq(c.t.Scalar(sql), "3", "the aggregate reads the historical value");
    Check(c.athena.Submissions().size() - before == (attempt == 1 ? 2 : 1),
          "only the cold snapshot needs a metadata query: " + SubmittedQueries(c.athena));
    Check(Contains(c.athena.LastQuery(), "max(") && Contains(c.athena.LastQuery(), "sales.nested"),
          "the aggregate executes remotely in the selected database: " + c.athena.LastQuery());
  }
  Check(c.athena.MetadataQueryCount() == 1, "the snapshot declaration is cached");
  Check(LogLines(c.t, DECLINED).empty(), "unlisted databases do not prevent remote aggregation");
}

FED_TEST(SourceMainQualifiedSnapshotReferencesMeanTheDefaultDatabase) {
  ColdCatalog c(
      [](MockAthena &athena) {
        athena.AddTable("sales", Table("nested", {{"id", "int"}}), "SELECT 2 AS id");
        athena.AddTable("sales", Table("nested_v1", {{"id", "int"}}), "SELECT 3 AS id");
        RewriteSnapshotReads(athena, "nested");
      },
      false, "Database 'sales'");
  DebugLogging(c.t);
  c.t.Query("USE ath.sales");
  const std::string sql = "SELECT max(id) FROM main.nested AT (VERSION => 1)";
  CheckEq(c.t.Scalar(sql), "3", "main names the default database when the catalog lists no database called main");
  Check(Contains(c.athena.LastQuery(), "max(") && Contains(c.athena.LastQuery(), "sales.nested"),
        "the snapshot is judged like the bare spelling and pushed whole: " + c.athena.LastQuery());
  Check(LogLines(c.t, DECLINED).empty(), "nothing was declined: " + LastRefusal(c.t));
}

FED_TEST(SourceColdTablesBoundAfterATableAwaitingEngineTypesKeepTheTextContract) {
  for (const auto &shape : {
           ColdQuery{"SELECT length(n.li) FROM ath.sales.warm w JOIN ath.sales.nested n ON w.id = n.id", "join"},
           ColdQuery{"SELECT (SELECT length(li) FROM ath.sales.nested) FROM ath.sales.warm", "scalar subquery"},
           ColdQuery{
               "SELECT max(x) FROM (SELECT length(name) AS x FROM ath.sales.warm UNION ALL SELECT length(li) FROM "
               "ath.sales.nested) u",
               "set operation"},
           ColdQuery{"WITH w AS (SELECT id FROM ath.sales.warm), n AS (SELECT li FROM ath.sales.nested) SELECT "
                     "length(li) FROM w JOIN n ON true",
                     "CTE pair, the warm one referenced first"},
           ColdQuery{"SELECT length(li) FROM (SELECT id FROM ath.sales.warm) w, (SELECT li FROM ath.sales.nested) n",
                     "derived tables"},
           ColdQuery{"SELECT length(n.li) FROM ath.sales.stamped w JOIN ath.sales.nested n ON w.id = n.id",
                     "join after a plain timestamp table"},
       }) {
    ColdCatalog c([](MockAthena &athena) {
      athena.AddTable("sales", IcebergTableListed("warm", {{"id", "int"}, {"name", "string"}}),
                      "SELECT 1 AS id, 'a' AS name");
      athena.AddTable("sales", Table("stamped", {{"id", "int"}, {"at", "timestamp"}}),
                      "SELECT 1 AS id, TIMESTAMP '2026-01-01 00:00:00' AS at");
      athena.AddTable("sales", IcebergTableListedWithoutColumns("nested"), "SELECT 1 AS id, [1, 2]::INTEGER[] AS li");
    });
    const std::string label = shape.rows;
    CheckEq(c.t.Scalar(shape.sql), LIST_12_TEXT_LENGTH,
            label + ": a cold table bound after a table still awaiting its engine types reads its text form");
    Check(Contains(c.athena.LastQuery(), "CAST(li AS VARCHAR)"),
          label + ": the first shipped query casts the cold table: " + c.athena.LastQuery());
    CheckEq(c.t.Scalar(shape.sql), LIST_12_TEXT_LENGTH, label + ": and the warm read agrees");
  }
}

FED_TEST(SourceWholeRowReferencesToAColdTableAgreeColdAndWarm) {
  for (const auto *table : {"sales.nested", "ath.sales.nested"}) {
    ColdCatalog c(AddColdLists);
    DebugLogging(c.t);
    c.t.Query("USE ath");
    const std::string sql = std::string("SELECT ") + table + " FROM " + table + " ORDER BY 1";
    const auto cold = Joined(c.t.Rows(sql));
    CheckEq(cold, "{'li': '[1, 2]'}", "the cold whole row carries the text form of the nested column: " + sql);
    Check(Contains(LastRefusal(c.t), "pushdown declined on ath"),
          "the cold run uses the local read path: " + LastRefusal(c.t));
    NoPushdown(c.t);
    CheckEq(cold, Joined(c.t.Rows(sql)), "the cold run agrees with the read without pushdown: " + sql);
    Pushdown(c.t);
    CheckEq(Joined(c.t.Rows(sql)), cold, "the warm run agrees too: " + sql);
    Check(LogLines(c.t, DECLINED).size() == 2 && Contains(LastRefusal(c.t), "pushdown declined on ath"),
          "the warm run logs the declined catalog again: " + LastRefusal(c.t));
  }
}

FED_TEST(SourceAWholeRowReferenceToAColdPlainTableIsPushedOnItsFirstRun) {
  ColdCatalog c([](MockAthena &athena) {
    athena.AddTable("sales", IcebergTableListedWithoutColumns("plain"), "SELECT 1 AS id, 2 AS n");
  });
  DebugLogging(c.t);
  c.t.Query("USE ath");
  const std::string sql = "SELECT sales.plain FROM sales.plain";
  const auto cold = Joined(c.t.Rows(sql));
  CheckEq(cold, "{'id': 1, 'n': 2}", "the cold whole row of a plain table answers");
  Check(LastRefusal(c.t).empty(),
        "and ships, its columns declared before the whole row is judged: " + LastRefusal(c.t));
  CheckEq(Joined(c.t.Rows(sql)), cold, "the warm run agrees");
  NoPushdown(c.t);
  CheckEq(Joined(c.t.Rows(sql)), cold, "as does the read without pushdown");
}

FED_TEST(SourceAStarUnionOverASnapshotWithARecoverableColumnAgreesWithoutPushdown) {
  ColdCatalog c([](MockAthena &athena) {
    athena.AddTable("sales", IcebergTableListedWithoutColumns("big"), "SELECT 1 AS id");
    athena.AddTable("sales", Table("big_v1", {}),
                    "SELECT 170141183460469231731687303715884105727::HUGEINT AS h, 1 AS id");
    RewriteSnapshotReads(athena, "big");
  });
  DebugLogging(c.t);
  const std::string sql =
      "SELECT * FROM (SELECT * FROM ath.sales.big AT (VERSION => 1)) u "
      "UNION ALL SELECT * FROM (SELECT * FROM ath.sales.big AT (VERSION => 1)) v";
  const auto pushed = Joined(c.t.Rows(sql)) + "|" + Joined(c.t.Rows("DESCRIBE " + sql));
  NoPushdown(c.t);
  CheckEq(pushed, Joined(c.t.Rows(sql)) + "|" + Joined(c.t.Rows("DESCRIBE " + sql)),
          "a star union over a snapshot with a recoverable column answers the same rows and types with and without "
          "pushdown");
}

FED_TEST(SourceAStarThatIsNotExactKeepsTheWholeRowGuard) {
  for (const auto *query : {
           "SELECT sales.nested FROM (SELECT * EXCLUDE (nested) FROM ath.sales.other) sales CROSS JOIN "
           "ath.sales.nested",
           "SELECT sales.nested FROM (SELECT * RENAME (nested AS n) FROM ath.sales.other) sales CROSS JOIN "
           "ath.sales.nested",
           "SELECT sales.nested FROM (SELECT COLUMNS('id') FROM ath.sales.other) sales CROSS JOIN ath.sales.nested",
           "SELECT sales.nested FROM (SELECT * FROM ath.sales.other o(x, y)) sales CROSS JOIN ath.sales.nested",
           "SELECT sales.nested FROM (SELECT * FROM ath.sales.other) sales(x, y) CROSS JOIN ath.sales.nested",
       }) {
    ColdCatalog c([](MockAthena &athena) {
      athena.AddTable("sales", IcebergTableListedWithoutColumns("nested"), LIST_12_FILL);
      athena.AddTable("sales", Table("other", {{"id", "int"}, {"nested", "int"}}), "SELECT 1 AS id, 17 AS nested");
    });
    DebugLogging(c.t);
    const auto pushed = Joined(c.t.Rows(query));
    Check(Contains(LastRefusal(c.t), "pushdown declined on ath"),
          std::string("a star the derived table does not expose exactly keeps the whole-row guard: ") + query + ": " +
              LastRefusal(c.t));
    NoPushdown(c.t);
    CheckEq(pushed, Joined(c.t.Rows(query)), std::string("and the whole row agrees without pushdown: ") + query);
  }
}

FED_TEST(SourceAStarOverASnapshotOrAnInnerCteKeepsTheWholeRowGuard) {
  for (const auto *query : {
           "SELECT sales.nested FROM (SELECT * FROM ath.sales.other AT (VERSION => 1)) sales CROSS JOIN "
           "ath.sales.nested",
           "SELECT sales.nested FROM (WITH other AS (SELECT 1 AS k) SELECT * FROM other) sales CROSS JOIN "
           "ath.sales.nested",
       }) {
    ColdCatalog c([](MockAthena &athena) {
      athena.AddTable("sales", IcebergTableListedWithoutColumns("nested"), LIST_12_FILL);
      athena.AddTable("sales", Table("other", {{"id", "int"}, {"nested", "int"}}), "SELECT 1 AS id, 17 AS nested");
      athena.AddTable("sales", Table("other_v1", {{"id", "int"}}), "SELECT 1 AS id");
      athena.AddTable("main", Table("other", {{"nested", "int"}}), "SELECT 17 AS nested");
      RewriteSnapshotReads(athena, "other");
    });
    DebugLogging(c.t);
    const auto pushed = Joined(c.t.Rows(query));
    Check(Contains(LastRefusal(c.t), "pushdown declined on ath"),
          std::string("a star over a snapshot or over the derived table's own CTE keeps the whole-row guard: ") +
              query + ": " + LastRefusal(c.t));
    NoPushdown(c.t);
    CheckEq(pushed, Joined(c.t.Rows(query)), std::string("and the whole row agrees without pushdown: ") + query);
  }
}

FED_TEST(SourceQualifiedColumnsDoNotReadUnrelatedWholeRows) {
  for (const bool managed : {false, true}) {
    for (const auto *query : {
             "SELECT sales.nested FROM ath.sales.other sales",
             "WITH sales AS (SELECT nested FROM ath.sales.other) SELECT sales.nested FROM sales",
             "WITH sales AS (SELECT nested FROM ath.sales.other) "
             "SELECT sales.nested FROM sales CROSS JOIN ath.sales.nested",
             "WITH sales(nested) AS (SELECT 17 FROM ath.sales.other) "
             "SELECT sales.nested FROM sales CROSS JOIN ath.sales.nested",
             "SELECT sales.nested FROM (SELECT nested FROM ath.sales.other) sales",
             "SELECT sales.nested FROM (SELECT * FROM ath.sales.other) sales CROSS JOIN ath.sales.nested",
             "SELECT (SELECT sales.nested) FROM ath.sales.other sales",
             "SELECT sales.nested FROM ath.sales.other sales CROSS JOIN ath.sales.nested",
             "SELECT sales.nested FROM (SELECT {'nested': 17} AS sales FROM ath.sales.other) records "
             "CROSS JOIN ath.sales.nested",
             "SELECT (SELECT sales.nested FROM ath.sales.other sales) FROM ath.sales.nested",
         }) {
      ColdCatalog c(
          [](MockAthena &athena) {
            athena.AddTable("sales", IcebergTableListedWithoutColumns("nested"), LIST_12_FILL);
            athena.AddTable("sales", Table("other", {{"nested", "int"}}), "SELECT 17 AS nested");
          },
          managed);
      DebugLogging(c.t);
      CheckEq(c.t.Scalar(query), "17", query);
      Check(LastRefusal(c.t).empty(), "a column is not a whole row: " + LastRefusal(c.t));
      NoPushdown(c.t);
      CheckEq(c.t.Scalar(query), "17", "the scan path agrees");
    }
  }
}

FED_TEST(SourceWritesWithQualifiedColumnsIgnoreUnrelatedColdTables) {
  for (const bool managed : {false, true}) {
    for (const auto *query : {
             "SELECT sales.nested FROM ath.sales.other sales",
             "WITH sales AS (SELECT nested FROM ath.sales.other) SELECT sales.nested FROM sales",
             "WITH sales AS (SELECT nested FROM ath.sales.other) "
             "SELECT sales.nested FROM sales CROSS JOIN ath.sales.nested",
             "WITH sales(nested) AS (SELECT 17 FROM ath.sales.other) "
             "SELECT sales.nested FROM sales CROSS JOIN ath.sales.nested",
             "SELECT sales.nested FROM (SELECT nested FROM ath.sales.other) sales",
             "SELECT sales.n FROM (SELECT * FROM (SELECT 17 AS n FROM ath.sales.other) seed) sales "
             "CROSS JOIN ath.sales.nested n",
             "SELECT sales.nested FROM (SELECT * FROM (SELECT nested FROM ath.sales.other) seed) sales "
             "CROSS JOIN ath.sales.nested",
             "SELECT sales.nested FROM (SELECT seed.* FROM (SELECT 17 FROM ath.sales.other) seed(nested)) sales "
             "CROSS JOIN ath.sales.nested",
             "WITH sales AS (SELECT * FROM (SELECT nested FROM ath.sales.other) seed) "
             "SELECT sales.nested FROM sales CROSS JOIN ath.sales.nested",
             "SELECT sales.nested FROM (SELECT * EXCLUDE (k) FROM "
             "(SELECT 17 AS nested, 0 AS k FROM ath.sales.other) seed) sales CROSS JOIN ath.sales.nested",
             "SELECT length(CAST(sales.nested AS VARCHAR)) FROM ath.sales.other CROSS JOIN ath.sales.nested",
             "SELECT (SELECT sales.nested) FROM ath.sales.other sales",
         }) {
      ColdCatalog c(
          [](MockAthena &athena) {
            athena.AddTable("sales", IcebergTableListedWithoutColumns("nested"), LIST_12_FILL);
            athena.AddTable("sales", Table("other", {{"nested", "int"}}), "SELECT 17 AS nested");
            athena.AddTable("sales", Table("out", {{"value", "int"}}), "SELECT 0 AS value");
          },
          managed);
      c.athena.accept_writes = true;
      DebugLogging(c.t);
      c.t.Query(std::string("INSERT INTO ath.sales.out ") + query);
      Check(Contains(c.athena.LastQuery(), "INSERT INTO sales.") && Contains(c.athena.LastQuery(), "sales.other"),
            "the write is sent to Athena: " + c.athena.LastQuery());
      Check(LastRefusal(c.t).empty(), "the write is not refused by the read guard: " + LastRefusal(c.t));
    }
  }
}

FED_TEST(SourceCorrelatedWholeRowsKeepTheirTextColumns) {
  for (const auto *query : {
           "SELECT (SELECT sales.nested) FROM ath.sales.nested",
           "SELECT (SELECT sales.nested FROM (SELECT 1 AS k) sales) FROM ath.sales.nested",
           "SELECT (WITH sales AS (SELECT 1 AS k) SELECT sales.nested FROM sales) FROM ath.sales.nested",
           "SELECT (SELECT sales.nested FROM (SELECT * FROM (VALUES (1)) v(k)) sales) FROM ath.sales.nested",
       }) {
    ColdCatalog c(AddColdLists);
    DebugLogging(c.t);
    CheckEq(c.t.Scalar(query), "{'li': '[1, 2]'}", query);
    Check(Contains(LastRefusal(c.t), "pushdown declined on ath"),
          "the outer whole row uses the scan path: " + LastRefusal(c.t));
    CheckEq(c.t.Scalar(query), "{'li': '[1, 2]'}", "the warm path agrees");
    NoPushdown(c.t);
    CheckEq(c.t.Scalar(query), "{'li': '[1, 2]'}", "the scan path agrees");
  }
}

FED_TEST(SourceWholeRowsResolveBareTablesInTheSelectedSchema) {
  for (const bool main_twin : {false, true}) {
    for (const auto *from : {"nested", "ath.nested", "main.nested"}) {
      if (main_twin && std::string(from) == "main.nested") {
        continue;
      }
      ColdCatalog c([&](MockAthena &athena) {
        if (main_twin) {
          athena.AddTable("main", Table("nested", {{"id", "int"}}), "SELECT 1 AS id");
        }
        athena.AddTable("sales", IcebergTableListedWithoutColumns("nested"), LIST_12_FILL);
      });
      DebugLogging(c.t);
      c.t.Query("USE ath.sales");
      const auto query = std::string("SELECT sales.nested FROM ") + from;
      CheckEq(c.t.Scalar(query), "{'li': '[1, 2]'}", "the cold whole row follows the selected schema: " + query);
      CheckEq(c.t.Scalar(query), "{'li': '[1, 2]'}", "the warm whole row agrees: " + query);
      Check(Contains(LastRefusal(c.t), "pushdown declined on ath"),
            "the whole row uses the scan path: " + LastRefusal(c.t));
      NoPushdown(c.t);
      CheckEq(c.t.Scalar(query), "{'li': '[1, 2]'}", "the scan path agrees: " + query);
    }
  }
}

FED_TEST(SourceNearestJoinsAreNotPushedSoTheirRankingSubqueriesScan) {
  ColdCatalog c([](MockAthena &athena) {
    athena.AddTable("sales", Table("w", {{"id", "int"}}), "SELECT 1 AS id UNION ALL SELECT 10");
    athena.AddTable("sales", Table("w2", {{"id", "int"}}), "SELECT 3 AS id UNION ALL SELECT 7");
    athena.AddTable("sales", IcebergTableListedWithoutColumns("nested"), LIST_12_FILL);
  });
  c.t.Query("CALL enable_logging('athena')");
  const std::string sql =
      "SELECT b.id FROM ath.sales.w a INNER JOIN ath.sales.w2 b NEAREST 1 BY DISTANCE abs(a.id - b.id - (SELECT "
      "length(li) FROM ath.sales.nested)) ORDER BY 1";
  const auto cold = Joined(c.t.Rows(sql));
  CheckEq(cold, "3;3", "the ranking distance uses the text length of the nested column");
  Check(Contains(Joined(LogLines(c.t, "Athena query: pushdown declined")), "pushdown declined on ath: NEAREST JOIN"),
        "the decline names the join kind: " + Joined(LogLines(c.t, "Athena query: pushdown declined")));
  Check(!Contains(SubmittedQueries(c.athena), "NEAREST") && !Contains(SubmittedQueries(c.athena), "length(") &&
            Contains(SubmittedQueries(c.athena), "FROM sales.nested"),
        "a NEAREST join is not pushed whole on this engine, so the cold table is read through its own scan: " +
            SubmittedQueries(c.athena));
  NoPushdown(c.t);
  CheckEq(cold, Joined(c.t.Rows(sql)), "the cold run agrees with the read without pushdown");
}
