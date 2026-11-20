// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <atomic>
#include <thread>

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/main/appender.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/column_data_ref.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "engine/catalog.hpp"
#include "engine/engine_compat.hpp"
#include "mock_athena.hpp"
#include "source/athena_source.hpp"
#include "source/type_registry.hpp"

using namespace fedtest;
using std::string;
using std::vector;

namespace {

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
  AthenaFixture f("EngineVersion 'Athena DuckDB'");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the override matching the workgroup attaches");
  auto bodies = f.athena.Bodies("StartQueryExecution");
  Check(!bodies.empty() && MockAthena::Field(bodies[0], "EngineVersion") == "Athena DuckDB",
        "the ATTACH option rides as-is on StartQueryExecution");
  f.t.Query("DETACH ath");
  f.t.Query("SET athena_engine_version = 'Athena DuckDB'");
  AttachAthena(f.t);
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the setting matching the workgroup attaches");
  bodies = f.athena.Bodies("StartQueryExecution");
  Check(bodies.size() == 2 && MockAthena::Field(bodies.back(), "EngineVersion") == "Athena DuckDB",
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
  t.Query("SET athena_engine_version = 'Athena DuckDB'");
  CheckEq(t.Scalar("EXECUTE p"), "3", "the prepared statement executed again after the SET");
  Check(MockAthena::Field(f.athena.Bodies("StartQueryExecution").back(), "EngineVersion") == "Athena DuckDB",
        "and its submission carries the engine the setting now names");
  CheckEq(t.Scalar(count), "3", "the same statement after a SET between two statements");
  auto bodies = f.athena.Bodies("StartQueryExecution");
  Check(bodies.size() >= 8, "every lifecycle submitted: " + std::to_string(bodies.size()));
  for (auto &body : bodies) {
    CheckEq(MockAthena::NestedField(body, "QueryExecutionContext", "Database"), "sales",
            "every submission carries the ATTACH Database: " + body);
  }
  CheckEq(t.Scalar(
              "SELECT count(*) FROM duckdb_logs WHERE message LIKE 'Athena query: fragment%[AwsDataCatalog.sales]: %'"),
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
  t.Query("SET athena_engine_version = 'Athena DuckDB'");
  Check(!t.Rows("EXPLAIN " + count).empty(), "EXPLAIN binds under the engine the setting names");
  auto bodies = athena.Bodies("StartQueryExecution");
  Check(bodies.size() == 2 && MockAthena::Field(bodies[1], "EngineVersion") == "Athena DuckDB",
        "the named engine is another scope: that bind misses the cache and submits under the setting");
  CheckEq(t.Scalar(count), "3", "the same text with the engine named by the setting");
  bodies = athena.Bodies("StartQueryExecution");
  Check(bodies.size() == 3 && !Contains(bodies[0], "EngineVersion") &&
            MockAthena::Field(bodies[1], "EngineVersion") == "Athena DuckDB" &&
            MockAthena::Field(bodies[2], "EngineVersion") == "Athena DuckDB",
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
  WorkGroupOn(athena, "Athena DuckDB", false);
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
          "the Athena DuckDB selection");
  Check(Contains(athena.LastQuery(), "WHERE") && athena.Submissions().back().engine_version == "Athena DuckDB",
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
  Check(Contains(error, "the catalog attached on Athena DuckDB") && athena.Submissions().empty(),
        "a statement in the user's own SQL is refused while the setting routes the catalog to engine version 3: " +
            error);
  t.Query("RESET athena_engine_version");
  CheckEq(t.Scalar(sql), "3", "and runs after the RESET");
}

FED_TEST(SourceAttachEngineVersionOptionWinsOverSetting) {
  AthenaFixture f("EngineVersion 'Athena DuckDB'");
  f.t.Query("SET athena_engine_version = 'Athena engine version 3'");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the pinned catalog still scans");
  auto submissions = f.athena.Submissions();
  Check(submissions.size() == 1 && submissions[0].engine_version == "Athena DuckDB",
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
  Check(Contains(t.QueryError(sql), "the catalog attached on Athena DuckDB"),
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
  Check(Contains(error, "the catalog attached on Athena DuckDB"),
        "a catalog attached to a DuckDB workgroup is refused instead of sent to engine version 3: " + error);
  Check(athena.Submissions().empty(), "nothing was submitted");
}

FED_TEST(SourceExecutionEngineIsReadBackPerExecution) {
  FedTestDB t;
  MockAthena athena(t);
  WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, false);
  AddOrders(athena);
  FastPolling(t);
  t.Query("CALL enable_logging('athena')");
  AttachAthena(t);
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "a scan under the workgroup's engine");
  t.Query("SET athena_engine_version = 'Athena DuckDB'");
  const string sql = "SELECT count(*) FROM athena_query('ath', 'SELECT * FROM sales.orders')";
  CheckEq(t.Scalar(sql), "3", "a statement under the named engine");
  auto lines = LogLines(t, "Athena query: execution ");
  CheckEq(Joined(lines),
          "Athena query: execution qid-1 ran on 'Athena DuckDB';Athena query: execution qid-2 ran on 'Athena DuckDB'",
          "each execution logs the engine GetQueryExecution reports for it");
  athena.query_execution_body =
      "{\"QueryExecution\":{\"Status\":{\"State\":\"SUCCEEDED\"},\"EngineVersion\":{\"EffectiveEngineVersion\":"
      "\"Athena engine version 3\"},\"ResultConfiguration\":{\"OutputLocation\":\"s3://results-bucket/prefix/"
      "qid-3.csv\"}}}";
  auto error = t.QueryError(sql);
  Check(
      Contains(error, "ran on 'Athena engine version 3' although the submission named EngineVersion 'Athena DuckDB'") &&
          athena.S3Gets().size() == 2,
      "a statement whose read-back disagrees with the request is refused before its result is read: " + error);
  lines = LogLines(t, "Athena query: execution qid-3");
  CheckEq(Joined(lines), "Athena query: execution qid-3 ran on 'Athena engine version 3'",
          "the log reports the engine that ran the statement, not the one the setting asked for");
  athena.query_execution_body.clear();
  athena.force_state = "FAILED";
  athena.force_reason = "SYNTAX_ERROR: line 1:8: mismatched input";
  error = t.QueryError(sql);
  Check(Contains(error, "ended FAILED: SYNTAX_ERROR"), "the failed statement reports its reason: " + error);
  lines = LogLines(t, "Athena query: execution qid-4");
  CheckEq(Joined(lines),
          "Athena query: execution qid-4 ran on 'Athena DuckDB';Athena query: execution qid-4 ended FAILED: "
          "SYNTAX_ERROR: line 1:8: mismatched input",
          "a FAILED execution logs its engine too, the one case the engine matters most, and then its failure");
  athena.force_state.clear();
  athena.on_rpc = [&](const string &op, const RecordedRequest &request) {
    if (op == "GetQueryExecution") {
      athena.query_execution_body =
          "{\"QueryExecution\":{\"Status\":{\"State\":\"SUCCEEDED\"},\"ResultConfiguration\":{\"OutputLocation\":"
          "\"s3://results-bucket/prefix/" +
          MockAthena::Field(request.body, "QueryExecutionId") + ".csv\"}}}";
    }
  };
  CheckEq(t.Scalar(sql), "3", "a statement whose read-back names no engine");
  lines = LogLines(t, "Athena query: execution qid-5");
  CheckEq(Joined(lines), "Athena query: execution qid-5 ran on no reported engine",
          "an answer without EngineVersion says so");
}

FED_TEST(SourceAttachUnknownEngineVersionRefused) {
  FedTestDB t;
  MockAthena athena(t);
  auto error =
      t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, EngineVersion 'Athena engine version 27')");
  Check(Contains(error, "EngineVersion 'Athena engine version 27' names no engine this extension knows") &&
            Contains(error, "'Athena DuckDB' and 'Athena engine version 3'"),
        "an option the extension does not know is refused naming the value and both accepted names: " + error);
  Check(t.http->Requests().empty(), "refused before any request");
}

FED_TEST(SourceEngineVersionSettingRefusesUnknownNamesWhenSet) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  auto error = t.QueryError("SET athena_engine_version = 'Athena engine version 4'");
  Check(Contains(error, "EngineVersion 'Athena engine version 4' names no engine this extension knows") &&
            Contains(error, "'Athena DuckDB' and 'Athena engine version 3'"),
        "the setting refuses the engine's former name when it is set, naming both accepted names: " + error);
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

FED_TEST(SourceAttachTrimsRegionWhitespace) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  t.Query("ATTACH 'athena:// US-EAST-1 ' AS ath (TYPE athena)");
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "a padded path region attaches and reads");
  auto requests = t.http->RequestsFor("GetWorkGroup");
  Check(!requests.empty() && Contains(requests[0].Header("Authorization"), "/us-east-1/athena/aws4_request"),
        "the credential scope carries the trimmed, folded region - the same trimming and case folding the workgroup "
        "gets");
}

FED_TEST(SourceAttachWhitespaceOnlyRegionRefused) {
  FedTestDB t;
  MockAthena athena(t);
  auto error = t.QueryError("ATTACH 'athena://   ' AS ath (TYPE athena)");
  Check(Contains(error, "names no region"), "a whitespace-only region is the no-region refusal: " + error);
  Check(t.http->Requests().empty(), "refused before any request");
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
  FixtureOptions options;
  options.default_credentials = false;
  FedTestDB t(options);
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
  CheckEq(
      Joined(t.Rows("SELECT table_name FROM duckdb_tables() WHERE database_name = 'ath' ORDER BY 1")),
      "good;nocols;odd",
      "a table with a Glue column the registry cannot type is listed on Athena DuckDB, and so is one with no column");
  CheckEq(DeclaredColumns(t, "odd"), "a:INTEGER;b:VARCHAR", "the column is declared text");
  CheckEq(Joined(t.Rows("SELECT * FROM ath.db.odd")), "1|x", "and read as text");
  Check(Contains(athena.LastQuery(), "CAST(b AS VARCHAR)"),
        "because the fragment asks the engine for the column's text: " + athena.LastQuery());
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_logs WHERE type = 'athena' AND message LIKE "
                   "'%declares column ''b'' as ''no_such_hive_type''%read as text%'"),
          "1", "the catalog logs the column and its Glue type");
}

FED_TEST(SourceBooleanAliasesStayNativeOnBothRoutes) {
  for (const bool csv : {false, true}) {
    FedTestDB t;
    MockAthena athena(t);
    if (csv) {
      athena.workgroups["primary"].managed_results = false;
      athena.workgroups["primary"].output_location = "s3://results-bucket/prefix/";
    }
    athena.AddTable("db", Table("booleans", {{"id", "int"}, {"b", "bool"}, {"s", "struct<a:bool>"}}),
                    "SELECT * FROM (VALUES (7, true, {'a': false}), (8, false, {'a': true}), "
                    "(9, NULL, NULL::STRUCT(a BOOLEAN)), (10, NULL, {'a': NULL::BOOLEAN})) v(id, b, s)");
    FastPolling(t);
    AttachAthena(t);
    CheckEq(DeclaredColumns(t, "booleans"), "id:INTEGER;b:BOOLEAN;s:STRUCT(a BOOLEAN)",
            "known Boolean aliases preserve scalar and nested declarations");
    t.Query("USE ath");
    for (const char *disabled : {"", "remote_pushdown"}) {
      t.Query(string("SET disabled_optimizers = '") + disabled + "'");
      CheckEq(Joined(t.Rows("SELECT id, b, s.a, s IS NULL FROM db.booleans ORDER BY id")),
              "7|true|false|false;8|false|true|false;9|NULL|NULL|true;10|NULL|NULL|false",
              "native values distinguish null structs from null children");
      Check(!Contains(athena.LastQuery(), "CAST(b AS VARCHAR)") && !Contains(athena.LastQuery(), "CAST(s AS VARCHAR)"),
            "known types do not request an implicit text projection");
      CheckEq(Joined(t.Rows("SELECT id FROM db.booleans WHERE b AND NOT s.a ORDER BY id")), "7",
              "Boolean predicates use native fields");
      CheckEq(Joined(t.Rows("SELECT typeof(db.booleans), (db.booleans).s.a FROM db.booleans WHERE id = 8")),
              "STRUCT(id INTEGER, b BOOLEAN, s STRUCT(a BOOLEAN))|true",
              "qualified whole rows preserve their nested Boolean type");
      if (csv && string(disabled).empty()) {
        athena.override_metadata = true;
        athena.metadata = {{"r", "STRUCT(id INTEGER, b BOOLEAN, s STRUCT(a BOOLEAN))"}};
      }
      auto whole = t.Query("SELECT db.booleans AS r FROM db.booleans ORDER BY id");
      CheckEq(whole->GetTypes()[0].ToString(), "STRUCT(id INTEGER, b BOOLEAN, s STRUCT(a BOOLEAN))",
              "whole-row result metadata preserves the native struct");
      if (athena.override_metadata) {
        athena.metadata = {{"items", "STRUCT(a BOOLEAN)[]"}};
      }
      auto grouped = t.Query("SELECT list(s ORDER BY id) AS items FROM db.booleans");
      CheckEq(grouped->GetTypes()[0].ToString(), "STRUCT(a BOOLEAN)[]",
              "computed nested results preserve their element type");
      athena.override_metadata = false;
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
          "the engine's precision spellings are listed typed on Athena DuckDB by the one decision per type and engine");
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
          "and the lossless Arrow the Athena DuckDB stream writes today arrives typed with its offset, untouched by "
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
  athena.workgroups["primary"].selected_engine = "Athena DuckDB";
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
          Contains(error, "Use a workgroup on 'Athena DuckDB' or 'Athena engine version 3'"),
      "a workgroup on an engine the extension does not know is refused at ATTACH: " + error);
  Check(athena.Count("ListDataCatalogs") == 0, "nothing listed after the refusal");
  athena.workgroups["primary"].effective_engine = "Athena DuckDB";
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
  Check(lines.size() == 1 && Contains(lines[0], " us-east-1 [AwsDataCatalog]: SELECT"),
        "the line names the region and, with no ATTACH database, the catalog alone: " + Joined(lines));
}

FED_TEST(SourceLogsTheConstructThatDeclinedPushdown) {
  AthenaFixture f;
  f.t.Query("CALL enable_logging('athena')");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders TABLESAMPLE 100%"), "3",
          "the sampled statement answers through the table scan");
  auto lines = LogLines(f.t, "Athena query: pushdown declined");
  Check(lines.size() == 1 && Contains(lines[0], "Athena query: pushdown declined on ath by TABLESAMPLE: "),
        "the dialect's refusal is the logged construct: " + Joined(lines));
  CheckEq(f.t.Scalar("SELECT count(md5_number(name)) FROM ath.sales.orders"), "3",
          "a statement with a lossy function answers through the table scan");
  lines = LogLines(f.t, "Athena query: pushdown declined");
  Check(lines.size() == 2 && Contains(lines[1], "Athena query: pushdown declined on ath by md5_number(): "),
        "the expression gate logs the dialect's refusal: " + Joined(lines));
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
  Check(lines.size() == 1 && Contains(lines[0], "Athena query: pushdown declined on ath by in-memory rows: "),
        "the walker names the in-memory rows: " + Joined(lines));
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
  Check(lines.size() == 1 && Contains(lines[0], "Athena query: pushdown declined on ath by in-memory rows: "),
        "the walker declines the appended rows by name: " + Joined(lines));
  Check(f.athena.Submissions().empty(), "nothing reached the source: " + f.athena.LastQuery());
}

FED_TEST(SourceFoldedLossyConstantIsDeclined) {
  AthenaFixture f;
  f.t.Query("CALL enable_logging('athena')");
  CheckEq(f.t.Scalar("SELECT CAST('10:00:00+05' AS TIMETZ) AS t FROM ath.sales.orders LIMIT 1"), "10:00:00+05",
          "a column-free TIMETZ constant keeps its offset, so the statement ran locally");
  CheckEq(f.t.Scalar("SELECT CAST(5 AS UHUGEINT) + 1 AS u FROM ath.sales.orders LIMIT 1"), "6",
          "a column-free UHUGEINT constant answers locally");
  CheckEq(f.t.Scalar("SELECT bitstring('101', 4) AS b FROM ath.sales.orders LIMIT 1"), "0101",
          "a column-free BIT constant answers locally");
  auto lines = LogLines(f.t, "Athena query: pushdown declined");
  Check(lines.size() == 3 &&
            Contains(lines[0],
                     "Athena query: pushdown declined on ath by CAST to TIMETZ: CAST('10:00:00+05' AS TIMETZ)") &&
            Contains(lines[1], "Athena query: pushdown declined on ath by CAST to UHUGEINT: CAST(6 AS UHUGEINT)") &&
            Contains(lines[2], "Athena query: pushdown declined on ath by the literal B'0101': "),
        "the optimizer folds each constant before the gate and the walker still names its lossy spelling: " +
            Joined(lines));
  for (auto &submission : f.athena.Submissions()) {
    Check(!Contains(submission.query, "UHUGEINT") && !Contains(submission.query, "TIMETZ") &&
              !Contains(submission.query, "bitstring") && !Contains(submission.query, "B'"),
          "only the whole-table read reached the source: " + submission.query);
  }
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
  f.athena.running_polls = 1;
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders WHERE id > 1"), "2", "a pushed fragment before the SET");
  f.t.Query("SET athena_poll_ms = 100");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders WHERE id > 1"), "2", "the same fragment after it");
  Check(f.athena.Submissions().size() == 2, "one data execution per statement");
  const auto second = f.athena.Submissions().back().id;
  Check(f.athena.ShortestPollGapMs(second) >= 100,
        "a SET between two statements on one ATTACH paces the next statement's polls: " + PacedAt(f.athena, second));
}

FED_TEST(SourcePollSettingIsLocalToEachConnectionSharingAnAttach) {
  AthenaFixture f;
  f.athena.running_polls = 1;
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
    Check(f.athena.ShortestPollGapMs(id) >= expected_ms,
          "the execution uses its connection's polling interval: " + PacedAt(f.athena, id));
  };
  check_polling(f.t.con, 1);
  check_polling(other, 200);
  f.t.Query("SET GLOBAL athena_poll_ms = 400");
  check_polling(other, 400);
  check_polling(f.t.con, 1);
}

FED_TEST(SourcePreparedStatementPollsAtTheExecutesSetting) {
  AthenaFixture f;
  f.athena.running_polls = 1;
  f.t.Query("PREPARE p AS SELECT count(*) FROM athena_query('ath', 'SELECT * FROM sales.orders')");
  Check(f.athena.Submissions().size() == 1, "PREPARE submits once to bind");
  f.t.Query("SET athena_poll_ms = 100");
  CheckEq(f.t.Scalar("EXECUTE p"), "3", "the first EXECUTE");
  CheckEq(f.t.Scalar("EXECUTE p"), "3", "the second EXECUTE");
  auto submissions = f.athena.Submissions();
  Check(submissions.size() == 3, "PREPARE submitted once to bind and each EXECUTE submitted anew: " +
                                     std::to_string(submissions.size()) + " submissions");
  for (size_t i = 1; i < submissions.size(); i++) {
    Check(f.athena.ShortestPollGapMs(submissions[i].id) >= 100,
          "an execution submitted by EXECUTE polls at the setting in force at EXECUTE, not at PREPARE: " +
              PacedAt(f.athena, submissions[i].id));
  }
}

FED_TEST(SourceLifecyclePollsAtTheSettingInForceAtEachSubmission) {
  AthenaFixture f;
  f.t.Query("ATTACH 'athena://us-east-1' AS ath2 (TYPE athena)");
  f.athena.running_polls = 1;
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
    Check(f.athena.ShortestPollGapMs(submissions[i].id) >= pace,
          "every execution polls at the pace in force when it was submitted: " + PacedAt(f.athena, submissions[i].id));
  }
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
    duckdb::AthenaRemoteSource source(catalog, "athena://us-east-1", &context, nullptr);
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
  Check(Contains(f.athena.LastQuery(), "\"amount\", \"day\""),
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
  CheckEq(f.Logged("%nested%cannot be read%result fetcher%S3%"), "1", "and logged");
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
    CheckEq(f.Logged("%ledger%listed no columns%may not read sales.ledger%"), "3",
            route + "each failed bind is logged");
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
