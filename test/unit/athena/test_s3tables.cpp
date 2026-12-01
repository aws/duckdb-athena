// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "engine/catalog.hpp"
#include "mock_athena.hpp"
#include "settings/attach_options.hpp"
#include "source/athena_source.hpp"
#include "source/athena_stream.hpp"

using namespace fedtest;
using std::string;
using std::vector;

namespace {

void DenyGetCatalogs(MockAthena &athena) {
  athena.override_op["GetCatalogs"] =
      FakeResponse::Error(400, "AccessDeniedException", "not authorized to perform: glue:GetCatalogs");
}

}

FED_TEST(S3TablesAbsentAndNoneMakeNoGlueCall) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  AttachAthena(t);
  Check(athena.Count("GetCatalogs") == 0, "an ATTACH with no S3Tables never calls Glue");
  Check(athena.Count("ListDataCatalogs") == 0, "and never calls ListDataCatalogs - the ListDatabases call replaced it");
  Check(t.http->Requests().size() == 2, "ATTACH is two calls: GetWorkGroup then ListDatabases");
  t.Query("ATTACH 'athena://us-east-1' AS n (TYPE athena, S3Tables 'none')");
  Check(athena.Count("GetCatalogs") == 0, "S3Tables 'none' is the same as absent: still no Glue call");
}

FED_TEST(S3TablesEmptyValueRefused) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, S3Tables '')");
  Check(Contains(error,
                 "S3Tables is empty. Spell it 'none' for no table bucket, '*' or 'all' for every one, or a "
                 "comma-separated list of table bucket names."),
        "a present-and-empty S3Tables is refused as its own message: " + error);
  error = t.QueryError("ATTACH 'athena://us-east-1' AS ath2 (TYPE athena, S3Tables 'goods,')");
  Check(Contains(error,
                 "S3Tables 'goods,' has an empty name in it. Spell it 'none' for no table bucket, '*' or 'all' for "
                 "every one, or a comma-separated list of table bucket names."),
        "a stray trailing comma is refused, not silently dropped: " + error);
  error = t.QueryError("ATTACH 'athena://us-east-1' AS ath3 (TYPE athena, S3Tables ',goods')");
  Check(Contains(error, "empty name in it"), "a leading empty element is refused too: " + error);
  error = t.QueryError("ATTACH 'athena://us-east-1' AS ath4 (TYPE athena, S3Tables ' goods, ')");
  Check(Contains(error, "S3Tables ' goods, ' has an empty name in it"),
        "the refusal quotes the option as written, untrimmed: " + error);
  Check(athena.Count("GetCatalogs") == 0, "no refusal reached Glue");
}

FED_TEST(S3TablesUnknownBucketRefusedListingReal) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  athena.glue_catalogs["s3tablescatalog"] = {"goods", "widgets"};
  FastPolling(t);
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, S3Tables 'nope')");
  Check(Contains(error, "is not a table bucket in"), "an unknown bucket is refused: " + error);
  Check(Contains(error, "goods") && Contains(error, "widgets"), "and the refusal lists the ones that exist: " + error);
  Check(Contains(error, "Cannot find catalog s3tablescatalog/nope"),
        "and ends with Athena's own answer for the name: " + error);
  Check(athena.Count("ListDatabases") == 2 && athena.Count("GetCatalogs") == 1,
        "the ListDatabases call asked Athena about the named bucket first; Glue was read only to list the buckets that "
        "exist");
  athena.glue_catalogs["s3tablescatalog"].clear();
  error = t.QueryError("ATTACH 'athena://us-east-1' AS ath2 (TYPE athena, S3Tables 'nope')");
  Check(Contains(error, "exist are none"), "with no bucket at all the refusal says so: " + error);
}

FED_TEST(S3TablesUnknownBucketRefusedWithListDatabasesWordsWhenGlueDenied) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  DenyGetCatalogs(athena);
  FastPolling(t);
  t.Query("SET enable_logging = true");
  t.Query("SET logging_level = 'debug'");
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, S3Tables 'nope')");
  Check(Contains(error, "could not read the databases of data catalog 's3tablescatalog/nope'") &&
            Contains(error, "S3Tables 'nope'"),
        "with no bucket list to check against, the refusal is Athena's error for the bucket: " + error);
  Check(!Contains(error, "is not a table bucket in") && !Contains(error, "glue:GetCatalogs"),
        "it claims nothing about the buckets Glue would not list, and the denied call is not the error: " + error);
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_logs WHERE type = 'athena' AND message LIKE 'Athena S3 Tables: could "
                   "not list the table buckets%'"),
          "0", "the service's answer is never written to the log; its request trace line already records the 400");
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_logs WHERE type = 'athena' AND message LIKE 'POST %glue%400%'"), "1",
          "that trace line is there");
}

FED_TEST(S3TablesExistingBucketUnreadableGetsTheListDatabasesWords) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  athena.glue_catalogs["s3tablescatalog"] = {"goods"};
  FastPolling(t);
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, S3Tables 'goods')");
  Check(Contains(error, "could not read the databases of data catalog 's3tablescatalog/goods'") &&
            !Contains(error, "is not a table bucket in"),
        "a bucket that exists but does not answer is not called absent: " + error);
  Check(athena.Count("GetCatalogs") == 1, "Glue was asked once to tell the two apart");
}

FED_TEST(AttachCostsTwoCallsNoListDataCatalogs) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  AttachAthena(t);
  auto requests = t.http->Requests();
  Check(requests.size() == 2, "GetWorkGroup and ListDatabases, and nothing else");
  if (requests.size() == 2) {
    CheckEq(requests[0].Operation(), "GetWorkGroup", "workgroup first");
    CheckEq(requests[1].Operation(), "ListDatabases", "then the ListDatabases call");
  }
}

FED_TEST(NestedDefaultCatalogAttachesThoughUnlisted) {
  FedTestDB t;
  MockAthena athena(t);

  athena.catalogs = {"AwsDataCatalog"};
  AddRegionTargets(athena, "s3tablescatalog/mybucket", "");
  FastPolling(t);
  AttachAthena(t, "Catalog 's3tablescatalog/mybucket'");
  CheckEq(Joined(t.Rows("SELECT id || '|' || label FROM ath.tour.region_targets ORDER BY id")), kRegionRows,
          "a nested catalog's table reads through a plain two-part name");
  Check(!Contains(athena.LastQuery(), "s3tablescatalog"), "its fragment names no catalog: " + athena.LastQuery());
}

FED_TEST(GlueGetCatalogsEnumeratesUnderParent) {
  FedTestDB t;
  MockAthena athena(t);
  AddS3TablesGoodsBucket(athena);
  AddOrders(athena);
  FastPolling(t);
  AttachAthena(t, "S3Tables '*'");
  Check(athena.Count("GetCatalogs") == 1, "S3Tables '*' enumerates buckets with one GetCatalogs call");
  t.Query("ATTACH 'athena://us-east-1' AS every (TYPE athena, S3Tables 'all')");
  Check(athena.Count("GetCatalogs") == 2, "'all' is the same enumeration");
  auto bodies = athena.Bodies("GetCatalogs");
  Check(!bodies.empty() && Contains(bodies[0], "\"ParentCatalogId\":\"s3tablescatalog\""),
        "under the s3tablescatalog parent: " + (bodies.empty() ? string() : bodies[0]));

  auto gets = t.http->RequestsFor("GetCatalogs");
  Check(!gets.empty() && !gets[0].has_logger, "the Glue request is sent with the logger detached");
  Check(!gets.empty() && Contains(gets[0].Header("Authorization"), "AWS4-HMAC-SHA256"), "and it is SigV4-signed");
}

FED_TEST(GlueGetCatalogsPaginates) {
  FedTestDB t;
  MockAthena athena(t);
  athena.catalogs = {"AwsDataCatalog"};
  AddOrders(athena);
  athena.glue_catalogs["s3tablescatalog"] = {"a", "b", "c"};
  AddRegionTargets(athena, "s3tablescatalog/a", "s3tablescatalog/a");
  AddRegionTargets(athena, "s3tablescatalog/b", "s3tablescatalog/b");
  AddRegionTargets(athena, "s3tablescatalog/c", "s3tablescatalog/c");
  athena.page_size = 1;
  FastPolling(t);
  AttachAthena(t, "S3Tables '*'");
  Check(athena.Count("GetCatalogs") == 3, "GetCatalogs follows NextToken to the end");
}

FED_TEST(GlueEndpointGoesThroughTheAllowlist) {
  FedTestDB t;
  MockAthena athena(t);
  AddS3TablesGoodsBucket(athena);
  AddOrders(athena);
  FastPolling(t);

  t.Query("SET enable_logging = true");
  t.Query("SET logging_level = 'debug'");
  t.Query("SET athena_glue_endpoint = 'https://glue.evil.example.com'");
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS bad (TYPE athena, S3Tables '*')");
  Check(Contains(error, "is not allowed by") && Contains(error, "not an AWS glue endpoint"),
        "an off-allowlist Glue host is refused by the allowlist: " + error);
  Check(athena.Count("GetCatalogs") == 0, "nothing was sent to the refused endpoint");
  error = t.QueryError("ATTACH 'athena://us-east-1' AS badlist (TYPE athena, S3Tables 'nope')");
  Check(Contains(error, "could not read the databases of data catalog 's3tablescatalog/nope'") &&
            athena.Count("GetCatalogs") == 0,
        "a named list's refusal reads Glue through the same gate and keeps Athena's error for the bucket: " + error);
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_logs WHERE type = 'athena' AND message LIKE 'Athena S3 Tables: could "
                   "not list the table buckets%athena_glue_endpoint%'"),
          "1", "and a diagnostic names the Glue setting without logging the rejected endpoint");
  t.Query("SET athena_glue_endpoint = 'http://glue.us-east-1.amazonaws.com'");
  error = t.QueryError("ATTACH 'athena://us-east-1' AS bad2 (TYPE athena, S3Tables '*')");
  Check(Contains(error, "scheme must be https"), "a non-https Glue endpoint is refused: " + error);
  Check(athena.Count("GetCatalogs") == 0, "still nothing sent");
  t.Query("RESET athena_glue_endpoint");
  AttachAthena(t, "S3Tables '*'");
  Check(athena.Count("GetCatalogs") == 1, "the default glue.<region>.amazonaws.com endpoint is allowed");
}

FED_TEST(CompoundSchemaThreePartFragmentAndRows) {
  FedTestDB t;
  MockAthena athena(t);
  AddS3TablesGoodsBucket(athena);
  AddOrders(athena);
  FastPolling(t);
  AttachAthena(t, "S3Tables '*'");
  auto schemas = t.Rows("SELECT schema_name FROM duckdb_schemas() WHERE database_name = 'ath' ORDER BY 1");
  Check(Contains(Joined(schemas), "s3tablescatalog/goods.tour"),
        "a bucket's namespace is a compound schema: " + Joined(schemas));
  Check(Contains(Joined(schemas), "sales"), "and the default catalog keeps its plain schema: " + Joined(schemas));
  CheckEq(
      Joined(t.Rows("SELECT id || '|' || label FROM ath.\"s3tablescatalog/goods.tour\".region_targets ORDER BY id")),
      kRegionRows, "the nested table reads end to end");
  auto sql = athena.LastQuery();
  Check(Contains(sql, "\"s3tablescatalog/goods\".tour.region_targets"), "the fragment is a three-part name: " + sql);
  Check(!Contains(sql, "\"s3tablescatalog/goods.tour\""), "and the compound schema name is gone from it: " + sql);
  CheckEq(LastExecutionCatalog(athena), duckdb::FEDERATION_ATHENA_DEFAULT_CATALOG,
          "every submission carries the default catalog as its context");
}

FED_TEST(DefaultCatalogStillPlainWithS3Tables) {
  FedTestDB t;
  MockAthena athena(t);
  AddS3TablesGoodsBucket(athena);
  AddOrders(athena);
  FastPolling(t);
  AttachAthena(t, "S3Tables '*'");
  CheckEq(Joined(t.Rows("SELECT id FROM ath.sales.orders ORDER BY id")), "1;2;3", "the default catalog still answers");
  Check(Contains(athena.LastQuery(), "sales.orders") && !Contains(athena.LastQuery(), "s3tablescatalog"),
        "a default-catalog table is byte for byte the two-part name it was: " + athena.LastQuery());
}

FED_TEST(S3TablesRefusalLogsDoNotExposeRejectedEndpointSecrets) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  t.Query("SET enable_logging = true");
  t.Query("SET logging_level = 'debug'");
  for (const char *endpoint : {
           "https://user:glue-secret-marker@glue.us-east-1.amazonaws.com",
           "https://glue.us-east-1.amazonaws.com?X-Amz-Security-Token=glue-secret-marker",
           "https://glue.us-east-1.amazonaws.com#glue-secret-marker",
           "https://glue.us-east-1.amazonaws.com/glue-secret-marker",
           "glue-secret-marker",
       }) {
    t.Query("SET athena_glue_endpoint = '" + string(endpoint) + "'");
    for (const char *options : {"S3Tables 'nope'", "Catalog 'nope', S3Tables '*'"}) {
      const auto error = t.QueryError("ATTACH 'athena://us-east-1' AS bad (TYPE athena, " + string(options) + ")");
      Check(Contains(error, "could not read the databases of data catalog"),
            "the original Athena ListDatabases failure remains the ATTACH error");
      Check(!Contains(error, "glue-secret-marker"), "the rejected Glue endpoint is absent from the ATTACH error");
    }
  }
  Check(athena.Count("GetCatalogs") == 0, "no request reaches a rejected Glue endpoint");
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_logs WHERE type = 'athena' AND message LIKE 'Athena S3 Tables: could "
                   "not list the table buckets%'"),
          "10", "both refusal paths still record a diagnostic for every rejected endpoint");
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_logs WHERE type = 'athena' AND message LIKE '%glue-secret-marker%'"),
          "0", "userinfo, query, fragment, path and malformed endpoint secrets never enter the logs");
}

FED_TEST(DefaultCatalogDedupedAgainstS3Tables) {
  FedTestDB t;
  MockAthena athena(t);
  athena.catalogs = {"AwsDataCatalog"};
  AddRegionTargets(athena, "s3tablescatalog/mybucket", "");
  AddRegionTargets(athena, "s3tablescatalog/other", "s3tablescatalog/other", "ns");
  athena.glue_catalogs["s3tablescatalog"] = {"mybucket", "other"};
  FastPolling(t);
  AttachAthena(t, "Catalog 's3tablescatalog/mybucket', S3Tables '*'");
  auto schemas = Joined(t.Rows("SELECT schema_name FROM duckdb_schemas() WHERE database_name = 'ath' ORDER BY 1"));
  Check(Contains(schemas, "tour") && !Contains(schemas, "s3tablescatalog/mybucket.tour"),
        "the shared bucket is the default's plain schema, not also a compound one: " + schemas);
  Check(Contains(schemas, "s3tablescatalog/other.ns"), "a different bucket is compound: " + schemas);
  const auto glue_calls = athena.Count("GetCatalogs");
  t.Query("ATTACH 'athena://us-east-1' AS lst (TYPE athena, Catalog 's3tablescatalog/mybucket', S3Tables 'mybucket')");
  schemas = Joined(t.Rows("SELECT schema_name FROM duckdb_schemas() WHERE database_name = 'lst' ORDER BY 1"));
  Check(Contains(schemas, "tour") && !Contains(schemas, "s3tablescatalog/mybucket.tour") &&
            athena.Count("GetCatalogs") == glue_calls,
        "a list naming the default's own bucket adds nothing and asks Glue nothing: " + schemas);
  t.Query("ATTACH 'athena://us-east-1' AS alt (TYPE athena, Catalog 's3tablescatalog/mybucket', S3Tables 'MYBUCKET')");
  schemas = Joined(t.Rows("SELECT schema_name FROM duckdb_schemas() WHERE database_name = 'alt' ORDER BY 1"));
  Check(Contains(schemas, "tour") && !Contains(schemas, "s3tablescatalog") && athena.Count("GetCatalogs") == glue_calls,
        "any spelling of the default's own bucket is the default, already registered, never checked with Athena: " +
            schemas);
}

FED_TEST(AmbiguousDotRefusedAtAttach) {
  FedTestDB t;
  MockAthena athena(t);
  athena.catalogs = {"AwsDataCatalog"};
  AddOrders(athena);
  athena.glue_catalogs["s3tablescatalog"] = {"goods"};
  athena.databases["s3tablescatalog/goods"]["has.dot"];
  FastPolling(t);
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, S3Tables 'goods')");
  Check(Contains(error, "has a dot in its name"), "a dotted database name is refused: " + error);
}

FED_TEST(S3TablesListSelectsNamedBuckets) {
  FedTestDB t;
  MockAthena athena(t);
  athena.catalogs = {"AwsDataCatalog"};
  AddOrders(athena);
  athena.glue_catalogs["s3tablescatalog"] = {"goods", "widgets"};
  AddRegionTargets(athena, "s3tablescatalog/goods", "s3tablescatalog/goods");
  AddRegionTargets(athena, "s3tablescatalog/widgets", "s3tablescatalog/widgets");
  FastPolling(t);
  AttachAthena(t, "S3Tables 'goods'");
  auto schemas = Joined(t.Rows("SELECT schema_name FROM duckdb_schemas() WHERE database_name = 'ath' ORDER BY 1"));
  Check(Contains(schemas, "s3tablescatalog/goods.tour") && !Contains(schemas, "s3tablescatalog/widgets.tour"),
        "a list exposes only the named bucket: " + schemas);
  Check(athena.Count("GetCatalogs") == 0, "and a list that resolves never reaches Glue");
}

FED_TEST(S3TablesListUsesTheTypedSpelling) {
  FedTestDB t;
  MockAthena athena(t);
  AddS3TablesGoodsBucket(athena);
  AddOrders(athena);
  FastPolling(t);
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, S3Tables 'GOODS')");
  Check(Contains(error, "'GOODS', which is not a table bucket") && Contains(error, "exist are goods"),
        "a wrong-case bucket name is refused and the available spelling is reported: " + error);
  Check(Contains(Joined(athena.Bodies("ListDatabases")), "\"CatalogName\":\"s3tablescatalog/GOODS\""),
        "the ListDatabases call asked Athena for the spelling the caller typed, not Glue's own spelling");
  for (const char *both : {"'goods,GOODS'", "'GOODS,goods'"}) {
    error = t.QueryError("ATTACH 'athena://us-east-1' AS ath2 (TYPE athena, S3Tables " + string(both) + ")");
    Check(Contains(error, "'GOODS', which is not a table bucket"),
          "a list carrying both spellings is refused whatever the order, naming the wrong one: " + error);
  }
}

FED_TEST(S3TablesListAttachesWithoutGetCatalogs) {
  FedTestDB t;
  MockAthena athena(t);
  athena.catalogs = {"AwsDataCatalog"};
  AddOrders(athena);
  DenyGetCatalogs(athena);
  AddRegionTargets(athena, "s3tablescatalog/goods", "s3tablescatalog/goods");
  AddRegionTargets(athena, "s3tablescatalog/widgets", "s3tablescatalog/widgets");
  FastPolling(t);
  AttachAthena(t, "S3Tables 'goods'");
  Check(athena.Count("GetCatalogs") == 0,
        "a named list asks Glue nothing, so a role without glue:GetCatalogs attaches");
  CheckEq(
      Joined(t.Rows("SELECT id || '|' || label FROM ath.\"s3tablescatalog/goods.tour\".region_targets ORDER BY id")),
      kRegionRows, "and the named bucket's table reads end to end");
  t.Query("ATTACH OR REPLACE 'athena://us-east-1' AS ath (TYPE athena, S3Tables 'widgets')");
  auto schemas = Joined(t.Rows("SELECT schema_name FROM duckdb_schemas() WHERE database_name = 'ath' ORDER BY 1"));
  Check(Contains(schemas, "s3tablescatalog/widgets.tour") && !Contains(schemas, "s3tablescatalog/goods.tour"),
        "ATTACH OR REPLACE rediscovers with the new list: " + schemas);
  Check(athena.Count("GetCatalogs") == 0, "still without Glue");
}

FED_TEST(S3TablesStarRefusedByNameWhenGlueDenied) {
  FedTestDB t;
  MockAthena athena(t);
  athena.catalogs = {"AwsDataCatalog"};
  AddOrders(athena);
  DenyGetCatalogs(athena);
  FastPolling(t);
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, S3Tables '*')");
  Check(Contains(error, "glue:GetCatalogs") && Contains(error, "AccessDeniedException"),
        "'*' is the enumeration, so a denied GetCatalogs is refused naming the call: " + error);
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_databases() WHERE database_name = 'ath'"), "0",
          "and nothing was attached");
}

FED_TEST(S3TablesStarUnreadableBucketGetsTheListDatabasesWords) {
  FedTestDB t;
  MockAthena athena(t);
  athena.catalogs = {"AwsDataCatalog"};
  AddOrders(athena);
  athena.glue_catalogs["s3tablescatalog"] = {"goods"};
  FastPolling(t);
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, S3Tables '*')");
  Check(Contains(error, "could not read the databases of data catalog 's3tablescatalog/goods'") &&
            Contains(error, "S3Tables '*'"),
        "under '*' a listed bucket that does not answer still refuses the ATTACH with Athena's error: " + error);
  Check(athena.Count("GetCatalogs") == 1, "the enumeration is not repeated for that refusal");
}

FED_TEST(ScanFallbackSplitsThreePart) {
  FedTestDB t;
  MockAthena athena(t);
  athena.catalogs = {"AwsDataCatalog"};
  AddOrders(athena);
  athena.workgroups["primary"].managed_results = false;
  athena.workgroups["primary"].output_location = "s3://results-bucket/prefix/";
  athena.glue_catalogs["s3tablescatalog"] = {"goods"};
  AddRegionTargets(athena, "s3tablescatalog/goods", "s3tablescatalog/goods");
  FastPolling(t);
  AttachAthena(t, "S3Tables '*'");
  NoPushdown(t);
  CheckEq(t.Scalar("SELECT count(*) FROM ath.\"s3tablescatalog/goods.tour\".region_targets WHERE id = 1"), "1",
          "the whole-table scan answers");
  auto sql = athena.LastQuery();
  Check(Contains(sql, "\"s3tablescatalog/goods\".tour.region_targets"),
        "the scan fallback names it in three parts too: " + sql);
  Check(Contains(sql, "WHERE (id = CAST(1 AS BIGINT))"), "the scan fallback carries the plan's conjunct: " + sql);
}

FED_TEST(DottedPlainDatabaseOptionUsesLiteralNameOnBothRoutes) {
  for (const bool csv : {false, true}) {
    for (const string database : {"a.b", "a.b.c", "a\".b"}) {
      FedTestDB t;
      MockAthena athena(t);
      if (csv) {
        WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, false);
      }
      athena.AddTable(database, MockTable{"orders", {{"id", "bigint"}}}, "SELECT 7::BIGINT AS id");
      FastPolling(t);
      AttachAthena(t, "Database '" + duckdb::StringUtil::Upper(database) + "'");
      CheckEq(t.Scalar("SELECT id FROM ath.orders"), "7", "the selected dotted database supplies the default schema");
      CheckEq(t.Scalar("SELECT id FROM athena_query('ath', 'SELECT * FROM orders')"), "7",
              "an unqualified query resolves through the literal dotted database");
      const auto bodies = athena.Bodies("StartQueryExecution");
      Check(!bodies.empty(), "the query was submitted");
      for (const auto &body : bodies) {
        CheckEq(MockAthena::NestedField(body, "QueryExecutionContext", "Catalog"), "AwsDataCatalog",
                "the selected catalog is unchanged");
        CheckEq(MockAthena::NestedField(body, "QueryExecutionContext", "Database"), database,
                "the complete database name uses the service spelling");
      }
      Check(csv ? !athena.S3Gets().empty() : !athena.StreamGets().empty(), "the expected result route was used");
    }
  }
}

FED_TEST(LiteralAndCompoundDatabaseNamesDoNotShareCachedSchemas) {
  FedTestDB t;
  MockAthena athena(t);
  const string database = "s3tablescatalog/goods.tour";
  athena.AddTable(database, MockTable{"orders", {{"id", "bigint"}}}, "SELECT 7::BIGINT AS id");
  FastPolling(t);
  AttachAthena(t, "Database '" + database + "'");
  const string query = "SELECT * FROM orders";
  CheckEq(t.Scalar("SELECT id FROM athena_query('ath', '" + query + "')"), "7",
          "the literal database returns a number");
  athena.databases["AwsDataCatalog"].erase(database);
  athena.glue_catalogs["s3tablescatalog"] = {"goods"};
  athena.AddTable("tour", MockTable{"orders", {{"id", "string"}}}, "SELECT 'compound' AS id", "s3tablescatalog/goods",
                  "s3tablescatalog/goods");
  t.Query("ATTACH 'athena://us-east-1' AS compound (TYPE athena, S3Tables 'goods', Database '" + database + "')");
  CheckEq(t.Scalar("SELECT id FROM athena_query('compound', '" + query + "')"), "compound",
          "the same option text resolves a distinct catalog and database, with its own result schema");
  const auto bodies = athena.Bodies("StartQueryExecution");
  Check(bodies.size() == 2, "each context submitted its own execution");
  for (size_t i = 0; i < bodies.size(); i++) {
    const bool compound = i >= 1;
    CheckEq(
        MockAthena::NestedField(bodies[i], "QueryExecutionContext", "Catalog"),
        compound ? "s3tablescatalog/goods" : "AwsDataCatalog",
        compound ? "the compound name uses its recorded catalog" : "the literal name remains in the default catalog");
    CheckEq(
        MockAthena::NestedField(bodies[i], "QueryExecutionContext", "Database"), compound ? "tour" : database,
        compound ? "the compound name uses its recorded database" : "the literal database retains its complete name");
  }
}

FED_TEST(CompoundDatabaseOnTheCsvRouteQualifiesTheDefaultCatalogScan) {
  FedTestDB t;
  MockAthena athena(t);
  athena.catalogs = {"AwsDataCatalog"};
  AddRegionTargets(athena, "AwsDataCatalog", "AwsDataCatalog", "home");
  WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, false);
  athena.glue_catalogs["s3tablescatalog"] = {"goods"};
  AddRegionTargets(athena, "s3tablescatalog/goods", "s3tablescatalog/goods");
  FastPolling(t);
  t.Query("CALL enable_logging('athena')");
  AttachAthena(t, "S3Tables '*', Database 's3tablescatalog/goods.tour'");
  NoPushdown(t);
  CheckEq(t.Scalar("SELECT count(*) FROM ath.home.region_targets WHERE id = 1"), "1",
          "a default-catalog table reads through the CSV route's own scan under the compound context");
  auto sql = athena.LastQuery();
  Check(Contains(sql, "AwsDataCatalog.home.region_targets") && Contains(sql, "WHERE (id = CAST(1 AS BIGINT))"),
        "the scan fallback names it in three parts and carries the plan's conjunct: " + sql);
  CheckEq(t.Scalar("SELECT count(*) FROM ath.region_targets WHERE id = 2"), "1", "and the compound default reads");
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_logs WHERE message LIKE 'Athena query: table scan as csv to %"
                   "[s3tablescatalog/goods.tour], % SQL bytes'"),
          "2", "both scans logged the catalog and database they were submitted under");
}

FED_TEST(CompoundDatabaseOptionResolvesAndRefuses) {
  FedTestDB t;
  MockAthena athena(t);
  athena.catalogs = {"AwsDataCatalog"};
  AddRegionTargets(athena, "AwsDataCatalog", "AwsDataCatalog", "home");
  athena.glue_catalogs["s3tablescatalog"] = {"goods"};
  AddRegionTargets(athena, "s3tablescatalog/goods", "s3tablescatalog/goods");
  MockTable plain;
  plain.name = "signposts";
  plain.columns = {{"id", "bigint"}, {"label", "string"}};
  athena.AddTable("tour", plain, "SELECT 9::BIGINT AS id, 'west' AS label", "s3tablescatalog/goods",
                  "s3tablescatalog/goods");
  FastPolling(t);
  t.Query("ATTACH 'athena://us-east-1' AS ath (TYPE athena, S3Tables '*', Database 's3tablescatalog/goods.tour')");
  Check(!t.Rows("DESCRIBE SELECT * FROM ath.signposts").empty() && athena.Bodies("StartQueryExecution").empty(),
        "DESCRIBE of an unmarked compound-path table answers from the catalog without a query");
  CheckEq(t.Scalar("SELECT count(*) FROM ath.region_targets"), "3",
          "a bare name resolves through the compound default");
  Check(Contains(athena.LastQuery(), "\"s3tablescatalog/goods\".tour.region_targets"),
        "and it travels as a three-part name: " + athena.LastQuery());
  auto bodies = athena.Bodies("StartQueryExecution");
  Check(!bodies.empty() &&
            MockAthena::NestedField(bodies.back(), "QueryExecutionContext", "Catalog") == "s3tablescatalog/goods" &&
            MockAthena::NestedField(bodies.back(), "QueryExecutionContext", "Database") == "tour",
        "a compound Database rides as that catalog and that database: " + (bodies.empty() ? string() : bodies.back()));
  CheckEq(t.Scalar("SELECT count(*) FROM athena_query('ath', 'SELECT * FROM region_targets')"), "3",
          "an unqualified athena_query name resolves in the compound database");
  CheckEq(t.Scalar("SELECT count(*) FROM ath.home.region_targets WHERE id > 0"), "3",
          "a default-catalog table still reads under the compound context");
  Check(Contains(athena.LastQuery(), "AwsDataCatalog.home.region_targets"),
        "as a three-part name, because a two-part one would resolve in the compound's catalog: " + athena.LastQuery());
  CheckEq(Joined(t.Rows("SELECT id FROM ath.home.region_targets ORDER BY id")), "1;2;3", "the whole-table read too");
  Check(Contains(athena.LastQuery(), "AwsDataCatalog.home.region_targets"),
        "with the same three-part name: " + athena.LastQuery());
  const auto before_describe = athena.Bodies("StartQueryExecution").size();
  Check(!t.Rows("DESCRIBE SELECT * FROM ath.home.region_targets").empty(), "DESCRIBE binds");
  Check(athena.Bodies("StartQueryExecution").size() == before_describe,
        "DESCRIBE of the Iceberg default-catalog table binds from the schema this connection already read: " +
            athena.LastQuery());
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS bad (TYPE athena, Database 's3tablescatalog/goods.tour')");
  Check(Contains(error, "is not a database of data catalog"),
        "a compound Database with no S3Tables is refused: " + error);
}

FED_TEST(TwoAttachesDifferingInCompoundDatabaseDoNotShareExecutions) {
  FedTestDB t;
  MockAthena athena(t);
  athena.catalogs = {"AwsDataCatalog"};
  AddOrders(athena);
  athena.glue_catalogs["s3tablescatalog"] = {"a", "b"};
  MockTable rt;
  rt.name = "region_targets";
  rt.columns = {{"id", "bigint"}, {"label", "string"}};
  athena.AddTable("tour", rt, "SELECT 1::BIGINT AS id, 'from-a' AS label", "s3tablescatalog/a", "s3tablescatalog/a");
  athena.AddTable("tour", rt, "SELECT 1::BIGINT AS id, 'from-b' AS label", "s3tablescatalog/b", "s3tablescatalog/b");
  FastPolling(t);
  t.Query("ATTACH 'athena://us-east-1' AS a (TYPE athena, S3Tables 'a', Database 's3tablescatalog/a.tour')");
  t.Query("ATTACH 'athena://us-east-1' AS b (TYPE athena, S3Tables 'b', Database 's3tablescatalog/b.tour')");
  CheckEq(t.Scalar("SELECT label FROM athena_query('a', 'SELECT * FROM region_targets')"), "from-a",
          "the first ATTACH reads its compound database");
  CheckEq(t.Scalar("SELECT label FROM athena_query('b', 'SELECT * FROM region_targets')"), "from-b",
          "the same text on the second ATTACH reads its own, not the first one's cached execution");
  auto bodies = athena.Bodies("StartQueryExecution");
  Check(bodies.size() == 2, "an execution per ATTACH");
  for (size_t i = 0; i < bodies.size(); i++) {
    CheckEq(MockAthena::NestedField(bodies[i], "QueryExecutionContext", "Catalog"),
            i < 1 ? "s3tablescatalog/a" : "s3tablescatalog/b", "each submission runs under its own ATTACH's catalog");
    CheckEq(MockAthena::NestedField(bodies[i], "QueryExecutionContext", "Database"), "tour", "and its database");
  }
}

FED_TEST(CompoundDatabaseRawTwoPartNamesResolveInTheCompoundsCatalog) {
  FedTestDB t;
  MockAthena athena(t);
  athena.catalogs = {"AwsDataCatalog"};
  AddRegionTargets(athena, "AwsDataCatalog", "AwsDataCatalog", "home");
  athena.glue_catalogs["s3tablescatalog"] = {"goods"};
  AddRegionTargets(athena, "s3tablescatalog/goods", "s3tablescatalog/goods");
  MockTable same_name;
  same_name.name = "region_targets";
  same_name.columns = {{"id", "bigint"}, {"label", "string"}};
  athena.AddTable("home", same_name, "SELECT 9::BIGINT AS id, 'compound' AS label", "s3tablescatalog/goods",
                  "s3tablescatalog/goods");
  FastPolling(t);
  t.Query("ATTACH 'athena://us-east-1' AS ath (TYPE athena, S3Tables '*', Database 's3tablescatalog/goods.tour')");
  CheckEq(
      t.Scalar("SELECT label FROM athena_query('ath', 'SELECT * FROM home.region_targets')"), "compound",
      "a raw two-part name is not rewritten: it resolves in the compound's catalog, whose same-named table answers");
  CheckEq(athena.LastQuery(), "SELECT * FROM home.region_targets", "the text went on the wire as written");
  auto error = t.QueryError("SELECT * FROM athena_query('ath', 'SELECT * FROM nowhere.region_targets')");
  Check(!error.empty() && athena.LastQuery() == "SELECT * FROM nowhere.region_targets",
        "a raw two-part name the compound's catalog lacks fails as the statement runs at bind, retaining the original "
        "name: " +
            error);
  CheckEq(t.Scalar("SELECT count(*) FROM ath.home.region_targets"), "3",
          "the default catalog's own table still reads under the same ATTACH");
  Check(Contains(athena.LastQuery(), "AwsDataCatalog.home.region_targets"),
        "as a three-part name: " + athena.LastQuery());
}

FED_TEST(CompoundDatabaseQualifiesTimeTravelAndViewReads) {
  FedTestDB t;
  MockAthena athena(t);
  athena.catalogs = {"AwsDataCatalog"};
  AddRegionTargets(athena, "AwsDataCatalog", "AwsDataCatalog", "home");
  MockTable shipped;
  shipped.name = "shipped";
  shipped.columns = {{"id", "bigint"}, {"label", "string"}};
  shipped.table_type = "VIRTUAL_VIEW";
  const string view_sql = "SELECT id, label FROM AwsDataCatalog.home.region_targets WHERE id >= 2";
  athena.AddView("home", shipped, view_sql);
  athena.Gen("CREATE OR REPLACE VIEW AwsDataCatalog.home.shipped AS " + view_sql);
  athena.glue_catalogs["s3tablescatalog"] = {"goods"};
  AddRegionTargets(athena, "s3tablescatalog/goods", "s3tablescatalog/goods");
  FastPolling(t);
  t.Query("ATTACH 'athena://us-east-1' AS ath (TYPE athena, S3Tables '*', Database 's3tablescatalog/goods.tour')");
  CheckEq(t.Scalar("SELECT count(*) FROM ath.home.shipped"), "2",
          "a default-catalog view reads under the compound context");
  Check(Contains(athena.LastQuery(), "AwsDataCatalog.home.shipped"),
        "the view read names it in three parts: " + athena.LastQuery());
  t.QueryError("SELECT * FROM ath.home.region_targets AT (VERSION => 5)");
  Check(Contains(athena.LastQuery(), "AwsDataCatalog.home.region_targets AT (VERSION => 5)"),
        "a time-travel read of a default-catalog table goes three-part under the compound context: " +
            athena.LastQuery());
}

FED_TEST(ListDatabasesFailureWithS3TablesNamesBuckets) {
  FedTestDB t;
  MockAthena athena(t);
  athena.catalogs = {"AwsDataCatalog"};
  athena.glue_catalogs["s3tablescatalog"] = {"goods"};
  AddRegionTargets(athena, "s3tablescatalog/goods", "s3tablescatalog/goods");
  FastPolling(t);
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, Catalog 'nope', S3Tables '*')");
  Check(Contains(error, "could not read the databases of data catalog 'nope'"),
        "the bad default catalog is named: " + error);
  Check(Contains(error, "s3tablescatalog/goods"), "and the S3 Tables catalogs are named from Glue: " + error);
  Check(athena.Count("GetCatalogs") >= 1, "Glue was consulted because S3Tables was named");
  DenyGetCatalogs(athena);
  error = t.QueryError("ATTACH 'athena://us-east-1' AS ath2 (TYPE athena, Catalog 'nope', S3Tables '*')");
  Check(Contains(error, "could not read the databases of data catalog 'nope'") && !Contains(error, "glue:GetCatalogs"),
        "with Glue denied the refusal still names the bad default catalog and not the Glue call: " + error);
}

FED_TEST(CompoundSchemaCollisionRefused) {
  FedTestDB t;
  MockAthena athena(t);
  athena.catalogs = {"AwsDataCatalog"};
  athena.databases["AwsDataCatalog"]["s3tablescatalog/goods.tour"];
  athena.glue_catalogs["s3tablescatalog"] = {"goods"};
  athena.databases["s3tablescatalog/goods"]["tour"];
  FastPolling(t);
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, S3Tables '*')");
  Check(Contains(error, "which the default catalog already has"),
        "a compound schema colliding with a plain one is refused: " + error);
}

FED_TEST(DotInBucketNameRefused) {
  FedTestDB t;
  MockAthena athena(t);
  athena.catalogs = {"AwsDataCatalog"};
  athena.glue_catalogs["s3tablescatalog"] = {"has.dot"};
  athena.databases["s3tablescatalog/has.dot"]["ns"];
  FastPolling(t);
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, S3Tables '*')");
  Check(Contains(error, "has a dot in its name"), "a dotted bucket (catalog) name is refused: " + error);
}

FED_TEST(QueryExecutionContextCarriesNestedDefault) {
  FedTestDB t;
  MockAthena athena(t);
  athena.catalogs = {"AwsDataCatalog"};
  AddRegionTargets(athena, "s3tablescatalog/mybucket", "");
  FastPolling(t);
  AttachAthena(t, "Catalog 's3tablescatalog/mybucket'");
  t.Query("SELECT * FROM ath.tour.region_targets");
  auto bodies = athena.Bodies("StartQueryExecution");
  Check(!bodies.empty() &&
            MockAthena::NestedField(bodies.back(), "QueryExecutionContext", "Catalog") == "s3tablescatalog/mybucket",
        "the submission's context catalog is the nested default, not AwsDataCatalog");
}

FED_TEST(S3TablesListDedupAndDoubleBucket) {
  FedTestDB t;
  MockAthena athena(t);
  athena.catalogs = {"AwsDataCatalog"};
  athena.glue_catalogs["s3tablescatalog"] = {"goods"};
  AddRegionTargets(athena, "s3tablescatalog/goods", "s3tablescatalog/goods");
  FastPolling(t);
  AttachAthena(t, "S3Tables 'goods,goods'");
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_schemas() WHERE database_name = 'ath' AND schema_name = "
                   "'s3tablescatalog/goods.tour'"),
          "1", "a bucket named twice is registered once");
}

FED_TEST(TwoAttachesDifferentCatalogsReadTheirOwnRows) {
  FedTestDB t;
  MockAthena athena(t);
  athena.catalogs = {"AwsDataCatalog"};
  MockTable rt;
  rt.name = "region_targets";
  rt.columns = {{"id", "bigint"}, {"label", "string"}};

  athena.AddTable("tour", rt, "SELECT 1::BIGINT AS id, 'from-a' AS label", "cat_a", "cat_a");
  athena.AddTable("tour", rt, "SELECT 1::BIGINT AS id, 'from-b' AS label", "cat_b", "cat_b");
  FastPolling(t);
  t.Query("ATTACH 'athena://us-east-1' AS a (TYPE athena, Catalog 'cat_a')");
  t.Query("ATTACH 'athena://us-east-1' AS b (TYPE athena, Catalog 'cat_b')");
  CheckEq(t.Scalar("SELECT label FROM a.tour.region_targets"), "from-a", "attach a reads catalog cat_a");
  CheckEq(t.Scalar("SELECT label FROM b.tour.region_targets"), "from-b",
          "attach b reads catalog cat_b, not a's rows through a shared cache key");
}

FED_TEST(S3TablesBareFlagRefused) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, S3Tables true)");
  Check(Contains(error,
                 "S3Tables is set to the boolean 'true' and is not a flag. Spell it 'none', '*' or 'all', or a "
                 "comma-separated list of table bucket names."),
        "S3Tables given as a bare/boolean flag is refused: " + error);
  Check(athena.Count("GetCatalogs") == 0, "the refusal reached no Glue call");
}

FED_TEST(S3TablesSignsGlueWithTheNamedSecret) {
  FedTestDB t;
  MockAthena athena(t);
  AddS3TablesGoodsBucket(athena);
  AddOrders(athena);
  FastPolling(t);
  t.Query("CREATE SECRET glue_sec (TYPE aws, KEY_ID 'KEYGLUE', SECRET 'secret_glue')");
  AttachAthena(t, "Secret 'glue_sec', S3Tables '*'");
  auto gets = t.http->RequestsFor("GetCatalogs");
  Check(!gets.empty() && Contains(gets[0].Header("Authorization"), "KEYGLUE"),
        "the Glue GetCatalogs call is signed with the ATTACH's named secret");
}

FED_TEST(S3TablesBucketWhoseDatabasesCannotBeListedRefusesTheAttach) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  athena.glue_catalogs["s3tablescatalog"] = {"goods"};
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, S3Tables '*')");
  Check(Contains(error,
                 "could not read the databases of data catalog \'s3tablescatalog/goods\', named by S3Tables \'*\'") &&
            Contains(error, "Cannot find catalog s3tablescatalog/goods"),
        "a bucket Glue lists but Athena cannot read is refused with Athena's error for it: " + error);
  Check(athena.Count("ListDatabases") == 2, "the default catalog and then the bucket were checked with ListDatabases");
}

FED_TEST(S3TablesListingSignsWithTheCatalogsSecret) {
  FedTestDB t;
  MockAthena athena(t);
  athena.catalogs = {"AwsDataCatalog"};
  AddOrders(athena);
  athena.glue_catalogs["s3tablescatalog"] = {"goods"};
  AddRegionTargets(athena, "s3tablescatalog/goods", "s3tablescatalog/goods");
  FastPolling(t);
  t.Query("CREATE SECRET cat_p (TYPE aws, KEY_ID 'KEYPPP', SECRET 'secret_p')");
  AttachAthena(t, "Secret 'cat_p', S3Tables '*'");
  auto gets = t.http->RequestsFor("GetCatalogs");
  Check(gets.size() == 1, "one Glue listing");
  CheckEq(CredentialOf(gets[0]), "KEYPPP", "the Glue bucket listing signs with the catalog's secret, as Athena does");
  for (auto &request : t.http->Requests()) {
    CheckEq(CredentialOf(request), "KEYPPP", "every request of a Secret catalog signs with that secret");
  }
}
