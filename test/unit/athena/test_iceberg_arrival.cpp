// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <set>

#include "mock_athena.hpp"
#include "settings/settings.hpp"

using namespace fedtest;
using std::string;

namespace {

const string MIRROR_TIME = "12:34:56.789";
const string MIRROR_UUID = "6ba7b810-9dad-11d1-80b4-00c04fd430c8";
const string MIRROR_INSTANT = "2024-01-02 03:04:05";
const string MIRROR_FILL = "SELECT 1 AS id, TIME '" + MIRROR_TIME + "' AS tm, '" + MIRROR_UUID +
                           "'::UUID AS u, TIMESTAMP '" + MIRROR_INSTANT + "' AS ts";
const duckdb::vector<MockColumn> MIRROR_COLUMNS = {
    {"id", "int"}, {"tm", "string"}, {"u", "string"}, {"ts", "timestamp"}};
const char GLUE_DECLARED[] = "id:INTEGER;tm:VARCHAR;u:VARCHAR;ts:TIMESTAMP";
const char ENGINE_DECLARED[] = "id:INTEGER;tm:TIME;u:UUID;ts:TIMESTAMP";
const char ENGINE_DESCRIBED[] = "id|INTEGER;tm|TIME;u|UUID;ts|TIMESTAMP";
const char READ_TYPED[] = "SELECT tm, typeof(tm), u, typeof(u) FROM ath.ice.lifecycle";
const string TYPED_ROW = MIRROR_TIME + "|TIME|" + MIRROR_UUID + "|UUID";
const char READ_PUSHED[] = "SELECT id, tm, u, ts FROM ath.ice.lifecycle WHERE id = 1";
const string PUSHED_ROW =
    "1|" + MIRROR_TIME + "|" + MIRROR_UUID + "|" + MIRROR_INSTANT + "|INTEGER;TIME;UUID;TIMESTAMP";

const char ICEBERG_PARAMETERS[] = "{\"table_type\":\"iceberg\"}";

struct MirroredTable {
  explicit MirroredTable(bool customer_bucket = false, bool lossless = true,
                         duckdb::vector<MockColumn> columns = MIRROR_COLUMNS, const string &fill = MIRROR_FILL,
                         const string &parameters = ICEBERG_PARAMETERS)
      : athena(t) {
    WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, !customer_bucket);
    if (lossless) {
      athena.Gen("SET arrow_lossless_conversion = true");
    }
    MockTable table;
    table.name = "lifecycle";
    table.columns = std::move(columns);
    table.parameters_json = parameters;
    athena.AddTable("ice", table, fill);
    FastPolling(t);
    AttachAthena(t);
  }
  string Declared() { return DeclaredColumns(t, "lifecycle"); }
  FedTestDB t;
  MockAthena athena;
};

string RowsAndTypes(FedTestDB &t, const string &sql) { return Joined(t.Rows(sql)) + "|" + LocalTypes(t, sql); }

string PushedRead(FedTestDB &t) { return RowsAndTypes(t, READ_PUSHED); }

string DropTimeTravel(const string &query) { return duckdb::StringUtil::Replace(query, " AT (VERSION => 1)", ""); }

void AddLateTable(MockAthena &athena) {
  MockTable late;
  late.name = "t2";
  late.columns = {{"k", "int"}};
  athena.AddTable("late", late, "SELECT 1 AS k");
}

void RelistColumns(MockAthena &athena, const duckdb::vector<MockColumn> &columns) {
  for (auto &table : athena.databases["AwsDataCatalog"]["ice"]) {
    if (table.name == "lifecycle") {
      table.columns = columns;
    }
  }
}

void RecreateBehindTheListing(MockAthena &athena, const duckdb::vector<MockColumn> &columns, const string &fill) {
  athena.Gen("CREATE OR REPLACE TABLE ice.lifecycle AS " + fill);
  RelistColumns(athena, columns);
}

const duckdb::vector<MockColumn> STRING_MIRROR_COLUMNS = {{"id", "int"}, {"s", "string"}};
const duckdb::vector<MockColumn> STRUCT_MIRROR_COLUMNS = {{"id", "int"}, {"s", "struct<u:string>"}};
const string STRUCT_FILL = "SELECT 1 AS id, {'u': '" + MIRROR_UUID + "'::UUID} AS s";
const string STRUCT_ROW_AS_TEXT = "{'u': " + MIRROR_UUID + "}|VARCHAR";
const string STRUCT_ROW_TYPED = "{'u': " + MIRROR_UUID + "}|STRUCT(u UUID)";

const duckdb::vector<MockColumn> TIME_MIRROR_COLUMNS = {{"id", "int"}, {"tm", "string"}};
const string TIME_MIRROR_FILL = "SELECT 1 AS id, TIME '" + MIRROR_TIME + "' AS tm";
const char DESCRIBE_LIFECYCLE[] = "SELECT column_name || '|' || column_type FROM (DESCRIBE ath.ice.lifecycle)";

const duckdb::vector<MockColumn> LIST_MIRROR_COLUMNS = {
    {"id", "int"}, {"tags", "list<string>"}, {"ids", "list<string>"}, {"seen", "list<timestamp>"}};
const string LIST_MIRROR_FILL = "SELECT 1 AS id, ['a', 'b'] AS tags, ['" + MIRROR_UUID +
                                "'::UUID] AS ids, [TIMESTAMPTZ '" + MIRROR_INSTANT + "+00'] AS seen";
const char LIST_GLUE_DECLARED[] = "id:INTEGER;tags:VARCHAR[];ids:VARCHAR[];seen:TIMESTAMP[]";
const char LIST_GLUE_DESCRIBED[] = "id|INTEGER;tags|VARCHAR[];ids|VARCHAR[];seen|TIMESTAMP[]";
const char LIST_ENGINE_DECLARED[] = "id:INTEGER;tags:VARCHAR[];ids:UUID[];seen:TIMESTAMP WITH TIME ZONE[]";
const char LIST_ENGINE_DESCRIBED[] = "id|INTEGER;tags|VARCHAR[];ids|UUID[];seen|TIMESTAMP WITH TIME ZONE[]";
const char READ_LIST_TYPED[] = "SELECT tags, typeof(tags), ids, typeof(ids), seen, typeof(seen) FROM ath.ice.lifecycle";
const string LIST_TYPED_ROW =
    "[a, b]|VARCHAR[]|[" + MIRROR_UUID + "]|UUID[]|['" + MIRROR_INSTANT + "+00']|TIMESTAMP WITH TIME ZONE[]";
const char UNNEST_TAGS[] = "SELECT unnest(tags) AS tag FROM ath.ice.lifecycle ORDER BY 1";
const char READ_LIST_PUSHED[] = "SELECT tags, ids FROM ath.ice.lifecycle WHERE id = 1";
const string LIST_PUSHED_ROW = "[a, b]|[" + MIRROR_UUID + "]|VARCHAR[];UUID[]";

const duckdb::vector<MockColumnInfo> LIST_ENGINE_LABELS = {
    {"id", "integer"}, {"tags", "VARCHAR[]"}, {"ids", "UUID[]"}, {"seen", "TIMESTAMP WITH TIME ZONE[]"}};
const char READ_LIST_PUSHED_WHOLE[] = "SELECT id, tags, ids, seen FROM ath.ice.lifecycle WHERE id = 1";
const string LIST_PUSHED_WHOLE_ROW =
    "1|[a, b]|[" + MIRROR_UUID + "]|['" + MIRROR_INSTANT + "+00']|INTEGER;VARCHAR[];UUID[];TIMESTAMP WITH TIME ZONE[]";

const duckdb::vector<MockColumn> WIDE_MIRROR_COLUMNS = {{"id", "int"},
                                                        {"ids", "array<string>"},
                                                        {"seen", "array<timestamp>"},
                                                        {"st", "struct<u:string,tags:list<string>>"},
                                                        {"mp", "map<string,string>"}};
const string WIDE_MIRROR_FILL = "SELECT 1 AS id, ['" + MIRROR_UUID + "'::UUID] AS ids, [TIMESTAMPTZ '" +
                                MIRROR_INSTANT + "+00'] AS seen, {'u': '" + MIRROR_UUID +
                                "'::UUID, 'tags': ['a']} AS st, MAP {'k': TIME '" + MIRROR_TIME + "'} AS mp";
const char WIDE_GLUE_DECLARED[] =
    "id:INTEGER;ids:VARCHAR[];seen:TIMESTAMP[];st:STRUCT(u VARCHAR, tags VARCHAR[]);mp:MAP(VARCHAR, VARCHAR)";
const char WIDE_GLUE_DESCRIBED[] =
    "id|INTEGER;ids|VARCHAR[];seen|TIMESTAMP[];st|STRUCT(u VARCHAR, tags VARCHAR[]);mp|MAP(VARCHAR, VARCHAR)";
const char WIDE_ENGINE_DECLARED[] =
    "id:INTEGER;ids:UUID[];seen:TIMESTAMP WITH TIME ZONE[];st:STRUCT(u UUID, tags VARCHAR[]);mp:MAP(VARCHAR, TIME)";
const char WIDE_ENGINE_DESCRIBED[] =
    "id|INTEGER;ids|UUID[];seen|TIMESTAMP WITH TIME ZONE[];st|STRUCT(u UUID, tags VARCHAR[]);mp|MAP(VARCHAR, TIME)";
const duckdb::vector<MockColumnInfo> WIDE_ENGINE_LABELS = {{"id", "integer"},
                                                           {"ids", "UUID[]"},
                                                           {"seen", "TIMESTAMP WITH TIME ZONE[]"},
                                                           {"st", "STRUCT(u UUID, tags VARCHAR[])"},
                                                           {"mp", "MAP(VARCHAR, TIME)"}};
const char READ_WIDE_TYPED[] =
    "SELECT ids, typeof(ids), seen, typeof(seen), st, typeof(st), mp, typeof(mp) FROM ath.ice.lifecycle";
const string WIDE_TYPED_ROW =
    "[" + MIRROR_UUID + "]|UUID[]|['" + MIRROR_INSTANT + "+00']|TIMESTAMP WITH TIME ZONE[]|{'u': " + MIRROR_UUID +
    ", 'tags': [a]}|STRUCT(u UUID, tags VARCHAR[])|{k='" + MIRROR_TIME + "'}|MAP(VARCHAR, TIME)";

bool AnyQueryCasts(MockAthena &athena) { return Contains(SubmittedQueries(athena), "CAST("); }

}

FED_TEST(IcebergMirrorDescribeDeclaresStringColumnsAsTheEngineDoes) {
  for (const bool lossless : {true, false}) {
    const string shape = lossless ? "uuid as arrow.uuid: " : "uuid as spelled text: ";
    MirroredTable f(false, lossless);
    CheckEq(f.Declared(), GLUE_DECLARED, shape + "before any bind the catalog shows the Glue mirror strings");
    CheckEq(f.t.Described("ath.ice.lifecycle"), ENGINE_DESCRIBED,
            shape + "DESCRIBE declares the string columns the engine reads as TIME and UUID as the engine does");
    Check(f.athena.Submissions().size() == 1 && f.athena.MetadataQueryCount() == 1,
          shape + "DESCRIBE submits only a metadata query: " + f.athena.LastQuery());
    CheckEq(f.Declared(), ENGINE_DECLARED, shape + "duckdb_columns shows the adopted types");
    NoPushdown(f.t);
    CheckEq(Joined(f.t.Rows(READ_TYPED)), TYPED_ROW,
            shape + "the whole-table scan reads the engine's values under its types");
  }
}

FED_TEST(IcebergMirrorScanBindsFromTheCachedSchema) {
  MirroredTable f;
  NoPushdown(f.t);
  CheckEq(f.t.Described("ath.ice.lifecycle"), ENGINE_DESCRIBED, "the metadata query adopts the engine's types");
  CheckEq(Joined(f.t.Rows(READ_TYPED)), TYPED_ROW, "the whole-table scan reads the engine's values under its types");
  Check(f.athena.Submissions().size() == 2 && f.athena.MetadataQueryCount() == 1,
        "the scan binds from the cached schema and submits only its data query: " + f.athena.LastQuery());
  CheckEq(Joined(f.t.Rows(READ_TYPED)), TYPED_ROW, "and reads again");
  Check(f.athena.Submissions().size() == 3 && f.athena.MetadataQueryCount() == 1, "with no further metadata query");
}

FED_TEST(IcebergMirrorSecondConnectionReadsTheAdoptedTypes) {
  {
    MirroredTable f;
    NoPushdown(f.t);
    CheckEq(f.t.Described("ath.ice.lifecycle"), ENGINE_DESCRIBED, "the first connection adopts");
    duckdb::Connection second(f.t.db);
    NoPushdownOn(second);
    auto described = second.Query(DESCRIBE_LIFECYCLE);
    Check(!described->HasError() && Joined(RenderRows(*described)) == ENGINE_DESCRIBED,
          "a second connection describes the adopted types: " + described->GetError());
    auto rows = second.Query(READ_TYPED);
    Check(!rows->HasError() && Joined(RenderRows(*rows)) == TYPED_ROW,
          "and reads the engine's values under them: " + rows->GetError());
    Check(f.athena.MetadataQueryCount() == 1 && f.athena.Submissions().size() == 2,
          "without a metadata query of its own, since the stream already typed the entry: " + f.athena.LastQuery());
  }
  {
    MirroredTable f;
    duckdb::Connection second(f.t.db);
    NoPushdownOn(second);
    auto rows = second.Query(READ_TYPED);
    Check(!rows->HasError() && Joined(RenderRows(*rows)) == TYPED_ROW,
          "a second connection adopts on its own cold bind: " + rows->GetError());
    CheckEq(f.t.Described("ath.ice.lifecycle"), ENGINE_DESCRIBED,
            "and the first connection then describes what the second adopted");
  }
}

FED_TEST(IcebergMirrorPushedReadOfAnUnplannedFragmentAdoptsTheSame) {
  MirroredTable f;
  CheckEq(PushedRead(f.t), PUSHED_ROW,
          "a pushed fragment the Glue timestamp column keeps unplanned reads the engine's values under its types");
  Check(Contains(f.athena.LastQuery(), "id = 1"), "and it was pushed: " + f.athena.LastQuery());
  NoPushdown(f.t);
  CheckEq(Joined(f.t.Rows(READ_TYPED)), TYPED_ROW, "the whole-table scan agrees with the pushed read");
}

FED_TEST(IcebergMirrorPushedProjectionOfStringColumnsBindsFromTheTable) {
  MirroredTable f;
  const string projection = "SELECT tm, u FROM ath.ice.lifecycle WHERE id = 1";
  CheckEq(RowsAndTypes(f.t, projection), MIRROR_TIME + "|" + MIRROR_UUID + "|TIME;UUID",
          "a pushed fragment of only the mirrored string columns is planned from the adopted entry and reads the "
          "engine's types");
  Check(f.athena.MetadataQueryCount() == 1 && f.athena.Submissions().size() == 3,
        "through the table's one metadata query before its data queries: " + f.athena.LastQuery());
}

FED_TEST(IcebergMirrorStringOnlyTableBindsFromTheMetadataQuery) {
  for (const string &parameters :
       {string(ICEBERG_PARAMETERS), string("{\"table_type\":\"ICEBERG\"}"), string("{\"TABLE_TYPE\":\"ICEBERG\"}"),
        string("{\"spark.sql.sources.provider\":\"iceberg\"}"), string("{\"Spark.SQL.Sources.Provider\":\"Iceberg\"}"),
        string("{\"table_type\":\"EXTERNAL\",\"spark.sql.sources.provider\":\"iceberg\"}"),
        string("{\"metadata_location\":\"s3://lake/ice/metadata/00001-a.metadata.json\"}"),
        string("{\"METADATA_LOCATION\":\"s3://lake/ice/metadata/00001-a.metadata.json\"}"),
        string("{\"inputformat\":\"org.apache.iceberg.mr.hive.HiveIcebergInputFormat\"}")}) {
    MirroredTable f(false, true, TIME_MIRROR_COLUMNS, TIME_MIRROR_FILL, parameters);
    NoPushdown(f.t);
    CheckEq(
        f.t.Described("ath.ice.lifecycle"), "id|INTEGER;tm|TIME",
        parameters + ": a table whose Glue types would all plan still asks the engine for its Iceberg string column");
    Check(f.athena.Submissions().size() == 1 && f.athena.MetadataQueryCount() == 1,
          parameters + ": through one metadata query: " + f.athena.LastQuery());
    CheckEq(f.t.Scalar("SELECT typeof(tm) || ':' || tm FROM ath.ice.lifecycle"), "TIME:" + MIRROR_TIME,
            parameters + ": and reads the engine's value under its type");
    Pushdown(f.t);
    const string star = "SELECT * FROM ath.ice.lifecycle WHERE id = 1";
    CheckEq(
        RowsAndTypes(f.t, star), "1|" + MIRROR_TIME + "|INTEGER;TIME",
        parameters + ": a pushed star over the table is planned from the adopted entry and reads the engine's type");
    Check(f.athena.MetadataQueryCount() == 1 && f.athena.Submissions().size() == 4,
          parameters + ": with its data queries alone: " + f.athena.LastQuery());
  }
}

FED_TEST(IcebergMirrorOrdinaryStringColumnCostsOneMetadataQuery) {
  MirroredTable f(false, true, {{"id", "int"}, {"v", "string"}}, "SELECT 1 AS id, 'plain' AS v");
  NoPushdown(f.t);
  CheckEq(f.t.Described("ath.ice.lifecycle"), "id|INTEGER;v|VARCHAR",
          "an Iceberg string column that really is a string keeps its declaration");
  Check(f.athena.MetadataQueryCount() == 1, "after one metadata query: " + f.athena.LastQuery());
  Pushdown(f.t);
  CheckEq(f.t.Scalar("SELECT v FROM ath.ice.lifecycle WHERE id = 1"), "plain", "a pushed fragment reads it");
  Check(f.athena.MetadataQueryCount() == 1 && f.athena.Submissions().size() == 2,
        "bound from the table's schema, with no metadata query of its own: " + f.athena.LastQuery());
}

FED_TEST(HiveTableStringColumnsStillPlan) {
  for (const string &parameters : {string(), string("{\"recordCount\":\"1\"}"), string("{\"table_type\":\"DELTA\"}"),
                                   string("{\"table_type\":null}"), string("{\"table_type\":[\"ICEBERG\"]}"),
                                   string("{\"table_typex\":\"iceberg\"}"), string("{\"iceberg\":\"table_type\"}"),
                                   string("{\"table_type\":\"HUDI\"}"), string("{\"metadata_location\":\"\"}"),
                                   string("{\"metadata_location\":null}"), string("{\"METADATA_LOCATION\":5}"),
                                   string("{\"spark.sql.sources.provider\":\"delta\"}"),
                                   string("{\"spark.sql.sources.provider\":\"org.apache.hudi\"}"),
                                   string("{\"table_type\":\"DELTA\",\"metadata_location\":\"s3://lake/ice/m.json\"}"),
                                   string("{\"spark.sql.sources.provider\":\"delta\",\"metadata_location\":"
                                          "\"s3://lake/d/_delta_log\"}"),
                                   string("{\"inputformat\":\"org.apache.hadoop.mapred.TextInputFormat\"}"),
                                   string("{\"inputformat\":\"io.delta.hive.DeltaInputFormat\"}"),
                                   string("{\"inputformat\":\"org.apache.hudi.hadoop.HoodieParquetInputFormat\"}"),
                                   string("{\"table_type\":\"DELTA\",\"inputformat\":"
                                          "\"org.apache.iceberg.mr.hive.HiveIcebergInputFormat\"}")}) {
    MirroredTable f(false, true, {{"id", "int"}, {"v", "string"}}, "SELECT 1 AS id, 'plain' AS v", parameters);
    NoPushdown(f.t);
    CheckEq(f.t.Described("ath.ice.lifecycle"), "id|INTEGER;v|VARCHAR",
            parameters + ": a Hive table's string column is declared");
    Check(f.athena.Submissions().empty(), parameters + ": from the catalog alone, with no query");
    Pushdown(f.t);
    CheckEq(f.t.Scalar("SELECT v FROM ath.ice.lifecycle WHERE id = 1"), "plain",
            parameters + ": a pushed fragment reads it");
    Check(f.athena.MetadataQueryCount() == 0 && f.athena.Submissions().size() == 1,
          parameters + ": with its data query alone: " + f.athena.LastQuery());
  }
}

FED_TEST(UnflaggedIcebergTableIsReadAsHive) {
  MirroredTable f(false, true, TIME_MIRROR_COLUMNS, TIME_MIRROR_FILL, "");
  f.athena.store_query_rewrite = DropTimeTravel;
  NoPushdown(f.t);
  CheckEq(f.t.Described("ath.ice.lifecycle"), "id|INTEGER;tm|VARCHAR",
          "without the Glue marker the string column plans, so DESCRIBE keeps the mirror string");
  Check(f.athena.Submissions().empty(), "without a query");
  CheckEq(RowsAndTypes(f.t, "SELECT tm FROM ath.ice.lifecycle AT (VERSION => 1)"), MIRROR_TIME + "|TIME",
          "a snapshot declares its own engine type independently of the current Glue marker");
  CheckEq(f.Declared(), "id:INTEGER;tm:VARCHAR", "the catalog entry keeps the Glue declaration");
  auto error = f.t.QueryError("SELECT tm FROM ath.ice.lifecycle");
  Check(Contains(error, "schema column 0 is 'tm' TIME, but the scan was planned with 'tm' VARCHAR"),
        "and a planned read still refuses at execution as before: " + error);
}

FED_TEST(IcebergMirrorBindSurvivesARelistDuringItsMetadataQuery) {
  for (const bool customer_bucket : {false, true}) {
    const string route =
        customer_bucket ? "customer bucket, inside the type query: " : "managed results, inside the metadata query: ";
    MirroredTable f(customer_bucket, true, TIME_MIRROR_COLUMNS, TIME_MIRROR_FILL);
    AddLateTable(f.athena);
    duckdb::Connection second(f.t.db);
    bool relisted = false;
    f.athena.on_rpc = [&](const string &op, const RecordedRequest &request) {
      if (op != "StartQueryExecution" || relisted || (customer_bucket && !Contains(request.body, "1 = 0"))) {
        return;
      }
      relisted = true;
      auto result = second.Query("SELECT k FROM ath.late.t2");
      Check(!result->HasError(),
            route + "the second connection's lookup of a schema new to the listing relists: " + result->GetError());
    };
    NoPushdown(f.t);
    CheckEq(f.t.Described("ath.ice.lifecycle"), "id|INTEGER;tm|TIME",
            route +
                "a bind whose listing was republished during its engine query still adopts from the listing it planned "
                "with");
    Check(relisted, route + "the republish happened inside the engine query");
    CheckEq(f.t.Scalar("SELECT typeof(tm) || ':' || tm FROM ath.ice.lifecycle"), "TIME:" + MIRROR_TIME,
            route + "and the next bind reads the engine's value");
    f.athena.on_rpc = nullptr;
  }
}

FED_TEST(IcebergMirrorBindSurvivesARelistDuringItsSchemaLoad) {
  for (const bool customer_bucket : {false, true}) {
    const string route = customer_bucket ? "customer bucket: " : "managed results: ";
    MirroredTable f(customer_bucket, true, TIME_MIRROR_COLUMNS, TIME_MIRROR_FILL);
    AddLateTable(f.athena);
    duckdb::Connection second(f.t.db);
    bool relisted = false;
    f.athena.on_rpc = [&](const string &op, const RecordedRequest &request) {
      if (op != "ListTableMetadata" || relisted || !Contains(request.body, "\"DatabaseName\":\"ice\"")) {
        return;
      }
      relisted = true;
      auto result = second.Query("SELECT k FROM ath.late.t2");
      Check(!result->HasError(),
            route + "the second connection relists while the first loads its schema: " + result->GetError());
    };
    NoPushdown(f.t);
    CheckEq(f.t.Described("ath.ice.lifecycle"), "id|INTEGER;tm|TIME",
            route + "a bind whose listing was republished while its schema loaded still adopts from its own listing");
    Check(relisted, route + "the republish happened inside the schema load");
    const string read = "SELECT tm FROM ath.ice.lifecycle";
    CheckEq(RowsAndTypes(f.t, read), MIRROR_TIME + "|TIME",
            route + "and the read keeps its qualified name and the engine's type");
    Check(Contains(f.athena.LastQuery(), "ice.lifecycle"), route + "qualified: " + f.athena.LastQuery());
    f.athena.on_rpc = nullptr;
  }
}

FED_TEST(IcebergMirrorAdoptedTypesSurviveAnotherConnectionsAdmission) {
  MirroredTable f;
  CheckEq(f.t.Described("ath.ice.lifecycle"), ENGINE_DESCRIBED, "the first connection adopts the engine's types");
  AddLateTable(f.athena);
  duckdb::Connection second(f.t.db);
  auto result = second.Query("SELECT k FROM ath.late.t2");
  Check(!result->HasError(), "a second connection admits a namespace created after ATTACH: " + result->GetError());
  CheckEq(f.Declared(), ENGINE_DECLARED, "the catalog entry keeps the adopted types");
  CheckEq(f.t.Described("ath.ice.lifecycle"), ENGINE_DESCRIBED, "and DESCRIBE answers from them");
  Check(f.athena.MetadataQueryCount() == 1 && f.athena.Count("ListTableMetadata") == 2,
        "without another metadata query or table listing of the mirrored namespace: " + SubmittedQueries(f.athena));
}

FED_TEST(IcebergMirrorTimeTravelReadAdoptsForItsSnapshotOnly) {
  MirroredTable f(false, true, TIME_MIRROR_COLUMNS, TIME_MIRROR_FILL);
  f.athena.store_query_rewrite = DropTimeTravel;
  NoPushdown(f.t);
  CheckEq(f.t.Scalar("SELECT typeof(tm) || ':' || tm FROM ath.ice.lifecycle AT (VERSION => 1)"), "TIME:" + MIRROR_TIME,
          "a time-travel read of a marked table adopts the engine's type for its snapshot");
  CheckEq(f.Declared(), "id:INTEGER;tm:VARCHAR", "while the catalog entry keeps the Glue declaration");
  Check(f.athena.Submissions().size() == 2 && f.athena.MetadataQueryCount() == 1,
        "through the snapshot's own metadata query: " + f.athena.LastQuery());
  CheckEq(f.t.Scalar("SELECT typeof(tm) || ':' || tm FROM ath.ice.lifecycle AT (VERSION => 1)"), "TIME:" + MIRROR_TIME,
          "a second read of the same snapshot reuses what it adopted");
  Check(f.athena.Submissions().size() == 3 && f.athena.MetadataQueryCount() == 1,
        "with its data query alone: " + f.athena.LastQuery());
  CheckEq(f.t.Scalar("SELECT typeof(tm) || ':' || tm FROM ath.ice.lifecycle"), "TIME:" + MIRROR_TIME,
          "a current read adopts through its own metadata query");
  CheckEq(f.Declared(), "id:INTEGER;tm:TIME", "into the catalog entry");
}

FED_TEST(IcebergMirrorSnapshotTypesStayScopedWhenSnapshotsDiverge) {
  for (const bool historical_first : {true, false}) {
    for (const bool customer_bucket : {false, true}) {
      const string shape = string(historical_first ? "historical first, " : "current first, ") +
                           (customer_bucket ? "customer bucket: " : "managed results: ");
      MirroredTable f(customer_bucket, true, {{"id", "int"}, {"c", "string"}},
                      "SELECT 1 AS id, '" + MIRROR_UUID + "'::UUID AS c");
      MockTable v1;
      v1.name = "lifecycle_v1";
      v1.columns = {{"id", "int"}, {"c", "string"}};
      f.athena.AddTable("ice", v1, "SELECT 1 AS id, TIME '" + MIRROR_TIME + "' AS c");
      f.athena.store_query_rewrite = [](const string &query) {
        return duckdb::StringUtil::Replace(query, "lifecycle AT (VERSION => 1)", "lifecycle_v1");
      };
      NoPushdown(f.t);
      const string historical = "SELECT typeof(c) || ':' || c FROM ath.ice.lifecycle AT (VERSION => 1)";
      const string current = "SELECT typeof(c) || ':' || c FROM ath.ice.lifecycle";
      if (historical_first) {
        CheckEq(f.t.Scalar(historical), "TIME:" + MIRROR_TIME, shape + "the snapshot read adopts the snapshot's type");
        CheckEq(f.Declared(), "id:INTEGER;c:VARCHAR",
                shape + "without carrying the snapshot's type into the catalog entry");
      }
      CheckEq(f.t.Scalar(current), "UUID:" + MIRROR_UUID, shape + "the current read adopts the current type");
      CheckEq(f.Declared(), "id:INTEGER;c:UUID", shape + "into the catalog entry");
      CheckEq(f.t.Scalar(historical), "TIME:" + MIRROR_TIME,
              shape + "the snapshot read keeps its own type beside the adopted entry");
      CheckEq(f.t.Scalar(current), "UUID:" + MIRROR_UUID, shape + "and the current read still reads the current type");
      CheckEq(f.Declared(), "id:INTEGER;c:UUID", shape + "which the catalog entry keeps");
    }
  }
}

FED_TEST(IcebergMarkedZonedOnlyTableRetriesItsFailedTypeDiscovery) {
  MirroredTable f(true, true, {{"id", "int"}, {"ts", "timestamp"}},
                  "SELECT 1 AS id, TIMESTAMPTZ '" + MIRROR_INSTANT + "+00' AS ts");
  NoPushdown(f.t);
  f.athena.force_state = "FAILED";
  f.athena.force_reason = "service outage";
  CheckEq(f.t.Described("ath.ice.lifecycle"), "id|INTEGER;ts|TIMESTAMP",
          "while the type query fails a marked table with only a zoned column keeps its Glue declaration");
  f.athena.force_state.clear();
  f.athena.force_reason.clear();
  CheckEq(f.t.Described("ath.ice.lifecycle"), "id|INTEGER;ts|TIMESTAMP WITH TIME ZONE",
          "after the service recovers the retried type query adopts the zoned column, unlike an unmarked table");
  Check(f.athena.Submissions().size() == 2 && Contains(f.athena.LastQuery(), "WHERE 1 = 0"),
        "through one failed and one fresh type query: " + f.athena.LastQuery());
}

FED_TEST(IcebergMirrorPreparedTimeTravelReadAdoptsForItsSnapshotOnly) {
  MirroredTable f(false, true, TIME_MIRROR_COLUMNS, TIME_MIRROR_FILL);
  f.athena.store_query_rewrite = DropTimeTravel;
  NoPushdown(f.t);
  f.t.Query("PREPARE p AS SELECT typeof(tm) || ':' || tm FROM ath.ice.lifecycle AT (VERSION => 1)");
  Check(f.athena.MetadataQueryCount() == 1,
        "PREPARE of a time-travel read binds through the snapshot's metadata query: " + f.athena.LastQuery());
  CheckEq(f.Declared(), "id:INTEGER;tm:VARCHAR", "and adopts into the snapshot entry only");
  CheckEq(f.t.Scalar("EXECUTE p"), "TIME:" + MIRROR_TIME, "EXECUTE reads the engine's value under its type");
  Check(!f.t.Rows("EXPLAIN SELECT tm FROM ath.ice.lifecycle AT (VERSION => 1)").empty(), "EXPLAIN binds the same read");
  Check(f.athena.MetadataQueryCount() == 1, "from the snapshot entry it already adopted: " + f.athena.LastQuery());
  CheckEq(f.Declared(), "id:INTEGER;tm:VARCHAR", "still without touching the catalog entry");
}

FED_TEST(IcebergMirrorTimeTravelBindSurvivesARelistDuringItsMetadataQuery) {
  MirroredTable f(false, true, TIME_MIRROR_COLUMNS, TIME_MIRROR_FILL);
  f.athena.store_query_rewrite = DropTimeTravel;
  AddLateTable(f.athena);
  duckdb::Connection second(f.t.db);
  bool relisted = false;
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
    if (op != "StartQueryExecution" || relisted) {
      return;
    }
    relisted = true;
    auto result = second.Query("SELECT k FROM ath.late.t2");
    Check(!result->HasError(),
          "the second connection's lookup of a schema new to the listing relists: " + result->GetError());
  };
  NoPushdown(f.t);
  CheckEq(f.t.Scalar("SELECT typeof(tm) || ':' || tm FROM ath.ice.lifecycle AT (VERSION => 1)"), "TIME:" + MIRROR_TIME,
          "a time-travel bind whose listing was republished during its metadata query still adopts into its snapshot");
  Check(relisted, "the republish happened inside the metadata query");
  CheckEq(f.Declared(), "id:INTEGER;tm:VARCHAR", "and the catalog entry keeps the Glue declaration");
  f.athena.on_rpc = nullptr;
}

FED_TEST(IcebergMirrorFailedTypeDiscoveryOnAMixedTableRetriesAndAdoptsBoth) {
  MirroredTable f(true, true, {{"id", "int"}, {"tm", "string"}, {"ts", "timestamp"}},
                  "SELECT 1 AS id, TIME '" + MIRROR_TIME + "' AS tm, TIMESTAMPTZ '" + MIRROR_INSTANT + "+00' AS ts");
  NoPushdown(f.t);
  f.athena.force_state = "FAILED";
  f.athena.force_reason = "service outage";
  CheckEq(f.t.Described("ath.ice.lifecycle"), "id|INTEGER;tm|VARCHAR;ts|TIMESTAMP",
          "while the type query fails a marked table with both column shapes keeps its Glue declarations");
  f.athena.force_state.clear();
  f.athena.force_reason.clear();
  CheckEq(f.t.Described("ath.ice.lifecycle"), "id|INTEGER;tm|TIME;ts|TIMESTAMP WITH TIME ZONE",
          "after the service recovers the retried type query adopts the provisional and the zoned column together");
  Check(f.athena.Submissions().size() == 2 && Contains(f.athena.LastQuery(), "WHERE 1 = 0"),
        "through one failed and one fresh type query: " + f.athena.LastQuery());
}

FED_TEST(IcebergMirrorFailedTypeDiscoveryIsRetriedUntilTheServiceRecovers) {
  MirroredTable f(true, true, TIME_MIRROR_COLUMNS, TIME_MIRROR_FILL);
  NoPushdown(f.t);
  DebugLogging(f.t);
  f.athena.force_state = "FAILED";
  f.athena.force_reason = "service outage";
  f.athena.force_athena_error = "{\"ErrorCategory\":2,\"ErrorType\":1300,\"Retryable\":false}";
  CheckEq(f.t.Described("ath.ice.lifecycle"), "id|INTEGER;tm|VARCHAR",
          "while the type query fails the table keeps its Glue declaration");
  const auto resolved = LogLines(f.t, "Athena: could not resolve column types for table");
  Check(resolved.size() == 1 && Contains(resolved[0], "IO error") && !Contains(resolved[0], "service outage") &&
            Contains(resolved[0], "keeps its Glue types until the next bind.") && FedPrefixCount(resolved[0]) == 1,
        "the failed type query is logged once, with one lead and the marked table's clause: " + Joined(resolved));
  Check(f.athena.Submissions().size() == 1 && Contains(f.athena.LastQuery(), "WHERE 1 = 0"),
        "after one failed type query: " + f.athena.LastQuery());
  f.athena.force_state.clear();
  f.athena.force_reason.clear();
  f.athena.force_athena_error.clear();
  CheckEq(f.t.Described("ath.ice.lifecycle"), "id|INTEGER;tm|TIME",
          "once the service recovers the next bind runs the type query again and adopts the engine's type");
  Check(f.athena.Submissions().size() == 2 && Contains(f.athena.LastQuery(), "WHERE 1 = 0"),
        "through a fresh type query: " + f.athena.LastQuery());
  const string read = "SELECT tm FROM ath.ice.lifecycle";
  CheckEq(RowsAndTypes(f.t, read), MIRROR_TIME + "|TIME",
          "the whole-table scan reads the engine's value under the adopted type");
  Pushdown(f.t);
  CheckEq(RowsAndTypes(f.t, read + " WHERE id = 1"), MIRROR_TIME + "|TIME", "and a pushed fragment agrees with it");
}

FED_TEST(IcebergMirrorPreparedReadAdopts) {
  MirroredTable f(false, true, TIME_MIRROR_COLUMNS, TIME_MIRROR_FILL);
  NoPushdown(f.t);
  f.t.Query("PREPARE p AS SELECT typeof(tm) || ':' || tm FROM ath.ice.lifecycle WHERE id = ?");
  Check(f.athena.MetadataQueryCount() == 1, "PREPARE binds through the metadata query: " + f.athena.LastQuery());
  CheckEq(f.Declared(), "id:INTEGER;tm:TIME", "and adopts before any execution");
  CheckEq(f.t.Scalar("EXECUTE p(1)"), "TIME:" + MIRROR_TIME, "EXECUTE reads the engine's value");
  Check(f.athena.MetadataQueryCount() == 1 && f.athena.Submissions().size() == 2, "with one data query");
}

FED_TEST(IcebergMirrorCsvTypeDiscoveryAdoptsTheStringColumnsTheEngineTypes) {
  MirroredTable f(true);
  NoPushdown(f.t);
  CheckEq(f.t.Described("ath.ice.lifecycle"), ENGINE_DESCRIBED,
          "on the customer-bucket route the type query declares the string columns as the engine types them");
  Check(f.athena.Submissions().size() == 1 && Contains(f.athena.LastQuery(), "WHERE 1 = 0"),
        "through one type query of the table: " + f.athena.LastQuery());
  CheckEq(Joined(f.t.Rows(READ_TYPED)), TYPED_ROW, "the CSV scan casts the engine's text to the adopted types");
}

FED_TEST(IcebergMirrorCsvTypeDiscoveryRunsForAnIcebergStringColumn) {
  MirroredTable f(true, true, TIME_MIRROR_COLUMNS, TIME_MIRROR_FILL);
  NoPushdown(f.t);
  CheckEq(f.t.Described("ath.ice.lifecycle"), "id|INTEGER;tm|TIME",
          "an Iceberg table with no Glue timestamp column gets a type query for its string column all the same");
  Check(f.athena.Submissions().size() == 1 && Contains(f.athena.LastQuery(), "WHERE 1 = 0"),
        "through one type query: " + f.athena.LastQuery());
  const string read = "SELECT tm FROM ath.ice.lifecycle";
  CheckEq(RowsAndTypes(f.t, read), MIRROR_TIME + "|TIME",
          "the whole-table CSV scan reads the engine's text under the adopted type");
  Pushdown(f.t);
  CheckEq(RowsAndTypes(f.t, read + " WHERE id = 1"), MIRROR_TIME + "|TIME",
          "and a pushed fragment of the same column agrees with it");
}

FED_TEST(IcebergMirrorCsvTextRequestedColumnGetsNoTypeDiscovery) {
  MirroredTable f(true, true, {{"id", "int"}, {"x", "unknowntype"}}, "SELECT 1 AS id, TIME '" + MIRROR_TIME + "' AS x");
  NoPushdown(f.t);
  CheckEq(f.t.Described("ath.ice.lifecycle"), "id|INTEGER;x|VARCHAR",
          "a column of a Glue type the catalog cannot type stays declared text on an Iceberg table too");
  Check(f.athena.Submissions().empty(), "and gets no type query");
  const string read = "SELECT x FROM ath.ice.lifecycle";
  CheckEq(RowsAndTypes(f.t, read), MIRROR_TIME + "|VARCHAR", "the whole-table CSV scan reads it as text");
  Pushdown(f.t);
  CheckEq(RowsAndTypes(f.t, read + " WHERE id = 1"), MIRROR_TIME + "|VARCHAR", "and so does a pushed fragment");
}

FED_TEST(HiveTableCsvStringColumnsGetNoTypeDiscovery) {
  MirroredTable f(true, true, {{"id", "int"}, {"v", "string"}}, "SELECT 1 AS id, 'plain' AS v", "");
  NoPushdown(f.t);
  CheckEq(f.t.Described("ath.ice.lifecycle"), "id|INTEGER;v|VARCHAR", "a Hive table's string column is declared");
  Check(f.athena.Submissions().empty(), "with no type query");
  CheckEq(f.t.Scalar("SELECT typeof(v) || ':' || v FROM ath.ice.lifecycle"), "VARCHAR:plain", "and reads as declared");
}

FED_TEST(UnflaggedIcebergTableCsvReadsAgreeOnTheDeclaredString) {
  MirroredTable f(true, true, TIME_MIRROR_COLUMNS, TIME_MIRROR_FILL, "");
  NoPushdown(f.t);
  CheckEq(f.t.Described("ath.ice.lifecycle"), "id|INTEGER;tm|VARCHAR",
          "without the Glue marker the customer-bucket route keeps the declared string");
  Check(f.athena.Submissions().empty(), "and queries nothing");
  const string read = "SELECT tm FROM ath.ice.lifecycle";
  CheckEq(RowsAndTypes(f.t, read), MIRROR_TIME + "|VARCHAR",
          "the whole-table CSV scan reads the engine's text as declared");
  Pushdown(f.t);
  CheckEq(RowsAndTypes(f.t, read + " WHERE id = 1"), MIRROR_TIME + "|VARCHAR",
          "and a pushed CSV fragment agrees with it");
}

FED_TEST(ZonedTableBindsFromTheAdoptedEntryAfterAdoption) {
  MirroredTable f(false, true, {{"id", "int"}, {"ts", "timestamp"}},
                  "SELECT 1 AS id, TIMESTAMPTZ '" + MIRROR_INSTANT + "+00' AS ts", "");
  NoPushdown(f.t);
  CheckEq(f.t.Described("ath.ice.lifecycle"), "id|INTEGER;ts|TIMESTAMP WITH TIME ZONE",
          "a Glue timestamp arriving zoned is adopted through the metadata query");
  Check(f.athena.MetadataQueryCount() == 1, "which the first bind submits: " + f.athena.LastQuery());
  duckdb::Connection second(f.t.db);
  NoPushdownOn(second);
  auto described = second.Query(DESCRIBE_LIFECYCLE);
  Check(!described->HasError() && Joined(RenderRows(*described)) == "id|INTEGER;ts|TIMESTAMP WITH TIME ZONE",
        "a second connection describes the adopted type: " + described->GetError());
  Check(f.athena.Submissions().size() == 1,
        "planned from the adopted entry, so its cold cache costs no metadata query: " + f.athena.LastQuery());
  auto rows = second.Query("SELECT ts FROM ath.ice.lifecycle");
  Check(!rows->HasError() && Joined(RenderRows(*rows)) == MIRROR_INSTANT + "+00" &&
            Joined(LocalTypesOf(*rows)) == "TIMESTAMP WITH TIME ZONE",
        "and its planned read returns the instant under the adopted type: " + rows->GetError());
  Check(f.athena.Submissions().size() == 2 && f.athena.MetadataQueryCount() == 1,
        "with one data query and still no second metadata query: " + f.athena.LastQuery());
}

FED_TEST(UnflaggedIcebergTableCsvTypeDiscoveryAdoptsOnlyTheZonedColumn) {
  MirroredTable f(true, true, {{"id", "int"}, {"tm", "string"}, {"ts", "timestamp"}},
                  "SELECT 1 AS id, TIME '" + MIRROR_TIME + "' AS tm, TIMESTAMPTZ '" + MIRROR_INSTANT + "+00' AS ts",
                  "");
  NoPushdown(f.t);
  CheckEq(f.t.Described("ath.ice.lifecycle"), "id|INTEGER;tm|VARCHAR;ts|TIMESTAMP WITH TIME ZONE",
          "the Glue timestamp column makes the customer-bucket type query run, which adopts the zoned column only");
  Check(f.athena.Submissions().size() == 1 && Contains(f.athena.LastQuery(), "WHERE 1 = 0"),
        "through one type query: " + f.athena.LastQuery());
  const string read = "SELECT tm FROM ath.ice.lifecycle";
  CheckEq(RowsAndTypes(f.t, read), MIRROR_TIME + "|VARCHAR",
          "the whole-table CSV scan reads the unmarked string column as declared");
  Pushdown(f.t);
  CheckEq(RowsAndTypes(f.t, read + " WHERE id = 1"), MIRROR_TIME + "|VARCHAR",
          "and a pushed CSV fragment agrees with it");
}

FED_TEST(IcebergMirrorCsvPushedFragmentKeepsTheDescribedType) {
  MirroredTable f(true);
  CheckEq(PushedRead(f.t), PUSHED_ROW,
          "a pushed fragment on the customer-bucket route keeps the types GetQueryResults describes");
  Check(Contains(f.athena.LastQuery(), "id = 1"), "and it was pushed: " + f.athena.LastQuery());
  Check(!Contains(SubmittedQueries(f.athena), "WHERE 1 = 0"),
        "with no type query for a table whose provisional columns are plain strings: " + SubmittedQueries(f.athena));
}

FED_TEST(IcebergMarkedViewKeepsPlanning) {
  for (const bool customer_bucket : {false, true}) {
    const string route = customer_bucket ? "customer-bucket route: " : "Arrow route: ";
    FedTestDB t;
    MockAthena athena(t);
    WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, !customer_bucket);
    MockTable base;
    base.name = "base";
    base.columns = {{"id", "int"}, {"s", "string"}};
    athena.AddTable("ice", base, "SELECT 1 AS id, 'plain' AS s");
    MockTable view;
    view.name = "v";
    view.columns = {{"id", "int"}, {"s", "string"}};
    view.table_type = "VIRTUAL_VIEW";
    view.parameters_json = ICEBERG_PARAMETERS;
    athena.AddView("ice", view, "SELECT id, s FROM ice.base");
    FastPolling(t);
    AttachAthena(t);
    CheckEq(t.Described("ath.ice.v"), "id|INTEGER;s|VARCHAR",
            route + "a view Glue stamps with the Iceberg marker describes its string column from Glue");
    Check(athena.Submissions().empty(), route + "without a metadata query or a type query: " + athena.LastQuery());
    const char *read = "SELECT s FROM ath.ice.v WHERE id = 1";
    CheckEq(RowsAndTypes(t, read), "plain|VARCHAR",
            route + "the pushed read plans the view's string column and reads text");
    Check(athena.Submissions().size() == 2 && athena.MetadataQueryCount() == 0,
          route + "through its data queries alone: " + athena.LastQuery());
    NoPushdown(t);
    CheckEq(RowsAndTypes(t, read), "plain|VARCHAR", route + "the non-pushed read plans it too");
    bool type_queried = false;
    for (auto &submission : athena.Submissions()) {
      type_queried = type_queried || submission.query.find("1 = 0") != string::npos;
    }
    Check(athena.Submissions().size() == 4 && athena.MetadataQueryCount() == 0 && !type_queried,
          route + "through its data queries alone, with no metadata query and no type query: " + athena.LastQuery());
  }
}

FED_TEST(IcebergMirrorCsvTypeDiscoveryAdoptsOnlyTheProvisionalColumnBesideATextRequestedOne) {
  MirroredTable f(true, true, {{"id", "int"}, {"tm", "string"}, {"x", "unknowntype"}},
                  "SELECT 1 AS id, TIME '" + MIRROR_TIME + "' AS tm, TIME '" + MIRROR_TIME + "' AS x");
  NoPushdown(f.t);
  CheckEq(f.t.Described("ath.ice.lifecycle"), "id|INTEGER;tm|TIME;x|VARCHAR",
          "the type query adopts the provisional string column and leaves the text-requested column beside it as text");
  const string read = "SELECT tm, x FROM ath.ice.lifecycle";
  CheckEq(RowsAndTypes(f.t, read), MIRROR_TIME + "|" + MIRROR_TIME + "|TIME;VARCHAR",
          "and the CSV scan reads the engine's time under TIME and the text-requested column as text");
}

FED_TEST(IcebergMirrorListColumnsTakeTheEngineTypesOnTheFirstScan) {
  for (const bool lossless : {true, false}) {
    const string shape = lossless ? "uuid as arrow.uuid: " : "uuid as spelled text: ";
    MirroredTable f(false, lossless, LIST_MIRROR_COLUMNS, LIST_MIRROR_FILL);
    f.t.Query("CALL enable_logging('athena')");
    CheckEq(f.Declared(), LIST_GLUE_DECLARED,
            shape + "before any bind the catalog declares the list mirrors as Glue spells them");
    Check(AnyContains(LogLines(f.t, "Athena ATTACH: table 'ice.lifecycle' declares column 'ids' as 'list<string>'"),
                      "also writes for uuid, time and timestamptz, so the engine's first read re-types it"),
          shape + "and the schema load says why");
    NoPushdown(f.t);
    CheckEq(Joined(f.t.Rows(READ_LIST_TYPED)), LIST_TYPED_ROW,
            shape + "the whole-table scan reads the lists under the element types the engine declares");
    CheckEq(f.Declared(), LIST_ENGINE_DECLARED, shape + "and the catalog entry takes the engine's list types");
    Check(f.athena.MetadataQueryCount() == 1 && f.athena.Submissions().size() == 2 && !AnyQueryCasts(f.athena),
          shape + "through one metadata query and one data query, neither casting the lists to text: " +
              SubmittedQueries(f.athena));
    CheckEq(Joined(f.t.Rows(UNNEST_TAGS)), "a;b", shape + "so unnest reads the list's elements");
  }
}

FED_TEST(IcebergMirrorListDescribeAdoptsAndTheScanBindsFromTheCachedSchema) {
  MirroredTable f(false, true, LIST_MIRROR_COLUMNS, LIST_MIRROR_FILL);
  NoPushdown(f.t);
  CheckEq(f.t.Described("ath.ice.lifecycle"), LIST_ENGINE_DESCRIBED,
          "DESCRIBE declares the list mirrors as the engine types them: text, uuid and zoned elements");
  Check(f.athena.Submissions().size() == 1 && f.athena.MetadataQueryCount() == 1,
        "through one metadata query: " + f.athena.LastQuery());
  CheckEq(f.Declared(), LIST_ENGINE_DECLARED, "and duckdb_columns shows the adopted list types");
  CheckEq(Joined(f.t.Rows(READ_LIST_TYPED)), LIST_TYPED_ROW, "the whole-table scan reads the lists under them");
  Check(f.athena.Submissions().size() == 2 && f.athena.MetadataQueryCount() == 1,
        "the scan binds from the cached schema and submits only its data query: " + f.athena.LastQuery());
  CheckEq(Joined(f.t.Rows(UNNEST_TAGS)), "a;b", "and reads again through unnest");
  Check(f.athena.Submissions().size() == 3 && f.athena.MetadataQueryCount() == 1, "with no further metadata query");
}

FED_TEST(IcebergMirrorListSecondConnectionReadsTheAdoptedTypes) {
  {
    MirroredTable f(false, true, LIST_MIRROR_COLUMNS, LIST_MIRROR_FILL);
    NoPushdown(f.t);
    CheckEq(f.t.Described("ath.ice.lifecycle"), LIST_ENGINE_DESCRIBED, "the first connection adopts");
    duckdb::Connection second(f.t.db);
    NoPushdownOn(second);
    auto described = second.Query(DESCRIBE_LIFECYCLE);
    Check(!described->HasError() && Joined(RenderRows(*described)) == LIST_ENGINE_DESCRIBED,
          "a second connection describes the adopted list types: " + described->GetError());
    auto rows = second.Query(UNNEST_TAGS);
    Check(!rows->HasError() && Joined(RenderRows(*rows)) == "a;b",
          "and unnests the list the engine declared: " + rows->GetError());
    Check(f.athena.MetadataQueryCount() == 1 && f.athena.Submissions().size() == 2,
          "without a metadata query of its own: " + f.athena.LastQuery());
  }
  {
    MirroredTable f(false, true, LIST_MIRROR_COLUMNS, LIST_MIRROR_FILL);
    duckdb::Connection second(f.t.db);
    NoPushdownOn(second);
    auto rows = second.Query(READ_LIST_TYPED);
    Check(!rows->HasError() && Joined(RenderRows(*rows)) == LIST_TYPED_ROW,
          "a second connection adopts on its own cold bind: " + rows->GetError());
    CheckEq(f.t.Described("ath.ice.lifecycle"), LIST_ENGINE_DESCRIBED,
            "and the first connection then describes what the second adopted");
  }
}

FED_TEST(IcebergMirrorListPushedFragmentUnnestsOnTheEngine) {
  MirroredTable f(false, true, LIST_MIRROR_COLUMNS, LIST_MIRROR_FILL);
  CheckEq(Joined(f.t.Rows(UNNEST_TAGS)), "a;b", "a pushed unnest of the list mirror runs on the engine");
  Check(Contains(f.athena.LastQuery(), "unnest") && !AnyQueryCasts(f.athena),
        "and the shipped fragment names the list column as it is, not cast to text: " + SubmittedQueries(f.athena));
  CheckEq(RowsAndTypes(f.t, READ_LIST_PUSHED), LIST_PUSHED_ROW,
          "a pushed projection of the list mirrors is planned from the adopted entry and reads the engine's types");
  Check(f.athena.MetadataQueryCount() == 1, "through the table's one metadata query: " + SubmittedQueries(f.athena));
}

FED_TEST(IcebergMirrorListColumnLifecycle) {
  MirroredTable f(false, true, LIST_MIRROR_COLUMNS, LIST_MIRROR_FILL);
  f.t.Query("PREPARE p AS SELECT count(*) FROM ath.ice.lifecycle WHERE id > ? AND len(tags) = 2");
  CheckEq(f.t.Scalar("EXECUTE p(0)"), "1", "PREPARE then EXECUTE over the adopted list column");
  CheckEq(f.t.Scalar("EXECUTE p(1)"), "0", "EXECUTE again");
  CheckEq(f.t.Described("ath.ice.lifecycle"), LIST_ENGINE_DESCRIBED, "DESCRIBE answers from the adopted entry");
  Check(!f.t.Rows("EXPLAIN SELECT unnest(tags) FROM ath.ice.lifecycle").empty(), "EXPLAIN binds the adopted scan");
  f.t.Query("SET athena_schema_cache_entries = 0");
  CheckEq(f.t.Scalar("SELECT len(tags) FROM ath.ice.lifecycle"), "2", "a SET between statements, then a read");
  CheckEq(
      f.t.Scalar("SELECT count(*) FROM ath.ice.lifecycle a JOIN ath.ice.lifecycle b USING (id) WHERE a.tags = b.tags"),
      "1", "two scans of the one table in one statement");
  CheckEq(Joined(f.t.Rows(UNNEST_TAGS)), "a;b", "the adopted read repeats");
  f.t.Query("CREATE VIEW lv AS SELECT * FROM ath.ice.lifecycle");
  CheckEq(f.t.Scalar("SELECT typeof(tags) || '|' || typeof(ids) FROM lv"), "VARCHAR[]|UUID[]",
          "a local view over the table binds the adopted list types");
  Check(f.athena.MetadataQueryCount() == 1,
        "all through the table's one metadata query: " + SubmittedQueries(f.athena));
}

FED_TEST(IcebergMirrorCsvListColumnsKeepGlueTypesWhereGetQueryResultsLabelsEveryListArray) {
  MirroredTable f(true, true, LIST_MIRROR_COLUMNS, LIST_MIRROR_FILL);
  NoPushdown(f.t);
  CheckEq(f.t.Described("ath.ice.lifecycle"), LIST_GLUE_DESCRIBED,
          "on the customer-bucket route the type query cannot type a list from its bare array label, so the mirrors "
          "keep Glue's list types");
  Check(f.athena.Submissions().size() == 1 && Contains(f.athena.LastQuery(), "WHERE 1 = 0"),
        "through one type query: " + f.athena.LastQuery());
  CheckEq(RowsAndTypes(f.t, "SELECT tags, ids[1] FROM ath.ice.lifecycle"),
          "[a, b]|" + MIRROR_UUID + "|VARCHAR[];VARCHAR",
          "the CSV scan reads the lists under Glue's element type, the uuid as its text");
  CheckEq(Joined(f.t.Rows(UNNEST_TAGS)), "a;b", "so a local unnest over the whole-table scan reads the elements");
  Pushdown(f.t);
  CheckEq(LocalTypes(f.t, READ_LIST_PUSHED), "VARCHAR[];VARCHAR[]",
          "a pushed projection of the lists plans Glue's types");
  CheckEq(Joined(f.t.Rows(UNNEST_TAGS)), "a;b", "and a pushed unnest ships the list column as it is to the engine");
  Check(!AnyQueryCasts(f.athena), "with no query casting the lists to text: " + SubmittedQueries(f.athena));
}

FED_TEST(IcebergMirrorCsvTypeQueryAdoptsTheListTypesTheEngineSpells) {
  MirroredTable f(true, true, LIST_MIRROR_COLUMNS, LIST_MIRROR_FILL);
  f.athena.override_metadata = true;
  f.athena.metadata = LIST_ENGINE_LABELS;
  NoPushdown(f.t);
  CheckEq(f.t.Described("ath.ice.lifecycle"), LIST_ENGINE_DESCRIBED,
          "when GetQueryResults spells the lists as the engine does, the customer-bucket type query adopts them");
  Check(f.athena.Submissions().size() == 1 && Contains(f.athena.LastQuery(), "WHERE 1 = 0"),
        "through one type query: " + f.athena.LastQuery());
  CheckEq(Joined(f.t.Rows(READ_LIST_TYPED)), LIST_TYPED_ROW,
          "and the CSV scan casts the engine's text to the adopted list types");
  CheckEq(Joined(f.t.Rows(UNNEST_TAGS)), "a;b", "so a local unnest over the whole-table scan reads the elements");
  CheckEq(f.Declared(), LIST_ENGINE_DECLARED, "and the catalog entry carries the list types");
}

FED_TEST(IcebergMirrorForcedPagesRefuseTheWholeTableWithAListMirrorAtBind) {
  MirroredTable f(false, true, LIST_MIRROR_COLUMNS, LIST_MIRROR_FILL);
  f.t.Query("SET athena_result_fetcher = 'GetQueryResults'");
  NoPushdown(f.t);
  auto error = f.t.QueryError("SELECT tags FROM ath.ice.lifecycle");
  Check(Contains(error, "column \"tags\" is VARCHAR[]") && Contains(error, "not decoded into a nested type"),
        "the forced paged route refuses the list mirror at bind as it refuses every Glue-declared nested column: " +
            error);
  error = f.t.QueryError("SELECT id FROM ath.ice.lifecycle");
  Check(Contains(error, "column \"tags\" is VARCHAR[]"),
        "and a projection of the scalar column alone too, because that route reads every declared column: " + error);
  Check(f.athena.Submissions().empty(), "before any query: " + SubmittedQueries(f.athena));
}

FED_TEST(IcebergMirrorListTimeTravelReadAdoptsForItsSnapshotOnly) {
  MirroredTable f(false, true, LIST_MIRROR_COLUMNS, LIST_MIRROR_FILL);
  f.athena.store_query_rewrite = DropTimeTravel;
  NoPushdown(f.t);
  CheckEq(f.t.Scalar("SELECT typeof(tags) || ':' || len(tags) FROM ath.ice.lifecycle AT (VERSION => 1)"), "VARCHAR[]:2",
          "a time-travel read of a marked table adopts the engine's list type for its snapshot");
  CheckEq(f.Declared(), LIST_GLUE_DECLARED, "while the catalog entry keeps the Glue declaration");
  CheckEq(f.t.Scalar("SELECT typeof(tags) || ':' || len(tags) FROM ath.ice.lifecycle"), "VARCHAR[]:2",
          "a current read adopts through its own metadata query");
  CheckEq(f.Declared(), LIST_ENGINE_DECLARED, "into the catalog entry");
}

FED_TEST(IcebergMarkedViewListColumnStaysText) {
  FedTestDB t;
  MockAthena athena(t);
  WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, true);
  athena.AddTable("ice", Table("base", {{"id", "int"}, {"tags", "list<string>"}}),
                  "SELECT 1 AS id, ['a', 'b'] AS tags");
  MockTable view;
  view.name = "v";
  view.columns = {{"id", "int"}, {"tags", "list<string>"}};
  view.table_type = "VIRTUAL_VIEW";
  view.parameters_json = ICEBERG_PARAMETERS;
  athena.AddView("ice", view, "SELECT id, tags FROM ice.base");
  FastPolling(t);
  AttachAthena(t);
  t.Query("CALL enable_logging('athena')");
  CheckEq(RowsAndTypes(t, "SELECT tags FROM ath.ice.v WHERE id = 1"), "[a, b]|VARCHAR",
          "a view Glue stamps with the Iceberg marker keeps the list spelling as text");
  Check(Contains(athena.LastQuery(), "CAST(tags AS VARCHAR)"), "through the text projection: " + athena.LastQuery());
  Check(AnyContains(LogLines(t, "Athena ATTACH: view 'ice.v' declares column 'tags' as 'list<string>'"),
                    "which only an Iceberg table read can type, so the column is declared and read as text"),
        "and the schema load says so of the view");
}

FED_TEST(IcebergMirrorHiveSpelledNestedColumnsTakeTheEngineTypesOnTheFirstScan) {
  for (const bool lossless : {true, false}) {
    const string shape = lossless ? "uuid as arrow.uuid: " : "uuid as spelled text: ";
    MirroredTable f(false, lossless, WIDE_MIRROR_COLUMNS, WIDE_MIRROR_FILL);
    f.t.Query("CALL enable_logging('athena')");
    CheckEq(f.Declared(), WIDE_GLUE_DECLARED,
            shape +
                "before any bind the catalog declares a Hive-spelled array, struct and map holding string or "
                "timestamp nodes as Glue spells them");
    Check(
        AnyContains(LogLines(f.t, "Athena ATTACH: table 'ice.lifecycle' declares column 'mp' as 'map<string,string>'"),
                    "so the engine's first read re-types it"),
        shape + "and the schema load says why");
    NoPushdown(f.t);
    CheckEq(Joined(f.t.Rows(READ_WIDE_TYPED)), WIDE_TYPED_ROW,
            shape + "the whole-table scan reads uuid, zoned, struct and map values under the engine's types");
    CheckEq(f.Declared(), WIDE_ENGINE_DECLARED, shape + "and the catalog entry takes them");
    Check(f.athena.MetadataQueryCount() == 1 && f.athena.Submissions().size() == 2 && !AnyQueryCasts(f.athena),
          shape + "through one metadata query and one data query, neither casting: " + SubmittedQueries(f.athena));
    CheckEq(f.t.Scalar("SELECT st.u = ids[1] FROM ath.ice.lifecycle"), "true",
            shape + "so a struct field and a list element compare as the uuids they are");
  }
}

FED_TEST(IcebergMirrorHiveSpelledNestedDescribeAdoptsAndASecondConnectionReadsThem) {
  MirroredTable f(false, true, WIDE_MIRROR_COLUMNS, WIDE_MIRROR_FILL);
  NoPushdown(f.t);
  CheckEq(f.t.Described("ath.ice.lifecycle"), WIDE_ENGINE_DESCRIBED,
          "DESCRIBE adopts the engine's nested types through the metadata query");
  Check(f.athena.MetadataQueryCount() == 1 && f.athena.Submissions().size() == 1,
        "and nothing else: " + SubmittedQueries(f.athena));
  duckdb::Connection second(f.t.db);
  auto rows = second.Query("SELECT mp['k'], typeof(mp['k']), st.tags FROM ath.ice.lifecycle WHERE id = 1");
  Check(!rows->HasError() && Joined(RenderRows(*rows)) == MIRROR_TIME + "|TIME|[a]",
        "a second connection's pushed read plans the adopted map and struct and reads a time: " + rows->GetError());
  Check(f.athena.MetadataQueryCount() == 1 && f.athena.Submissions().size() == 2,
        "bound from the adopted entry, with its one data query: " + SubmittedQueries(f.athena));
}

FED_TEST(IcebergMirrorCsvTypeQueryAdoptsTheHiveSpelledNestedTypesTheEngineSpells) {
  MirroredTable f(true, true, WIDE_MIRROR_COLUMNS, WIDE_MIRROR_FILL);
  f.athena.override_metadata = true;
  f.athena.metadata = WIDE_ENGINE_LABELS;
  NoPushdown(f.t);
  CheckEq(f.t.Described("ath.ice.lifecycle"), WIDE_ENGINE_DESCRIBED,
          "the customer-bucket type query adopts the uuid list, the zoned list, the struct and the map as the engine "
          "spells them");
  Check(f.athena.Submissions().size() == 1 && Contains(f.athena.LastQuery(), "WHERE 1 = 0"),
        "through one type query: " + f.athena.LastQuery());
  CheckEq(Joined(f.t.Rows(READ_WIDE_TYPED)), WIDE_TYPED_ROW,
          "and the CSV scan casts the engine's text to the adopted nested types");
  CheckEq(f.Declared(), WIDE_ENGINE_DECLARED, "which the catalog entry carries");
}

FED_TEST(IcebergMirrorNullAndEmptyListsReadOnBothRoutes) {
  const string fill = "SELECT 1 AS id, ['a', 'b'] AS tags UNION ALL SELECT 2, [] UNION ALL SELECT 3, NULL";
  for (const bool customer_bucket : {false, true}) {
    const string route = customer_bucket ? "customer-bucket route: " : "Arrow route: ";
    MirroredTable f(customer_bucket, true, {{"id", "int"}, {"tags", "list<string>"}}, fill);
    f.athena.override_metadata = customer_bucket;
    f.athena.metadata = {{"id", "integer"}, {"tags", "VARCHAR[]"}};
    NoPushdown(f.t);
    CheckEq(Joined(f.t.Rows("SELECT id, tags, len(tags) FROM ath.ice.lifecycle ORDER BY id")),
            "1|[a, b]|2;2|[]|0;3|NULL|NULL",
            route + "an empty list and a NULL list arrive as such under the adopted type");
    CheckEq(f.t.Scalar("SELECT count(*) FROM (SELECT unnest(tags) FROM ath.ice.lifecycle)"), "2",
            route + "and unnest yields the two elements of the one filled row");
  }
}

FED_TEST(IcebergMirrorCsvPushedStatementFirstAdoptsThroughTheTypeQuery) {
  MirroredTable f(true, true, LIST_MIRROR_COLUMNS, LIST_MIRROR_FILL);
  f.athena.override_metadata = true;
  f.athena.metadata = LIST_ENGINE_LABELS;
  f.t.Query("CALL enable_logging('athena')");
  CheckEq(RowsAndTypes(f.t, READ_LIST_PUSHED_WHOLE), LIST_PUSHED_WHOLE_ROW,
          "a pushed read before any scan reads the engine's list types");
  CheckEq(f.Declared(), LIST_ENGINE_DECLARED,
          "because the typing bind of the customer-bucket route ran the table's type query for its nested mirrors and "
          "the entry adopted");
  Check(AnyContains(LogLines(f.t, "Athena scan: column ids of lifecycle is VARCHAR[] in the catalog entry"),
                    "UUID[] at the engine, so the entry takes the engine's type") &&
            !AnyContains(LogLines(f.t, "Athena query: the fragment's result types are read from Athena"),
                         "has not read its engine types yet"),
        "so the entry adopted at the typing bind and the fragment was planned locally");
  Check(f.athena.Submissions().size() == 3 && Contains(f.athena.Submissions()[0].query, "WHERE 1 = 0") &&
            !Contains(f.athena.LastQuery(), "WHERE 1 = 0"),
        "through the type query and the two reads' data queries: " + SubmittedQueries(f.athena));
  NoPushdown(f.t);
  CheckEq(Joined(f.t.Rows(UNNEST_TAGS)), "a;b", "and the whole-table scan reads the adopted lists");
  Check(f.athena.Submissions().size() == 4, "with no second type query: " + SubmittedQueries(f.athena));
}

FED_TEST(IcebergMirrorCsvPushedStatementFirstKeepsGlueTypesWhereTheLabelIsBare) {
  MirroredTable f(true, true, WIDE_MIRROR_COLUMNS, WIDE_MIRROR_FILL);
  CheckEq(RowsAndTypes(f.t, "SELECT ids, st.u, len(seen) FROM ath.ice.lifecycle WHERE id = 1"),
          "[" + MIRROR_UUID + "]|" + MIRROR_UUID + "|1|VARCHAR[];VARCHAR;BIGINT",
          "where GetQueryResults labels nested results bare, a pushed read before any scan keeps Glue's array, struct "
          "and list types instead of reading text");
  CheckEq(f.Declared(), WIDE_GLUE_DECLARED, "and the entry keeps them");
  Check(f.athena.Submissions().size() == 3 && Contains(f.athena.Submissions()[0].query, "WHERE 1 = 0"),
        "after the type query the typing bind ran: " + SubmittedQueries(f.athena));
}

FED_TEST(IcebergMirrorCsvHiveSpelledNestedColumnsKeepGlueTypesWhereTheLabelIsBare) {
  MirroredTable f(true, true, WIDE_MIRROR_COLUMNS, WIDE_MIRROR_FILL);
  NoPushdown(f.t);
  CheckEq(f.t.Described("ath.ice.lifecycle"), WIDE_GLUE_DESCRIBED,
          "where GetQueryResults labels nested results bare, the type query leaves Glue's array, struct and map types "
          "in place");
  Check(f.athena.Submissions().size() == 1 && Contains(f.athena.LastQuery(), "WHERE 1 = 0"),
        "through one type query: " + f.athena.LastQuery());
  CheckEq(
      RowsAndTypes(f.t, "SELECT st.u, ids[1], seen[1], mp['k'] FROM ath.ice.lifecycle"),
      MIRROR_UUID + "|" + MIRROR_UUID + "|" + MIRROR_INSTANT + "|" + MIRROR_TIME + "|VARCHAR;VARCHAR;TIMESTAMP;VARCHAR",
      "and the CSV scan reads the struct field, the list elements and the map value under Glue's text and naive "
      "timestamp types");
  Check(!AnyQueryCasts(f.athena), "with no query casting them: " + SubmittedQueries(f.athena));
}

FED_TEST(IcebergMirrorNestedColumnWithoutAStringOrTimestampNodeIsNotProvisional) {
  MirroredTable f(false, true, {{"id", "int"}, {"n", "array<int>"}}, "SELECT 1 AS id, [1, 2] AS n");
  NoPushdown(f.t);
  CheckEq(f.Declared(), "id:INTEGER;n:INTEGER[]", "an integer list on an Iceberg table keeps its Glue type");
  CheckEq(f.t.Scalar("SELECT n[2] FROM ath.ice.lifecycle"), "2", "and reads under it");
  Check(f.athena.MetadataQueryCount() == 0 && f.athena.Submissions().size() == 1,
        "through its data query alone, with no schema query: " + SubmittedQueries(f.athena));
}

FED_TEST(IcebergMirrorForcedPagesReadAStringMirrorTheEngineLabelsNestedAsText) {
  MirroredTable f(false, true, STRING_MIRROR_COLUMNS, STRUCT_FILL);
  f.athena.override_metadata = true;
  f.athena.metadata = {{"id", "integer"}, {"s", "STRUCT(u UUID)"}};
  f.t.Query("SET athena_result_fetcher = 'GetQueryResults'");
  NoPushdown(f.t);
  CheckEq(
      RowsAndTypes(f.t, "SELECT s FROM ath.ice.lifecycle"), "{'u': " + MIRROR_UUID + "}|VARCHAR",
      "a string mirror the engine labels as a struct keeps Glue's scalar type, since adoption keeps a column scalar "
      "or nested as Glue declared it, and the forced paged route reads its text");
  Check(f.athena.Submissions().size() == 3 && Contains(f.athena.Submissions()[0].query, "WHERE 1 = 0"),
        "after the one type query: " + SubmittedQueries(f.athena));
}

FED_TEST(IcebergMirrorCsvScalarLabelForAListMirrorKeepsGluesListType) {
  MirroredTable f(true, true, LIST_MIRROR_COLUMNS, LIST_MIRROR_FILL);
  f.athena.override_metadata = true;
  f.athena.metadata = {{"id", "integer"}, {"tags", "varchar"}, {"ids", "varchar"}, {"seen", "varchar"}};
  f.t.Query("CALL enable_logging('athena')");
  NoPushdown(f.t);
  CheckEq(f.t.Described("ath.ice.lifecycle"), LIST_GLUE_DESCRIBED,
          "a scalar label for a list mirror does not re-declare it, since adoption keeps a column scalar or nested as "
          "Glue declared it, so Glue's list types stay");
  Check(AnyContains(LogLines(f.t,
                             "Athena scan: column tags of lifecycle is VARCHAR[] in the catalog entry and VARCHAR "
                             "at the engine, a different nesting"),
                    string("so the entry keeps Glue's type. ") + SCHEMA_CHANGED_REMEDY +
                        " Otherwise read the table through athena_query."),
        "and the log says why the label was not adopted and names both remedies");
  CheckEq(RowsAndTypes(f.t, "SELECT tags, ids[1] FROM ath.ice.lifecycle"),
          "[a, b]|" + MIRROR_UUID + "|VARCHAR[];VARCHAR",
          "and the CSV scan reads the lists under Glue's element types");
  Check(f.athena.Submissions().size() == 3 && Contains(f.athena.Submissions()[0].query, "WHERE 1 = 0"),
        "through one type query and the two reads: " + SubmittedQueries(f.athena));
  Pushdown(f.t);
  const auto error = f.t.QueryError(READ_LIST_PUSHED_WHOLE);
  Check(Contains(error, "'tags' as VARCHAR, but the plan types it as VARCHAR[]") &&
            Contains(error, SCHEMA_CHANGED_REMEDY),
        "while a pushed read of the list under that scalar label is refused, as every label contradicting the plan "
        "is, naming the cache clear: " +
            error);
}

FED_TEST(IcebergMirrorStreamRefusesAStringMirrorArrivingNested) {
  MirroredTable f(false, true, STRING_MIRROR_COLUMNS, STRUCT_FILL);
  f.t.Query("CALL enable_logging('athena')");
  CheckEq(RowsAndTypes(f.t, "SELECT s FROM ath.ice.lifecycle WHERE id = 1"),
          "{'u': " + MIRROR_UUID + "}|STRUCT(u UUID)",
          "a pushed read of a string mirror the engine streams as a struct is typed from the fragment's own result");
  Check(AnyContains(LogLines(f.t, "Athena query: the fragment's result types are read from Athena"),
                    "Invalid Input error"),
        "the typing bind's failure category is logged when the fragment falls back to the engine's types");
  CheckEq(f.Declared(), "id:INTEGER;s:VARCHAR", "while the catalog entry keeps Glue's scalar type");
  NoPushdown(f.t);
  const char nesting[] =
      "column 's' is declared VARCHAR but arrives as STRUCT(u UUID) over Arrow IPC, a different nesting";
  const auto error = f.t.QueryError("SELECT s FROM ath.ice.lifecycle");
  Check(Contains(error, nesting) && Contains(error, "CALL athena_clear_cache(), then run the query again") &&
            !Contains(error, "without pushdown"),
        "and the whole-table scan is refused instead of re-declaring the column, since adoption keeps a column scalar "
        "or nested as Glue declared it, with a message that names the remedy: " +
            error);
  Check(Contains(f.t.QueryError("DESCRIBE ath.ice.lifecycle"), nesting), "as is DESCRIBE, which binds the same scan");
  Check(Contains(f.t.QueryError("SELECT id FROM ath.ice.lifecycle"), nesting),
        "as is a projection of the unaffected column, since the scan reads every declared column");
  duckdb::Connection second(f.t.db);
  NoPushdownOn(second);
  auto other = second.Query("SELECT s FROM ath.ice.lifecycle");
  Check(other->HasError() && Contains(other->GetError(), nesting),
        "and a second connection binding the same entry is refused the same way: " + other->GetError());
}

FED_TEST(IcebergMirrorStreamClearCacheRecoversARefusedEntry) {
  MirroredTable f(false, true, STRING_MIRROR_COLUMNS, STRUCT_FILL);
  f.t.Query("PREPARE q AS SELECT s FROM ath.ice.lifecycle WHERE id = ?");
  CheckEq(RowsAndTypes(f.t, "EXECUTE q(1)"), STRUCT_ROW_TYPED,
          "a prepared pushed read of a string mirror arriving as a struct answers from the engine");
  NoPushdown(f.t);
  Check(Contains(f.t.QueryError("SELECT s FROM ath.ice.lifecycle"), "a different nesting"),
        "while the whole-table scan is refused");
  RelistColumns(f.athena, STRUCT_MIRROR_COLUMNS);
  f.t.Query("CALL athena_clear_cache()");
  CheckEq(f.t.Described("ath.ice.lifecycle"), "id|INTEGER;s|STRUCT(u UUID)",
          "once Glue spells the struct, CALL athena_clear_cache() re-lists the table and the next bind adopts");
  CheckEq(RowsAndTypes(f.t, "SELECT s FROM ath.ice.lifecycle"), STRUCT_ROW_TYPED, "the whole-table scan reads");
  Pushdown(f.t);
  CheckEq(RowsAndTypes(f.t, "EXECUTE q(1)"), STRUCT_ROW_TYPED,
          "and the statement prepared before the clear executes under the new type");
}

FED_TEST(IcebergMirrorStreamReadsASnapshotArrivingNestedWithTheSnapshotsOwnTypes) {
  MirroredTable f(false, true, STRING_MIRROR_COLUMNS, STRUCT_FILL);
  f.athena.store_query_rewrite = DropTimeTravel;
  NoPushdown(f.t);
  CheckEq(
      RowsAndTypes(f.t, "SELECT s FROM ath.ice.lifecycle AT (VERSION => 1)"), STRUCT_ROW_TYPED,
      "a snapshot read of a string mirror arriving as a struct is typed from the snapshot's own columns and answers");
  Pushdown(f.t);
  CheckEq(RowsAndTypes(f.t, "SELECT s FROM ath.ice.lifecycle AT (VERSION => 1) WHERE id = 1"), STRUCT_ROW_TYPED,
          "while a pushed snapshot read answers from the engine");
}

FED_TEST(IcebergMirrorWarmRecreationBehindTheListingBehavesAsBefore) {
  for (const bool customer_bucket : {false, true}) {
    const string route = customer_bucket ? "customer bucket: " : "managed results: ";
    MirroredTable f(customer_bucket, true, STRING_MIRROR_COLUMNS, "SELECT 1 AS id, 'plain' AS s");
    f.t.Query("CALL enable_logging('athena')");
    NoPushdown(f.t);
    CheckEq(f.t.Described("ath.ice.lifecycle"), "id|INTEGER;s|VARCHAR",
            route + "a read types the entry before the table changes");
    RecreateBehindTheListing(f.athena, STRUCT_MIRROR_COLUMNS, STRUCT_FILL);
    CheckEq(f.t.Described("ath.ice.lifecycle"), "id|INTEGER;s|VARCHAR",
            route + "DESCRIBE answers the cached declaration after the table is recreated behind the listing");
    if (customer_bucket) {
      CheckEq(RowsAndTypes(f.t, "SELECT s FROM ath.ice.lifecycle"), STRUCT_ROW_AS_TEXT,
              route + "the CSV scan reads the struct's text under the stale type");
    } else {
      const auto error = f.t.QueryError("SELECT s FROM ath.ice.lifecycle");
      Check(
          Contains(error, "planned with 's' VARCHAR") && Contains(error, "CALL athena_clear_cache()"),
          route + "the stream scan is refused at execution by the planned-type check, as before this change: " + error);
    }
    Check(LogLines(f.t, "Athena scan: column s of lifecycle").empty(),
          route + "with no type query and no guard decision, since the entry was typed already");
    f.t.Query("CALL athena_clear_cache()");
    CheckEq(f.t.Described("ath.ice.lifecycle"),
            customer_bucket ? "id|INTEGER;s|STRUCT(u VARCHAR)" : "id|INTEGER;s|STRUCT(u UUID)",
            route + "and CALL athena_clear_cache() re-lists the struct");
  }
}

FED_TEST(IcebergMirrorForcedPagesWarmEntryRelabelledNestedReadsText) {
  MirroredTable f(false, true, STRING_MIRROR_COLUMNS, "SELECT 1 AS id, 'plain' AS s");
  f.t.Query("SET athena_result_fetcher = 'GetQueryResults'");
  NoPushdown(f.t);
  CheckEq(RowsAndTypes(f.t, "SELECT s FROM ath.ice.lifecycle"), "plain|VARCHAR",
          "the forced paged route types and reads the entry first");
  RecreateBehindTheListing(f.athena, STRUCT_MIRROR_COLUMNS, STRUCT_FILL);
  f.athena.override_metadata = true;
  f.athena.metadata = {{"id", "integer"}, {"s", "STRUCT(u UUID)"}};
  CheckEq(RowsAndTypes(f.t, "SELECT s FROM ath.ice.lifecycle"), STRUCT_ROW_AS_TEXT,
          "after the table is recreated behind the listing and the engine labels the column a struct, the typed entry "
          "still reads the struct's text");
  CheckEq(f.t.Described("ath.ice.lifecycle"), "id|INTEGER;s|VARCHAR", "under the cached scalar type");
}

FED_TEST(IcebergMirrorStreamRefusesANestedArrivalForAColumnKeptOnTheForcedRoute) {
  MirroredTable f(false, true, {{"id", "int"}, {"u", "string"}, {"s", "string"}},
                  "SELECT 1 AS id, '" + MIRROR_UUID + "'::UUID AS u, {'u': '" + MIRROR_UUID + "'::UUID} AS s");
  f.athena.override_metadata = true;
  f.athena.metadata = {{"id", "integer"}, {"u", "uuid"}, {"s", "STRUCT(u UUID)"}};
  f.t.Query("SET athena_result_fetcher = 'GetQueryResults'");
  NoPushdown(f.t);
  CheckEq(f.t.Described("ath.ice.lifecycle"), "id|INTEGER;u|UUID;s|VARCHAR",
          "the forced paged route adopts the uuid and keeps the string the engine labels a struct");
  f.t.Query("RESET athena_result_fetcher");
  f.athena.override_metadata = false;
  const auto error = f.t.QueryError("SELECT s FROM ath.ice.lifecycle");
  Check(Contains(error,
                 "column 's' is declared VARCHAR but arrives as STRUCT(u UUID) over Arrow IPC, a different "
                 "nesting") &&
            Contains(error, "CALL athena_clear_cache()"),
        "and the stream route, read next on the typed entry, refuses the struct arriving for the kept column with the "
        "nesting message: " +
            error);
}

FED_TEST(IcebergMirrorStreamRefusesAListMirrorArrivingScalar) {
  MirroredTable f(false, true, LIST_MIRROR_COLUMNS,
                  "SELECT 1 AS id, 'a' AS tags, '" + MIRROR_UUID + "' AS ids, '" + MIRROR_INSTANT + "' AS seen");
  CheckEq(RowsAndTypes(f.t, READ_LIST_PUSHED), "a|" + MIRROR_UUID + "|VARCHAR;VARCHAR",
          "a pushed read of list mirrors the engine streams as scalars is typed from the fragment's own result");
  CheckEq(f.Declared(), LIST_GLUE_DECLARED, "while the catalog entry keeps Glue's list types");
  NoPushdown(f.t);
  const auto error = f.t.QueryError("SELECT tags FROM ath.ice.lifecycle");
  Check(
      Contains(error, "column 'tags' is declared VARCHAR[] but arrives as VARCHAR over Arrow IPC, a different nesting"),
      "and the whole-table scan is refused instead of re-declaring the column: " + error);
}

FED_TEST(IcebergMirrorCsvListMirrorArrivingScalarFailsItsReadsNamingTheRemedy) {
  MirroredTable f(true, true, LIST_MIRROR_COLUMNS,
                  "SELECT 1 AS id, 'a' AS tags, '" + MIRROR_UUID + "' AS ids, '" + MIRROR_INSTANT + "' AS seen");
  NoPushdown(f.t);
  CheckEq(f.t.Described("ath.ice.lifecycle"), LIST_GLUE_DESCRIBED,
          "list mirrors the engine labels as scalars keep Glue's list types on the file route");
  const auto error = f.t.QueryError("SELECT tags FROM ath.ice.lifecycle");
  Check(Contains(error, "column \"tags\" could not be read as VARCHAR[]") && Contains(error, SCHEMA_CHANGED_REMEDY),
        "so the whole-table scan fails the cast of the scalar text and names the cache clear: " + error);
  Pushdown(f.t);
  const auto pushed = f.t.QueryError(READ_LIST_PUSHED_WHOLE);
  Check(Contains(pushed, "'tags' as VARCHAR, but the plan types it as VARCHAR[]") &&
            Contains(pushed, SCHEMA_CHANGED_REMEDY),
        "and the pushed read is refused by the plan check, which names the cache clear too: " + pushed);
  RelistColumns(f.athena, {{"id", "int"}, {"tags", "string"}, {"ids", "string"}, {"seen", "string"}});
  f.t.Query("CALL athena_clear_cache()");
  CheckEq(RowsAndTypes(f.t, "SELECT tags, ids FROM ath.ice.lifecycle WHERE id = 1"),
          "a|" + MIRROR_UUID + "|VARCHAR;VARCHAR",
          "and once the listing declares the scalars, CALL athena_clear_cache() recovers the read");
}

FED_TEST(IcebergMirrorAMapArrivingForAStringIsRefusedOnTheStreamRouteAndKeptOnTheFileRoute) {
  const string fill = "SELECT 1 AS id, MAP {'k': '" + MIRROR_UUID + "'::UUID} AS s";
  MirroredTable stream(false, true, STRING_MIRROR_COLUMNS, fill);
  NoPushdown(stream.t);
  const auto error = stream.t.QueryError("SELECT s FROM ath.ice.lifecycle");
  Check(Contains(error,
                 "column 's' is declared VARCHAR but arrives as MAP(VARCHAR, UUID) over Arrow IPC, a different "
                 "nesting"),
        "a map arriving for a string mirror is refused on the stream route, as a struct is: " + error);
  MirroredTable file(true, true, STRING_MIRROR_COLUMNS, fill);
  file.athena.override_metadata = true;
  file.athena.metadata = {{"id", "integer"}, {"s", "MAP(VARCHAR, UUID)"}};
  NoPushdown(file.t);
  CheckEq(file.t.Described("ath.ice.lifecycle"), "id|INTEGER;s|VARCHAR",
          "while the file route keeps Glue's scalar type under the engine's map label");
  const auto row = RowsAndTypes(file.t, "SELECT s FROM ath.ice.lifecycle");
  Check(Contains(row, MIRROR_UUID) && Contains(row, "|VARCHAR"), "and reads the map's text: " + row);
}

FED_TEST(IcebergMirrorAStructMirrorArrivingAsAListStillAdoptsOnBothRoutes) {
  const string fill = "SELECT 1 AS id, ['" + MIRROR_UUID + "'::UUID] AS s";
  const string row = "[" + MIRROR_UUID + "]|UUID[]";
  MirroredTable stream(false, true, STRUCT_MIRROR_COLUMNS, fill);
  NoPushdown(stream.t);
  CheckEq(RowsAndTypes(stream.t, "SELECT s FROM ath.ice.lifecycle"), row,
          "a struct mirror the engine streams as a list re-declares as the list, since only a column's top-level "
          "nesting is guarded");
  CheckEq(stream.Declared(), "id:INTEGER;s:UUID[]", "in the catalog entry too");
  MirroredTable file(true, true, STRUCT_MIRROR_COLUMNS, fill);
  file.athena.override_metadata = true;
  file.athena.metadata = {{"id", "integer"}, {"s", "UUID[]"}};
  NoPushdown(file.t);
  CheckEq(RowsAndTypes(file.t, "SELECT s FROM ath.ice.lifecycle"), row,
          "and the file route adopts the engine's list label the same way");
}

namespace {

const duckdb::vector<MockColumn> CREATED_COLUMNS = {
    {"id", "int"}, {"tm", "string"}, {"u", "string"}, {"ts", "timestamp"}};
const string CREATED_FILL = "SELECT 1 AS id, TIME '" + MIRROR_TIME + "' AS tm, '" + MIRROR_UUID +
                            "'::UUID AS u, TIMESTAMPTZ '" + MIRROR_INSTANT + "+00' AS ts";
const char CREATE_TYPED[] =
    "CREATE TABLE ath.ice.created (id INTEGER, tm TIME, u UUID, ts TIMESTAMPTZ) WITH (type = 'ICEBERG', "
    "location = 's3://bucket/prefix/')";
const char SHOWN_CREATED[] = "SELECT column_name || '|' || column_type FROM pragma_show('ath.ice.created')";
const char CREATED_ENGINE[] = "id|INTEGER;tm|TIME;u|UUID;ts|TIMESTAMP WITH TIME ZONE";
const char CREATED_GLUE[] = "id|INTEGER;tm|VARCHAR;u|VARCHAR;ts|TIMESTAMP";

struct CreatedTable {
  explicit CreatedTable(bool customer_bucket, duckdb::vector<MockColumn> columns = CREATED_COLUMNS,
                        string fill_p = CREATED_FILL, const string &parameters = ICEBERG_PARAMETERS)
      : f(customer_bucket), fill(std::move(fill_p)) {
    f.athena.accept_writes = true;
    f.t.Query("CALL enable_logging('athena')");
    table.name = "created";
    table.columns = std::move(columns);
    table.parameters_json = parameters;
    f.athena.on_rpc = [this](const string &op, const RecordedRequest &request) {
      if (op == "GetQueryResults") {
        const auto query = QueryOf(MockAthena::Field(request.body, "QueryExecutionId"));
        f.athena.query_results_body = IsDdl(query) ? count_body : "";
        return;
      }
      if (op != "StartQueryExecution") {
        return;
      }
      const bool ddl = IsDdl(request.body);
      if (ddl && list_created && !listed.count(table.name)) {
        f.athena.AddTable("ice", table, fill);
        listed.insert(table.name);
      }
      f.athena.force_state = !ddl && fail_type_query ? "FAILED" : "";
      f.athena.force_reason = !ddl && fail_type_query ? "service outage" : "";
      if (!ddl && during_type_query) {
        auto hook = std::move(during_type_query);
        during_type_query = nullptr;
        hook();
      }
    };
    f.athena.rewrite_stream = [this](const string &query, const string &bytes) {
      return IsDdl(query) ? f.athena.StoreIpc("SELECT 1::BIGINT AS Count") : bytes;
    };
    f.athena.on_s3 = [this](const RecordedRequest &request) {
      const auto at = request.path.find("qid-");
      const auto id = at == string::npos ? string() : request.path.substr(at, request.path.find('.', at) - at);
      f.athena.csv_body = IsDdl(QueryOf(id)) ? "\"Count\"\n\"1\"\n" : "";
    };
  }

  static bool IsDdl(const string &text) {
    return Contains(text, "CREATE TABLE") || Contains(text, "ALTER TABLE") || Contains(text, "DROP TABLE");
  }

  string QueryOf(const string &id) {
    for (const auto &submission : f.athena.Submissions()) {
      if (submission.id == id) {
        return submission.query;
      }
    }
    return string();
  }
  ~CreatedTable() {
    f.athena.on_rpc = nullptr;
    f.athena.on_s3 = nullptr;
  }

  string Ddl(const string &sql = CREATE_TYPED) {
    auto result = f.t.con.Query(sql);
    return result->HasError() ? result->GetError() : string();
  }
  string Shown() { return Joined(f.t.Rows(SHOWN_CREATED)); }
  idx_t Submitted() { return f.athena.Submissions().size(); }

  MirroredTable f;
  MockTable table;
  string fill;
  string count_body = MockAthena::QueryResultsJson(0, {{"Count", "bigint", 19, 0}}, {{"Count"}, {"1"}});
  bool fail_type_query = false;
  bool list_created = true;
  std::set<string> listed;
  std::function<void()> during_type_query;
};

}

FED_TEST(IcebergTableCreatedThroughTheCatalogListsTheEngineTypesBeforeAnyBind) {
  for (const bool customer_bucket : {false, true}) {
    const string route = customer_bucket ? "customer bucket: " : "managed results: ";
    CreatedTable c(customer_bucket);
    CheckEq(c.Ddl(), "", route + "CREATE TABLE of an Iceberg table with mirrored columns runs");
    const auto submitted = c.f.athena.Submissions();
    const bool typed =
        submitted.size() == 2 && Contains(submitted[0].query, "CREATE TABLE") &&
        (customer_bucket ? Contains(submitted[1].query, "WHERE 1 = 0") : c.f.athena.MetadataQueryCount() == 1);
    Check(typed,
          route + "the DDL submits itself and one type query of the created table: " + SubmittedQueries(c.f.athena));
    CheckEq(c.Shown(), CREATED_ENGINE, route + "pragma_show lists the engine's types right after the DDL");
    CheckEq(DeclaredColumns(c.f.t, "created"), "id:INTEGER;tm:TIME;u:UUID;ts:TIMESTAMP WITH TIME ZONE",
            route + "and so does duckdb_columns");
    Check(c.Submitted() == 2, route + "without another submission: " + SubmittedQueries(c.f.athena));
    NoPushdown(c.f.t);
    CheckEq(Joined(c.f.t.Rows("SELECT typeof(tm) || ':' || tm, typeof(u), typeof(ts) FROM ath.ice.created")),
            "TIME:" + MIRROR_TIME + "|UUID|TIMESTAMP WITH TIME ZONE", route + "a scan reads under the adopted types");
    Check(c.Submitted() == 3, route + "through its data query alone: " + SubmittedQueries(c.f.athena));
  }
}

FED_TEST(CatalogCreateTableWithOnlyNestedMirrorsListsEngineTypesBeforeAnyBind) {
  struct NestedColumn {
    string glue;
    string type;
    string value;
  };
  const std::vector<NestedColumn> cases = {{"list<string>", "TIME[]", "[TIME '" + MIRROR_TIME + "']"},
                                           {"list<list<string>>", "UUID[][]", "[['" + MIRROR_UUID + "'::UUID]]"},
                                           {"struct<u:string>", "STRUCT(u UUID)", "{'u': '" + MIRROR_UUID + "'::UUID}"},
                                           {"map<string,timestamp>", "MAP(VARCHAR, TIMESTAMP WITH TIME ZONE)",
                                            "map(['k'], [TIMESTAMPTZ '" + MIRROR_INSTANT + "+00'])"}};
  for (const bool customer_bucket : {false, true}) {
    for (const auto &column : cases) {
      const string route = string(customer_bucket ? "customer bucket, " : "managed results, ") + column.type + ": ";
      CreatedTable c(customer_bucket, {{"v", column.glue}}, "SELECT " + column.value + " AS v");
      c.f.athena.override_metadata = customer_bucket;
      c.f.athena.metadata = {{"v", column.type}};
      CheckEq(c.Ddl("CREATE TABLE ath.ice.created (v " + column.type +
                    ") WITH (type = 'ICEBERG', location = 's3://bucket/prefix/')"),
              "", route + "CREATE TABLE succeeds");
      Check(c.Submitted() == 2, route + "the DDL runs one type query: " + SubmittedQueries(c.f.athena));
      CheckEq(c.Shown(), "v|" + column.type, route + "the column list already has the engine type");
      Check(c.Submitted() == 2, route + "the column listing submits no query");
      NoPushdown(c.f.t);
      CheckEq(Joined(c.f.t.Rows("SELECT typeof(v), v IS NOT NULL FROM ath.ice.created")), column.type + "|true",
              route + "the scan uses the discovered nested type");
      Check(c.Submitted() == 3, route + "the scan submits only its data query: " + SubmittedQueries(c.f.athena));
    }
  }
}

FED_TEST(CatalogCreateTableWithOnlyOrdinaryNestedTypesSubmitsNoTypeQuery) {
  for (const bool customer_bucket : {false, true}) {
    const string route = customer_bucket ? "customer bucket: " : "managed results: ";
    CreatedTable c(customer_bucket, {{"l", "list<int>"}, {"s", "struct<v:string>"}, {"m", "map<string,bigint>"}},
                   "SELECT [1] AS l, {'v': 'plain'} AS s, map(['k'], [1::BIGINT]) AS m");
    const auto loads = c.f.athena.Count("ListTableMetadata");
    CheckEq(c.Ddl("CREATE TABLE ath.ice.created (l INTEGER[], s STRUCT(v VARCHAR), m MAP(VARCHAR, BIGINT)) "
                  "WITH (type = 'ICEBERG', location = 's3://bucket/prefix/')"),
            "", route + "CREATE TABLE of ordinary nested types succeeds");
    Check(c.Submitted() == 1, route + "only the DDL is submitted: " + SubmittedQueries(c.f.athena));
    Check(c.f.athena.Count("ListTableMetadata") == loads, route + "the DDL does not load the schema");
    CheckEq(c.Shown(), "l|INTEGER[];s|STRUCT(v VARCHAR);m|MAP(VARCHAR, BIGINT)",
            route + "the column list keeps the declared types");
    Check(c.Submitted() == 1, route + "the column listing submits no query");
  }
}

FED_TEST(CatalogCreateTableWhoseGlueTypesAllPlanSubmitsNoTypeQuery) {
  for (const bool customer_bucket : {false, true}) {
    const string route = customer_bucket ? "customer bucket: " : "managed results: ";
    {
      CreatedTable c(customer_bucket, {{"id", "int"}}, "SELECT 1 AS id");
      const auto loads = c.f.athena.Count("ListTableMetadata");
      CheckEq(c.Ddl("CREATE TABLE ath.ice.created (id INTEGER) WITH (type = 'ICEBERG', location = "
                    "'s3://bucket/prefix/')"),
              "", route + "CREATE TABLE of an Iceberg table whose Glue types all plan runs");
      Check(c.Submitted() == 1, route + "and asks the engine nothing: " + SubmittedQueries(c.f.athena));
      Check(c.f.athena.Count("ListTableMetadata") == loads, route + "and reads no table listing for it");
      CheckEq(c.Shown(), "id|INTEGER", route + "pragma_show lists the Glue declaration");
    }
    {
      CreatedTable c(customer_bucket, {{"id", "int"}, {"v", "string"}, {"ts", "timestamp"}},
                     "SELECT 1 AS id, 'plain' AS v, TIMESTAMP '" + MIRROR_INSTANT + "' AS ts", "");
      const auto loads = c.f.athena.Count("ListTableMetadata");
      CheckEq(c.Ddl("CREATE TABLE ath.ice.created (id INTEGER, v VARCHAR, ts TIMESTAMP) WITH (type = 'HIVE', "
                    "location = 's3://bucket/prefix/')"),
              "", route + "CREATE TABLE of a Hive table with string and timestamp columns runs");
      Check(c.Submitted() == 1, route + "and asks the engine nothing: " + SubmittedQueries(c.f.athena));
      Check(c.f.athena.Count("ListTableMetadata") == loads, route + "and reads no table listing for it");
      CheckEq(c.Shown(), "id|INTEGER;v|VARCHAR;ts|TIMESTAMP", route + "pragma_show lists the Glue declaration");
      Check(c.Submitted() == 1, route + "which costs no submission");
    }
  }
}

FED_TEST(CatalogCreateTableSurvivesAFailedTypeQueryAndRetriesAtTheNextBind) {
  for (const bool customer_bucket : {false, true}) {
    const string route = customer_bucket ? "customer bucket: " : "managed results: ";
    CreatedTable c(customer_bucket);
    c.fail_type_query = true;
    CheckEq(c.Ddl(), "", route + "CREATE TABLE answers although the type query fails");
    Check(c.Submitted() == 2, route + "after one failed type query: " + SubmittedQueries(c.f.athena));
    CheckEq(c.Shown(), CREATED_GLUE, route + "the table keeps its Glue declaration");
    const string logged = customer_bucket ? "Athena: could not resolve column types for table created"
                                          : "Athena query: execution qid-1 ran, but the column types of ice.created "
                                            "could not be read from the engine";
    Check(!LogLines(c.f.t, logged).empty(), route + "and the failure is logged as: " + logged);
    c.fail_type_query = false;
    CheckEq(c.f.t.Described("ath.ice.created"), CREATED_ENGINE,
            route + "the next bind runs the type query again and adopts the engine's types");
    Check(c.Submitted() == 3, route + "through a fresh type query: " + SubmittedQueries(c.f.athena));
  }
}

FED_TEST(IcebergTableCreatedAsSelectThroughTheCatalogListsTheEngineTypesBeforeAnyBind) {
  for (const bool customer_bucket : {false, true}) {
    const string route = customer_bucket ? "customer bucket: " : "managed results: ";
    CreatedTable c(customer_bucket, {{"id", "int"}, {"tm", "string"}},
                   "SELECT 1 AS id, TIME '" + MIRROR_TIME + "' AS tm");
    auto result = c.f.t.con.Query(
        "CREATE TABLE ath.ice.created WITH (type = 'ICEBERG', location = "
        "'s3://bucket/prefix/') AS SELECT 1 AS id, TIME '" +
        MIRROR_TIME + "' AS tm");
    Check(!result->HasError() && Joined(RenderRows(*result)) == "1",
          route + "CTAS through the catalog answers its Count row: " + result->GetError());
    const auto submitted = c.f.athena.Submissions();
    const bool typed =
        submitted.size() == 2 && Contains(submitted[0].query, "CREATE TABLE") &&
        Contains(submitted[0].query, "AS SELECT") &&
        (customer_bucket ? Contains(submitted[1].query, "WHERE 1 = 0") : c.f.athena.MetadataQueryCount() == 1);
    Check(typed,
          route + "the CTAS submits itself and one type query of the created table: " + SubmittedQueries(c.f.athena));
    CheckEq(c.Shown(), "id|INTEGER;tm|TIME", route + "pragma_show lists the engine's types right after the CTAS");
    Check(c.Submitted() == 2, route + "without another submission: " + SubmittedQueries(c.f.athena));
  }
}

FED_TEST(ConditionalCtasReadsTheTypesOfTheTableItRecreates) {
  for (const bool customer_bucket : {false, true}) {
    const string route = customer_bucket ? "customer bucket: " : "managed results: ";
    CreatedTable c(customer_bucket, {{"id", "int"}, {"tm", "string"}},
                   "SELECT 1 AS id, TIME '" + MIRROR_TIME + "' AS tm");
    c.f.athena.AddTable("ice", c.table, c.fill);
    c.listed.insert(c.table.name);
    CheckEq(c.f.t.Described("ath.ice.created"), "id|INTEGER;tm|TIME", route + "the original table is typed");
    c.f.athena.DropTable("ice", "created");
    c.f.athena.Gen("DROP TABLE ice.created");
    c.listed.erase(c.table.name);
    c.fill = "SELECT 1 AS id, 'plain' AS tm";
    const auto submitted = c.Submitted();
    CheckEq(c.Ddl("CREATE TABLE IF NOT EXISTS ath.ice.created WITH (type = 'ICEBERG', "
                  "location = 's3://bucket/prefix/') AS SELECT 1 AS id, 'plain' AS tm"),
            "", route + "conditional CTAS creates the replacement");
    Check(c.listed.count(c.table.name) == 1, route + "the DDL created the absent table");
    CheckEq(c.Shown(), "id|INTEGER;tm|VARCHAR", route + "the replacement lists its actual types");
    Check(c.Submitted() == submitted + 2, route + "the CTAS submits its DDL and one type query");
    NoPushdown(c.f.t);
    auto read = c.f.t.con.Query("SELECT tm, typeof(tm) FROM ath.ice.created");
    Check(!read->HasError(), route + "the replacement scans successfully: " + read->GetError());
    if (!read->HasError()) {
      CheckEq(Joined(RenderRows(*read)), "plain|VARCHAR", route + "the replacement scans as text");
    }
  }
}

FED_TEST(ConditionalCtasKeepsTheActualTypesWhenTheTableAlreadyExists) {
  for (const bool customer_bucket : {false, true}) {
    const string route = customer_bucket ? "customer bucket: " : "managed results: ";
    CreatedTable c(customer_bucket);
    c.f.athena.AddTable("ice", c.table, c.fill);
    c.listed.insert(c.table.name);
    CheckEq(c.f.t.Described("ath.ice.created"), CREATED_ENGINE, route + "the existing table is typed");
    const auto submitted = c.Submitted();
    CheckEq(c.Ddl("CREATE TABLE IF NOT EXISTS ath.ice.created WITH (type = 'ICEBERG', "
                  "location = 's3://bucket/prefix/') AS SELECT 1 AS id, 'plain' AS tm"),
            "", route + "conditional CTAS of an existing table completes");
    CheckEq(c.Shown(), CREATED_ENGINE, route + "the existing table keeps its actual types");
    Check(c.Submitted() == submitted + 2, route + "the CTAS checks the actual table instead of its SELECT types");
    NoPushdown(c.f.t);
    CheckEq(RowsAndTypes(c.f.t, "SELECT tm FROM ath.ice.created"), MIRROR_TIME + "|TIME",
            route + "the existing table still scans as TIME");
  }
}

FED_TEST(ConditionalCreateRechecksAChangedNestedDeclarationBesideAnUnchangedScalarMirror) {
  for (const bool to_uuid : {false, true}) {
    const string nested_type = to_uuid ? "UUID[]" : "VARCHAR[]";
    const string value = to_uuid ? MIRROR_UUID : "plain";
    CreatedTable c(false, {{"id", "int"}, {"tm", "string"}, {"n", "list<string>"}},
                   "SELECT 1 AS id, TIME '" + MIRROR_TIME + "' AS tm, [TIME '" + MIRROR_TIME + "'] AS n");
    c.f.athena.AddTable("ice", c.table, c.fill);
    c.listed.insert(c.table.name);
    CheckEq(c.f.t.Described("ath.ice.created"), "id|INTEGER;tm|TIME;n|TIME[]", "the original nested type is known");
    c.f.athena.Gen("CREATE OR REPLACE TABLE ice.created AS SELECT 1 AS id, TIME '" + MIRROR_TIME + "' AS tm, ['" +
                   value + "']::" + nested_type + " AS n");
    const auto submitted = c.Submitted();
    CheckEq(c.Ddl("CREATE TABLE IF NOT EXISTS ath.ice.created (id INTEGER, tm TIME, n " + nested_type +
                  ") WITH (type = 'ICEBERG', location = 's3://bucket/prefix/')"),
            "", "conditional CREATE completes after an external replacement");
    Check(c.Submitted() == submitted + 2, "the changed nested declaration requires a fresh type query");
    CheckEq(c.Shown(), "id|INTEGER;tm|TIME;n|" + nested_type, "the nested column takes the replacement's type");
    NoPushdown(c.f.t);
    auto rows = c.f.t.con.Query("SELECT n[1], typeof(n), typeof(tm) FROM ath.ice.created");
    Check(!rows->HasError(), "the replacement nested value scans successfully: " + rows->GetError());
    if (!rows->HasError()) {
      CheckEq(Joined(RenderRows(*rows)), value + "|" + nested_type + "|TIME", "the scan uses the current element type");
    }
  }
}

FED_TEST(ForcedGetQueryResultsFetcherLeavesCreatedNestedTableTypingForAnAvailableRoute) {
  CreatedTable c(false, {{"id", "int"}, {"tm", "string"}, {"l", "array<int>"}},
                 "SELECT 1 AS id, TIME '" + MIRROR_TIME + "' AS tm, [1] AS l");
  c.f.t.Query(string("SET ") + duckdb::FederationSettingName::RESULT_FETCHER + " = 'GetQueryResults'");
  CheckEq(c.Ddl("CREATE TABLE ath.ice.created (id INTEGER, tm TIME, l INTEGER[]) WITH (type = 'ICEBERG', "
                "location = 's3://bucket/prefix/')"),
          "", "CREATE TABLE runs under the forced GetQueryResults fetcher");
  const auto submitted = c.f.athena.Submissions();
  Check(submitted.size() == 1, "the unsupported nested route submits the DDL alone: " + SubmittedQueries(c.f.athena));
  CheckEq(c.Shown(), "id|INTEGER;tm|VARCHAR;l|INTEGER[]", "the completed DDL leaves the Glue types in place");
  Check(!LogLines(
             c.f.t,
             "Athena query: execution qid-1 ran, but the column types of ice.created could not be read from the engine")
             .empty(),
        "the unavailable type discovery is logged");
  c.f.t.Query("RESET athena_result_fetcher");
  NoPushdown(c.f.t);
  CheckEq(RowsAndTypes(c.f.t, "SELECT tm, l FROM ath.ice.created"), MIRROR_TIME + "|[1]|TIME;INTEGER[]",
          "the default route discovers the engine types and reads the created table");
  CheckEq(c.Shown(), "id|INTEGER;tm|TIME;l|INTEGER[]", "the successful scan publishes the engine types");
}

FED_TEST(ARelistDuringTheTypeQueryStillLeavesTheCreatedTableTyped) {
  for (const bool customer_bucket : {false, true}) {
    for (const char *relist :
         {"CREATE SCHEMA ath.late", "SELECT id FROM ath.late.t", "CREATE TABLE ath.ice.other (id INTEGER)"}) {
      const string route = string(customer_bucket ? "customer bucket, " : "managed results, ") + relist + ": ";
      const bool same_database = Contains(relist, "ath.ice.");
      CreatedTable c(customer_bucket);
      duckdb::Connection second(c.f.t.db);
      bool relisted = false;
      c.during_type_query = [&] {
        relisted = true;
        MockTable other;
        other.name = same_database ? "other" : "t";
        other.columns = {{"id", "int"}};
        c.f.athena.AddTable(same_database ? "ice" : "late", other, "SELECT 1 AS id");
        auto result = second.Query(relist);
        Check(!result->HasError(),
              route + "the second connection relists the catalog during the type query: " + result->GetError());
      };
      CheckEq(c.Ddl(), "", route + "CREATE TABLE runs");
      Check(relisted, route + "the relist happened inside the type query");
      Check(c.Submitted() == (same_database ? 4 : 3),
            route + "only a relist that replaces the table entry needs another type query: " +
                SubmittedQueries(c.f.athena));
      CheckEq(c.Shown(), CREATED_ENGINE,
              route + "pragma_show lists the engine's types in the listing published during the type query");
      CheckEq(DeclaredColumns(c.f.t, "created"), "id:INTEGER;tm:TIME;u:UUID;ts:TIMESTAMP WITH TIME ZONE",
              route + "and so does duckdb_columns");
    }
  }
}

FED_TEST(ALateTypeResultDoesNotRestoreTheTypeChangedByAnotherConnection) {
  for (const bool customer_bucket : {false, true}) {
    const string route = customer_bucket ? "customer bucket: " : "managed results: ";
    CreatedTable c(customer_bucket);
    duckdb::Connection second(c.f.t.db);
    bool altered = false;
    const auto alter = [&] {
      if (altered) {
        return;
      }
      altered = true;
      c.f.athena.Gen("ALTER TABLE ice.created ALTER COLUMN tm TYPE VARCHAR");
      c.f.athena.Gen("UPDATE ice.created SET tm = 'plain'");
      auto ddl = second.Query("ALTER TABLE ath.ice.created ALTER COLUMN tm TYPE VARCHAR");
      Check(!ddl->HasError(), route + "the second connection alters the type: " + ddl->GetError());
    };
    if (customer_bucket) {
      auto original = c.f.athena.on_rpc;
      c.f.athena.on_rpc = [&, original](const string &op, const RecordedRequest &request) {
        original(op, request);
        if (op == "GetQueryResults" &&
            !CreatedTable::IsDdl(c.QueryOf(MockAthena::Field(request.body, "QueryExecutionId")))) {
          alter();
        }
      };
    } else {
      c.f.athena.shape_stream = [&](FakeResponse &, idx_t) {
        const auto submitted = c.f.athena.Submissions();
        if (!submitted.empty() && !CreatedTable::IsDdl(submitted.back().query)) {
          alter();
        }
      };
    }
    CheckEq(c.Ddl(), "", route + "CREATE completes after the delayed type response");
    Check(altered, route + "the ALTER ran after the type query materialized its result");
    CheckEq(c.Shown(), "id|INTEGER;tm|VARCHAR;u|UUID;ts|TIMESTAMP WITH TIME ZONE",
            route + "the older type result does not overwrite the altered column's type");
    NoPushdown(c.f.t);
    auto read = c.f.t.con.Query("SELECT tm, typeof(tm) FROM ath.ice.created");
    Check(!read->HasError(), route + "the scan reads the new VARCHAR value: " + read->GetError());
    if (!read->HasError()) {
      CheckEq(Joined(RenderRows(*read)), "plain|VARCHAR", route + "the scan returns the new value and type");
    }
    c.f.athena.shape_stream = nullptr;
  }
}

FED_TEST(CreateTableIfNotExistsOfATypedTableSubmitsNoSecondTypeQuery) {
  for (const bool customer_bucket : {false, true}) {
    const string route = customer_bucket ? "customer bucket: " : "managed results: ";
    CreatedTable c(customer_bucket);
    CheckEq(c.Ddl(), "", route + "CREATE TABLE runs");
    Check(c.Submitted() == 2, route + "with its type query: " + SubmittedQueries(c.f.athena));
    CheckEq(c.Ddl("CREATE TABLE IF NOT EXISTS ath.ice.created (id INTEGER, tm TIME, u UUID, ts TIMESTAMPTZ) WITH "
                  "(type = 'ICEBERG', location = 's3://bucket/prefix/')"),
            "", route + "CREATE TABLE IF NOT EXISTS of the typed table runs");
    Check(c.Submitted() == 3, route + "and submits the DDL alone: " + SubmittedQueries(c.f.athena));
    CheckEq(c.Shown(), CREATED_ENGINE, route + "pragma_show keeps the engine's types across the DDL's relist");
  }
}

FED_TEST(ACreatedTableTheListingDoesNotNameYetLogsItAndSubmitsNoTypeQuery) {
  CreatedTable c(false);
  c.list_created = false;
  CheckEq(c.Ddl(), "", "CREATE TABLE runs although the listing does not name the table yet");
  Check(c.Submitted() == 1, "and submits the DDL alone: " + SubmittedQueries(c.f.athena));
  Check(!LogLines(c.f.t, "Athena query: execution qid-1 ran, but the listing read afterwards does not name ice.created")
             .empty(),
        "the log says the listing does not name it yet");
}

FED_TEST(AQuotedMixedCaseCreatedTableIsTyped) {
  CreatedTable c(false, {{"id", "int"}, {"tm", "string"}}, "SELECT 1 AS id, TIME '" + MIRROR_TIME + "' AS tm");
  c.table.name = "createdmixed";
  CheckEq(c.Ddl("CREATE TABLE ath.ice.\"CreatedMixed\" (id INTEGER, tm TIME) WITH (type = 'ICEBERG', location = "
                "'s3://bucket/prefix/')"),
          "", "CREATE TABLE of a quoted mixed-case name runs");
  Check(c.Submitted() == 2, "with its type query: " + SubmittedQueries(c.f.athena));
  CheckEq(DeclaredColumns(c.f.t, "createdmixed"), "id:INTEGER;tm:TIME",
          "duckdb_columns lists the engine's type under the listing's spelling");
}

FED_TEST(ABareCreateTableUnderUseIsTyped) {
  CreatedTable c(true);
  c.f.t.Query("USE ath.ice");
  CheckEq(c.Ddl("CREATE TABLE created (id INTEGER, tm TIME, u UUID, ts TIMESTAMP WITH TIME ZONE) WITH (type = "
                "'ICEBERG', location = 's3://bucket/prefix/')"),
          "", "a bare CREATE TABLE under USE with the long TIMESTAMPTZ spelling runs");
  Check(c.Submitted() == 2, "with its type query: " + SubmittedQueries(c.f.athena));
  CheckEq(c.Shown(), CREATED_ENGINE, "pragma_show lists the engine's types of the USE-resolved table");
  c.f.t.Query("USE memory");
}

FED_TEST(ACreateTableOverAStaleListingEntryReadsTheEngineAgain) {
  for (const bool customer_bucket : {false, true}) {
    const string route = customer_bucket ? "customer bucket: " : "managed results: ";
    CreatedTable c(customer_bucket);
    c.f.athena.AddTable("ice", c.table, c.fill);
    c.listed.insert(c.table.name);
    CheckEq(c.f.t.Described("ath.ice.created"), CREATED_ENGINE, route + "a bind types the listed table");
    const auto typed_at = c.Submitted();
    c.f.athena.Gen("CREATE OR REPLACE TABLE ice.created AS SELECT 1 AS id, 'plain' AS tm, '" + MIRROR_UUID +
                   "'::UUID AS u, TIMESTAMPTZ '" + MIRROR_INSTANT + "+00' AS ts");
    CheckEq(c.Ddl("CREATE TABLE ath.ice.created (id INTEGER, tm VARCHAR, u UUID, ts TIMESTAMPTZ) WITH (type = "
                  "'ICEBERG', location = 's3://bucket/prefix/')"),
            "", route + "CREATE TABLE of a name the stale listing still carries runs");
    Check(c.Submitted() == typed_at + 2,
          route + "with the DDL and a fresh type query: " + SubmittedQueries(c.f.athena));
    CheckEq(c.Shown(), "id|INTEGER;tm|VARCHAR;u|UUID;ts|TIMESTAMP WITH TIME ZONE",
            route + "pragma_show lists what the engine says now, not the dropped table's types");
  }
}

FED_TEST(CreateTableIfNotExistsOverAChangedListingReadsTheEngineAgain) {
  for (const bool customer_bucket : {false, true}) {
    const string route = customer_bucket ? "customer bucket: " : "managed results: ";
    CreatedTable c(customer_bucket);
    c.f.athena.AddTable("ice", c.table, c.fill);
    c.listed.insert(c.table.name);
    CheckEq(c.f.t.Described("ath.ice.created"), CREATED_ENGINE, route + "a bind types the listed table");
    const auto typed_at = c.Submitted();
    for (auto &table : c.f.athena.databases["AwsDataCatalog"]["ice"]) {
      if (table.name == c.table.name) {
        table.columns[1].hive_type = "timestamp";
      }
    }
    c.f.athena.Gen("CREATE OR REPLACE TABLE ice.created AS SELECT 1 AS id, TIMESTAMPTZ '" + MIRROR_INSTANT +
                   "+00' AS tm, '" + MIRROR_UUID + "'::UUID AS u, TIMESTAMPTZ '" + MIRROR_INSTANT + "+00' AS ts");
    CheckEq(c.Ddl("CREATE TABLE IF NOT EXISTS ath.ice.created (id INTEGER, tm TIMESTAMPTZ, u UUID, ts TIMESTAMPTZ) "
                  "WITH (type = 'ICEBERG', location = 's3://bucket/prefix/')"),
            "", route + "CREATE TABLE IF NOT EXISTS over a listing whose Glue types changed runs");
    Check(c.Submitted() == typed_at + 2,
          route + "with the DDL and a fresh type query: " + SubmittedQueries(c.f.athena));
    CheckEq(c.Shown(), "id|INTEGER;tm|TIMESTAMP WITH TIME ZONE;u|UUID;ts|TIMESTAMP WITH TIME ZONE",
            route + "pragma_show follows the engine, not the previous entry");
  }
}

FED_TEST(CreateTableIfNotExistsDeclaringAnotherTypeThanTheStaleEntryReadsTheEngineAgain) {
  for (const bool customer_bucket : {false, true}) {
    const string route = customer_bucket ? "customer bucket: " : "managed results: ";
    CreatedTable c(customer_bucket);
    c.f.athena.AddTable("ice", c.table, c.fill);
    c.listed.insert(c.table.name);
    CheckEq(c.f.t.Described("ath.ice.created"), CREATED_ENGINE, route + "a bind types the listed table");
    const auto typed_at = c.Submitted();
    c.f.athena.Gen("CREATE OR REPLACE TABLE ice.created AS SELECT 1 AS id, 'plain' AS tm, '" + MIRROR_UUID +
                   "'::UUID AS u, TIMESTAMPTZ '" + MIRROR_INSTANT + "+00' AS ts");
    CheckEq(c.Ddl("CREATE TABLE IF NOT EXISTS ath.ice.created (id INTEGER, tm VARCHAR, u UUID, ts TIMESTAMPTZ) WITH "
                  "(type = 'ICEBERG', location = 's3://bucket/prefix/')"),
            "", route + "CREATE TABLE IF NOT EXISTS declaring tm as text over the same Glue shape runs");
    Check(c.Submitted() == typed_at + 2,
          route + "with the DDL and a fresh type query: " + SubmittedQueries(c.f.athena));
    CheckEq(c.Shown(), "id|INTEGER;tm|VARCHAR;u|UUID;ts|TIMESTAMP WITH TIME ZONE",
            route + "pragma_show follows the engine and the DDL, not the stale entry's TIME");
  }
}

FED_TEST(CreateTableIfNotExistsOverATableRecreatedAsHiveKeepsGlueTypes) {
  CreatedTable c(false);
  c.f.athena.AddTable("ice", c.table, c.fill);
  c.listed.insert(c.table.name);
  CheckEq(c.f.t.Described("ath.ice.created"), CREATED_ENGINE, "a bind types the listed Iceberg table");
  for (auto &table : c.f.athena.databases["AwsDataCatalog"]["ice"]) {
    if (table.name == c.table.name) {
      table.parameters_json = "{}";
    }
  }
  CheckEq(c.Ddl("CREATE TABLE IF NOT EXISTS ath.ice.created (id INTEGER, tm TIME, u UUID, ts TIMESTAMPTZ) WITH "
                "(type = 'ICEBERG', location = 's3://bucket/prefix/')"),
          "", "CREATE TABLE IF NOT EXISTS over a listing that now lacks the Iceberg marker runs");
  Check(c.Submitted() == 2, "with the DDL alone: " + SubmittedQueries(c.f.athena));
  CheckEq(c.Shown(), CREATED_GLUE, "pragma_show lists Glue's types, not the Iceberg entry's");
}

FED_TEST(CreateTableIfNotExistsWithTheLongZonedSpellingAgreesWithTheTypedEntry) {
  CreatedTable c(false, {{"id", "int"}, {"ts", "timestamp"}},
                 "SELECT 1 AS id, TIMESTAMPTZ '" + MIRROR_INSTANT + "+00' AS ts");
  c.f.athena.AddTable("ice", c.table, c.fill);
  c.listed.insert(c.table.name);
  CheckEq(c.f.t.Described("ath.ice.created"), "id|INTEGER;ts|TIMESTAMP WITH TIME ZONE",
          "a bind types the listed table");
  const auto typed_at = c.Submitted();
  CheckEq(c.Ddl("CREATE TABLE IF NOT EXISTS ath.ice.created (id INTEGER, ts TIMESTAMP WITH TIME ZONE) WITH (type "
                "= 'ICEBERG', location = 's3://bucket/prefix/')"),
          "", "CREATE TABLE IF NOT EXISTS whose only mirrored column uses the long spelling runs");
  Check(c.Submitted() == typed_at + 1, "with the DDL alone: " + SubmittedQueries(c.f.athena));
  CheckEq(c.Shown(), "id|INTEGER;ts|TIMESTAMP WITH TIME ZONE",
          "pragma_show keeps the zoned type, so the spelling resolved and agreed with the entry");
}

FED_TEST(CreateTableIfNotExistsDeclaringAColumnTheEntryLacksReadsTheEngineAgain) {
  CreatedTable c(true);
  c.f.athena.AddTable("ice", c.table, c.fill);
  c.listed.insert(c.table.name);
  CheckEq(c.f.t.Described("ath.ice.created"), CREATED_ENGINE, "a bind types the listed table");
  const auto typed_at = c.Submitted();
  CheckEq(
      c.Ddl("CREATE TABLE IF NOT EXISTS ath.ice.created (id INTEGER, tm TIME, u UUID, ts TIMESTAMPTZ, extra INTEGER) "
            "WITH (type = 'ICEBERG', location = 's3://bucket/prefix/')"),
      "", "CREATE TABLE IF NOT EXISTS declaring a column the listing lacks runs");
  Check(c.Submitted() == typed_at + 2, "with the DDL and a fresh type query: " + SubmittedQueries(c.f.athena));
  CheckEq(c.Shown(), CREATED_ENGINE, "pragma_show lists the engine's types of the unchanged table");
}

FED_TEST(AdoptedTypesSurviveTheRelistAfterACatalogDdl) {
  for (const bool customer_bucket : {false, true}) {
    const string route = customer_bucket ? "customer bucket: " : "managed results: ";
    CreatedTable c(customer_bucket);
    c.f.athena.AddTable("ice", c.table, c.fill);
    c.listed.insert(c.table.name);
    CheckEq(c.f.t.Described("ath.ice.created"), CREATED_ENGINE, route + "a bind types the listed table");
    const auto typed_at = c.Submitted();
    CheckEq(c.Ddl("CREATE TABLE ath.ice.other (id INTEGER) WITH (type = 'ICEBERG', location = "
                  "'s3://bucket/prefix/')"),
            "", route + "a CREATE TABLE of another table runs");
    Check(c.Submitted() == typed_at + 1, route + "with the DDL alone: " + SubmittedQueries(c.f.athena));
    CheckEq(c.Shown(), CREATED_ENGINE, route + "pragma_show keeps the engine's types across the DDL's relist");
    CheckEq(DeclaredColumns(c.f.t, "created"), "id:INTEGER;tm:TIME;u:UUID;ts:TIMESTAMP WITH TIME ZONE",
            route + "and so does duckdb_columns");
    Check(c.Submitted() == typed_at + 1, route + "without another submission: " + SubmittedQueries(c.f.athena));
  }
}

FED_TEST(AthenaClearCacheDropsTheAdoptedTypes) {
  CreatedTable c(false);
  c.f.athena.AddTable("ice", c.table, c.fill);
  c.listed.insert(c.table.name);
  CheckEq(c.f.t.Described("ath.ice.created"), CREATED_ENGINE, "a bind types the listed table");
  const auto typed_at = c.Submitted();
  c.f.t.Query("CALL athena_clear_cache()");
  CheckEq(c.Shown(), CREATED_GLUE, "after athena_clear_cache the listing read again shows Glue's types");
  CheckEq(c.f.t.Described("ath.ice.created"), CREATED_ENGINE, "and the next bind reads the engine's types again");
  Check(c.Submitted() == typed_at + 1, "through one more type query: " + SubmittedQueries(c.f.athena));
}

FED_TEST(AChangedGlueColumnDropsOnlyItsAdoptedTypeAtTheRelist) {
  CreatedTable c(false);
  c.f.athena.AddTable("ice", c.table, c.fill);
  c.listed.insert(c.table.name);
  CheckEq(c.f.t.Described("ath.ice.created"), CREATED_ENGINE, "a bind types the listed table");
  for (auto &table : c.f.athena.databases["AwsDataCatalog"]["ice"]) {
    if (table.name == c.table.name) {
      table.columns[1].hive_type = "timestamp";
    }
  }
  CheckEq(c.Ddl("CREATE TABLE ath.ice.other (id INTEGER) WITH (type = 'ICEBERG', location = "
                "'s3://bucket/prefix/')"),
          "", "a CREATE TABLE of another table runs after Glue changed a column of the typed table");
  CheckEq(c.Shown(), "id|INTEGER;tm|TIMESTAMP;u|UUID;ts|TIMESTAMP WITH TIME ZONE",
          "pragma_show shows Glue's new declaration of the changed column and keeps the other adopted types");
}

FED_TEST(APlainCreateTableWithoutMirroredTypesOverAStaleListingEntryKeepsGlueTypes) {
  for (const bool customer_bucket : {false, true}) {
    const string route = customer_bucket ? "customer bucket: " : "managed results: ";
    CreatedTable c(customer_bucket);
    c.f.athena.AddTable("ice", c.table, c.fill);
    c.listed.insert(c.table.name);
    CheckEq(c.f.t.Described("ath.ice.created"), CREATED_ENGINE, route + "a bind types the listed table");
    const auto typed_at = c.Submitted();
    c.f.athena.Gen("CREATE OR REPLACE TABLE ice.created AS SELECT 1 AS id, 'plain' AS tm, 'plain' AS u, TIMESTAMP '" +
                   MIRROR_INSTANT + "' AS ts");
    CheckEq(c.Ddl("CREATE TABLE ath.ice.created (id INTEGER, tm VARCHAR, u VARCHAR, ts TIMESTAMP) WITH (type = "
                  "'ICEBERG', location = 's3://bucket/prefix/')"),
            "", route + "CREATE TABLE of a name the stale listing still carries, declaring no mirrored type, runs");
    Check(c.Submitted() == typed_at + 1, route + "with the DDL alone: " + SubmittedQueries(c.f.athena));
    CheckEq(c.Shown(), CREATED_GLUE, route + "pragma_show lists Glue's types, not the dropped table's engine types");
  }
}

FED_TEST(AlterColumnTypeDiscardsTheCarriedTypeEvenWhenGlueIsUnchanged) {
  for (const bool customer_bucket : {false, true}) {
    for (const bool unloaded : {false, true}) {
      const string route =
          string(customer_bucket ? "customer bucket, " : "managed results, ") + (unloaded ? "unloaded: " : "loaded: ");
      CreatedTable c(customer_bucket);
      c.f.athena.AddTable("ice", c.table, c.fill);
      c.listed.insert(c.table.name);
      CheckEq(c.f.t.Described("ath.ice.created"), CREATED_ENGINE, route + "a bind types the table");
      if (unloaded) {
        CheckEq(c.Ddl("CREATE TABLE ath.ice.other (id INTEGER) WITH (type = 'ICEBERG', location = "
                      "'s3://bucket/prefix/')"),
                "", route + "an unrelated DDL leaves the schema unloaded");
      }
      c.f.athena.Gen("ALTER TABLE ice.created ALTER COLUMN tm TYPE VARCHAR");
      c.f.athena.Gen("UPDATE ice.created SET tm = 'plain'");
      CheckEq(c.Ddl("ALTER TABLE ath.ice.created ALTER COLUMN \"TM\" TYPE VARCHAR"), "",
              route + "ALTER COLUMN TYPE runs");
      CheckEq(c.Shown(), "id|INTEGER;tm|VARCHAR;u|UUID;ts|TIMESTAMP WITH TIME ZONE",
              route + "only the altered column loses its old engine type");
      NoPushdown(c.f.t);
      CheckEq(Joined(c.f.t.Rows("SELECT tm, typeof(tm), typeof(u), typeof(ts) FROM ath.ice.created")),
              "plain|VARCHAR|UUID|TIMESTAMP WITH TIME ZONE", route + "the next scan reads the new type");
    }
  }
}

FED_TEST(RenameColumnDiscardsTheCarriedDestinationAfterAnExternalDrop) {
  for (const bool customer_bucket : {false, true}) {
    for (const bool unloaded : {false, true}) {
      const string route =
          string(customer_bucket ? "customer bucket, " : "managed results, ") + (unloaded ? "unloaded: " : "loaded: ");
      CreatedTable c(
          customer_bucket, {{"id", "int"}, {"tm", "string"}, {"v", "string"}, {"u", "string"}},
          "SELECT 1 AS id, TIME '" + MIRROR_TIME + "' AS tm, 'plain' AS v, '" + MIRROR_UUID + "'::UUID AS u");
      c.f.athena.AddTable("ice", c.table, c.fill);
      c.listed.insert(c.table.name);
      CheckEq(c.f.t.Described("ath.ice.created"), "id|INTEGER;tm|TIME;v|VARCHAR;u|UUID",
              route + "a bind types the original columns");
      if (unloaded) {
        CheckEq(c.Ddl("CREATE TABLE ath.ice.other (id INTEGER) WITH (type = 'ICEBERG', location = "
                      "'s3://bucket/prefix/')"),
                "", route + "an unrelated DDL leaves the schema unloaded");
      }
      c.f.athena.Gen("ALTER TABLE ice.created DROP COLUMN tm");
      c.f.athena.Gen("ALTER TABLE ice.created RENAME COLUMN v TO tm");
      for (auto &table : c.f.athena.databases["AwsDataCatalog"]["ice"]) {
        if (table.name == c.table.name) {
          table.columns.erase(table.columns.begin() + 1);
          table.columns[1].name = "tm";
        }
      }
      CheckEq(c.Ddl("ALTER TABLE ath.ice.created RENAME COLUMN \"V\" TO \"TM\""), "",
              route + "the catalog rename reuses a name dropped outside this connection");
      CheckEq(c.Shown(), "id|INTEGER;tm|VARCHAR;u|UUID",
              route + "the destination loses its stale type while the unchanged UUID keeps its type");
      NoPushdown(c.f.t);
      auto rows = c.f.t.con.Query("SELECT tm, typeof(tm), typeof(u) FROM ath.ice.created");
      Check(!rows->HasError(), route + "the renamed column scans successfully: " + rows->GetError());
      if (!rows->HasError()) {
        CheckEq(Joined(RenderRows(*rows)), "plain|VARCHAR|UUID", route + "the scan reads the renamed column's type");
      }
    }
  }
}

FED_TEST(ReusingAColumnNameAfterUnloadedDdlsDoesNotRestoreItsOldType) {
  for (const bool customer_bucket : {false, true}) {
    for (const bool rename : {false, true}) {
      const string route =
          string(customer_bucket ? "customer bucket, " : "managed results, ") + (rename ? "rename: " : "drop: ");
      CreatedTable c(customer_bucket);
      c.f.athena.AddTable("ice", c.table, c.fill);
      c.listed.insert(c.table.name);
      CheckEq(c.f.t.Described("ath.ice.created"), CREATED_ENGINE, route + "a bind types the table");
      const auto loads = c.f.athena.Count("ListTableMetadata");
      CheckEq(c.Ddl("CREATE TABLE ath.ice.other (id INTEGER) WITH (type = 'ICEBERG', location = "
                    "'s3://bucket/prefix/')"),
              "", route + "an unrelated DDL leaves the schema unloaded");
      c.f.athena.Gen(rename ? "ALTER TABLE ice.created RENAME COLUMN tm TO old_tm"
                            : "ALTER TABLE ice.created DROP COLUMN tm");
      CheckEq(c.Ddl(rename ? "ALTER TABLE ath.ice.created RENAME COLUMN \"TM\" TO old_tm"
                           : "ALTER TABLE ath.ice.created DROP COLUMN \"TM\""),
              "", route + "the DDL removes the old column name");
      c.f.athena.Gen("ALTER TABLE ice.created ADD COLUMN tm VARCHAR");
      c.f.athena.Gen("UPDATE ice.created SET tm = 'plain'");
      for (auto &table : c.f.athena.databases["AwsDataCatalog"]["ice"]) {
        if (table.name == c.table.name) {
          if (rename) {
            table.columns[1].name = "old_tm";
          } else {
            table.columns.erase(table.columns.begin() + 1);
          }
          table.columns.push_back({"tm", "string"});
        }
      }
      CheckEq(c.Ddl("ALTER TABLE ath.ice.created ADD COLUMN tm VARCHAR"), "",
              route + "the next DDL reuses the name for a text column");
      Check(c.f.athena.Count("ListTableMetadata") == loads, route + "the DDLs did not load the schema");
      CheckEq(DeclaredColumns(c.f.t, "created"),
              rename ? "id:INTEGER;old_tm:VARCHAR;u:UUID;ts:TIMESTAMP WITH TIME ZONE;tm:VARCHAR"
                     : "id:INTEGER;u:UUID;ts:TIMESTAMP WITH TIME ZONE;tm:VARCHAR",
              route + "the reused name does not inherit its predecessor's TIME");
      CheckEq(c.Ddl("CREATE TABLE ath.ice.another (id INTEGER) WITH (type = 'ICEBERG', location = "
                    "'s3://bucket/prefix/')"),
              "", route + "a further relist preserves the partial carry");
      NoPushdown(c.f.t);
      CheckEq(Joined(c.f.t.Rows("SELECT tm, typeof(tm), typeof(u), typeof(ts) FROM ath.ice.created")),
              "plain|VARCHAR|UUID|TIMESTAMP WITH TIME ZONE", route + "the next scan reads the replacement column");
    }
  }
}

FED_TEST(AlterTableAddingAMirroredColumnTypesItRightAfterTheDdl) {
  for (const bool customer_bucket : {false, true}) {
    const string route = customer_bucket ? "customer bucket: " : "managed results: ";
    CreatedTable c(customer_bucket);
    c.f.athena.AddTable("ice", c.table, c.fill);
    c.listed.insert(c.table.name);
    CheckEq(c.f.t.Described("ath.ice.created"), CREATED_ENGINE, route + "a bind types the listed table");
    const auto typed_at = c.Submitted();
    for (auto &table : c.f.athena.databases["AwsDataCatalog"]["ice"]) {
      if (table.name == c.table.name) {
        table.columns.push_back({"x", "string"});
      }
    }
    c.f.athena.Gen("ALTER TABLE ice.created ADD COLUMN x TIME");
    CheckEq(c.Ddl("ALTER TABLE ath.ice.created ADD COLUMN x TIME"), "", route + "ALTER TABLE ADD COLUMN runs");
    Check(c.Submitted() == typed_at + 2, route + "with the DDL and one type query: " + SubmittedQueries(c.f.athena));
    CheckEq(c.Shown(), string(CREATED_ENGINE) + ";x|TIME",
            route + "pragma_show lists the engine's type of the new column beside the kept ones");
  }
}

FED_TEST(AlterTableAddingAPlainColumnKeepsTheAdoptedTypesWithoutAProbe) {
  CreatedTable c(false);
  c.f.athena.AddTable("ice", c.table, c.fill);
  c.listed.insert(c.table.name);
  CheckEq(c.f.t.Described("ath.ice.created"), CREATED_ENGINE, "a bind types the listed table");
  const auto typed_at = c.Submitted();
  for (auto &table : c.f.athena.databases["AwsDataCatalog"]["ice"]) {
    if (table.name == c.table.name) {
      table.columns.push_back({"x", "int"});
    }
  }
  c.f.athena.Gen("ALTER TABLE ice.created ADD COLUMN x INTEGER");
  CheckEq(c.Ddl("ALTER TABLE ath.ice.created ADD COLUMN x INTEGER"), "",
          "ALTER TABLE ADD COLUMN of an exact type runs");
  Check(c.Submitted() == typed_at + 1, "with the DDL alone: " + SubmittedQueries(c.f.athena));
  CheckEq(c.Shown(), string(CREATED_ENGINE) + ";x|INTEGER",
          "pragma_show keeps the adopted types beside the new column");
}

FED_TEST(AlterTableOfAHiveTableLoadsNoListingAndSubmitsNoTypeQuery) {
  CreatedTable c(false, {{"id", "int"}, {"v", "string"}}, "SELECT 1 AS id, 'plain' AS v", "");
  c.f.athena.AddTable("ice", c.table, c.fill);
  c.listed.insert(c.table.name);
  CheckEq(c.f.t.Described("ath.ice.created"), "id|INTEGER;v|VARCHAR", "the Hive table describes from Glue");
  const auto loads = c.f.athena.Count("ListTableMetadata");
  for (auto &table : c.f.athena.databases["AwsDataCatalog"]["ice"]) {
    if (table.name == c.table.name) {
      table.columns.push_back({"x", "int"});
    }
  }
  c.f.athena.Gen("ALTER TABLE ice.created ADD COLUMN x INTEGER");
  CheckEq(c.Ddl("ALTER TABLE ath.ice.created ADD COLUMN x INTEGER"), "", "ALTER TABLE of the Hive table runs");
  Check(c.Submitted() == 1, "with the DDL alone: " + SubmittedQueries(c.f.athena));
  Check(c.f.athena.Count("ListTableMetadata") == loads, "and reads no table listing for it");
  CheckEq(c.Shown(), "id|INTEGER;v|VARCHAR;x|INTEGER", "pragma_show lists Glue's declaration with the new column");
}

FED_TEST(AdoptedTypesSurviveTwoCatalogDdlsWithoutALoadBetween) {
  CreatedTable c(false);
  c.f.athena.AddTable("ice", c.table, c.fill);
  c.listed.insert(c.table.name);
  CheckEq(c.f.t.Described("ath.ice.created"), CREATED_ENGINE, "a bind types the listed table");
  const auto typed_at = c.Submitted();
  const auto loads = c.f.athena.Count("ListTableMetadata");
  for (const char *name : {"a", "b"}) {
    CheckEq(c.Ddl(string("CREATE TABLE ath.ice.") + name +
                  " (id INTEGER) WITH (type = 'ICEBERG', location = 's3://bucket/prefix/')"),
            "", string("CREATE TABLE of ") + name + " runs without anything loading the schema in between");
  }
  Check(c.Submitted() == typed_at + 2, "with the two DDLs alone: " + SubmittedQueries(c.f.athena));
  Check(c.f.athena.Count("ListTableMetadata") == loads, "and no statement loaded the schema in between");
  CheckEq(c.Shown(), CREATED_ENGINE, "pragma_show keeps the engine's types across both relists");
}

FED_TEST(ADropTableAfterAnUnloadedRelistStillExceptsItsTargetFromTheCarry) {
  CreatedTable c(false);
  c.f.athena.AddTable("ice", c.table, c.fill);
  c.listed.insert(c.table.name);
  CheckEq(c.f.t.Described("ath.ice.created"), CREATED_ENGINE, "a bind types the listed table");
  const auto loads = c.f.athena.Count("ListTableMetadata");
  CheckEq(c.Ddl("CREATE TABLE ath.ice.a (id INTEGER) WITH (type = 'ICEBERG', location = 's3://bucket/prefix/')"), "",
          "a CREATE TABLE of another table runs and leaves the schema unloaded");
  CheckEq(c.Ddl("DROP TABLE ath.ice.created"), "", "DROP TABLE of the typed table runs on the unloaded schema");
  Check(c.f.athena.Count("ListTableMetadata") == loads, "and neither DDL loaded the schema");
  CheckEq(c.Shown(), CREATED_GLUE,
          "a same-shaped table listed under the dropped name shows Glue's types: the forwarded carry excepts it");
}

FED_TEST(AlterTableRenameToExceptsTheOldNameFromTheCarry) {
  CreatedTable c(false);
  c.f.athena.AddTable("ice", c.table, c.fill);
  c.listed.insert(c.table.name);
  CheckEq(c.f.t.Described("ath.ice.created"), CREATED_ENGINE, "a bind types the listed table");
  const auto typed_at = c.Submitted();
  const auto loads = c.f.athena.Count("ListTableMetadata");
  CheckEq(c.Ddl("ALTER TABLE ath.ice.created RENAME TO created_old"), "", "ALTER TABLE RENAME TO runs");
  Check(c.Submitted() == typed_at + 1, "with the DDL alone: " + SubmittedQueries(c.f.athena));
  Check(c.f.athena.Count("ListTableMetadata") == loads, "and no table listing: " + SubmittedQueries(c.f.athena));
  CheckEq(c.Shown(), CREATED_GLUE,
          "a same-shaped table listed under the old name afterwards shows Glue's types, not the renamed table's");
}

FED_TEST(DropTableThroughTheCatalogCarriesNoTypesOntoATableRecreatedBehindIt) {
  CreatedTable c(false);
  c.f.athena.AddTable("ice", c.table, c.fill);
  c.listed.insert(c.table.name);
  CheckEq(c.f.t.Described("ath.ice.created"), CREATED_ENGINE, "a bind types the listed table");
  const auto typed_at = c.Submitted();
  c.f.athena.Gen("CREATE OR REPLACE TABLE ice.created AS SELECT 1 AS id, 'plain' AS tm, 'plain' AS u, TIMESTAMP '" +
                 MIRROR_INSTANT + "' AS ts");
  CheckEq(c.Ddl("DROP TABLE ath.ice.created"), "", "DROP TABLE through the catalog runs");
  Check(c.Submitted() == typed_at + 1, "with the DDL alone: " + SubmittedQueries(c.f.athena));
  CheckEq(c.Shown(), CREATED_GLUE,
          "a same-shaped table listed under the dropped name afterwards shows Glue's types, not the dropped table's");
}

FED_TEST(AlterTableOfAnUntypedIcebergTableSubmitsNoTypeQuery) {
  CreatedTable c(false);
  c.f.athena.AddTable("ice", c.table, c.fill);
  c.listed.insert(c.table.name);
  CheckEq(c.Shown(), CREATED_GLUE, "the listed Iceberg table shows Glue's types before any bind");
  for (auto &table : c.f.athena.databases["AwsDataCatalog"]["ice"]) {
    if (table.name == c.table.name) {
      table.columns.push_back({"x", "int"});
    }
  }
  c.f.athena.Gen("ALTER TABLE ice.created ADD COLUMN x INTEGER");
  CheckEq(c.Ddl("ALTER TABLE ath.ice.created ADD COLUMN x INTEGER"), "", "ALTER TABLE of the never-bound table runs");
  Check(c.Submitted() == 1, "with the DDL alone: " + SubmittedQueries(c.f.athena));
  CheckEq(c.Shown(), string(CREATED_GLUE) + ";x|INTEGER", "pragma_show lists Glue's declaration with the new column");
}

FED_TEST(APartialCarrySurvivesTheNextRelistUntilItsProbe) {
  for (const bool customer_bucket : {false, true}) {
    const string route = customer_bucket ? "customer bucket: " : "managed results: ";
    CreatedTable c(customer_bucket);
    c.f.athena.AddTable("ice", c.table, c.fill);
    c.listed.insert(c.table.name);
    CheckEq(c.f.t.Described("ath.ice.created"), CREATED_ENGINE, route + "a bind types the listed table");
    const auto typed_at = c.Submitted();
    CheckEq(c.Ddl("CREATE TABLE ath.ice.a (id INTEGER) WITH (type = 'ICEBERG', location = 's3://bucket/prefix/')"), "",
            route + "a CREATE TABLE of another table runs and leaves the schema unloaded");
    for (auto &table : c.f.athena.databases["AwsDataCatalog"]["ice"]) {
      if (table.name == c.table.name) {
        table.columns.push_back({"x", "string"});
      }
    }
    c.f.athena.Gen("ALTER TABLE ice.created ADD COLUMN x TIME");
    CheckEq(c.Ddl("ALTER TABLE ath.ice.created ADD COLUMN x TIME"), "",
            route + "ALTER TABLE ADD COLUMN of a TIME column runs on the unloaded schema, so nothing probes yet");
    Check(c.Submitted() == typed_at + 2, route + "with the two DDLs alone: " + SubmittedQueries(c.f.athena));
    CheckEq(c.Shown(), string(CREATED_ENGINE) + ";x|VARCHAR",
            route + "pragma_show carries the four typed columns and shows Glue's type for the new one");
    CheckEq(c.Ddl("CREATE TABLE ath.ice.b (id INTEGER) WITH (type = 'ICEBERG', location = 's3://bucket/prefix/')"), "",
            route + "another CREATE TABLE relists the catalog");
    CheckEq(c.Shown(), string(CREATED_ENGINE) + ";x|VARCHAR",
            route + "the partially typed entry carries across that relist too");
    CheckEq(c.f.t.Described("ath.ice.created"), string(CREATED_ENGINE) + ";x|TIME",
            route + "and the next bind types the new column");
    Check(c.Submitted() == typed_at + 4, route + "through one type query: " + SubmittedQueries(c.f.athena));
  }
}

FED_TEST(AConfirmedStringColumnCarriesWithoutAnotherProbe) {
  for (const bool customer_bucket : {false, true}) {
    const string route = customer_bucket ? "customer bucket: " : "managed results: ";
    CreatedTable c(customer_bucket, {{"id", "int"}, {"v", "string"}, {"tm", "string"}},
                   "SELECT 1 AS id, 'plain' AS v, TIME '" + MIRROR_TIME + "' AS tm");
    c.f.athena.AddTable("ice", c.table, c.fill);
    c.listed.insert(c.table.name);
    CheckEq(c.f.t.Described("ath.ice.created"), "id|INTEGER;v|VARCHAR;tm|TIME",
            route + "a bind confirms the string column and types the TIME column");
    const auto typed_at = c.Submitted();
    CheckEq(c.Ddl("CREATE TABLE ath.ice.a (id INTEGER) WITH (type = 'ICEBERG', location = 's3://bucket/prefix/')"), "",
            route + "a CREATE TABLE of another table runs");
    CheckEq(c.f.t.Described("ath.ice.created"), "id|INTEGER;v|VARCHAR;tm|TIME",
            route + "the carried entry describes without asking the engine again");
    Check(c.Submitted() == typed_at + 1, route + "with the DDL alone: " + SubmittedQueries(c.f.athena));
    CheckEq(c.Ddl("CREATE TABLE IF NOT EXISTS ath.ice.created (id INTEGER, v VARCHAR, tm TIME) WITH (type = "
                  "'ICEBERG', location = 's3://bucket/prefix/')"),
            "", route + "CREATE TABLE IF NOT EXISTS of the typed table runs");
    Check(c.Submitted() == typed_at + 2, route + "and submits the DDL alone: " + SubmittedQueries(c.f.athena));
    CheckEq(c.Shown(), "id|INTEGER;v|VARCHAR;tm|TIME", route + "pragma_show keeps the engine's answer");
  }
}

FED_TEST(APreparedCreateTableIfNotExistsTypesOnceAndKeepsItsTypes) {
  for (const bool customer_bucket : {false, true}) {
    const string route = customer_bucket ? "customer bucket: " : "managed results: ";
    CreatedTable c(customer_bucket);
    auto prepared = c.f.t.con.Prepare(
        "CREATE TABLE IF NOT EXISTS ath.ice.created (id INTEGER, tm TIME, u UUID, ts TIMESTAMPTZ) WITH (type = "
        "'ICEBERG', location = 's3://bucket/prefix/')");
    Check(!prepared->HasError(), route + "the CREATE prepares: " + prepared->GetError());
    Check(c.Submitted() == 0, route + "and preparing submits nothing");
    for (idx_t run = 1; run <= 2; run++) {
      auto result = prepared->Execute();
      Check(!result->HasError(), route + "execution " + std::to_string(run) + " runs: " + result->GetError());
      result->Fetch();
      Check(c.Submitted() == run + 1,
            route + "execution " + std::to_string(run) +
                (run == 1 ? " submits the DDL and one type query: " : " submits the DDL alone: ") +
                SubmittedQueries(c.f.athena));
      CheckEq(c.Shown(), CREATED_ENGINE,
              route + "pragma_show lists the engine's types after execution " + std::to_string(run));
    }
  }
}

FED_TEST(ForcedGetQueryResultsFetcherRefusesANestedColumnBeforeTheTypeQuery) {
  MirroredTable f(false, true, {{"id", "int"}, {"tm", "string"}, {"l", "array<int>"}},
                  "SELECT 1 AS id, TIME '" + MIRROR_TIME + "' AS tm, [1] AS l");
  f.t.Query(string("SET ") + duckdb::FederationSettingName::RESULT_FETCHER + " = 'GetQueryResults'");
  const char *read = "SELECT * FROM ath.ice.lifecycle";
  auto result = f.t.con.Query(read);
  Check(
      result->HasError() && Contains(result->GetError(), "a label this catalog cannot type"),
      "the forced fetcher refuses the pushed read's nested column when the result describes it: " + result->GetError());
  const auto pushed = f.athena.Submissions().size();
  Check(pushed == 1 && !Contains(f.athena.LastQuery(), "WHERE 1 = 0"),
        "after the pushed fragment alone, with no type query: " + SubmittedQueries(f.athena));
  CheckEq(f.Declared(), "id:INTEGER;tm:VARCHAR;l:INTEGER[]", "and the entry keeps Glue's types");
  NoPushdown(f.t);
  result = f.t.con.Query(read);
  Check(result->HasError() && Contains(result->GetError(), "not decoded into a nested type"),
        "the non-pushed scan is refused too: " + result->GetError());
  Check(f.athena.Submissions().size() == pushed,
        "without submitting an unsupported type query: " + SubmittedQueries(f.athena));
  CheckEq(f.Declared(), "id:INTEGER;tm:VARCHAR;l:INTEGER[]", "the refused scan leaves the Glue types in place");
  f.t.Query("RESET athena_result_fetcher");
  CheckEq(RowsAndTypes(f.t, "SELECT tm, l FROM ath.ice.lifecycle"), MIRROR_TIME + "|[1]|TIME;INTEGER[]",
          "the default route discovers and reads the engine types");
}

FED_TEST(AnEngineMismatchInsideTheTypeQueryLeavesTheCreatedTableWithGlueTypes) {
  for (const bool customer_bucket : {false, true}) {
    const string route = customer_bucket ? "customer bucket: " : "managed results: ";
    CreatedTable c(customer_bucket);
    c.during_type_query = [&] { c.f.athena.effective_engine_override = duckdb::ATHENA_ENGINE_VERSION_3; };
    CheckEq(c.Ddl(), "", route + "CREATE TABLE answers although the type query ran on the other engine");
    c.f.athena.effective_engine_override.clear();
    Check(c.Submitted() == 2, route + "after one type query: " + SubmittedQueries(c.f.athena));
    CheckEq(c.Shown(), CREATED_GLUE, route + "the table keeps its Glue types");
    Check(!LogLines(c.f.t,
                    "Athena query: execution qid-1 ran, but the column types of ice.created could not be "
                    "read from the engine")
               .empty(),
          route + "and the mismatch is logged as a failed type query");
  }
}

FED_TEST(TypesFromAVanishedSchemaAreNotCarriedDuringLoaderCompletion) {
  for (const bool customer_bucket : {false, true}) {
    const string route = customer_bucket ? "customer bucket: " : "managed results: ";
    CreatedTable c(customer_bucket);
    CheckEq(c.Ddl(), "", route + "typed CREATE succeeds");
    CheckEq(c.Shown(), CREATED_ENGINE, route + "initial types are known");
    CheckEq(c.Ddl("CREATE TABLE ath.ice.other (id INTEGER) WITH (type = 'ICEBERG', location = 's3://bucket/prefix/')"),
            "", route + "unrelated DDL leaves carried types in an unloaded schema");
    c.f.t.InTransaction([&](duckdb::ClientContext &context) {
      auto &schema = duckdb::Catalog::GetSchema(context, duckdb::Identifier("ath"), duckdb::Identifier("ice"))
                         .Cast<duckdb::FederationSchema>();
      Check(!schema.IsLoaded(), route + "source schema is unloaded");
      Check(static_cast<bool>(schema.Carried("created")), route + "source has carried types");
      schema.SetLazyLoader([&](duckdb::ClientContext &, duckdb::FederationSchema &loading) {
        c.f.athena.databases["AwsDataCatalog"].erase("ice");
        loading.MarkVanished();
        Check(loading.Vanished() && !loading.IsLoaded(), route + "loader marks vanished before completion");
        c.f.athena.AddTable("ice", c.table,
                            "SELECT 1 AS id, 'plain' AS tm, '" + MIRROR_UUID + "'::UUID AS u, TIMESTAMPTZ '" +
                                MIRROR_INSTANT + "+00' AS ts");
        duckdb::Connection second(c.f.t.db);
        auto ddl = second.Query("CREATE SCHEMA ath.late");
        Check(!ddl->HasError(), route + "second connection relists during loader completion: " + ddl->GetError());
      });
      schema.EnsureLoaded(&context);
    });
    CheckEq(c.Shown(), CREATED_GLUE, route + "recreated schema does not inherit vanished schema types");
    NoPushdown(c.f.t);
    auto result = c.f.t.con.Query("SELECT tm, typeof(tm) FROM ath.ice.created");
    Check(!result->HasError(), route + "scan of recreated text column succeeds: " + result->GetError());
    if (!result->HasError()) {
      CheckEq(Joined(RenderRows(*result)), "plain|VARCHAR", route + "scan returns current text");
    }
  }
}

FED_TEST(IcebergRelistRechecksChangedTextPoliciesAndKeepsUnchangedTypes) {
  for (const bool customer_bucket : {false, true}) {
    for (const bool to_text : {true, false}) {
      const string route =
          string(customer_bucket ? "bucket, " : "managed, ") + (to_text ? "engine to text: " : "text to engine: ");
      auto columns = MIRROR_COLUMNS;
      columns[1].hive_type = to_text ? "string" : "unknowntype";
      MirroredTable f(customer_bucket, true, columns);
      const string text_types = "id|INTEGER;tm|VARCHAR;u|UUID;ts|TIMESTAMP";
      CheckEq(f.t.Described("ath.ice.lifecycle"), to_text ? ENGINE_DESCRIBED : text_types,
              route + "the original declaration is resolved");
      for (auto &table : f.athena.databases["AwsDataCatalog"]["ice"]) {
        if (table.name == "lifecycle") {
          table.columns[1].hive_type = to_text ? "unknowntype" : "string";
        }
      }
      f.athena.accept_writes = true;
      const auto loads = f.athena.Count("ListTableMetadata");
      f.t.Query("CREATE SCHEMA IF NOT EXISTS ath.ice");
      CheckEq(f.Declared(), "id:INTEGER;tm:VARCHAR;u:UUID;ts:TIMESTAMP",
              route + "the changed policy loses its carry while the unchanged UUID keeps its type");
      Check(f.athena.Count("ListTableMetadata") > loads, route + "the existing schema was reloaded");
      CheckEq(f.t.Described("ath.ice.lifecycle"), to_text ? text_types : ENGINE_DESCRIBED,
              route + "binding respects the current text policy");
      NoPushdown(f.t);
      const string expected = MIRROR_TIME + (to_text ? "|VARCHAR" : "|TIME");
      auto rows = f.t.con.Query("SELECT tm, typeof(tm) FROM ath.ice.lifecycle");
      Check(!rows->HasError(), route + "the changed column scans successfully: " + rows->GetError());
      if (!rows->HasError()) {
        CheckEq(Joined(RenderRows(*rows)), expected, route + "the scan uses the current type");
      }
      f.t.Query("CALL athena_clear_cache()");
      CheckEq(Joined(f.t.Rows("SELECT tm, typeof(tm) FROM ath.ice.lifecycle")), expected,
              route + "a fresh catalog produces the same value and type");
    }
  }
}
