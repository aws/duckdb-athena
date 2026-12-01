// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "mock_athena.hpp"
#include "source/athena_stream.hpp"
#include "source/profile.hpp"
#include "source/result_source.hpp"

using namespace fedtest;
using std::string;

namespace {

string MetadataQueryOf(const string &statement) { return duckdb::FederationAthenaMetadataQuery(statement); }

struct Fixture {
  explicit Fixture(bool managed) : athena(t) {
    WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, managed);
    MockTable tt;
    tt.name = "tt";
    tt.columns = {{"id", "int"}, {"name", "string"}};
    athena.AddTable("tdb", tt, "SELECT 1 AS id, 'one' AS name");
    FastPolling(t);
    AttachAthena(t);
  }
  FedTestDB t;
  MockAthena athena;
};

const char VERSION_SQL[] = "SELECT * FROM ath.tdb.tt AT (VERSION => 5)";
const char VERSION_WIRE[] = "SELECT * FROM tdb.tt AT (VERSION => 5)";
const char CSV_VERSION_WIRE[] = "SELECT id, \"name\" FROM tdb.tt AT (VERSION => 5)";
const char TIMESTAMP_SQL[] = "SELECT * FROM ath.tdb.tt AT (TIMESTAMP => TIMESTAMP '2026-01-01 00:00:00')";
const char TIMESTAMP_WIRE[] = "SELECT * FROM tdb.tt AT (TIMESTAMP => CAST('2026-01-01 00:00:00' AS TIMESTAMP_US))";

bool AthenaAnswered(const string &error) {
  return Contains(error, "ended FAILED") && Contains(error, "does not support time travel");
}

}

FED_TEST(TimeTravelAthenaDuckDBPushedStatement) {
  Fixture f(true);
  const auto error = f.t.QueryError(VERSION_SQL);
  CheckEq(f.athena.LastQuery(), MetadataQueryOf(VERSION_WIRE), "schema discovery keeps DuckDB's clause");
  Check(AthenaAnswered(error), "the engine's own answer for a table without snapshots comes back: " + error);
  f.t.QueryError(TIMESTAMP_SQL);
  CheckEq(f.athena.LastQuery(), MetadataQueryOf(TIMESTAMP_WIRE), "schema discovery keeps the timestamp clause");
  const auto before = f.athena.Submissions().size();
  f.t.QueryError(string("PREPARE at_five AS ") + VERSION_SQL);
  Check(f.athena.Submissions().size() == before + 1 && f.athena.LastQuery() == MetadataQueryOf(VERSION_WIRE),
        "PREPARE discovers the schema at the specified version for the fragment alone, since the table's read at that "
        "version already ended FAILED in this process");
}

FED_TEST(TimeTravelDescribeOnTheCsvRouteAnswersTheSnapshot) {
  Fixture f(false);
  f.athena.force_state = "SUCCEEDED";
  f.athena.override_metadata = true;
  f.athena.metadata = {{"historical_id", "bigint"}};
  CheckEq(f.t.Described(VERSION_SQL), "historical_id|BIGINT",
          "DESCRIBE of a time-travel read answers the snapshot's columns");
  Check(f.athena.Submissions().size() == 1 && f.athena.LastQuery() == MetadataQueryOf(VERSION_WIRE) &&
            f.athena.S3Gets().empty(),
        "the CSV route discovers the snapshot schema without reading its data object");
}

FED_TEST(TimeTravelAthenaDuckDBArrowScan) {
  Fixture f(true);
  NoPushdown(f.t);
  const auto error = f.t.QueryError(VERSION_SQL);
  CheckEq(f.athena.LastQuery(), MetadataQueryOf(VERSION_WIRE), "whole-table schema discovery names the version");
  Check(AthenaAnswered(error), "Athena's error message comes back: " + error);
  f.t.QueryError(TIMESTAMP_SQL);
  CheckEq(f.athena.LastQuery(), MetadataQueryOf(TIMESTAMP_WIRE), "schema discovery preserves the parsed timestamp");
}

FED_TEST(TimeTravelAthenaDuckDBCsvScan) {
  Fixture f(false);
  NoPushdown(f.t);
  f.t.QueryError(VERSION_SQL);
  CheckEq(f.athena.LastQuery(), MetadataQueryOf(VERSION_WIRE),
          "the CSV route's schema discovery names the version in DuckDB's spelling");
}

FED_TEST(TimeTravelParameterInTheClauseIsBoundHere) {
  Fixture f(true);
  f.t.Query("PREPARE at_version AS SELECT * FROM ath.tdb.tt AT (VERSION => $1)");
  Check(f.athena.Submissions().empty(), "a clause with a parameter is not pushed as written");
  const auto error = f.t.QueryError("EXECUTE at_version(5)");
  CheckEq(f.athena.LastQuery(), MetadataQueryOf(VERSION_WIRE),
          "EXECUTE discovers the schema at its bound parameter value");
  Check(AthenaAnswered(error), "and Athena's error message comes back: " + error);
  f.t.QueryError("EXECUTE at_version(6)");
  CheckEq(f.athena.LastQuery(), MetadataQueryOf("SELECT * FROM tdb.tt AT (VERSION => 6)"),
          "the next EXECUTE discovers the schema at its own version");
}

FED_TEST(TimeTravelAthenaQueryTextIsUntouched) {
  Fixture f(false);
  const string text = "SELECT * FROM tdb.tt AT (VERSION => 5)";
  f.t.QueryError("SELECT * FROM athena_query('ath', '" + text + "')");
  CheckEq(f.athena.LastQuery(), text, "the statement runs as written, with its time-travel clause");
}

FED_TEST(TimeTravelExplainAndDescribeBindTheRead) {
  Fixture f(true);
  NoPushdown(f.t);
  const auto error = f.t.QueryError(string("EXPLAIN ") + VERSION_SQL);
  Check(f.athena.Submissions().size() == 1 && f.athena.LastQuery() == MetadataQueryOf(VERSION_WIRE),
        "EXPLAIN discovers the schema at the version: " + f.athena.LastQuery());
  Check(AthenaAnswered(error), "and Athena's error message comes back: " + error);
  const auto described = f.t.QueryError(string("DESCRIBE ") + VERSION_SQL);
  Check(f.athena.Submissions().size() == 2 && f.athena.LastQuery() == MetadataQueryOf(VERSION_WIRE),
        "DESCRIBE discovers the schema at the version: " + f.athena.LastQuery());
  Check(AthenaAnswered(described), "and relays Athena's answer: " + described);
}

FED_TEST(TimeTravelCompoundSchemaKeepsTheClauseAfterTheNameSplit) {
  FedTestDB t;
  MockAthena athena(t);
  athena.catalogs = {"AwsDataCatalog"};
  athena.glue_catalogs["s3tablescatalog"] = {"goods"};
  MockTable targets;
  targets.name = "region_targets";
  targets.columns = {{"id", "bigint"}, {"label", "string"}};
  athena.AddTable("tour", targets, "SELECT 1::BIGINT AS id, 'north' AS label", "s3tablescatalog/goods",
                  "s3tablescatalog/goods");
  FastPolling(t);
  AttachAthena(t, "S3Tables '*'");
  const string read = "SELECT * FROM ath.\"s3tablescatalog/goods.tour\".region_targets AT (VERSION => 5)";
  const string wire = "SELECT * FROM \"s3tablescatalog/goods\".tour.region_targets AT (VERSION => 5)";
  t.QueryError(read);
  CheckEq(athena.LastQuery(), MetadataQueryOf(wire), "schema discovery preserves the compound name and version clause");
  NoPushdown(t);
  const auto pushed = athena.Submissions().size();
  t.QueryError(read);
  Check(athena.Submissions().size() == pushed + 1 && athena.LastQuery() == MetadataQueryOf(wire),
        "and so does whole-table schema discovery: " + athena.LastQuery());
}

FED_TEST(TimeTravelSessionZoneReachesEveryRead) {
  Fixture f(false);
  const string midnight = "SELECT * FROM ath.tdb.tt AT (TIMESTAMP => TIMESTAMPTZ '2026-01-01 00:00:00')";
  const string wire = "SELECT * FROM tdb.tt AT (TIMESTAMP => CAST('";
  if (!SessionZone(f.t, "America/Los_Angeles")) {
    f.t.QueryError(midnight);
    CheckEq(f.athena.LastQuery(), MetadataQueryOf(wire + "2026-01-01 00:00:00+00' AS TIMESTAMPTZ))"),
            "without ICU the one session zone is UTC");
    return;
  }
  f.t.QueryError(midnight);
  CheckEq(f.athena.LastQuery(), MetadataQueryOf(wire + "2026-01-01 08:00:00+00' AS TIMESTAMPTZ))"),
          "schema discovery receives the instant this session bound");
  NoPushdown(f.t);
  const auto pushed = f.athena.Submissions().size();
  f.t.QueryError(midnight);
  Check(f.athena.Submissions().size() == pushed + 1 &&
            f.athena.LastQuery() == MetadataQueryOf(wire + "2026-01-01 08:00:00+00' AS TIMESTAMPTZ))"),
        "and whole-table schema discovery names the same instant: " + f.athena.LastQuery());
  SessionZone(f.t, "Asia/Kolkata");
  f.t.QueryError(midnight);
  CheckEq(f.athena.LastQuery(), MetadataQueryOf(wire + "2025-12-31 18:30:00+00' AS TIMESTAMPTZ))"),
          "a SET TimeZone between two reads reaches the next literal");
  f.t.Query(string("SET athena_engine_version = '") + duckdb::ATHENA_ENGINE_VERSION_3 + "'");
  Check(Contains(f.t.QueryError(midnight), "the catalog attached on DuckDB") &&
            f.athena.Submissions().size() == pushed + 2,
        "routed for engine version 3 the read is refused before submission");
}

FED_TEST(TimeTravelOnAGlueViewIsRefusedByName) {
  FedTestDB t;
  MockAthena athena(t);
  WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, false);
  MockTable view;
  view.name = "tt_v";
  view.table_type = "VIRTUAL_VIEW";
  view.columns = {{"id", "int"}};
  athena.AddTable("tdb", view, "SELECT 1 AS id");
  FastPolling(t);
  AttachAthena(t);
  NoPushdown(t);
  const auto error = t.QueryError("SELECT * FROM ath.tdb.tt_v AT (VERSION => 5)");
  Check(Contains(error, "tt_v is a view") && athena.Submissions().empty(),
        "a Glue view read at a version is refused, naming the view, before anything is submitted, since the engine "
        "would answer "
        "the view's current rows: " +
            error);
  CheckEq(t.Scalar("SELECT count(*) FROM ath.tdb.tt_v"), "1", "the view itself still reads");
}

FED_TEST(TimeTravelFilteredReadOnTheCsvRouteKeepsTheClause) {
  Fixture f(false);
  NoPushdown(f.t);
  f.athena.store_query_rewrite = [](const string &query) {
    return duckdb::StringUtil::Replace(query, " AT (VERSION => 5)", "");
  };
  f.t.Query("SELECT name FROM ath.tdb.tt AT (VERSION => 5) WHERE id = 2");
  CheckEq(f.athena.LastQuery(), "SELECT id, \"name\" FROM tdb.tt AT (VERSION => 5) WHERE (id = 2)",
          "the narrowed read keeps the version clause ahead of its WHERE, after the snapshot's columns were declared");
}

FED_TEST(TimeTravelFunctionValuedPointerIsBoundAgainOnTheCsvRoute) {
  Fixture f(false);
  f.athena.store_query_rewrite = [](const string &query) {
    auto result = duckdb::StringUtil::Replace(query, " AT (VERSION => 5)", "");
    return duckdb::StringUtil::Replace(result, " AT (VERSION => 6)", "");
  };
  NoPushdown(f.t);
  f.t.Query("SET VARIABLE snapshot = 5");
  f.t.Query("PREPARE at_var AS SELECT * FROM ath.tdb.tt AT (VERSION => getvariable('snapshot'))");
  CheckEq(Joined(f.t.Rows("EXECUTE at_var")), "1|one", "the first execution reads the synthetic snapshot");
  CheckEq(f.athena.LastQuery(), CSV_VERSION_WIRE, "EXECUTE binds a function-valued pointer and reads at its value");
  f.t.Query("SET VARIABLE snapshot = 6");
  CheckEq(Joined(f.t.Rows("EXECUTE at_var")), "1|one", "the next execution reads the synthetic snapshot");
  CheckEq(f.athena.LastQuery(), "SELECT id, \"name\" FROM tdb.tt AT (VERSION => 6)",
          "and binds it again at the next EXECUTE");
  const auto submitted = f.athena.Submissions();
  Check(submitted.size() == 4 && submitted[0].query == MetadataQueryOf(VERSION_WIRE) &&
            submitted[2].query == MetadataQueryOf("SELECT * FROM tdb.tt AT (VERSION => 6)"),
        "each bound version declares its own schema once");
  f.t.Query(string("SET athena_engine_version = '") + duckdb::ATHENA_ENGINE_VERSION_3 + "'");
  Check(Contains(f.t.QueryError("EXECUTE at_var"), "the catalog attached on DuckDB") &&
            f.athena.Submissions().size() == submitted.size(),
        "routed for engine version 3 the EXECUTE is refused before submission");
}

FED_TEST(TimeTravelCsvTimestampTypeDiscoveryUsesTheSnapshot) {
  {
    FedTestDB t;
    MockAthena athena(t);
    WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, false);
    MockTable table;
    table.name = "stamped";
    table.columns = {{"stamp", "timestamp"}};
    athena.AddTable("tdb", table, "SELECT TIMESTAMPTZ '2024-01-02 03:04:05+00' AS stamp");
    athena.force_state = "SUCCEEDED";
    athena.override_metadata = true;
    athena.metadata = {{"stamp", "timestamp with time zone", 3, 0}};
    athena.csv_body = "\"stamp\"\n\"2024-01-02 03:04:05+00\"\n";
    FastPolling(t);
    AttachAthena(t);
    NoPushdown(t);
    const string statement = "SELECT * FROM ath.tdb.stamped AT (VERSION => 5)";
    const string wire = "SELECT stamp FROM tdb.stamped AT (VERSION => 5)";
    CheckEq(t.Described(statement), "stamp|TIMESTAMP WITH TIME ZONE",
            "the snapshot's timestamp metadata supplies the scan type");
    const auto submitted = athena.Submissions();
    Check(submitted.size() == 1 && Contains(submitted[0].query, "FROM tdb.stamped AT (VERSION => 5)") &&
              Contains(submitted[0].query, "LIMIT 0") && athena.S3Gets().empty(),
          "the type query names the requested snapshot and reads no result object");
    CheckEq(Joined(t.Rows(statement)), "2024-01-02 03:04:05+00", "the CSV scan preserves the zoned timestamp");
    const auto scanned = athena.Submissions();
    Check(scanned.size() == 2 && scanned[1].query == wire && athena.S3Gets().size() == 1,
          "the data read names the same snapshot and reuses the adopted type");
  }
}
