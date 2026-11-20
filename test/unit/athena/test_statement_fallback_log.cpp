// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "mock_athena.hpp"
#include "source/result_source.hpp"

using namespace fedtest;
using duckdb::AthenaEngineVersion;
using duckdb::FederationAthenaConfig;
using duckdb::FederationAthenaStatementWrites;
using std::string;

namespace {

string FallbackCount(FedTestDB &t, const string &suffix = "%") {
  return t.Scalar(
      "SELECT count(*) FROM duckdb_logs WHERE type = 'athena' AND log_level = 'DEBUG' "
      "AND message LIKE 'Athena query: statement " +
      suffix + "'");
}

}

FED_TEST(StatementFallbackLogsTheDecisionWithoutSubmitting) {
  FedTestDB t;
  MockAthena athena(t);
  FederationAthenaConfig config;
  t.Query("CALL enable_logging('athena')");
  Check(FederationAthenaStatementWrites(t.Context(), config, AthenaEngineVersion::V3, "MSCK REPAIR TABLE sales.orders",
                                        {}),
        "an unparsed write keeps its deferred count shape");
  CheckEq(FallbackCount(
              t, "could not be parsed, so its first word ''MSCK'' classifies it on Athena engine version 3 as WRITES"),
          "1", "the parser failure logs its word, engine and classification once at debug level");
  CheckThrows([&] { FederationAthenaStatementWrites(t.Context(), config, AthenaEngineVersion::V3, "-- note", {}); },
              "not submitted", "text without a statement keeps its refusal");
  CheckEq(FallbackCount(
              t, "parsed to no statement, so its first word '''' classifies it on Athena engine version 3 as UNKNOWN"),
          "1", "empty parsed input is distinguished from a parser failure");
  CheckThrows(
      [&] {
        FederationAthenaStatementWrites(t.Context(), config, AthenaEngineVersion::V3,
                                        "GRANT SELECT ON sales.orders TO ROLE analyst", {});
      },
      "not submitted", "an unknown shape is still refused");
  CheckEq(
      FallbackCount(
          t, "could not be parsed, so its first word ''GRANT'' classifies it on Athena engine version 3 as UNKNOWN"),
      "1", "a refused first-word classification is logged too");
  CheckEq(FallbackCount(t), "3", "only the three fallback decisions are logged");
  Check(athena.Submissions().empty(), "classification submits no statement");
}

FED_TEST(StatementFallbackKeepsMetadataAndParsedDecisionsSilent) {
  FedTestDB t;
  FederationAthenaConfig config;
  t.Query("CALL enable_logging('athena')");
  for (auto engine : {AthenaEngineVersion::V3, AthenaEngineVersion::V4}) {
    Check(FederationAthenaStatementWrites(t.Context(), config, engine, "DROP TABLE sales.orders", {}),
          "a parsed write keeps its count shape");
    Check(!FederationAthenaStatementWrites(t.Context(), config, engine, "SELECT 1", {}), "a parsed read stays a read");
    Check(!FederationAthenaStatementWrites(t.Context(), config, engine, "SHOW TBLPROPERTIES sales.orders", {}),
          "recognized metadata remains a read");
    CheckThrows(
        [&] { FederationAthenaStatementWrites(t.Context(), config, engine, "SELECT 1; DELETE FROM sales.orders", {}); },
        "not submitted", "multiple statements remain refused before the first-word fallback");
  }
  CheckEq(FallbackCount(t), "0", "parser, metadata and multi-statement decisions do not claim a first-word fallback");
}

FED_TEST(StatementFallbackKeepsEngineSpecificReads) {
  FedTestDB t;
  FederationAthenaConfig config;
  config.engine_version = duckdb::ATHENA_ENGINE_VERSION_3;
  const string sql = "SELECT CAST(name AS ARRAY(VARCHAR)) FROM sales.orders";
  t.Query("CALL enable_logging('athena')");
  Check(!FederationAthenaStatementWrites(t.Context(), config, AthenaEngineVersion::V3, sql, {}),
        "engine version 3 retains its unparsed read syntax");
  config.engine_version.clear();
  CheckThrows([&] { FederationAthenaStatementWrites(t.Context(), config, AthenaEngineVersion::V4, sql, {}); },
              "not submitted", "engine version 4 still refuses the same unknown syntax");
  CheckEq(FallbackCount(
              t, "could not be parsed, so its first word ''SELECT'' classifies it on Athena engine version 3 as READS"),
          "1", "the diagnostic identifies the engine that accepts the read");
  CheckEq(
      FallbackCount(t, "could not be parsed, so its first word ''SELECT'' classifies it on Athena DuckDB as UNKNOWN"),
      "1", "the diagnostic identifies the engine that refuses the same syntax");
  CheckEq(FallbackCount(t), "2", "each engine logs its own fallback decision once");
}

FED_TEST(StatementFallbackKeepsReturningWritesRefused) {
  FedTestDB t;
  MockAthena athena(t);
  FederationAthenaConfig config;
  const string sql = "INSERT INTO sales.orders SELECT CAST(ARRAY[1] AS ARRAY(INTEGER)) RETURNING id";
  t.Query("CALL enable_logging('athena')");
  for (auto engine : {AthenaEngineVersion::V3, AthenaEngineVersion::V4}) {
    CheckThrows([&] { FederationAthenaStatementWrites(t.Context(), config, engine, sql, {}); },
                "RETURNING is not supported", "an unparsed returning write is refused");
  }
  CheckEq(
      FallbackCount(
          t, "could not be parsed, so its first word ''INSERT'' classifies it on Athena engine version 3 as RETURNING"),
      "1", "the V3 diagnostic distinguishes a returning write");
  CheckEq(
      FallbackCount(t, "could not be parsed, so its first word ''INSERT'' classifies it on Athena DuckDB as RETURNING"),
      "1", "the V4 diagnostic distinguishes a returning write");
  CheckEq(FallbackCount(t), "2", "returning writes log one decision per engine");
  Check(athena.Submissions().empty(), "refused returning writes are not submitted");
}

FED_TEST(StatementFallbackKeepsPreparedWritesDeferred) {
  FedTestDB t;
  MockAthena athena(t);
  FastPolling(t);
  AddOrders(athena);
  AttachAthena(t);
  athena.prepared_statements["p@1:x"] = "INSERT INTO sales.orders (id) VALUES (1)";
  t.Query("CALL enable_logging('athena')");
  auto prepared = t.con.Prepare("SELECT * FROM athena_query('ath', 'EXECUTE p@1:x USING 1')");
  Check(!prepared->HasError(), "an unparsed EXECUTE still binds its prepared write");
  Check(athena.Count("GetPreparedStatement") == 1 && athena.Submissions().empty(),
        "binding looks up the prepared text without submitting it");
  CheckEq(
      FallbackCount(t, "could not be parsed, so its first word ''EXECUTE'' classifies it on Athena DuckDB as EXECUTE"),
      "1", "the diagnostic identifies EXECUTE before its prepared text is classified");
}

FED_TEST(StatementFallbackLogsTheWordTheRoutedEngineReads) {
  FedTestDB t;
  MockAthena athena(t);
  FederationAthenaConfig config;
  const string sql = BehindNestedComments("MSCK REPAIR TABLE sales.orders");
  t.Query("CALL enable_logging('athena')");
  Check(FederationAthenaStatementWrites(t.Context(), config, AthenaEngineVersion::V3, sql, {}),
        "engine version 3 closes the comment early and reaches the hidden write");
  config.engine_version = duckdb::ATHENA_ENGINE_DUCKDB;
  Check(!FederationAthenaStatementWrites(t.Context(), config, AthenaEngineVersion::V4, sql, {}),
        "Athena DuckDB nests the comment and parses the trailing read");
  CheckEq(FallbackCount(
              t, "could not be parsed, so its first word ''MSCK'' classifies it on Athena engine version 3 as WRITES"),
          "1", "the diagnostic names the word the routed engine reads, not the raw text");
  CheckEq(FallbackCount(t), "1", "the parsed Athena DuckDB reading claims no fallback");
  Check(athena.Submissions().empty(), "classification submits no statement");
}

FED_TEST(StatementFallbackRespectsDisabledLogging) {
  FedTestDB t;
  FederationAthenaConfig config;
  Check(FederationAthenaStatementWrites(t.Context(), config, AthenaEngineVersion::V3, "MSCK REPAIR TABLE sales.orders",
                                        {}),
        "classification still works with logging disabled");
  CheckEq(FallbackCount(t), "0", "disabled logging records no fallback");
}

FED_TEST(StatementFallbackIgnoresEmptyStatementsButRefusesMultipleStatements) {
  FedTestDB t;
  FederationAthenaConfig config;
  for (auto engine : {AthenaEngineVersion::V3, AthenaEngineVersion::V4}) {
    Check(FederationAthenaStatementWrites(t.Context(), config, engine, ";/* before */;MSCK REPAIR TABLE sales.orders;;",
                                          {}),
          "the first nonempty statement determines the fallback write classification");
    Check(!FederationAthenaStatementWrites(t.Context(), config, engine, ";SHOW TBLPROPERTIES sales.orders;;", {}),
          "one metadata read remains a read");
    for (const auto *sql : {";;", ";MSCK REPAIR TABLE sales.orders;;SELECT 1;", ";SHOW COLUMNS FROM; sales.orders;"}) {
      CheckThrows([&] { FederationAthenaStatementWrites(t.Context(), config, engine, sql, {}); }, "not submitted",
                  "empty input and multiple nonempty statements remain refused");
    }
  }
}
