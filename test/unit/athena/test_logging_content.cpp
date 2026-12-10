// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "mock_athena.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

const string PRIVATE_VALUE = "private-literal-719";

vector<string> ExtensionLogs(FedTestDB& t) {
  return t.Rows("SELECT message FROM duckdb_logs WHERE type IN ('athena', 'athena.transport')");
}

}

FED_TEST(LoggingOmitsSqlLiteralsAcrossResultRoutes) {
  for (const bool managed : {true, false}) {
    AttachedWorkGroup f(managed);
    TraceLogging(f.t);
    const vector<string> fetchers =
        managed ? vector<string>{"auto", "GetQueryResults"} : vector<string>{"auto", "S3", "GetQueryResults"};
    for (const auto& fetcher : fetchers) {
      f.t.Query("SET athena_result_fetcher = '" + fetcher + "'");
      CheckEq(f.t.Scalar("SELECT value FROM athena_query('ath', 'SELECT ''" + PRIVATE_VALUE + "'' AS value')"),
              PRIVATE_VALUE, "the literal still reaches the service and result consumer");
      Check(Contains(f.athena.LastQuery(), PRIVATE_VALUE), "submission preserves the SQL literal");
    }
    const auto logs = ExtensionLogs(f.t);
    Check(!AnyContains(logs, PRIVATE_VALUE), "no result route records the SQL literal");
    Check(AnyContains(logs, "SQL bytes") && AnyContains(logs, "execution "),
          "size and execution diagnostics remain available");
  }
}

FED_TEST(LoggingOmitsSqlFromPushdownRefusalsAndWrites) {
  AttachedWorkGroup f(true, {"SET athena_enable_remote_pushdown = false"});
  f.athena.accept_writes = true;
  TraceLogging(f.t);
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders WHERE name = '" + PRIVATE_VALUE + "'"), "0",
          "a declined pushdown retains local filtering");
  Check(AnyContains(ExtensionLogs(f.t), "pushdown declined"), "the refusal remains observable");
  f.t.Query("INSERT INTO ath.sales.orders (id, name) VALUES (7, '" + PRIVATE_VALUE + "')");
  f.t.Query("CREATE TABLE ath.sales.private_log_test AS SELECT '" + PRIVATE_VALUE + "' AS value");
  const auto logs = ExtensionLogs(f.t);
  Check(!AnyContains(logs, PRIVATE_VALUE), "refusal, write and DDL diagnostics omit the SQL literal");
  Check(AnyContains(logs, "statement rendered") && AnyContains(logs, "DDL rendered"),
        "write and DDL operations remain observable");
}

FED_TEST(LoggingOmitsLiteralsFromDialectRefusals) {
  AttachedWorkGroup f(true);
  TraceLogging(f.t);
  const string literal = "340282366920938463463374607431768211455";
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders WHERE ath.sales.orders.id > 0 AND CAST(id AS UHUGEINT) < " +
                     literal),
          "3", "a declined statement carrying a literal answers locally");
  const auto logs = ExtensionLogs(f.t);
  Check(AnyContains(logs, "pushdown declined on ath: a column reference beginning with the catalog name"),
        "the refusal names the construct");
  Check(!AnyContains(logs, literal), "the dialect refusal omits the literal value");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders WHERE CAST(id AS UHUGEINT) < " + literal), "3",
          "a shipped statement carrying the literal answers through the source");
  Check(!AnyContains(ExtensionLogs(f.t), literal), "the shipped statement's diagnostics omit the literal too");
}

FED_TEST(LoggingOmitsLiteralsAndFieldNamesFromLossyTypeRefusals) {
  AttachedWorkGroup f(true);
  TraceLogging(f.t);
  const string bits = "101101001011";
  CheckEq(f.t.Scalar("SELECT B'" + bits + "' FROM ath.sales.orders LIMIT 1"), bits, "a BIT literal stays local");
  CheckEq(f.t.Scalar("SELECT TIMETZ '07:08:09+03' FROM ath.sales.orders LIMIT 1"), "07:08:09+03",
          "a TIMETZ value keeps its offset");
  CheckEq(f.t.Scalar("SELECT CAST(NULL AS STRUCT(\"" + PRIVATE_VALUE + "\" BIT)) FROM ath.sales.orders LIMIT 1"),
          "NULL", "a nested BIT type stays local");
  const auto logs = ExtensionLogs(f.t);
  Check(AnyContains(logs, "pushdown declined on ath: a BIT literal") &&
            AnyContains(logs, "pushdown declined on ath: a CAST to BIT or TIMETZ"),
        "the type refusals name their constructs: " + Joined(LogLines(f.t, "Athena query: pushdown declined")));
  Check(!AnyContains(logs, bits) && !AnyContains(logs, "07:08:09+03") && !AnyContains(logs, PRIVATE_VALUE),
        "the refusal does not log literals or nested field names");
}

FED_TEST(LoggingOmitsServiceMessagesDuringRetriesAndFailures) {
  AttachedWorkGroup f(true);
  TraceLogging(f.t);
  FailOnce(f.athena, "StartQueryExecution", FakeResponse::Error(503, "ServiceUnavailableException", PRIVATE_VALUE));
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "a retry still completes the statement");
  Check(AnyContains(ExtensionLogs(f.t), "retrying in"), "the retry remains observable");
  f.athena.override_op["StartQueryExecution"] = FakeResponse::Error(400, "InvalidRequestException", PRIVATE_VALUE);
  Check(Contains(f.t.QueryError("SELECT count(*) FROM ath.sales.orders"), PRIVATE_VALUE),
        "the service diagnostic is still returned to the caller");
  f.athena.override_op.erase("StartQueryExecution");
  f.athena.force_state = "FAILED";
  f.athena.force_reason = PRIVATE_VALUE;
  Check(Contains(f.t.QueryError("SELECT count(*) FROM ath.sales.orders"), PRIVATE_VALUE),
        "execution failure details are still returned to the caller");
  Check(!AnyContains(ExtensionLogs(f.t), PRIVATE_VALUE), "service message content never enters extension logs");
}
