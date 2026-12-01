// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <algorithm>
#include <atomic>
#include <utility>

#include "mock_athena.hpp"
#include "source/profile.hpp"

using namespace fedtest;
using std::string;

namespace {

struct QueryFixture {
  explicit QueryFixture(const string &options = "") : athena(t) {
    AddOrders(athena);
    FastPolling(t);
    AttachAthena(t, options);
    t.http->ClearRequests();
  }
  FedTestDB t;
  MockAthena athena;
};

void UseFileResultWorkgroup(MockAthena &athena) {
  athena.workgroups["primary"].managed_results = false;
  athena.workgroups["primary"].output_location = "s3://results-bucket/prefix/";
}

struct ParameterFixture {
  explicit ParameterFixture(const string &options = "") : athena(t) {
    UseFileResultWorkgroup(athena);
    athena.duckdb_accepts_execution_parameters = true;
    AddOrders(athena);
    FastPolling(t);
    AttachAthena(t, options);
    t.http->ClearRequests();
  }
  FedTestDB t;
  MockAthena athena;
};

string CarriedParameters(MockAthena &athena) {
  duckdb::vector<string> carried;
  for (const auto &submission : athena.Submissions()) {
    carried.push_back(Joined(submission.execution_parameters));
  }
  return duckdb::StringUtil::Join(carried, "|");
}

void CheckPrepareBindsAtExecute(FedTestDB &t, MockAthena &athena, const string &route) {
  t.Query("PREPARE p AS SELECT name FROM athena_query('ath', 'SELECT name FROM sales.orders WHERE id = ?', $1)");
  Check(athena.Submissions().empty(), route + ": PREPARE submits nothing");
  CheckEq(Joined(t.Rows("EXECUTE p(3)")), "cy", route + ": the first EXECUTE's rows");
  CheckEq(Joined(t.Rows("EXECUTE p(2)")), "bob", route + ": the second EXECUTE's rows");
  CheckEq(Joined(t.Rows("EXECUTE p(3)")), "cy", route + ": the first value again");
  Check(t.Rows("EXECUTE p(NULL)").empty(), route + ": a NULL value matches no row");
  CheckEq(CarriedParameters(athena), "CAST('3' AS INTEGER)|CAST('2' AS INTEGER)|CAST('3' AS INTEGER)|NULL",
          route + ": one submission per EXECUTE, each with its own value, a repeated value included");
}

void CheckPreparedValuesChangeType(FedTestDB &t, MockAthena &athena, const string &route) {
  t.Query("PREPARE q AS SELECT v FROM athena_query('ath', 'SELECT ? AS v', $1)");
  CheckEq(t.Scalar("EXECUTE q(1)"), "1", route + ": an integer value");
  CheckEq(t.Scalar("EXECUTE q('x')"), "x", route + ": then a text value through the same prepared statement");
  CheckEq(CarriedParameters(athena), "CAST('1' AS INTEGER)|'x'", route + ": each EXECUTE carries its own spelling");
}

void CheckUnboundMarkerRefused(FedTestDB &t, MockAthena &athena, const string &route) {
  for (auto sql :
       {"SELECT ? AS v", "SELECT $1 AS v", "SELECT * FROM (SELECT ? AS v) t",
        "INSERT INTO sales.orders VALUES (?, ?, ?, ?)", "UPDATE sales.orders SET name = ? WHERE id = 1",
        "DELETE FROM sales.orders WHERE id = ?", "CREATE TABLE sales.copy AS SELECT ? AS v",
        "COPY (SELECT ? AS v) TO ''s3://bucket/x''", "EXPLAIN SELECT ? AS v", "EXECUTE p(?)",
        "SELECT ? AS v, ''C:\\'' AS p", "UNLOAD (SELECT ? AS v) TO ''s3://bucket/x'' WITH (format = ''PARQUET'')",
        "UNLOAD (SELECT ? AS v) TO ''s3://bucket/x'' -- it\\''s",
        "CREATE EXTERNAL TABLE sales.t (a string) ROW FORMAT DELIMITED FIELDS TERMINATED BY '','' ESCAPED BY "
        "''\\\\'' LOCATION ''s3://bucket/'' TBLPROPERTIES (''q'' = ?)"}) {
    auto error = t.QueryError(AthenaQueryOf(sql));
    Check(Contains(error, "parameter marker, a ? or numbered $ marker") &&
              Contains(error, "further athena_query argument") && Contains(error, "PREPARE and EXECUTE"),
          route + ": refused before submission, naming both remedies: " + sql + " -> " + error);
  }
  auto error = t.QueryError(AthenaQueryOf("SELECT $name AS v"));
  Check(Contains(error, "named parameter marker") && Contains(error, "Write it as ?") &&
            Contains(error, "PREPARE and EXECUTE"),
        route + ": a named marker is refused with the remedy that fits it: " + error);
  Check(athena.Submissions().empty(), route + ": nothing reached Athena");
  CheckEq(t.Scalar(AthenaQueryOf("SELECT ''c?d'' AS v")), "c?d", route + ": a question mark inside a literal is text");
  CheckEq(t.Scalar(AthenaQueryOf("SELECT 2 AS v -- ?")), "2", route + ": and one inside a comment is ignored");
  CheckEq(t.Scalar(AthenaQueryOf("SELECT ''It''''s a ?'' AS v")), "It's a ?",
          route + ": and one after an escaped quote is text");
  CheckEq(t.Scalar(AthenaQueryOf("/* ? */ SELECT 3 AS v")), "3", route + ": and one inside a block comment is ignored");
  Check(athena.Submissions().size() == 4, route + ": only the four controls executed");
  Check(Contains(t.QueryError(AthenaQueryOf("PREPARE q AS SELECT ?::INTEGER AS v")),
                 "only SELECTs can run in the store, got: PREPARE q AS SELECT ?::INTEGER AS v"),
        route + ": a PREPARE keeps its markers and reaches Athena as written");
  for (auto sql :
       {"PREPARE q FROM SELECT ?", "UNLOAD (SELECT ''?'' AS v) TO ''s3://bucket/x''",
        "UNLOAD (SELECT 1 AS v) TO ''s3://bucket/x'' -- why?", "UNLOAD (SELECT 1 AS \"a?b\") TO ''s3://bucket/x''",
        "CREATE EXTERNAL TABLE sales.t (a string COMMENT ''what\\''s this?'') LOCATION ''s3://bucket/''"}) {
    const auto before = athena.Submissions().size();
    Check(!Contains(t.QueryError(AthenaQueryOf(sql)), "parameter marker") && athena.Submissions().size() == before + 1,
          route + ": text DuckDB cannot parse is submitted when its question mark is not a bare marker: " + sql);
  }
  const auto before = athena.Submissions().size();
  error = t.QueryError("SELECT * FROM athena_query('ath', 'SELECT $1 AS v', 42)");
  Check(!Contains(error, "parameter marker") && athena.Submissions().size() == before + 1,
        route + ": a numbered marker with a value is the service's call: " + error);
}

void AcceptOneInsert(MockAthena &athena) {
  athena.accept_writes = true;
  ExpectUpdateCountStatement(athena, "DML", "INSERT", "", UpdateCountResults(1));
}

void CheckDeferredWriteCarriesValues(FedTestDB &t, MockAthena &athena, const string &route) {
  AcceptOneInsert(athena);
  CheckEq(Joined(t.Rows("SELECT * FROM athena_query('ath', 'INSERT INTO sales.orders VALUES (?, ?, ?, ?)', 4, "
                        "'Initech', 40.00, DATE '2026-01-04')")),
          "1", route + ": the write's count row comes back");
  auto submissions = athena.Submissions();
  Check(submissions.size() == 1, route + ": one deferred submission");
  if (submissions.size() == 1) {
    CheckEq(submissions[0].query, "INSERT INTO sales.orders VALUES (?, ?, ?, ?)",
            route + ": the write keeps its markers");
    CheckEq(Joined(submissions[0].execution_parameters),
            "CAST('4' AS INTEGER);'Initech';CAST('40.00' AS DECIMAL(4,2));CAST('2026-01-04' AS DATE)",
            route + ": the values rode the write");
  }
}
}

FED_TEST(QueryShipsTheTextUnchanged) {
  QueryFixture f;
  auto rows = f.t.Rows("SELECT * FROM athena_query('ath', '  SELECT name FROM sales.orders WHERE id = 3  ')");
  Check(rows.size() == 1 && rows[0] == "cy", "the statement's rows come back");
  CheckEq(f.athena.LastQuery(), "SELECT name FROM sales.orders WHERE id = 3",
          "the text goes out trimmed and unchanged");
  Check(f.athena.Submissions().size() == 1, "one execution");
}

FED_TEST(QueryRunsEachReadOnce) {
  for (const string route : {"csv", "paged", "stream"}) {
    AttachedWorkGroup f(route != "csv", route == "paged"
                                            ? duckdb::vector<string>{"SET athena_result_fetcher = 'GetQueryResults'"}
                                            : duckdb::vector<string>{});
    CheckEq(f.t.Scalar(AthenaQueryOf("SELECT 42 AS x")), "42", route + ": the read answers its row");
    const auto submitted = f.athena.Submissions();
    Check(submitted.size() == 1 && submitted.front().query == "SELECT 42 AS x",
          route + ": one StartQueryExecution per athena_query call, carrying the statement as written: " +
              SubmittedQueries(f.athena));
    CheckEq(f.t.Described(AthenaQueryOf("SELECT 1 AS a, 2 AS a")), "a|INTEGER;a_1|INTEGER",
            route + ": duplicate output names bind as DuckDB names them");
    Check(f.athena.Submissions().size() == 2 && f.athena.LastQuery() == "SELECT 1 AS a, 2 AS a",
          route + ": DESCRIBE binds from the statement's own execution: " + SubmittedQueries(f.athena));
  }
}

namespace {

const char RESCAN[] =
    "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT r.n + 1 FROM r JOIN athena_query('ath', 'SELECT 13 AS rec') q "
    "ON true WHERE r.n < 3) SELECT count(*) FROM r";

duckdb::vector<string> RouteSettings(const string &route) {
  return route == "paged" ? duckdb::vector<string>{"SET athena_result_fetcher = 'GetQueryResults'"}
                          : duckdb::vector<string>{};
}

bool AllReadOneExecution(const duckdb::vector<string> &gets, idx_t from, idx_t count) {
  for (idx_t i = from; i < from + count; i++) {
    if (i >= gets.size() || gets[i] != gets[from]) {
      return false;
    }
  }
  return true;
}

}

FED_TEST(QueryRescanOfAColdCallReadsTheStreamOpenedAtBindAgain) {
  for (const string route : {"csv", "paged", "stream"}) {
    AttachedWorkGroup f(route != "csv", RouteSettings(route));
    CheckEq(f.t.Scalar(RESCAN), "3", route + ": a recursive CTE scans one call once per iteration");
    Check(f.athena.Submissions().size() == 1,
          route + ": the three scans share the execution the bind ran: " + SubmittedQueries(f.athena));
    f.t.Query("BEGIN TRANSACTION");
    CheckEq(f.t.Scalar(RESCAN), "3", route + ": inside a transaction");
    f.t.Query("COMMIT");
    Check(f.athena.Submissions().size() == 2, route + ": once more: " + SubmittedQueries(f.athena));
    f.t.Query("SET athena_schema_cache_entries = 0");
    f.t.Query("CALL athena_clear_cache()");
    CheckEq(f.t.Scalar(RESCAN), "3", route + ": cold again, with the schema cache cleared and turned off");
    Check(f.athena.Submissions().size() == 3, route + ": once more: " + SubmittedQueries(f.athena));
    if (route == "stream") {
      const auto gets = f.athena.StreamGets();
      Check(gets.size() == 9 && AllReadOneExecution(gets, 0, 3) && AllReadOneExecution(gets, 3, 3) &&
                AllReadOneExecution(gets, 6, 3) && gets[0] != gets[3] && gets[3] != gets[6],
            "stream: the first scan takes the stream opened at bind and the next two read that execution again: " +
                Joined(gets));
    }
  }
}

FED_TEST(QueryRescanReadFailureIsRefusedInTheWordsOfAFirstRead) {
  AttachedWorkGroup f(true);
  CheckEq(f.t.Scalar(RESCAN), "3", "a first run caches the call's schema");
  const auto refuse = [&f](idx_t refused) {
    f.athena.shape_stream = [refused](FakeResponse &response, idx_t nth) {
      if (nth == refused) {
        response = FakeResponse::Error(500, "InternalServerException", "mock refusing this read");
      }
    };
  };
  refuse(4);
  const auto first_read = f.t.QueryError(RESCAN);
  refuse(6);
  const auto further_read = f.t.QueryError(RESCAN);
  f.athena.shape_stream = nullptr;
  Check(Contains(first_read, "mock refusing this read") && Contains(first_read, "qid-2"),
        "a refused first read of the call's own execution fails the statement, naming that execution: " + first_read);
  Check(Contains(further_read, "qid-3") && !Contains(further_read, "qid-2"),
        "a refused further read names the execution it re-read: " + further_read);
  CheckEq(duckdb::StringUtil::Replace(further_read, "qid-3", "qid-2"), first_read,
          "and fails the statement in the same words as a refused first read");
  Check(f.athena.Submissions().size() == 3, "and neither statement runs the call again: " + SubmittedQueries(f.athena));
}

FED_TEST(QueryPlanCopiesOfOneCallShareItsExecution) {
  const string copies =
      "WITH q AS NOT MATERIALIZED (SELECT rec FROM athena_query('ath', 'SELECT 13 AS rec')) SELECT (SELECT count(*) "
      "FROM q) + (SELECT max(rec) FROM q)";
  for (const string route : {"csv", "paged", "stream"}) {
    AttachedWorkGroup f(route != "csv", RouteSettings(route));
    CheckEq(f.t.Scalar(copies), "14", route + ": two plan copies of one call, cold");
    CheckEq(f.t.Scalar(copies), "14", route + ": and warm");
    Check(f.athena.Submissions().size() == 2,
          route + ": one execution per statement whatever the engine makes of the CTE: " + SubmittedQueries(f.athena));
    if (route == "stream") {
      const auto gets = f.athena.StreamGets();
      const idx_t half = gets.size() / 2;
      Check(gets.size() % 2 == 0 && half >= 1 && AllReadOneExecution(gets, 0, half) &&
                AllReadOneExecution(gets, half, half) && gets.front() != gets.back(),
            "stream: every read of a statement is of that statement's own execution: " + Joined(gets));
    }
  }
}

FED_TEST(QueryRescanOfATableScanStillSubmitsPerScan) {
  AttachedWorkGroup f(true);
  CheckEq(f.t.Scalar("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT r.n + 1 FROM r JOIN ath.sales.orders o ON "
                     "true WHERE r.n < 3) SELECT count(*) FROM r"),
          "13", "a recursive CTE scanning a catalog table once per iteration");
  Check(f.athena.Submissions().size() == 3,
        "a table scan is outside the re-read: each scan opens its own execution, as before: " +
            SubmittedQueries(f.athena));
}

FED_TEST(QueryRescanOfTwoCallsWithOneTextRunsEachOnce) {
  const string two =
      "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT r.n + 1 FROM r JOIN athena_query('ath', 'SELECT 13 AS rec') a "
      "ON true JOIN athena_query('ath', 'SELECT 13 AS rec') b ON a.rec = b.rec WHERE r.n < 3) SELECT count(*) FROM r";
  for (const string route : {"csv", "paged", "stream"}) {
    AttachedWorkGroup f(route != "csv", RouteSettings(route));
    CheckEq(f.t.Scalar(two), "3", route + ": two calls with one text, each scanned three times");
    Check(f.athena.Submissions().size() == 2,
          route + ": each call runs once and re-reads its own execution: " + SubmittedQueries(f.athena));
    if (route == "stream") {
      const auto gets = f.athena.StreamGets();
      duckdb::vector<string> sorted(gets.begin(), gets.end());
      std::sort(sorted.begin(), sorted.end());
      Check(gets.size() == 6 && sorted[0] == sorted[2] && sorted[3] == sorted[5] && sorted[2] != sorted[3],
            "stream: three reads of each call's execution: " + Joined(gets));
    }
  }
}

FED_TEST(QueryRescanOfAParameterizedCallReadsItsExecutionAgain) {
  for (const string route : {"csv", "paged", "stream"}) {
    AttachedWorkGroup f(route != "csv", RouteSettings(route));
    f.athena.duckdb_accepts_execution_parameters = true;
    CheckEq(f.t.Scalar("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT r.n + 1 FROM r JOIN athena_query('ath', "
                       "'SELECT ? AS rec', 13) q ON true WHERE r.n < 3) SELECT count(*) FROM r"),
            "3", route + ": a parameterized call scanned three times");
    const auto submitted = f.athena.Submissions();
    Check(submitted.size() == 1 && Joined(submitted.back().execution_parameters) == "CAST('13' AS INTEGER)",
          route + ": one execution carrying the value: " + SubmittedQueries(f.athena));
  }
}

FED_TEST(QueryRescanInterruptedWhileReadingAgainIsTheInterrupt) {
  AttachedWorkGroup f(true);
  f.athena.chunk_bytes = 4096;
  const string rescan =
      "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT r.n + 1 FROM r JOIN (SELECT count(*) AS c FROM "
      "athena_query('ath', 'SELECT repeat(''x'', 1024) AS s FROM range(1, 1001) t(i)')) q ON true WHERE r.n < 3) "
      "SELECT count(*) FROM r";
  CheckEq(f.t.Scalar(rescan), "3", "a first run caches the call's schema");
  std::atomic<idx_t> pieces{0};
  f.athena.shape_stream = [&](FakeResponse &response, idx_t nth) {
    if (nth == 5) {
      response.after_piece = [&] {
        if (++pieces == 100) {
          f.t.con.Interrupt();
        }
      };
    }
  };
  const auto error = f.t.QueryError(rescan);
  f.athena.shape_stream = nullptr;
  Check(Contains(error, "nterrupt"),
        "a cancel while a further scan reads the execution again is the interrupt: " + error);
  Check(f.athena.Submissions().size() == 2 && f.athena.StreamGets().size() == 5,
        "the statement ends at that read with its one execution: " + Joined(f.athena.StreamGets()));
  CheckEq(f.t.Scalar(rescan), "3", "and the connection runs the statement again");
}

FED_TEST(QueryRescanOfACallBoundFromTheCacheReadsItsFirstScansExecutionAgain) {
  for (const string route : {"csv", "paged", "stream"}) {
    AttachedWorkGroup f(route != "csv", RouteSettings(route));
    CheckEq(f.t.Described(RESCAN), "count_star()|BIGINT", route + ": DESCRIBE binds the call");
    f.t.Query("SET athena_timeout_seconds = 600");
    CheckEq(f.t.Scalar(RESCAN), "3", route + ": the statement after a SET");
    Check(f.athena.Submissions().size() == 2,
          route + ": one execution for DESCRIBE and one for the three scans: " + SubmittedQueries(f.athena));
    f.t.Query("EXPLAIN ANALYZE " + string(RESCAN));
    Check(f.athena.Submissions().size() == 3,
          route + ": EXPLAIN ANALYZE runs the scans over one execution too: " + SubmittedQueries(f.athena));
    if (route == "stream") {
      const auto gets = f.athena.StreamGets();
      Check(gets.size() == 7 && AllReadOneExecution(gets, 1, 3) && AllReadOneExecution(gets, 4, 3) &&
                gets[0] != gets[1] && gets[1] != gets[4],
            "stream: a bind served from the cache opens no stream, so the first scan runs the call and the next two "
            "read that execution again: " +
                Joined(gets));
    }
  }
}

FED_TEST(QueryRescanAfterACancelReadsOnlyTheNewExecution) {
  const string rescan =
      "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT r.n + 1 FROM r JOIN (SELECT count(*) AS c FROM "
      "athena_query('ath', 'SELECT repeat(''x'', 1024) AS s FROM range(1, 1001) t(i)')) q ON true WHERE r.n < 3) "
      "SELECT count(*) FROM r";
  for (const auto &arm : {std::make_pair(1, 150), std::make_pair(2, 350)}) {
    const idx_t reads = arm.first;
    const idx_t cancel_at = arm.second;
    AttachedWorkGroup f(true);
    f.athena.chunk_bytes = 4096;
    std::atomic<idx_t> pieces{0};
    f.athena.shape_stream = [&](FakeResponse &response, idx_t) {
      response.after_piece = [&] {
        if (++pieces == cancel_at) {
          f.t.con.Interrupt();
        }
      };
    };
    const auto error = f.t.QueryError(rescan);
    f.athena.shape_stream = nullptr;
    const string when = reads == 1 ? "the first scan" : "a further scan";
    Check(Contains(error, "nterrupt"), "a cancel while " + when + " reads is the interrupt: " + error);
    Check(f.athena.Submissions().size() == 1 && f.athena.StreamGets().size() == reads,
          "a cancel during " + when + " ends the statement with its one execution: " + Joined(f.athena.StreamGets()));
    CheckEq(f.t.Scalar(rescan), "3", "the statement runs again after a cancel during " + when);
    const auto gets = f.athena.StreamGets();
    Check(f.athena.Submissions().size() == 2 && gets.size() == reads + 3 && AllReadOneExecution(gets, reads, 3) &&
              gets[reads] != gets[0],
          "the rerun runs the call once and its three scans read only its own execution: " + Joined(gets));
  }
}

FED_TEST(QueryPreparedRescanRunsOncePerExecute) {
  for (const string route : {"csv", "paged", "stream"}) {
    AttachedWorkGroup f(route != "csv", RouteSettings(route));
    f.t.Query("PREPARE p AS " + string(RESCAN));
    CheckEq(f.t.Scalar("EXECUTE p"), "3", route + ": the first EXECUTE");
    CheckEq(f.t.Scalar("EXECUTE p"), "3", route + ": the second EXECUTE");
    Check(f.athena.Submissions().size() == 3,
          route + ": PREPARE runs the call to bind it and each EXECUTE runs it once for its three scans: " +
              SubmittedQueries(f.athena));
    if (route == "stream") {
      const auto gets = f.athena.StreamGets();
      Check(gets.size() == 7 && AllReadOneExecution(gets, 1, 3) && AllReadOneExecution(gets, 4, 3) &&
                gets[1] != gets[0] && gets[4] != gets[1],
            "stream: each EXECUTE reads its own execution, so it sees fresh data: " + Joined(gets));
    }
  }
}

FED_TEST(QueryRescanInTwoConnectionsRunsOncePerConnection) {
  for (const string route : {"csv", "paged", "stream"}) {
    AttachedWorkGroup f(route != "csv", RouteSettings(route));
    duckdb::Connection second(f.t.db);
    for (const auto &sql : RouteSettings(route)) {
      second.Query(sql);
    }
    CheckEq(f.t.Scalar(RESCAN), "3", route + ": the first connection");
    const auto rows = second.Query(RESCAN);
    Check(!rows->HasError() && rows->Fetch()->GetValue(0, 0).ToString() == "3", route + ": the second connection");
    Check(
        f.athena.Submissions().size() == 2,
        route + ": one execution per connection, since held streams are per connection: " + SubmittedQueries(f.athena));
  }
}

FED_TEST(QueryRefusesNullAndEmpty) {
  QueryFixture f;
  auto error = f.t.QueryError("SELECT * FROM athena_query(NULL, 'SELECT 1')");
  Check(Contains(error, "athena_query parameters cannot be NULL"), "NULL catalog: " + error);
  error = f.t.QueryError("SELECT * FROM athena_query('ath', NULL)");
  Check(Contains(error, "athena_query parameters cannot be NULL"), "NULL statement: " + error);
  error = f.t.QueryError("SELECT * FROM athena_query('ath', '   ')");
  Check(Contains(error, "athena_query was given an empty statement"), "blank statement: " + error);
  Check(f.athena.Submissions().empty(), "nothing submitted");
}

FED_TEST(QueryRefusesOtherCatalogs) {
  QueryFixture f;
  auto error = f.t.QueryError("SELECT * FROM athena_query('nope', 'SELECT 1')");
  Check(Contains(error, "nope"), "an unknown catalog is named: " + error);
  f.t.Query("ATTACH ':memory:' AS mem");
  error = f.t.QueryError("SELECT * FROM athena_query('mem', 'SELECT 1')");
  Check(Contains(error, "\"mem\" is a duckdb catalog, not an attached Athena catalog"), "a DuckDB catalog: " + error);
  Check(Contains(error, "ATTACH 'arn:aws:athena' AS <alias> (TYPE athena)"), "says what to do instead");
}

FED_TEST(QueryReadOnlyCatalogAllowsSelectsOnly) {
  QueryFixture f("READ_ONLY");
  CheckEq(f.t.Scalar("SELECT count(*) FROM athena_query('ath', 'SELECT * FROM sales.orders;')"), "3",
          "a single SELECT runs against a read-only catalog");
  Check(Contains(f.t.QueryError("SELECT * FROM athena_query('ath', 'SELECT * FROM sales.orders; SELECT 1')"),
                 "takes one recognized read"),
        "multiple SELECT statements are refused before submission");
  for (auto sql : {"INSERT INTO sales.orders VALUES (9)", "SELECT 1; DROP TABLE sales.orders",
                   "MSCK REPAIR TABLE sales.orders", ";"}) {
    auto error = f.t.QueryError(string("SELECT * FROM athena_query('ath', '") + sql + "')");
    Check(Contains(error, "is attached read-only, and this statement"),
          string("refused on a read-only catalog: ") + sql + " -> " + error);
  }
  Check(f.athena.Submissions().size() == 1, "only the SELECT executed");
}

FED_TEST(QueryReadWriteCatalogAcceptsRecognizedDialectWrites) {
  QueryFixture f;
  auto error = f.t.QueryError("SELECT * FROM athena_query('ath', 'MSCK REPAIR TABLE sales.orders')");
  Check(Contains(error, "ended FAILED"), "a recognized dialect write reaches Athena and fails there: " + error);
  CheckEq(f.athena.LastQuery(), "MSCK REPAIR TABLE sales.orders", "sent unchanged");
}

FED_TEST(QueryReadOnlyGateLexesCommentsAsEngineVersion3Does) {
  QueryFixture f("READ_ONLY");
  const string hidden = BehindNestedComments("INSERT INTO sales.orders VALUES (9)");
  auto error = f.t.QueryError("SELECT * FROM athena_query('ath', '" + hidden + "')");
  Check(Contains(error, "is attached read-only, and this statement") && Contains(error, "under only one of") &&
            f.athena.Submissions().empty(),
        "engine version 3 ends the block comment at the first */ and would run the INSERT, so the gate reads the text "
        "as that engine does and refuses it before anything is submitted, naming the disagreement: " +
            error);
  error = f.t.QueryError("SELECT * FROM athena_query('ath', 'INSERT INTO sales.orders VALUES (9)')");
  Check(Contains(error, "Re-attach without READ_ONLY") && !Contains(error, "under only one of") &&
            f.athena.Submissions().empty(),
        "a write both engines read alike gets the plain refusal, the only one that may suggest dropping READ_ONLY: " +
            error);
  CheckEq(f.t.Scalar("SELECT * FROM athena_query('ath', '-- a note\n/* and another */ SELECT ''/* text */'' AS s')"),
          "/* text */",
          "comments both engines read alike still pass, and a comment opener inside a string literal is text");
  Check(f.athena.Submissions().size() == 1, "one execution: the SELECT");
}

FED_TEST(QueryReadOnlyGateRefusesOnAthenaDuckDbWhatEngineVersion3WouldWrite) {
  QueryFixture f("READ_ONLY");
  const string hidden = BehindNestedComments("INSERT INTO sales.orders VALUES (9)");
  auto error = f.t.QueryError("SELECT * FROM athena_query('ath', '" + hidden + "')");
  Check(Contains(error, "is attached read-only") && f.athena.Submissions().empty(),
        "DuckDB nests the comment and would run the SELECT, but engine version 3 would run the INSERT, and the "
        "workgroup's engine can change while the catalog stays attached, so text the two engines read differently is "
        "refused whichever engine the catalog resolved: " +
            error);
}

FED_TEST(QueryReadOnlyGateRefusesWhatOnlyEngineVersion3ReadsAsASelect) {
  QueryFixture f("READ_ONLY");
  for (auto text :
       {"/* /* */ SELECT 1 -- */ INSERT INTO sales.orders VALUES (9)", "SELECT 1 /* a /* b */", "SELECT 1 /* /* */ */",
        "/* /* */ SELECT 1 -- */ WITH changed AS (DELETE FROM sales.orders RETURNING id) SELECT * FROM changed"}) {
    auto error = f.t.QueryError("SELECT * FROM athena_query('ath', '" + string(text) + "')");
    Check(
        Contains(error, "is attached read-only") && Contains(error, "under only one of") &&
            !Contains(error, "Re-attach without READ_ONLY"),
        string("engine version 3 reads a SELECT where this DuckDB's own lexer reads a write or an unterminated "
               "comment, so the two engines disagree and the gate refuses without suggesting READ_ONLY be dropped: ") +
            text + " -> " + error);
  }
  Check(f.athena.Submissions().empty(), "nothing reached Athena");
  const string differs = "/* /* */ SELECT 1 -- */ SELECT 2";
  auto result = f.t.con.Query("SELECT * FROM athena_query('ath', '" + differs + "')");
  const string error = result->HasError() ? result->GetError() : string();
  Check(!Contains(error, "is attached read-only") && f.athena.LastQuery() == differs &&
            f.athena.Submissions().size() == 1,
        "text both engines read as a plain SELECT passes even though they read different SELECTs, and goes out as "
        "written for the engine to apply its own rules: " +
            error);
}

FED_TEST(QueryReadOnlyGateIgnoresTheEngineSetting) {
  const string hidden = BehindNestedComments("INSERT INTO sales.orders VALUES (9)");
  const string sql = "SELECT * FROM athena_query('ath', '" + hidden + "')";
  QueryFixture f("READ_ONLY");
  for (auto engine : {duckdb::ATHENA_ENGINE_VERSION_3, duckdb::ATHENA_ENGINE_DUCKDB}) {
    f.t.Query("SET athena_engine_version = '" + string(engine) + "'");
    auto error = f.t.QueryError(sql);
    Check(Contains(error, "is attached read-only") && f.athena.Submissions().empty(),
          string("routed to ") + engine +
              " by the setting, the hidden write is still refused with nothing submitted: " + error);
  }
  f.t.Query("RESET athena_engine_version");
  Check(Contains(f.t.QueryError(sql), "is attached read-only") && f.athena.Submissions().empty(),
        "and after the RESET");
}

FED_TEST(QueryReadOnlyGateAcrossTheStatementLifecycle) {
  const string hidden = BehindNestedComments("INSERT INTO sales.orders VALUES (9)");
  const string sql = "SELECT * FROM athena_query('ath', '" + hidden + "')";
  QueryFixture f("READ_ONLY");
  auto prepared = f.t.con.Prepare(sql);
  Check(prepared->HasError() && Contains(prepared->GetError(), "is attached read-only"),
        "PREPARE binds the statement, so the gate refuses it there: " + prepared->GetError());
  for (int round = 1; round <= 2; round++) {
    for (auto prefix : {"EXPLAIN ", "DESCRIBE ", ""}) {
      auto error = f.t.QueryError(prefix + sql);
      Check(Contains(error, "is attached read-only"),
            string("refused under '") + prefix + "' in round " + std::to_string(round) + ": " + error);
    }
  }
  Check(Contains(f.t.QueryError("SELECT * FROM (" + sql + ") a, (" + sql + ") b"), "is attached read-only"),
        "two references in one statement are refused too");
  Check(f.athena.Submissions().empty(), "nothing reached Athena");
  f.t.Query("SET athena_engine_version = '" + string(duckdb::ATHENA_ENGINE_DUCKDB) + "'");
  prepared = f.t.con.Prepare(sql);
  Check(
      prepared->HasError() && Contains(prepared->GetError(), "is attached read-only") && f.athena.Submissions().empty(),
      "routed to DuckDB by the setting, the PREPARE is still refused, because engine version 3 would read a "
      "write in the same text: " +
          prepared->GetError());
  QueryFixture g("READ_ONLY");
  auto bound = g.t.con.Prepare(sql);
  Check(bound->HasError() && Contains(bound->GetError(), "is attached read-only") && g.athena.Submissions().empty(),
        "on a DuckDB catalog the PREPARE is refused the same way on the Arrow route: " + bound->GetError());
}

FED_TEST(QueryReadOnlyGateAppliesWhenACatalogIsReattachedReadOnly) {
  QueryFixture f;
  f.athena.accept_writes = true;
  const string sql = AthenaQueryOf("INSERT INTO sales.orders VALUES (9)");
  auto prepared = f.t.con.Prepare(sql);
  Check(!prepared->HasError() && f.athena.Submissions().empty(),
        "on a read-write catalog the write binds as a deferred write: " +
            (prepared->HasError() ? prepared->GetError() : string("bound")));
  f.t.Query("DETACH ath");
  AttachAthena(f.t, "READ_ONLY");
  auto run = prepared->Execute();
  Check(run->HasError() && Contains(run->GetError(), "is attached read-only") && f.athena.Submissions().empty(),
        "re-attached READ_ONLY under the same name, the statement is bound again and the gate refuses it before "
        "anything is submitted: " +
            (run->HasError() ? run->GetError() : string("ran")));
  Check(Contains(f.t.QueryError(sql), "is attached read-only") && f.athena.Submissions().empty(),
        "and a fresh statement is refused the same way");
}

FED_TEST(QueryReadOnlyGateTracesEachFailedReadingUnderTheDebugSetting) {
  QueryFixture f("READ_ONLY");
  const string traced =
      "SELECT message FROM duckdb_logs WHERE message LIKE 'Athena: skipped parsing the %' ORDER BY timestamp";
  f.t.Query("CALL enable_logging('athena')");
  Check(Contains(f.t.QueryError(AthenaQueryOf("SELEC 1")), "is attached read-only") && f.t.Rows(traced).empty(),
        "with the debug setting off a parse failure refuses silently");
  f.t.Query("CALL enable_logging('athena')");
  f.t.Query("SET logging_level = 'trace'");
  Check(Contains(f.t.QueryError(AthenaQueryOf("SELEC 1")), "nothing but SELECTs"),
        "text neither engine parses is refused as not nothing-but-SELECTs");
  auto lines = f.t.Rows(traced);
  Check(lines.size() == 2 &&
            Contains(lines[0],
                     "Athena: skipped parsing the Athena engine version 3 reading for the read-only check after a "
                     "recoverable failure") &&
            Contains(lines[1],
                     "Athena: skipped parsing the DuckDB reading for the read-only check after a recoverable failure"),
        "each reading that fails to parse traces one line naming the engine: " + Joined(lines));
  Check(Contains(f.t.QueryError(AthenaQueryOf("SELECT $$ -- $$ AS s")), "under only one of"),
        "text only DuckDB parses is refused as a disagreement");
  lines = f.t.Rows(traced);
  Check(lines.size() == 3 && Contains(lines[2],
                                      "skipped parsing the Athena engine version 3 reading for the read-only check "
                                      "after a recoverable failure"),
        "and only the engine version 3 reading is traced for it: " + Joined(lines));
  Check(f.athena.Submissions().empty(), "nothing reached Athena");
}

FED_TEST(QueryParametersTravelSeparately) {
  ParameterFixture f;
  f.t.Query("CALL enable_logging('athena')");
  auto rows = f.t.Rows(
      "SELECT name FROM athena_query('ath', 'SELECT name FROM sales.orders WHERE id = ? AND name <> ?', 3, 'ann')");
  Check(rows.size() == 1 && rows[0] == "cy", "the parameterized statement's rows come back");
  auto submissions = f.athena.Submissions();
  Check(submissions.size() == 1, "one execution");
  if (submissions.size() == 1) {
    CheckEq(submissions[0].query, "SELECT name FROM sales.orders WHERE id = ? AND name <> ?",
            "the text keeps its markers");
    CheckEq(Joined(submissions[0].execution_parameters), "CAST('3' AS INTEGER);'ann'",
            "the values travel as ExecutionParameters");
  }
  auto bodies = f.athena.Bodies("StartQueryExecution");
  Check(!bodies.empty() && Contains(bodies[0], "\"ExecutionParameters\":[\"CAST('3' AS INTEGER)\",\"'ann'\"]"),
        "the body carries the array");
  f.t.Query("SELECT * FROM athena_query('ath', 'SELECT 1')");
  bodies = f.athena.Bodies("StartQueryExecution");
  Check(bodies.size() == 2 && !Contains(bodies[1], "ExecutionParameters"),
        "no extra argument, no array in the request");
  CheckEq(Joined(LogLines(f.t, "Athena query: 2 execution parameters")), "Athena query: 2 execution parameters",
          "the execution logs the parameter count, not the values");
  for (const auto &message : f.t.Rows("SELECT message FROM duckdb_logs")) {
    Check(!Contains(message, "CAST('3' AS INTEGER)") && !Contains(message, "'ann'"),
          "no execution parameter value reaches duckdb_logs: " + message);
  }
}

FED_TEST(QueryParameterSpellings) {
  ParameterFixture f;
  CheckEq(f.t.Scalar("SELECT * FROM athena_query('ath', 'SELECT count(*) FROM (SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, "
                     "?, ?)', NULL, NULL::INTEGER, NULL::VARCHAR, true, 42, 7::SMALLINT, 8::BIGINT, 'it''s', "
                     "1.5::DOUBLE, 1.50, DATE '2024-07-05', TIMESTAMP '2024-07-05 12:34:56.123456', TIME '12:34:56')"),
          "1", "the statement runs in the store with every spelling substituted");
  CheckEq(Joined(f.athena.Submissions().back().execution_parameters),
          "NULL;NULL;NULL;true;CAST('42' AS INTEGER);CAST('7' AS SMALLINT);CAST('8' AS BIGINT);'it''s';"
          "CAST('1.5' AS DOUBLE);CAST('1.50' AS DECIMAL(3,2));CAST('2024-07-05' AS DATE);"
          "CAST('2024-07-05 12:34:56.123456' AS TIMESTAMP);CAST('12:34:56' AS TIME)",
          "typed values preserve their declared type and temporal precision");
  f.t.Query("SELECT * FROM athena_query('ath', 'SELECT ?', '2024-07-05 12:34:56.123456+00'::TIMESTAMPTZ)");
  auto zoned = f.athena.Submissions().back().execution_parameters.at(0);
  Check(zoned.rfind("CAST('", 0) == 0 && Contains(zoned, "' AS TIMESTAMP WITH TIME ZONE)"),
        "a zoned timestamp travels as a CAST of DuckDB's text: " + zoned);
  CheckEq(f.t.Scalar("SELECT s FROM athena_query('ath', 'SELECT ? AS s', '''; DROP TABLE x; --')"),
          "'; DROP TABLE x; --", "an injection-shaped value stays data");
  CheckEq(f.athena.Submissions().back().execution_parameters.at(0), "'''; DROP TABLE x; --'",
          "quotes are doubled, nothing else is touched");
  CheckEq(f.t.Scalar("SELECT s FROM athena_query('ath', 'SELECT ? AS s', 'a\"b\\c' || chr(10))"), "a\"b\\c\n",
          "a value with a double quote, a backslash and a newline round-trips");
  CheckEq(f.athena.Submissions().back().execution_parameters.at(0), "'a\"b\\c\n'",
          "the body carried it as valid JSON, which the mock parsed back");
}

FED_TEST(QueryNonFiniteFloatParametersSpellInfinityAndNaN) {
  ParameterFixture f;
  CheckEq(f.t.Scalar("SELECT * FROM athena_query('ath', 'SELECT count(*) FROM (SELECT ?, ?, ?, ?, ?, ?)', "
                     "'inf'::DOUBLE, '-inf'::DOUBLE, 'nan'::DOUBLE, 'inf'::FLOAT, '-inf'::FLOAT, 'nan'::FLOAT)"),
          "1", "non-finite floats run in the store");
  CheckEq(Joined(f.athena.Submissions().back().execution_parameters),
          "CAST('Infinity' AS DOUBLE);CAST('-Infinity' AS DOUBLE);CAST('NaN' AS DOUBLE);CAST('Infinity' AS FLOAT);"
          "CAST('-Infinity' AS FLOAT);CAST('NaN' AS FLOAT)",
          "inf, -inf and nan travel as Infinity, -Infinity and NaN");
}

FED_TEST(QueryParametersRefusedBeforeSubmission) {
  ParameterFixture f;
  struct Case {
    const char *value;
    const char *words;
  };
  for (auto c :
       {Case{"[[1, 2]]", "is INTEGER[][]"}, Case{"1::HUGEINT", "is HUGEINT"},
        Case{"'infinity'::DATE", "is DATE infinity"}, Case{"'infinity'::TIMESTAMP", "is TIMESTAMP infinity"},
        Case{"'infinity'::TIMESTAMPTZ", "is TIMESTAMP WITH TIME ZONE infinity"},
        Case{"'-infinity'::DATE", "is DATE -infinity"}, Case{"'-infinity'::TIMESTAMP", "is TIMESTAMP -infinity"},
        Case{"INTERVAL '1' DAY", "is INTERVAL"}, Case{"'12:34:56+00'::TIMETZ", "is TIME WITH TIME ZONE"},
        Case{"chr(0) || 'a'", "holds a NUL"}, Case{"{'a': 1}", "is STRUCT(a INTEGER)"}}) {
    auto error = f.t.QueryError(string("SELECT * FROM athena_query('ath', 'SELECT ?', ") + c.value + ")");
    Check(Contains(error, c.words) && Contains(error, "Cast it in SQL"),
          string("refused: ") + c.value + " -> " + error);
  }
  auto error = f.t.QueryError("SELECT * FROM athena_query('ath', 'SELECT ?', 1, repeat('y', 1023))");
  Check(Contains(error, "parameter 2 renders to 1025 code points") && Contains(error, "1024"),
        "over the limit, quotes counted: " + error);
  error = f.t.QueryError("SELECT * FROM athena_query('ath', 'SELECT ?', p := 1)");
  Check(!error.empty(), "a named argument is refused by the binder rather than dropped: " + error);
  Check(f.athena.Submissions().empty(), "nothing submitted");
  CheckEq(f.t.Scalar("SELECT length(s) FROM athena_query('ath', 'SELECT ? AS s', repeat('é', 1022))"), "1022",
          "1024 code points of two-byte characters go out");
  Check(f.athena.Submissions().size() == 1, "one execution");
}

FED_TEST(QueryParametersBindAtExecute) {
  ParameterFixture f;
  CheckPrepareBindsAtExecute(f.t, f.athena, "csv route");
}

FED_TEST(QueryParametersKeyTheSchemaCache) {
  QueryFixture f;
  f.athena.duckdb_accepts_execution_parameters = true;
  CheckEq(f.t.Scalar("SELECT typeof(x) FROM athena_query('ath', 'SELECT ? AS x', 42)"), "INTEGER",
          "first value's type");
  CheckEq(f.t.Scalar("SELECT typeof(x) FROM athena_query('ath', 'SELECT ? AS x', 'abc')"), "VARCHAR",
          "the same text with another value is not served the cached schema");
}

FED_TEST(QueryParametersOnTheStreamRoute) {
  QueryFixture f;
  f.athena.duckdb_accepts_execution_parameters = true;
  CheckPrepareBindsAtExecute(f.t, f.athena, "stream route");
}

FED_TEST(QueryParametersInsideLocalJoin) {
  ParameterFixture f;
  f.t.Query("CREATE TABLE loc(id BIGINT, tag VARCHAR)");
  f.t.Query("INSERT INTO loc VALUES (2, 'two'), (3, 'three')");
  CheckEq(Joined(f.t.Rows(
              "SELECT q.name, l.tag FROM athena_query('ath', 'SELECT id, name FROM sales.orders WHERE id >= ?', "
              "2) q JOIN loc l USING (id) ORDER BY q.name")),
          "bob|two;cy|three", "the parameterized statement joins locally");
  auto submissions = f.athena.Submissions();
  Check(submissions.size() == 1 && Joined(submissions[0].execution_parameters) == "CAST('2' AS INTEGER)",
        "one submission carrying the value");
}

FED_TEST(QueryParametersRefuseEngineVersion3BeforeSubmission) {
  QueryFixture f;
  const string sql = "SELECT name FROM athena_query('ath', 'SELECT name FROM sales.orders WHERE id = ?', 3)";
  f.t.Query(string("SET athena_engine_version = '") + duckdb::ATHENA_ENGINE_VERSION_3 + "'");
  auto error = f.t.QueryError(sql);
  Check(Contains(error, "Nothing was sent to Athena"), "the Trino engine setting is refused: " + error);
  Check(f.athena.Submissions().empty(), "no parameterized statement is sent to engine version 3");
  f.t.Query("RESET athena_engine_version");
  const auto polls = f.athena.Count("GetQueryExecution");
  error = f.t.QueryError(sql);
  Check(Contains(error, "Execution parameters (prepared statements) are not supported"),
        "DuckDB's refusal reaches the user in the service's words: " + error);
  Check(f.athena.Count("GetQueryExecution") == polls, "no execution was created or polled");
  Check(f.athena.Submissions().size() == 1, "the refused submission was attempted once, not retried");
}

FED_TEST(QueryParameterCountMismatchReportsAthenasWords) {
  ParameterFixture f;
  auto error = f.t.QueryError("SELECT * FROM athena_query('ath', 'SELECT ? AS a, ? AS b', 1)");
  Check(Contains(error,
                 "ended FAILED: INVALID_PARAMETER_USAGE: line 1:1: Incorrect number of parameters: expected 2 "
                 "but found 1"),
        "fewer values than markers: " + error);
  error = f.t.QueryError("SELECT * FROM athena_query('ath', 'SELECT ? AS a', 1, 2)");
  Check(Contains(error, "expected 1 but found 2"), "more values than markers: " + error);
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', 'SELECT ''a?b'' AS q, ? AS p', 1)")), "a?b|1",
          "a question mark inside a string literal is not a marker");
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', 'SELECT 1 AS \"a?b\", ? AS p', 1)")), "1|1",
          "nor one inside a quoted identifier");
  Check(f.athena.Submissions().size() == 4, "every statement ran once: the mismatches failed as they bound");
}

FED_TEST(QueryUnboundMarkerRefusedBeforeSubmission) {
  QueryFixture managed;
  CheckUnboundMarkerRefused(managed.t, managed.athena, "arrow route");
  ParameterFixture file;
  CheckUnboundMarkerRefused(file.t, file.athena, "csv route");
}

FED_TEST(QueryReadOnlyCatalogAcceptsMarkers) {
  ParameterFixture f("READ_ONLY");
  CheckEq(Joined(f.t.Rows("SELECT name FROM athena_query('ath', 'SELECT name FROM sales.orders WHERE id = ?', 1)")),
          "ann", "a SELECT with a marker passes the read-only classifier");
}

FED_TEST(QueryParametersRideADeferredWrite) {
  ParameterFixture f;
  CheckDeferredWriteCarriesValues(f.t, f.athena, "csv route");
}

FED_TEST(QueryParametersOnThePagedRoute) {
  ParameterFixture f;
  f.t.Query("SET athena_result_fetcher = 'GetQueryResults'");
  CheckEq(f.t.Scalar("SELECT name FROM athena_query('ath', 'SELECT name FROM sales.orders WHERE id = ?', 2)"), "bob",
          "the paged route serves a parameterized statement");
  auto submissions = f.athena.Submissions();
  Check(submissions.size() == 1 && Joined(submissions[0].execution_parameters) == "CAST('2' AS INTEGER)",
        "the value rode the submission");
}

FED_TEST(QueryParametersRideADeferredWriteOnTheStreamRoute) {
  QueryFixture f;
  f.athena.duckdb_accepts_execution_parameters = true;
  CheckDeferredWriteCarriesValues(f.t, f.athena, "stream route");
}

FED_TEST(QueryIntegerParametersPreserveTypesAndRange) {
  ParameterFixture f;
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', "
                          "'SELECT typeof(?), typeof(?), typeof(?), ? + 1', "
                          "7::SMALLINT, '-2147483648'::INTEGER, 8::BIGINT, 2147483647::BIGINT)")),
          "SMALLINT|INTEGER|BIGINT|2147483648", "integer parameters retain their declared types and arithmetic range");
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', 'SELECT ?, ?', "
                          "'-9223372036854775808'::BIGINT, '9223372036854775807'::BIGINT)")),
          "-9223372036854775808|9223372036854775807", "both BIGINT limits survive parameter rendering");
}

FED_TEST(QueryTemporalParametersPreserveMicroseconds) {
  ParameterFixture f;
  struct Case {
    const char *literal;
    const char *wire_type;
  };
  for (const auto &test :
       {Case{"TIME '04:05:06.000123'", "TIME"}, Case{"TIMESTAMP '2001-02-03 04:05:06.000123'", "TIMESTAMP"},
        Case{"TIMESTAMP '1969-12-31 23:59:59.999999'", "TIMESTAMP"},
        Case{"TIMESTAMPTZ '2001-02-03 04:05:06.000123+05:30'", "TIMESTAMP WITH TIME ZONE"}}) {
    const string literal = test.literal;
    const string remote =
        "SELECT ? = " + literal + " AS equal_value, ? < " + literal + " + INTERVAL '1' MICROSECOND AS before_next";
    CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', " + duckdb::Value(remote).ToSQLString() + ", " +
                            literal + ", " + literal + ")")),
            "true|true", "temporal parameters preserve equality and microsecond ordering");
    const auto parameters = f.athena.Submissions().back().execution_parameters;
    Check(parameters.size() == 2 && duckdb::StringUtil::EndsWith(parameters[0], string(" AS ") + test.wire_type + ")"),
          string("the parameter requests microsecond precision as ") + test.wire_type);
  }
}

FED_TEST(QueryConstantPreparedParametersRejectEngineVersion3AtExecute) {
  QueryFixture f;
  f.athena.duckdb_accepts_execution_parameters = true;
  f.t.Query("PREPARE p AS SELECT * FROM athena_query('ath', 'SELECT ? AS value', TIME '04:05:06.000123')");
  Check(f.athena.Submissions().size() == 1, "preparing a constant read runs it once to bind it");
  CheckEq(Joined(f.athena.Submissions().back().execution_parameters), "CAST('04:05:06.000123' AS TIME)",
          "the submission retains the constant's type and value");
  for (int execution = 0; execution < 2; execution++) {
    const auto submissions = f.athena.Submissions().size();
    f.t.Query("SET athena_engine_version = 'Athena engine version 3'");
    const auto error = f.t.QueryError("EXECUTE p");
    Check(Contains(error, "Nothing was sent to Athena") && f.athena.Submissions().size() == submissions,
          "the prepared read refuses engine version 3 without a submission: " + error);
    f.t.Query("RESET athena_engine_version");
    CheckEq(f.t.Scalar("EXECUTE p"), "04:05:06.000123", "resetting the setting permits the DuckDB execution");
    const auto submission = f.athena.Submissions().back();
    CheckEq(submission.execution_parameters.at(0), "CAST('04:05:06.000123' AS TIME)",
            "the prepared read retains DuckDB parameter syntax");
  }
  Check(f.athena.Submissions().size() == 3, "the PREPARE and each EXECUTE submit anew");
}

FED_TEST(QueryDeferredParametersRejectEngineVersion3AtExecute) {
  QueryFixture f;
  f.athena.duckdb_accepts_execution_parameters = true;
  AcceptOneInsert(f.athena);
  f.t.Query(
      "PREPARE p AS SELECT * FROM athena_query('ath', "
      "'INSERT INTO sales.orders VALUES (4, ''delta'', 40.00, CAST(? AS DATE))', "
      "TIMESTAMP '2001-02-03 04:05:06.000123')");
  Check(f.athena.Submissions().empty(), "preparing a parameterized write submits nothing");
  for (int execution = 0; execution < 2; execution++) {
    const auto submissions = f.athena.Submissions().size();
    f.t.Query("SET athena_engine_version = 'Athena engine version 3'");
    const auto error = f.t.QueryError("EXECUTE p");
    Check(Contains(error, "Nothing was sent to Athena") && f.athena.Submissions().size() == submissions,
          "the deferred write refuses engine version 3 without a submission: " + error);
    f.t.Query("RESET athena_engine_version");
    CheckEq(f.t.Scalar("EXECUTE p"), "1", "a deferred write executes once with its parameter");
    const auto submission = f.athena.Submissions().back();
    CheckEq(submission.execution_parameters.at(0), "CAST('2001-02-03 04:05:06.000123' AS TIMESTAMP)",
            "the deferred write retains DuckDB parameter syntax");
  }
  Check(f.athena.Submissions().size() == 2, "one submission per prepared write execution");
}

FED_TEST(QueryParameterEdgeSpellings) {
  ParameterFixture f;
  CheckEq(f.t.Scalar("SELECT * FROM athena_query('ath', 'SELECT count(*) FROM (SELECT ?, ?, ?, ?, ?, ?)', -1.50, "
                     "'12345678901234567890123456789012345678'::DECIMAL(38,0), -0.0::DOUBLE, NULL::BLOB, NULL::FLOAT, "
                     "NULL::INTERVAL)"),
          "1", "signed, wide and typed-NULL values run in the store");
  CheckEq(Joined(f.athena.Submissions().back().execution_parameters),
          "CAST('-1.50' AS DECIMAL(3,2));CAST('12345678901234567890123456789012345678' AS DECIMAL(38,0));"
          "CAST('-0.0' AS DOUBLE);NULL;NULL;NULL",
          "a negative DECIMAL keeps its scale, 38 digits keep their precision, a signed zero keeps its sign and a "
          "NULL of a refused type travels as NULL");
}

FED_TEST(QueryParameterLengthBoundaries) {
  ParameterFixture f;
  CheckEq(f.t.Scalar("SELECT length(s) FROM athena_query('ath', 'SELECT ? AS s', repeat(chr(128512), 1022))"), "1022",
          "1022 four-byte code points plus the quotes make 1024 and go out");
  auto error = f.t.QueryError("SELECT * FROM athena_query('ath', 'SELECT ?', repeat(chr(128512), 1023))");
  Check(Contains(error, "renders to 1025 code points"), "one more supplementary character is refused: " + error);
  CheckEq(f.t.Scalar("SELECT length(s) FROM athena_query('ath', 'SELECT ? AS s', repeat('''', 511))"), "511",
          "511 quotes double to 1022 code points, plus the quotes 1024, and go out");
  error = f.t.QueryError("SELECT * FROM athena_query('ath', 'SELECT ?', repeat('''', 512))");
  Check(Contains(error, "renders to 1026 code points"), "512 quotes double past the limit: " + error);
  Check(f.athena.Submissions().size() == 2, "only the two accepted values execute");
}

FED_TEST(QueryParametersBindAtExecuteOnThePagedRoute) {
  ParameterFixture f;
  f.t.Query("SET athena_result_fetcher = 'GetQueryResults'");
  CheckPrepareBindsAtExecute(f.t, f.athena, "paged route");
}

FED_TEST(QueryPreparedValuesChangeType) {
  ParameterFixture f;
  CheckPreparedValuesChangeType(f.t, f.athena, "csv route");
}

FED_TEST(QueryPreparedValuesChangeTypeOnTheStreamRoute) {
  QueryFixture f;
  f.athena.duckdb_accepts_execution_parameters = true;
  CheckPreparedValuesChangeType(f.t, f.athena, "stream route");
}

FED_TEST(QueryParameterizedExplainAndDescribe) {
  ParameterFixture f;
  const string read = "SELECT name FROM athena_query('ath', 'SELECT name FROM sales.orders WHERE id = ?', 3)";
  f.t.Query("EXPLAIN " + read);
  Check(f.athena.Submissions().size() == 1 && f.athena.LastQuery() == "SELECT name FROM sales.orders WHERE id = ?",
        "EXPLAIN runs the read once to bind it");
  CheckEq(f.t.Described(read), "name|VARCHAR", "DESCRIBE of a parameterized read shows its column");
  Check(f.athena.Submissions().size() == 2, "DESCRIBE runs it once more: the CSV route keeps no schema cache");
  AcceptOneInsert(f.athena);
  const string write =
      "SELECT * FROM athena_query('ath', 'INSERT INTO sales.orders VALUES (?, ''dee'', 4.00, DATE ''2026-01-04'')', 4)";
  f.t.Query("EXPLAIN " + write);
  CheckEq(f.t.Described(write), "Count|BIGINT", "DESCRIBE of a parameterized write shows the count column");
  Check(f.athena.Submissions().size() == 2, "EXPLAIN and DESCRIBE of a parameterized write submit nothing");
  CheckEq(f.t.Scalar(write), "1", "running the write submits it");
  CheckEq(Joined(f.athena.Submissions().back().execution_parameters), "CAST('4' AS INTEGER)", "once, with its value");
}

FED_TEST(QueryConstantPreparedReadUsesTheWarmSchemaCache) {
  QueryFixture f;
  f.athena.duckdb_accepts_execution_parameters = true;
  const string read = "SELECT v FROM athena_query('ath', 'SELECT ? AS v', 42)";
  CheckEq(f.t.Scalar(read), "42", "the read runs once");
  f.t.Query("PREPARE warm AS " + read);
  Check(f.athena.Submissions().size() == 1, "preparing it with the same value binds from the warm schema cache");
  f.t.Query("PREPARE cold AS SELECT v FROM athena_query('ath', 'SELECT ? AS v', 43)");
  CheckEq(CarriedParameters(f.athena), "CAST('42' AS INTEGER)|CAST('43' AS INTEGER)",
          "another value has another schema-cache key, so its PREPARE runs the read once to bind it");
  CheckEq(f.t.Scalar("EXECUTE warm"), "42", "the warm prepared read executes");
  CheckEq(f.t.Scalar("EXECUTE cold"), "43", "so does the cold one");
  Check(f.athena.Submissions().size() == 4, "each EXECUTE submits its own execution");
  CheckEq(f.t.Scalar("PREPARE joint AS SELECT v FROM athena_query('ath', 'SELECT ? AS v', 44); EXECUTE joint"), "44",
          "a PREPARE and its EXECUTE sent as one string");
  CheckEq(
      std::to_string(f.athena.Submissions().size()), "6",
      "a PREPARE and EXECUTE in the same statement string: the PREPARE binds by running the read, the EXECUTE runs it");
}

FED_TEST(QueryOuterParameterPreparesByRunningTheReadOnce) {
  ParameterFixture f;
  f.t.Query(
      "PREPARE filtered AS SELECT name FROM athena_query('ath', 'SELECT id, name FROM sales.orders') WHERE id = $1");
  Check(f.athena.Submissions().size() == 1 && f.athena.LastQuery() == "SELECT id, name FROM sales.orders",
        "PREPARE with an outer DuckDB parameter runs the read once to bind it");
  CheckEq(Joined(f.t.Rows("EXECUTE filtered(3)")), "cy", "the first EXECUTE filters locally");
  CheckEq(Joined(f.t.Rows("EXECUTE filtered(2)")), "bob", "so does the second");
  Check(f.athena.Submissions().size() == 3 && f.athena.Submissions().back().execution_parameters.empty(),
        "each EXECUTE runs the read again, carrying no execution parameters");
}

FED_TEST(QueryScalarExecutionParameters) {
  for (bool managed : {false, true}) {
    AttachedWorkGroup f(managed);
    f.athena.duckdb_accepts_execution_parameters = true;
    CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', "
                            "'SELECT typeof(?), ?, ?, ?, isnan(?), isinf(?), ? < 0', "
                            "(-128)::TINYINT, 127::TINYINT, 1.25::FLOAT, -0.5::DOUBLE, "
                            "'nan'::FLOAT, 'inf'::DOUBLE, '-inf'::FLOAT)")),
            "TINYINT|127|1.25|-0.5|true|true|true", "numeric types round-trip");
    const auto parameters = f.athena.Submissions().back().execution_parameters;
    CheckEq(parameters[2], "CAST('1.25' AS FLOAT)", "the float cast uses DuckDB syntax");
    CheckEq(f.t.Scalar("SELECT * FROM athena_query('ath', 'SELECT hex(?)', '\\x00\\x27\\x5c\\x80\\xff'::BLOB)"),
            "00275C80FF", "binary parameters preserve NUL, quote, backslash and non-ASCII bytes");
    CheckEq(f.athena.Submissions().back().execution_parameters[0], "BLOB '\\x00\\x27\\x5c\\x80\\xff'",
            "binary literals use DuckDB syntax");
    CheckEq(f.t.Scalar("SELECT * FROM athena_query('ath', 'SELECT octet_length(?)', ''::BLOB)"), "0",
            "empty binary parameters round-trip");
  }
}

FED_TEST(QueryArrayExecutionParameters) {
  for (bool managed : {false, true}) {
    AttachedWorkGroup f(managed);
    f.athena.duckdb_accepts_execution_parameters = true;
    CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', 'SELECT len(?), (?)[2], (?)[1], len(?)', "
                            "[1, NULL, 3], ['a', 'it''s'], [7, 8]::SMALLINT[2], []::INTEGER[])")),
            "3|it's|7|0", "scalar arrays, NULL elements, fixed arrays and empty arrays round-trip");
    const auto parameters = f.athena.Submissions().back().execution_parameters;
    CheckEq(parameters[0], "CAST([CAST('1' AS INTEGER), NULL, CAST('3' AS INTEGER)] AS INTEGER[])",
            "DuckDB array syntax preserves element types");
    auto error = f.t.QueryError("SELECT * FROM athena_query('ath', 'SELECT ?', [chr(0)])");
    Check(Contains(error, "holds a NUL"), "array elements receive scalar validation");
    error = f.t.QueryError("SELECT * FROM athena_query('ath', 'SELECT ?', [repeat('x', 1010)])");
    Check(Contains(error, "code points"), "the limit includes the complete array expression");
  }
}

FED_TEST(QueryParametersKeepDuckDbSyntaxAcrossResultRoutes) {
  for (bool managed : {false, true}) {
    AttachedWorkGroup f(managed);
    f.athena.duckdb_accepts_execution_parameters = true;
    CheckEq(f.t.Scalar("SELECT * FROM athena_query('ath', 'SELECT count(*) FROM (SELECT ?, ?, ?, ?, ?, ?)', "
                       "1.25::FLOAT, '\\x00\\xff'::BLOB, [7, NULL]::SMALLINT[], TIME '04:05:06.000123', "
                       "TIMESTAMP '2001-02-03 04:05:06.000123', DATE '0001-02-03 (BC)')"),
            "1", "the parameter expressions execute as DuckDB SQL");
    CheckEq(Joined(f.athena.Submissions().back().execution_parameters),
            "CAST('1.25' AS FLOAT);BLOB '\\x00\\xff';CAST([CAST('7' AS SMALLINT), NULL] AS SMALLINT[]);"
            "CAST('04:05:06.000123' AS TIME);CAST('2001-02-03 04:05:06.000123' AS TIMESTAMP);"
            "CAST('0001-02-03 (BC)' AS DATE)",
            "the result route does not change the DuckDB parameter syntax");
  }
}

FED_TEST(QueryBceTemporalParametersRoundTrip) {
  for (bool managed : {false, true}) {
    AttachedWorkGroup f(managed);
    f.athena.duckdb_accepts_execution_parameters = true;
    const string sql =
        "SELECT ? = DATE '0001-02-03 (BC)', ? = TIMESTAMP '0002-02-03 (BC) 04:05:06.000123', "
        "? = TIMESTAMPTZ '0001-02-03 (BC) 04:05:06.000123+00', (?)[1] = DATE '0002-02-03 (BC)', "
        "(?)[1] = TIMESTAMP '0001-02-03 (BC) 04:05:06.000123'";
    CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', " + duckdb::Value(sql).ToSQLString() +
                            ", DATE '0001-02-03 (BC)', TIMESTAMP '0002-02-03 (BC) 04:05:06.000123', "
                            "TIMESTAMPTZ '0001-02-03 (BC) 04:05:06.000123+00', [DATE '0002-02-03 (BC)'], "
                            "[TIMESTAMP '0001-02-03 (BC) 04:05:06.000123'])")),
            "true|true|true|true|true", "DuckDB BCE scalar and array parameters preserve their values");
  }
}

FED_TEST(QueryLifecycleBindsByRunningTheReadOnce) {
  for (bool managed : {false, true}) {
    AttachedWorkGroup f(managed);
    f.athena.duckdb_accepts_execution_parameters = true;
    const string sql = "SELECT 42::BIGINT AS n WHERE ?; -- trailing";
    const string read = "SELECT * FROM athena_query('ath', '" + sql + "', true)";
    const string route = managed ? "stream: " : "csv: ";
    f.t.Query("PREPARE p AS " + read);
    Check(f.athena.Submissions().size() == 1 && f.athena.LastQuery() == sql,
          route + "PREPARE runs the read once, as written with its terminator and comment");
    CheckEq(Joined(f.athena.Submissions().back().execution_parameters), "true", route + "with its value");
    f.t.Query("EXPLAIN " + read);
    CheckEq(f.t.Described(read), "n|BIGINT", route + "the read's own execution supplies its schema");
    f.t.Query(read + " LIMIT 0");
    const size_t bound = managed ? 1 : 4;
    Check(
        f.athena.Submissions().size() == bound,
        route + (managed ? "EXPLAIN, DESCRIBE and an eliminated scan bind from the connection's schema cache"
                         : "EXPLAIN, DESCRIBE and an eliminated scan each run the read once to bind it, since the CSV "
                           "route keeps no schema cache"));
    CheckEq(f.t.Scalar("EXECUTE p"), "42", route + "the first EXECUTE returns the read's row");
    CheckEq(f.t.Scalar("EXECUTE p"), "42", route + "each EXECUTE runs the original query once");
    Check(f.athena.Submissions().size() == bound + 2 && f.athena.LastQuery() == sql &&
              Joined(f.athena.Submissions().back().execution_parameters) == "true",
          route + "one execution per EXECUTE, each with the original SQL and the captured value");
  }
}

FED_TEST(QueryParenthesizedReadRunsAsWritten) {
  for (bool managed : {false, true}) {
    AttachedWorkGroup f(managed);
    const string sql = "(SELECT 1 AS n) UNION ALL (SELECT 2 AS n)";
    const string read = "SELECT * FROM athena_query('ath', '" + sql + "')";
    f.t.Query("EXPLAIN " + read);
    Check(f.athena.Submissions().size() == 1 && f.athena.LastQuery() == sql,
          "EXPLAIN of a read that starts with a parenthesis runs it once, as written");
    CheckEq(Joined(f.t.Rows(read + " ORDER BY n")), "1;2", "the read runs when its scan opens");
    Check(f.athena.Submissions().size() == 2 && f.athena.LastQuery() == sql, "once more, with the original text");
  }
}

FED_TEST(QueryKeepsQuotedSemicolonsCommentsAndDuplicateNames) {
  for (bool managed : {false, true}) {
    AttachedWorkGroup f(managed);
    f.athena.duckdb_accepts_execution_parameters = true;
    const string sql = "WITH q AS (SELECT ? AS a) SELECT a, a, ';' AS semi FROM q; /* ? ; */ -- trailing";
    const string query = "SELECT * FROM athena_query('ath', " + duckdb::Value(sql).ToSQLString() + ", 7)";
    CheckEq(Joined(f.t.Rows(query)), "7|7|;", "quoted semicolons, comments and duplicate columns come back");
    CheckEq(Joined(f.t.Rows(query)), "7|7|;", "and again on the second run");
    Check(f.athena.Submissions().size() == 2 && f.athena.LastQuery() == sql,
          "one execution per run, each receiving the original SQL");
  }
}

FED_TEST(QueryStreamRouteRefusesACachedSchemaWhoseTypeChanged) {
  AttachedWorkGroup f(true);
  const string sql = "SELECT 1 AS v";
  CheckEq(f.t.Scalar(AthenaQueryOf(sql)), "1", "the first run binds from its own stream and caches the schema");
  f.athena.rewrite_stream = [&](const string &query, const string &bytes) {
    return query == sql ? f.athena.StoreIpc("SELECT 'changed' AS v") : bytes;
  };
  const auto error = f.t.QueryError(AthenaQueryOf(sql));
  Check(Contains(error, "result schema changed since it was cached") && Contains(error, "Run the query again"),
        "a result whose type changed since its schema was cached is refused: " + error);
  CheckEq(f.t.Scalar(AthenaQueryOf(sql)), "changed", "the next run discovers the current schema from its own stream");
  Check(f.athena.Submissions().size() == 3, "one execution per run");
}

FED_TEST(QueryCsvRouteTypesEveryRunFromItsOwnExecution) {
  AttachedWorkGroup f(false);
  const string sql = "SELECT 1 AS v";
  CheckEq(f.t.Described(AthenaQueryOf(sql)), "v|INTEGER", "the first run types its column from its own execution");
  f.athena.override_metadata = true;
  f.athena.metadata = {{"v", "varchar", 0, 0}};
  CheckEq(f.t.Described(AthenaQueryOf(sql)), "v|VARCHAR", "the next run types it from its own execution again");
  Check(f.athena.Submissions().size() == 2, "one execution per run, nothing cached between them");
}

FED_TEST(QueryChangedColumnNamesAreRefusedOnceWhereCachedAndReadWhereNot) {
  struct Change {
    const char *query;
    const char *rows;
    const char *description;
  };
  for (bool managed : {false, true}) {
    for (const auto &change : {Change{"SELECT 2 AS b, 1 AS a", "2|1", "b|INTEGER;a|INTEGER"},
                               Change{"SELECT 3 AS c, 4 AS d", "3|4", "c|INTEGER;d|INTEGER"}}) {
      AttachedWorkGroup f(managed);
      f.athena.Gen("CREATE VIEW sales.metadata_names AS SELECT 1 AS a, 2 AS b");
      const string read = AthenaQueryOf("SELECT * FROM sales.metadata_names");
      CheckEq(Joined(f.t.Rows(read)), "1|2", "the first run reads the view as it stands");
      f.athena.Gen("CREATE OR REPLACE VIEW sales.metadata_names AS " + string(change.query));
      if (managed) {
        const auto error = f.t.QueryError(read);
        Check(Contains(error, "the columns Athena returns changed since this query was planned") &&
                  Contains(error, "Run the query again"),
              "renamed or reordered columns are refused once against the cached schema: " + error);
      }
      CheckEq(Joined(f.t.Rows(read)), change.rows, "the next run reads the current column order");
      CheckEq(f.t.Described(read), change.description, "and binds the current column names");
      Check(f.athena.Submissions().size() == 3,
            "three executions: the stream route's DESCRIBE binds from the cache, the CSV route's runs the statement");
    }
  }
}

FED_TEST(QuerySchemaCachedBeforeExecutionRefusesReorderedColumnsOnce) {
  for (bool prepare : {false, true}) {
    QueryFixture f;
    f.athena.Gen("CREATE VIEW sales.metadata_names AS SELECT 1 AS a, 2 AS b");
    const string read = "SELECT a, b FROM athena_query('ath', 'SELECT * FROM sales.metadata_names')";
    f.t.Query((prepare ? "PREPARE p AS " : "EXPLAIN ") + read);
    Check(f.athena.Submissions().size() == 1, "the PREPARE or EXPLAIN runs the read once and caches its schema");
    f.athena.Gen("CREATE OR REPLACE VIEW sales.metadata_names AS SELECT 2 AS b, 1 AS a");
    const string execute = prepare ? "EXECUTE p" : read;
    const auto error = f.t.QueryError(execute);
    Check(Contains(error, "the columns Athena returns changed since this query was planned") &&
              Contains(error, "Run the query again"),
          "the first full read rejects reordered columns and evicts the cached schema: " + error);
    Check(Contains(error, "now arrives as 'b'"), "the refusal names the column that arrived: " + error);
    CheckEq(Joined(f.t.Rows(execute)), "1|2", "retry selects each value by its current column name");
    Check(f.athena.Submissions().size() == 3, "retry binds from its own execution");
  }
}

FED_TEST(QueryDuplicateColumnNamesAreDeduplicatedAsTheEngineWould) {
  for (bool managed : {false, true}) {
    AttachedWorkGroup f(managed);
    for (int repeat = 0; repeat < 2; repeat++) {
      CheckEq(Joined(f.t.Rows(AthenaQueryOf("SELECT 1 AS a, ''text'' AS a"))), "1|text",
              "duplicate columns retain their distinct types");
      CheckEq(Joined(f.t.Rows(AthenaQueryOf("SELECT 1 AS a, 2 AS a_1, 3 AS a, 4 AS A, 5 AS A_1"))), "1|2|3|4|5",
              "case-insensitive duplicates and suffix collisions read");
      CheckEq(f.t.Described(AthenaQueryOf("SELECT 1 AS a, 2 AS a_1, 3 AS a, 4 AS A, 5 AS A_1")),
              "a|INTEGER;a_1|INTEGER;a_2|INTEGER;A_3|INTEGER;A_1_1|INTEGER",
              "and bind under the names the engine gives a subquery with the same columns");
    }
  }
}
