// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <set>

#include "aws/athena_client.hpp"
#include "mock_athena.hpp"

using namespace fedtest;
using std::string;

namespace {

const char CREATE_RETURNS[] = "CREATE TABLE sales.returns (id BIGINT)";
const char DROP_ORDERS[] = "DROP TABLE sales.orders";
const char ORDERS[] = "SELECT count(*) FROM ath.sales.orders";
const char DESCRIBED_CALL[] =
    "SELECT column_name || '|' || column_type FROM (DESCRIBE SELECT * FROM athena_execute('ath', 'SELECT 1'))";

struct ExecuteFixture {
  explicit ExecuteFixture(const string &options = "") : athena(t) {
    AddOrders(athena);
    FastPolling(t);
    t.Query("SET catalog_error_max_schemas = 0");
    AttachAthena(t, options);
    t.Query("CALL enable_logging('athena')");
    athena.accept_writes = true;
  }

  void AddReturns() { athena.AddTable("sales", Table("returns", {{"id", "bigint"}}), "SELECT 9::BIGINT AS id"); }

  FedTestDB t;
  MockAthena athena;
};

const char *const BARE_MARKERS[] = {
    "SELECT ? AS v",
    "SELECT $1 AS v",
    "INSERT INTO sales.orders VALUES (?)",
    "CREATE TABLE sales.copy AS SELECT ? AS v",
    "UNLOAD (SELECT ? AS v) TO 's3://bucket/x'",
    ";SELECT ? AS v;;",
    "INSERT INTO sales.orders VALUES ($1);;",
    ";UNLOAD (SELECT ? AS v) TO 's3://bucket/x';;",
    "UNLOAD (SELECT $1 AS v) TO 's3://bucket/x'",
    "UNLOAD (SELECT $ 1 AS v) TO 's3://bucket/x'",
    "UNLOAD (SELECT $/*c*/1 AS v) TO 's3://bucket/x'",
    "UNLOAD (SELECT 1 FROM sales.orders WHERE id=?) TO 's3://bucket/x'",
    "USING EXTERNAL FUNCTION pattern(x INT) RETURNS INT LAMBDA 'f' SELECT pattern(?) FROM sales.orders",
    "SELECT * FROM sales.orders MATCH_RECOGNIZE (ORDER BY id PATTERN (A) DEFINE A AS true) WHERE pattern(?) > 0",
    "SELECT * FROM sales.orders MATCH_RECOGNIZE (ORDER BY id PATTERN (A B? C) DEFINE A AS id > ?, B AS true, "
    "C AS true)",
    "SELECT * FROM sales.orders MATCH_RECOGNIZE (ORDER BY id MEASURES pattern(?) AS m PATTERN (A B? C) "
    "DEFINE A AS true, B AS true, C AS true)",
    "SELECT * FROM sales.orders MATCH_RECOGNIZE (ORDER BY id MEASURES max(pattern(?)) AS m PATTERN (A B C) "
    "DEFINE A AS true)",
    "USING EXTERNAL FUNCTION pattern(x INT) RETURNS INT LAMBDA 'f' SELECT id, count(*) OVER (ORDER BY id) AS c "
    "FROM sales.orders WHERE pattern(?) > 0",
    "UNLOAD (SELECT $? AS v) TO 's3://bucket/x'",
    "UNLOAD (SELECT 1 FROM sales.orders WHERE id=$1) TO 's3://bucket/x'",
    "UNLOAD (SELECT 1 FROM sales.orders WHERE `a`=?) TO 's3://bucket/x'",
    "USING EXTERNAL FUNCTION pattern(x INT) RETURNS INT LAMBDA 'f' SELECT id, count(*) OVER w FROM sales.orders "
    "WINDOW w AS (ORDER BY id) ORDER BY pattern(?)",
    "USING EXTERNAL FUNCTION pattern(x INT) RETURNS INT LAMBDA 'f' SELECT id, count(*) OVER w AS c FROM "
    "sales.orders "
    "WHERE (id > 0 AND pattern(?))",
    "USING EXTERNAL FUNCTION pattern(x INT) RETURNS INT LAMBDA 'f' SELECT id, count(*) OVER (ORDER BY pattern(?)) "
    "AS c FROM sales.orders",
    "USING EXTERNAL FUNCTION pattern(x INT) RETURNS INT LAMBDA 'f' SELECT id, count(*) OVER (PARTITION BY "
    "pattern(?)) AS c FROM sales.orders",
    "USING EXTERNAL FUNCTION pattern(x INT) RETURNS INT LAMBDA 'f' SELECT id, count(*) OVER w AS c FROM "
    "sales.orders "
    "WINDOW w AS (ORDER BY id) ORDER BY (id > 0 AND pattern(?))",
    "USING EXTERNAL FUNCTION pattern(x INT) RETURNS INT LAMBDA 'f' SELECT id, count(*) OVER (ORDER BY id ROWS "
    "BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING PATTERN (A B? C) DEFINE A AS pattern(?)) FROM sales.orders",
    "SELECT 1; SELECT ? AS v",
    "SELECT 1 FROM sales.orders; INSERT INTO sales.orders VALUES (?)",
    "UNLOAD (SELECT 'C:\\' AS p, ? AS q) TO 's3://bucket/x' WITH (format = 'PARQUET')",
    "USING EXTERNAL FUNCTION pattern(x INT) RETURNS INT LAMBDA 'f' SELECT id, count(*) OVER (PARTITION BY id ORDER "
    "BY pattern(id + ?)) FROM sales.orders",
    "USING EXTERNAL FUNCTION pattern(x INT) RETURNS INT LAMBDA 'f' SELECT id, count(*) OVER w AS c FROM "
    "sales.orders "
    "WINDOW w AS (ORDER BY id) ORDER BY (id > 0 AND pattern(id + ?))",
    "USING EXTERNAL FUNCTION pattern(x INT) RETURNS INT LAMBDA 'f' SELECT window FROM sales.orders WHERE (id > 0 "
    "AND pattern(id + ?))",
    "PREPARE q FROM SELECT 1; SELECT ? AS v",
    "USING EXTERNAL FUNCTION pattern(x INT) RETURNS INT LAMBDA 'f' UNLOAD (SELECT id, count(*) OVER w FROM "
    "sales.orders "
    "WINDOW w AS (ORDER BY id) LIMIT pattern(id + ?)) TO 's3://bucket/x'",
    "USING EXTERNAL FUNCTION pattern(x INT) RETURNS INT LAMBDA 'f' SELECT * FROM sales.orders MATCH_RECOGNIZE "
    "(ORDER "
    "BY id MEASURES count(DISTINCT pattern(A.id + ?)) AS c PATTERN (A B) DEFINE A AS true)",
    "USING EXTERNAL FUNCTION pattern(x INT) RETURNS INT LAMBDA 'f' SELECT id, count(*) OVER (ORDER BY "
    "SUBSTRING(name "
    "FROM 1 FOR pattern(id + ?))) FROM sales.orders"};

const char *const NAMED_MARKERS[] = {"SELECT $name AS v", "UNLOAD (SELECT $name AS v) TO 's3://bucket/x'",
                                     "UNLOAD (SELECT $\"name\" AS v) TO 's3://bucket/x'"};

const char *const MARKERS_INSIDE_TEXT[] = {"SELECT 'c?d' AS v", "SELECT 2 AS v -- ?", "/* ? */ SELECT 3 AS v"};

const char *const MARKERS_THAT_ARE_NOT_BARE[] = {
    "PREPARE q FROM SELECT ?",
    "UNLOAD (SELECT 'It''s a ?' AS v) TO 's3://bucket/x'",
    "UNLOAD (SELECT '$1', \"$name\" FROM sales.orders) TO 's3://bucket/x'",
    "SELECT * FROM sales.orders MATCH_RECOGNIZE (ORDER BY id MEASURES classifier() AS label "
    "ALL ROWS PER MATCH PATTERN (A B+ $) DEFINE B AS B.id > PREV(B.id))",
    "SELECT * FROM sales.orders MATCH_RECOGNIZE (ORDER BY id PATTERN (A B? C) "
    "DEFINE A AS true, B AS true, C AS true)",
    "CREATE EXTERNAL TABLE sales.t (`$dt` string) LOCATION 's3://bucket/x'",
    "UNLOAD (SELECT 1 AS v) TO 's3://bucket/x' $ ",
    "UNLOAD (SELECT `a?b`, `$c` FROM sales.orders) TO 's3://bucket/x'",
    "UNLOAD (SELECT 1 AS v) TO 's3://bucket/x' $(1)",
    "SELECT * FROM sales.orders MATCH_RECOGNIZE (ORDER BY id MEASURES pattern(A.id) AS m "
    "PATTERN (A B? C) DEFINE A AS true, B AS true, C AS true)",
    "SELECT * FROM sales.orders MATCH_RECOGNIZE (ORDER BY id MEASURES max(pattern(A.id)) AS m "
    "PATTERN (A B? C) DEFINE A AS true, B AS true, C AS true)",
    "SELECT id, classifier() OVER w AS label FROM sales.orders WINDOW w AS (ORDER BY id "
    "MEASURES classifier() AS label ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING "
    "AFTER MATCH SKIP PAST LAST ROW PATTERN (A B? C) DEFINE A AS true, B AS true, C AS true)",
    "SELECT id, count(*) OVER (ORDER BY id MEASURES classifier() AS label ROWS BETWEEN CURRENT "
    "ROW AND UNBOUNDED FOLLOWING PATTERN (A B*? C) DEFINE A AS true, B AS true, C AS true) "
    "FROM sales.orders",
    "SELECT * FROM sales.orders MATCH_RECOGNIZE (PATTERN (A B? C) DEFINE A AS true, B AS true, "
    "C AS true)",
    "SELECT id, l1 OVER w AS l1, l2 OVER v AS l2 FROM sales.orders WINDOW w AS (ORDER BY id "
    "MEASURES classifier() AS l1 ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING PATTERN (A B? C) "
    "DEFINE A AS true, B AS true, C AS true), v AS (ORDER BY id MEASURES classifier() AS l2 ROWS "
    "BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING PATTERN (X Y*? Z) DEFINE X AS true, Y AS true, "
    "Z AS true)",
    "UNLOAD (SELECT E'It\\'s' AS p, 1 AS q) TO 's3://bucket/x'",
    "PREPARE q FROM SELECT ?; EXECUTE q USING 1",
    "SELECT 1; PREPARE q FROM SELECT ?",
    "SELECT * FROM sales.orders MATCH_RECOGNIZE (ORDER BY id PATTERN ($ A) DEFINE A AS true)",
    "CREATE EXTERNAL TABLE sales.t (c string COMMENT 'it\\'s') ROW FORMAT SERDE 'x' WITH SERDEPROPERTIES "
    "('input.regex'='a?') LOCATION 's3://bucket/x/'",
    "CREATE EXTERNAL TABLE sales.t (c string COMMENT 'it\\'s; why?') LOCATION 's3://bucket/x/'",
    "CREATE EXTERNAL TABLE sales.t (c string COMMENT \"it\\\"s ok?\") LOCATION 's3://bucket/x/'",
    "SELECT 1; CREATE EXTERNAL TABLE sales.t (c string COMMENT 'it\\'s; why?') LOCATION 's3://bucket/x/'",
    "SELECT * FROM sales.orders MATCH_RECOGNIZE (ORDER BY id MEASURES A.id AS zone PATTERN (A B? C) DEFINE A AS "
    "true, "
    "B AS true, C AS true)"};

string DollarQuotedCall(const string &sql) { return "CALL athena_execute('ath', $$" + sql + "$$)"; }

void ExpireTheFirstSubmissionThenAnswer(MockAthena &athena, int outcome) {
  athena.on_rpc = [&athena, outcome, attempts = 0](const string &operation, const RecordedRequest &) mutable {
    if (operation != "StartQueryExecution") {
      return;
    }
    if (++attempts == 1) {
      athena.override_op[operation] = FakeResponse::Error(403, "ExpiredTokenException", "token expired");
    } else if (outcome == 200) {
      athena.override_op.erase(operation);
    } else if (outcome == 400) {
      athena.override_op[operation] = FakeResponse::Error(400, "InvalidRequestException", "statement refused");
    } else {
      athena.override_op[operation] = FakeResponse::TransportError("connection closed before the response");
    }
  };
}

string Call(const string &sql, const string &catalog = "ath") {
  return "CALL athena_execute('" + catalog + "', '" + sql + "')";
}

}

FED_TEST(ExecuteShipsTheTextUnchangedAndAnswersTheCount) {
  ExecuteFixture f;
  CheckEq(Answer(f.t.con, Call(string("  ") + CREATE_RETURNS + "  ")), "0", "a DDL answers Count 0");
  const auto sent = f.athena.Submissions();
  Check(sent.size() == 1, "one submission");
  Check(f.athena.Count("GetQueryResults") == 1 && f.athena.StreamGets().empty() && f.athena.S3Gets().empty(),
        "the count is read with one GetQueryResults call and nothing else");
  CheckEq(Joined(LogLines(f.t, "Athena query: fragment")),
          string("Athena query: fragment streamed to us-east-1 [AwsDataCatalog], ") +
              std::to_string(string(CREATE_RETURNS).size()) + " SQL bytes",
          "the statement byte count is logged as athena_query logs a write");
  if (sent.size() == 1) {
    CheckEq(sent[0].query, CREATE_RETURNS, "the text goes out trimmed and unchanged");
    CheckEq(sent[0].workgroup, "primary", "to the catalog's workgroup");
    CheckEq(MockAthena::NestedField(f.athena.Bodies("StartQueryExecution")[0], "QueryExecutionContext", "Catalog"),
            "AwsDataCatalog", "in the catalog's query execution context");
  }
  AnswerWriteCount(f.athena, 2);
  CheckEq(Answer(f.t.con, Call("INSERT INTO sales.returns VALUES (1), (2)")), "2",
          "a write answers the count the engine reports, as a write through athena_query does");
  AnswerWriteCount(f.athena, 3);
  CheckEq(Answer(f.t.con, Call("CREATE TABLE sales.copy AS SELECT * FROM sales.orders")), "3",
          "a CTAS is a write too and answers the rows it wrote");
}

FED_TEST(ExecuteIgnoresEmptyStatementsAroundOneWrite) {
  for (const auto *fetcher : {"auto", "GetQueryResults"}) {
    ExecuteFixture f;
    f.t.Query("SET athena_result_fetcher = '" + string(fetcher) + "'");
    AnswerWriteCount(f.athena, 4);
    for (const auto *sql :
         {"INSERT INTO sales.orders VALUES (1), (2), (3), (4);;", ";INSERT INTO sales.orders VALUES (1), (2), (3), (4)",
          ";/* before */;INSERT INTO sales.orders VALUES (1), (2), (3), (4);/* after */;"}) {
      const auto before = f.athena.Submissions().size();
      CheckEq(Answer(f.t.con, Call(sql)), "4", "empty statements preserve the write count through " + string(fetcher));
      CheckEq(f.athena.LastQuery(), sql, "the statement reaches Athena unchanged");
      Check(f.athena.Submissions().size() == before + 1, "the call submits exactly once");
    }
  }
}

FED_TEST(ExecuteNamesTheEngineTheCatalogSelectedAtAttach) {
  FedTestDB t;
  MockAthena athena(t);
  WorkGroupOn(athena, duckdb::ATHENA_ENGINE_VERSION_3, false);
  AddOrders(athena);
  FastPolling(t);
  AttachAthena(t);
  athena.accept_writes = true;
  CheckEq(Answer(t.con, Call(CREATE_RETURNS)), "0", "a DDL on a catalog attached to an engine version 3 workgroup");
  const auto sent = athena.Submissions();
  Check(sent.size() == 1 && sent[0].engine_version == duckdb::ATHENA_ENGINE_DUCKDB,
        "names DuckDB, the engine the catalog selected at ATTACH, as every statement it submits does");
}

FED_TEST(ExecuteDdlShowsInTheCatalogOnTheNextStatementWithoutDetach) {
  ExecuteFixture f;
  CheckEq(f.t.Scalar(ORDERS), "3", "the sales listing is loaded");
  CheckEq(ListingReads(f.athena), "1 listings, 1 schema loads",
          "ATTACH listed once and the first reference loaded sales once");
  const auto endpoint = EndpointOf(f.t);
  const auto before = SchemaCacheGeneration(endpoint);
  CheckEq(Answer(f.t.con, Call(CREATE_RETURNS)), "0", "the CREATE TABLE");
  f.AddReturns();
  CheckEq(ListingReads(f.athena), "1 listings, 1 schema loads", "the call itself reads no listing");
  CheckEq(std::to_string(SchemaCacheGeneration(endpoint) - before), "1",
          "and moves the endpoint's schema cache generation once");
  CheckEq(f.t.Scalar("SELECT id FROM ath.sales.returns"), "9", "the next statement sees the table without DETACH");
  CheckEq(ListingReads(f.athena), "2 listings, 2 schema loads", "at the cost of one listing and one schema load");
  CheckEq(f.t.Scalar(ORDERS), "3", "the table listed before still reads");
  CheckEq(ListingReads(f.athena), "2 listings, 2 schema loads", "without another read");
  ExpectUpdateCountStatement(f.athena, "DDL", "DROP_TABLE", "", DUCKDB_SUCCESS_RESULTS);
  CheckEq(Answer(f.t.con, Call("DROP TABLE sales.returns")), "0",
          "the DROP TABLE, answered by the engine with its Success column, is Count 0");
  f.athena.DropTable("sales", "returns");
  Check(Contains(f.t.QueryError("SELECT id FROM ath.sales.returns"), "does not exist"),
        "the dropped table is gone on the next statement");
  Check(!Contains(Joined(f.t.Rows("SELECT table_name FROM duckdb_tables() WHERE database_name = 'ath'")), "returns"),
        "and absent from the table listing");
}

FED_TEST(ExecuteReListsOneCatalogAndMovesTheSharedGeneration) {
  ExecuteFixture f;
  f.t.Query("ATTACH 'athena://us-east-1' AS other (TYPE athena)");
  CheckEq(f.t.Scalar(ORDERS), "3", "the first catalog reads");
  CheckEq(f.t.Scalar("SELECT count(*) FROM other.sales.orders"), "3", "and so does the second");
  CheckEq(ListingReads(f.athena), "2 listings, 2 schema loads", "each listed once at ATTACH and loaded sales once");
  const auto endpoint = EndpointOf(f.t);
  const auto before = SchemaCacheGeneration(endpoint);
  CheckEq(Answer(f.t.con, Call(CREATE_RETURNS)), "0", "a DDL on the first catalog");
  CheckEq(std::to_string(SchemaCacheGeneration(endpoint) - before), "1",
          "moves the endpoint's schema cache generation once, which the second catalog on the same endpoint shares");
  CheckEq(f.t.Scalar("SELECT count(*) FROM other.sales.orders"), "3", "the second catalog reads");
  CheckEq(ListingReads(f.athena), "2 listings, 2 schema loads", "from the listing it holds");
  CheckEq(f.t.Scalar(ORDERS), "3", "the first catalog reads");
  CheckEq(ListingReads(f.athena), "3 listings, 3 schema loads", "after listing again");
}

FED_TEST(ExecuteRefusesAnEngineVersion3PinBeforeSubmission) {
  ExecuteFixture f;
  f.t.Query("SET athena_engine_version = '" + string(duckdb::ATHENA_ENGINE_VERSION_3) + "'");
  const auto error = f.t.QueryError(Call(CREATE_RETURNS));
  Check(Contains(error, "runs statements on DuckDB only") && Contains(error, "Nothing was sent to Athena") &&
            f.athena.Submissions().empty(),
        "the pin that athena_query refuses is refused here too, before submission: " + error);
}

FED_TEST(ExecuteClearsTheListingWhenTheStatementRanOnAnotherEngine) {
  ExecuteFixture f;
  CheckEq(f.t.Scalar(ORDERS), "3", "the sales listing is loaded");
  f.athena.effective_engine_override = duckdb::ATHENA_ENGINE_VERSION_3;
  const auto before = f.athena.Submissions().size();
  const auto error = f.t.QueryError(Call(CREATE_RETURNS));
  Check(Contains(error, "ran on 'Athena engine version 3' because workgroup 'primary' moved to that engine") &&
            Contains(error, "the statement has run") && f.athena.Submissions().size() == before + 1,
        "a statement the workgroup ran on another engine is reported as athena_query reports it: " + error);
  f.athena.effective_engine_override.clear();
  f.AddReturns();
  CheckEq(f.t.Scalar("SELECT id FROM ath.sales.returns"), "9",
          "since the statement ran, the next statement lists again and sees what it created");
  CheckEq(ListingReads(f.athena), "2 listings, 2 schema loads", "at the cost of one listing and one schema load");
}

FED_TEST(ExecuteKeepsItsAnswerAndItsErrorWhenTheCatalogIsDetachedMeanwhile) {
  ExecuteFixture f;
  CheckEq(f.t.Scalar(ORDERS), "3", "the sales listing is loaded");
  duckdb::Connection other(f.t.db);
  string detach;
  f.athena.on_rpc = [&](const string &operation, const RecordedRequest &) {
    if (operation == "GetQueryExecution" && detach.empty()) {
      auto result = other.Query("DETACH ath");
      detach = result->HasError() ? result->GetError() : "detached while the statement ran";
    }
  };
  CheckEq(
      Answer(f.t.con, Call(CREATE_RETURNS)), "0",
      "a statement whose catalog another connection detached while it ran still answers its count (" + detach + ")");
  CheckEq(detach, "detached while the statement ran", "the other connection did detach the catalog during the poll");
  AttachAthena(f.t);
  detach.clear();
  f.athena.effective_engine_override = duckdb::ATHENA_ENGINE_VERSION_3;
  const auto error = f.t.QueryError(Call(CREATE_RETURNS));
  Check(Contains(error, "ran on 'Athena engine version 3'") && Contains(error, "the statement has run"),
        "and the engine mismatch stays the error when the catalog was detached meanwhile (" + detach + "): " + error);
  CheckEq(detach, "detached while the statement ran", "the other connection detached the catalog during that poll too");
  f.athena.on_rpc = nullptr;
  f.athena.effective_engine_override.clear();
}

FED_TEST(ExecuteLeavesTheListingAfterAPlainReadAndClearsAfterAnythingElse) {
  ExecuteFixture f;
  CheckEq(f.t.Scalar(ORDERS), "3", "the sales listing is loaded");
  const auto endpoint = EndpointOf(f.t);
  const auto before = SchemaCacheGeneration(endpoint);
  const auto sent = f.athena.Submissions().size();
  const auto described = f.athena.Count("GetQueryResults");
  CheckEq(Answer(f.t.con, Call("SELECT * FROM sales.orders")), "0",
          "a plain read on a read-write catalog answers Count 0");
  CheckEq(Answer(f.t.con, Call("SELECT 5 AS Count")), "0",
          "so does a read whose one column is named Count, since a read's result is never read");
  auto prepared = f.t.con.Prepare(Call("SELECT 1"));
  Check(!prepared->HasError() && !prepared->Execute()->HasError() && !prepared->Execute()->HasError(),
        "a SELECT prepared and run twice: " + prepared->GetError());
  Check(f.athena.Submissions().size() == sent + 4, "the four read calls reached Athena");
  Check(f.athena.Count("GetQueryResults") == described, "and no read's result was described");
  CheckEq(f.t.Scalar(ORDERS), "3", "the catalog still reads");
  CheckEq(ListingReads(f.athena), "1 listings, 1 schema loads",
          "from the listing it holds: a statement both engines read as nothing but SELECTs clears nothing");
  CheckEq(std::to_string(SchemaCacheGeneration(endpoint) - before), "0", "and leaves the schema cache generation");
  CheckEq(Answer(f.t.con, Call("MSCK REPAIR TABLE sales.orders")), "0", "a statement DuckDB cannot parse");
  CheckEq(f.t.Scalar(ORDERS), "3", "reads again");
  CheckEq(ListingReads(f.athena), "2 listings, 2 schema loads", "after listing again");
  CheckEq(Answer(f.t.con, Call(BehindNestedComments(DROP_ORDERS))), "0", "a text the two engines read differently");
  CheckEq(f.t.Scalar(ORDERS), "3", "reads again");
  CheckEq(ListingReads(f.athena), "3 listings, 3 schema loads",
          "after listing again, since engine version 3 reads a write in that text");
  CheckEq(Answer(f.t.con, Call("/* /* */ SELECT '' */ DROP TABLE sales.orders -- ''")), "0",
          "a text engine version 3 reads as a SELECT of a string and DuckDB as a DROP");
  CheckEq(f.t.Scalar(ORDERS), "3", "reads again");
  CheckEq(ListingReads(f.athena), "4 listings, 4 schema loads",
          "after listing again, since DuckDB reads a write in that text");
}

FED_TEST(ExecuteRefusesBadArgumentsBeforeSubmission) {
  ExecuteFixture f;
  auto error = f.t.QueryError(Call("SELECT 1", "nope"));
  Check(Contains(error, "nope") && error.find('\n') == string::npos,
        "an unknown catalog is named in one line: " + error);
  f.t.Query("ATTACH ':memory:' AS mem");
  error = f.t.QueryError(Call("SELECT 1", "mem"));
  Check(
      Contains(error, "athena_execute's first argument \"mem\" is a duckdb catalog, not an attached Athena catalog") &&
          Contains(error, "ATTACH 'arn:aws:athena' AS <alias> (TYPE athena)"),
      "a DuckDB catalog, with what to do instead: " + error);
  error = f.t.QueryError("CALL athena_execute(NULL, 'SELECT 1')");
  Check(Contains(error, "athena_execute parameters cannot be NULL"), "NULL catalog: " + error);
  error = f.t.QueryError("CALL athena_execute('ath', NULL)");
  Check(Contains(error, "athena_execute parameters cannot be NULL"), "NULL statement: " + error);
  error = f.t.QueryError("CALL athena_execute('ath', '   ')");
  Check(Contains(error, "athena_execute was given an empty statement") && error.find('\n') == string::npos,
        "blank statement, one line: " + error);
  Check(f.athena.Submissions().empty(), "nothing submitted");
}

FED_TEST(ExecuteDiscardsReadRowsWhenOnlyTheSelectedEngineUnderstandsTheText) {
  for (const auto *fetcher : {"auto", "GetQueryResults"}) {
    ExecuteFixture f;
    f.t.Query("SET athena_result_fetcher = '" + string(fetcher) + "'");
    CheckEq(f.t.Scalar(ORDERS), "3", "the sales listing is loaded");
    const auto described = f.athena.Count("GetQueryResults");
    const auto streamed = f.athena.StreamGets().size();
    for (const auto *sql : {"SELECT v::BIGINT AS Count FROM (VALUES (7), (9)) t(v)", "SELECT 'payload' AS Count"}) {
      const auto text = "/* /* */ not_sql */ " + string(sql);
      CheckEq(Answer(f.t.con, "CALL athena_execute('ath', $$" + text + "$$)"), "0",
              "a read returns exactly Count 0 through " + string(fetcher));
      CheckEq(f.athena.LastQuery(), text, "the nested-comment SQL reaches Athena unchanged");
    }
    Check(f.athena.Count("GetQueryResults") == described && f.athena.StreamGets().size() == streamed,
          "the read results are neither described nor streamed");
    CheckEq(f.t.Scalar(ORDERS), "3", "the catalog reads again");
    CheckEq(ListingReads(f.athena), "2 listings, 2 schema loads",
            "the ambiguous text still invalidates the listing conservatively");
  }
}

FED_TEST(ExecuteDoesNotRequireAnUnclassifiedStatementToReturnWriteColumns) {
  for (const auto *fetcher : {"auto", "GetQueryResults"}) {
    ExecuteFixture f;
    f.t.Query("SET athena_result_fetcher = '" + string(fetcher) + "'");
    for (const auto *name : {"id", "Count"}) {
      f.athena.query_results_body = MockAthena::QueryResultsJson(0, {{name, "bigint"}}, {{name}, {"7"}, {"9"}});
      CheckEq(Answer(f.t.con, Call("EXECUTE reads")), "0", "arbitrary rows are discarded without a write-only guard");
    }
    Check(f.athena.Count("GetPreparedStatement") == 0 && f.athena.StreamGets().empty(),
          "the call neither binds the remote prepared statement nor streams its rows");
  }
}

FED_TEST(ExecuteClearsTheResolvedCatalogWhenTheNameIsEmpty) {
  ExecuteFixture f;
  CheckEq(f.t.Scalar(ORDERS), "3", "the sales listing is loaded");
  f.t.Query("USE ath.sales");
  CheckEq(Answer(f.t.con, Call(CREATE_RETURNS, "")), "0", "an empty catalog name runs on the default catalog");
  CheckEq(f.athena.LastQuery(), CREATE_RETURNS, "and the statement reached Athena");
  f.AddReturns();
  CheckEq(f.t.Scalar("SELECT id FROM ath.sales.returns"), "9", "the next statement sees the table it created");
  CheckEq(ListingReads(f.athena), "2 listings, 2 schema loads", "since the catalog the name resolved to listed again");
}

FED_TEST(ExecuteNamesItsParametersLikeAthenaQuery) {
  ExecuteFixture f;
  CheckEq(f.t.Scalar("SELECT parameters::VARCHAR FROM duckdb_functions() WHERE function_name = 'athena_execute'"),
          "[catalog, sql]", "the call registers the parameter names athena_query registers");
}

FED_TEST(ExecuteAnswersTheUpdateCountForAWriteThatReturnsRows) {
  ExecuteFixture f;
  f.athena.query_results_body =
      MockAthena::QueryResultsJson(1, {{"Count", "bigint", 19, 0}}, {{"Count"}, {"5"}, {"6"}});
  CheckEq(Joined(f.t.Rows(Call("INSERT INTO sales.orders VALUES (5), (6) RETURNING id AS Count"))), "1",
          "a write that returns rows answers one row with the service's update count, never the rows");
  Check(f.athena.StreamGets().empty() && f.athena.S3Gets().empty(), "and the returned rows are never read");
}

FED_TEST(ExecuteRefusesABareParameterMarkerBeforeSubmission) {
  ExecuteFixture f;
  for (const auto *sql : BARE_MARKERS) {
    const auto error = f.t.QueryError(DollarQuotedCall(sql));
    Check(Contains(error, "was not submitted because it has a parameter marker, a ? or numbered $ marker") &&
              Contains(error, "athena_execute takes no values for it") && Contains(error, "PREPARE and EXECUTE"),
          string("refused before submission, as athena_query refuses it: ") + sql + " -> " + error);
  }
  for (const auto *sql : NAMED_MARKERS) {
    const auto error = f.t.QueryError(DollarQuotedCall(sql));
    Check(Contains(error, "named parameter marker") && Contains(error, "Write it as ?"),
          string("a named marker is refused with the remedy that fits it: ") + sql + " -> " + error);
  }
  Check(f.athena.Submissions().empty(), "nothing reached Athena");
}

FED_TEST(ExecuteSubmitsAMarkerThatIsNotBare) {
  ExecuteFixture f;
  Check(Contains(f.t.QueryError(DollarQuotedCall(BARE_MARKERS[0])), "was not submitted"),
        "a bare marker is refused first, so the controls run on a connection that has refused one");
  idx_t controls = 0;
  for (const auto *sql : MARKERS_INSIDE_TEXT) {
    CheckEq(Answer(f.t.con, DollarQuotedCall(sql)), "0",
            string("a question mark inside a literal or a comment is text and the read runs: ") + sql);
    controls++;
  }
  for (const auto *sql : MARKERS_THAT_ARE_NOT_BARE) {
    CheckEq(Answer(f.t.con, DollarQuotedCall(sql)), "0",
            string("text DuckDB cannot parse is submitted when its marker is not bare: ") + sql);
    controls++;
  }
  Check(f.athena.Submissions().size() == controls, "every control reached Athena once");
}

FED_TEST(ExecuteReadOnlyCatalogRunsReadsOnlyWithoutReadingTheirResult) {
  ExecuteFixture f("READ_ONLY");
  CheckEq(Answer(f.t.con, Call(";/* before */;SELECT * FROM sales.orders;/* after */;")), "0",
          "a plain read surrounded by empty statements answers Count 0");
  Check(f.athena.Submissions().size() == 1 &&
            f.athena.LastQuery() == ";/* before */;SELECT * FROM sales.orders;/* after */;" &&
            f.athena.Count("GetQueryResults") == 0 && f.athena.StreamGets().empty(),
        "the read ran on Athena and its result was neither described nor streamed");
  const auto hidden = BehindNestedComments(DROP_ORDERS);
  for (auto sql : {DROP_ORDERS, "INSERT INTO sales.orders VALUES (9)", "SELECT 1; DROP TABLE sales.orders",
                   "MSCK REPAIR TABLE sales.orders", hidden.c_str(), ";", ";;SELECT 1;;DROP TABLE sales.orders;;",
                   ";SHOW COLUMNS FROM; sales.orders;"}) {
    auto error = f.t.QueryError(Call(sql));
    Check(Contains(error, "is attached read-only, and this statement") && error.find('\n') == string::npos,
          string("refused on a read-only catalog in one line: ") + sql + " -> " + error);
  }
  Check(f.athena.Submissions().size() == 1, "only the read reached Athena");
  CheckEq(f.t.Scalar(ORDERS), "3", "the catalog still reads");
  CheckEq(ListingReads(f.athena), "1 listings, 1 schema loads",
          "from the listing it holds: a plain read clears nothing, so the read-only catalog keeps its listing");
  auto prepared = f.t.con.Prepare(Call(DROP_ORDERS));
  Check(prepared->HasError() && Contains(prepared->GetError(), "is attached read-only"),
        "PREPARE binds the call, so the gate refuses it there: " + prepared->GetError());
}

FED_TEST(ExecuteReadOnlyGateAppliesWhenACatalogIsReattachedReadOnly) {
  ExecuteFixture f;
  auto prepared = f.t.con.Prepare(Call(DROP_ORDERS));
  Check(!prepared->HasError() && f.athena.Submissions().empty(),
        "on a read-write catalog the CALL binds and submits nothing: " + prepared->GetError());
  f.t.Query("DETACH ath");
  AttachAthena(f.t, "READ_ONLY");
  auto run = prepared->Execute();
  Check(run->HasError() && Contains(run->GetError(), "is attached read-only") && f.athena.Submissions().empty(),
        "re-attached READ_ONLY under the same name, EXECUTE checks the catalog again and refuses before anything is "
        "submitted: " +
            run->GetError());
  f.t.Query("DETACH ath");
  AttachAthena(f.t);
  run = prepared->Execute();
  Check(!run->HasError() && f.athena.Submissions().size() == 1,
        "re-attached without READ_ONLY, the same prepared CALL runs: " + run->GetError());
}

FED_TEST(ExecuteSurfacesAthenasFailureAndClearsTheListing) {
  ExecuteFixture f;
  CheckEq(f.t.Scalar(ORDERS), "3", "the sales listing is loaded");
  f.athena.force_state = "FAILED";
  f.athena.force_reason = "SYNTAX_ERROR: line 1:1: mismatched input 'MSCK'";
  auto error = f.t.QueryError(Call("MSCK REPAIR TABLE sales.orders"));
  Check(Contains(error, "ended FAILED: SYNTAX_ERROR: line 1:1: mismatched input 'MSCK'") && !Contains(error, "\n"),
        "Athena's own reason, unchanged, in one line: " + error);
  f.athena.force_state = "CANCELLED";
  f.athena.force_reason = "";
  error = f.t.QueryError(Call("MSCK REPAIR TABLE sales.orders"));
  Check(Contains(error, "ended CANCELLED: no reason given"), "a CANCELLED without a reason: " + error);
  f.athena.force_state = "";
  CheckEq(f.t.Scalar(ORDERS), "3", "the table still reads");
  CheckEq(ListingReads(f.athena), "2 listings, 2 schema loads",
          "accepted statements invalidate even when Athena reports failure or cancellation");
  f.athena.query_results_error = "Rate exceeded";
  error = f.t.QueryError(Call(CREATE_RETURNS));
  Check(Contains(error, "ran, but athena:GetQueryResults could not describe its result: ") &&
            Contains(error, "Rate exceeded"),
        "a statement that ran but whose result the service cannot describe fails and says so: " + error);
  f.athena.query_results_error.clear();
  f.AddReturns();
  CheckEq(f.t.Scalar("SELECT id FROM ath.sales.returns"), "9", "the next statement sees the table it created");
  CheckEq(ListingReads(f.athena), "3 listings, 3 schema loads",
          "since the listing was cleared once the statement ran, before its count was read");
}

FED_TEST(ExecuteReListsAfterAnAcceptedDdlLosesItsCompletionStatus) {
  ExecuteFixture f;
  CheckEq(f.t.Scalar(ORDERS), "3", "the sales listing is loaded");
  f.athena.override_op["GetQueryExecution"] =
      FakeResponse::Error(400, "AccessDeniedException", "completion status unavailable");
  f.athena.override_op["StopQueryExecution"] =
      FakeResponse::Error(400, "InvalidRequestException", "query has already completed");
  const auto error = f.t.QueryError(Call(CREATE_RETURNS));
  Check(Contains(error, "completion status unavailable") && !Contains(error, "query has already completed"),
        "the polling error survives the unsuccessful stop: " + error);
  Check(f.athena.Count("StopQueryExecution") == 1, "the accepted execution was stopped once");
  f.athena.override_op.clear();
  f.AddReturns();
  CheckEq(f.t.Scalar("SELECT id FROM ath.sales.returns"), "9",
          "the next statement sees a table the accepted DDL may have created");
  CheckEq(ListingReads(f.athena), "2 listings, 2 schema loads", "the uncertain outcome invalidated the listing");
}

FED_TEST(ExecuteKeepsTheListingWhenSubmissionWasRefused) {
  ExecuteFixture f;
  CheckEq(f.t.Scalar(ORDERS), "3", "the sales listing is loaded");
  f.athena.override_op["StartQueryExecution"] =
      FakeResponse::Error(400, "InvalidRequestException", "statement refused");
  Check(Contains(f.t.QueryError(Call(CREATE_RETURNS)), "statement refused"), "the submission refusal is preserved");
  Check(f.athena.Count("StopQueryExecution") == 0, "there is no accepted execution to stop");
  f.athena.override_op.clear();
  CheckEq(f.t.Scalar(ORDERS), "3", "the catalog still reads");
  CheckEq(ListingReads(f.athena), "1 listings, 1 schema loads", "a refused submission leaves the listing intact");
}

FED_TEST(ExecuteReListsWhenSubmissionMayHaveRunWithoutAnExecutionId) {
  for (const auto &response : {FakeResponse::Json("{"), FakeResponse::Json("{}"),
                               FakeResponse::TransportError("connection closed before the response"),
                               FakeResponse::Error(500, "InternalServerException", "submission outcome unknown")}) {
    for (const bool native_ddl : {false, true}) {
      ExecuteFixture f;
      CheckEq(f.t.Scalar(ORDERS), "3", "the sales listing is loaded");
      const auto endpoint = EndpointOf(f.t);
      const auto before = SchemaCacheGeneration(endpoint);
      const auto submissions = f.athena.Count("StartQueryExecution");
      f.athena.override_op["StartQueryExecution"] = response;
      const auto error =
          f.t.QueryError(native_ddl ? "CREATE TABLE ath.sales.returns (id BIGINT)" : Call(CREATE_RETURNS));
      Check(!error.empty(), "the original submission error is returned");
      const auto sends = response.status == 500           ? duckdb::FEDERATION_ATHENA_ATTEMPTS
                         : response.request_error.empty() ? 1
                                                          : 2;
      Check(f.athena.Count("StartQueryExecution") == submissions + sends,
            "the statement reached the transport, a server error through every attempt and an unanswered send "
            "through its one resend, with the one token: " +
                std::to_string(f.athena.Count("StartQueryExecution") - submissions));
      Check(f.athena.Count("StopQueryExecution") == 0, "there is no execution id to stop");
      CheckEq(std::to_string(SchemaCacheGeneration(endpoint) - before), "1",
              "the uncertain submission invalidated the schema cache");
      f.athena.override_op.clear();
      f.AddReturns();
      CheckEq(f.t.Scalar("SELECT id FROM ath.sales.returns"), "9",
              "the next statement sees the table the submission may have created");
      CheckEq(ListingReads(f.athena), "2 listings, 2 schema loads", "the catalog was listed again");
    }
  }
}

FED_TEST(ExecuteReListsOnlyWhenASubmissionFailedOnItsResendMayHaveRun) {
  const auto lost = FakeResponse::TransportError("connection closed before the response");
  const auto timed_out = FakeResponse::Error(408, "RequestTimeout", "the request timed out");
  const auto refused = FakeResponse::Error(400, "InvalidRequestException", "statement refused");
  struct Pair {
    FakeResponse first;
    FakeResponse second;
    const char *error;
    const char *relisted;
    const char *why;
  };
  for (const auto &pair : {Pair{lost, refused, "statement refused", "1", "a lost send may have run"},
                           Pair{timed_out, refused, "statement refused", "0",
                                "a 408 says the request was not read, the refusal neither ran"},
                           Pair{timed_out, timed_out, "answered HTTP 408", "0", "two 408s say neither send was read"},
                           Pair{lost, timed_out, "answered HTTP 408", "1",
                                "the lost send may have run, the 408 says its send was not read"}}) {
    ExecuteFixture f;
    CheckEq(f.t.Scalar(ORDERS), "3", "the sales listing is loaded");
    const auto endpoint = EndpointOf(f.t);
    const auto before = SchemaCacheGeneration(endpoint);
    const auto submissions = f.athena.Count("StartQueryExecution");
    int sends = 0;
    f.athena.on_rpc = [&](const string &operation, const RecordedRequest &) {
      if (operation == "StartQueryExecution") {
        f.athena.SetOverride(operation, ++sends == 1 ? pair.first : pair.second);
      }
    };
    Check(Contains(f.t.QueryError(Call(CREATE_RETURNS)), pair.error),
          string(pair.why) + ": the resend's outcome is the statement's error");
    Check(f.athena.Count("StartQueryExecution") == submissions + 2 && f.athena.Count("StopQueryExecution") == 0,
          string(pair.why) + ": two sends and no execution to stop: " +
              std::to_string(f.athena.Count("StartQueryExecution") - submissions));
    CheckEq(std::to_string(SchemaCacheGeneration(endpoint) - before), pair.relisted,
            string(pair.why) + ": the schema cache is invalidated only when the statement may have run");
  }
}

FED_TEST(ExecuteKeepsTheListingWhenCredentialsAreMissingBeforeSubmission) {
  ExecuteFixture f;
  CheckEq(f.t.Scalar(ORDERS), "3", "the sales listing is loaded");
  const auto endpoint = EndpointOf(f.t);
  const auto before = SchemaCacheGeneration(endpoint);
  const auto submissions = f.athena.Count("StartQueryExecution");
  f.t.Query("DROP SECRET fedtest_identity");
  Check(!f.t.QueryError(Call(CREATE_RETURNS)).empty(), "missing credentials refuse submission");
  Check(f.athena.Count("StartQueryExecution") == submissions, "nothing reached the transport");
  CheckEq(std::to_string(SchemaCacheGeneration(endpoint) - before), "0", "the schema cache stayed intact");
  CheckEq(ListingReads(f.athena), "1 listings, 1 schema loads", "the catalog kept its listing");
}

FED_TEST(ExecuteUsesTheSubmissionOutcomeAfterRefreshingCredentials) {
  for (const int outcome : {200, 400, 500}) {
    ExecuteFixture f;
    CreateRotatingSecret(f.t);
    f.t.Query("DETACH ath");
    AttachAthena(f.t, "Secret 'rot'");
    CheckEq(f.t.Scalar(ORDERS), "3", "the sales listing is loaded");
    const auto endpoint = EndpointOf(f.t);
    const auto before = SchemaCacheGeneration(endpoint);
    const auto submissions = f.athena.Count("StartQueryExecution");
    ExpireTheFirstSubmissionThenAnswer(f.athena, outcome);
    if (outcome == 200) {
      CheckEq(Answer(f.t.con, Call(CREATE_RETURNS)), "0", "the statement ran after refreshing credentials");
    } else {
      Check(Contains(f.t.QueryError(Call(CREATE_RETURNS)),
                     outcome == 400 ? "statement refused" : "connection closed before the response"),
            "the retry's failure is preserved");
    }
    Check(f.athena.Count("StartQueryExecution") == submissions + (outcome == 500 ? 3 : 2),
          "the rejected request was retried once, and its unanswered retry resent once: " +
              std::to_string(f.athena.Count("StartQueryExecution") - submissions));
    CheckEq(std::to_string(SchemaCacheGeneration(endpoint) - before), outcome == 400 ? "0" : "1",
            "only an accepted or uncertain retry invalidates the cache");
    f.athena.on_rpc = nullptr;
    f.athena.override_op.clear();
    if (outcome != 400) {
      f.AddReturns();
      CheckEq(f.t.Scalar("SELECT id FROM ath.sales.returns"), "9", "the next statement sees the table");
    }
  }
}

FED_TEST(ExecuteReListsAfterTimeoutOrInterruption) {
  for (const bool interrupt : {false, true}) {
    ExecuteFixture f;
    CheckEq(f.t.Scalar(ORDERS), "3", "the sales listing is loaded");
    f.t.Query("SET athena_timeout_seconds = 1");
    f.athena.never_finish = true;
    if (interrupt) {
      f.athena.on_rpc = [&](const string &operation, const RecordedRequest &) {
        if (operation == "GetQueryExecution") {
          f.t.con.Interrupt();
        }
      };
    }
    const auto error = f.t.QueryError(Call(CREATE_RETURNS));
    Check(Contains(error, interrupt ? "Interrupt" : "has been stopped"), "the original failure is preserved: " + error);
    Check(f.athena.Stopped().size() == 1, "the accepted execution was stopped once");
    f.athena.on_rpc = nullptr;
    f.athena.never_finish = false;
    f.AddReturns();
    CheckEq(f.t.Scalar("SELECT id FROM ath.sales.returns"), "9", "the next statement reloads the uncertain outcome");
    CheckEq(ListingReads(f.athena), "2 listings, 2 schema loads", "the listing is read again");
  }
}

FED_TEST(ExecuteReadsTheFinalStateOfAStatementThatEndedBeforeTheStop) {
  for (const bool failed : {false, true}) {
    ExecuteFixture f;
    CheckEq(f.t.Scalar(ORDERS), "3", "the sales listing is loaded");
    f.t.Query("SET athena_timeout_seconds = 1");
    f.athena.never_finish = true;
    f.athena.on_rpc = [&](const string &operation, const RecordedRequest &request) {
      if (operation != "StopQueryExecution") {
        return;
      }
      f.athena.never_finish = false;
      if (failed) {
        f.athena.query_execution_body = "{\"QueryExecution\":{\"QueryExecutionId\":\"" +
                                        MockAthena::Field(request.body, "QueryExecutionId") +
                                        "\",\"Status\":{\"State\":\"FAILED\",\"StateChangeReason\":\"boom\"},"
                                        "\"StatementType\":\"DDL\",\"SubstatementType\":\"CREATE_TABLE\"}}";
      }
    };
    if (failed) {
      const auto error = f.t.QueryError(Call(CREATE_RETURNS));
      Check(Contains(error, "ended FAILED: boom") && !Contains(error, "has been stopped"),
            "a statement that failed before the stop fails the call with Athena's reason: " + error);
      Check(Contains(Joined(LogLines(f.t, "Athena query: execution")), "ended FAILED before the stop took effect"),
            "and the late failure is logged");
    } else {
      CheckEq(Answer(f.t.con, Call(CREATE_RETURNS)), "0",
              "a statement that succeeded before the stop took effect answers like any other");
      Check(Contains(Joined(LogLines(f.t, "Athena query: execution")), "ended SUCCEEDED before the stop took effect"),
            "and the late completion is logged");
    }
    Check(f.athena.Stopped().size() == 1, "the execution was stopped once");
    f.athena.on_rpc = nullptr;
    f.athena.query_execution_body.clear();
    f.AddReturns();
    CheckEq(f.t.Scalar("SELECT id FROM ath.sales.returns"), "9", "the next statement sees what the statement created");
    CheckEq(ListingReads(f.athena), "2 listings, 2 schema loads", "the listing was read again");
  }
}

FED_TEST(ExecuteBindsWithoutSubmittingAndRunsOncePerExecute) {
  ExecuteFixture f;
  const auto call = Call(DROP_ORDERS);
  CheckEq(Joined(f.t.Rows(DESCRIBED_CALL)), "Count|BIGINT", "DESCRIBE binds the call");
  Check(!f.t.Query("EXPLAIN " + call)->HasError(), "EXPLAIN plans it");
  Check(f.athena.Submissions().empty(), "and neither submits anything");
  auto prepared = f.t.con.Prepare(call);
  Check(!prepared->HasError() && f.athena.Submissions().empty(),
        "PREPARE binds the call and submits nothing: " + prepared->GetError());
  auto run = prepared->Execute();
  Check(!run->HasError() && run->RowCount() == 1 && f.athena.Submissions().size() == 1,
        "EXECUTE runs it once: " + run->GetError());
  run = prepared->Execute();
  Check(!run->HasError() && f.athena.Submissions().size() == 2, "a second EXECUTE runs it again: " + run->GetError());
  CheckEq(Answer(f.t.con, call), "0", "the CALL");
  CheckEq(Answer(f.t.con, call), "0", "the CALL repeated");
  Check(f.athena.Submissions().size() == 4, "each CALL submits once");
  std::set<string> tokens;
  for (const auto &submission : f.athena.Submissions()) {
    tokens.insert(submission.token);
  }
  Check(tokens.size() == 4, "every submission carries its own request token");
}

FED_TEST(ExecuteAcrossSettingsAndTransactions) {
  ExecuteFixture f;
  const auto call = Call(DROP_ORDERS);
  f.t.Query("SET athena_timeout_seconds = 1");
  f.athena.never_finish = true;
  auto error = f.t.QueryError(call);
  Check(Contains(error, "was still RUNNING after 1 s and has been stopped") && f.athena.Stopped().size() == 1,
        "a SET between two CALLs applies to the next one, which stops its execution: " + error);
  f.athena.never_finish = false;
  f.t.Query("RESET athena_timeout_seconds");
  f.t.Query("BEGIN");
  CheckEq(Answer(f.t.con, Call(CREATE_RETURNS)), "0", "the CALL inside an explicit transaction");
  f.AddReturns();
  CheckEq(f.t.Scalar("SELECT id FROM ath.sales.returns"), "9",
          "a later statement of the same transaction sees the table it created");
  f.t.Query("COMMIT");
  f.t.Query("BEGIN TRANSACTION READ ONLY");
  CheckEq(Answer(f.t.con, Call("DROP TABLE sales.returns")), "0",
          "a read-only DuckDB transaction does not stop the CALL, which DuckDB sees as a read, as for athena_query; "
          "pinned on purpose");
  f.t.Query("COMMIT");
}
