// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "aws/athena_client.hpp"
#include "aws/json_document.hpp"
#include "mock_athena.hpp"
#include "source/result_source.hpp"
#include "source/row_cells.hpp"

using namespace fedtest;
using std::string;

namespace {

const char *const FETCHER = duckdb::FederationAthenaSettingName::RESULT_FETCHER;
const char ORDERS[] = "SELECT id, name FROM athena_query('ath', 'SELECT id, name FROM sales.orders ORDER BY id')";

struct PagedFixture : AttachedWorkGroup {
  explicit PagedFixture(const string &fetcher = "GetQueryResults", bool managed = false)
      : AttachedWorkGroup(managed, Statements(fetcher)) {}

  static duckdb::vector<string> Statements(const string &fetcher) {
    duckdb::vector<string> sql{"CALL enable_logging('athena')"};
    if (!fetcher.empty()) {
      sql.push_back(string("SET ") + FETCHER + " = '" + fetcher + "'");
    }
    return sql;
  }
};

string PlainTextPage(const duckdb::vector<string> &lines, const duckdb::vector<MockColumnInfo> &columns) {
  duckdb::vector<string> rows;
  for (auto &line : lines) {
    rows.push_back(MockAthena::JsonRow({line}, {}, false));
  }
  return MockAthena::QueryResultsPage(rows, columns);
}

}  // namespace

FED_TEST(PagedForcedAthenaQueryReadsTypedRowsInPages) {
  PagedFixture f;
  CheckEq(Joined(f.t.Rows("SELECT id, name, amount FROM athena_query('ath', 'SELECT id, name, amount FROM "
                          "sales.orders ORDER BY id')")),
          "1|ann|10.50;2|bob|20.00;3|cy|30.25", "the rows arrive through GetQueryResults pages, typed from ColumnInfo");
  CheckEq(f.t.Scalar("SELECT typeof(amount) FROM athena_query('ath', 'SELECT amount FROM sales.orders') LIMIT 1"),
          "DECIMAL(10,2)", "ColumnInfo's decimal precision and scale type the column");
  CheckRowsCameThroughGetQueryResults(f.athena, 0, 4,
                                      "two statements, each one GetQueryResults for its columns and one for its page");
  const auto bodies = f.athena.Bodies("GetQueryResults");
  Check(bodies.size() == 4 && Contains(bodies[0], "\"MaxResults\":2") && Contains(bodies[1], "\"MaxResults\":1000") &&
            MockAthena::Field(bodies[1], "NextToken").empty() &&
            Contains(bodies[1], "\"QueryExecutionId\":\"qid-1\"") && MockAthena::Field(bodies[3], "NextToken").empty(),
        "the describe call asks for the header and a first row and leaves no NextToken behind: each page loop asks "
        "its first page of 1000 rows without one, naming the execution: " +
            bodies[1]);
  Check(LogLines(f.t,
                 "Athena result: execution qid-1: athena_result_fetcher is 'GetQueryResults', so its rows "
                 "are read through GetQueryResults in pages of 1000 rows")
                .size() == 1,
        "the route and its reason are logged");
  Check(
      LogLines(f.t, "Athena result: execution qid-2: read 4 row lines through GetQueryResults in 1 pages").size() == 1,
      "and the read is summed up, header row included");
}

FED_TEST(PagedForcedPushedFragmentOnADuckDbBucketWorkgroup) {
  PagedFixture f("GetQueryResults", false);
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders WHERE amount > 15"), "2",
          "a pushed fragment's result is read through GetQueryResults pages");
  Check(Contains(f.athena.LastQuery(), "WHERE"), "the fragment was pushed to Athena: " + f.athena.LastQuery());
  CheckRowsCameThroughGetQueryResults(f.athena, 0, 2, "a pushed fragment");
}

FED_TEST(PagedForcedWholeTableScanTypesFromTheCatalog) {
  PagedFixture f;
  NoPushdown(f.t);
  CheckEq(Joined(f.t.Rows("SELECT * FROM ath.sales.orders ORDER BY id")),
          "1|ann|10.50|2026-01-01;2|bob|20.00|2026-01-02;3|cy|30.25|2026-01-03",
          "a whole-table read goes through GetQueryResults pages");
  CheckRowsCameThroughGetQueryResults(f.athena, 0, 1,
                                      "a table scan typed from the catalog asks GetQueryResults for its page only");
  CheckEq(f.t.Scalar("SELECT typeof(day) FROM ath.sales.orders LIMIT 1"), "DATE", "the declared types are kept");
}

FED_TEST(PagedForcedS3RefusesADeniedOrEncryptedObjectInTheServicesWords) {
  PagedFixture f("S3");
  f.athena.s3_status = 403;
  auto error = f.t.QueryError(ORDERS);
  Check(Contains(error, ": GetObject answered HTTP 403: AccessDenied: mock: AccessDenied") &&
            !Contains(error, "GetQueryResultsStream") && f.athena.Count("GetQueryResults") == 1,
        "a forced S3 read of a denied object fails with S3's answer and tries nothing else: " + error);
  f.athena.s3_status = 200;
  EncryptResults(f.athena, "CSE_KMS", TEST_KMS_KEY);
  error = f.t.QueryError(ORDERS);
  Check(
      Contains(error, "client-side encrypted") && Contains(error, "cannot be read from S3") &&
          f.athena.S3Gets().size() == 1,
      "a forced S3 read of a client-side encrypted result is refused, and the error names it, before any S3 request: " +
          error);
}

FED_TEST(PagedAthenaDuckDbBucketRefusesTheStreamAndFallsBackOnPages) {
  PagedFixture f("", false);
  f.t.Query(string("SET ") + FETCHER + " = 'GetQueryResultsStream'");
  auto error = f.t.QueryError(COUNT_ORDERS);
  Check(Contains(error,
                 "result fetcher 'GetQueryResultsStream' is not available for 'Athena DuckDB' with an S3 output "
                 "location on workgroup 'primary'") &&
            Contains(error, "which takes 'auto', 'S3', 'GetQueryResults'") && f.athena.Submissions().empty(),
        "GetQueryResultsStream on an Athena DuckDB bucket workgroup is refused before submission, since the service "
        "serves that stream for engine version 3 only: " +
            error);
  f.t.Query(string("RESET ") + FETCHER);
  f.athena.s3_status = 403;
  CheckEq(f.t.Scalar(COUNT_ORDERS), "3", "at auto, a denied object on Athena DuckDB falls to GetQueryResults");
  const auto bodies = f.athena.Bodies("GetQueryResults");
  Check(f.athena.S3Gets().size() == 1 && bodies.size() == 2 && Contains(bodies[1], "\"MaxResults\":1000") &&
            MockAthena::Field(bodies[1], "NextToken").empty(),
        "one S3 try and a first page asked without the describe call's NextToken");
}

FED_TEST(PagedForcedOnAClientSideEncryptedResultReadsDecryptedRows) {
  PagedFixture f;
  EncryptResults(f.athena, "CSE_KMS", TEST_KMS_KEY);
  f.athena.csv_body = CIPHERTEXT;
  CheckEq(Joined(f.t.Rows(ORDERS)), ORDERS_BY_ID, "GetQueryResults serves a client-side encrypted result decrypted");
  CheckRowsCameThroughGetQueryResults(f.athena, 0, 2, "a CSE_KMS result forced through GetQueryResults");
}

FED_TEST(PagedEmptyResultIsZeroRows) {
  PagedFixture f;
  CheckEq(f.t.Scalar("SELECT count(*) FROM athena_query('ath', 'SELECT id FROM sales.orders WHERE id > 100')"), "0",
          "a page carrying only the header row is zero rows");
  CheckRowsCameThroughGetQueryResults(f.athena, 0, 2, "an empty result");
}

FED_TEST(PagedFailureIsOneLineNamingTheReasonAndTheAnswer) {
  PagedFixture f;
  int calls = 0;
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
    if (op == "GetQueryResults" && ++calls == 2) {
      f.athena.override_op["GetQueryResults"] =
          FakeResponse::Error(400, "InvalidRequestException", "mock refusing the page");
    }
  };
  auto error = f.t.QueryError(COUNT_ORDERS);
  Check(Contains(error,
                 "execution qid-1: athena_result_fetcher is 'GetQueryResults', so its rows "
                 "were requested through athena:GetQueryResults, which failed: athena:GetQueryResults to "
                 "https://athena.us-east-1.amazonaws.com answered HTTP 400") &&
            Contains(error, "mock refusing the page") && FedPrefixCount(error) == 1,
        "a page the service refuses is one line naming the reason for the route and the service's answer: " + error);
  Check(f.athena.Stopped().empty(), "the finished execution is not stopped");
}

FED_TEST(PagedFetcherVocabularyIsTheFiveNamesInAnyCase) {
  PagedFixture f("");
  auto error = f.t.QueryError(string("SET ") + FETCHER + " = 'pages'");
  Check(Contains(error, "'pages', which names no result fetcher") &&
            Contains(error, "'auto', 'S3', 'GetQueryResultsStream', 'GetQueryResults', 'GetQueryResultStream'"),
        "an unknown value is refused at SET, naming the five accepted values: " + error);
  f.t.Query(string("SET ") + FETCHER + " = 'getqueryresults'");
  CheckEq(f.t.Scalar(COUNT_ORDERS), "3", "the values are matched without regard to case");
  CheckRowsCameThroughGetQueryResults(f.athena, 0, 2, "the lower-case spelling");
  f.t.Query(string("RESET ") + FETCHER);
  CheckEq(f.t.Scalar(COUNT_ORDERS), "3", "RESET returns to auto");
  Check(f.athena.S3Gets().size() == 1, "which reads the S3 object");
  CheckEq(f.t.Scalar(string("SELECT current_setting('") + FETCHER + "')"), "auto", "the default is auto");
}

FED_TEST(PagedManagedStorageRefusesTheFetchersItCannotServe) {
  PagedFixture duck("", true);
  CheckEq(duck.t.Scalar(COUNT_ORDERS), "3", "Athena DuckDB on managed storage reads the Arrow stream at auto");
  for (const char *fetcher : {"S3", "GetQueryResultsStream"}) {
    duck.t.Query(string("SET ") + FETCHER + " = '" + fetcher + "'");
    auto error = duck.t.QueryError(COUNT_ORDERS);
    Check(Contains(error, string("result fetcher '") + fetcher +
                              "' is not available for 'Athena DuckDB' with managed query results on workgroup "
                              "'primary'") &&
              Contains(error, "which takes 'auto', 'GetQueryResults', 'GetQueryResultStream'") &&
              duck.athena.Submissions().size() == 1,
          string(fetcher) +
              " on Athena DuckDB managed storage is refused before submission, naming what serves it, so only the "
              "first statement's execution was submitted: " +
              error);
  }
  duck.t.Query(string("SET ") + FETCHER + " = 'GetQueryResults'");
  CheckEq(duck.t.Scalar(COUNT_ORDERS), "3",
          "GetQueryResults reads an Athena DuckDB managed-storage result without Arrow");
  Check(duck.athena.StreamGets().size() == 1 && duck.athena.Count("GetQueryResults") == 2,
        "no second Arrow stream was opened; the columns and one page were asked of GetQueryResults");
}

FED_TEST(PagedSettingIsReadPerStatementAcrossTheLifecycle) {
  PagedFixture f("");
  auto prepared = f.t.con.Prepare(COUNT_ORDERS);
  Check(!prepared->HasError(), "prepare: " + prepared->GetError());
  auto run = prepared->Execute();
  Check(!run->HasError() && run->Fetch()->GetValue(0, 0).ToString() == "3", "execute at auto reads S3");
  Check(f.athena.S3Gets().size() == 1 && f.athena.Count("GetQueryResults") == 2,
        "the PREPARE and the EXECUTE each ran the statement once to bind");
  f.t.Query(string("SET ") + FETCHER + " = 'GetQueryResults'");
  run = prepared->Execute();
  Check(!run->HasError() && run->Fetch()->GetValue(0, 0).ToString() == "3",
        "execute after the SET re-plans the fragment and pages: " + run->GetError());
  Check(f.athena.S3Gets().size() == 1 && f.athena.Count("GetQueryResults") == 4, "no S3 request, one page");
  run = prepared->Execute();
  Check(!run->HasError() && run->Fetch()->GetValue(0, 0).ToString() == "3" && f.athena.Submissions().size() == 4 &&
            f.athena.Count("GetQueryResults") == 6,
        "every EXECUTE submits anew and pages its own execution: " + run->GetError());
  CheckEq(f.t.Scalar(string("SELECT count(*) FROM (DESCRIBE ") + ORDERS + ")"), "2",
          "DESCRIBE types the columns from GetQueryResults without paging");
  f.t.Query(string("EXPLAIN ") + COUNT_ORDERS);
  Check(f.athena.Count("GetQueryResults") == 8 && f.athena.Stopped().empty(),
        "DESCRIBE and EXPLAIN each ran the statement once and asked for its columns only, and no finished execution "
        "was stopped");
  f.t.Query(string("RESET ") + FETCHER);
  run = prepared->Execute();
  Check(!run->HasError() && run->Fetch()->GetValue(0, 0).ToString() == "3", "execute after the RESET reads S3 again");
  Check(f.athena.S3Gets().size() == 2, "a second S3 request");
}

FED_TEST(PagedAthenaDuckDbManagedResultsAlwaysCarryAHeaderRow) {
  PagedFixture f("GetQueryResults", true);
  f.athena.statement_type = "UTILITY";
  f.athena.substatement_type = "SHOW_TABLES";
  CheckEq(
      Joined(f.t.Rows(ORDERS)), ORDERS_BY_ID,
      "an Athena DuckDB result on managed storage skips its header row whatever statement type the service reports, "
      "as GetQueryResults serves every such result with one");
  CheckRowsCameThroughGetQueryResults(f.athena, 0, 2, "the Athena DuckDB managed result");
  f.athena.override_metadata = true;
  f.athena.metadata = {{"a", "bigint"}, {"b", "varchar"}};
  auto error = f.t.QueryError("SELECT * FROM athena_query('ath', 'SELECT id, name FROM sales.orders')");
  Check(Contains(error, "names column 0 \"id\" where \"a\" was described"),
        "and is never plain text, so its header row is checked against the described names: " + error);
  f.athena.override_metadata = false;
  CheckEq(f.t.Scalar("SELECT count(*) FROM athena_query('ath', 'SELECT id FROM sales.orders WHERE id > 100')"), "0",
          "a zero-row Athena DuckDB result carries its header row alone");
}

FED_TEST(PagedHeaderRowRepeatingARawDuplicateNameIsRefused) {
  PagedFixture f;
  const string dups = AthenaQueryOf("SELECT 1 AS a, 2 AS a");
  CheckEq(Joined(f.t.Rows(dups)), "1|2", "a header numbered as Athena DuckDB writes it (a, a_1) reads");
  f.athena.query_results_body = MockAthena::QueryResultsPage(
      {MockAthena::JsonRow({"a", "a"}, {}, false), MockAthena::JsonRow({"1", "2"}, {}, false)},
      {{"a", "integer", 10, 0}, {"a", "integer", 10, 0}});
  const auto error = f.t.QueryError(dups);
  f.athena.query_results_body.clear();
  Check(
      Contains(error, "names column 1 \"a\" where \"a_1\" was described"),
      "a header row repeating the raw name, which the engine never writes, is refused rather than read by position: " +
          error);
}

FED_TEST(PagedBinaryCellsAreTheEnginesEscapesOnManagedAndBucketStorage) {
  for (const bool managed : {true, false}) {
    PagedFixture f("GetQueryResults", managed);
    CheckEq(
        Joined(f.t.Rows("SELECT hex(b), octet_length(b) FROM athena_query('ath', 'SELECT ''\\x00\\xff''::BLOB AS b')")),
        "00FF|2",
        string(managed ? "a managed-storage" : "a customer-bucket") +
            " result read through pages carries the engine's \\xHH escapes, the rendering the service moves managed "
            "GetQueryResults to, and the engine's own cast reads them");
  }
}

FED_TEST(PagedFallbackOnAWorkgroupMovedToManagedStorageCastsIntervalTextToTheBoundType) {
  PagedFixture f("", false);
  f.athena.workgroups["primary"].managed_results = true;
  f.athena.workgroups["primary"].output_location.clear();
  EncryptResults(f.athena, "CSE_KMS", TEST_KMS_KEY);
  CheckEq(Joined(f.t.Rows("SELECT typeof(d), d::VARCHAR, hex(b) FROM athena_query('ath', 'SELECT INTERVAL ''1 day "
                          "01:02:03.5'' AS d, ''\\x00\\xff''::BLOB AS b')")),
          "INTERVAL|1 day 01:02:03.5|00FF",
          "a client-side encrypted result of a workgroup moved to managed storage falls back to pages after the column "
          "was bound INTERVAL for the CSV route, so the engine's cast reads the interval text");
}

FED_TEST(PagedCatalogIntervalColumnsKeepTheirTypeOnForcedPages) {
  PagedFixture f("GetQueryResults", true);
  MockTable leases;
  leases.name = "leases";
  leases.columns = {{"iv", "interval day to second"}};
  f.athena.AddTable("sales", leases, "SELECT INTERVAL '1 day 02:03:04' AS iv");
  MockTable stamped;
  stamped.name = "stamped_leases";
  stamped.columns = {{"iv", "interval day to second"}, {"seen", "timestamp"}};
  f.athena.AddTable("sales", stamped,
                    "SELECT INTERVAL '1 day 02:03:04' AS iv, TIMESTAMP '2026-05-01 10:00:00' AS seen");
  for (const char *table : {"leases", "stamped_leases"}) {
    const auto result = f.t.con.Query(string("SELECT iv FROM ath.sales.") + table);
    Check(!result->HasError() && result->GetTypes()[0] == duckdb::LogicalType::INTERVAL &&
              ValueAt(*result, 0, 0).ToString() == "1 day 02:03:04",
          string("a catalog table's INTERVAL column keeps the catalog's type on the forced paged route, the engine's "
                 "cast reading the words, whether or not the engine can type the fragment locally: ") +
              table + ": " + (result->HasError() ? result->GetError() : result->GetTypes()[0].ToString()));
  }
  CheckEq(Joined(f.t.Rows("SELECT typeof(iv), iv FROM athena_query('ath', 'SELECT iv FROM sales.leases')")),
          "VARCHAR|1 day 02:03:04",
          "while athena_query over the same column returns the service's text, as the drivers do");
  f.athena.query_results_body = MockAthena::QueryResultsPage(
      {MockAthena::JsonRow({"iv"}, {}, false), MockAthena::JsonRow({"1-2 4 05:06:07.123456"}, {}, false)},
      {{"iv", "interval"}});
  const auto error = f.t.QueryError("SELECT iv FROM ath.sales.leases");
  Check(Contains(error, "could not be read as INTERVAL") && Contains(error, "\"1-2 4 05:06:07.123456\""),
        "and the older shape an account off the allowlist writes fails the catalog column's cast with the column and "
        "the cell named: " +
            error);
}

FED_TEST(PagedFallbackWithAnOlderShapeIntervalCellIsRefusedByTheBoundTypesCast) {
  PagedFixture f("", false);
  f.athena.workgroups["primary"].managed_results = true;
  f.athena.workgroups["primary"].output_location.clear();
  EncryptResults(f.athena, "CSE_KMS", TEST_KMS_KEY);
  f.athena.query_results_body = MockAthena::QueryResultsPage(
      {MockAthena::JsonRow({"d"}, {}, false), MockAthena::JsonRow({"1-2 4 05:06:07.123456"}, {}, false)},
      {{"d", "interval"}});
  const auto error = f.t.QueryError("SELECT d FROM athena_query('ath', 'SELECT 1')");
  Check(Contains(error, "could not be read as INTERVAL") && Contains(error, "\"1-2 4 05:06:07.123456\""),
        "the older Y-M D HH:MM:SS.F text an account off the service's DuckDB-text allowlist writes fails the engine's "
        "cast once the column is bound INTERVAL, with the column and the cell named: " +
            error);
}

FED_TEST(PagedManagedBinaryCellOutsideTheEnginesEscapeFormIsRefusedByTheCast) {
  for (const string &cell : duckdb::vector<string>{"\\xZZ", "\\q", "\xc3\xa9"}) {
    PagedFixture f("GetQueryResults", true);
    f.athena.query_results_body = MockAthena::QueryResultsPage(
        {MockAthena::JsonRow({"b"}, {}, false), MockAthena::JsonRow({cell}, {}, false)}, {{"b", "blob"}});
    const auto error = f.t.QueryError("SELECT b FROM athena_query('ath', 'SELECT 1')");
    Check(Contains(error, "column \"b\" could not be read as BLOB"),
          "a managed cell that is not the engine's escape text is refused by the engine's cast, as on the bucket "
          "route: " +
              error);
  }
}

FED_TEST(PagedWorkgroupMovedToManagedResultsAfterAttachIsReadByGetQueryResults) {
  PagedFixture f("", false);
  CheckEq(f.t.Scalar(COUNT_ORDERS), "3", "an Athena DuckDB bucket workgroup reads S3 at auto");
  f.athena.workgroups["primary"].managed_results = true;
  f.athena.workgroups["primary"].output_location.clear();
  auto error = f.t.QueryError(COUNT_ORDERS);
  Check(Contains(error, "reports no S3 result location") &&
            Contains(error, duckdb::FederationAthenaResultStorageChangedAdvice("primary", true)) &&
            f.athena.Count("GetQueryResults") == 2,
        "a workgroup moved to managed results after ATTACH is refused at open with the re-ATTACH advice: " + error);
  f.t.Query(string("SET ") + FETCHER + " = 'GetQueryResults'");
  CheckEq(f.t.Scalar(COUNT_ORDERS), "3", "and GetQueryResults reads it without a re-ATTACH");
  f.t.Query(string("RESET ") + FETCHER);
  f.t.Query("SET athena_engine_version = 'Athena engine version 3'");
  error = f.t.QueryError(COUNT_ORDERS);
  Check(Contains(error, "the catalog attached on Athena DuckDB") && f.athena.Submissions().size() == 3,
        "routed for engine version 3, a catalog attached to Athena DuckDB is refused before submission: " + error);
}

FED_TEST(PagedEngineSwitchOnManagedAthenaDuckDbIsRefusedBeforeTheStream) {
  PagedFixture f("", true);
  f.t.Query("SET athena_engine_version = 'Athena engine version 3'");
  auto error = f.t.QueryError(COUNT_ORDERS);
  Check(
      Contains(error, "the catalog attached on Athena DuckDB") && f.athena.Submissions().empty() &&
          f.athena.S3Gets().empty(),
      "a managed Athena DuckDB catalog routed for engine version 3 is refused before anything is submitted: " + error);
  f.t.Query("RESET athena_engine_version");
  f.t.Query(string("SET ") + FETCHER + " = 'GetQueryResults'");
  CheckEq(f.t.Scalar(COUNT_ORDERS), "3", "after the RESET, GetQueryResults reads it");
}

FED_TEST(PagedArrowFetcherIsAthenaDuckDbManagedStorageOnly) {
  PagedFixture duck("GetQueryResultStream", true);
  CheckEq(duck.t.Scalar(COUNT_ORDERS), "3", "the Arrow fetcher reads an Athena DuckDB managed-storage result");
  Check(duck.athena.StreamGets().size() == 1 && duck.athena.Count("GetQueryResults") == 0,
        "through the Arrow result stream, which carries its own schema");
  PagedFixture bucket("GetQueryResultStream");
  auto error = bucket.t.QueryError(COUNT_ORDERS);
  Check(Contains(error, "'GetQueryResultStream' is not available for 'Athena DuckDB' with an S3 output location") &&
            Contains(error, "which takes 'auto', 'S3', 'GetQueryResults'") && bucket.athena.Submissions().empty(),
        "and is refused before submission everywhere else: " + error);
}

FED_TEST(PagedNestedColumnsOfAManagedAthenaDuckDbResultAreRefusedNotMisread) {
  PagedFixture f("GetQueryResults", true);
  MockTable nested;
  nested.name = "nested";
  nested.columns = {{"id", "bigint"}, {"l", "array<int>"}};
  f.athena.AddTable("sales", nested, "SELECT 1::BIGINT AS id, [1, 2]::INTEGER[] AS l");
  MockTable mirrored;
  mirrored.name = "mirrored";
  mirrored.columns = {{"id", "bigint"}, {"l", "list<int>"}};
  f.athena.AddTable("sales", mirrored, "SELECT 1::BIGINT AS id, [1, 2]::INTEGER[] AS l");
  auto error = f.t.QueryError("SELECT * FROM ath.sales.nested");
  duckdb::vector<string> submitted;
  for (const auto &submission : f.athena.Submissions()) {
    submitted.push_back(submission.query);
  }
  Check(Contains(error, "is INTEGER[]") && Contains(error, "Read the column through athena_query") && submitted.empty(),
        "a whole-table read of a table declaring a nested column is refused before anything is submitted, instead of "
        "casting the service's text into the nested type: " +
            error + " [submitted: " + Joined(submitted) + "]");
  error = f.t.QueryError("SELECT * FROM ath.sales.mirrored");
  Check(Contains(error, "is INTEGER[]") && Contains(error, "Read the column through athena_query") &&
            f.athena.Submissions().empty(),
        "the Iceberg mirror spelling list<int> is refused on this route like array<int>: " + error);
  CheckEq(Joined(f.t.Rows("SELECT typeof(l), l FROM athena_query('ath', 'SELECT [1, 2]::INTEGER[] AS l')")),
          "VARCHAR|[1, 2]", "the same value through athena_query arrives as text, typed from ColumnInfo");
}

FED_TEST(PagedNestedColumnsAreRefusedWhenThePlanCannotTypeTheFragment) {
  PagedFixture f("GetQueryResults", true);
  MockTable nested;
  nested.name = "stamped_nested";
  nested.columns = {{"id", "bigint"}, {"l", "array<int>"}, {"seen", "timestamp"}};
  f.athena.AddTable("sales", nested,
                    "SELECT 1::BIGINT AS id, [1, 2]::INTEGER[] AS l, TIMESTAMP '2026-05-01 10:00:00' AS seen");
  auto error = f.t.QueryError("SELECT * FROM ath.sales.stamped_nested");
  Check(Contains(error, "describes column \"l\"") && Contains(error, "as 'array', a label this catalog cannot type") &&
            Contains(error, "plan did not type it") && Contains(error, "athena_query"),
        "a table whose timestamp column leaves the fragment untyped at bind is refused from the described columns, "
        "not served as text: " +
            error);
  f.athena.Gen("CREATE MACRO engine_only(x) AS x");
  error = f.t.QueryError("SELECT l, engine_only(id) FROM ath.sales.stamped_nested");
  Check(Contains(error, "describes column \"l\"") && Contains(error, "plan did not type it"),
        "as is a fragment DuckDB cannot bind locally: " + error);
  CheckEq(f.t.Scalar("SELECT engine_only(id) FROM ath.sales.stamped_nested"), "1",
          "while an untyped fragment whose columns the service does describe reads");
}

FED_TEST(PagedNestedColumnOfAManagedAthenaDuckDbTableScanIsRefusedAtBind) {
  PagedFixture f("GetQueryResults", true);
  MockTable nested;
  nested.name = "nested";
  nested.columns = {{"id", "bigint"}, {"l", "array<int>"}};
  f.athena.AddTable("sales", nested, "SELECT 1::BIGINT AS id, [1, 2]::INTEGER[] AS l");
  f.t.Query("SET disabled_optimizers = 'remote_pushdown'");
  auto error = f.t.QueryError("SELECT * FROM ath.sales.nested");
  duckdb::vector<string> submitted;
  for (const auto &submission : f.athena.Submissions()) {
    submitted.push_back(submission.query);
  }
  Check(Contains(error, "column \"l\" is INTEGER[]") && Contains(error, "Read the column through athena_query") &&
            submitted.empty(),
        "the table scan function itself refuses a declared nested column before the type query or the scan is "
        "submitted: " +
            error + " [submitted: " + Joined(submitted) + "]");
  f.t.Query("SET disabled_optimizers = ''");
}

FED_TEST(PagedIntervalColumnsOfAManagedAthenaDuckDbResultArriveAsTheServicesText) {
  PagedFixture f("GetQueryResults", true);
  CheckEq(Joined(f.t.Rows("SELECT typeof(d), d, typeof(n), n, h, m, e IS NULL FROM athena_query('ath', 'SELECT "
                          "INTERVAL ''1 day 01:02:03.5'' AS d, -INTERVAL ''1 day 01:02:03.5'' AS n, INTERVAL ''36 "
                          "hours'' AS h, INTERVAL ''14'' MONTH AS m, NULL::INTERVAL AS e')")),
          "VARCHAR|1 day 01:02:03.5|VARCHAR|-1 day -01:02:03.5|36:00:00|1 year 2 months|true",
          "an INTERVAL column read through GetQueryResults is declared VARCHAR and carries the service's text as "
          "written, as the JDBC and ODBC drivers return it");
  CheckRowsCameThroughGetQueryResults(f.athena, 0, 2, "the describe call and one page");
}

FED_TEST(PagedNullTextCellIsReadBackAsNull) {
  PagedFixture f;
  CheckEq(Joined(f.t.Rows("SELECT s IS NULL, t FROM athena_query('ath', 'SELECT NULL::VARCHAR AS s, ''x'' AS t')")),
          "true|x", "a NULL text cell, an empty datum in the page, is read back as NULL beside its neighbour");
  CheckRowsCameThroughGetQueryResults(f.athena, 0, 2, "the describe call and one page");
}

FED_TEST(PagedAthenaDuckDbBucketIntervalsArriveAsTheEnginesText) {
  const string intervals =
      "SELECT INTERVAL ''1'' DAY AS d, INTERVAL ''14'' MONTH AS m, -INTERVAL ''1 day 01:02:03.5'' AS n";
  PagedFixture duckdb_bucket("GetQueryResults", false);
  CheckEq(Joined(duckdb_bucket.t.Rows("SELECT typeof(d), d, m, n FROM athena_query('ath', '" + intervals + "')")),
          "VARCHAR|1 day|1 year 2 months|-1 day -01:02:03.5",
          "an Athena DuckDB bucket result read through GetQueryResults carries the engine's own interval text as "
          "VARCHAR, like a managed one");
}

FED_TEST(PagedIntervalTextOfEitherServiceFormOrNeitherArrivesUnchanged) {
  PagedFixture f("GetQueryResults", true);
  const duckdb::vector<string> cells{"3 days 04:00:00",
                                     "1 year 2 months -3 days 04:05:06.789",
                                     "-00:00:00.000001",
                                     "-178956970 years -8 months 2147483647 days -2562047788:00:54.775808",
                                     "1-2",
                                     "-0-1 3 00:00:00.000000",
                                     "1-2 4 05:06:07.123456",
                                     "3 04:00:00.000",
                                     "0-0",
                                     "5",
                                     "1 week",
                                     "3 dayz",
                                     "",
                                     " 1 day"};
  duckdb::vector<string> rows{MockAthena::JsonRow({"d"}, {}, false)};
  string expected;
  for (const auto &cell : cells) {
    rows.push_back(MockAthena::JsonRow({cell}, {}, false));
    expected += "VARCHAR|" + cell + ";";
  }
  rows.push_back(MockAthena::JsonRow({""}, {true}, false));
  f.athena.query_results_body = MockAthena::QueryResultsPage(rows, {{"d", "interval"}});
  CheckEq(Joined(f.t.Rows("SELECT typeof(d), coalesce(d, 'NULL') FROM athena_query('ath', 'SELECT 1')")),
          expected + "VARCHAR|NULL",
          "DuckDB's words, the older Y-M and D HH:MM:SS.F shapes an account off the service's DuckDB-text allowlist "
          "or an engine version 3 workgroup writes, and text no interval reader accepts all arrive unchanged, and a "
          "missing datum is NULL");
}

FED_TEST(PagedWriteCountOfAWorkgroupMovedToManagedStorageIsReadAtAuto) {
  PagedFixture f("", false);
  CheckEq(f.t.Scalar(COUNT_ORDERS), "3", "attached on a bucket");
  f.athena.workgroups["primary"].managed_results = true;
  f.athena.workgroups["primary"].output_location.clear();
  f.athena.accept_writes = true;
  ExpectUpdateCountStatement(f.athena, "DML", "INSERT", "", DUCKDB_COUNT_RESULTS);
  CheckEq(Joined(f.t.Rows(AthenaQueryOf(INSERT_SQL))), "4",
          "a write on a workgroup that moved to managed storage after ATTACH answers its count through GetQueryResults "
          "at auto instead of being refused after it committed");
  Check(f.athena.S3Gets().size() == 1 && f.athena.StreamGets().empty(),
        "the one S3 GET is the read before the move; the count row came through pages");
}

FED_TEST(PagedWriteCountOfAWorkgroupMovedToManagedStorageIsReadWithS3Forced) {
  PagedFixture f("", false);
  CheckEq(f.t.Scalar(COUNT_ORDERS), "3", "attached on a bucket");
  f.athena.workgroups["primary"].managed_results = true;
  f.athena.workgroups["primary"].output_location.clear();
  f.athena.accept_writes = true;
  f.t.Query(string("SET ") + FETCHER + " = 'S3'");
  ExpectUpdateCountStatement(f.athena, "DML", "INSERT", "", DUCKDB_COUNT_RESULTS);
  CheckEq(Joined(f.t.Rows(AthenaQueryOf(INSERT_SQL))), "4",
          "with S3 forced on a catalog attached on a bucket, a write whose workgroup moved to managed storage still "
          "answers its count through GetQueryResults; the refusal of a forced S3 read stays for reads");
  Check(f.athena.S3Gets().size() == 1, "no S3 GET for the count row");
  auto error = f.t.QueryError(COUNT_ORDERS);
  Check(Contains(error, "RESET " + string(FETCHER)), "a forced S3 read of the moved workgroup is refused: " + error);
}

FED_TEST(PagedForcedS3WriteOnAnUnreadableBucketResultReadsItsCountThroughTheFallback) {
  for (const bool encrypted : {true, false}) {
    PagedFixture f("S3", false);
    if (encrypted) {
      EncryptResults(f.athena, "CSE_KMS", TEST_KMS_KEY);
    } else {
      f.athena.s3_status = 403;
    }
    f.athena.accept_writes = true;
    ExpectUpdateCountStatement(f.athena, "DML", "INSERT", ".csv", DUCKDB_COUNT_RESULTS);
    const string why = encrypted ? "client-side encrypted" : "denied by S3";
    CheckEq(Joined(f.t.Rows(AthenaQueryOf(INSERT_SQL))), "4",
            "with S3 forced, a write whose result object is " + why +
                " answers its count through the fallback the auto route takes, never an error after the commit");
    CheckRowsCameThroughGetQueryResults(f.athena, encrypted ? 0 : 1, 2,
                                        why + ": the describe call and one page for the count row, " +
                                            (encrypted ? "no S3 GET" : "the one denied S3 GET") + ", nothing else");
    auto error = f.t.QueryError(COUNT_ORDERS);
    Check(!error.empty() && Contains(error, encrypted ? "client-side encrypted" : "403"),
          "a forced S3 read of a result object that is " + why + " stays refused: " + error);
  }
}

FED_TEST(PagedUnprojectedCellsAreNotCopiedAtParse) {
  const duckdb::vector<string> cells = {"a", "bb", "ccc"};
  const duckdb::vector<bool> nulls = {false, false, false};
  const duckdb::vector<bool> wanted = {true, false, true};
  duckdb::vector<duckdb::AthenaRowCell> row;
  duckdb::JsonDocument doc(MockAthena::JsonRow(cells, nulls), "test");
  duckdb::AthenaRowFromJsonData(duckdb_yyjson::yyjson_obj_get(doc.root, "data"), "varCharValue", 3, false,
                                "the test's rows", nullptr, 0, row, &wanted);
  Check(row.size() == 3 && row[0].value == "a" && row[2].value == "ccc" && row[1].value.empty() && row[1].is_null,
        "a JSON row keeps its projected cells and leaves the unprojected one empty");
  duckdb::vector<string> line = {"x\ty\tz"};
  duckdb::JsonDocument tabbed(MockAthena::JsonRow(line, {false}), "test");
  duckdb::AthenaRowFromJsonData(duckdb_yyjson::yyjson_obj_get(tabbed.root, "data"), "varCharValue", 3, true,
                                "the test's rows", nullptr, 0, row, &wanted);
  Check(row.size() == 3 && row[0].value == "x" && row[2].value == "z" && row[1].value.empty() && row[1].is_null,
        "a tab-delimited row the same way");
  duckdb::AthenaRowFromJsonData(duckdb_yyjson::yyjson_obj_get(doc.root, "data"), "varCharValue", 3, false,
                                "the test's rows", nullptr, 0, row);
  Check(row[1].value == "bb" && !row[1].is_null, "without a projection every cell is copied");
}

FED_TEST(PagedProjectedScanStillVerifiesTheHeaderRow) {
  for (const auto &route : duckdb::vector<std::pair<string, bool>>{{"GetQueryResults", true}, {"", false}}) {
    PagedFixture f(route.first, route.second);
    f.t.Query("SET disabled_optimizers = 'remote_pushdown'");
    CheckEq(Joined(f.t.Rows("SELECT name FROM ath.sales.orders ORDER BY name")), "ann;bob;cy",
            "one projected column of a whole-table scan reads right on " +
                (route.first.empty() ? string("the S3 file") : route.first));
    CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "and a count with no projected column");
    f.t.Query("SET disabled_optimizers = ''");
  }
}

FED_TEST(PagedForcedGetQueryResultsNeverReadsTheMetadataSidecar) {
  PagedFixture f("GetQueryResults", false);
  f.athena.query_results_error = "Could not find results (AthenaErrorCode RESULT_NOT_FOUND)";
  auto error = f.t.QueryError(ORDERS);
  Check(Contains(error, "athena:GetQueryResults to") && Contains(error, "RESULT_NOT_FOUND") &&
            Contains(error, "the result metadata sidecar is not read from S3 while " + string(FETCHER) +
                                " is 'GetQueryResults'") &&
            f.athena.S3Gets().empty(),
        "when GetQueryResults cannot describe a forced read, the service's answer is reported and the S3 sidecar is "
        "not fetched, since the GetQueryResults route never touches S3: " +
            error);
  f.athena.query_results_error.clear();
  f.t.Query(string("RESET ") + FETCHER);
  CheckEq(Joined(f.t.Rows(ORDERS)), ORDERS_BY_ID, "at auto the same statement reads");
}

FED_TEST(PagedCellWithAnEmbeddedNulKeepsItsBytes) {
  PagedFixture f;
  f.athena.query_results_body = MockAthena::QueryResultsPage(
      {MockAthena::JsonRow({"s"}, {}, false), "{\"Data\":[{\"VarCharValue\":\"a\\u0000b\"}]}"}, {{"s", "varchar"}});
  CheckEq(
      Joined(f.t.Rows("SELECT hex(encode(s)), octet_length(encode(s)) FROM athena_query('ath', 'SELECT ''x'' AS s')")),
      "610062|3", "a page cell decoded from an escaped NUL keeps all three bytes, as the CSV route keeps them");
}

FED_TEST(PagedTwoForcedScansInOneStatementPageIndependently) {
  PagedFixture f;
  f.athena.query_results_page_rows = 1;
  CheckEq(Joined(f.t.Rows("SELECT count(*), sum(id) FROM (SELECT id FROM athena_query('ath', 'SELECT id FROM "
                          "sales.orders') UNION ALL SELECT id FROM athena_query('ath', 'SELECT id FROM sales.orders "
                          "WHERE id > 1'))")),
          "5|11", "two paged executions of one statement, each paged one line at a time, add up to the right rows");
  std::map<string, duckdb::vector<string>> tokens;
  for (const auto &body : f.athena.Bodies("GetQueryResults")) {
    if (Contains(body, "\"MaxResults\":1000")) {
      tokens[MockAthena::Field(body, "QueryExecutionId")].push_back(MockAthena::Field(body, "NextToken"));
    }
  }
  const duckdb::vector<string> three = {"", MockAthena::Token(1), MockAthena::Token(2), MockAthena::Token(3)};
  const duckdb::vector<string> two = {"", MockAthena::Token(1), MockAthena::Token(2)};
  string all_rows_id;
  string filtered_id;
  for (const auto &submission : f.athena.Submissions()) {
    if (submission.query == "SELECT id FROM sales.orders") {
      all_rows_id = submission.id;
    } else if (submission.query == "SELECT id FROM sales.orders WHERE id > 1") {
      filtered_id = submission.id;
    }
  }
  Check(tokens.size() == 2 && !all_rows_id.empty() && !filtered_id.empty() && tokens[all_rows_id] == three &&
            tokens[filtered_id] == two,
        "each execution follows its own tokens from its own first page, whatever the order the engine runs the two "
        "scans in: " +
            std::to_string(f.athena.Count("GetQueryResults")) + " GetQueryResults calls");
}

FED_TEST(PagedRowsMatchTheFileRouteForDecimalsAndTimestamps) {
  PagedFixture f("");
  const string sql =
      "SELECT n, hi, lo, wide, ts, tz, d, typeof(hi), typeof(wide), typeof(ts), typeof(tz) FROM athena_query('ath', "
      "'SELECT n, 99999999.99::DECIMAL(10,2) AS hi, -0.01::DECIMAL(10,2) AS lo, "
      "12345678901234567890.1234567890::DECIMAL(38,10) AS wide, TIMESTAMP ''2026-01-01 12:00:00.123456'' AS ts, "
      "TIMESTAMPTZ ''2026-01-01 12:00:00+00'' AS tz, DATE ''2026-01-01'' AS d FROM (VALUES (1), (2)) v(n)') ORDER BY n";
  const auto file = Joined(f.t.Rows(sql));
  Check(f.athena.S3Gets().size() == 1, "the control read the result file");
  f.t.Query(string("SET ") + FETCHER + " = 'GetQueryResults'");
  f.athena.query_results_page_rows = 1;
  CheckEq(Joined(f.t.Rows(sql)), file,
          "GetQueryResults pages, one line each, give the file route's values and types for the decimal boundaries, a "
          "38-digit decimal, a timestamp with fractional seconds and a zoned timestamp: " +
              file);
  Check(f.athena.S3Gets().size() == 1 && f.athena.Count("GetQueryResults") == 5,
        "without another S3 request: both statements' describe calls, then the header page and one page per row");
  Check(duckdb::StringUtil::StartsWith(file,
                                       "1|99999999.99|-0.01|12345678901234567890.1234567890|2026-01-01 "
                                       "12:00:00.123456|2026-01-01 12:00:00") &&
            duckdb::StringUtil::EndsWith(file, "|DECIMAL(10,2)|DECIMAL(38,10)|TIMESTAMP|TIMESTAMP WITH TIME ZONE"),
        "and the values and types are the ones Athena DuckDB declares: " + file);
}

FED_TEST(PagedThrottledPageIsRetried) {
  PagedFixture f;
  f.athena.query_results_page_rows = 1;
  CheckEq(f.t.Scalar(COUNT_ORDERS), "3", "the paged read without a throttle");
  const auto untouched = f.athena.Count("GetQueryResults");
  f.t.http->ClearRequests();
  int calls = 0;
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
    if (op != "GetQueryResults") {
      return;
    }
    if (++calls == 3) {
      f.athena.SetOverride(op, FakeResponse::Error(400, "ThrottlingException", "Rate exceeded"));
    } else {
      f.athena.ClearOverride(op);
    }
  };
  CheckEq(f.t.Scalar(COUNT_ORDERS), "3", "a throttled page after the header page is sent again and the read completes");
  Check(f.athena.Count("GetQueryResults") == untouched + 1,
        "one call more than the untouched read: " + std::to_string(f.athena.Count("GetQueryResults")) + " against " +
            std::to_string(untouched));
  f.t.http->ClearRequests();
  calls = 0;
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
    if (op == "GetQueryResults" && ++calls == 3) {
      f.athena.SetOverride(op, FakeResponse::Error(400, "ThrottlingException", "Rate exceeded"));
    }
  };
  auto error = f.t.QueryError(COUNT_ORDERS);
  Check(Contains(error, "which failed: athena:GetQueryResults") &&
            Contains(error, "after " + std::to_string(duckdb::FEDERATION_ATHENA_ATTEMPTS) +
                                " attempts, last failure answered HTTP 400 ThrottlingException") &&
            f.athena.Count("GetQueryResults") == 2 + duckdb::FEDERATION_ATHENA_ATTEMPTS,
        "a page throttled on every attempt fails the read as one line naming the attempts: " + error);
}

FED_TEST(PagedForcedS3OnAResultWithoutLocationNamesTheSetting) {
  PagedFixture f("S3");
  CheckEq(f.t.Scalar(COUNT_ORDERS), "3", "forced S3 reads the bucket result");
  f.athena.workgroups["primary"].managed_results = true;
  f.athena.workgroups["primary"].output_location.clear();
  auto error = f.t.QueryError(COUNT_ORDERS);
  Check(
      Contains(error,
               "athena_result_fetcher is 'S3', but execution qid-2 ran on 'Athena DuckDB' with "
               "no S3 result location to read") &&
          Contains(error,
                   "RESET athena_result_fetcher to read it the way 'auto' does, or set it to "
                   "'GetQueryResults'") &&
          f.athena.S3Gets().size() == 1,
      "once the workgroup keeps its results in managed storage, forced S3 is refused naming the setting and both ways "
      "out, before any S3 request: " +
          error);
}

FED_TEST(PagedForcedWriteReadsItsCountThroughPages) {
  for (const bool managed : {true, false}) {
    PagedFixture f("GetQueryResults", managed);
    f.athena.accept_writes = true;
    ExpectUpdateCountStatement(f.athena, "DML", "INSERT", managed ? "" : ".csv", DUCKDB_COUNT_RESULTS);
    CheckEq(Joined(f.t.Rows(AthenaQueryOf(INSERT_SQL))), "4",
            string(managed ? "managed storage" : "a customer bucket") +
                ": a write through athena_query with GetQueryResults forced answers its count from the Count row the "
                "service pages");
    CheckRowsCameThroughGetQueryResults(f.athena, 0, 2,
                                        string(managed ? "managed storage" : "a customer bucket") +
                                            ": the describe call and one page, no S3 GET for the count row");
  }
}

FED_TEST(PagedWriteOnManagedStorageIsRefusedBeforeSubmissionUnderEngineVersion3) {
  PagedFixture f("", true);
  f.athena.accept_writes = true;
  f.t.Query("SET athena_engine_version = 'Athena engine version 3'");
  const auto error = f.t.QueryError(AthenaQueryOf(INSERT_SQL));
  Check(Contains(error, "the catalog attached on Athena DuckDB") && f.athena.Submissions().empty(),
        "a write routed for engine version 3 on an Athena DuckDB catalog is refused before it is submitted: " + error);
  Check(f.athena.S3Gets().empty() && f.athena.StreamGets().empty() && f.athena.Count("GetQueryResults") == 0,
        "and nothing was read");
}
