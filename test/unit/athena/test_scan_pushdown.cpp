// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "aws/athena_client.hpp"
#include "mock_athena.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

string ExpectedMetadataQuery(const string &sql) { return "SELECT * FROM (" + sql + "\n) LIMIT 0"; }

const char STREAMED_SCAN[] = "Athena query: table scan streamed to us-east-1 [AwsDataCatalog]: ";
const char STREAMED_FRAGMENT[] = "Athena query: fragment streamed to us-east-1 [AwsDataCatalog]: ";
const char CSV_SCAN[] = "Athena query: table scan as csv to us-east-1 [AwsDataCatalog]: ";
const char CSV_FRAGMENT[] = "Athena query: fragment as csv to us-east-1 [AwsDataCatalog]: ";

string Tails(FedTestDB &t, const string &label) {
  duckdb::vector<string> tails;
  for (const auto &line : LogLines(t, label)) {
    tails.push_back(line.substr(label.size()));
  }
  return StringUtil::Join(tails, " | ");
}

struct ScanFixture : AttachedWorkGroup {
  ScanFixture() : AttachedWorkGroup(true) {
    athena.AddTable("sales", Table("stamped", {{"id", "bigint"}, {"ts", "timestamp"}}),
                    "SELECT * FROM (VALUES (1::BIGINT, TIMESTAMP '2026-05-01 10:00:00'), "
                    "(2::BIGINT, TIMESTAMP '2026-06-01 10:00:00')) v(id, ts)");
    athena.AddTable("sales", Table("clocks", {{"k", "bigint"}, {"tt", "timetz"}}),
                    "SELECT * FROM (VALUES (1::BIGINT, '01:02:03+00'::TIMETZ), (2::BIGINT, '09:00:00+00'::TIMETZ)) "
                    "v(k, tt)");
    athena.AddTable("tdb", Table("tt", {{"id", "int"}, {"name", "string"}}),
                    "SELECT * FROM (VALUES (1, 'one'), (2, 'two')) v(id, name)");
    t.Query("DETACH ath");
    AttachAthena(t);
    NoPushdown(t);
  }
};

}

FED_TEST(ScanPushesTheProjectionAndTheFilterToAthena) {
  ScanFixture f;
  CheckEq(Joined(f.t.Rows("SELECT name FROM ath.sales.orders WHERE id > 1 ORDER BY name")), "bob;cy", "the rows");
  CheckEq(f.athena.LastQuery(), "SELECT id, \"name\" FROM sales.orders WHERE (id > CAST(1 AS BIGINT))",
          "Athena receives the columns the plan uses and the conjunct, its literal typed as the column is");
  Check(f.athena.Submissions().size() == 1 && f.athena.StreamGets().size() == 1,
        "one data execution and one stream read, no metadata query for a table the catalog describes");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders WHERE day >= DATE '2026-01-02'"), "2", "a date filter");
  Check(Contains(f.athena.LastQuery(), "SELECT \"day\" FROM sales.orders WHERE (\"day\" >= ") &&
            Contains(f.athena.LastQuery(), "2026-01-02"),
        "the date travels as a typed literal: " + f.athena.LastQuery());
}

FED_TEST(ScanPushesOnlyTheAthenaSideOfAMixedStatement) {
  ScanFixture f;
  CheckEq(Joined(f.t.Rows("SELECT o.name FROM (VALUES (2), (3)) v(id) JOIN ath.sales.orders o USING (id) "
                          "WHERE o.amount > 15 ORDER BY 1")),
          "bob;cy", "a local VALUES list joined to the Athena table");
  const auto query = f.athena.LastQuery();
  CheckEq(query, "SELECT id, amount, \"name\" FROM sales.orders WHERE (amount > CAST(15.00 AS DECIMAL(10, 2)))",
          "only the Athena side travels, with its conjunct");
  Check(f.athena.Submissions().size() == 1, "as one execution");
}

FED_TEST(ScanWithBothSettingsOffReachesAthenaWithoutAWhere) {
  AttachedWorkGroup f(true, {"SET athena_enable_remote_pushdown = false", "SET athena_enable_filter_pushdown = false"});
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders WHERE id > 1"), "2", "a count with both settings off");
  CheckEq(f.athena.LastQuery(), "SELECT id FROM sales.orders", "reaches Athena as a table scan without a WHERE");
}

FED_TEST(ScanOverAMetadataQueriedTableNarrowsItsDataQuery) {
  ScanFixture f;
  CheckEq(f.t.Scalar("SELECT ts FROM ath.sales.stamped WHERE id = 2"), "2026-06-01 10:00:00",
          "a table the catalog cannot describe is still filtered at the source");
  CheckEq(SubmittedQueries(f.athena),
          ExpectedMetadataQuery("SELECT * FROM sales.stamped") +
              " | SELECT * FROM sales.stamped WHERE (id = CAST(2 AS BIGINT))",
          "the metadata query reads the whole shape, the data query is narrowed");
  CheckEq(f.t.Scalar("SELECT ts FROM ath.sales.stamped WHERE id = 1"), "2026-05-01 10:00:00", "another filter");
  Check(f.athena.Submissions().size() == 3 &&
            f.athena.LastQuery() == "SELECT * FROM sales.stamped WHERE (id = CAST(1 AS BIGINT))",
        "the cached schema serves the next read, which submits only its data query: " + f.athena.LastQuery());
}

FED_TEST(ScanKeepsAFilterOnATextProjectedColumnLocal) {
  ScanFixture f;
  CheckEq(Joined(f.t.Rows("SELECT k FROM ath.sales.clocks WHERE tt > '05:00:00+00' AND k >= 1 ORDER BY k")), "2",
          "the text comparison is evaluated on the text the plan sees");
  CheckEq(SubmittedQueries(f.athena),
          ExpectedMetadataQuery("SELECT k, CAST(tt AS VARCHAR) AS tt FROM sales.clocks") +
              " | SELECT CAST(tt AS VARCHAR) AS tt, k FROM sales.clocks WHERE (k >= CAST(1 AS BIGINT))",
          "the conjunct on the column read as text stays local, the other travels");
  CheckEq(Joined(f.t.Rows("SELECT k FROM ath.sales.clocks WHERE k >= 1 ORDER BY k")), "1;2",
          "a warm read that asks for one of the two columns");
  Check(f.athena.Submissions().size() == 3 &&
            f.athena.LastQuery() == "SELECT k FROM sales.clocks WHERE (k >= CAST(1 AS BIGINT))",
        "narrows from the cached schema with no new metadata query: " + f.athena.LastQuery());
}

FED_TEST(ScanPlanCopiesOverAMetadataQueriedTableReadWhole) {
  ScanFixture f;
  CheckEq(
      Joined(f.t.Rows("WITH r AS NOT MATERIALIZED (SELECT ts FROM ath.sales.stamped) SELECT (SELECT count(*) FROM r), "
                      "(SELECT min(ts) FROM r)")),
      "2|2026-05-01 10:00:00", "a CTE over a table whose schema was queried, read twice, answers");
  CheckEq(SubmittedQueries(f.athena),
          ExpectedMetadataQuery("SELECT * FROM sales.stamped") +
              " | SELECT * FROM sales.stamped | SELECT * FROM sales.stamped",
          "the metadata query, then one whole read per copy");
}

FED_TEST(ScanOverAMetadataQueriedTableRefusesAnArrivalOfAnotherWidth) {
  ScanFixture f;
  f.athena.rewrite_stream = [&f](const string &query, const string &bytes) {
    return Contains(query, "WHERE") ? f.athena.StoreIpc("SELECT 1::BIGINT AS k, 'x' AS tt") : bytes;
  };
  const auto error = f.t.QueryError("SELECT k FROM ath.sales.clocks WHERE k >= 1");
  Check(Contains(error, "the cached schema has a column count of 1 and 2 arrived"),
        "a read narrowed from the metadata query refuses an arrival of another width against its narrowed schema: " +
            error);
}

FED_TEST(ScanNarrowsATimeTravelRead) {
  ScanFixture f;
  f.athena.store_query_rewrite = [](const string &query) {
    return duckdb::StringUtil::Replace(query, " AT (VERSION => 5)", "");
  };
  CheckEq(f.t.Scalar("SELECT name FROM ath.tdb.tt AT (VERSION => 5) WHERE id = 2"), "two", "the versioned read");
  CheckEq(SubmittedQueries(f.athena),
          ExpectedMetadataQuery("SELECT * FROM tdb.tt AT (VERSION => 5)") +
              " | SELECT * FROM tdb.tt AT (VERSION => 5) WHERE (id = 2)",
          "the metadata query and the narrowed data query both keep the version clause");
}

FED_TEST(ScanDropsAWhereThatWouldExceedTheStatementLimit) {
  ScanFixture f;
  duckdb::vector<string> numbers;
  for (idx_t i = 1; i <= 15000; i++) {
    numbers.push_back(std::to_string(i));
  }
  CheckEq(Joined(f.t.Rows("SELECT name FROM ath.sales.orders WHERE id IN (" + StringUtil::Join(numbers, ", ") +
                          ") AND name <> 'zzz' ORDER BY name")),
          "ann;bob;cy", "a long IN list answers");
  CheckEq(f.athena.LastQuery(), "SELECT id, \"name\" FROM sales.orders WHERE (\"name\" != 'zzz')",
          "the conjunct that would push the statement past Athena's limit stays local, the small one travels");
  const string head = "SELECT id, \"name\" FROM sales.orders WHERE ";
  const string closing = "))";
  const idx_t room_left_when_alone = 54;
  const string pad(100, 'z');
  const string opening = "(id IN (";
  const string separator = ", ";
  duckdb::vector<string> elements;
  numbers.clear();
  idx_t fitting_size = opening.size() + closing.size();
  for (idx_t i = 1;; i++) {
    const string element = "CAST(" + std::to_string(i) + " AS BIGINT)";
    const idx_t added = element.size() + (elements.empty() ? 0 : separator.size());
    if (head.size() + fitting_size + added + room_left_when_alone > FEDERATION_MAX_QUERY_BYTES) {
      break;
    }
    elements.push_back(element);
    numbers.push_back(std::to_string(i));
    fitting_size += added;
  }
  CheckEq(Joined(f.t.Rows("SELECT name FROM ath.sales.orders WHERE id IN (" + StringUtil::Join(numbers, ", ") +
                          ") ORDER BY name")),
          "ann;bob;cy", "the sized IN list answers on its own");
  Check(Contains(f.athena.LastQuery(), "(id IN ("),
        "and fits the statement limit alone: " + f.athena.LastQuery().substr(0, 80));
  CheckEq(Joined(f.t.Rows("SELECT name FROM ath.sales.orders WHERE id IN (" + StringUtil::Join(numbers, ", ") +
                          ") AND name <> '" + pad + "' ORDER BY name")),
          "ann;bob;cy", "an IN list that fits alone but not beside the other conjunct answers");
  CheckEq(f.athena.LastQuery(), head + "(\"name\" != '" + pad + "')",
          "the small conjunct travels and the large one stays local, whatever order the plan lists them in");
}

FED_TEST(ScanOnTheCsvRouteIsUnchanged) {
  AttachedWorkGroup customer_bucket(false);
  NoPushdown(customer_bucket.t);
  CheckEq(Joined(customer_bucket.t.Rows("SELECT name FROM ath.sales.orders WHERE id > 1 ORDER BY name")), "bob;cy",
          "an Athena DuckDB workgroup with a customer result bucket");
  CheckEq(customer_bucket.athena.LastQuery(), "SELECT \"id\", \"name\", \"amount\", \"day\" FROM sales.orders",
          "takes the CSV route, whose read is as before");
  FedTestDB t;
  MockAthena athena(t);
  WorkGroupOn(athena, ATHENA_ENGINE_VERSION_3, false);
  AddOrders(athena);
  FastPolling(t);
  AttachAthena(t);
  NoPushdown(t);
  CheckEq(Joined(t.Rows("SELECT name FROM ath.sales.orders WHERE id > 1 ORDER BY name")), "bob;cy", "and so does");
  CheckEq(athena.LastQuery(), "SELECT \"id\", \"name\", \"amount\", \"day\" FROM sales.orders",
          "an engine version 3 workgroup");
}

FED_TEST(ScanLogsItsReadsUnderTheTableScanLabel) {
  ScanFixture f;
  f.t.Query("CALL enable_logging('athena')");
  CheckEq(Joined(f.t.Rows("SELECT name FROM ath.sales.orders WHERE id > 1 ORDER BY name")), "bob;cy",
          "a narrowed read");
  CheckEq(f.t.Scalar("SELECT ts FROM ath.sales.stamped WHERE id = 2"), "2026-06-01 10:00:00",
          "a narrowed read of a table the metadata query described");
  CheckEq(
      Joined(f.t.Rows("WITH r AS NOT MATERIALIZED (SELECT ts FROM ath.sales.stamped) SELECT (SELECT count(*) FROM r), "
                      "(SELECT min(ts) FROM r)")),
      "2|2026-05-01 10:00:00", "whole reads of a copied plan");
  const auto submitted = SubmittedQueries(f.athena);
  Check(Contains(submitted, "FROM sales.orders WHERE (id > ") &&
            Contains(submitted, ExpectedMetadataQuery("SELECT * FROM sales.stamped")) &&
            Contains(submitted, "| SELECT * FROM sales.stamped | SELECT * FROM sales.stamped"),
        "a narrowed read, a metadata query and two whole reads reached Athena: " + submitted);
  CheckEq(Tails(f.t, STREAMED_SCAN), submitted, "every one of them is logged under the table scan label");
  Check(LogLines(f.t, "Athena query: fragment").empty(),
        "and none under the fragment label: " + Joined(LogLines(f.t, "Athena query: fragment")));
}

FED_TEST(PushedAndPassthroughStatementsKeepTheFragmentLabel) {
  AttachedWorkGroup f(true);
  f.t.Query("CALL enable_logging('athena')");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders WHERE id > 1"), "2", "a pushed count");
  CheckEq(f.t.Scalar("SELECT one FROM athena_query('ath', 'SELECT 7 AS one')"), "7", "a statement run as written");
  const auto submitted = SubmittedQueries(f.athena);
  Check(Contains(submitted, "count") && Contains(submitted, "SELECT 7 AS one"),
        "the pushed count and the statement run as written reached Athena: " + submitted);
  CheckEq(Tails(f.t, STREAMED_FRAGMENT), submitted,
          "every submission of a pushed statement or one run as written is logged under the fragment label");
  Check(LogLines(f.t, "Athena query: table scan").empty(),
        "and none under the table scan label: " + Joined(LogLines(f.t, "Athena query: table scan")));
}

FED_TEST(ScanOnTheCsvRouteKeepsItsLabels) {
  AttachedWorkGroup f(false);
  NoPushdown(f.t);
  f.t.Query("CALL enable_logging('athena')");
  CheckEq(Joined(f.t.Rows("SELECT name FROM ath.sales.orders WHERE id > 1 ORDER BY name")), "bob;cy",
          "a CSV-route scan");
  CheckEq(Tails(f.t, CSV_SCAN), "SELECT \"id\", \"name\", \"amount\", \"day\" FROM sales.orders",
          "the whole read is logged as a table scan");
  Pushdown(f.t);
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders WHERE id > 1"), "2", "a CSV-route pushed count");
  CheckEq(Tails(f.t, CSV_FRAGMENT), f.athena.LastQuery(), "the pushed count is logged as a fragment");
  Check(LogLines(f.t, "Athena query: table scan streamed").empty() &&
            LogLines(f.t, "Athena query: fragment streamed").empty(),
        "nothing on this route is logged as streamed: " + Joined(LogLines(f.t, "Athena query: table scan streamed")) +
            Joined(LogLines(f.t, "Athena query: fragment streamed")));
}
