// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <algorithm>
#include <memory>

#include "aws/athena_client.hpp"
#include "mock_athena.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

string ExpectedMetadataQuery(const string &sql) { return "SELECT * FROM (" + sql + "\n) LIMIT 0"; }

const char STREAMED_SCAN[] = "Athena query: table scan streamed to us-east-1 [AwsDataCatalog], ";
const char STREAMED_FRAGMENT[] = "Athena query: fragment streamed to us-east-1 [AwsDataCatalog], ";
const char CSV_SCAN[] = "Athena query: table scan as csv to us-east-1 [AwsDataCatalog], ";
const char CSV_FRAGMENT[] = "Athena query: fragment as csv to us-east-1 [AwsDataCatalog], ";

string Tails(FedTestDB &t, const string &label) {
  duckdb::vector<string> tails;
  for (const auto &line : LogLines(t, label)) {
    tails.push_back(line.substr(label.size()));
  }
  return StringUtil::Join(tails, " | ");
}

string SubmissionByteCounts(MockAthena &athena) {
  duckdb::vector<string> counts;
  for (const auto &submission : athena.Submissions()) {
    counts.push_back(std::to_string(submission.query.size()) + " SQL bytes");
  }
  return StringUtil::Join(counts, " | ");
}

MockTable View(const string &name, duckdb::vector<MockColumn> columns) {
  auto view = Table(name, std::move(columns));
  view.table_type = "VIRTUAL_VIEW";
  return view;
}

MockTable IcebergTable(const string &name, duckdb::vector<MockColumn> columns) {
  auto table = Table(name, std::move(columns));
  table.parameters_json = "{\"table_type\":\"iceberg\"}";
  return table;
}

const char ICEBERG_STRINGS_FILL[] = "SELECT * FROM (VALUES (1, 'a'), (2, 'b')) v(id, s)";
const char ICEBERG_FILTERED_READ[] = "SELECT id FROM ath.ice.strings WHERE s >= 'b' AND id >= 1 ORDER BY id";

duckdb::vector<string> NumbersFillingTheStatementLimit(const string &head, idx_t room_left_when_alone) {
  const string opening = "(id IN (";
  const string closing = "))";
  const string separator = ", ";
  duckdb::vector<string> numbers;
  idx_t fitting_size = opening.size() + closing.size();
  for (idx_t i = 1;; i++) {
    const string element = "CAST(" + std::to_string(i) + " AS BIGINT)";
    const idx_t added = element.size() + (numbers.empty() ? 0 : separator.size());
    if (head.size() + fitting_size + added + room_left_when_alone > FEDERATION_MAX_QUERY_BYTES) {
      break;
    }
    numbers.push_back(std::to_string(i));
    fitting_size += added;
  }
  return numbers;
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
  const idx_t room_left_when_alone = 54;
  const string pad(100, 'z');
  numbers = NumbersFillingTheStatementLimit(head, room_left_when_alone);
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

FED_TEST(ScanOnTheCsvRouteNarrowsOnTheAthenaDuckDbEngine) {
  AttachedWorkGroup f(false);
  NoPushdown(f.t);
  CheckEq(Joined(f.t.Rows("SELECT name FROM ath.sales.orders WHERE id > 1 ORDER BY name")), "bob;cy",
          "an Athena DuckDB workgroup with a customer result bucket");
  CheckEq(f.athena.LastQuery(), "SELECT id, \"name\" FROM sales.orders WHERE (id > CAST(1 AS BIGINT))",
          "takes the CSV route with the columns the plan uses and its conjunct, as the stream route does");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "a bare count");
  CheckEq(f.athena.LastQuery(), "SELECT id FROM sales.orders", "reads the first column alone");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders WHERE day >= DATE '2026-01-02'"), "2", "a date filter");
  Check(Contains(f.athena.LastQuery(), "SELECT \"day\" FROM sales.orders WHERE (\"day\" >= ") &&
            Contains(f.athena.LastQuery(), "2026-01-02"),
        "the date travels as a typed literal: " + f.athena.LastQuery());
  CheckEq(Joined(f.t.Rows("WITH r AS NOT MATERIALIZED (SELECT name FROM ath.sales.orders WHERE id > 1) "
                          "SELECT (SELECT count(*) FROM r), (SELECT min(name) FROM r)")),
          "2|bob", "a plan read twice answers from both reads");
  auto copies = f.athena.Submissions();
  copies.erase(copies.begin(), copies.end() - 2);
  duckdb::vector<string> reads{copies[0].query, copies[1].query};
  std::sort(reads.begin(), reads.end());
  CheckEq(Joined(reads), "SELECT id FROM sales.orders;SELECT id, \"name\" FROM sales.orders",
          "a copied plan resolves the registered scan function, which has no filter hook, so each copy reads its own "
          "columns without the WHERE, as a copied stream scan reads whole");
}

FED_TEST(ScanOnTheCsvRouteReadsOneColumnWhenThePlanNeedsNone) {
  AttachedWorkGroup f(false);
  NoPushdown(f.t);
  for (const char *sql : {"SELECT count(*) FROM ath.sales.orders", "SELECT 1 FROM ath.sales.orders LIMIT 1",
                          "SELECT EXISTS (SELECT * FROM ath.sales.orders)"}) {
    Check(!f.t.Rows(sql).empty(), string("a plan that needs no column of the table answers: ") + sql);
    CheckEq(f.athena.LastQuery(), "SELECT id FROM sales.orders",
            string("the engine's unused-column pass hands the scan its first column, never none, so the read names one "
                   "column: ") +
                sql);
  }
}

FED_TEST(ScanOnTheCsvRouteKeepsAFilterOnAnEngineDeclaredTextColumnLocal) {
  AttachedWorkGroup f(false, {}, "athena://us-east-1", "", [](MockAthena &athena) {
    athena.AddTable("sales", Table("shell", {}), "SELECT 7 AS k, 'seven' AS v");
    athena.override_metadata = true;
    athena.metadata = {{"k", "integer"}, {"v", "nosuchtype"}};
  });
  NoPushdown(f.t);
  CheckEq(f.t.Scalar("SELECT k FROM ath.sales.shell WHERE v > 'a' AND k >= 1"), "7",
          "a table Glue lists without columns is declared from the engine, its unknown label as text");
  CheckEq(f.athena.LastQuery(), "SELECT v, k FROM sales.shell WHERE (k >= 1)",
          "the conjunct on the engine-declared text column stays local, the other travels");
}

FED_TEST(ScanOnTheCsvRouteWithFilterPushdownOffNarrowsOnlyTheProjection) {
  AttachedWorkGroup f(false, {"SET athena_enable_filter_pushdown = false"});
  NoPushdown(f.t);
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders WHERE id > 1"), "2", "a count with the setting off");
  CheckEq(f.athena.LastQuery(), "SELECT id FROM sales.orders", "asks for the column the plan uses, without a WHERE");
}

FED_TEST(ScanOnTheCsvRouteDropsAWhereThatWouldExceedTheStatementLimit) {
  AttachedWorkGroup f(false);
  NoPushdown(f.t);
  f.t.Query("CALL enable_logging('athena')");
  duckdb::vector<string> numbers;
  for (idx_t i = 1; i <= 15000; i++) {
    numbers.push_back(std::to_string(i));
  }
  CheckEq(Joined(f.t.Rows("SELECT name FROM ath.sales.orders WHERE id IN (" + StringUtil::Join(numbers, ", ") +
                          ") AND name <> 'zzz' ORDER BY name")),
          "ann;bob;cy", "a long IN list answers on the CSV route");
  CheckEq(f.athena.LastQuery(), "SELECT id, \"name\" FROM sales.orders WHERE (\"name\" != 'zzz')",
          "the conjunct that would push the statement past Athena's limit stays local, the small one travels");
  CheckEq(std::to_string(
              LogLines(f.t, "Athena query: pushdown declined on a table read by the statement size limit").size()),
          "1", "and the statement budget logged the one it declined");
}

FED_TEST(ScanOnForcedResultPagesNarrowsItsRead) {
  AttachedWorkGroup f(true, {"SET athena_result_fetcher = 'GetQueryResults'"});
  NoPushdown(f.t);
  CheckEq(Joined(f.t.Rows("SELECT name FROM ath.sales.orders WHERE id > 1 ORDER BY name")), "bob;cy",
          "a managed workgroup read through GetQueryResults pages");
  CheckEq(f.athena.LastQuery(), "SELECT id, \"name\" FROM sales.orders WHERE (id > CAST(1 AS BIGINT))",
          "narrows its read like the S3 result read does");
}

FED_TEST(ScanOnTheCsvRouteKeepsAFilterOnATextDeclaredColumnLocal) {
  AttachedWorkGroup f(false, {}, "athena://us-east-1", "", [](MockAthena &athena) {
    athena.AddTable("sales", Table("tagged", {{"id", "bigint"}, {"tag", "fancytype"}}),
                    "SELECT * FROM (VALUES (1::BIGINT, 'a'), (2::BIGINT, 'b')) v(id, tag)");
  });
  NoPushdown(f.t);
  CheckEq(Joined(f.t.Rows("SELECT id FROM ath.sales.tagged WHERE tag > 'a' AND id >= 1 ORDER BY id")), "2",
          "a column whose Glue type the catalog cannot map is declared text and compared locally");
  CheckEq(f.athena.LastQuery(), "SELECT tag, id FROM sales.tagged WHERE (id >= CAST(1 AS BIGINT))",
          "the conjunct on the text column stays local, the other travels");
}

FED_TEST(ScanOnTheCsvRouteKeepsAFilterOnAViewColumnGlueSpellsAsStringLocal) {
  AttachedWorkGroup f(false, {}, "athena://us-east-1", "", [](MockAthena &athena) {
    athena.AddView("sales", View("clocks", {{"a", "string"}, {"b", "string"}, {"id", "bigint"}}),
                   "SELECT TIMETZ '10:00:00+02' AS a, TIMETZ '09:00:00+00' AS b, 1::BIGINT AS id UNION ALL "
                   "SELECT TIMETZ '08:00:00+00', TIMETZ '10:00:00+02', 2::BIGINT");
    athena.AddView("sales", View("big", {{"h", "string"}, {"id", "bigint"}}),
                   "SELECT h::HUGEINT AS h, id FROM (VALUES (10, 1::BIGINT), (9, 2::BIGINT)) v(h, id)");
  });
  NoPushdown(f.t);
  CheckEq(Joined(f.t.Rows("SELECT id FROM ath.sales.clocks WHERE a < b AND id >= 1 ORDER BY id")), "2",
          "a view column Glue lists as string while the engine types it TIME WITH TIME ZONE compares as the text the "
          "catalog declared, as the whole read did");
  CheckEq(
      f.athena.LastQuery(), "SELECT a, b, id FROM sales.clocks WHERE (id >= CAST(1 AS BIGINT))",
      "the conjunct on the unconfirmed column stays local, the confirmed column's conjunct and the projection travel");
  CheckEq(Joined(f.t.Rows("SELECT id FROM ath.sales.big WHERE h < '9' ORDER BY id")), "1",
          "a HUGEINT the view spells as string compares as text against the literal too");
  CheckEq(f.athena.LastQuery(), "SELECT h, id FROM sales.big", "with no WHERE for its conjunct");
}

FED_TEST(ScanOnTheCsvRouteKeepsAViewStringColumnLocalAfterItsTypeQuery) {
  const char *const clocked = "SELECT id FROM ath.sales.clocked WHERE a < b AND id >= 1 ORDER BY id";
  const char *const narrowed = "SELECT a, b, id FROM sales.clocked WHERE (id >= CAST(1 AS BIGINT))";
  const auto prepare = [](MockAthena &athena) {
    athena.AddView("sales", View("clocked", {{"a", "string"}, {"b", "string"}, {"id", "bigint"}, {"ts", "timestamp"}}),
                   "SELECT TIMETZ '10:00:00+02' AS a, TIMETZ '09:00:00+00' AS b, 1::BIGINT AS id, TIMESTAMP "
                   "'2026-01-01 00:00:00' AS ts UNION ALL SELECT TIMETZ '08:00:00+00', TIMETZ '10:00:00+02', "
                   "2::BIGINT, TIMESTAMP '2026-01-02 00:00:00'");
  };
  AttachedWorkGroup f(false, {}, "athena://us-east-1", "", prepare);
  NoPushdown(f.t);
  CheckEq(Joined(f.t.Rows(clocked)), "2",
          "a view whose timestamp column makes the type query run still compares its "
          "string-listed columns as text, since that query retypes no such column");
  CheckEq(SubmittedQueries(f.athena), string("SELECT a, b, id, ts FROM sales.clocked WHERE 1 = 0 | ") + narrowed,
          "the type query ran and the conjunct on the string-listed columns stayed local");
  AttachedWorkGroup failed(false, {}, "athena://us-east-1", "", [&](MockAthena &athena) {
    prepare(athena);
    athena.force_state = "FAILED";
    athena.force_reason = "GENERIC_INTERNAL_ERROR: the type query fails";
    athena.on_rpc = [&athena, calls = std::make_shared<int>(0)](const string &op, const RecordedRequest &) {
      if (op == "StartQueryExecution" && (*calls)++ == 1) {
        athena.force_state.clear();
        athena.force_reason.clear();
      }
    };
  });
  NoPushdown(failed.t);
  failed.t.Query("CALL enable_logging('athena')");
  CheckEq(Joined(failed.t.Rows(clocked)), "2", "and so does a view whose type query failed");
  CheckEq(std::to_string(LogLines(failed.t, "Athena: could not resolve column types for table ").size()), "1",
          "the failure is logged");
  CheckEq(failed.athena.LastQuery(), narrowed, "and the conjunct on the string-listed columns stayed local");
}

FED_TEST(ScanOnTheCsvRouteKeepsPushdownOnAViewWithExactGlueTypes) {
  AttachedWorkGroup f(false, {}, "athena://us-east-1", "", [](MockAthena &athena) {
    athena.AddView("sales", View("priced", {{"qty", "bigint"}, {"d", "date"}}),
                   "SELECT * FROM (VALUES (1::BIGINT, DATE '2026-01-01'), (50::BIGINT, DATE '2026-06-01'), "
                   "(100::BIGINT, DATE '2026-12-01')) v(qty, d)");
  });
  NoPushdown(f.t);
  CheckEq(f.t.Scalar("SELECT qty FROM ath.sales.priced WHERE qty < 50 AND d < DATE '2026-06-01'"), "1",
          "a view whose Glue types the engine spells exactly answers");
  CheckEq(f.athena.LastQuery(),
          "SELECT qty, d FROM sales.priced WHERE (qty < CAST(50 AS BIGINT)) AND (d < CAST('2026-06-01' AS DATE))",
          "with both conjuncts pushed");
}

FED_TEST(ScanOnTheCsvRouteKeepsPushdownOnAnIcebergTableTheEngineTyped) {
  AttachedWorkGroup f(false, {}, "athena://us-east-1", "", [](MockAthena &athena) {
    athena.AddTable("ice", IcebergTable("strings", {{"id", "int"}, {"s", "string"}}), ICEBERG_STRINGS_FILL);
  });
  NoPushdown(f.t);
  CheckEq(Joined(f.t.Rows(ICEBERG_FILTERED_READ)), "2", "an Iceberg table whose string column the mirror may hide");
  CheckEq(SubmittedQueries(f.athena),
          "SELECT id, s FROM ice.strings WHERE 1 = 0 | SELECT s, id FROM ice.strings WHERE (s >= 'b') AND (id >= 1)",
          "runs the type query first, and the engine-confirmed column's conjunct travels");
  f.athena.AddTable("ice", Table("late", {{"id", "bigint"}}), "SELECT 1::BIGINT AS id");
  Check(Contains(f.t.QueryError("SELECT * FROM ath.ice.nope"), "does not exist"),
        "a miss lists the namespace again and carries the confirmed types");
  const auto before = f.athena.Submissions().size();
  CheckEq(Joined(f.t.Rows(ICEBERG_FILTERED_READ)), "2", "the read after the relist answers");
  Check(
      f.athena.Submissions().size() == before + 1 &&
          f.athena.LastQuery() == "SELECT s, id FROM ice.strings WHERE (s >= 'b') AND (id >= 1)",
      "from the carried types, with no second type query and the conjunct still pushed: " + SubmittedQueries(f.athena));
}

FED_TEST(ScanOnTheCsvRouteKeepsAnIcebergFilterLocalWhileTheTypeQueryFailed) {
  AttachedWorkGroup f(false, {}, "athena://us-east-1", "", [](MockAthena &athena) {
    athena.AddTable("ice", IcebergTable("strings", {{"id", "int"}, {"s", "string"}}), ICEBERG_STRINGS_FILL);
    athena.force_state = "FAILED";
    athena.force_reason = "GENERIC_INTERNAL_ERROR: the type query fails";
    athena.on_rpc = [&athena, calls = std::make_shared<int>(0)](const string &op, const RecordedRequest &) {
      if (op == "StartQueryExecution" && (*calls)++ == 1) {
        athena.force_state.clear();
        athena.force_reason.clear();
      }
    };
  });
  NoPushdown(f.t);
  f.t.Query("CALL enable_logging('athena')");
  CheckEq(Joined(f.t.Rows(ICEBERG_FILTERED_READ)), "2", "the read answers after its type query failed");
  CheckEq(std::to_string(LogLines(f.t, "Athena: could not resolve column types for table strings").size()), "1",
          "the failed type query is logged and the table keeps its Glue types");
  CheckEq(f.athena.LastQuery(), "SELECT s, id FROM ice.strings WHERE (id >= 1)",
          "the conjunct on the column the engine did not confirm stays local, the integer column's travels");
}

FED_TEST(ScanKeepsAnIcebergFilterLocalWhenTheEngineTypeWasNotAdopted) {
  for (const bool pages : {false, true}) {
    AttachedWorkGroup f(
        pages,
        pages ? duckdb::vector<string>{"SET athena_result_fetcher = 'GetQueryResults'"} : duckdb::vector<string>{},
        "athena://us-east-1", "", [](MockAthena &athena) {
          athena.AddTable("ice",
                          IcebergTable("shape", {{"id", "int"}, {"s", "string"}, {"label", "string"}, {"u", "string"}}),
                          "SELECT id, s, label, 7 AS u "
                          "FROM (VALUES (1, {'u': 1::BIGINT}, 'ok'), (2, {'u': 20::BIGINT}, 'ok')) v(id, s, label)");
        });
    NoPushdown(f.t);
    const string query =
        "SELECT id FROM ath.ice.shape WHERE s > '{''u'': 10}' AND label = 'ok' "
        "AND u >= 7 AND id >= 1 ORDER BY id";
    f.t.Query("SET athena_enable_filter_pushdown = false");
    CheckEq(Joined(f.t.Rows(query)), "1;2", "the retained text type compares both rows above the literal");
    f.t.Query("SET athena_enable_filter_pushdown = true");
    for (idx_t read = 0; read < 3; read++) {
      if (read == 2) {
        f.athena.AddTable("ice", Table("late", {{"id", "int"}}), "SELECT 1 AS id");
        Check(Contains(f.t.QueryError("SELECT * FROM ath.ice.nope"), "does not exist"),
              "a catalog miss refreshes the table entries");
      }
      const auto before = f.athena.Submissions().size();
      CheckEq(Joined(f.t.Rows(query)), "1;2", "pushdown preserves the local text comparison");
      Check(f.athena.Submissions().size() == before + 1,
            "completed discovery is reused even though one column remains unconfirmed");
      const auto sent = f.athena.LastQuery();
      Check(!Contains(sent, "(s >") && Contains(sent, "(\"label\" = 'ok')") && Contains(sent, "(u >=") &&
                Contains(sent, "(id >= 1)"),
            "the rejected comparison stays local while confirmed text and adopted integer conjuncts travel: " + sent);
    }
  }
}

FED_TEST(ScanKeepsMissingOrUnrecognizedIcebergTypesLocal) {
  for (const bool missing : {false, true}) {
    AttachedWorkGroup f(
        true, {"SET athena_result_fetcher = 'GetQueryResults'"}, "athena://us-east-1", "", [&](MockAthena &athena) {
          athena.AddTable("ice", IcebergTable("shape", {{"id", "int"}, {"s", "string"}}),
                          "SELECT * FROM (VALUES (1, {'u': 1::BIGINT}), (2, {'u': 20::BIGINT})) v(id, s)");
          athena.override_metadata = true;
          athena.metadata = {{"id", "integer"}};
          if (!missing) {
            athena.metadata.push_back({"s", "unrecognized_type"});
          }
          athena.on_rpc = [&athena, calls = std::make_shared<int>(0)](const string &op, const RecordedRequest &) {
            if (op == "StartQueryExecution" && (*calls)++ == 1) {
              athena.override_metadata = false;
            }
          };
        });
    NoPushdown(f.t);
    CheckEq(Joined(f.t.Rows("SELECT id FROM ath.ice.shape WHERE s > '{''u'': 10}' AND id >= 1 ORDER BY id")), "1;2",
            "incomplete type metadata preserves the local comparison");
    CheckEq(f.athena.LastQuery(), "SELECT s, id FROM ice.shape WHERE (id >= 1)",
            "only the known integer predicate travels");
  }
}

const char NANO_TICKS_FILL[] =
    "SELECT * FROM (VALUES (1::BIGINT, TIMESTAMP_NS '2026-01-01 00:00:00.123456789'), "
    "(2::BIGINT, TIMESTAMP_NS '2026-01-02 00:00:00')) v(id, ts)";
const char TICKS_READ[] =
    "SELECT id FROM ath.sales.ticks WHERE ts = TIMESTAMP '2026-01-01 00:00:00.123456' AND id >= 1 ORDER BY id";
const char TICKS_NARROWED[] = "SELECT ts, id FROM sales.ticks WHERE (id >= CAST(1 AS BIGINT))";

FED_TEST(ScanOnTheCsvRouteKeepsAFilterOnAGlueTimestampColumnLocal) {
  AttachedWorkGroup f(false, {}, "athena://us-east-1", "", [](MockAthena &athena) {
    athena.AddTable("sales", Table("ticks", {{"id", "bigint"}, {"ts", "timestamp"}}), NANO_TICKS_FILL);
  });
  NoPushdown(f.t);
  CheckEq(Joined(f.t.Rows(TICKS_READ)), "1",
          "a Hive table's timestamp column, which Athena holds at nanosecond precision, compares on the microsecond "
          "value the catalog declares");
  CheckEq(f.athena.LastQuery(), TICKS_NARROWED, "the conjunct on the timestamp column stays local, the other travels");
}

FED_TEST(ScanOnForcedResultPagesKeepsAFilterOnAGlueTimestampColumnLocal) {
  AttachedWorkGroup f(
      true, {"SET athena_result_fetcher = 'GetQueryResults'"}, "athena://us-east-1", "", [](MockAthena &athena) {
        athena.AddTable("sales", Table("ticks", {{"id", "bigint"}, {"ts", "timestamp"}}), NANO_TICKS_FILL);
      });
  NoPushdown(f.t);
  CheckEq(Joined(f.t.Rows(TICKS_READ)), "1", "a read through GetQueryResults pages compares the same way");
  CheckEq(f.athena.LastQuery(), TICKS_NARROWED, "and keeps the conjunct on the timestamp column local");
}

FED_TEST(ScanOnTheCsvRouteKeepsPushdownOnAnEngineDeclaredTimestampColumn) {
  AttachedWorkGroup f(false, {}, "athena://us-east-1", "", [](MockAthena &athena) {
    athena.AddTable("sales", Table("ticks", {}),
                    "SELECT * FROM (VALUES (1::BIGINT, TIMESTAMP '2026-01-01 00:00:00.123456'), "
                    "(2::BIGINT, TIMESTAMP '2026-01-02 00:00:00')) v(id, ts)");
    athena.override_metadata = true;
    athena.metadata = {{"id", "bigint"}, {"ts", "timestamp"}};
  });
  NoPushdown(f.t);
  CheckEq(Joined(f.t.Rows(TICKS_READ)), "1",
          "a table Glue lists without columns takes the engine's own timestamp type, which compares alike on both "
          "sides");
  const auto query = f.athena.LastQuery();
  Check(StringUtil::StartsWith(query, "SELECT ts, id FROM sales.ticks WHERE (ts = ") &&
            Contains(query, "2026-01-01 00:00:00.123456") && Contains(query, ") AND (id >= CAST(1 AS BIGINT))"),
        "so its conjunct travels with the other: " + query);
}

FED_TEST(ScanOnTheCsvRouteKeepsAFilterOnAnIcebergTimestampColumnLocal) {
  AttachedWorkGroup f(false, {}, "athena://us-east-1", "", [](MockAthena &athena) {
    athena.AddTable("ice", IcebergTable("ticks", {{"id", "int"}, {"s", "string"}, {"ts", "timestamp"}}),
                    "SELECT * FROM (VALUES (1, 'a', TIMESTAMP_NS '2026-01-01 00:00:00.123456789'), "
                    "(2, 'b', TIMESTAMP_NS '2026-01-02 00:00:00')) v(id, s, ts)");
  });
  NoPushdown(f.t);
  CheckEq(Joined(f.t.Rows("SELECT id FROM ath.ice.ticks WHERE ts = TIMESTAMP '2026-01-01 00:00:00.123456' AND s >= "
                          "'a' AND id >= 1 ORDER BY id")),
          "1", "an Iceberg table's Glue timestamp column compares on the declared value after its type query");
  CheckEq(
      SubmittedQueries(f.athena),
      "SELECT id, s, ts FROM ice.ticks WHERE 1 = 0 | SELECT ts, s, id FROM ice.ticks WHERE (s >= 'a') AND (id >= 1)",
      "the type query confirms the string column, whose conjunct travels, and the timestamp conjunct stays local");
}

FED_TEST(ScanOnAnEngineVersion3WorkgroupRunsOnAthenaDuckDbAndNarrows) {
  FedTestDB t;
  MockAthena athena(t);
  WorkGroupOn(athena, ATHENA_ENGINE_VERSION_3, false);
  AddOrders(athena);
  FastPolling(t);
  AttachAthena(t);
  NoPushdown(t);
  CheckEq(Joined(t.Rows("SELECT name FROM ath.sales.orders WHERE id > 1 ORDER BY name")), "bob;cy",
          "a workgroup on engine version 3 that allows query-level engine selection answers");
  CheckEq(athena.Submissions().back().engine_version, ATHENA_ENGINE_DUCKDB,
          "its read runs on Athena DuckDB, the engine the catalog selects");
  CheckEq(athena.LastQuery(), "SELECT id, \"name\" FROM sales.orders WHERE (id > CAST(1 AS BIGINT))",
          "so it narrows like a read on an Athena DuckDB workgroup");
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
  CheckEq(Tails(f.t, STREAMED_SCAN), SubmissionByteCounts(f.athena),
          "every submission logs only its SQL byte count under the table scan label");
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
  CheckEq(Tails(f.t, STREAMED_FRAGMENT), SubmissionByteCounts(f.athena),
          "every submission logs only its SQL byte count under the fragment label");
  Check(LogLines(f.t, "Athena query: table scan").empty(),
        "and none under the table scan label: " + Joined(LogLines(f.t, "Athena query: table scan")));
}

FED_TEST(ScanOnTheCsvRouteKeepsItsLabels) {
  AttachedWorkGroup f(false);
  NoPushdown(f.t);
  f.t.Query("CALL enable_logging('athena')");
  CheckEq(Joined(f.t.Rows("SELECT name FROM ath.sales.orders WHERE id > 1 ORDER BY name")), "bob;cy",
          "a CSV-route scan");
  CheckEq(Tails(f.t, CSV_SCAN), std::to_string(f.athena.LastQuery().size()) + " SQL bytes",
          "the narrowed read logs only its byte count as a table scan");
  Pushdown(f.t);
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders WHERE id > 1"), "2", "a CSV-route pushed count");
  CheckEq(Tails(f.t, CSV_FRAGMENT), std::to_string(f.athena.LastQuery().size()) + " SQL bytes",
          "the pushed count logs only its byte count as a fragment");
  Check(LogLines(f.t, "Athena query: table scan streamed").empty() &&
            LogLines(f.t, "Athena query: fragment streamed").empty(),
        "nothing on this route is logged as streamed: " + Joined(LogLines(f.t, "Athena query: table scan streamed")) +
            Joined(LogLines(f.t, "Athena query: fragment streamed")));
}
