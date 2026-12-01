// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <algorithm>

#include "aws/athena_client.hpp"
#include "mock_athena.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

const char WHOLE_READ[] = "Athena scan: ";
const char DECLINED[] = "Athena query: pushdown declined";
const char LOCAL_JOIN[] = "SELECT o.name FROM local_ids JOIN ath.sales.orders o USING (id)";
const char ORDERS_WHOLE[] =
    "sales.orders is read whole (Glue lists 3 rows): the statement did not ship whole and no filter on this table "
    "travels";
const char OVERSIZE[] = "its filters exceed the statement size limit";
const char MAY_OVERSIZE[] = "its filters may exceed the statement size limit";

string Explained(FedTestDB &t, const string &sql) { return Joined(t.Rows("EXPLAIN (FORMAT json) " + sql)); }

duckdb::vector<string> WholeReadLines(FedTestDB &t) {
  return t.Rows(
      "SELECT message FROM duckdb_logs WHERE type = 'athena' AND log_level = 'INFO' AND starts_with(message, '" +
      string(WHOLE_READ) + "') ORDER BY timestamp");
}

string SizedInList(const string &head_and_where, idx_t slack) {
  const idx_t element = string("CAST(10000 AS BIGINT)").size();
  const idx_t separator = string(", ").size();
  const idx_t wrapping = string("(id IN (").size() + string("))").size();
  const idx_t target = FEDERATION_MAX_QUERY_BYTES - slack - head_and_where.size() - wrapping;
  const idx_t count = (target + separator) / (element + separator);
  const idx_t extra = target - (count * element + (count - 1) * separator);
  Check(extra < count, "the remainder is made up with six-digit values");
  duckdb::vector<string> values;
  for (idx_t i = 0; i < count; i++) {
    values.push_back(std::to_string(i < extra ? 100000 + i : 10000 + i));
  }
  return StringUtil::Join(values, ", ");
}

idx_t Occurrences(const string &text, const string &needle) {
  idx_t count = 0;
  for (auto at = text.find(needle); at != string::npos; at = text.find(needle, at + needle.size())) {
    count++;
  }
  return count;
}

struct WholeReadFixture : AttachedWorkGroup {
  explicit WholeReadFixture(const duckdb::vector<string> &before_attach = {})
      : AttachedWorkGroup(true, before_attach, "athena://us-east-1", "", [](MockAthena &athena) {
          athena.AddTable("sales", Table("regions", {{"id", "bigint"}, {"region", "string"}}),
                          "SELECT * FROM (VALUES (1::BIGINT, 'west'), (2::BIGINT, 'east')) v(id, region)");
          athena.AddTable("sales", Table("stamped", {{"id", "bigint"}, {"ts", "timestamp"}}),
                          "SELECT * FROM (VALUES (1::BIGINT, TIMESTAMP '2026-05-01 10:00:00'), "
                          "(2::BIGINT, TIMESTAMP '2026-06-01 10:00:00')) v(id, ts)");
          athena.AddTable("sales", Table("tx", {{"id", "bigint"}, {"t", "timetz"}}),
                          "SELECT * FROM (VALUES (1::BIGINT, '01:02:03+00'::TIMETZ)) v(id, t)");
          auto items = Table("order-items", {{"id", "bigint"}, {"qty", "bigint"}});
          items.parameters_json = "{\"numRows\":\"2\"}";
          athena.AddTable("sales", items,
                          "SELECT * FROM (VALUES (2::BIGINT, 5::BIGINT), (3::BIGINT, 7::BIGINT)) v(id, qty)");
          auto zero = Table("zero", {{"id", "bigint"}, {"z", "string"}});
          zero.parameters_json = "{\"numRows\":\"0\"}";
          athena.AddTable("sales", zero, "SELECT * FROM (VALUES (2::BIGINT, 'z')) v(id, z)");
          auto neg = Table("neg", {{"id", "bigint"}, {"n", "string"}});
          neg.parameters_json = "{\"numRows\":\"-1\"}";
          athena.AddTable("sales", neg, "SELECT * FROM (VALUES (2::BIGINT, 'n')) v(id, n)");
          athena.AddTable("sales", Table("nested", {{"id", "bigint"}, {"addr", "struct<city:string>"}}),
                          "SELECT * FROM (VALUES (2::BIGINT, {'city': 'x'}), (3::BIGINT, {'city': 'y'})) v(id, addr)");
        }) {
    t.Query("CREATE TABLE local_ids (id BIGINT)");
    t.Query("INSERT INTO local_ids VALUES (2), (3)");
    t.Query("CALL enable_logging('athena')");
  }

  duckdb::vector<string> Lines() { return WholeReadLines(t); }

  string LineCount() { return std::to_string(Lines().size()); }
};

}

FED_TEST(WholeReadLogsTheTableALocalJoinReadsWhole) {
  WholeReadFixture f;
  CheckEq(Joined(f.t.Rows(string(LOCAL_JOIN) + " ORDER BY 1")), "bob;cy", "a local table joined to the remote one");
  CheckEq(f.athena.LastQuery(), "SELECT id, \"name\" FROM sales.orders", "the table reached Athena without a WHERE");
  CheckEq(Joined(f.Lines()), string(WHOLE_READ) + ORDERS_WHOLE,
          "one line names the table, its Glue row count and the missing filter");
  Check(LogLines(f.t, DECLINED).empty(), "the engine never asked the catalog, so no refusal line precedes it");
  CheckEq(Joined(f.t.Rows(string(LOCAL_JOIN) + " ORDER BY 1")), "bob;cy", "the same statement again");
  CheckEq(f.LineCount(), "2", "logs its own whole read");
}

FED_TEST(WholeReadSaysWhenGlueListsNoRowCount) {
  WholeReadFixture f;
  CheckEq(Joined(f.t.Rows("SELECT r.region FROM local_ids JOIN ath.sales.regions r USING (id)")), "east",
          "a join to a table whose Glue entry carries no row count");
  CheckEq(Joined(f.Lines()),
          string(WHOLE_READ) +
              "sales.regions is read whole (Glue lists no row count): the statement did not ship whole and no filter "
              "on this table travels",
          "the line says the count is missing instead of guessing one");
}

FED_TEST(WholeReadNamesTheFilterThatStaysLocal) {
  WholeReadFixture f;
  CheckEq(Joined(f.t.Rows(string(LOCAL_JOIN) + " WHERE o.name LIKE 'b%'")), "bob", "a filter the scan cannot render");
  CheckEq(f.athena.LastQuery(), "SELECT id, \"name\" FROM sales.orders", "stays local, so the read has no WHERE");
  CheckEq(
      Joined(f.Lines()),
      string(WHOLE_READ) +
          "sales.orders is read whole (Glue lists 3 rows): the statement did not ship whole and its filters on name "
          "stay local",
      "the line names the column of the filter that stayed local");
  CheckEq(Joined(f.t.Rows(string(LOCAL_JOIN) + " WHERE o.name LIKE 'b%' AND o.id > 1")), "bob",
          "a renderable conjunct beside it");
  Check(Contains(f.athena.LastQuery(), "WHERE (id > CAST(1 AS BIGINT))"), "travels: " + f.athena.LastQuery());
  CheckEq(f.LineCount(), "1", "a read narrowed by any conjunct is not whole, so it adds no line");
}

FED_TEST(WholeReadFollowsTheGateRefusalOfAFilterlessRead) {
  WholeReadFixture f({"SET athena_enable_remote_pushdown = false"});
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "a count with remote pushdown off");
  CheckEq(f.athena.LastQuery(), "SELECT id FROM sales.orders", "reads one column whole");
  Check(Contains(Joined(LogLines(f.t, DECLINED)), "pushdown declined on ath"), "the catalog's refusal is logged first");
  CheckEq(Joined(f.Lines()), string(WHOLE_READ) + ORDERS_WHOLE, "then the whole read it leads to");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders WHERE id > 1"), "2", "a filtered count");
  CheckEq(f.LineCount(), "1", "whose conjunct travels, so it adds no line");
}

FED_TEST(WholeReadFollowsACatalogPrefixedColumnTheGateRefuses) {
  WholeReadFixture f;
  CheckEq(Joined(f.t.Rows("SELECT ath.sales.orders.name FROM ath.sales.orders ORDER BY 1")), "ann;bob;cy",
          "a column spelled with the catalog name");
  Check(Contains(Joined(LogLines(f.t, DECLINED)), "pushdown declined on ath"), "the catalog refuses to rewrite it");
  CheckEq(Joined(f.Lines()), string(WHOLE_READ) + ORDERS_WHOLE, "and the whole read that follows is logged");
}

FED_TEST(WholeReadStaysSilentWhenTheStatementShipsWhole) {
  WholeReadFixture f;
  const string read = "SELECT name FROM ath.sales.orders WHERE id > 1 ORDER BY 1";
  CheckEq(Joined(f.t.Rows(read)), "bob;cy", "a read of one catalog");
  Check(!LogLines(f.t, "Athena query: fragment streamed").empty(), "ships whole");
  Check(f.Lines().empty(), "and reads no table through its own scan, so nothing is logged");
  Check(!Contains(Explained(f.t, read), "is read whole"), "and its plan carries no whole-read note");
  CheckEq(Joined(f.t.Rows("SELECT name FROM ath.sales.orders ORDER BY 1")), "ann;bob;cy",
          "a filterless read of one catalog ships whole too");
  Check(f.Lines().empty(), "so it is Athena's own statement, not a whole read, and logs none");
}

FED_TEST(WholeReadAnnotatesTheExplainScanNode) {
  WholeReadFixture f;
  const auto explained = Explained(f.t, LOCAL_JOIN);
  Check(Contains(explained, "Athena scan") && Contains(explained, ORDERS_WHOLE),
        "the scan node carries the text of the log line: " + explained);
  Check(f.Lines().empty(), "EXPLAIN takes no read, so it logs none");
  Check(Contains(Joined(f.t.Rows(string("EXPLAIN ") + LOCAL_JOIN)), "Athena scan:"), "the text plan shows it too");
  Check(f.athena.Submissions().empty(), "neither EXPLAIN submitted a statement");
  Check(Contains(Joined(f.t.Rows(string("EXPLAIN ANALYZE ") + LOCAL_JOIN)), "is read whole"),
        "EXPLAIN ANALYZE renders the note after the read");
  CheckEq(f.LineCount(), "1", "and that read is logged, because it was taken");
  f.t.Query("SET explain_output = 'all'");
  const auto all = Joined(f.t.Rows(string("EXPLAIN ") + LOCAL_JOIN + " WHERE o.id > 1"));
  Check(Contains(all, "may be read whole") && Contains(all, "no optimizer has planned a filter for this table"),
        "the unoptimized plan, rendered before the filters are pushed into the scan, only hedges: " + all);
  Check(!Contains(all, "is read whole"), "and the optimized plans of the narrowed read carry no note");
  Check(Contains(Joined(f.t.Rows(string("EXPLAIN ") + LOCAL_JOIN)), ORDERS_WHOLE),
        "while the optimized plans of a filterless join carry the note");
}

FED_TEST(WholeReadHedgesWhenNoOptimizerPlannedTheFilters) {
  WholeReadFixture f;
  f.t.Query("SET disabled_optimizers = 'remote_pushdown,filter_pushdown'");
  const string filtered = string(LOCAL_JOIN) + " WHERE o.id > 1 ORDER BY 1";
  const string unplanned =
      "sales.orders %s (Glue lists 3 rows): the statement did not ship whole and no optimizer has planned a filter for "
      "this table";
  Check(Contains(Explained(f.t, filtered), StringUtil::Format(unplanned, "may be read whole")),
        "with the filter optimizer off the plan node hedges instead of staying silent");
  CheckEq(Joined(f.t.Rows(filtered)), "bob;cy", "the read");
  CheckEq(Joined(f.Lines()), WHOLE_READ + StringUtil::Format(unplanned, "is read whole"),
          "is taken whole, and the line names the missing optimizer as the reason");
}

FED_TEST(WholeReadLogsBothTablesOfACrossCatalogJoin) {
  WholeReadFixture f;
  f.t.Query("ATTACH 'athena://us-east-1' AS other (TYPE athena)");
  const string join = "SELECT o.name FROM ath.sales.orders o JOIN other.sales.regions r USING (id)";
  const auto explained = Explained(f.t, join);
  CheckEq(std::to_string(Occurrences(explained, "is read whole")), "2",
          "a join across two attached catalogs annotates both scans");
  Check(Contains(explained, ORDERS_WHOLE) &&
            Contains(explained,
                     "sales.regions is read whole (Glue lists no row count): the statement did not ship "
                     "whole and no filter on this table travels"),
        "each with its own table and count: " + explained);
  CheckEq(Joined(f.t.Rows(join + " ORDER BY 1")), "ann;bob", "the join answers");
  CheckEq(std::to_string(f.Lines().size()), "2", "and each side logs its own whole read");
  Check(LogLines(f.t, DECLINED).empty(), "with no refusal line, because the engine never asked either catalog");
}

FED_TEST(WholeReadBudgetsAtPlanTimeWithTheShortestHead) {
  WholeReadFixture f;
  NoPushdown(f.t);
  const string head = "SELECT id FROM sales.tx WHERE ";
  Check(f.t.Rows("SELECT id FROM ath.sales.tx WHERE id IN (10000, 10001) ORDER BY id").empty(), "no row matches");
  CheckEq(f.athena.LastQuery(), head + "(id IN (CAST(10000 AS BIGINT), CAST(10001 AS BIGINT)))",
          "the rendering the sizing below assumes");
  Check(Contains(SubmittedQueries(f.athena), "SELECT id, CAST(t AS VARCHAR) AS t FROM sales.tx"),
        "t, the column with the shortest name, is read as text, so a head over it renders with a CAST");
  const idx_t slack = 10;
  const string sql = "SELECT id FROM ath.sales.tx WHERE id IN (" + SizedInList(head, slack) + ") ORDER BY id";
  Check(Contains(Explained(f.t, sql),
                 "sales.tx may be read whole (Glue lists no row count): the statement did not ship "
                 "whole and " +
                     string(MAY_OVERSIZE)),
        "the plan node hedges, because a wider projection would not fit the conjunct");
  Check(f.t.Rows(sql).empty(), "a list ending ten bytes short of the limit answers");
  const auto sent = f.athena.LastQuery();
  Check(StringUtil::StartsWith(sent, head + "(id IN ("),
        "its conjunct travels although the table's text column has the shortest name: " + sent.substr(0, 60));
  CheckEq(std::to_string(sent.size()), std::to_string(FEDERATION_MAX_QUERY_BYTES - slack), "sized as computed");
  Check(f.Lines().empty(), "and the read is not whole");
}

FED_TEST(WholeReadHedgesInTheSizeWindow) {
  WholeReadFixture f;
  NoPushdown(f.t);
  const string sql = "SELECT name FROM ath.sales.orders WHERE id IN (" +
                     SizedInList("SELECT * FROM sales.orders WHERE ", 2) + ") ORDER BY 1";
  const string hedged = "sales.orders may be read whole (Glue lists 3 rows): the statement did not ship whole and " +
                        string(MAY_OVERSIZE);
  Check(Contains(Explained(f.t, sql), hedged),
        "a conjunct that fits the shortest head but not the widest hedges the plan node");
  Check(f.t.Rows(sql).empty(), "the read answers, matching no row");
  CheckEq(f.athena.LastQuery(), "SELECT id, \"name\" FROM sales.orders",
          "the projected head no longer fits the conjunct");
  CheckEq(Joined(f.Lines()),
          string(WHOLE_READ) + "sales.orders is read whole (Glue lists 3 rows): the statement did not ship whole and " +
              OVERSIZE,
          "so the read is whole and the line says why");
}

FED_TEST(WholeReadHedgesInTheSizeWindowOfATextColumn) {
  WholeReadFixture f;
  NoPushdown(f.t);
  const string sql =
      "SELECT t FROM ath.sales.tx WHERE id IN (" + SizedInList("SELECT id FROM sales.tx WHERE ", 2) + ")";
  Check(Contains(Explained(f.t, sql),
                 "sales.tx may be read whole (Glue lists no row count): the statement did not ship "
                 "whole and " +
                     string(MAY_OVERSIZE)),
        "the plan node hedges when the projection may add a CAST to the head");
  Check(f.t.Rows(sql).empty(), "the read answers");
  CheckEq(f.athena.LastQuery(), "SELECT id, CAST(t AS VARCHAR) AS t FROM sales.tx",
          "the CAST pushed the head over the limit");
  CheckEq(Joined(f.Lines()),
          string(WHOLE_READ) +
              "sales.tx is read whole (Glue lists no row count): the statement did not ship whole and " + OVERSIZE,
          "and the line agrees with the hedge");
}

FED_TEST(WholeReadKeepsLiteralsOutOfTheInfoLine) {
  WholeReadFixture f;
  const string sql = string(LOCAL_JOIN) + " WHERE o.name LIKE 'secret-literal-%'";
  const string note =
      "sales.orders is read whole (Glue lists 3 rows): the statement did not ship whole and its filters on name stay "
      "local";
  Check(Contains(Explained(f.t, sql), note + "\""),
        "the plan node names the filter's column and ends there, without its literal");
  Check(f.t.Rows(sql).empty(), "no name matches");
  CheckEq(Joined(f.Lines()), string(WHOLE_READ) + note, "the line names the column only");
  Check(!LogLines(f.t, "Athena query: table scan streamed").empty(), "the DEBUG trace is captured in this fixture");
  CheckEq(f.t.Scalar("SELECT count(*) FROM duckdb_logs WHERE type = 'athena' AND message LIKE '%secret-literal%'"), "0",
          "and the literal reaches no entry of the extension's log type at any level");
}

FED_TEST(WholeReadNamesTheColumnOfAStructFieldFilter) {
  WholeReadFixture f;
  const string sql = "SELECT s.id FROM local_ids JOIN ath.sales.nested s USING (id) WHERE s.addr.city = 'x'";
  CheckEq(Joined(f.t.Rows(sql)), "2", "a filter on a struct field stays local and answers");
  CheckEq(Joined(f.Lines()),
          string(WHOLE_READ) +
              "sales.nested is read whole (Glue lists no row count): the statement did not ship whole "
              "and its filters on addr stay local",
          "the line names the struct column the field belongs to");
}

FED_TEST(WholeReadLogsEachScanOfASelfJoin) {
  WholeReadFixture f;
  const string sql = "SELECT a.name FROM ath.sales.orders a JOIN ath.sales.orders b ON a.id = b.id + 1 ORDER BY 1";
  CheckEq(Joined(f.t.Rows(sql)), "bob;cy", "a self join of one catalog ships whole");
  Check(f.Lines().empty(), "and logs nothing");
  NoPushdown(f.t);
  CheckEq(std::to_string(Occurrences(Explained(f.t, sql), "is read whole")), "2",
          "kept local, both scans carry the note");
  CheckEq(Joined(f.t.Rows(sql)), "bob;cy", "the local join answers");
  CheckEq(f.LineCount(), "2", "and each scan logs its own whole read");
}

FED_TEST(WholeReadLogsOnEveryConnection) {
  WholeReadFixture f;
  duckdb::Connection other(f.t.db);
  auto result = other.Query(string(LOCAL_JOIN) + " ORDER BY 1");
  Check(!result->HasError() && Joined(RenderRows(*result)) == "bob;cy", "a second connection runs the join");
  CheckEq(f.LineCount(), "1", "and logs its read");
  CheckEq(Joined(f.t.Rows(string(LOCAL_JOIN) + " ORDER BY 1")), "bob;cy", "the first connection too");
  CheckEq(f.LineCount(), "2", "one line each");
}

FED_TEST(WholeReadCoversCtasAndInsertSelect) {
  WholeReadFixture f;
  NoPushdown(f.t);
  f.t.Query("CREATE TABLE copy_orders AS SELECT * FROM ath.sales.orders");
  CheckEq(f.t.Scalar("SELECT count(*) FROM copy_orders"), "3", "CTAS copies the table");
  CheckEq(Joined(f.Lines()), string(WHOLE_READ) + ORDERS_WHOLE, "through one whole read");
  f.t.Query("INSERT INTO copy_orders SELECT * FROM ath.sales.orders WHERE id > 1");
  CheckEq(f.t.Scalar("SELECT count(*) FROM copy_orders"), "5", "INSERT ... SELECT appends the filtered rows");
  Check(Contains(f.athena.LastQuery(), "WHERE (id > CAST(1 AS BIGINT))"),
        "its conjunct travels: " + f.athena.LastQuery());
  CheckEq(f.LineCount(), "1", "so it adds no line");
}

FED_TEST(WholeReadLogsNothingForARefusedOrFailedRead) {
  for (const bool managed : {true, false}) {
    AttachedWorkGroup f(managed);
    f.t.Query("CREATE TABLE local_ids (id BIGINT)");
    f.t.Query("INSERT INTO local_ids VALUES (2), (3)");
    f.t.Query("CALL enable_logging('athena')");
    const string route = managed ? "Arrow route" : "CSV route";
    f.athena.override_op["StartQueryExecution"] = FakeResponse::Error(400, "InvalidRequestException", "refused");
    Check(!f.t.QueryError(string(LOCAL_JOIN) + " ORDER BY 1").empty(), route + ": a refused submit raises");
    Check(WholeReadLines(f.t).empty(), route + ": and logs no whole read");
    f.athena.override_op.erase("StartQueryExecution");
    f.athena.force_state = "FAILED";
    f.athena.force_reason = "the mock failed it";
    Check(Contains(f.t.QueryError(string(LOCAL_JOIN) + " ORDER BY 1"), "FAILED"),
          route + ": a failed execution raises");
    Check(WholeReadLines(f.t).empty(), route + ": and logs no whole read either");
    f.athena.force_state.clear();
    f.athena.force_reason.clear();
    CheckEq(Joined(f.t.Rows(string(LOCAL_JOIN) + " ORDER BY 1")), "bob;cy", route + ": the next read answers");
    CheckEq(std::to_string(WholeReadLines(f.t).size()), "1", route + ": and logs once");
  }
}

FED_TEST(WholeReadCountsOneLinePerScan) {
  WholeReadFixture f;
  NoPushdown(f.t);
  const string materialized =
      "WITH r AS MATERIALIZED (SELECT name FROM ath.sales.orders) SELECT (SELECT count(*) FROM r), (SELECT min(name) "
      "FROM r)";
  CheckEq(std::to_string(Occurrences(Explained(f.t, materialized), "is read whole")), "1",
          "a MATERIALIZED CTE plans one scan");
  CheckEq(Joined(f.t.Rows(materialized)), "3|ann", "and answers");
  CheckEq(f.LineCount(), "1", "with one line");
  const string union_all =
      "SELECT name FROM ath.sales.orders UNION ALL SELECT region FROM ath.sales.regions ORDER BY 1";
  CheckEq(std::to_string(Occurrences(Explained(f.t, union_all), "is read whole")), "2",
          "a UNION of two tables plans two scans");
  CheckEq(Joined(f.t.Rows(union_all)), "ann;bob;cy;east;west", "and answers");
  CheckEq(f.LineCount(), "3", "with a line per table");
  CheckEq(Joined(f.t.Rows("SELECT name FROM ath.sales.orders ORDER BY name LIMIT 1")), "ann",
          "a LIMIT reads the table whole");
  CheckEq(f.LineCount(), "4", "and logs once");
}

FED_TEST(WholeReadStaysSilentForABoundParameterThatTravels) {
  WholeReadFixture f;
  f.t.Query(string("PREPARE p AS ") + LOCAL_JOIN + " WHERE o.id > ? ORDER BY 1");
  CheckEq(Joined(f.t.Rows("EXECUTE p(1)")), "bob;cy", "EXECUTE binds the parameter");
  Check(Contains(f.athena.LastQuery(), "WHERE (id > CAST(1 AS BIGINT))"),
        "and the bound conjunct travels: " + f.athena.LastQuery());
  CheckEq(Joined(f.t.Rows("EXECUTE p(2)")), "cy", "another value");
  Check(Contains(f.athena.LastQuery(), "WHERE (id > CAST(2 AS BIGINT))"), "travels too: " + f.athena.LastQuery());
  Check(f.Lines().empty(), "so neither EXECUTE logs a whole read");
}

FED_TEST(WholeReadNamesQuotedTablesAndOddRowCounts) {
  WholeReadFixture f;
  CheckEq(Joined(f.t.Rows("SELECT i.qty FROM local_ids JOIN ath.sales.\"order-items\" i USING (id) ORDER BY 1")), "5;7",
          "a table whose name needs quotes");
  CheckEq(Joined(f.t.Rows("SELECT z.z FROM local_ids JOIN ath.sales.zero z USING (id)")), "z",
          "a table Glue lists at zero rows");
  CheckEq(Joined(f.t.Rows("SELECT n.n FROM local_ids JOIN ath.sales.neg n USING (id)")), "n",
          "a table Glue lists at minus one");
  const string tail = "the statement did not ship whole and no filter on this table travels";
  CheckEq(Joined(f.Lines()),
          string(WHOLE_READ) + "sales.\"order-items\" is read whole (Glue lists 2 rows): " + tail + ";" + WHOLE_READ +
              "sales.zero is read whole (Glue lists 0 rows): " + tail + ";" + WHOLE_READ +
              "sales.neg is read whole (Glue lists no row count): " + tail,
          "the name keeps its quotes, zero is printed as zero and a negative count is no count");
}

FED_TEST(WholeReadIsKeptByPlainEnableLogging) {
  AttachedWorkGroup f(true, {"SET enable_logging = true"});
  f.t.Query("CREATE TABLE local_ids (id BIGINT)");
  f.t.Query("INSERT INTO local_ids VALUES (2), (3)");
  CheckEq(Joined(f.t.Rows(string(LOCAL_JOIN) + " ORDER BY 1")), "bob;cy",
          "a local join under the engine's default level");
  CheckEq(Joined(WholeReadLines(f.t)), string(WHOLE_READ) + ORDERS_WHOLE,
          "the whole-read line is an INFO entry, so the default level keeps it");
  CheckEq(f.t.Scalar("SELECT log_level FROM duckdb_logs WHERE type = 'athena' AND message LIKE 'Athena scan: %'"),
          "INFO", "at INFO");
  Check(LogLines(f.t, "Athena query: table scan streamed").empty(), "while the DEBUG trace of the read is not kept");
}

FED_TEST(WholeReadCoversTheCsvRoute) {
  AttachedWorkGroup f(false);
  f.t.Query("CALL enable_logging('athena')");
  NoPushdown(f.t);
  const string read = "SELECT name FROM ath.sales.orders ORDER BY name";
  Check(Contains(Explained(f.t, read), ORDERS_WHOLE), "the CSV route's scan node carries the note");
  CheckEq(Joined(f.t.Rows(read)), "ann;bob;cy", "a filterless read on the CSV route");
  CheckEq(f.athena.LastQuery(), "SELECT \"name\" FROM sales.orders", "reads its column without a WHERE");
  CheckEq(Joined(WholeReadLines(f.t)), string(WHOLE_READ) + ORDERS_WHOLE, "and logs it once");
  CheckEq(Joined(f.t.Rows("SELECT name FROM ath.sales.orders WHERE id > 1 ORDER BY name")), "bob;cy",
          "a filtered read on the CSV route");
  Check(Contains(f.athena.LastQuery(), "WHERE (id > CAST(1 AS BIGINT))"), "travels: " + f.athena.LastQuery());
  CheckEq(std::to_string(WholeReadLines(f.t).size()), "1", "so the read is not whole and adds no line");
  Pushdown(f.t);
  CheckEq(Joined(f.t.Rows(read)), "ann;bob;cy", "the same read with pushdown on");
  CheckEq(std::to_string(WholeReadLines(f.t).size()), "1", "ships whole and adds no line");
}

FED_TEST(WholeReadFollowsTheStatementLifecycle) {
  WholeReadFixture f;
  f.t.Query(string("PREPARE whole AS ") + LOCAL_JOIN + " ORDER BY 1");
  Check(f.Lines().empty(), "PREPARE plans the read without taking it");
  CheckEq(Joined(f.t.Rows("EXECUTE whole")), "bob;cy", "EXECUTE");
  CheckEq(Joined(f.t.Rows("EXECUTE whole")), "bob;cy", "EXECUTE again");
  CheckEq(f.LineCount(), "2", "each EXECUTE takes one whole read and logs it once");
  Check(f.t.Rows(string("DESCRIBE ") + LOCAL_JOIN).size() == 1, "DESCRIBE binds");
  Check(!f.t.Rows(string("EXPLAIN ") + LOCAL_JOIN).empty(), "EXPLAIN plans");
  CheckEq(f.LineCount(), "2", "DESCRIBE and EXPLAIN take no read, so they log none");
  const string filtered = string(LOCAL_JOIN) + " WHERE o.id > 1 ORDER BY 1";
  CheckEq(Joined(f.t.Rows(filtered)), "bob;cy", "a filtered join");
  CheckEq(f.LineCount(), "2", "whose conjunct travels, so it logs none");
  f.t.Query("SET athena_enable_filter_pushdown = false");
  const string blocked =
      "sales.orders is read whole (Glue lists 3 rows): the statement did not ship whole and no filter can travel while "
      "athena_enable_filter_pushdown = false";
  Check(Contains(Explained(f.t, filtered), blocked), "with filter pushdown off the plan node names the setting");
  CheckEq(Joined(f.t.Rows(filtered)), "bob;cy", "the same join with filter pushdown off");
  CheckEq(f.LineCount(), "3", "reads the table whole, and the line follows the SET");
  CheckEq(Joined(f.Lines()).substr(Joined(f.Lines()).rfind(WHOLE_READ)), string(WHOLE_READ) + blocked,
          "with the setting as the reason");
  f.t.Query("RESET athena_enable_filter_pushdown");
  CheckEq(Joined(f.t.Rows(filtered)), "bob;cy", "and after the RESET");
  CheckEq(f.LineCount(), "3", "the conjunct travels again");
}

FED_TEST(WholeReadLogsEachCopyOfAPlan) {
  WholeReadFixture f;
  NoPushdown(f.t);
  CheckEq(
      Joined(f.t.Rows("WITH r AS NOT MATERIALIZED (SELECT ts FROM ath.sales.stamped) SELECT (SELECT count(*) FROM r), "
                      "(SELECT min(ts) FROM r)")),
      "2|2026-05-01 10:00:00", "a CTE over a table whose schema was queried, read twice");
  const string copied =
      "sales.stamped is read whole (Glue lists no row count): the statement did not ship whole and this copy of the "
      "plan takes no projection or filter";
  CheckEq(Joined(f.Lines()), string(WHOLE_READ) + copied + ";" + WHOLE_READ + copied,
          "each copy of the plan logs its own whole read");
  CheckEq(std::to_string(Occurrences(
              Explained(f.t,
                        "WITH r AS NOT MATERIALIZED (SELECT ts FROM ath.sales.stamped) SELECT (SELECT count(*) "
                        "FROM r), (SELECT min(ts) FROM r)"),
              copied)),
          "2", "and both scan nodes carry the note in the plan");
}

FED_TEST(WholeReadLogsEachCopyOfACsvPlan) {
  AttachedWorkGroup f(false);
  NoPushdown(f.t);
  f.t.Query("CALL enable_logging('athena')");
  const string sql =
      "WITH r AS NOT MATERIALIZED (SELECT name FROM ath.sales.orders WHERE id > 1) "
      "SELECT (SELECT count(*) FROM r), (SELECT min(name) FROM r)";
  const string copied =
      "sales.orders is read whole (Glue lists 3 rows): the statement did not ship whole and this copy of the plan "
      "takes no filter";
  CheckEq(Joined(f.t.Rows(sql)), "2|bob", "the copied scans retain their local filters");
  CheckEq(Joined(WholeReadLines(f.t)), string(WHOLE_READ) + copied + ";" + WHOLE_READ + copied,
          "each copied file scan names the lost filter planning");
  vector<string> queries;
  for (const auto &submission : f.athena.Submissions()) {
    queries.push_back(submission.query);
  }
  std::sort(queries.begin(), queries.end());
  CheckEq(Joined(queries), "SELECT id FROM sales.orders;SELECT id, \"name\" FROM sales.orders",
          "both copies still project their columns");
  CheckEq(std::to_string(Occurrences(Explained(f.t, sql), copied)), "2",
          "both copied scan nodes name the filter limitation");
}

FED_TEST(WholeReadLogsAReadWhoseOnlyConjunctExceedsTheStatementLimit) {
  WholeReadFixture f;
  NoPushdown(f.t);
  duckdb::vector<string> numbers;
  for (idx_t i = 1; i <= 15000; i++) {
    numbers.push_back(std::to_string(i));
  }
  const string sql =
      "SELECT name FROM ath.sales.orders WHERE id IN (" + StringUtil::Join(numbers, ", ") + ") ORDER BY name";
  const string oversize =
      "sales.orders is read whole (Glue lists 3 rows): the statement did not ship whole and " + string(OVERSIZE);
  Check(Contains(Explained(f.t, sql), oversize), "the plan node already shows the conjunct dropped at the size limit");
  Check(!LogLines(f.t, "Athena query: pushdown declined on a table read by the statement size limit").empty(),
        "the drop is logged when the plan is made");
  Check(f.Lines().empty(), "EXPLAIN takes no read");
  CheckEq(Joined(f.t.Rows(sql)), "ann;bob;cy", "a long IN list answers");
  CheckEq(f.athena.LastQuery(), "SELECT id, \"name\" FROM sales.orders", "its conjunct is dropped at the size limit");
  CheckEq(Joined(f.Lines()), string(WHOLE_READ) + oversize, "and the whole read it leads to is logged");
}

FED_TEST(WholeReadNamesAVersionedTableWithoutItsClause) {
  WholeReadFixture f;
  f.athena.store_query_rewrite = [](const string &query) {
    return StringUtil::Replace(query, " AT (VERSION => 5)", "");
  };
  const string sql = "SELECT o.name FROM local_ids JOIN ath.sales.orders o AT (VERSION => 5) USING (id) ORDER BY 1";
  Check(Contains(Explained(f.t, sql), ORDERS_WHOLE + string("\"")),
        "the plan node names the table and ends there, without the version clause");
  CheckEq(Joined(f.t.Rows(sql)), "bob;cy", "the versioned read answers");
  CheckEq(f.athena.LastQuery(), "SELECT id, \"name\" FROM sales.orders AT (VERSION => 5)",
          "the statement sent keeps the clause");
  CheckEq(Joined(f.Lines()), string(WHOLE_READ) + ORDERS_WHOLE, "while the line names the table alone");
}

FED_TEST(WholeReadNamesTheFilterSettingOnTheCsvRoute) {
  AttachedWorkGroup f(false, {"SET athena_enable_filter_pushdown = false"});
  f.t.Query("CALL enable_logging('athena')");
  NoPushdown(f.t);
  const string read = "SELECT name FROM ath.sales.orders WHERE id > 1 ORDER BY name";
  const string blocked =
      "sales.orders is read whole (Glue lists 3 rows): the statement did not ship whole and no filter can travel while "
      "athena_enable_filter_pushdown = false";
  Check(Contains(Explained(f.t, read), blocked), "with filter pushdown off the CSV scan node names the setting");
  CheckEq(Joined(f.t.Rows(read)), "bob;cy", "the read answers");
  CheckEq(f.athena.LastQuery(), "SELECT id, \"name\" FROM sales.orders", "with its columns and no WHERE");
  CheckEq(Joined(WholeReadLines(f.t)), string(WHOLE_READ) + blocked, "and the line names the setting as the reason");
}

FED_TEST(WholeReadNamesAVersionedTableWithoutItsClauseOnTheCsvRoute) {
  AttachedWorkGroup f(false);
  f.t.Query("CALL enable_logging('athena')");
  NoPushdown(f.t);
  f.athena.store_query_rewrite = [](const string &query) {
    return StringUtil::Replace(query, " AT (VERSION => 5)", "");
  };
  const string sql = "SELECT name FROM ath.sales.orders AT (VERSION => 5) ORDER BY 1";
  Check(Contains(Explained(f.t, sql), string(ORDERS_WHOLE) + "\""),
        "the CSV scan node names the table without the version clause");
  CheckEq(Joined(f.t.Rows(sql)), "ann;bob;cy", "the versioned read answers");
  CheckEq(f.athena.LastQuery(), "SELECT \"name\" FROM sales.orders AT (VERSION => 5)",
          "the statement sent keeps the clause");
  CheckEq(Joined(WholeReadLines(f.t)), string(WHOLE_READ) + ORDERS_WHOLE, "and the line names the table alone");
}

FED_TEST(WholeReadHedgesWhenSomeFiltersAreDroppedAndTheRestMayNotFit) {
  WholeReadFixture f;
  NoPushdown(f.t);
  duckdb::vector<string> names;
  for (idx_t i = 0; i < 30000; i++) {
    names.push_back("'n" + std::to_string(i) + "'");
  }
  const string sql = "SELECT name FROM ath.sales.orders WHERE id IN (" +
                     SizedInList("SELECT * FROM sales.orders WHERE ", 2) + ") AND name IN (" +
                     StringUtil::Join(names, ", ") + ") ORDER BY 1";
  Check(Contains(Explained(f.t, sql),
                 "sales.orders may be read whole (Glue lists 3 rows): the statement did not ship whole and some of its "
                 "filters exceed the statement size limit and the rest may"),
        "one conjunct is dropped at plan time and the other fits the shortest head but not the widest");
  Check(!LogLines(f.t, "Athena query: pushdown declined on a table read by the statement size limit").empty(),
        "the drop is logged when the plan is made");
  Check(f.t.Rows(sql).empty(), "the read answers, matching no row");
  CheckEq(f.athena.LastQuery(), "SELECT id, \"name\" FROM sales.orders", "neither conjunct fits the projected head");
  CheckEq(Joined(f.Lines()),
          string(WHOLE_READ) + "sales.orders is read whole (Glue lists 3 rows): the statement did not ship whole and " +
              OVERSIZE,
          "so the read is whole and the line says why");
}

FED_TEST(WholeReadLogsASizeLimitDropOncePerPlanning) {
  WholeReadFixture f;
  duckdb::vector<string> numbers;
  for (idx_t i = 1; i <= 15000; i++) {
    numbers.push_back(std::to_string(i));
  }
  const string sql =
      "SELECT o.name FROM local_ids l JOIN ath.sales.orders o ON l.id = o.id WHERE (l.id > o.id OR l.id < "
      "100) AND o.id IN (" +
      StringUtil::Join(numbers, ", ") + ") ORDER BY 1";
  const string dropped = "Athena query: pushdown declined on a table read by the statement size limit";
  Check(!f.t.Rows("EXPLAIN " + sql).empty(), "a plan whose remaining filter spans both tables");
  CheckEq(std::to_string(LogLines(f.t, dropped).size()), "1",
          "the dropped conjunct is logged once when the plan is made");
  CheckEq(Joined(f.t.Rows(sql)), "bob;cy", "the join answers");
  CheckEq(std::to_string(LogLines(f.t, dropped).size()), "2", "and the read's own planning logs it once more");
  CheckEq(f.athena.LastQuery(), "SELECT id, \"name\" FROM sales.orders", "the read is whole");
  CheckEq(f.LineCount(), "1", "and logged once");
}

FED_TEST(WholeReadLogsAnUndeclaredTableReadWhole) {
  AttachedWorkGroup f(true, {}, "athena://us-east-1", "", [](MockAthena &athena) {
    athena.AddTable("sales", Table("shell", {}),
                    "SELECT * FROM (VALUES (2::BIGINT, 'two'), (3::BIGINT, 'three')) v(id, label)");
  });
  f.t.Query("CREATE TABLE local_ids (id BIGINT)");
  f.t.Query("INSERT INTO local_ids VALUES (2), (3)");
  f.t.Query("CALL enable_logging('athena')");
  const string sql = "SELECT s.label FROM local_ids JOIN ath.sales.shell s USING (id) ORDER BY 1";
  const string note =
      "sales.shell is read whole (Glue lists no row count): the statement did not ship whole and no filter on this "
      "table travels";
  Check(Contains(Explained(f.t, sql), note),
        "a table Glue lists without columns takes the engine's columns at bind, and its plan node carries the note");
  Check(Contains(SubmittedQueries(f.athena), "LIMIT 0"), "the bind learned the columns from a metadata query");
  Check(f.athena.Submissions().size() == 1 && f.athena.MetadataQueryCount() == 1 && f.athena.StreamGets().size() == 1,
        "and streamed nothing but that zero-row query: " + SubmittedQueries(f.athena));
  CheckEq(
      f.t.Scalar("SELECT count(*) FROM duckdb_logs WHERE type = 'athena' AND message LIKE 'Athena query: table scan "
                 "streamed% SQL bytes' AND message NOT LIKE '%SELECT%'"),
      "1", "the stream log reports the SQL size without its text");
  Check(WholeReadLines(f.t).empty(), "so nothing is logged yet");
  CheckEq(Joined(f.t.Rows(sql)), "three;two", "the join answers");
  CheckEq(Joined(WholeReadLines(f.t)), string(WHOLE_READ) + note, "and the read is logged once, after it ran");
}

FED_TEST(WholeReadLogsEachExecuteOnTheCsvRoute) {
  AttachedWorkGroup f(false);
  f.t.Query("CALL enable_logging('athena')");
  NoPushdown(f.t);
  f.t.Query("PREPARE whole AS SELECT name FROM ath.sales.orders ORDER BY 1");
  Check(WholeReadLines(f.t).empty(), "PREPARE plans the CSV read without taking it");
  CheckEq(Joined(f.t.Rows("EXECUTE whole")), "ann;bob;cy", "EXECUTE");
  CheckEq(Joined(f.t.Rows("EXECUTE whole")), "ann;bob;cy", "EXECUTE again");
  CheckEq(Joined(WholeReadLines(f.t)), string(WHOLE_READ) + ORDERS_WHOLE + ";" + WHOLE_READ + ORDERS_WHOLE,
          "each EXECUTE takes one whole read and logs the note built when it was planned");
}
