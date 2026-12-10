// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <algorithm>

#include "duckdb/parser/parsed_data/copy_info.hpp"
#include "duckdb/parser/query_node/copy_query_node.hpp"
#include "test_source.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

struct Standard {
  FedTestDB t;
  TestWorld world;
  explicit Standard(const std::function<void(TestWorld &)> &tweak = nullptr) {
    world.Install(t);
    StandardWorld(world);
    if (tweak) {
      tweak(world);
    }
    AttachTest(t);
  }
  duckdb::vector<SentFragment> Run(const string &sql) {
    const auto before = world.Fragments().size();
    t.Query(sql);
    auto all = world.Fragments();
    return duckdb::vector<SentFragment>(all.begin() + static_cast<std::ptrdiff_t>(before), all.end());
  }
  SentFragment One(const string &sql) {
    auto sent = Run(sql);
    Check(sent.size() == 1, "one fragment for: " + sql + " (got " + std::to_string(sent.size()) + ")");
    return sent.empty() ? SentFragment() : sent.back();
  }
};

string Estimate(const SentFragment &fragment) {
  return fragment.estimated_rows.IsValid() ? std::to_string(fragment.estimated_rows.GetIndex()) : "unset";
}

const char FILTERED_D[] = "SELECT id, name FROM d.t WHERE id > 1 ORDER BY id";
const char SHIPPED_FILTER[] = "SELECT id, \"name\" FROM main.t WHERE (id > 1) ORDER BY id";

struct AttachedWithoutPushdown : Standard {
  size_t fragments = 0;
  size_t shipped = 0;

  AttachedWithoutPushdown() {
    t.Query("SET athena_enable_remote_pushdown = false");
    AttachTest(t, "d");
    t.Query("CALL enable_logging('athena')");
    fragments = world.Fragments().size();
    shipped = world.Shipped().size();
  }
};

struct TimetzWorld {
  FedTestDB t;
  TestWorld world;

  TimetzWorld() {
    world.Install(t);
    world.Remote("CREATE TABLE tz (k INTEGER, ts TIMETZ, amt INTEGER)");
    world.Remote("INSERT INTO tz VALUES (1, '10:00:00+02', 5), (2, '11:00:00-01', 7)");
    world.discover = [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                        optional_ptr<ClientContext>) {
      AddTable(catalog, state, TableSpec{"", "tz", "k INTEGER, ts TIMETZ, amt INTEGER", optional_idx(2)});
    };
    AttachTest(t);
  }
};

struct RecoverableBesidePlain {
  FedTestDB t;
  TestWorld world;

  explicit RecoverableBesidePlain(const char *declared_type) {
    t.Query("CREATE TYPE zoned_clock AS TIMETZ");
    world.Install(t);
    world.Remote("CREATE TABLE tz (ts TIMETZ)");
    world.Remote("INSERT INTO tz VALUES ('10:00:00+02')");
    world.Remote("CREATE TABLE plain (k INTEGER, v VARCHAR)");
    world.Remote("INSERT INTO plain VALUES (1, 'one')");
    world.discover = [declared_type](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                                     optional_ptr<ClientContext>) {
      AddTable(catalog, state, TableSpec{"", "tz", string("ts ") + declared_type});
      AddTable(catalog, state, TableSpec{"", "plain", "k INTEGER, v VARCHAR"});
    };
    AttachTest(t);
  }
};

void DeclareForeign(TestWorld &world) {
  auto previous = world.discover;
  world.discover = [previous](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                              optional_ptr<ClientContext> context) {
    previous(catalog, state, context);
    FederationCatalog::SourceDeclarations declarations;
    declarations.dialect = FederationDialect::FOREIGN;
    declarations.dialect_name = "postgres";
    catalog.DeclareSource(declarations);
  };
}

void AthenaKind(TestWorld &world) {
  world.kind = "athena";
  world.catalog_type = "athena";
}

}

FED_TEST(PushdownFilterAndProjectionReachTheSource) {
  Standard s;
  auto rows = s.t.Rows("SELECT id, name FROM c.t WHERE id > 1 ORDER BY id");
  Check(rows.size() == 2 && rows[0] == "2|b" && rows[1] == "3|c", "rows come back from the source");
  CheckEq(s.world.LastFragmentSql(), "SELECT id, \"name\" FROM main.t WHERE (id > 1) ORDER BY id",
          "the whole statement is the fragment, catalog prefix stripped");
  auto fragment = s.One("SELECT * FROM c.sales.orders WHERE amount > 5");
  CheckEq(fragment.sql, "SELECT * FROM sales.orders WHERE (amount > 5)", "a declared namespace qualifies the table");
  CheckEq(Estimate(fragment), "2", "a filtered scan is estimated at its table's size");
  Check(fragment.transaction_id.empty(), "no transaction id in autocommit");
  Check(fragment.declared.empty(), "no recoverable declared types");
}

FED_TEST(PushdownCardinalityEstimates) {
  Standard s;
  CheckEq(Estimate(s.One("SELECT * FROM c.t")), "3", "a whole table");
  CheckEq(Estimate(s.One("SELECT * FROM c.t LIMIT 1")), "1", "LIMIT clamps");
  CheckEq(Estimate(s.One("SELECT * FROM c.t LIMIT 10")), "3", "a LIMIT above the size does not raise it");
  CheckEq(Estimate(s.One("SELECT * FROM c.t LIMIT 1 OFFSET 1")), "1", "LIMIT with OFFSET");
  CheckEq(Estimate(s.One("SELECT max(id) FROM c.t")), "1", "an ungrouped aggregate is one row");
  CheckEq(Estimate(s.One("SELECT max(id) FROM c.t LIMIT 0")), "1", "an ungrouped aggregate ignores its LIMIT");
  CheckEq(Estimate(s.One("SELECT abs(id) + 1 FROM c.t")), "3", "a scalar function is not an aggregate");
  CheckEq(Estimate(s.One("SELECT name, count(*) FROM c.t GROUP BY name")), "3", "grouped: input size");
  CheckEq(Estimate(s.One("SELECT * FROM c.t JOIN c.sales.orders ON id = oid")), "3", "a join: the larger side");
  CheckEq(Estimate(s.One("SELECT id FROM c.t UNION ALL SELECT oid FROM c.sales.orders")), "5", "UNION: the sum");
  CheckEq(Estimate(s.One("SELECT id FROM c.t UNION ALL SELECT oid FROM c.sales.orders LIMIT 2")), "2",
          "a set operation, then LIMIT");
  CheckEq(Estimate(s.One("SELECT id FROM c.t INTERSECT SELECT oid FROM c.sales.orders")), "2",
          "INTERSECT: the smaller");
  CheckEq(Estimate(s.One("SELECT id FROM c.t EXCEPT SELECT oid FROM c.sales.orders")), "3", "EXCEPT: the left");
  CheckEq(Estimate(s.One("SELECT * FROM (SELECT * FROM c.t) s LIMIT 2")), "2", "a subquery, then LIMIT");
  CheckEq(Estimate(s.One("SELECT * FROM c.v")), "unset", "a view declares no row count");
  CheckEq(Estimate(s.One("SELECT * FROM c.t JOIN c.v USING (id)")), "unset", "a join with an unknown side is unknown");
  CheckEq(Estimate(s.One("SELECT id FROM c.t UNION ALL SELECT id FROM c.v")), "unset",
          "a set operation with an unknown side is unknown");
  CheckEq(Estimate(s.One("WITH x AS (SELECT * FROM c.t) SELECT * FROM x")), "unset", "a CTE is unsized");
}

FED_TEST(PushdownCountStarIsPortable) {
  Standard s;
  CheckEq(s.t.Scalar("SELECT count(*) FROM c.t"), "3", "count(*) answers");
  CheckEq(s.world.LastFragmentSql(), "SELECT count(*) AS \"count_star()\" FROM main.t",
          "count_star() is spelled count(*) and keeps its label");
  CheckEq(s.One("SELECT count(*) AS n FROM c.t").sql, "SELECT count(*) AS n FROM main.t", "an alias is kept");
  auto having = s.One("SELECT name, count(*) FROM c.t GROUP BY name HAVING count(*) > 0 ORDER BY count(*)").sql;
  CheckEq(having,
          "SELECT \"name\", count(*) AS \"count_star()\" FROM main.t GROUP BY \"name\" HAVING (count(*) > 0) ORDER BY "
          "count(*)",
          "HAVING and ORDER BY are rewritten too");
  auto nested = s.One("SELECT count(*) + 1 FROM c.t").sql;
  Check(Contains(nested, "(count(*) + 1)"), "a count inside arithmetic is rewritten: " + nested);
  auto subquery = s.One("SELECT id FROM c.t WHERE id = (SELECT count(*) FROM c.sales.orders)").sql;
  CheckEq(subquery, "SELECT id FROM main.t WHERE (id = (SELECT count(*) AS \"count_star()\" FROM sales.orders))",
          "a scalar subquery is rewritten");
  auto from_subquery = s.One("SELECT n FROM (SELECT count(*) AS n FROM c.t) x").sql;
  Check(Contains(from_subquery, "count(*) AS n") && !Contains(from_subquery, "count_star"),
        "a FROM subquery is rewritten: " + from_subquery);
  auto join = s.One("SELECT count(*) FROM c.t JOIN c.sales.orders ON id = oid").sql;
  Check(Contains(join, "count(*)") && Contains(join, "JOIN"), "a join query is rewritten: " + join);
  auto setop = s.One("SELECT count(*) FROM c.t UNION ALL SELECT count(*) FROM c.sales.orders").sql;
  Check(!Contains(setop, "count_star() ") && Contains(setop, "count(*)"), "both sides rewritten: " + setop);
  auto filtered = s.One("SELECT count(*) FILTER (WHERE id > 1) FROM c.t").sql;
  Check(Contains(filtered, "count(*) FILTER"), "a FILTER clause survives: " + filtered);
  auto qualify = s.One("SELECT id FROM c.t QUALIFY count(*) OVER () > 0").sql;
  Check(Contains(qualify, "QUALIFY"), "a QUALIFY clause is walked: " + qualify);
}

FED_TEST(PushdownLocalTableFunctionStaysLocal) {
  Standard s;
  s.t.Query("CALL enable_logging('athena')");
  auto rows = s.t.Rows("SELECT count(*) FROM c.t, range(2) r");
  Check(rows.size() == 1 && rows[0] == "6", "the cross product is computed locally");
  auto lines = LogLines(s.t, "Athena query: pushdown declined");
  Check(lines.size() == 1 && Contains(lines[0], "Athena query: pushdown declined on c"),
        "one decline line names the catalog: " + Joined(lines));
  for (auto &fragment : s.world.Fragments()) {
    Check(!Contains(fragment.sql, "range"), "no fragment names the local generator: " + fragment.sql);
  }
  CheckEq(s.t.Scalar("SELECT count(*) FROM c.t JOIN (SELECT * FROM range(3)) r(x) ON x = id"), "2",
          "a generator inside a FROM subquery stays local too");
  CheckEq(s.t.Scalar("SELECT count(*) FROM (SELECT * FROM range(3)) r(x) JOIN c.t ON x = id"), "2",
          "on either side of the join");
  for (auto &fragment : s.world.Fragments()) {
    Check(!Contains(fragment.sql, "range"), "still no generator in any fragment: " + fragment.sql);
  }
}

FED_TEST(PushdownRecursiveCteStaysLocal) {
  Standard s;
  s.t.Query("CALL enable_logging('athena')");
  CheckEq(s.t.Scalar("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) "
                     "SELECT count(*) FROM r JOIN c.t ON n = id"),
          "3", "a recursive CTE runs locally");
  auto lines = LogLines(s.t, "Athena query: pushdown declined");
  Check(lines.size() == 1 && Contains(lines[0], "Athena query: pushdown declined on c"),
        "one decline line names the catalog: " + Joined(lines));
  for (auto &fragment : s.world.Fragments()) {
    Check(!Contains(fragment.sql, "RECURSIVE"), "no recursive CTE is shipped: " + fragment.sql);
  }
}

FED_TEST(PushdownParameterStaysLocal) {
  Standard s;
  s.t.Query("CALL enable_logging('athena')");
  auto prepared = s.t.con.Prepare("SELECT name FROM c.t WHERE id = $1");
  Check(!prepared->HasError(), "prepare succeeds: " + (prepared->HasError() ? prepared->GetError() : string()));
  duckdb::vector<Value> params{Value::INTEGER(2)};
  auto result = prepared->Execute(params);
  result->Fetch();
  Check(!result->HasError(), "execute succeeds: " + (result->HasError() ? result->GetError() : string()));
  for (auto &fragment : s.world.Fragments()) {
    Check(!Contains(fragment.sql, "$1"), "a parameter never reaches the source: " + fragment.sql);
  }
  for (auto &sql : s.world.StreamSql()) {
    Check(!Contains(sql, "$1"), "nor a streamed read: " + sql);
  }
  Check(AnyContains(LogLines(s.t, "Athena query: pushdown declined"), "Athena query: pushdown declined on c"),
        "the parameter decline is logged");
}

FED_TEST(PushdownSourceRefusingAnExpressionKeepsItLocal) {
  Standard s([](TestWorld &world) {
    world.expression_refusal = RefusesWhenPrinted<ParsedExpression>("'b'", "the literal 'b'");
  });
  s.t.Query("CALL enable_logging('athena')");
  auto rows = s.t.Rows("SELECT id FROM c.t WHERE name = 'b' AND id > 0");
  Check(rows.size() == 1 && rows[0] == "2", "the refused conjunct is applied locally");
  Check(AnyContains(LogLines(s.t, "Athena query: pushdown declined"), "Athena query: pushdown declined on c"),
        "the expression gate logs the source's refusal");
  for (auto &fragment : s.world.Fragments()) {
    Check(!Contains(fragment.sql, "'b'"), "the refused conjunct is not shipped: " + fragment.sql);
  }
  for (auto &sql : s.world.StreamSql()) {
    Check(!Contains(sql, "'b'"), "nor in a streamed read: " + sql);
  }
}

FED_TEST(PushdownSourceRefusingTheRewrittenFragmentIsABug) {
  Standard s([](TestWorld &world) {
    world.fragment_refusal = RefusesWhenPrinted<QueryNode>("count(*)", "the count(*) spelling");
  });
  auto error = s.t.QueryError("SELECT count(*) FROM c.t");
  Check(Contains(error, "produced a fragment its dialect duckdb does not take"),
        "the post-rewrite refusal names the bug: " + error);
  Check(Contains(error, "dialect duckdb does not take: the count(*) spelling"),
        "and the dialect and the construct: " + error);
}

FED_TEST(PushdownDeclinedJoinShipsEachTableAlone) {
  Standard s([](TestWorld &world) { world.fragment_refusal = RefusesWhenPrinted<QueryNode>("JOIN", "a join"); });
  s.t.Query("CALL enable_logging('athena')");
  CheckEq(s.t.Scalar("SELECT count(*) FROM c.t JOIN c.sales.orders ON id = oid"), "2", "join answers");
  auto lines = LogLines(s.t, "Athena query: pushdown declined");
  Check(lines.size() == 1 && Contains(lines[0], "Athena query: pushdown declined on c"),
        "one decline line names the catalog: " + Joined(lines));
  for (auto &fragment : s.world.Fragments()) {
    Check(!Contains(fragment.sql, "JOIN"), "a declined join ships no join: " + fragment.sql);
  }
  s.world.fragment_refusal = nullptr;
  CheckEq(s.t.Scalar("SELECT count(*) FROM c.t JOIN c.sales.orders ON id = oid"), "2",
          "the join answers once accepted");
  Check(Contains(s.world.LastFragmentSql(), "JOIN"), "and the whole statement ships again");
}

FED_TEST(PushdownDeclinedPreparedStatementRebindsOnceAccepted) {
  Standard s([](TestWorld &world) { world.fragment_refusal = RefusesWhenPrinted<QueryNode>("JOIN", "a join"); });
  s.t.Query("PREPARE joined AS SELECT count(*) FROM c.t JOIN c.sales.orders ON id = oid");
  Check(s.world.Fragments().empty() && s.world.StreamSql().size() == 2,
        "PREPARE ships no fragment while the join is refused; its bind opens the two fallback scans: " +
            std::to_string(s.world.StreamSql().size()));
  CheckEq(s.t.Scalar("EXECUTE joined"), "2", "an EXECUTE of the declined statement answers");
  Check(s.world.Fragments().empty() && s.world.StreamSql().size() == 4,
        "the EXECUTE ships no fragment and reads both tables by fallback scan again: " +
            std::to_string(s.world.StreamSql().size()));
  s.world.fragment_refusal = nullptr;
  CheckEq(s.t.Scalar("EXECUTE joined"), "2", "the same handle answers once accepted");
  Check(Contains(s.world.LastFragmentSql(), "JOIN"),
        "and its rebind ships the whole statement: " + s.world.LastFragmentSql());
}

FED_TEST(PushdownDeclineIsLogged) {
  Standard s([](TestWorld &world) { world.fragment_refusal = RefusesWhenPrinted<QueryNode>("SAMPLE", "TABLESAMPLE"); });
  s.t.Query("CALL enable_logging('athena')");
  CheckEq(s.t.Scalar("SELECT count(*) FROM c.t TABLESAMPLE 100%"), "3", "the sampled statement answers locally");
  auto lines = LogLines(s.t, "Athena query: pushdown declined");
  Check(lines.size() == 1 && Contains(lines[0], "Athena query: pushdown declined on c") && !Contains(lines[0], "c.t"),
        "one decline line names the catalog without the refused node: " + Joined(lines));
  for (auto &fragment : s.world.Fragments()) {
    Check(!Contains(fragment.sql, "SAMPLE"), "the declined statement was not shipped: " + fragment.sql);
  }
  CheckEq(s.t.Scalar("SELECT count(*) FROM c.t"), "3", "a pushed statement answers");
  CheckEq(std::to_string(LogLines(s.t, "Athena query: pushdown declined").size()), "1", "and leaves no decline line");
}

FED_TEST(PushdownSettingIsReadWhenTheCatalogIsAttached) {
  Standard s;
  s.t.Query("CALL enable_logging('athena')");
  s.t.Query("SET athena_enable_remote_pushdown = false");
  CheckEq(s.One("SELECT id, name FROM c.t WHERE id > 1 ORDER BY id").sql, SHIPPED_FILTER,
          "a catalog attached before the SET still ships the statement whole");
  AttachTest(s.t, "d");
  const auto fragments = s.world.Fragments().size();
  const auto reads = s.world.StreamSql().size();
  CheckEq(Joined(s.t.Rows(FILTERED_D)), "2|b;3|c", "a catalog attached under false answers");
  Check(s.world.Fragments().size() == fragments, "and ships no fragment");
  Check(s.world.StreamSql().size() == reads + 1 && s.world.StreamSql().back() == "SELECT * FROM main.t",
        "the table is read through the scan path: " + Joined(s.world.StreamSql()));
  auto lines = LogLines(s.t, "Athena query: pushdown declined");
  Check(lines.size() == 1 && Contains(lines[0], "Athena query: pushdown declined on d") && !Contains(lines[0], "d.t"),
        "one decline line names the catalog without statement content: " + Joined(lines));
  CheckEq(s.t.Scalar("SELECT count(*) FROM d.t JOIN d.sales.orders ON id = oid"), "2",
          "a join inside the catalog answers");
  Check(s.world.Fragments().size() == fragments && s.world.StreamSql().size() == reads + 3,
        "through one scan per table and no fragment: " + Joined(s.world.StreamSql()));
  s.t.Query("SET athena_enable_remote_pushdown = true");
  CheckEq(Joined(s.t.Rows(FILTERED_D)), "2|b;3|c", "after a SET back to true the statement answers");
  Check(s.world.Fragments().size() == fragments, "and the catalog attached under false still ships nothing");
  CheckEq(s.One("SELECT id, name FROM c.t WHERE id > 1 ORDER BY id").sql, SHIPPED_FILTER,
          "while the catalog attached under true ships the statement");
}

FED_TEST(PushdownSettingIsReadAgainByEveryAttach) {
  AttachedWithoutPushdown s;
  s.t.Query("SET athena_enable_remote_pushdown = true");
  s.t.Query("DETACH d");
  AttachTest(s.t, "d");
  CheckEq(s.One(FILTERED_D).sql, SHIPPED_FILTER, "the next ATTACH reads the setting again");
  s.t.Query("SET athena_enable_remote_pushdown = false");
  s.t.Query("ATTACH IF NOT EXISTS 'fedtest://src' AS d (TYPE athena)");
  CheckEq(s.One(FILTERED_D).sql, SHIPPED_FILTER,
          "ATTACH IF NOT EXISTS on an attached name keeps the catalog and its value");
  s.t.Query("ATTACH OR REPLACE 'fedtest://src' AS d (TYPE athena)");
  const auto replaced = s.world.Fragments().size();
  CheckEq(Joined(s.t.Rows(FILTERED_D)), "2|b;3|c", "ATTACH OR REPLACE answers");
  Check(s.world.Fragments().size() == replaced, "and reads the setting again: the replaced catalog ships nothing");
  s.t.Query("CREATE TABLE loc (id INTEGER)");
  s.t.Query("INSERT INTO loc SELECT id FROM d.t");
  CheckEq(s.t.Scalar("SELECT count(*) FROM loc"), "3", "a local INSERT reading the catalog answers");
  Check(s.world.Fragments().size() == replaced, "without its SELECT being pushed on its own");
}

FED_TEST(PushdownSettingLeavesWritesAndDdlShipping) {
  AttachedWithoutPushdown s;
  const duckdb::vector<string> writes = {
      "INSERT INTO d.t VALUES (4, 'd')",
      "INSERT INTO d.t SELECT 5, 'e'",
      "UPDATE d.t AS dst SET name = 'z' WHERE id = 1",
      "DELETE FROM d.t WHERE id = 2",
      "MERGE INTO d.t AS dst USING d.t AS src ON dst.id = src.id WHEN MATCHED THEN UPDATE SET name = src.name",
      "UPDATE d.t AS dst SET name = 'y' FROM d.sales.orders AS o WHERE dst.id = o.oid",
      "DELETE FROM d.t AS dst USING d.sales.orders AS o WHERE dst.id = o.oid",
      "INSERT INTO d.t WITH x AS (SELECT 1 AS a) SELECT 5, 'e'",
      "CREATE VIEW d.sales.v AS SELECT * FROM d.t",
      "CREATE TABLE d.sales.y (i INTEGER)",
      "DROP TABLE d.sales.y"};
  for (auto &write : writes) {
    s.t.Query(write);
  }
  Check(s.world.Shipped().size() == s.shipped + writes.size(),
        "each write and DDL statement, which only runs on the source, is shipped: " +
            std::to_string(s.world.Shipped().size() - s.shipped));
  Check(s.world.Fragments().size() == s.fragments, "and nothing else was sent");
  Check(LogLines(s.t, "Athena query: pushdown declined").empty(), "the shipped statements leave no decline line");
}

FED_TEST(PushdownSettingRefusesWritesWhoseQueryReadsTheSource) {
  AttachedWithoutPushdown s;
  const duckdb::vector<string> refused = {"INSERT INTO d.t SELECT id + 10, name FROM d.t",
                                          "CREATE TABLE d.sales.n AS SELECT * FROM d.t",
                                          "DELETE FROM d.t WHERE id IN (SELECT oid FROM d.sales.orders)",
                                          "INSERT INTO d.t SELECT 6, 'f' UNION ALL SELECT 7, 'g'",
                                          "INSERT INTO d.t SELECT * FROM (SELECT 8, 'h') AS s",
                                          "INSERT INTO d.t VALUES (9, (SELECT max(name) FROM d.t))",
                                          "UPDATE d.t AS dst SET name = (SELECT max(name) FROM d.t) WHERE id = 1"};
  for (auto &write : refused) {
    const auto error = s.t.QueryError(write);
    Check(Contains(error, "cannot run on catalog \"d\""),
          write +
              " is refused: it holds a query that is neither a VALUES list nor a SELECT without FROM, so that "
              "query stays local: " +
              error);
  }
  auto lines = LogLines(s.t, "Athena query: pushdown declined");
  Check(lines.size() == refused.size() &&
            std::all_of(lines.begin(), lines.end(),
                        [](const string &line) { return Contains(line, "Athena query: pushdown declined on d: "); }),
        "each refused statement leaves one decline line naming the catalog: " + Joined(lines));
  Check(s.world.Shipped().size() == s.shipped && s.world.Fragments().size() == s.fragments, "and nothing was sent");
}

FED_TEST(PushdownSettingLeavesAReadOnlyCatalogItsOwnRefusal) {
  AttachedWithoutPushdown s;
  AttachTest(s.t, "ro", "src", ", READ_ONLY");
  const auto error = s.t.QueryError("INSERT INTO ro.t VALUES (4, 'd')");
  Check(Contains(error, "read-only mode"), "a read-only catalog attached under false keeps its own refusal: " + error);
}

FED_TEST(PushdownCopyNodeIsDeclined) {
  Standard s;
  s.t.Query("CALL enable_logging('athena')");
  s.t.InTransaction([&](ClientContext &context) {
    CopyQueryNode copy(make_uniq<CopyInfo>());
    Check(!GetFedCatalog(context, "c").SupportsPushdown(copy),
          "a COPY node, which the engine never hands the gate, is declined");
  });
  auto lines = LogLines(s.t, "Athena query: pushdown declined");
  Check(AnyContains(lines, "Athena query: pushdown declined on c"), "and named: " + Joined(lines));
}

FED_TEST(PushdownFragmentErrorIsReported) {
  Standard s([](TestWorld &world) { world.fragment_error = "fedtest: the source fell over"; });
  auto error = s.t.QueryError("SELECT * FROM c.t");
  Check(Contains(error, "fedtest: the source fell over"), "the source's error is the query's: " + error);
}

FED_TEST(PushdownFragmentGoesOutOnTheStream) {
  Standard s;
  CheckEq(s.t.Scalar("SELECT sum(amount) FROM c.sales.orders"), "12", "a streamed fragment answers");
  Check(AnyContains(s.world.StreamSql(), "sum(amount)"), "the fragment went out on the stream");
}

FED_TEST(PushdownForeignDialectGatesNonPortableSql) {
  Standard s(DeclareForeign);
  s.t.Query("CALL enable_logging('athena')");
  CheckEq(s.t.Scalar("SELECT count(*) FROM c.t WHERE id > 1"), "2", "a portable query answers");
  Check(AnyContains(
            [&] {
              std::vector<string> sql;
              for (auto &f : s.world.Fragments()) {
                sql.push_back(f.sql);
              }
              return sql;
            }(),
            "(id > 1)"),
        "a portable filter is shipped");
  const auto before = s.world.Fragments().size();
  auto rows = s.t.Rows("SELECT id FROM c.t WHERE list_contains([1, 3], id) ORDER BY id");
  Check(rows.size() == 2, "a DuckDB-only function still answers, locally");
  auto fragments = s.world.Fragments();
  for (idx_t i = before; i < fragments.size(); i++) {
    Check(!Contains(fragments[i].sql, "list_contains"), "the DuckDB-only call is not shipped: " + fragments[i].sql);
  }
  for (auto &sql : s.world.StreamSql()) {
    Check(!Contains(sql, "list_contains"), "nor streamed: " + sql);
  }
  auto lines = LogLines(s.t, "Athena query: pushdown declined");
  Check(AnyContains(lines, "Athena query: pushdown declined on c") && !AnyContains(lines, "list_value(1, 3)"),
        "the expression gate logs the decline without its expression: " + Joined(lines));
}

FED_TEST(PushdownForeignDialectDeclinesANonPortableShape) {
  Standard s(DeclareForeign);
  s.t.Query("CALL enable_logging('athena')");
  CheckEq(std::to_string(RowCount(s.t, "SELECT DISTINCT ON (id) name FROM c.t ORDER BY id")), "3",
          "a statement of portable expressions but a non-portable shape answers locally");
  auto lines = LogLines(s.t, "Athena query: pushdown declined");
  Check(lines.size() == 1 && Contains(lines[0], "Athena query: pushdown declined on c"),
        "one decline line names the catalog: " + Joined(lines));
}

FED_TEST(PushdownTextFormColumnsFollowAnAdmittedNamespace) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  world.Remote("CREATE TABLE tz (k INTEGER, ts TIMETZ)");
  world.discover = [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                      optional_ptr<ClientContext>) {
    AddTable(catalog, state, TableSpec{"", "tz", "k INTEGER, ts TIMETZ", optional_idx(0)});
  };
  AttachTest(t);
  world.Remote(
      "CREATE SCHEMA late; CREATE TABLE late.tz2 (k INTEGER, ts2 TIMETZ); INSERT INTO late.tz2 VALUES (1, "
      "'10:00:00+02')");
  ExtendDiscover(world, [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state) {
    AddTable(catalog, state, TableSpec{"late", "tz2", "k INTEGER, ts2 TIMETZ", optional_idx(1)});
  });
  CheckEq(t.Scalar("SELECT k FROM c.late.tz2"), "1",
          "a namespace discovered after ATTACH is admitted on first reference");
  t.InTransaction([&](ClientContext &context) {
    auto columns = GetFedCatalog(context, "c").TextFormColumns();
    Check(columns.count("ts") == 1 && columns.count("ts2") == 1,
          "the text-form columns of the admitted namespace join the ones recorded at ATTACH");
  });
}

FED_TEST(PushdownForeignDialectDeclinesStarReplaceTextForm) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  world.Remote("CREATE TABLE tz (k INTEGER, ts TIMETZ, amt INTEGER)");
  world.Remote("INSERT INTO tz VALUES (1, '10:00:00+02', 5), (2, '11:00:00-01', 7)");
  world.discover = [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                      optional_ptr<ClientContext>) {
    AddTable(catalog, state, TableSpec{"", "tz", "k INTEGER, ts TIMETZ, amt INTEGER", optional_idx(2)});
  };
  DeclareForeign(world);
  AttachTest(t);
  t.InTransaction([&](ClientContext &context) {
    auto columns = GetFedCatalog(context, "c").TextFormColumns();
    Check(columns.count("ts") == 1, "discovery recorded the TIMETZ column");
  });
  t.Query("CALL enable_logging('athena')");
  auto rows = t.Rows("SELECT ts, sum(amt) FROM c.tz GROUP BY ts ORDER BY 2");
  Check(rows.size() == 2, "the grouped query answers");
  Check(AnyContains(LogLines(t, "Athena query: pushdown declined"), "Athena query: pushdown declined on c"),
        "the text-form decline is logged");
  for (auto &fragment : world.Fragments()) {
    Check(!Contains(fragment.sql, "REPLACE"), "no `* REPLACE` goes to a foreign source: " + fragment.sql);
  }
  auto plain = t.Rows("SELECT k, amt FROM c.tz ORDER BY k");
  Check(plain.size() == 2, "a query not naming the TIMETZ column answers");
}

FED_TEST(PushdownTimetzIsAskedForAsText) {
  TimetzWorld w;
  CheckEq(w.t.Scalar("SELECT ts FROM c.tz WHERE k = 1"), "10:00:00+02", "the offset survives the round trip");
  auto sql = w.world.LastFragmentSql();
  Check(Contains(sql, "CAST(ts AS VARCHAR) AS ts") && Contains(sql, "__fed_text"),
        "an explicit projection asks for the text form: " + sql);
  Check(!Contains(sql, "REPLACE"), "the portable form, not `* REPLACE`: " + sql);
  auto star = w.t.Rows("SELECT * FROM c.tz ORDER BY k");
  Check(star.size() == 2 && Contains(star[1], "11:00:00-01"), "SELECT * reads the declared columns as text");
  sql = w.world.LastFragmentSql();
  Check(Contains(sql, "CAST(ts AS VARCHAR)"), "the star form names the table's declared columns: " + sql);
  auto grouped = w.t.Rows("SELECT ts, sum(amt) FROM c.tz GROUP BY ts ORDER BY 2");
  Check(grouped.size() == 2 && Contains(grouped[0], "10:00:00+02"), "grouped by a TIMETZ answers exactly");
  sql = w.world.LastFragmentSql();
  Check(Contains(sql, "REPLACE"), "a guessed output name keeps `* REPLACE`: " + sql);
  auto none = w.t.Rows("SELECT k FROM c.tz ORDER BY k");
  Check(none.size() == 2, "a query without the TIMETZ column answers");
  Check(!Contains(w.world.LastFragmentSql(), "__fed_text"), "and gets no wrapper: " + w.world.LastFragmentSql());
}

FED_TEST(PushdownTimetzStarVariantsAndCtesAnswer) {
  TimetzWorld w;
  auto aliased_twice = w.t.Rows("SELECT ts AS a, ts AS b FROM c.tz ORDER BY k");
  Check(aliased_twice.size() == 2, "aliasing the column away answers");
  const auto before_star = w.world.Fragments().size();
  auto star_variants = w.t.Rows("SELECT * EXCLUDE (amt) FROM c.tz ORDER BY k");
  Check(star_variants.size() == 2, "a star with EXCLUDE answers");
  Check(w.world.Fragments().size() == before_star + 1 && !AnyContains(w.world.Fragments().back().declared, "ts:"),
        "as one fragment that drops the text-form recovery when it cannot name the outputs");
  auto mixed = w.t.Rows("SELECT k, * FROM c.tz ORDER BY k");
  Check(mixed.size() == 2, "a star beside another item answers");
  auto setop = w.t.Rows("SELECT ts FROM c.tz UNION ALL SELECT ts FROM c.tz");
  Check(setop.size() == 4, "a set operation over the TIMETZ answers");
  const auto fragments = w.world.Fragments().size();
  auto cte = w.t.con.Query("WITH tz AS (SELECT 1 AS k) SELECT * FROM c.tz");
  Check(!cte->HasError(), "a CTE sharing the remote table's name runs");
  CheckEq(std::to_string(cte->RowCount()), "2", "the two-part reference means the table, not the CTE");
  Check(w.world.Fragments().size() == fragments,
        "and the statement is not shipped, since the stripped name would have meant the CTE at the source");
  auto aliased_cols = w.t.Rows("SELECT * FROM c.tz AS x(a, b, c)");
  Check(aliased_cols.size() == 2, "a column alias list over a star answers");
}

FED_TEST(PushdownRecoverableDeclaredTypesTravelWithTheFragment) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  world.Remote("CREATE TABLE h (k INTEGER, big HUGEINT, u UUID)");
  world.Remote("INSERT INTO h VALUES (1, 170141183460469231731687303715884105727, gen_random_uuid())");
  world.Remote("CREATE TABLE h2 (k BIGINT, big HUGEINT, y INTEGER)");
  world.Remote("CREATE TABLE h3 (y UUID, w INTEGER)");
  world.discover = [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                      optional_ptr<ClientContext>) {
    AddTable(catalog, state, TableSpec{"", "h", "k INTEGER, big HUGEINT, u UUID"});
    AddTable(catalog, state, TableSpec{"", "h2", "k BIGINT, big HUGEINT, y INTEGER"});
    AddTable(catalog, state, TableSpec{"", "h3", "y UUID, w nosuchtype_r"});
  };
  AttachTest(t);
  CheckEq(t.Scalar("SELECT big FROM c.h"), "170141183460469231731687303715884105727", "a HUGEINT round trips");
  auto fragments = world.Fragments();
  Check(!fragments.empty(), "a fragment was sent");
  if (!fragments.empty()) {
    auto &declared = fragments.back().declared;
    Check(AnyContains(declared, "big:HUGEINT"), "the HUGEINT travels as a declared type");
    Check(AnyContains(declared, "u:UUID"), "and the UUID");
    Check(!AnyContains(declared, "y:"), "a name declared with two types is dropped");
    Check(!AnyContains(declared, "k:"), "an ordinary type is not carried");
  }
  t.Query("SELECT big FROM c.h");
  auto again = world.Fragments();
  Check(again.size() == fragments.size() + 1 && again.back().declared.size() == fragments.back().declared.size(),
        "the uncached walk gives the same answer");
}

FED_TEST(PushdownContradictedRecoveriesArePruned) {
  for (const auto *declared_type : {"TIMETZ", "zoned_clock"}) {
    RecoverableBesidePlain w(declared_type);
    CheckEq(w.t.Scalar("SELECT v AS ts FROM c.plain"), "one",
            "an output aliased to another table's recoverable column keeps its planned type");
    auto fragments = w.world.Fragments();
    Check(!fragments.empty(), "the aliased query shipped a fragment");
    if (!fragments.empty()) {
      Check(!Contains(fragments.back().sql, "CAST"),
            "no text-form wrap for the planned VARCHAR: " + fragments.back().sql);
      Check(!AnyContains(fragments.back().declared, "ts:"),
            "the contradicted recovery is pruned from the fragment's declared types");
    }
    CheckEq(w.t.Scalar("SELECT ts FROM c.tz"), "10:00:00+02", "the recoverable column itself still answers");
    fragments = w.world.Fragments();
    if (!fragments.empty()) {
      Check(Contains(fragments.back().sql, "CAST(ts AS VARCHAR)"),
            "a planned type matching the recovery keeps the text form: " + fragments.back().sql);
      Check(AnyContains(fragments.back().declared, "ts:"), "and keeps the declared recovery");
    }
  }
}

FED_TEST(PushdownCollidingRecoveryNamesKeepEachPlannedType) {
  for (const auto *declared_type : {"TIMETZ", "zoned_clock"}) {
    RecoverableBesidePlain w(declared_type);
    for (const auto *projection : {"ts, v AS ts", "ts AS plain__ts, v AS ts", "ts, v AS plain__ts"}) {
      auto result = w.t.Query(string("SELECT ") + projection + " FROM c.tz CROSS JOIN c.plain");
      Check(result->GetTypes()[0] == LogicalType::TIME_TZ && result->GetTypes()[1] == LogicalType::VARCHAR,
            "colliding recovery names preserve each planned type");
      CheckEq(ValueAt(*result, 0, 0).ToString(), "10:00:00+02", "the time zone survives an alias collision");
      CheckEq(ValueAt(*result, 1, 0).ToString(), "one", "the colliding string keeps its value");
    }
    for (const auto *projection : {"v AS ts, ts", "v AS ts, ts AS plain__ts", "v AS plain__ts, ts"}) {
      auto result = w.t.Query(string("SELECT ") + projection + " FROM c.tz CROSS JOIN c.plain");
      Check(result->GetTypes()[0] == LogicalType::VARCHAR && result->GetTypes()[1] == LogicalType::TIME_TZ,
            "reversed alias collisions preserve each planned type");
      CheckEq(ValueAt(*result, 0, 0).ToString(), "one", "the first colliding output remains a string");
      CheckEq(ValueAt(*result, 1, 0).ToString(), "10:00:00+02", "the second output keeps its time zone");
    }
  }
}

FED_TEST(PushdownDeclaredTypeMemoIsUsed) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  world.Remote("CREATE TABLE h (k INTEGER, big HUGEINT)");
  world.Remote("INSERT INTO h VALUES (1, 5)");
  world.discover = [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                      optional_ptr<ClientContext>) {
    AddTable(catalog, state, TableSpec{"", "h", "k INTEGER, big HUGEINT"});
  };
  AttachTest(t);
  CheckEq(t.Scalar("SELECT big FROM c.h"), "5", "first query");
  CheckEq(t.Scalar("SELECT big + 1 FROM c.h"), "6", "second query uses the memo filled by the first");
  auto fragments = world.Fragments();
  Check(fragments.size() == 2 && AnyContains(fragments[1].declared, "big:HUGEINT"), "the memo carries HUGEINT");
}

FED_TEST(PushdownSourceThatDoesNotRecoverSendsNoDeclaredTypes) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  world.recovers_declared_types = false;
  world.Remote("CREATE TABLE h (k INTEGER, big HUGEINT)");
  world.Remote("INSERT INTO h VALUES (1, 5)");
  world.discover = [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                      optional_ptr<ClientContext>) {
    AddTable(catalog, state, TableSpec{"", "h", "k INTEGER, big HUGEINT"});
  };
  AttachTest(t);
  t.Query("SELECT big FROM c.h");
  auto fragments = world.Fragments();
  Check(!fragments.empty() && fragments.back().declared.empty(), "no declared types for this source");
}

namespace {

struct DeclaredTypesWorld {
  FedTestDB t;
  TestWorld world;
  bool uuid_too = false;
  DeclaredTypesWorld() {
    world.Install(t);
    world.Remote("CREATE TABLE h (k INTEGER, big HUGEINT); INSERT INTO h VALUES (1, 5); CREATE TABLE h2 (w UUID)");
    world.discover = [this](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                            optional_ptr<ClientContext>) {
      AddTable(catalog, state, TableSpec{"", "h", "k INTEGER, big HUGEINT"});
      if (uuid_too) {
        AddTable(catalog, state, TableSpec{"", "h2", "w UUID"});
      }
    };
    AttachTest(t);
  }
  void Rediscover() {
    t.InTransaction([](ClientContext &context) { GetFedCatalog(context, "c").Rediscover(context); });
  }
  void CheckDeclared(const string &needle, const string &what, bool present = true) {
    auto fragments = world.Fragments();
    const auto declared = fragments.empty() ? string("no fragment") : Joined(fragments.back().declared);
    Check(Contains(declared, needle) == present, what + ": " + declared);
  }
};

}

FED_TEST(PushdownDeclaredTypesFollowARediscover) {
  DeclaredTypesWorld w;
  w.t.Query("SELECT big FROM c.h");
  w.CheckDeclared("big:HUGEINT", "the first scan after ATTACH carries the published declared types");
  w.CheckDeclared("w:UUID", "and not yet a type only the republish declares", false);
  w.uuid_too = true;
  w.Rediscover();
  w.t.Query("SELECT big FROM c.h");
  w.CheckDeclared("w:UUID", "a scan after Rediscover carries the republished declared types");
}

FED_TEST(PushdownDeclaredTypesFollowAttachOrReplace) {
  DeclaredTypesWorld w;
  w.t.Query("SELECT big FROM c.h");
  w.uuid_too = true;
  w.t.Query("ATTACH OR REPLACE 'fedtest://src' AS c (TYPE athena)");
  w.t.Query("SELECT big FROM c.h");
  w.CheckDeclared("big:HUGEINT", "the first scan of the replacing catalog carries its published declared types");
  w.CheckDeclared("w:UUID", "including the type the replacing discovery added");
}

FED_TEST(PushdownDeclaredTypesReachASecondConnection) {
  DeclaredTypesWorld w;
  Connection other(w.t.db);
  Check(!other.Query("SELECT big FROM c.h")->HasError(), "a second connection scans the catalog");
  w.CheckDeclared("big:HUGEINT", "its first scan carries the published declared types");
  w.uuid_too = true;
  w.Rediscover();
  Check(!other.Query("SELECT big FROM c.h")->HasError(), "and scans it again after a Rediscover elsewhere");
  w.CheckDeclared("w:UUID", "carrying the republished declared types");
}

FED_TEST(PushdownPreparedStatementIsReplannedWithTheRepublishedDeclaredTypes) {
  DeclaredTypesWorld w;
  w.t.Query("PREPARE p AS SELECT big FROM c.h");
  CheckEq(w.t.Scalar("EXECUTE p"), "5", "EXECUTE answers");
  w.CheckDeclared("big:HUGEINT", "the first EXECUTE's plan carries the published declared types");
  w.uuid_too = true;
  w.Rediscover();
  CheckEq(w.t.Scalar("EXECUTE p"), "5", "EXECUTE after a Rediscover answers");
  w.CheckDeclared("w:UUID", "from a plan re-made over the republished declared types");
}

FED_TEST(PushdownDeclaredTypesSurviveDescribeAndExplain) {
  DeclaredTypesWorld w;
  auto described = w.t.Query("DESCRIBE SELECT big FROM c.h");
  CheckEq(ValueAt(*described, 1, 0).ToString(), "HUGEINT", "DESCRIBE retains the declared type");
  Check(w.world.Fragments().empty(), "DESCRIBE uses the fallback scan");
  w.t.Query("EXPLAIN SELECT big FROM c.h");
  Check(w.world.Fragments().size() == 1, "EXPLAIN creates a fragment");
  w.CheckDeclared("big:HUGEINT", "EXPLAIN carries the published declared types");
}

FED_TEST(PushdownDeclaredTypesSurviveRepeatedStatementsAndSet) {
  DeclaredTypesWorld w;
  for (int i = 0; i < 2; i++) {
    CheckEq(w.t.Scalar("SELECT big FROM c.h"), "5", "the repeated statement answers");
    w.CheckDeclared("big:HUGEINT", "the repeated statement keeps its declared type");
  }
  w.t.Query("SET threads = 2");
  CheckEq(w.t.Scalar("SELECT big FROM c.h"), "5", "the statement after SET answers");
  w.CheckDeclared("big:HUGEINT", "SET preserves the declared type");
}

FED_TEST(PushdownRecoveryWrapHoldsThroughExplainPrepareExecuteAndSet) {
  TimetzWorld w;
  auto &t = w.t;
  auto &world = w.world;
  const string read = "SELECT ts AS x__ts FROM c.tz";
  const string shipped = "SELECT CAST(x__ts AS VARCHAR) AS x__ts FROM (SELECT ts AS x__ts FROM main.tz) AS __fed_text";
  const auto shipped_with_declared = [&](const string &stage) {
    CheckEq(world.LastFragmentSql(), shipped, stage + " ships the prefixed output as text");
    Check(AnyContains(world.Fragments().back().declared, "ts:TIME WITH TIME ZONE"),
          stage + " carries the declared type for the arrival: " + Joined(world.Fragments().back().declared));
  };
  t.Query("EXPLAIN " + read);
  shipped_with_declared("EXPLAIN");
  t.Query("PREPARE p AS " + read);
  shipped_with_declared("PREPARE");
  const auto executed = [&](const string &stage) {
    auto result = t.Query("EXECUTE p");
    Check(!result->HasError(), stage + " answers: " + result->GetError());
    CheckEq(Joined(RenderRows(*result)) + "|" + Joined(LocalTypesOf(*result)),
            "10:00:00+02;11:00:00-01|TIME WITH TIME ZONE",
            stage + " recovers the prefixed text arrivals to TIMETZ with their offsets");
    shipped_with_declared(stage);
  };
  executed("the first EXECUTE");
  executed("the second EXECUTE");
  t.Query("SET threads = 2");
  executed("the EXECUTE after a SET");
  Check(world.Fragments().size() == 5,
        "one fragment per EXPLAIN, PREPARE and EXECUTE: " + std::to_string(world.Fragments().size()));
}

FED_TEST(PushdownDeclaredTypesSurviveTwoFallbackScansInOneStatement) {
  DeclaredTypesWorld w;
  w.world.fragment_refusal = RefusesWhenPrinted<QueryNode>("JOIN", "a join");
  CheckEq(w.t.Scalar("SELECT a.big + b.big FROM c.h a JOIN c.h b ON a.k = b.k"), "10",
          "two remote scans answer one statement");
  w.world.fragment_refusal = nullptr;
  Check(w.world.StreamSql().size() == 2, "the statement opens two fallback scans");
  Check(w.world.Fragments().empty(), "the fallback scans do not send pushed fragments");
  CheckEq(w.t.Scalar("SELECT big FROM c.h"), "5", "a pushed statement answers after both scans");
  w.CheckDeclared("big:HUGEINT", "the pushed statement carries the published declared type");
}

FED_TEST(PushdownEscapeHatchShipsTextUnchanged) {
  Standard s(AthenaKind);
  CheckEq(s.t.Scalar("SELECT x FROM athena_query('c', 'SELECT count(*) AS x FROM t')"), "3",
          "the escape hatch runs at the source");
  auto fragments = s.world.Fragments();
  Check(!fragments.empty(), "it went out as a fragment");
  if (!fragments.empty()) {
    CheckEq(fragments.back().sql, "SELECT count(*) AS x FROM t", "unchanged, no count_star() rewrite");
    CheckEq(Estimate(fragments.back()), "unset", "no estimate");
    Check(fragments.back().declared.empty(), "no declared types");
  }
}

FED_TEST(PushdownEscapeHatchRefusesIncompatibleParameterSource) {
  Standard s(AthenaKind);
  Check(Contains(s.t.QueryError("SELECT * FROM athena_query('c', 'SELECT ? AS x', 1)"),
                 "execution parameters need an Athena catalog"),
        "parameter binding refuses an incompatible source");
  Check(s.world.Fragments().empty(), "an incompatible parameter source submits no fragment");
}

FED_TEST(PushdownEscapeHatchRefusesExecuteOnAnIncompatibleSource) {
  Standard s(AthenaKind);
  Check(Contains(s.t.QueryError("CALL athena_execute('c', 'SELECT 1')"), "athena_execute needs an Athena catalog"),
        "the call refuses a source that only claims the kind");
  Check(s.world.Fragments().empty(), "and submits no fragment");
}

FED_TEST(PushdownEstimateEdgeShapes) {
  Standard s;
  CheckEq(Estimate(s.One("SELECT * FROM c.t, (SELECT 1 AS one) x")), "3", "an empty FROM is one row");
  CheckEq(Estimate(s.One("SELECT * FROM c.t, (VALUES (1)) v(x)")), "unset", "a VALUES list cannot be sized");
  CheckEq(Estimate(s.One("SELECT * FROM c.t OFFSET 1")), "3", "an OFFSET alone is no ceiling");
  CheckEq(Estimate(s.One("SELECT * FROM c.t LIMIT NULL")), "3", "LIMIT NULL is no ceiling");
  CheckEq(Estimate(s.One("SELECT * FROM c.t LIMIT 50%")), "3", "a percentage LIMIT is no ceiling");
  CheckEq(Estimate(s.One("SELECT * FROM c.t LIMIT (SELECT 1)")), "3", "a non-constant LIMIT is no ceiling");
  CheckEq(Estimate(s.One("SELECT main.max(id) FROM c.t")), "3", "a schema-qualified aggregate is not detected");
}

FED_TEST(PushdownTableFunctionBehindASetOperationSubquery) {
  Standard s;
  CheckEq(s.t.Scalar("SELECT count(*) FROM c.t JOIN (SELECT 1 AS a UNION ALL SELECT 2) x ON a = id"), "2",
          "a set-operation subquery beside a remote table");
}

FED_TEST(PushdownTextFormEdgeShapes) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  world.Remote("CREATE TABLE tz (k INTEGER, ts TIMETZ)");
  world.Remote("INSERT INTO tz VALUES (1, '10:00:00+02')");
  world.discover = [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                      optional_ptr<ClientContext>) {
    AddTable(catalog, state, TableSpec{"", "tz", "k INTEGER, ts TIMETZ"});
  };
  AttachTest(t);
  auto twice = t.Query("SELECT ts, ts FROM c.tz");
  CheckEq(ValueAt(*twice, 0, 0).ToString(), "10:00:00+02", "the first copy keeps its offset");
  CheckEq(ValueAt(*twice, 1, 0).ToString(), "10:00:00+02", "the second copy keeps its offset");
  Check(twice->GetTypes()[0] == LogicalType::TIME_TZ && twice->GetTypes()[1] == LogicalType::TIME_TZ,
        "repeated names retain both declared types");
  auto prefixed = t.Rows("SELECT ts AS x__ts FROM c.tz");
  Check(prefixed.size() == 1, "an alias__column name answers");
  auto internal = t.Rows("SELECT ts AS __internal FROM c.tz");
  Check(internal.size() == 1, "a local-internal name answers");
  auto sub = t.Rows("SELECT * FROM (SELECT * FROM c.tz) x");
  Check(sub.size() == 1, "a star over a subquery answers");
}

FED_TEST(PushdownForeignDialectTextFormShapes) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  world.Remote("CREATE TABLE tz (k INTEGER, ts TIMETZ)");
  world.Remote("INSERT INTO tz VALUES (1, '10:00:00+02'), (2, '11:00:00+01')");
  world.discover = [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                      optional_ptr<ClientContext>) {
    AddTable(catalog, state, TableSpec{"", "tz", "k INTEGER, ts TIMETZ"});
  };
  DeclareForeign(world);
  AttachTest(t);
  CheckEq(std::to_string(t.Rows("SELECT ts AS __x FROM c.tz").size()), "2", "a local-internal alias");
  CheckEq(std::to_string(t.Rows("SELECT ts AS a__ts FROM c.tz").size()), "2", "an alias__column alias");
  CheckEq(std::to_string(t.Rows("SELECT ts, ts FROM c.tz").size()), "2", "a repeated column");
  CheckEq(std::to_string(t.Rows("SELECT k FROM c.tz UNION ALL SELECT k FROM c.tz").size()), "4", "a set operation");
  CheckEq(std::to_string(t.Rows("SELECT k FROM c.tz QUALIFY row_number() OVER (ORDER BY k) = 1").size()), "1",
          "a non-portable clause stays local");
  for (auto &fragment : world.Fragments()) {
    Check(!Contains(fragment.sql, "REPLACE") && !Contains(fragment.sql, "QUALIFY"),
          "no DuckDB-only construct reaches a foreign source: " + fragment.sql);
  }
}

FED_TEST(PushdownEstimateIgnoresLimitConstantsTheEngineRejects) {
  Standard s;
  for (const auto *limit : {"'abc'", "-1"}) {
    const auto before = s.world.Fragments().size();
    s.t.QueryError(string("SELECT * FROM c.t LIMIT ") + limit);
    auto sent = s.world.Fragments();
    Check(sent.size() == before + 1 && Estimate(sent.back()) == "3",
          string("LIMIT ") + limit + " is shipped with the table's own size as its estimate");
  }
}

FED_TEST(PushdownDefaultSchemaNamesShipWhole) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  world.Remote("CREATE SCHEMA sales");
  world.Remote("CREATE TABLE sales.orders (oid INTEGER, amount INTEGER)");
  world.Remote("INSERT INTO sales.orders VALUES (1, 5), (3, 7)");
  world.default_schema = "sales";
  world.discover = [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                      optional_ptr<ClientContext>) {
    AddTable(catalog, state, TableSpec{"sales", "orders", "oid INTEGER, amount INTEGER", optional_idx(2)});
  };
  AttachTest(t);
  CheckEq(Joined(t.Rows("SELECT oid FROM c.orders WHERE amount > 5")), "3", "a two-part name answers");
  CheckEq(world.LastFragmentSql(), "SELECT oid FROM sales.orders WHERE (amount > 5)",
          "and ships the whole statement with the table named in its schema");
  CheckEq(Joined(t.Rows("SELECT oid FROM c.main.orders WHERE amount > 5")), "3",
          "DuckDB's default schema name means this catalog's default schema when no schema is called main");
  CheckEq(world.LastFragmentSql(), "SELECT oid FROM sales.orders WHERE (amount > 5)", "and ships the same statement");
  t.Query("USE c.sales");
  CheckEq(Joined(t.Rows("SELECT sum(amount) FROM orders GROUP BY oid ORDER BY 1")), "5;7",
          "a bare name under USE answers");
  CheckEq(world.LastFragmentSql(), "SELECT sum(amount) FROM sales.orders GROUP BY oid ORDER BY 1",
          "and ships the whole statement");
  CheckEq(t.Scalar("INSERT INTO orders VALUES (9, 1)"), "1", "a bare write target under USE ships");
  CheckEq(world.Shipped().back().sql, "INSERT INTO sales.orders (VALUES (9, 1))", "named with its schema");
  t.Query("USE memory");
  CheckEq(t.Scalar("INSERT INTO c.orders VALUES (10, 1)"), "1", "a two-part write target ships");
  CheckEq(world.Shipped().back().sql, "INSERT INTO sales.orders (VALUES (10, 1))", "named with its schema");
  Check(world.Fragments().size() == 3, "every read went as one fragment, none through a scan");
}
