// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "test_source.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

struct World {
  FedTestDB t;
  TestWorld world;
  World() {
    world.Install(t);
    StandardWorld(world);
    AttachTest(t);
  }

  void OneRowStreams() {
    world.stream_override = [this](const string &sql) {
      if (!Contains(sql, " AT (")) {
        return world.RemoteIpc(sql);
      }
      return world.RemoteIpc(Contains(sql, "orders") ? "SELECT 1 AS oid, 5 AS amount" : "SELECT 1 AS id, 'a' AS name");
    };
  }
};

const char STAND_IN_REFUSAL[] = "does not support time travel";
const char VERSION_READ[] = "SELECT * FROM main.t AT (VERSION => 3)";
const char MIDNIGHT_READ[] = "SELECT id FROM c.t AT (TIMESTAMP => TIMESTAMPTZ '2026-01-01 00:00:00')";

string ZonedLiteral(const string &instant) { return "CAST('" + instant + "' AS TIMESTAMPTZ)"; }
string ZonedRead(const string &instant) {
  return "SELECT * FROM main.t AT (TIMESTAMP => " + ZonedLiteral(instant) + ")";
}

bool PacificSessionOrUtcFallback(World &w, const string &what) {
  if (SessionZone(w.t, "America/Los_Angeles")) {
    return true;
  }
  NoPushdown(w.t);
  w.t.Rows(MIDNIGHT_READ);
  CheckEq(w.world.StreamSql().back(), ZonedRead("2026-01-01 00:00:00+00"), what);
  return false;
}

bool AnyFragmentContains(const TestWorld &world, const string &needle) {
  for (const auto &fragment : world.Fragments()) {
    if (Contains(fragment.sql, needle)) {
      return true;
    }
  }
  return false;
}

}

FED_TEST(TimeTravelPushedThreePartName) {
  World w;
  w.OneRowStreams();
  w.world.fragment_error = STAND_IN_REFUSAL;
  bool clause_reached_the_gate = false;
  w.world.fragment_refusal = [&](const QueryNode &node) {
    auto &from = *node.Cast<SelectNode>().from_table;
    clause_reached_the_gate = from.type == TableReferenceType::BASE_TABLE && from.Cast<BaseTableRef>().at_clause;
    return string();
  };
  const auto error = w.t.QueryError("SELECT * FROM c.sales.orders AT (VERSION => 3)");
  Check(clause_reached_the_gate, "the engine hands the parsed AT clause to the catalog's pushdown gate");
  CheckEq(w.world.LastFragmentSql(), "SELECT * FROM sales.orders AT (VERSION => 3)",
          "the fragment carries the clause in DuckDB's spelling");
  Check(Contains(error, STAND_IN_REFUSAL), "the stand-in source's own answer comes back: " + error);
}

FED_TEST(TimeTravelPushedTwoPartNameAndTimestamp) {
  World w;
  w.OneRowStreams();
  w.world.fragment_error = STAND_IN_REFUSAL;
  w.t.QueryError("SELECT id FROM c.t AT (VERSION => 3) WHERE id > 1");
  CheckEq(w.world.LastFragmentSql(), "SELECT id FROM main.t AT (VERSION => 3) WHERE (id > 1)",
          "a two-part name through the default schema keeps the clause");
  w.t.QueryError("SELECT id FROM c.t AT (TIMESTAMP => TIMESTAMP '2026-01-01 00:00:00')");
  CheckEq(w.world.LastFragmentSql(),
          "SELECT id FROM main.t AT (TIMESTAMP => CAST('2026-01-01 00:00:00' AS TIMESTAMP_US))",
          "a timestamp clause is folded and spelled as the engine spells the constant");
}

FED_TEST(TimeTravelScanCarriesTheVersion) {
  World w;
  NoPushdown(w.t);
  w.OneRowStreams();
  auto rows = w.t.Rows("SELECT id, name FROM c.t AT (VERSION => 3) ORDER BY id");
  Check(rows.size() == 1 && rows[0] == "1|a", "the scan returns what the source answers for that version");
  Check(w.world.Fragments().empty(), "nothing was pushed");
  CheckEq(w.world.StreamSql().back(), VERSION_READ, "the whole-table read names the version");
  w.t.Rows("SELECT * FROM c.sales.orders AT (VERSION => 3)");
  CheckEq(w.world.StreamSql().back(), "SELECT * FROM sales.orders AT (VERSION => 3)",
          "a namespaced table keeps its qualification before the clause");
}

FED_TEST(TimeTravelScanCarriesTheTimestamp) {
  World w;
  NoPushdown(w.t);
  w.OneRowStreams();
  w.t.Rows("SELECT id FROM c.t AT (TIMESTAMP => TIMESTAMP '2026-01-01 00:00:00')");
  CheckEq(w.world.StreamSql().back(),
          "SELECT * FROM main.t AT (TIMESTAMP => CAST('2026-01-01 00:00:00' AS TIMESTAMP_US))",
          "the whole-table read names the timestamp as the engine spells a folded constant");
  w.t.Rows("SELECT id FROM c.t AT (TIMESTAMP => TIMESTAMPTZ '2026-01-01 00:00:00+00')");
  CheckEq(w.world.StreamSql().back(), ZonedRead("2026-01-01 00:00:00+00"), "a zoned timestamp keeps its offset");
}

FED_TEST(TimeTravelScanOfAJoinWithALocalTable) {
  World w;
  w.OneRowStreams();
  w.t.Query("CREATE TABLE loc (id INTEGER)");
  w.t.Query("INSERT INTO loc VALUES (1), (2)");
  auto rows = w.t.Rows("SELECT t.id, t.name FROM c.t AS t AT (VERSION => 3) JOIN loc USING (id) ORDER BY id");
  Check(rows.size() == 1 && rows[0] == "1|a", "a join with a local table reads the remote side at the version");
  Check(w.world.Fragments().empty(), "a local table keeps the statement from being pushed");
  CheckEq(w.world.StreamSql().back(), VERSION_READ, "the scan carries the clause");
}

FED_TEST(TimeTravelScanOfOneTableAtTwoVersions) {
  World w;
  NoPushdown(w.t);
  w.OneRowStreams();
  auto rows = w.t.Rows("SELECT a.id FROM c.t AS a AT (VERSION => 3) JOIN c.t AS b AT (VERSION => 4) USING (id)");
  Check(rows.size() == 1 && rows[0] == "1", "each side reads its own version");
  auto streams = w.world.StreamSql();
  Check(streams.size() >= 2 && AnyContains(streams, VERSION_READ) &&
            AnyContains(streams, "SELECT * FROM main.t AT (VERSION => 4)"),
        "two reads of one table name two versions");
}

FED_TEST(TimeTravelScanWithoutAClauseIsUnchanged) {
  World w;
  NoPushdown(w.t);
  CheckEq(w.t.Scalar("SELECT count(*) FROM c.t"), "3", "a plain read still reads the current table");
  CheckEq(w.world.StreamSql().back(), "SELECT * FROM main.t", "and names no version");
  const auto before = w.world.StreamSql().size();
  w.t.InTransaction([&](ClientContext &context) {
    auto &entry = Catalog::GetEntry<TableCatalogEntry>(
        context, QualifiedName(Identifier("c"), Identifier("sales"), Identifier("orders")));
    unique_ptr<FunctionData> bind_data;
    entry.GetScanFunction(context, bind_data);
  });
  auto streams = w.world.StreamSql();
  Check(streams.size() == before + 1 && streams.back() == "SELECT * FROM sales.orders",
        "a scan asked for without a lookup reads the table whole and names no version");
}

FED_TEST(TimeTravelParameterInTheClauseIsNotPushed) {
  World w;
  w.OneRowStreams();
  w.t.Query("PREPARE at_version AS SELECT id FROM c.t AT (VERSION => $1)");
  Check(w.world.Fragments().empty(), "a clause with a parameter is not pushed as written");
  auto rows = w.t.Rows("EXECUTE at_version(3)");
  Check(rows.size() == 1 && w.world.Fragments().empty(), "EXECUTE reads the table whole");
  CheckEq(w.world.StreamSql().back(), VERSION_READ, "at the version the parameter was bound to");
  w.t.Rows("EXECUTE at_version(6)");
  CheckEq(w.world.StreamSql().back(), "SELECT * FROM main.t AT (VERSION => 6)",
          "and the next EXECUTE at its own version");
  w.t.Query("PREPARE at_union AS SELECT id FROM c.t AT (VERSION => $1) UNION ALL SELECT id FROM c.t");
  w.t.Query("PREPARE at_in AS SELECT id FROM c.t WHERE id IN (SELECT id FROM c.t AT (VERSION => $1))");
  w.t.Query("PREPARE at_cte AS WITH x AS (SELECT id FROM c.t AT (VERSION => $1)) SELECT * FROM x");
  for (const char *statement : {"EXECUTE at_union(3)", "EXECUTE at_in(3)", "EXECUTE at_cte(3)"}) {
    const auto streams = w.world.StreamSql().size();
    w.t.Rows(statement);
    const bool clause_pushed = AnyFragmentContains(w.world, "AT (VERSION");
    const auto after = w.world.StreamSql();
    bool read_at_version = false;
    for (auto i = streams; i < after.size(); i++) {
      read_at_version = read_at_version || after[i] == VERSION_READ;
    }
    Check(!clause_pushed && read_at_version,
          string("the clause arm stays local and reads at the bound version: ") + statement);
  }
  CheckEq(w.world.LastFragmentSql(), "SELECT id FROM main.t", "the arm without the clause is still pushed on its own");
  w.t.Query("PREPARE at_update AS UPDATE c.t SET name = s.name FROM c.t AS s AT (VERSION => $1) WHERE c.t.id = s.id");
  w.t.QueryError("EXECUTE at_update(3)");
  bool shipped_parameter = AnyFragmentContains(w.world, "$1");
  for (const auto &statement : w.world.Shipped()) {
    shipped_parameter = shipped_parameter || Contains(statement.sql, "$1");
  }
  Check(!shipped_parameter, "a write whose source table carries the clause never ships the parameter");
}

FED_TEST(TimeTravelOnAViewIsRefusedByName) {
  World w;
  NoPushdown(w.t);
  const auto error = w.t.QueryError("SELECT count(*) FROM c.v AT (VERSION => 3)");
  Check(Contains(error, "v is a view") && Contains(error, "no snapshots"),
        "a view has nothing to read at a version, and a source may ignore the clause on one: " + error);
  Check(w.world.StreamSql().empty(), "and nothing was read");
  const auto backing =
      w.t.QueryError("SELECT * FROM c.main.\"" + FederationSchema::ViewBackingName("v") + "\" AT (VERSION => 3)");
  Check(Contains(backing, "v is a view") && w.world.StreamSql().empty(),
        "naming the view's backing entry is refused the same way: " + backing);
  CheckEq(Joined(w.t.Rows(
              "SELECT * FROM (SELECT 1) WHERE 1 = (SELECT count(*) FROM duckdb_views() WHERE view_name = 'v')")),
          "1", "the view itself is still listed");
  Pushdown(w.t);
  const auto pushed = w.t.QueryError("SELECT count(*) FROM c.v AT (VERSION => 3)");
  CheckEq(w.world.LastFragmentSql(), "SELECT count(*) AS \"count_star()\" FROM main.v AT (VERSION => 3)",
          "pushed, the source answers for the view itself");
  Check(Contains(pushed, STAND_IN_REFUSAL), "with its own refusal text: " + pushed);
}

FED_TEST(TimeTravelClauseExpressionPassesTheExpressionGate) {
  World w;
  w.OneRowStreams();
  w.world.expression_refusal = [](const ParsedExpression &expression) {
    return expression.GetExpressionClass() == ExpressionClass::FUNCTION ? string("a function") : string();
  };
  w.t.Rows("SELECT id FROM c.t AT (VERSION => abs(3))");
  Check(w.world.Fragments().empty(), "a clause the source's expression gate refuses keeps the statement local");
  CheckEq(w.world.StreamSql().back(), VERSION_READ, "and the scan reads at the bound value");
}

FED_TEST(TimeTravelScanDeclaresHistoricalColumns) {
  World w;
  NoPushdown(w.t);
  w.world.stream_override = [&](const string &) { return w.world.RemoteIpc("SELECT 1 AS id"); };
  CheckEq(Joined(w.t.Rows("SELECT * FROM c.t AT (VERSION => 3)")), "1",
          "the snapshot declares its own single historical column");
  CheckEq(w.world.StreamSql().back(), VERSION_READ, "the historical scan names its version");
  w.t.InTransaction([&](ClientContext &context) {
    auto &entry = Catalog::GetEntry<TableCatalogEntry>(
        context, QualifiedName(Identifier("c"), Identifier("main"), Identifier("t")));
    Check(entry.GetColumns().LogicalColumnCount() == 2, "the current table retains its two declared columns");
  });
}

FED_TEST(TimeTravelDescribeAndPreparedStatementKeepTheClause) {
  World w;
  w.OneRowStreams();
  auto described = w.t.Rows("DESCRIBE SELECT * FROM c.t AT (VERSION => 3)");
  Check(described.size() == 2 && w.world.Fragments().empty(), "a DESCRIBE is never pushed; it binds the read here");
  CheckEq(w.world.StreamSql().back(), VERSION_READ, "and the bind-time read names the version");
  NoPushdown(w.t);
  w.t.Query("PREPARE at_version AS SELECT id FROM c.t AT (VERSION => 3)");
  const auto prepared = w.world.StreamSql().size();
  w.t.Rows("EXECUTE at_version");
  w.t.Rows("EXECUTE at_version");
  auto streams = w.world.StreamSql();
  Check(streams.size() == prepared + 2 && streams.back() == VERSION_READ && streams[streams.size() - 2] == VERSION_READ,
        "each EXECUTE reads the table at the version");
}

FED_TEST(TimeTravelZonelessTimestampBindsHereOnBothRoutes) {
  World w;
  w.OneRowStreams();
  if (!PacificSessionOrUtcFallback(w, "without ICU the one session zone is UTC")) {
    return;
  }
  w.t.Rows(MIDNIGHT_READ);
  CheckEq(w.world.LastFragmentSql(),
          "SELECT id FROM main.t AT (TIMESTAMP => " + ZonedLiteral("2026-01-01 08:00:00+00") + ")",
          "pushed, the clause is folded to the instant this session binds, as the optimizer folds every other literal");
  NoPushdown(w.t);
  w.t.Rows(MIDNIGHT_READ);
  CheckEq(w.world.StreamSql().back(), ZonedRead("2026-01-01 08:00:00+00"), "scanned, the read names the same instant");
  w.t.Query(string("PREPARE at_midnight AS ") + MIDNIGHT_READ);
  w.t.Rows("EXECUTE at_midnight");
  CheckEq(w.world.StreamSql().back(), ZonedRead("2026-01-01 08:00:00+00"),
          "PREPARE then EXECUTE binds the same instant");
}

FED_TEST(TimeTravelZonelessTimestampFollowsASetTimeZoneOnBothRoutes) {
  World w;
  w.OneRowStreams();
  if (!PacificSessionOrUtcFallback(w,
                                   "without ICU there is no second session zone to rebind in, only the UTC fallback")) {
    return;
  }
  w.t.Rows(MIDNIGHT_READ);
  NoPushdown(w.t);
  w.t.Query(string("PREPARE at_midnight AS ") + MIDNIGHT_READ);
  w.t.Rows("EXECUTE at_midnight");
  SessionZone(w.t, "Asia/Kolkata");
  w.t.Rows(MIDNIGHT_READ);
  CheckEq(w.world.StreamSql().back(), ZonedRead("2025-12-31 18:30:00+00"),
          "a SET TimeZone between two statements binds the next one in the new zone");
  w.t.Rows("EXECUTE at_midnight");
  CheckEq(w.world.StreamSql().back(), ZonedRead("2025-12-31 18:30:00+00"),
          "and the next EXECUTE binds the literal again in the new zone");
  w.t.Rows(string("EXPLAIN ") + MIDNIGHT_READ);
  CheckEq(w.world.StreamSql().back(), ZonedRead("2025-12-31 18:30:00+00"),
          "EXPLAIN binds the scan in the zone of its own statement");
  Pushdown(w.t);
  w.t.Rows(MIDNIGHT_READ);
  CheckEq(w.world.LastFragmentSql(),
          "SELECT id FROM main.t AT (TIMESTAMP => " + ZonedLiteral("2025-12-31 18:30:00+00") + ")",
          "and a pushed statement after the SET folds the literal in the new zone");
  w.t.Rows(string("EXPLAIN ") + MIDNIGHT_READ);
  CheckEq(w.world.LastFragmentSql(),
          "SELECT id FROM main.t AT (TIMESTAMP => " + ZonedLiteral("2025-12-31 18:30:00+00") + ")",
          "a pushed EXPLAIN folds it too");
  w.t.Query(string("PREPARE at_pushed AS ") + MIDNIGHT_READ);
  SessionZone(w.t, "UTC");
  w.t.Rows("EXECUTE at_pushed");
  CheckEq(w.world.LastFragmentSql(),
          "SELECT id FROM main.t AT (TIMESTAMP => " + ZonedLiteral("2026-01-01 00:00:00+00") + ")",
          "a pushed prepared statement folds the literal again when EXECUTE binds it after a SET TimeZone");
}

FED_TEST(TimeTravelPushedClauseIsFoldedInEveryShape) {
  World w;
  w.OneRowStreams();
  w.world.fragment_error = STAND_IN_REFUSAL;
  const auto folded_and_pushed = [&](const string &statement, const string &token) {
    const auto before = w.world.Fragments().size();
    w.t.QueryError(statement);
    const auto fragments = w.world.Fragments();
    bool folded = false, as_written = false, named = false;
    for (auto i = before; i < fragments.size(); i++) {
      folded = folded || Contains(fragments[i].sql, "AT (VERSION => 3)");
      as_written = as_written || Contains(fragments[i].sql, "1 + 2");
      named = named || Contains(fragments[i].sql, token);
    }
    Check(fragments.size() > before && folded && named && !as_written,
          "pushed with the clause folded, never as written: " + statement + " -> " + w.world.LastFragmentSql());
  };
  w.t.QueryError(
      "SELECT a.id FROM c.t AS a AT (VERSION => 1 + 2) JOIN c.sales.orders AS o AT (VERSION => 2 * 2) ON a.id = o.oid");
  const auto joined = w.world.LastFragmentSql();
  Check(Contains(joined, "t AS a AT (VERSION => 3)") && Contains(joined, "orders AS o AT (VERSION => 4)"),
        "each side of a join carries its own folded clause: " + joined);
  folded_and_pushed("SELECT id FROM c.t WHERE id IN (SELECT id FROM c.t AT (VERSION => 1 + 2))", "ANY(");
  folded_and_pushed("WITH x AS (SELECT id FROM c.t AT (VERSION => 1 + 2)) SELECT * FROM x", "WITH x");
  folded_and_pushed("WITH x AS (SELECT id FROM c.t AT (VERSION => 1 + 2)) SELECT * FROM x UNION ALL SELECT * FROM x",
                    "UNION ALL");
  folded_and_pushed("SELECT id FROM c.t WHERE (SELECT max(id) FROM c.t AT (VERSION => 1 + 2)) IN (SELECT id FROM c.t)",
                    "max(id)");
  folded_and_pushed("SELECT id FROM c.t AT (VERSION => 1 + 2) UNION ALL SELECT id FROM c.t AT (VERSION => 2 * 2)",
                    "AT (VERSION => 4)");
  const auto before = w.world.Fragments().size();
  const auto subquery = w.t.QueryError("SELECT id FROM c.t AT (VERSION => (SELECT 1))");
  const auto conversion = w.t.QueryError("SELECT id FROM c.t AT (VERSION => CAST('x' AS INTEGER))");
  Check(Contains(subquery, "AT clause cannot contain subqueries") && Contains(conversion, "Could not convert") &&
            w.world.Fragments().size() == before,
        "a clause the fold cannot evaluate fails by name before anything is pushed: " + subquery + " / " + conversion);
}

FED_TEST(TimeTravelFunctionValuedPointerIsBoundAgainAtEveryExecute) {
  World w;
  w.OneRowStreams();
  w.t.Query("SET VARIABLE snapshot = 3");
  w.t.Query("PREPARE at_var AS SELECT id FROM c.t AT (VERSION => getvariable('snapshot'))");
  w.t.Rows("EXECUTE at_var");
  CheckEq(w.world.LastFragmentSql(), "SELECT id FROM main.t AT (VERSION => 3)",
          "pushed, EXECUTE folds a function-valued pointer to the value it has now");
  w.t.Query("SET VARIABLE snapshot = 4");
  w.t.Rows("EXECUTE at_var");
  CheckEq(w.world.LastFragmentSql(), "SELECT id FROM main.t AT (VERSION => 4)",
          "and folds it again at the next EXECUTE, after the value changed");
  w.t.Query("PREPARE at_now AS SELECT id FROM c.t AT (TIMESTAMP => now() - INTERVAL 1 DAY)");
  w.t.Rows("EXECUTE at_now");
  const auto first = w.world.LastFragmentSql();
  w.t.Rows("EXECUTE at_now");
  Check(Contains(first, "AT (TIMESTAMP => CAST('") && w.world.LastFragmentSql() != first,
        "now() is evaluated again at each EXECUTE: " + first + " then " + w.world.LastFragmentSql());
  NoPushdown(w.t);
  w.t.Query("SET VARIABLE snapshot = 5");
  w.t.Rows("EXECUTE at_var");
  CheckEq(w.world.StreamSql().back(), "SELECT * FROM main.t AT (VERSION => 5)",
          "scanned whole, EXECUTE binds the pointer again too");
  w.t.Rows("EXECUTE at_now");
  const auto scanned = w.world.StreamSql().back();
  w.t.Rows("EXECUTE at_now");
  Check(w.world.StreamSql().back() != scanned,
        "and now() again on the scan route: " + scanned + " then " + w.world.StreamSql().back());
}
