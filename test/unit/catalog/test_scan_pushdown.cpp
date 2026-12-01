// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <set>

#include "test_source.hpp"
#include "type_samples.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

TableSpec Bound(TableSpec spec) {
  spec.bound = true;
  return spec;
}

void BoundStandardWorld(TestWorld &world) {
  StandardWorld(world);
  world.discover = [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                      optional_ptr<ClientContext>) {
    AddTable(catalog, state, Bound(TableSpec{"", "t", "id INTEGER, name VARCHAR", optional_idx(3), {"id"}}));
    AddTable(catalog, state, Bound(TableSpec{"sales", "orders", "oid INTEGER, amount INTEGER", optional_idx(2)}));
  };
}

struct Deferred {
  FedTestDB t;
  TestWorld world;
  explicit Deferred(const std::function<void(TestWorld &)> &tweak = nullptr) {
    world.declared_schema = true;
    world.Install(t);
    BoundStandardWorld(world);
    if (tweak) {
      tweak(world);
    }
    AttachTest(t);
    NoPushdown(t);
  }
  duckdb::vector<string> Streams(const string &sql) {
    const auto before = world.StreamSql().size();
    t.Rows(sql);
    auto all = world.StreamSql();
    return duckdb::vector<string>(all.begin() + static_cast<std::ptrdiff_t>(before), all.end());
  }
  string Wire(const string &sql) {
    auto streams = Streams(sql);
    Check(streams.size() == 1, "one table read for: " + sql + " (got " + std::to_string(streams.size()) + ")");
    return streams.empty() ? string() : streams.back();
  }
  string Scalar(const string &sql) { return t.Scalar(sql); }
  string Remote(const string &sql) {
    std::lock_guard<std::mutex> guard(world.remote_lock);
    auto result = world.remote_con->Query(sql);
    Check(!result->HasError(), "the remote answers " + sql + ": " + result->GetError());
    return Joined(RenderRows(*result));
  }
  void SameAsRemote(const string &local_sql, const string &remote_sql) {
    CheckEq(Joined(t.Rows(local_sql)), Remote(remote_sql), "the narrowed read answers like the source: " + local_sql);
  }
};

const string NULLS_DDL =
    "CREATE TABLE n (k INTEGER, v VARCHAR, d DOUBLE, z TIMESTAMPTZ); INSERT INTO n VALUES (1, 'a', 0.5, "
    "'2024-01-02 03:04:05+00'), (NULL, 'b', 0.12345678901234567, '2024-01-03 03:04:05+00'), (3, NULL, -0.0, NULL), "
    "(4, 'd', 1e308, '2024-01-04 03:04:05+00')";

void AddNulls(TestWorld &world) {
  world.Remote(NULLS_DDL);
  ExtendDiscover(world, [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state) {
    AddTable(catalog, state,
             Bound(TableSpec{"", "n", "k INTEGER, v VARCHAR, d DOUBLE, z TIMESTAMPTZ", optional_idx(4)}));
  });
}

}

FED_TEST(ScanNarrowsToTheProjectedColumnsAndThePushableConjuncts) {
  Deferred s;
  CheckEq(Joined(s.t.Rows("SELECT name FROM c.t WHERE id > 1 ORDER BY name")), "b;c", "the filtered rows");
  CheckEq(s.world.StreamSql().back(), "SELECT * FROM main.t WHERE (id > 1)",
          "a read of every column in table order stays SELECT * and carries the conjunct");
  CheckEq(s.Wire("SELECT count(*) FROM c.t"), "SELECT id FROM main.t",
          "a read that uses no column asks for the first one");
  CheckEq(s.Wire("SELECT count(*) FROM c.t WHERE id > 1"), "SELECT id FROM main.t WHERE (id > 1)",
          "a filter-only column is the read's projection");
  CheckEq(s.Wire("SELECT sum(amount) FROM c.sales.orders WHERE oid = 3"), "SELECT * FROM sales.orders WHERE (oid = 3)",
          "a namespaced table keeps its qualifier");
  CheckEq(s.Wire("SELECT * FROM c.t ORDER BY id"), "SELECT * FROM main.t",
          "a whole read in table order stays SELECT *");
  CheckEq(s.Wire("SELECT name, id FROM c.t ORDER BY id"), "SELECT \"name\", id FROM main.t",
          "a whole read in another order names its columns");
  Check(s.world.Fragments().empty(), "nothing was pushed as a statement");
}

FED_TEST(ScanRendersEveryPushableFilterKind) {
  Deferred s(AddNulls);
  struct Case {
    string where;
    string rendered;
  };
  const Case cases[] = {
      {"k = 3", "(k = 3)"},
      {"k <> 3", "(k != 3)"},
      {"k < 3", "(k < 3)"},
      {"k <= 3", "(k <= 3)"},
      {"k >= 3", "(k >= 3)"},
      {"3 < k", "(k > 3)"},
      {"v IS NULL", "(v IS NULL)"},
      {"v IS NOT NULL", "(v IS NOT NULL)"},
      {"k IN (1, 4)", "(k IN (1, 4))"},
      {"k NOT IN (1, 4)", "(NOT (k IN (1, 4)))"},
      {"k IN (1, NULL)", "(k IN (1, CAST(NULL AS INTEGER)))"},
      {"NOT (v = 'a')", "(v != 'a')"},
      {"k = 1 OR v = 'd'", "((k = 1) OR (v = 'd'))"},
      {"k > 1 AND v = 'd'", "(k > 1) AND (v = 'd')"},
      {"k BETWEEN 1 AND 3", "(k BETWEEN 1 AND 3)"},
      {"k > 1 AND k < 3", "((k > 1) AND (k < 3))"},
      {"k >= 1 AND k < 4", "((k >= 1) AND (k < 4))"},
      {"d = 0.12345678901234567", "(d = CAST(0.12345678901234566 AS DOUBLE))"},
      {"d < 1e308", "(d < 1e+308)"},
      {"d = 0.0", "(d = CAST(0.0 AS DOUBLE))"},
      {"v = 'o''b'", "(v = 'o''b')"},
      {"(k = 1 AND v = 'a') OR k IS NULL", "(((k = 1) AND (v = 'a')) OR (k IS NULL)) AND ((k = 1) OR (k IS NULL))"},
      {"COALESCE(k, 0) > 1", "(COALESCE(k, 0) > 1)"},
      {"TRY(k = 1)", "TRY((k = 1))"},
  };
  for (const auto &c : cases) {
    s.SameAsRemote("SELECT k, v FROM c.n WHERE " + c.where + " ORDER BY k NULLS FIRST, v NULLS FIRST",
                   "SELECT k, v FROM main.n WHERE " + c.where + " ORDER BY k NULLS FIRST, v NULLS FIRST");
    const auto wire = s.world.StreamSql().back();
    Check(StringUtil::EndsWith(wire, " WHERE " + c.rendered),
          "WHERE " + c.where + " travels as " + c.rendered + ": " + wire);
  }
}

FED_TEST(ScanRendersAZonedTimestampConstantAsAnInstant) {
  Deferred s(AddNulls);
  if (!SessionZone(s.t, "America/Los_Angeles")) {
    return;
  }
  s.SameAsRemote("SELECT k FROM c.n WHERE z > TIMESTAMPTZ '2024-01-02 12:00:00+00' ORDER BY k",
                 "SELECT k FROM main.n WHERE z > TIMESTAMPTZ '2024-01-02 12:00:00+00' ORDER BY k");
  Check(StringUtil::EndsWith(s.world.StreamSql().back(), " WHERE (z > CAST('2024-01-02 12:00:00+00' AS TIMESTAMPTZ))"),
        "the instant travels in UTC whatever the session zone: " + s.world.StreamSql().back());
  SessionZone(s.t, "UTC");
}

FED_TEST(ScanKeepsANulConstantLocal) {
  Deferred s(AddNulls);
  s.SameAsRemote("SELECT k FROM c.n WHERE v = 'a' || chr(0)", "SELECT k FROM main.n WHERE v = 'a' || chr(0)");
  CheckEq(s.world.StreamSql().back(), "SELECT v, k FROM main.n", "a text constant holding a NUL byte stays local");
}

FED_TEST(ScanKeepsAContainerConstantLocal) {
  Deferred s([](TestWorld &world) {
    world.Remote("CREATE TABLE l (k INTEGER, v INTEGER[]); INSERT INTO l VALUES (1, [1, 2]), (2, [3])");
    ExtendDiscover(world, [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state) {
      AddTable(catalog, state, Bound(TableSpec{"", "l", "k INTEGER, v INTEGER[]", optional_idx(2)}));
    });
  });
  s.SameAsRemote("SELECT k FROM c.l WHERE v = [1, 2]", "SELECT k FROM main.l WHERE v = [1, 2]");
  CheckEq(s.world.StreamSql().back(), "SELECT v, k FROM main.l", "a list constant stays local");
}

FED_TEST(ScanDeclinesWhatItCannotRenderAndTheSourceRefuses) {
  Deferred s(AddNulls);
  s.SameAsRemote("SELECT k FROM c.n WHERE k + 1 > 2 ORDER BY k", "SELECT k FROM main.n WHERE k + 1 > 2 ORDER BY k");
  CheckEq(s.world.StreamSql().back(), "SELECT k FROM main.n WHERE (k > 1)",
          "the engine simplifies the arithmetic before the scan sees it, so the comparison travels");
  s.SameAsRemote("SELECT k FROM c.n WHERE abs(k) > 2 ORDER BY k", "SELECT k FROM main.n WHERE abs(k) > 2 ORDER BY k");
  CheckEq(s.world.StreamSql().back(), "SELECT k FROM main.n", "a function over the column stays local");
  s.SameAsRemote("SELECT v FROM c.n WHERE v LIKE 'a%' ORDER BY v", "SELECT v FROM main.n WHERE v LIKE 'a%' ORDER BY v");
  CheckEq(s.world.StreamSql().back(), "SELECT v FROM main.n", "a LIKE stays local");
  s.SameAsRemote("SELECT k FROM c.n WHERE CAST(k AS VARCHAR) = '1'",
                 "SELECT k FROM main.n WHERE CAST(k AS VARCHAR) = '1'");
  CheckEq(s.world.StreamSql().back(), "SELECT k FROM main.n", "a cast column stays local");
  s.SameAsRemote("SELECT k FROM c.n WHERE k > 1 AND v LIKE 'd%'", "SELECT k FROM main.n WHERE k > 1 AND v LIKE 'd%'");
  CheckEq(s.world.StreamSql().back(), "SELECT k, v FROM main.n WHERE (k > 1)",
          "the renderable conjunct travels, the other stays local and keeps its column in the read");
  s.world.expression_refusal = RefusesWhenPrinted<ParsedExpression>("k", "the k column");
  s.SameAsRemote("SELECT k FROM c.n WHERE k > 1 AND v = 'd'", "SELECT k FROM main.n WHERE k > 1 AND v = 'd'");
  CheckEq(s.world.StreamSql().back(), "SELECT k, v FROM main.n WHERE (v = 'd')",
          "a conjunct the source refuses stays local");
  s.world.expression_refusal = nullptr;
}

FED_TEST(ScanNullSemanticsMatchTheSource) {
  Deferred s(AddNulls);
  for (const string where : {"k <> 1", "NOT (k = 1)", "k IN (1, NULL)", "k NOT IN (1, 3)", "v IS NULL OR k = 1",
                             "k IS NOT NULL AND v = 'a'", "NOT (k IN (1, 4))"}) {
    s.SameAsRemote("SELECT count(*) FROM c.n WHERE " + where, "SELECT count(*) FROM main.n WHERE " + where);
    s.SameAsRemote("SELECT k, v FROM c.n WHERE " + where + " ORDER BY k NULLS FIRST, v NULLS FIRST",
                   "SELECT k, v FROM main.n WHERE " + where + " ORDER BY k NULLS FIRST, v NULLS FIRST");
  }
}

FED_TEST(ScanPlanOnlyStatementsReadNothingAndPreparedReadsNarrow) {
  Deferred s;
  const auto before = s.world.StreamSql().size();
  Check(!s.t.Rows("EXPLAIN SELECT name FROM c.t WHERE id > 1").empty(), "EXPLAIN plans the read");
  Check(s.t.Rows("DESCRIBE SELECT name FROM c.t WHERE id > 1").size() == 1, "DESCRIBE binds the read");
  s.t.Query("PREPARE p AS SELECT name FROM c.t WHERE id > ?");
  Check(s.world.StreamSql().size() == before, "EXPLAIN, DESCRIBE and PREPARE opened no read");
  CheckEq(Joined(s.t.Rows("EXECUTE p(1)")), "b;c", "EXECUTE with one value");
  CheckEq(s.world.StreamSql().back(), "SELECT * FROM main.t WHERE (id > 1)",
          "the executed value travels as the conjunct");
  CheckEq(Joined(s.t.Rows("EXECUTE p(2)")), "c", "EXECUTE with another value");
  CheckEq(s.world.StreamSql().back(), "SELECT * FROM main.t WHERE (id > 2)", "and so does the next one");
}

FED_TEST(ScanRepeatsAcrossStatementsSettingsAndConnections) {
  Deferred s;
  const string sql = "SELECT name FROM c.t WHERE id = 2";
  const string wire = "SELECT * FROM main.t WHERE (id = 2)";
  CheckEq(s.Wire(sql), wire, "first run");
  CheckEq(s.Wire(sql), wire, "the same statement again");
  s.t.Query("SET athena_schema_cache_entries = 0");
  CheckEq(s.Wire(sql), wire, "after a SET between statements");
  Connection other(s.t.db);
  const auto before = s.world.StreamSql().size();
  auto result = other.Query(sql);
  Check(!result->HasError() && Joined(RenderRows(*result)) == "b", "a second connection reads the same rows");
  Check(s.world.StreamSql().size() == before + 1 && s.world.StreamSql().back() == wire, "and narrows its read too");
}

FED_TEST(ScanNarrowsEachRemoteSideOfALocalJoin) {
  Deferred s;
  s.t.Query("CREATE TABLE loc AS SELECT * FROM (VALUES (2, 'x'), (3, 'y')) v(id, tag)");
  CheckEq(Joined(s.t.Rows("SELECT r.name, loc.tag FROM loc JOIN c.t r USING (id) WHERE r.id > 2 ORDER BY 1")), "c|y",
          "a local table joined to the remote one");
  CheckEq(s.world.StreamSql().back(), "SELECT * FROM main.t WHERE (id > 2)",
          "the remote side carries its own conjunct and only the columns the join needs");
  CheckEq(s.Wire("SELECT count(*) FROM range(5) g JOIN c.t r ON g.range = r.id WHERE r.id >= 2"),
          "SELECT id FROM main.t WHERE (id >= 2)", "a table function on the other side");
  CheckEq(
      Joined(s.t.Rows("WITH r AS (SELECT id, name FROM c.t WHERE id > 1) SELECT count(*) FROM r JOIN loc USING (id)")),
      "2", "a CTE on the remote side");
  CheckEq(s.world.StreamSql().back(), "SELECT id FROM main.t WHERE (id > 1)",
          "narrows through the CTE to the column the outer query keeps");
  auto two = s.Streams("SELECT count(*) FROM c.t a JOIN c.t b USING (id) WHERE a.id > 1 AND b.name = 'c'");
  Check(two.size() == 2 && AnyContains(two, "SELECT id FROM main.t WHERE (id > 1)") &&
            AnyContains(two, "SELECT * FROM main.t WHERE (id > 1) AND (\"name\" = 'c')"),
        "two reads of one table in one statement each carry their own shape, the key filter on both: " + Joined(two));
  AttachTest(s.t, "c2", "second");
  auto across = s.Streams("SELECT count(*) FROM c.t a JOIN c2.t b USING (id) WHERE a.id > 1 AND b.name = 'c'");
  Check(across.size() == 2 && AnyContains(across, "SELECT id FROM main.t WHERE (id > 1)") &&
            AnyContains(across, "SELECT * FROM main.t WHERE (id > 1) AND (\"name\" = 'c')"),
        "a join across two attached catalogs narrows both sides: " + Joined(across));
  Check(s.world.Fragments().empty(), "no side was pushed as a statement");
}

FED_TEST(ScanLocalFilterStillRunsWhenTheSourceIgnoresTheWhere) {
  Deferred s;
  s.world.stream_override = [&s](const string &) { return s.world.RemoteIpc("SELECT id, name FROM t"); };
  CheckEq(Joined(s.t.Rows("SELECT name FROM c.t WHERE id > 1 ORDER BY name")), "b;c",
          "a source that returns every row still yields the filtered answer");
  CheckEq(s.world.StreamSql().back(), "SELECT * FROM main.t WHERE (id > 1)", "though the WHERE was asked for");
}

FED_TEST(ScanOptimizerSwitchesTurnTheNarrowingOff) {
  Deferred s;
  const string sql = "SELECT count(*) FROM (SELECT id, name FROM c.t WHERE id > 1)";
  CheckEq(s.Wire(sql), "SELECT id FROM main.t WHERE (id > 1)",
          "the optimizer prunes the unused column and pushes the filter");
  s.t.Query("SET disabled_optimizers = 'remote_pushdown,filter_pushdown'");
  CheckEq(s.Wire(sql), "SELECT id FROM main.t", "without filter pushdown the read carries no WHERE");
  s.t.Query("SET disabled_optimizers = 'remote_pushdown,unused_columns'");
  CheckEq(s.Wire(sql), "SELECT * FROM main.t WHERE (id > 1)", "without column pruning every bound column travels");
  NoPushdown(s.t);
  CheckEq(s.Scalar(sql), "2", "and the answer is the same throughout");
  s.t.Query("PRAGMA disable_optimizer");
  CheckEq(s.Wire("SELECT count(*) FROM c.t"), "SELECT id FROM main.t",
          "with the optimizer off a counting read still asks for one column");
  s.t.Query("PRAGMA enable_optimizer");
  const string materialized =
      "WITH r AS MATERIALIZED (SELECT id, name FROM c.t) SELECT (SELECT count(*) FROM r WHERE id > 1) + (SELECT "
      "count(*) FROM r WHERE id > 2) + (SELECT count(*) FROM range(1))";
  auto streams = s.Streams(materialized);
  Check(streams.size() == 1 && Contains(streams[0], "WHERE"),
        "a materialized CTE's references push their filters into its one read: " + Joined(streams));
  s.t.Query("SET disabled_optimizers = 'filter_pushdown,cte_filter_pusher'");
  CheckEq(s.Wire(materialized), "SELECT id FROM main.t",
          "the documented switch keeps every WHERE local while the projection still narrows");
  CheckEq(s.Scalar(materialized), "4", "with the same answer");
  NoPushdown(s.t);
}

FED_TEST(ScanFilterSettingKeepsTheWhereLocal) {
  Deferred s;
  const string sql = "SELECT count(*) FROM c.t WHERE id > 1";
  s.t.Query("SET athena_enable_filter_pushdown = false");
  CheckEq(s.Wire(sql), "SELECT id FROM main.t", "with the setting off the read carries no WHERE");
  CheckEq(s.Scalar(sql), "2", "and DuckDB applies the filter");
  Connection other(s.t.db);
  auto reads = s.world.StreamSql().size();
  auto result = other.Query(sql);
  Check(!result->HasError() && s.world.StreamSql().size() == reads + 1 &&
            s.world.StreamSql().back() == "SELECT id FROM main.t WHERE (id > 1)",
        "a second connection still pushes its conjunct: " + Joined(s.world.StreamSql()));
  s.t.Query("EXPLAIN " + sql);
  s.t.Query("PREPARE p AS SELECT count(*) FROM c.t WHERE id > ?");
  CheckEq(s.t.Scalar("EXECUTE p(1)"), "2", "EXECUTE answers");
  CheckEq(s.world.StreamSql().back(), "SELECT id FROM main.t", "without a WHERE while the setting is off");
  s.t.Query("SET athena_enable_filter_pushdown = true");
  CheckEq(s.t.Scalar("EXECUTE p(1)"), "2", "EXECUTE after the SET answers");
  CheckEq(s.world.StreamSql().back(), "SELECT id FROM main.t WHERE (id > 1)", "planned again, with the conjunct");
  s.t.Query("SET athena_enable_filter_pushdown = false");
  CheckEq(s.t.Scalar("EXECUTE p(1)"), "2", "EXECUTE after turning the setting off again answers");
  CheckEq(s.world.StreamSql().back(), "SELECT id FROM main.t", "without the conjunct");
  s.t.Query("SET athena_enable_filter_pushdown = true");
  CheckEq(s.Wire(sql), "SELECT id FROM main.t WHERE (id > 1)", "and the next statement carries it too");
}

FED_TEST(ScanSettingsGovernTheirOwnPath) {
  Deferred s;
  Pushdown(s.t);
  s.t.Query("SET athena_enable_filter_pushdown = false");
  CheckEq(Joined(s.t.Rows("SELECT name FROM c.t WHERE id > 1 ORDER BY id")), "b;c", "a pushed statement answers");
  CheckEq(s.world.LastFragmentSql(), "SELECT \"name\" FROM main.t WHERE (id > 1) ORDER BY id",
          "and keeps its WHERE whatever the filter setting says");
  s.t.Query("SET athena_enable_remote_pushdown = false");
  AttachTest(s.t, "d");
  s.t.Query("SET athena_enable_filter_pushdown = true");
  const auto fragments = s.world.Fragments().size();
  CheckEq(s.Wire("SELECT count(*) FROM d.t WHERE id > 1"), "SELECT id FROM main.t WHERE (id > 1)",
          "on a catalog attached with whole-statement pushdown off the scan carries the conjunct");
  Check(s.world.Fragments().size() == fragments, "and no fragment ships");
}

FED_TEST(ScanPlanCopiesReadTheTableWholeAndAnswer) {
  Deferred s;
  const string twice =
      "WITH r AS NOT MATERIALIZED (SELECT name FROM c.t) SELECT (SELECT count(*) FROM r), (SELECT min(name) FROM r)";
  auto streams = s.Streams(twice);
  CheckEq(Joined(s.t.Rows(twice)), "3|a", "a CTE over one column read twice answers");
  Check(streams.size() == 2 && streams[0] == "SELECT * FROM main.t" && streams[1] == "SELECT * FROM main.t",
        "each copy of the plan reads the table whole: " + Joined(streams));
  const string filtered =
      "WITH r AS NOT MATERIALIZED (SELECT id, name FROM c.t) SELECT (SELECT count(*) FROM r WHERE name = 'c') + "
      "(SELECT count(*) FROM r)";
  streams = s.Streams(filtered);
  CheckEq(s.Scalar(filtered), "4", "a filter on one reference only is applied to that reference");
  Check(!AnyContains(streams, "WHERE"), "no copy carries a conjunct: " + Joined(streams));
  streams = s.Streams("SELECT name, sum(id) OVER (PARTITION BY name) FROM c.t WHERE id > 0 ORDER BY 1");
  CheckEq(Joined(s.t.Rows("SELECT name, sum(id) OVER (PARTITION BY name) FROM c.t WHERE id > 0 ORDER BY 1")),
          "a|1;b|2;c|3", "a window over the read answers");
  Check(streams.size() == 2 && AnyContains(streams, "SELECT * FROM main.t WHERE (id > 0)") &&
            AnyContains(streams, "SELECT * FROM main.t"),
        "the window self-join keeps the narrowed original and reads its copy whole: " + Joined(streams));
}

FED_TEST(ScanWholeStatementPushdownIsUnchanged) {
  Deferred s;
  Pushdown(s.t);
  const auto fragments = s.world.Fragments().size();
  CheckEq(Joined(s.t.Rows("SELECT name FROM c.t WHERE id > 1 ORDER BY id")), "b;c", "the pushed statement answers");
  Check(s.world.Fragments().size() == fragments + 1, "one fragment for the whole statement");
  CheckEq(s.world.LastFragmentSql(), "SELECT \"name\" FROM main.t WHERE (id > 1) ORDER BY id",
          "the whole statement is still the fragment");
  CheckEq(s.world.StreamSql().back(), s.world.LastFragmentSql(), "and it is what the stream reads");
}

FED_TEST(ScanCastsANarrowedIntegerArrivalAndRefusesTheRest) {
  Deferred s;
  s.world.stream_override = [&s](const string &) { return s.world.RemoteIpc("SELECT 3000000000::BIGINT AS id"); };
  auto error = s.t.QueryError("SELECT id FROM c.t WHERE id = 1");
  Check(Contains(error, "column 'id' arrives as BIGINT but the scan was planned with INTEGER") &&
            Contains(error, "3000000000"),
        "a value outside the planned width is a cast error naming the column and both types: " + error);
  CheckEq(s.t.Described("c.t"), "id|BIGINT;name|VARCHAR", "the entry adopted the arrived width before the rows");
  CheckEq(Joined(s.t.Rows("SELECT id, typeof(id) FROM c.t")), "3000000000|BIGINT",
          "so the rerun plans BIGINT and reads the value");
  s.world.stream_override = [&s](const string &) { return s.world.RemoteIpc("SELECT 1::INTEGER AS id, 'a' AS name"); };
  error = s.t.QueryError("SELECT id FROM c.t WHERE id = 1");
  Check(Contains(error, "the result has 2 columns, but the scan was planned with 1"),
        "a wider arrival than the narrowed read asked for is refused: " + error);
}

FED_TEST(ScanWithoutADeferredReadStaysWhole) {
  Deferred s([](TestWorld &world) {
    world.Remote(
        "CREATE TYPE mood AS ENUM ('sad', 'ok'); CREATE TABLE e (k INTEGER, m mood); INSERT INTO e VALUES (1, 'ok')");
    ExtendDiscover(world, [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state) {
      AddTable(catalog, state, Bound(TableSpec{"", "e", "k INTEGER, m ENUM('sad', 'ok')", optional_idx(1)}));
    });
  });
  CheckEq(s.Wire("SELECT k FROM c.e WHERE k = 1"), "SELECT k, CAST(m AS VARCHAR) AS m FROM main.e",
          "a table read whole at bind keeps its whole projection and no WHERE");
  s.world.declared_schema = false;
  CheckEq(s.Wire("SELECT name FROM c.t WHERE id = 1"), "SELECT * FROM main.t",
          "a source that opens its read at bind is read whole");
}

FED_TEST(ScanRendersAConstantOfEachRegistryTypeOrKeepsItLocal) {
  const auto renderable = TravellingConstantTypes();
  const auto known = KnownArrowTypes();
  const auto table = [](LogicalTypeId id) { return "w" + std::to_string(static_cast<int>(id)); };
  Deferred s([&table](TestWorld &world) {
    for (const auto id : RegistryTypes()) {
      const string columns = "k INTEGER, v " + SampleOf(id).ToString();
      world.Remote("CREATE TABLE " + table(id) + " (" + columns + "); INSERT INTO " + table(id) + " VALUES (1, " +
                   SampleLiteral(id) + "), (2, NULL)");
      ExtendDiscover(world, [=](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state) {
        AddTable(catalog, state, Bound(TableSpec{"", table(id), columns, optional_idx(2)}));
      });
    }
  });
  for (const auto id : RegistryTypes()) {
    const string read = "SELECT k FROM c." + table(id) + " WHERE ";
    Check(s.Streams(read + "k = 1").size() == 1, "the first read types " + table(id) + " in one stream");
    const bool deferred = Contains(s.Wire(read + "k = 1"), " WHERE ");
    const auto before = s.world.StreamSql().size();
    CheckEq(Joined(s.t.Rows(read + "v = " + SampleLiteral(id))), "1",
            "the filter on " + SampleOf(id).ToString() + " keeps the matching row, wherever it runs");
    const auto streams = s.world.StreamSql();
    Check(streams.size() == before + 1, "one table read for the filtered " + table(id));
    const auto wire = streams.back();
    const char *whole = "undeclarable column, table read whole";
    const string verdict = Contains(wire, " WHERE (v = ") ? "travels" : deferred ? "stays local" : whole;
    const string expected = !known.count(id) ? whole : renderable.count(id) ? "travels" : "stays local";
    CheckEq(verdict, expected, "the v = constant filter on a " + SampleOf(id).ToString() + " column: " + wire);
  }
}
