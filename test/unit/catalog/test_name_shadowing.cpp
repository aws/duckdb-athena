// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "duckdb/common/string_util.hpp"
#include "duckdb/function/replacement_scan.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "engine/engine_compat.hpp"
#include "engine/remote_names.hpp"
#include "test_source.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

struct Shadowed {
  FedTestDB t;
  TestWorld world;
  explicit Shadowed(const string &extra = "") {
    world.Install(t);
    StandardWorld(world);
    for (const char *sql :
         {"CREATE SCHEMA other", "CREATE TABLE other.t (id INTEGER, name VARCHAR)",
          "INSERT INTO other.t VALUES (7, 'x'), (8, 'y')", "CREATE TABLE sales.v (id INTEGER)",
          "INSERT INTO sales.v VALUES (41), (42)", "CREATE TABLE \"Mixed Case\" (id INTEGER)",
          "INSERT INTO \"Mixed Case\" VALUES (5)", "CREATE TABLE \"select\" (id INTEGER)",
          "INSERT INTO \"select\" VALUES (6)", "CREATE SCHEMA \"my schema\"",
          "CREATE TABLE \"my schema\".\"my table\" (id INTEGER)", "INSERT INTO \"my schema\".\"my table\" VALUES (9)",
          "CREATE TABLE \"my table\" (id INTEGER)", "INSERT INTO \"my table\" VALUES (99)",
          "CREATE TABLE sales (sales INTEGER)", "INSERT INTO sales VALUES (3)"}) {
      world.Remote(sql);
    }
    ExtendDiscover(world, [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state) {
      AddTable(catalog, state, TableSpec{"other", "t", "id INTEGER, name VARCHAR", optional_idx(2)});
      AddTable(catalog, state, TableSpec{"sales", "v", "id INTEGER", optional_idx(2)});
      AddTable(catalog, state, TableSpec{"", "Mixed Case", "id INTEGER", optional_idx(1)});
      AddTable(catalog, state, TableSpec{"", "select", "id INTEGER", optional_idx(1)});
      AddTable(catalog, state, TableSpec{"my schema", "my table", "id INTEGER", optional_idx(1)});
      AddTable(catalog, state, TableSpec{"", "my table", "id INTEGER", optional_idx(1)});
      AddTable(catalog, state, TableSpec{"", "sales", "sales INTEGER", optional_idx(1)});
    });
    AttachTest(t, "c", "src", extra);
  }

  string Native(const duckdb::vector<string> &setup, const string &sql) {
    Connection native(*world.remote_db);
    native.Query("BEGIN");
    const auto answer = NativeAnswer(native, setup, sql, "c");
    native.Query("ROLLBACK");
    return answer;
  }
  string Native(const string &sql) { return Native({}, sql); }

  duckdb::vector<string> Streams(const std::function<void()> &body) {
    const auto before = world.StreamSql().size();
    body();
    auto all = world.StreamSql();
    return duckdb::vector<string>(all.begin() + static_cast<std::ptrdiff_t>(before), all.end());
  }
  string LastFragment() { return world.LastFragmentSql(); }
  string LastShipped() {
    auto shipped = world.Shipped();
    return shipped.empty() ? string() : shipped.back().sql;
  }
  string Refusal(const string &sql) {
    auto result = t.con.Query(sql);
    return result->HasError() ? result->GetError() : string();
  }
  string Resolve(const string &sql) {
    string rendered;
    t.InTransaction([&](ClientContext &context) {
      auto parser = FederationBuiltinParser();
      parser.ParseQuery(sql);
      SplitRemoteCatalogNames(GetFedCatalog(context, "c"), *parser.statements[0], &context);
      rendered = parser.statements[0]->ToString();
    });
    return rendered;
  }
  void NothingShippedSince(idx_t before) {
    Check(world.Shipped().size() == before, "nothing was shipped: " + LastShipped());
  }
};

void ShadowCurrentDateWithASessionMacro(Shadowed &s) {
  s.t.Query("CREATE TABLE localonly AS SELECT DATE '1999-01-01' AS d");
  s.t.Query("CREATE MACRO current_date() AS (SELECT max(d) FROM localonly)");
  CheckEq(s.t.Scalar("SELECT current_date"), "1999-01-01", "the keyword can bind a session macro");
}

void NoBareName(const duckdb::vector<string> &wires, const string &bare, const string &what) {
  for (const auto &wire : wires) {
    Check(!Contains(wire, "FROM " + bare + " ") && !Contains(wire, "FROM " + bare + ")") &&
              !StringUtil::EndsWith(wire, "FROM " + bare),
          what + ": a bare " + bare + " reached the wire: " + wire);
  }
}

}

FED_TEST(ShadowCteNamedLikeATableReadsTheTable) {
  Shadowed s;
  s.t.Query("CALL enable_logging('athena')");
  const string sql = "WITH t AS (SELECT 999 AS id, 'cte' AS name) SELECT * FROM c.t ORDER BY id";
  CheckEq(s.Native(sql), "1|a;2|b;3|c", "DuckDB alone reads the table c.t names, not the CTE");
  const auto fragments = s.world.Fragments().size();
  const auto streams =
      s.Streams([&] { CheckEq(RowsOf(s.t.con, sql), "1|a;2|b;3|c", "the extension answers as DuckDB alone"); });
  Check(s.world.Fragments().size() == fragments, "no whole-statement fragment carried the two names as one");
  Check(AnyContains(LogLines(s.t, "Athena query: pushdown declined"), "pushdown declined on c"),
        "the decline names the catalog without statement content: " +
            Joined(LogLines(s.t, "Athena query: pushdown declined")));
  NoBareName(streams, "t", "the table scan");
  CheckEq(RowsOf(s.t.con, "WITH t AS (SELECT 999 AS id, 'cte' AS name) SELECT * FROM t"), "999|cte",
          "a bare t is the CTE here as in DuckDB alone");
  const string nested =
      "SELECT * FROM (WITH t AS (SELECT 999 AS id, 'cte' AS name) SELECT * FROM c.t) AS x ORDER BY id";
  CheckEq(s.Native(nested), "1|a;2|b;3|c", "DuckDB alone reads the table for a CTE declared inside a derived table");
  const auto nested_streams =
      s.Streams([&] { CheckEq(RowsOf(s.t.con, nested), "1|a;2|b;3|c", "and so does the extension"); });
  Check(s.world.Fragments().size() == fragments, "the nested shape is not shipped whole either");
  NoBareName(nested_streams, "t", "the nested shape's table scan");
  const string own_body = "WITH t AS (SELECT * FROM c.t) SELECT * FROM t ORDER BY id";
  CheckEq(s.Native(own_body), "1|a;2|b;3|c", "DuckDB alone lets a CTE body read the table it is named after");
  CheckEq(RowsOf(s.t.con, own_body), "1|a;2|b;3|c", "and so does the extension");
  CheckEq(s.LastFragment(), "WITH t AS (SELECT * FROM main.t) SELECT * FROM t ORDER BY id",
          "the body names the table with its database and the statement reads the CTE");
}

FED_TEST(ShadowCteNamedLikeATableInAWriteIsRefusedBeforeShipping) {
  Shadowed s;
  const string insert = "WITH t AS (SELECT 999 AS id, 'cte' AS name) INSERT INTO c.t SELECT * FROM c.t";
  CheckEq(s.Native(insert), "3", "DuckDB alone inserts the three table rows, not the CTE row");
  const auto error = s.Refusal(insert);
  Check(Contains(error, "CTE named t") && Contains(error, "Name the database, as c.<database>.t"),
        "the INSERT is refused for the name both relations would share: " + error);
  CheckEq(s.LastShipped(), "", "nothing was shipped for the known case");
  for (const char *sql : {"WITH t AS (SELECT 1 AS id) DELETE FROM c.t WHERE id IN (SELECT id FROM c.t)",
                          "WITH t AS (SELECT 1 AS id) UPDATE c.t SET name = 'z' WHERE id IN (SELECT id FROM c.t)",
                          "WITH t AS (SELECT 1 AS id) MERGE INTO c.t USING c.t AS src ON c.t.id = src.id WHEN MATCHED "
                          "THEN DELETE"}) {
    const auto refused = s.Refusal(sql);
    Check(Contains(refused, "CTE named t"), string(sql) + " is refused rather than shipped: " + refused);
  }
  s.t.Query("CALL enable_logging('athena')");
  for (const char *sql : {"INSERT INTO c.t WITH t AS (SELECT 999 AS id, 'cte' AS name) SELECT * FROM c.t",
                          "INSERT INTO c.t SELECT * FROM (WITH t AS (SELECT 999 AS id, 'cte' AS name) SELECT * FROM "
                          "c.t) AS x"}) {
    const auto declines = LogLines(s.t, "Athena query: pushdown declined").size();
    const auto refused = s.Refusal(sql);
    const auto lines = LogLines(s.t, "Athena query: pushdown declined");
    Check(Contains(refused, "INSERT cannot run on catalog \"c\"") && lines.size() == declines + 1 &&
              Contains(lines.back(), "pushdown declined on c"),
          string(sql) + " keeps the write here, declined for the CTE it reads: " + refused + " | " +
              (lines.empty() ? string() : lines.back()));
  }
  Check(s.world.Shipped().empty(), "nothing was shipped");
  CheckEq(RowsOf(s.t.con, "SELECT * FROM c.t ORDER BY id"), "1|a;2|b;3|c", "the table is unchanged");
}

FED_TEST(ShadowCteNamedLikeAnInsertTargetShips) {
  Shadowed s;
  const string into_shadowed = "WITH t AS (SELECT 999 AS id, 'cte' AS name) INSERT INTO c.t SELECT * FROM t";
  CheckEq(s.Native(into_shadowed), "1", "DuckDB alone inserts the CTE row into the table named like it");
  CheckEq(s.t.Scalar(into_shadowed), "1", "an INSERT target cannot be a CTE, so this shape ships");
  CheckEq(s.LastShipped(), "WITH t AS (SELECT 999 AS id, 'cte' AS \"name\") INSERT INTO main.t SELECT * FROM t",
          "the target is named with its database and the source stays the CTE");
  CheckEq(RowsOf(s.t.con, "SELECT * FROM c.t ORDER BY id"), "1|a;2|b;3|c;999|cte",
          "the CTE row landed, as DuckDB alone");
  const string aliased = "WITH t AS (SELECT 998 AS id, 'alias' AS name) INSERT INTO c.t AS x SELECT * FROM t";
  CheckEq(s.Native(aliased), "1", "DuckDB alone inserts the CTE row through an aliased target named like the CTE");
  CheckEq(s.Refusal(aliased), "", "an aliased INSERT target is never a CTE either, so this shape is not refused");
  Check(Contains(s.LastShipped(), "INSERT INTO main.t "),
        "the aliased target is named with its database: " + s.LastShipped());
  CheckEq(RowsOf(s.t.con, "SELECT * FROM c.t ORDER BY id"), "1|a;2|b;3|c;998|alias;999|cte",
          "the aliased shape's CTE row landed too");
}

FED_TEST(ShadowCteNamedLikeATableInADdlBodyIsRefusedBeforeShipping) {
  Shadowed s;
  for (const char *sql :
       {"CREATE VIEW c.sales.v2 AS WITH t AS (SELECT 1 AS id, 'x' AS name) SELECT * FROM c.t",
        "CREATE TABLE c.sales.copied AS WITH t AS (SELECT 1 AS id, 'x' AS name) SELECT * FROM c.t",
        "CREATE VIEW c.sales.v3 AS SELECT * FROM (WITH t AS (SELECT 1 AS id, 'x' AS name) SELECT * FROM c.t) AS x",
        "CREATE TABLE c.sales.copied AS SELECT * FROM c.sales.orders, (WITH t AS (SELECT 1 AS id) SELECT * FROM c.t) "
        "AS "
        "x"}) {
    const auto error = s.Refusal(sql);
    Check(Contains(error, "CTE named t") && Contains(error, "Name the database, as c.<database>.t"),
          string(sql) + " is refused for the name both relations would share: " + error);
  }
  Check(s.world.Shipped().empty(), "nothing was shipped");
  s.t.Query("CREATE VIEW c.sales.v2 AS SELECT * FROM c.t");
  CheckEq(s.LastShipped(), "CREATE VIEW sales.v2 AS SELECT * FROM main.t;",
          "a view body names its table with its database");
}

FED_TEST(ShadowDerivedTableAliasNamedLikeATable) {
  Shadowed s;
  const string nested = "SELECT * FROM (SELECT * FROM c.t) AS t ORDER BY id";
  CheckEq(RowsOf(s.t.con, nested), s.Native(nested),
          "a derived table aliased like the table it reads answers as DuckDB alone");
  CheckEq(s.LastFragment(), "SELECT * FROM (SELECT * FROM main.t) AS t ORDER BY id",
          "the table inside the derived table is named with its database");
  const string suffix_alias = "SELECT src.id FROM c.t AS src ORDER BY src.id";
  CheckEq(s.Native(suffix_alias), "1;2;3", "DuckDB alone reads through an alias that ends in the catalog's letter");
  CheckEq(RowsOf(s.t.con, suffix_alias), "1;2;3", "and so does the extension");
  const string twice = "SELECT * FROM (SELECT 999 AS id) AS t JOIN c.t USING (id)";
  Check(Contains(s.Native(twice), "ERROR"), "DuckDB alone refuses two relations named t");
  const auto twice_refused = s.Refusal(twice);
  Check(Contains(twice_refused, "Ambiguous reference to t") || Contains(twice_refused, "Duplicate alias"),
        "and so does the extension, for the two relations named t: " + twice_refused);
}

FED_TEST(ShadowUseSelectsATableTheDefaultDatabaseAlsoHas) {
  Shadowed s;
  for (const char *sql : {"SELECT * FROM t ORDER BY id", "SELECT * FROM c.t ORDER BY id"}) {
    CheckEq(s.Native({"USE c.other"}, sql), "7|x;8|y", string("DuckDB alone reads other.t for ") + sql);
    s.t.Query("USE c.other");
    CheckEq(RowsOf(s.t.con, sql), "7|x;8|y", string("the selected schema's table answers for ") + sql);
    CheckEq(s.LastFragment(), "SELECT * FROM other.t ORDER BY id", "and travels named with the selected schema");
    s.t.Query("USE memory");
  }
  CheckEq(RowsOf(s.t.con, "SELECT * FROM c.t ORDER BY id"), "1|a;2|b;3|c", "without USE the catalog default answers");
  CheckEq(s.LastFragment(), "SELECT * FROM main.t ORDER BY id", "named with its database");
  Check(Contains(s.Native({"USE c.other"}, "SELECT * FROM c.v"), "ERROR"),
        "DuckDB alone finds no c.v under USE c.other");
  s.t.Query("USE c.other");
  CheckEq(RowsOf(s.t.con, "SELECT * FROM c.v ORDER BY id"), "1;2;3",
          "a two-part name found only in main reads main's relation, where the surviving bare name binds");
  CheckEq(s.LastFragment(), "SELECT * FROM main.v ORDER BY id", "and travels named with main");
  s.t.Query("USE memory");
}

FED_TEST(ShadowLocalTableNamedLikeTheRemoteOne) {
  Shadowed s;
  s.t.Query("CREATE TABLE t (id INTEGER, name VARCHAR)");
  s.t.Query("INSERT INTO t VALUES (100, 'local')");
  s.t.Query("CREATE TEMP TABLE tt AS SELECT 2 AS id");
  CheckEq(RowsOf(s.t.con, "SELECT * FROM c.t ORDER BY id"), "1|a;2|b;3|c",
          "the remote table answers past the local one");
  CheckEq(s.LastFragment(), "SELECT * FROM main.t ORDER BY id", "named with its database on the wire");
  CheckEq(RowsOf(s.t.con, "SELECT * FROM t"), "100|local",
          "the bare name is the local table, as DuckDB alone binds it");
  const auto streams = s.Streams([&] {
    CheckEq(RowsOf(s.t.con, "SELECT name FROM c.t JOIN tt USING (id)"), "b", "a join with a temp table runs here");
  });
  Check(!streams.empty() && AnyContains(streams, "FROM main.t"),
        "the remote side of the join is scanned by its database");
  NoBareName(streams, "t", "the join's table scan");
}

FED_TEST(ShadowQuotedAndMixedCaseNamesKeepTheirQuotes) {
  Shadowed s;
  CheckEq(RowsOf(s.t.con, "SELECT * FROM c.\"Mixed Case\""), "5", "a mixed-case table answers");
  CheckEq(s.LastFragment(), "SELECT * FROM main.\"Mixed Case\"", "and travels quoted with its database");
  CheckEq(RowsOf(s.t.con, "SELECT * FROM c.\"select\""), "6", "a table named like a keyword answers");
  CheckEq(s.LastFragment(), "SELECT * FROM main.\"select\"", "and travels quoted with its database");
  CheckEq(RowsOf(s.t.con, "SELECT * FROM c.T ORDER BY ID"), "1|a;2|b;3|c", "an upper-case spelling answers");
  CheckEq(s.LastFragment(), "SELECT * FROM main.T ORDER BY ID", "and keeps its spelling behind the database");
}

FED_TEST(ShadowNamesNeedingQuotesAfterStripping) {
  Shadowed s;
  CheckEq(s.Native({"USE c.\"my schema\""}, "SELECT * FROM \"my table\""), "9",
          "DuckDB alone reads the selected schema");
  s.t.Query("USE c.\"my schema\"");
  CheckEq(RowsOf(s.t.con, "SELECT * FROM \"my table\""), "9", "the selected schema's table answers, not main's");
  CheckEq(s.LastFragment(), "SELECT * FROM \"my schema\".\"my table\"", "both parts travel quoted");
  s.t.Query("USE memory");
  CheckEq(RowsOf(s.t.con, "SELECT * FROM c.\"my table\""), "99", "without USE the catalog default's table answers");
  CheckEq(s.LastFragment(), "SELECT * FROM main.\"my table\"", "quoted behind its database");
  const auto bare_ddl = s.Refusal("CREATE TABLE c.\"new table\" (id INTEGER)");
  Check(Contains(bare_ddl, "Name the database, as c.<database>.\"new table\""),
        "a bare DDL target that needs quotes is quoted in the remedy: " + bare_ddl);
}

FED_TEST(ShadowColumnOrSchemaNamedLikeATable) {
  Shadowed s;
  CheckEq(RowsOf(s.t.con, "SELECT sales FROM c.sales"), "3",
          "a table named like a schema, with a column named like itself");
  CheckEq(s.LastFragment(), "SELECT sales FROM main.sales", "travels as the table in its database");
  CheckEq(RowsOf(s.t.con, "SELECT sales.sales FROM c.sales"), "3", "the column qualified by its table answers");
  Check(Contains(s.LastFragment(), "FROM main.sales"), "and the table is named with its database: " + s.LastFragment());
  CheckEq(RowsOf(s.t.con, "SELECT sum(amount) FROM c.sales.orders"), "12", "the schema's own table still answers");
  CheckEq(s.LastFragment(), "SELECT sum(amount) FROM sales.orders", "as the three-part name always did");
}

FED_TEST(ShadowViewNamedLikeTheSelectedSchemasTable) {
  Shadowed s;
  CheckEq(s.Native({"USE c.sales"}, "SELECT * FROM v ORDER BY id"), "41;42", "DuckDB alone reads the table sales.v");
  s.t.Query("USE c.sales");
  CheckEq(RowsOf(s.t.con, "SELECT * FROM v ORDER BY id"), "41;42",
          "the selected schema's table answers, not main's view");
  CheckEq(s.LastFragment(), "SELECT * FROM sales.v ORDER BY id", "named with the selected schema");
  s.t.Query("USE memory");
  CheckEq(RowsOf(s.t.con, "SELECT * FROM c.v ORDER BY id"), "1;2;3", "the view in the catalog default still answers");
  CheckEq(s.LastFragment(), "SELECT * FROM main.v ORDER BY id", "named with its database");
}

FED_TEST(ShadowTwoAttachmentsNamingTheSameTable) {
  Shadowed s;
  AttachTest(s.t, "d", "src2");
  const auto before = s.world.Fragments().size();
  CheckEq(RowsOf(s.t.con, "SELECT count(*) FROM c.t UNION ALL SELECT count(*) FROM d.t"), "3;3",
          "each attachment answers");
  auto fragments = s.world.Fragments();
  Check(fragments.size() == before + 2 && fragments[before].sql == fragments[before + 1].sql &&
            Contains(fragments[before].sql, "FROM main.t"),
        "each side ships its own fragment naming the table with its database: " + fragments.back().sql);
  const auto streams = s.Streams([&] {
    CheckEq(s.t.Scalar("SELECT count(*) FROM c.t JOIN d.t USING (id)"), "3", "a join across attachments runs here");
  });
  Check(streams.size() == 2, "two table scans, one per attachment");
  for (const auto &stream : streams) {
    CheckEq(stream, "SELECT * FROM main.t", "each scan names the table with its database");
  }
}

FED_TEST(ShadowPreparedStatementsResolveNamesAtEachExecute) {
  Shadowed s;
  s.t.Query("PREPARE p AS SELECT * FROM c.t WHERE id > $1 ORDER BY id");
  for (const char *execute : {"EXECUTE p(1)", "EXECUTE p(2)"}) {
    const auto streams = s.Streams([&] {
      CheckEq(RowsOf(s.t.con, execute), string(execute) == "EXECUTE p(1)" ? "2|b;3|c" : "3|c",
              "a prepared read answers");
    });
    Check(
        !streams.empty() && AnyContains(streams, "FROM main.t"),
        string(execute) + " scans the table by its database, since this source takes no parameter: " + Joined(streams));
    NoBareName(streams, "t", execute);
  }
  s.t.Query("PREPARE q AS WITH t AS (SELECT 999 AS id, 'cte' AS name) SELECT * FROM c.t WHERE id > $1 ORDER BY id");
  const auto shadowed = s.Streams([&] {
    CheckEq(RowsOf(s.t.con, "EXECUTE q(0)"), "1|a;2|b;3|c",
            "a prepared read of a table shadowed by a CTE answers as DuckDB alone");
  });
  NoBareName(shadowed, "t", "the prepared shadowed read");
  const string prepare = "PREPARE r AS SELECT * FROM t ORDER BY id";
  const auto native = s.Native({"USE c.other", prepare, "USE c.main"}, "EXECUTE r");
  s.t.Query("USE c.other");
  s.t.Query(prepare);
  s.t.Query("USE c.main");
  CheckEq(RowsOf(s.t.con, "EXECUTE r"), native,
          "a USE between PREPARE and EXECUTE binds the bare name as DuckDB alone does");
  s.t.Query("USE memory");
  const auto streams = s.Streams(
      [&] { CheckEq(RowsOf(s.t.con, "EXECUTE p(0)"), "1|a;2|b;3|c", "after USE the prepared read answers"); });
  NoBareName(streams, "t", "the prepared read");
  Check(Contains(s.LastFragment(), "FROM main.t"), "and names the table with its database: " + s.LastFragment());
}

FED_TEST(ShadowScanRouteNamesEveryTableWithItsDatabase) {
  Shadowed s;
  NoPushdown(s.t);
  CheckEq(RowsOf(s.t.con, "SELECT * FROM c.t ORDER BY id"), "1|a;2|b;3|c", "a whole-table read answers");
  CheckEq(s.world.StreamSql().back(), "SELECT * FROM main.t", "the scan names the table with its database");
  CheckEq(s.t.Scalar("SELECT count(*) FROM c.v"), "3", "a view reads its backing entry");
  CheckEq(s.world.StreamSql().back(), "SELECT * FROM main.v", "named with its database");
  CheckEq(RowsOf(s.t.con, "SELECT * FROM c.\"Mixed Case\""), "5", "a quoted name answers");
  CheckEq(s.world.StreamSql().back(), "SELECT * FROM main.\"Mixed Case\"", "and stays quoted behind its database");
  s.t.Query("USE c.other");
  CheckEq(RowsOf(s.t.con, "SELECT * FROM t ORDER BY id"), "7|x;8|y", "the selected schema's table answers");
  CheckEq(s.world.StreamSql().back(), "SELECT * FROM other.t", "named with the selected schema");
  s.t.Query("USE memory");
}

FED_TEST(ShadowStatementLifecycle) {
  Shadowed s;
  const string sql = "WITH t AS (SELECT 999 AS id, 'cte' AS name) SELECT * FROM c.t ORDER BY id";
  CheckEq(Joined(s.t.Rows("DESCRIBE " + sql)), "id|INTEGER|YES|PRI|NULL|NULL;name|VARCHAR|YES|NULL|NULL|NULL",
          "DESCRIBE binds the table's columns, not the CTE's");
  const auto before = s.world.Fragments().size();
  Check(!s.t.Query("EXPLAIN " + sql)->HasError() && s.world.Fragments().size() == before,
        "EXPLAIN plans the read on this side and ships no fragment");
  for (const char *zone : {"UTC", "America/Los_Angeles"}) {
    SessionZone(s.t, zone);
    CheckEq(RowsOf(s.t.con, sql), "1|a;2|b;3|c", string("the same statement answers again after SET TimeZone ") + zone);
  }
  Check(s.world.Fragments().size() == before, "none of the repeats shipped a fragment");
  const auto streams = s.Streams([&] {
    CheckEq(s.t.Scalar("WITH t AS (SELECT 999 AS id) SELECT (SELECT count(*) FROM c.t) + (SELECT count(*) FROM c.t)"),
            "6", "two reads of the table in one statement both read the table");
    CheckEq(s.t.Scalar("WITH t AS (SELECT 999 AS id) SELECT count(*) FROM c.t AS l JOIN c.t AS r USING (id)"), "3",
            "a self-join of the table under the CTE's name reads the table twice");
  });
  Check(streams.size() == 4, "each read is its own table scan: " + Joined(streams));
  NoBareName(streams, "t", "the two-scan statements");
  s.t.Query("PREPARE lifecycle AS " + sql);
  CheckEq(RowsOf(s.t.con, "EXECUTE lifecycle"), "1|a;2|b;3|c", "a prepared shadowed read answers");
  SessionZone(s.t, "UTC");
  CheckEq(RowsOf(s.t.con, "EXECUTE lifecycle"), "1|a;2|b;3|c", "and again after a SET between the executions");
  Check(s.world.Fragments().size() == before, "the prepared read never shipped the two names as one");
}

FED_TEST(ShadowViewBodyBindingInDuckDBAlone) {
  DuckDB oracle(nullptr);
  Connection native(oracle);
  for (const char *sql :
       {"ATTACH ':memory:' AS c", "ATTACH ':memory:' AS d", "CREATE SCHEMA c.sales", "CREATE SCHEMA c.other",
        "CREATE TABLE c.t AS SELECT 1 AS id", "CREATE TABLE c.other.t AS SELECT 7 AS id",
        "CREATE TABLE c.other.ot AS SELECT 4 AS id", "CREATE TABLE t AS SELECT 100 AS id",
        "CREATE TABLE localonly AS SELECT 300 AS id", "CREATE TEMP TABLE tt AS SELECT 2 AS id",
        "CREATE TEMP TABLE ot AS SELECT 3 AS id", "CREATE TABLE d.t2 AS SELECT 5 AS id"}) {
    auto result = native.Query(sql);
    Check(!result->HasError(), string("DuckDB alone runs ") + sql + ": " + result->GetError());
  }
  struct Cell {
    const char *view;
    const char *body;
    const char *rows;
  };
  for (const auto &cell :
       {Cell{"c.sales.v1", "SELECT * FROM t", "100"}, Cell{"c.sales.v2", "SELECT * FROM c.t", "100"},
        Cell{"c.sales.v3", "SELECT * FROM memory.main.t", "100"}, Cell{"c.sales.v4", "SELECT * FROM temp.tt", "2"},
        Cell{"c.sales.v5", "SELECT * FROM d.t2", "5"}, Cell{"c.other.v6", "SELECT * FROM t", "7"},
        Cell{"c.other.v7", "SELECT * FROM ot", "3"}, Cell{"c.sales.v8", "SELECT * FROM main.localonly", "300"},
        Cell{"c.sales.v9", "SELECT * FROM c.main.t", "1"}}) {
    auto created = native.Query(string("CREATE VIEW ") + cell.view + " AS " + cell.body);
    Check(!created->HasError(), string(cell.view) + ": " + created->GetError());
    CheckEq(Joined(RenderRows(*native.Query(string("SELECT * FROM ") + cell.view))), cell.rows,
            string("DuckDB alone reads a view over ") + cell.body + " in " + cell.view);
  }
  CheckEq(Joined(RenderRows(*native.Query("SELECT sql FROM duckdb_views() WHERE view_name = 'v2'"))),
          "CREATE VIEW sales.v2 AS SELECT * FROM t;", "DuckDB alone drops the view's own catalog from its body");
  native.Query("CREATE SCHEMA c.d");
  auto ambiguous = native.Query("CREATE VIEW c.sales.v10 AS SELECT * FROM c.d.t2");
  Check(ambiguous->HasError() && Contains(ambiguous->GetError(), "Ambiguous reference"),
        "DuckDB alone reports a database of c named like an attached database ambiguous: " + ambiguous->GetError());
}

FED_TEST(ShadowViewBodyOverASessionRelationIsRefusedBeforeShipping) {
  Shadowed s;
  s.t.Query("CREATE TABLE t (id INTEGER, name VARCHAR)");
  const auto before = s.world.Shipped().size();
  idx_t serial = 0;
  for (const char *body :
       {"SELECT * FROM t", "SELECT * FROM t AS renamed", "SELECT * FROM (SELECT * FROM t) AS x",
        "WITH w AS (SELECT * FROM t) SELECT * FROM w", "SELECT * FROM c.sales.orders AS o JOIN t ON o.oid = t.id",
        "SELECT id FROM c.main.t UNION ALL SELECT id FROM t", "SELECT id FROM c.main.t WHERE id IN (SELECT id FROM t)",
        "SELECT (SELECT max(id) FROM t) AS m FROM c.main.t", "SELECT * FROM c.t",
        "SELECT id FROM c.main.t WHERE EXISTS (SELECT 1 FROM t)",
        "SELECT id FROM c.main.t ORDER BY (SELECT max(id) FROM t)",
        "SELECT id FROM c.main.t GROUP BY id HAVING id > (SELECT min(id) FROM t)",
        "SELECT id FROM c.main.t INTERSECT SELECT id FROM t", "SELECT id FROM c.main.t EXCEPT SELECT id FROM t",
        "WITH RECURSIVE r AS (SELECT id FROM t UNION ALL SELECT id + 1 FROM r WHERE id < 2) SELECT * FROM r"}) {
    const auto name = "c.sales.vloc" + std::to_string(++serial);
    for (const auto &sql :
         {"CREATE VIEW " + name + " AS " + body, "CREATE OR REPLACE VIEW " + name + "r AS " + body,
          "CREATE VIEW IF NOT EXISTS " + name + "i AS " + body, "CREATE VIEW " + name + "c (a) AS " + body,
          "EXPLAIN CREATE VIEW " + name + "e AS " + body}) {
      const auto error = s.Refusal(sql);
      Check(Contains(error, "which binds to the table memory.main.t here") &&
                Contains(error,
                         "as c.<database>.t, or create the view through athena_query in Athena's own SQL; to "
                         "read this session's, create the view outside catalog \"c\""),
            sql + " is refused naming the session's table: " +
                (error.empty() ? "accepted, shipped: " + s.LastShipped() : error));
    }
  }
  s.NothingShippedSince(before);
}

FED_TEST(ShadowViewBodyOverASessionRelationOfAnyKindIsRefused) {
  Shadowed s;
  for (const char *sql : {"CREATE TEMP TABLE tt AS SELECT 2 AS id", "CREATE VIEW lv AS SELECT 3 AS id",
                          "CREATE TEMP TABLE v AS SELECT 4 AS id", "CREATE TABLE localonly AS SELECT 5 AS id",
                          "CREATE TABLE t (id INTEGER)", "CREATE TABLE orders (id INTEGER)"}) {
    s.t.Query(sql);
  }
  const auto before = s.world.Shipped().size();
  idx_t serial = 0;
  for (const auto &refused : duckdb::vector<std::pair<string, string>>{
           {"SELECT * FROM tt", "reads tt or c.tt, which binds to the table \"temp\".main.tt here"},
           {"SELECT * FROM lv", "reads lv or c.lv, which binds to the view memory.main.lv here"},
           {"SELECT * FROM v", "reads v or c.v, which binds to the table \"temp\".main.v here"},
           {"SELECT * FROM main.v", "reads main.v or c.main.v, which binds to the table \"temp\".main.v here"},
           {"SELECT * FROM c.main.v", "reads main.v or c.main.v, which binds to the table \"temp\".main.v here"},
           {"SELECT * FROM orders", "reads orders or c.orders, which binds to the table memory.main.orders here"},
           {"SELECT * FROM main.localonly",
            "reads main.localonly or c.main.localonly, which binds to the table memory.main.localonly here"}}) {
    const auto error = s.Refusal("CREATE VIEW c.sales.vr" + std::to_string(++serial) + " AS " + refused.first);
    Check(Contains(error, refused.second) && Contains(error, "athena_query"),
          refused.first + " is refused with a remedy that works: " + (error.empty() ? s.LastShipped() : error));
  }
  const auto own = s.Refusal("CREATE VIEW c.other.vown AS SELECT * FROM t");
  Check(Contains(own, "reads t or c.t, which binds to the table memory.main.t here"),
        "a session table named like the view database's own table is refused, as the session and a CTAS read the "
        "session's: " +
            (own.empty() ? s.LastShipped() : own));
  s.NothingShippedSince(before);
  s.t.Query("CREATE VIEW c.sales.vsys AS SELECT schema_name FROM information_schema.schemata");
  CheckEq(s.LastShipped(), "CREATE VIEW sales.vsys AS SELECT schema_name FROM information_schema.schemata;",
          "a system schema, which the source has too, ships as written");
}

FED_TEST(ShadowViewBodyNamingADatabaseAttachedHereIsRefused) {
  Shadowed s;
  for (const char *sql :
       {"CREATE TABLE t (id INTEGER)", "CREATE TEMP TABLE tt AS SELECT 2 AS id", "ATTACH ':memory:' AS d",
        "CREATE TABLE d.t AS SELECT 5 AS id", "ATTACH ':memory:' AS sales",
        "CREATE TABLE sales.main.widgets AS SELECT 1 AS id", "CREATE TABLE sales.main.orders AS SELECT 9 AS id"}) {
    s.t.Query(sql);
  }
  const auto before = s.world.Shipped().size();
  idx_t serial = 0;
  for (const auto &refused : duckdb::vector<std::pair<string, string>>{
           {"memory.main.t", "reads memory.main.t, and memory names a database attached here"},
           {"memory.t", "reads memory.t, and memory names a database attached here"},
           {"temp.main.tt", "reads \"temp\".main.tt, and \"temp\" names a database attached here"},
           {"temp.tt", "reads \"temp\".tt, and \"temp\" names a database attached here"},
           {"d.t", "reads d.t, and d names a database attached here"},
           {"d.main.t", "reads d.main.t, and d names a database attached here"},
           {"sales.main.orders", "reads sales.main.orders, and sales names a database attached here"},
           {"sales.widgets", "reads sales.widgets, and sales names a database attached here"},
           {"c.sales.orders", "reads sales.orders, and sales names a database attached here"}}) {
    const auto error =
        s.Refusal("CREATE VIEW c.other.vd" + std::to_string(++serial) + " AS SELECT * FROM " + refused.first);
    Check(Contains(error, refused.second) && Contains(error, "as c.<database>.") &&
              Contains(error, "create the view outside catalog \"c\""),
          refused.first + " is refused: " + (error.empty() ? s.LastShipped() : error));
  }
  s.NothingShippedSince(before);
}

FED_TEST(ShadowViewBodyBindsTheViewsDatabaseFirst) {
  Shadowed s;
  for (const auto &cell : duckdb::vector<std::pair<string, string>>{
           {"CREATE VIEW c.other.vown AS SELECT * FROM t", "CREATE VIEW other.vown AS SELECT * FROM other.t;"},
           {"CREATE VIEW c.sales.vbare AS SELECT * FROM v", "CREATE VIEW sales.vbare AS SELECT * FROM sales.v;"},
           {"CREATE VIEW c.sales.vo AS SELECT * FROM orders", "CREATE VIEW sales.vo AS SELECT * FROM sales.orders;"},
           {"CREATE VIEW c.sales.vrem AS SELECT * FROM c.main.t", "CREATE VIEW sales.vrem AS SELECT * FROM main.t;"},
           {"CREATE VIEW c.sales.vmain AS SELECT * FROM main.t", "CREATE VIEW sales.vmain AS SELECT * FROM main.t;"},
           {"CREATE VIEW c.sales.vcte AS WITH t AS (SELECT 1 AS id) SELECT * FROM t",
            "CREATE VIEW sales.vcte AS WITH t AS (SELECT 1 AS id) SELECT * FROM t;"}}) {
    s.t.Query(cell.first);
    CheckEq(s.LastShipped(), cell.second, cell.first + " ships as DuckDB binds the view body");
  }
  s.t.Query("CREATE VIEW c.sales.vafter AS SELECT * FROM t");
  CheckEq(s.LastShipped(), "CREATE VIEW sales.vafter AS SELECT * FROM main.t;",
          "a name the view's search path does not bind keeps the catalog's default database, where DuckDB alone "
          "finds no table");
}

FED_TEST(ShadowViewBodyFirstPartNamingTheCatalogOrOneOfItsDatabasesShips) {
  Shadowed s;
  s.world.Remote("CREATE SCHEMA memory.\"temp\"");
  s.world.Remote("CREATE TABLE memory.\"temp\".x (id INTEGER)");
  ExtendDiscover(s.world, [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state) {
    AddTable(catalog, state, TableSpec{"temp", "x", "id INTEGER", optional_idx(0)});
  });
  AttachTest(s.t, "sales", "src3");
  s.t.Query("CREATE VIEW sales.sales.vself AS SELECT * FROM sales.sales.orders");
  CheckEq(s.LastShipped(), "CREATE VIEW sales.vself AS SELECT * FROM sales.orders;",
          "a catalog named like its database reads that database, where DuckDB alone reports the name ambiguous");
  s.t.Query("DETACH sales");
  s.t.Query("ATTACH ':memory:' AS sales");
  AttachTest(s.t, "c2", "src4");
  for (const auto &cell :
       duckdb::vector<std::pair<string, string>>{{"CREATE VIEW c.other.vcollide AS SELECT * FROM c.sales.orders",
                                                  "CREATE VIEW other.vcollide AS SELECT * FROM sales.orders;"},
                                                 {"CREATE VIEW c.other.vtempdb AS SELECT * FROM c.\"temp\".x",
                                                  "CREATE VIEW other.vtempdb AS SELECT * FROM \"temp\".x;"},
                                                 {"CREATE VIEW c.other.vsys AS SELECT schema_name FROM "
                                                  "system.information_schema.schemata",
                                                  "CREATE VIEW other.vsys AS SELECT schema_name FROM "
                                                  "\"system\".information_schema.schemata;"}}) {
    const auto error = s.Refusal(cell.first);
    Check(!Contains(error, "names a database attached here"), cell.first + " is not refused here: " + error);
    CheckEq(s.LastShipped(), cell.second,
            "a first part naming a database of the catalog or the system catalog ships as written");
  }
}

FED_TEST(ShadowViewBodyOtherFederationAliasesAreSessionDependencies) {
  Shadowed s;
  AttachTest(s.t, "c2", "src2");
  s.world.Remote("ATTACH ':memory:' AS c2");
  s.world.Remote("CREATE TABLE c2.main.t AS SELECT 999 AS id");
  CheckEq(RowsOf(s.t.con, "SELECT id FROM c2.main.t ORDER BY id"), "1;2;3",
          "the attachment alias and the source catalog identify different data");
  const auto before = s.world.Shipped().size();
  for (const char *name : {"c2.t", "c2.main.t"}) {
    const auto sql = string("CREATE VIEW c.sales.vother AS SELECT * FROM ") + name;
    Check(Contains(s.Refusal(sql), "names a database attached here"), "a view cannot store another attachment's alias");
    CheckThrows([&] { s.Resolve(sql); }, "names a database attached here",
                "the shared resolver also refuses the other attachment");
  }
  s.NothingShippedSince(before);
  s.t.Query("DETACH c2");
  s.t.Query("CREATE VIEW c.sales.vother AS SELECT * FROM c2.main.t");
  Connection stored(*s.world.remote_db);
  CheckEq(RowsOf(stored, "SELECT * FROM sales.vother"), "999",
          "an unbound source catalog name still reads the source's data");
}

FED_TEST(ShadowViewBodyTableFunctionsUseTheirOwnNamespace) {
  Shadowed s;
  s.t.Query("CREATE TABLE localonly AS SELECT 555 AS id");
  s.t.Query("CREATE MACRO range(n) AS 555");
  s.t.Query("CREATE VIEW c.sales.vrange AS SELECT * FROM range(2)");
  Connection stored(*s.world.remote_db);
  CheckEq(RowsOf(stored, "SELECT * FROM sales.vrange"), "0;1", "a scalar macro does not shadow a table function");
  s.t.Query("CREATE MACRO range(n) AS TABLE SELECT id AS range FROM localonly");
  const auto before = s.world.Shipped().size();
  const string sql = "CREATE VIEW c.sales.vbad AS SELECT * FROM range(2)";
  CheckEq(RowsOf(s.t.con, "SELECT * FROM range(2)"), "555", "the table macro binds in table position");
  Check(Contains(s.Refusal(sql), "session table macro"), "the local table macro cannot be stored remotely");
  CheckThrows([&] { s.Resolve(sql); }, "session table macro", "the direct resolver checks table macros");
  s.NothingShippedSince(before);
  s.t.Query("DROP MACRO TABLE range");
  s.t.Query("CREATE MACRO abs(n) AS 555");
  CheckThrows([&] { s.Resolve("CREATE VIEW sales.vbad AS SELECT * FROM range(abs(-2))"); }, "session scalar macro",
              "table function arguments retain scalar binding");
  s.t.Query("DROP MACRO abs");
  CheckEq(s.Resolve("CREATE VIEW sales.vgood AS SELECT * FROM range(abs(-2))"),
          "CREATE VIEW sales.vgood AS SELECT * FROM \"range\"(abs(-2));",
          "ordinary table functions remain usable through the direct resolver");
}

FED_TEST(ShadowViewBodyDynamicRelationsAreRefusedAtTheResolver) {
  Shadowed s;
  s.t.Query("CREATE TABLE t AS SELECT 555 AS id");
  const auto before = s.world.Shipped().size();
  for (const char *call : {"query_table('t')", "query_table(['t'])", "query('SELECT * FROM t')"}) {
    const auto sql = string("CREATE VIEW sales.vdynamic AS SELECT * FROM ") + call;
    CheckThrows([&] { s.Resolve(sql); }, "expands relations during binding",
                "hidden relations cannot bypass the direct view-body check");
  }
  s.NothingShippedSince(before);
}

FED_TEST(ShadowViewBodyTimeTravelExpressionsAreChecked) {
  Shadowed s;
  s.t.Query("CREATE TABLE localonly AS SELECT 555 AS id");
  s.t.Query("CREATE MACRO abs(x) AS 555");
  const string prefix = "CREATE VIEW sales.vat AS SELECT * FROM main.t AT (VERSION => ";
  CheckThrows([&] { s.Resolve(prefix + "abs(-1))"); }, "session scalar macro",
              "time travel expressions check scalar dependencies");
  CheckThrows([&] { s.Resolve(prefix + "(SELECT max(id) FROM localonly))"); }, "memory.main.localonly",
              "time travel subqueries check relation dependencies");
  s.t.Query("DROP MACRO abs");
  Check(Contains(s.Resolve(prefix + "abs(-1))"), "AT (VERSION => abs(-1))"),
        "an unshadowed time travel expression remains shippable");
  Check(s.world.Shipped().empty(), "direct validation never submits a query");
}

FED_TEST(ShadowViewBodyRecursiveKeyExpressionsAreChecked) {
  Shadowed s;
  const string body =
      "WITH RECURSIVE r(k,v) USING KEY(k,max(abs(v)) AS v) AS "
      "(VALUES(1,-10) UNION ALL SELECT k+1,v+1 FROM r WHERE k<3) SELECT * FROM r ORDER BY k";
  s.t.Query("CREATE MACRO abs(x) AS 555");
  CheckEq(RowsOf(s.t.con, body), "1|555;2|555;3|555", "recursive key arguments bind session macros");
  const auto before = s.world.Shipped().size();
  Check(Contains(s.Refusal("CREATE VIEW c.sales.vkey AS " + body), "session scalar macro"),
        "recursive key expressions are checked before submission");
  CheckThrows([&] { s.Resolve("CREATE VIEW sales.vkey AS " + body); }, "session scalar macro",
              "the direct resolver also checks recursive key expressions");
  s.NothingShippedSince(before);
  s.t.Query("DROP MACRO abs");
  s.t.Query("CREATE VIEW c.sales.vkey AS " + body);
  Connection stored(*s.world.remote_db);
  CheckEq(RowsOf(stored, "SELECT * FROM sales.vkey"), "1|10;2|9;3|8",
          "unshadowed recursive key expressions preserve the stored answer");
}

FED_TEST(ShadowViewBodyImplicitValueFunctionsInRecursiveKeysAreChecked) {
  Shadowed s;
  const string body =
      "WITH RECURSIVE r(k,v) USING KEY(k,max(current_date) AS v) AS "
      "(VALUES(1,DATE '2001-01-01') UNION ALL SELECT k+1,v FROM r WHERE k<2) SELECT * FROM r";
  s.t.Query("CREATE MACRO current_date() AS DATE '1999-01-01'");
  CheckEq(RowsOf(s.t.con, body + " ORDER BY k"), "1|1999-01-01;2|1999-01-01",
          "recursive key expressions can bind implicit session macros");
  const auto before = s.world.Shipped().size();
  const auto sql = "CREATE VIEW c.sales.vkeyvalue AS " + body;
  Check(Contains(s.Refusal(sql), "recursive USING KEY expressions"),
        "an implicit session macro in a recursive key is refused");
  CheckThrows([&] { s.Resolve(sql); }, "recursive USING KEY expressions",
              "direct validation checks the independent recursive key scope");
  s.NothingShippedSince(before);
  s.t.Query("DROP MACRO current_date");
  s.t.Query(sql);
  Connection stored(*s.world.remote_db);
  CheckEq(RowsOf(stored, "SELECT count(*) FROM sales.vkeyvalue WHERE v = current_date"), "2",
          "unshadowed implicit functions in recursive keys preserve the stored answer");
}

FED_TEST(ShadowViewBodyImplicitValueFunctionsCannotHideASessionMacro) {
  Shadowed s;
  ShadowCurrentDateWithASessionMacro(s);
  const auto before = s.world.Shipped().size();
  for (const char *body : {"SELECT current_date AS d", "SELECT (SELECT current_date) AS d",
                           "WITH w AS (SELECT current_date AS d) SELECT * FROM w"}) {
    const auto sql = string("CREATE VIEW c.sales.vdate AS ") + body;
    Check(Contains(s.Refusal(sql), "session scalar macro"), "implicit value functions cannot hide a session macro");
    CheckThrows([&] { s.Resolve(sql); }, "session scalar macro", "the direct resolver checks implicit calls");
  }
  s.NothingShippedSince(before);
  s.t.Query("DROP MACRO current_date");
  s.t.Query("CREATE VIEW c.sales.vdate AS SELECT current_date AS d");
  Connection stored(*s.world.remote_db);
  CheckEq(RowsOf(stored, "SELECT d = current_date FROM sales.vdate"), "true", "the built-in remains usable");
}

FED_TEST(ShadowViewBodyColumnsTakePrecedenceOverASessionMacro) {
  Shadowed s;
  ShadowCurrentDateWithASessionMacro(s);
  s.t.Query(
      "CREATE VIEW c.sales.vcolumn AS "
      "SELECT current_date FROM (SELECT DATE '2001-01-01' AS current_date)");
  s.t.Query("CREATE VIEW c.sales.valias AS SELECT DATE '2002-01-01' AS current_date, current_date AS d");
  Connection stored(*s.world.remote_db);
  CheckEq(RowsOf(stored, "SELECT * FROM sales.vcolumn"), "2001-01-01", "a real column takes precedence");
  CheckEq(RowsOf(stored, "SELECT d FROM sales.valias"), "2002-01-01", "an earlier alias takes precedence");
  s.t.Query(
      "CREATE VIEW c.sales.vcte AS WITH w(current_date) AS (SELECT DATE '2003-01-01') "
      "SELECT a.current_date FROM w a JOIN w b USING(current_date)");
  CheckEq(RowsOf(stored, "SELECT * FROM sales.vcte"), "2003-01-01", "CTE output aliases keep their native scope");
  s.world.Remote("CREATE TABLE main.dated AS SELECT DATE '2004-01-01' AS current_date");
  ExtendDiscover(s.world, [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state) {
    AddTable(catalog, state, TableSpec{"", "dated", "current_date DATE", optional_idx(1)});
  });
  s.t.Query("DETACH c");
  AttachTest(s.t, "c", "src");
  s.t.Query("CREATE VIEW c.sales.vdated AS SELECT current_date FROM c.main.dated");
  CheckEq(RowsOf(stored, "SELECT * FROM sales.vdated"), "2004-01-01",
          "source table metadata preserves column precedence without expanding the macro");
  s.t.Query("CREATE VIEW c.sales.vcorrelated AS SELECT (SELECT d.current_date) FROM c.main.dated d");
  CheckEq(RowsOf(stored, "SELECT * FROM sales.vcorrelated"), "2004-01-01",
          "qualified correlated columns remain usable");
}

FED_TEST(ShadowViewBodySqlValueKeywordsCheckTheirMappedFunction) {
  Shadowed s;
  s.t.Query("CREATE MACRO get_current_timestamp() AS TIMESTAMPTZ '1999-01-01 00:00:00+00'");
  CheckThrows([&] { s.Resolve("CREATE VIEW sales.vmapped AS SELECT current_timestamp AS ts"); }, "session scalar macro",
              "SQL value keywords check their mapped function name");
  CheckThrows(
      [&] { s.Resolve("CREATE VIEW sales.vmapped AS SELECT * FROM main.t AT (TIMESTAMP => current_timestamp)"); },
      "session scalar macro", "time travel binds SQL value functions without a row scope");
  s.t.Query("DROP MACRO get_current_timestamp");
}

FED_TEST(ShadowViewBodyBindsTheSessionsCurrentState) {
  Shadowed s;
  for (const char *sql : {"ATTACH ':memory:' AS x2", "CREATE TABLE x2.main.t AS SELECT 1 AS id", "USE x2"}) {
    s.t.Query(sql);
  }
  auto error = s.Refusal("CREATE VIEW c.sales.vx AS SELECT * FROM t");
  Check(Contains(error, "reads t or c.t, which binds to the table x2.main.t here"),
        "USE of another attachment binds its table: " + (error.empty() ? s.LastShipped() : error));
  s.t.Query("USE memory");
  Connection other(s.t.db);
  other.Query("CREATE TABLE t AS SELECT 1 AS id");
  error = s.Refusal("CREATE VIEW c.sales.vy AS SELECT * FROM t");
  Check(Contains(error, "which binds to the table memory.main.t here"),
        "a table another connection committed binds here too: " + (error.empty() ? s.LastShipped() : error));
  s.t.Query("CREATE TEMP TABLE t AS SELECT 2 AS id");
  s.t.Query("ATTACH ':memory:' AS x3");
  s.t.Query("SET search_path = 'memory.main,x3.main'");
  s.t.Query("DETACH x3");
  error = s.Refusal("CREATE VIEW c.sales.vz AS SELECT * FROM t");
  Check(Contains(error, "the search path names x3, which is not attached here"),
        "a search path naming a detached database is refused, where DuckDB alone cannot bind the name either: " +
            (error.empty() ? s.LastShipped() : error));
  s.t.Query("RESET search_path");
  Check(Contains(s.Refusal("CREATE VIEW c.sales.vz AS SELECT * FROM t"), "binds to the table \"temp\".main.t"),
        "with the search path reset the temp table binds again");
}

unique_ptr<TableRef> ClientObjectScan(ClientContext &, ReplacementScanInput &input, optional_ptr<ReplacementScanData>) {
  if (input.table_name != "t" && input.table_name != "orders") {
    return nullptr;
  }
  return make_uniq<SubqueryRef>(FederationParseSelect("SELECT 999 AS id"));
}

FED_TEST(ShadowViewBodyOverAClientObjectIsRefusedBeforeShipping) {
  Shadowed s;
  DBConfig::GetConfig(s.t.Instance()).replacement_scans.emplace_back(&ClientObjectScan);
  CheckEq(RowsOf(s.t.con, "SELECT * FROM t"), "999", "the session reads its client object named t");
  const auto before = s.world.Shipped().size();
  for (const char *sql :
       {"CREATE VIEW c.sales.vdf AS SELECT * FROM t", "CREATE VIEW c.sales.vdf2 AS SELECT * FROM orders",
        "CREATE VIEW c.sales.vdf3 AS SELECT * FROM main.t", "CREATE VIEW c.sales.vdf4 AS SELECT * FROM sales.orders",
        "CREATE VIEW c.sales.vdf5 AS SELECT * FROM c.main.t"}) {
    const auto error = s.Refusal(sql);
    Check(Contains(error, "which this session reads as a client-side object such as a data frame") &&
              Contains(error, "athena_query"),
          string(sql) + " is refused: " + (error.empty() ? "accepted, shipped: " + s.LastShipped() : error));
  }
  s.NothingShippedSince(before);
  s.t.Query("CREATE VIEW c.other.vremote AS SELECT * FROM c.sales.v");
  CheckEq(s.LastShipped(), "CREATE VIEW other.vremote AS SELECT * FROM sales.v;",
          "a catalog table with no session replacement still ships");
}

FED_TEST(ShadowViewBodyOverAQualifiedSessionRelationIsRefusedBeforeShipping) {
  Shadowed s;
  s.t.Query("CREATE TABLE t AS SELECT 555 AS id, 'local' AS name");
  s.t.Query("CREATE SCHEMA sales");
  s.t.Query("CREATE VIEW sales.orders AS SELECT 555 AS oid, 999 AS amount");
  CheckEq(RowsOf(s.t.con, "SELECT * FROM main.t"), "555|local", "the session reads its schema-qualified table");
  CheckEq(RowsOf(s.t.con, "SELECT * FROM sales.orders"), "555|999", "the session reads its schema-qualified view");
  const auto before = s.world.Shipped().size();
  idx_t serial = 0;
  for (const char *body :
       {"SELECT * FROM main.t", "SELECT * FROM c.main.t", "SELECT * FROM sales.orders", "SELECT * FROM c.sales.orders",
        "SELECT * FROM (SELECT * FROM main.t) AS x", "WITH w AS (SELECT * FROM sales.orders) SELECT * FROM w"}) {
    const auto name = "c.other.vqualified" + std::to_string(++serial);
    for (const auto &sql :
         {"CREATE VIEW " + name + " AS " + body, "CREATE OR REPLACE VIEW " + name + " AS " + body,
          "CREATE VIEW IF NOT EXISTS " + name + " AS " + body, "EXPLAIN CREATE VIEW " + name + " AS " + body}) {
      const auto error = s.Refusal(sql);
      Check(Contains(error, "outside that catalog") && Contains(error, "athena_query"),
            sql + " refuses the session binding before shipping: " + error);
    }
  }
  s.NothingShippedSince(before);
  s.t.Query("DROP TABLE t");
  s.t.Query("DROP VIEW sales.orders");
  s.t.Query("CREATE VIEW c.other.vqualified AS SELECT * FROM c.main.t");
  CheckEq(s.LastShipped(), "CREATE VIEW other.vqualified AS SELECT * FROM main.t;",
          "the explicitly named remote table ships once the session collision is gone");
  Connection stored(*s.world.remote_db);
  auto rows = stored.Query("SELECT * FROM other.vqualified ORDER BY id");
  Check(!rows->HasError(), "the source reads its stored view: " + rows->GetError());
  CheckEq(Joined(RenderRows(*rows)), "1|a;2|b;3|c", "the stored view reads the remote rows");
}

FED_TEST(ShadowTableFreeViewDoesNotResolveADetachedSearchPath) {
  Shadowed s;
  s.t.Query("ATTACH ':memory:' AS detached");
  s.t.Query("SET search_path = 'memory.main,detached.main'");
  s.t.Query("DETACH detached");
  for (const char *sql :
       {"CREATE VIEW c.sales.vconstant AS SELECT 1 AS id", "CREATE OR REPLACE VIEW c.sales.vconstant AS SELECT 2 AS id",
        "CREATE VIEW IF NOT EXISTS c.sales.vconstant AS SELECT 3 AS id",
        "CREATE VIEW c.sales.vcteconstant AS WITH w AS (SELECT 4 AS id) SELECT * FROM w",
        "CREATE VIEW c.sales.vscalarconstant AS SELECT (SELECT 5) AS id"}) {
    s.t.Query(sql);
  }
  s.t.Query("RESET search_path");
  Connection stored(*s.world.remote_db);
  for (const auto &expected :
       duckdb::vector<std::pair<string, string>>{{"vconstant", "2"}, {"vcteconstant", "4"}, {"vscalarconstant", "5"}}) {
    auto rows = stored.Query("SELECT * FROM sales." + expected.first);
    Check(!rows->HasError(), "the source reads " + expected.first + ": " + rows->GetError());
    CheckEq(Joined(RenderRows(*rows)), expected.second, "the table-free view stores its intended body");
  }
}

FED_TEST(ShadowViewBodyResolverChecksQualifiedNamesDirectly) {
  Shadowed s;
  const string sql = "CREATE VIEW sales.vdirect AS SELECT * FROM main.t";
  s.t.Query("CREATE TABLE t AS SELECT 555 AS id");
  CheckThrows([&] { s.Resolve(sql); }, "which binds to the table memory.main.t here",
              "the resolver refuses a qualified session binding without a pushdown caller");
  s.t.Query("DROP TABLE t");
  CheckEq(s.Resolve(sql), sql + ";", "the resolver returns a shippable body once the collision is gone");
  s.t.Query("ATTACH ':memory:' AS detached");
  s.t.Query("SET search_path = 'memory.main,detached.main'");
  s.t.Query("DETACH detached");
  CheckEq(s.Resolve("CREATE VIEW sales.vdirect AS SELECT 1 AS id"), "CREATE VIEW sales.vdirect AS SELECT 1 AS id;",
          "the direct resolver accepts a body that needs no catalog lookup");
  CheckThrows([&] { s.Resolve(sql); }, "the search path names detached, which is not attached here",
              "the direct resolver still refuses a table lookup against a detached path");
  s.t.Query("RESET search_path");
  s.t.Query("CREATE SCHEMA localns");
  s.t.Query("CREATE SCHEMA localns.subns");
  s.t.Query("CREATE TABLE localns.subns.t AS SELECT 555 AS id");
  const string nested = "CREATE VIEW sales.vdirect AS SELECT * FROM localns.subns.t";
  CheckThrows([&] { s.Resolve(nested); }, "which binds to the table memory.localns.subns.t here",
              "the resolver refuses a nested session schema directly");
  s.t.Query("DROP TABLE localns.subns.t");
  CheckEq(s.Resolve(nested), nested + ";", "an unbound remote catalog-qualified name is preserved");
  s.t.Query("CREATE MACRO abs(x) AS 555");
  const string macro = "CREATE VIEW sales.vdirect AS SELECT abs(-1) AS id";
  CheckThrows([&] { s.Resolve(macro); }, "session scalar macro memory.main.abs",
              "the resolver refuses a session macro directly");
  s.t.Query("DROP MACRO abs");
  CheckEq(s.Resolve(macro), macro + ";", "the built-in scalar function remains shippable");
  Check(s.world.Shipped().empty(), "resolving names alone never ships a statement");
}

FED_TEST(ShadowViewBodyRecurringCteUsesItsOwnScope) {
  Shadowed s;
  s.t.Query("CREATE SCHEMA recurring");
  s.t.Query("CREATE TABLE recurring.cnt AS SELECT 555 AS i");
  const string recursive =
      "WITH RECURSIVE cnt(i) USING KEY(i) AS (SELECT 1 UNION SELECT max(i)+1 FROM recurring.cnt HAVING max(i)<2) "
      "SELECT * FROM cnt";
  CheckEq(RowsOf(s.t.con, recursive), "1;2", "the recurring reference reads accumulated CTE rows");
  s.t.Query("CREATE VIEW c.sales.vrec AS " + recursive);
  s.t.Query(
      "CREATE VIEW c.sales.vqualifiedrec AS WITH RECURSIVE cnt(i) USING KEY(i) AS "
      "(SELECT 1 UNION SELECT max(i)+1 FROM memory.recurring.cnt HAVING max(i)<2) SELECT * FROM cnt");
  Connection stored(*s.world.remote_db);
  CheckEq(RowsOf(stored, "SELECT * FROM sales.vrec"), "1;2", "the stored view keeps the recurring CTE reference");
  CheckEq(RowsOf(stored, "SELECT * FROM sales.vqualifiedrec"), "1;2",
          "an attachment qualifier also leaves the recurring CTE binding intact");
  const auto before = s.world.Shipped().size();
  for (const string &body :
       duckdb::vector<string>{"SELECT * FROM recurring.cnt", "WITH cnt AS (SELECT 1 AS i) SELECT * FROM recurring.cnt",
                              "WITH RECURSIVE cnt(i) USING KEY(i) AS (SELECT * FROM recurring.cnt UNION "
                              "SELECT i+1 FROM cnt WHERE i<2) SELECT * FROM cnt",
                              recursive + " UNION ALL SELECT * FROM recurring.cnt"}) {
    Check(Contains(s.Refusal("CREATE VIEW c.sales.vbad AS " + body), "memory.recurring.cnt"),
          "a recurring schema outside the recursive branch still names the local table: " + body);
  }
  s.NothingShippedSince(before);
}

FED_TEST(ShadowViewBodyNestedLocalSchemasAreRefused) {
  Shadowed s;
  for (const char *sql : {"CREATE SCHEMA localns", "CREATE SCHEMA localns.subns", "CREATE SCHEMA localns.subns.deep",
                          "CREATE TABLE localns.subns.t AS SELECT 555 AS id",
                          "CREATE VIEW localns.subns.deep.v AS SELECT * FROM localns.subns.t"}) {
    s.t.Query(sql);
  }
  CheckEq(RowsOf(s.t.con, "SELECT * FROM localns.subns.deep.v"), "555", "nested schemas resolve locally");
  const auto before = s.world.Shipped().size();
  for (const char *name : {"localns.subns.t", "localns.subns.deep.v", "memory.localns.subns.t"}) {
    Check(Contains(s.Refusal(string("CREATE VIEW c.sales.vnested AS SELECT * FROM ") + name), "outside that catalog"),
          string("the local nested relation is refused: ") + name);
  }
  s.NothingShippedSince(before);
  s.t.Query("DROP VIEW localns.subns.deep.v");
  s.t.Query("DROP TABLE localns.subns.t");
  s.world.Remote("CREATE SCHEMA localns");
  s.world.Remote("CREATE SCHEMA localns.subns");
  s.world.Remote("CREATE TABLE localns.subns.t AS SELECT 111 AS id");
  s.t.Query("CREATE VIEW c.sales.vnested AS SELECT * FROM localns.subns.t");
  Connection stored(*s.world.remote_db);
  CheckEq(RowsOf(stored, "SELECT * FROM sales.vnested"), "111", "an unambiguous nested source reference ships");
}

FED_TEST(ShadowViewBodySessionScalarMacrosAreRefused) {
  Shadowed s;
  s.t.Query("CREATE TABLE localonly AS SELECT 555 AS id");
  s.t.Query("CREATE MACRO abs(x) AS (SELECT max(id) FROM localonly)");
  s.t.Query("CREATE MACRO wrapped(x) AS abs(x)");
  s.t.Query("CREATE SCHEMA localns");
  s.t.Query("CREATE SCHEMA localns.subns");
  s.t.Query("CREATE MACRO localns.subns.constant_value() AS 555");
  CheckEq(s.t.Scalar("SELECT abs(-1)"), "555", "a session macro can replace a built-in function");
  const auto before = s.world.Shipped().size();
  for (const string body :
       {"SELECT abs(-1) AS id", "SELECT main.abs(-1) AS id", "SELECT memory.main.abs(-1) AS id",
        "SELECT wrapped(-1) AS id", "SELECT localns.subns.constant_value() AS id", "SELECT (SELECT abs(-1)) AS id",
        "WITH w AS (SELECT abs(-1) AS id) SELECT * FROM w", "SELECT 1 AS id WHERE abs(-1) > 0",
        "SELECT 1 AS id ORDER BY abs(-1)", "SELECT x.abs() AS id FROM (SELECT -1 AS x)",
        "SELECT s.a.abs() AS id FROM (SELECT {'a': -1} AS s)"}) {
    const auto error = s.Refusal("CREATE OR REPLACE VIEW c.sales.vmacro AS " + body);
    Check(Contains(error, "session scalar macro") && Contains(error, "whose definition is not available"),
          body + ": " + error);
  }
  s.NothingShippedSince(before);
  s.t.Query("CREATE VIEW c.sales.vqualified AS SELECT system.main.abs(-1) AS id");
  s.t.Query("DROP MACRO abs");
  s.t.Query("CREATE VIEW c.sales.vmacro AS SELECT abs(-1) AS id");
  s.t.Query("CREATE VIEW c.sales.vsystem AS SELECT nullif(2, 3) AS id");
  Connection stored(*s.world.remote_db);
  CheckEq(RowsOf(stored, "SELECT * FROM sales.vqualified"), "1", "an explicit built-in does not read the local macro");
  CheckEq(RowsOf(stored, "SELECT * FROM sales.vmacro"), "1", "the built-in function ships and reads back");
  CheckEq(RowsOf(stored, "SELECT * FROM sales.vsystem"), "2", "a system macro remains available remotely");
}

FED_TEST(ShadowViewBodyMacrosInsideSystemAndWindowCallsAreRefused) {
  Shadowed s;
  s.t.Query("CREATE TABLE localonly AS SELECT 555 AS id");
  s.t.Query("CREATE MACRO list_concat(x,y) AS (SELECT [max(id)] FROM localonly)");
  s.t.Query("CREATE MACRO sum(x) AS system.main.sum(x) + 555");
  CheckEq(s.Native({"CREATE TABLE localonly AS SELECT 555 AS id",
                    "CREATE MACRO list_concat(x,y) AS (SELECT [max(id)] FROM localonly)"},
                   "SELECT list_append([1],2)"),
          "[555]", "a system macro can expand to a session macro");
  CheckEq(s.Native({"CREATE MACRO sum(x) AS system.main.sum(x) + 555"}, "SELECT sum(x) OVER () FROM (SELECT 1 AS x)"),
          "556", "window calls can bind session macros");
  const auto before = s.world.Shipped().size();
  for (const char *body : {"SELECT list_append([1],2) AS id", "SELECT sum(x) OVER () AS id FROM (SELECT 1 AS x)"}) {
    const auto error = s.Refusal(string("CREATE VIEW c.sales.vindirect AS ") + body);
    Check(Contains(error, "session scalar macro"), string(body) + ": " + error);
  }
  s.NothingShippedSince(before);
  s.t.Query("DROP MACRO list_concat");
  s.t.Query("DROP MACRO sum");
  s.t.Query("CREATE VIEW c.sales.vlist AS SELECT list_append([1],2) AS id");
  s.t.Query("CREATE VIEW c.sales.vwindow AS SELECT sum(x) OVER () AS id FROM (SELECT 1 AS x)");
  Connection stored(*s.world.remote_db);
  CheckEq(RowsOf(stored, "SELECT * FROM sales.vlist"), "[1, 2]", "the unshadowed system macro reads back");
  CheckEq(RowsOf(stored, "SELECT * FROM sales.vwindow"), "1", "the built-in window aggregate reads back");
}

FED_TEST(ShadowViewBodyFunctionsIgnoreOnlyDetachedSearchEntries) {
  Shadowed s;
  s.t.Query("CREATE MACRO abs(x) AS 555");
  s.t.Query("ATTACH ':memory:' AS detached");
  s.t.Query("SET search_path = 'memory.main,detached.main'");
  s.t.Query("DETACH detached");
  const auto before = s.world.Shipped().size();
  Check(Contains(s.Refusal("CREATE VIEW c.sales.vmacro AS SELECT abs(-1) AS id"), "session scalar macro"),
        "a detached path cannot hide a macro in an attached schema");
  s.NothingShippedSince(before);
  s.t.Query("DROP MACRO memory.main.abs");
  s.t.Query("CREATE VIEW c.sales.vbuiltin AS SELECT abs(-1) AS id");
  s.t.Query("RESET search_path");
  Connection stored(*s.world.remote_db);
  CheckEq(RowsOf(stored, "SELECT * FROM sales.vbuiltin"), "1", "a table-free built-in call needs no detached catalog");
}

FED_TEST(ShadowCtasBodyOverASessionTableStaysRefused) {
  Shadowed s;
  s.t.Query("CREATE TABLE t (id INTEGER, name VARCHAR)");
  const auto before = s.world.Shipped().size();
  const auto error = s.Refusal("CREATE TABLE c.sales.copied AS SELECT * FROM t");
  Check(Contains(error, "CREATE TABLE AS cannot run on catalog \"c\"") &&
            Contains(error, "reads a local table on this side"),
        "the engine keeps a CTAS over the session's table here and the planner hook refuses it: " + error);
  s.NothingShippedSince(before);
  s.t.Query("CREATE TABLE c.sales.copied AS SELECT * FROM c.main.t");
  Check(Contains(s.LastShipped(), "CREATE TABLE sales.copied AS SELECT * FROM main.t"),
        "the same body over the source's table ships as one statement: " + s.LastShipped());
}

FED_TEST(ShadowViewBodyRefusalHoldsAcrossTheStatementLifecycle) {
  Shadowed s;
  s.t.Query("CREATE TABLE t (id INTEGER, name VARCHAR)");
  const auto before = s.world.Shipped().size();
  const string view = "CREATE VIEW c.sales.vloc AS SELECT * FROM t";
  const auto first = s.Refusal(view);
  Check(Contains(first, "which binds to the table memory.main.t here"),
        "the refusal names the session's table: " + (first.empty() ? "accepted, shipped: " + s.LastShipped() : first));
  SessionZone(s.t, "UTC");
  CheckEq(s.Refusal(view), first, "the same refusal after a SET");
  CheckEq(s.Refusal(view), first, "and when the statement is repeated");
  Check(Contains(s.Refusal("PREPARE p AS " + view), "not a preparable statement"),
        "SQL PREPARE of a CREATE statement is refused by DuckDB's parser; the API's Prepare is covered on the Athena "
        "routes");
  s.t.Query("SET search_path = 'memory.main,c.main'");
  CheckEq(s.Refusal(view), first, "a search path naming the session's schema first binds the session's table");
  s.NothingShippedSince(before);
  s.t.Query("SET search_path = 'c.main,memory.main'");
  s.t.Query(view);
  CheckEq(s.LastShipped(), "CREATE VIEW sales.vloc AS SELECT * FROM main.t;",
          "a search path naming the catalog's database first binds the catalog's table");
  s.t.Query("RESET search_path");
}

FED_TEST(ShadowViewBodyNearestRankingChecksSessionMacros) {
  Shadowed s;
  const string body =
      "SELECT b.y FROM (VALUES(0)) a(x) INNER JOIN (VALUES(-3),(1)) b(y) "
      "NEAREST 1 BY DISTANCE abs(a.x-b.y)";
  const string direct = "CREATE VIEW sales.vnearest AS " + body;
  s.t.Query("CREATE MACRO abs(x) AS -x");
  CheckEq(RowsOf(s.t.con, body), "-3", "the session macro changes the nearest row");
  const auto before = s.world.Shipped().size();
  Check(Contains(s.Refusal("CREATE VIEW c.sales.vnearest AS " + body), "session scalar macro"),
        "the ranking expression cannot carry a session macro to the source");
  CheckThrows([&] { s.Resolve(direct); }, "session scalar macro",
              "the shared resolver checks the ranking expression directly");
  s.NothingShippedSince(before);
  s.t.Query("DROP MACRO abs");
  Check(Contains(s.Resolve(direct), "BY DISTANCE abs"), "the built-in ranking expression remains shippable");
  s.t.Query("CREATE VIEW c.sales.vnearest AS " + body);
  Connection stored(*s.world.remote_db);
  CheckEq(RowsOf(stored, "SELECT * FROM sales.vnearest"), "1", "the stored view selects the built-in nearest row");
}

FED_TEST(ShadowViewBodySummariesRequireSourceSql) {
  Shadowed s;
  s.t.Query("CREATE TABLE localonly AS SELECT 555 AS id");
  s.world.Remote("CREATE TABLE localonly AS SELECT 111 AS id");
  const string body = "SELECT \"min\" FROM (SUMMARIZE SELECT * FROM localonly)";
  const string direct = "CREATE VIEW sales.vsummary AS " + body;
  CheckEq(RowsOf(s.t.con, body), "555", "the summary reads the session table");
  const auto before = s.world.Shipped().size();
  Check(Contains(s.Refusal("CREATE VIEW c.sales.vsummary AS " + body), "SUMMARIZE expand expressions"),
        "the summary cannot silently describe the source's different table");
  CheckThrows([&] { s.Resolve(direct); }, "SUMMARIZE expand expressions",
              "the shared resolver checks a summary query directly");
  s.t.Query("CREATE MACRO min(x) AS 555");
  CheckEq(RowsOf(s.t.con, "SELECT \"min\" FROM (SUMMARIZE SELECT 42 AS id)"), "555",
          "summary expansion also binds implicit session functions");
  for (const char *summary : {"SUMMARIZE SELECT 42 AS id", "SUMMARIZE localonly", "DESCRIBE SELECT 42 AS id"}) {
    CheckThrows([&] { s.Resolve(string("CREATE VIEW sales.vsummary AS SELECT * FROM (") + summary + ")"); },
                "SUMMARIZE expand expressions", "dynamic summary expansion is refused before returning source SQL");
  }
  s.NothingShippedSince(before);
  const string valid = "SELECT 42 AS id";
  CheckEq(s.Resolve("CREATE VIEW sales.vsummary AS " + valid), "CREATE VIEW sales.vsummary AS SELECT 42 AS id;",
          "an explicit ordinary query remains shippable");
  s.t.Query("CREATE VIEW c.sales.vsummary AS " + valid);
  Connection stored(*s.world.remote_db);
  CheckEq(RowsOf(stored, "SELECT * FROM sales.vsummary"), "42", "the stored table-free summary reads back");
}

FED_TEST(ShadowViewBodyPivotsRequireSourceSql) {
  Shadowed s;
  s.t.Query("CREATE TABLE localonly AS SELECT 555 AS id");
  s.t.Query("CREATE MACRO unpivot_list(x) AS [(SELECT max(id) FROM localonly)]");
  const string unpivot = "UNPIVOT (SELECT 1 AS id) ON id INTO NAME col VALUE val";
  CheckEq(RowsOf(s.t.con, unpivot), "id|555", "unpivot expansion binds the session macro");
  const auto before = s.world.Shipped().size();
  for (bool shadowed : {true, false}) {
    if (!shadowed) {
      s.t.Query("DROP MACRO unpivot_list");
      CheckEq(RowsOf(s.t.con, unpivot), "id|1", "the built-in unpivot has different semantics");
    }
    for (const auto &body :
         {unpivot, "SELECT * FROM (" + unpivot + ")", "WITH reshaped AS (" + unpivot + ") SELECT * FROM reshaped",
          string("PIVOT (SELECT 'x' AS category, 1 AS amount) ON category IN ('x') USING sum(amount)")}) {
      CheckThrows([&] { s.Resolve("CREATE VIEW sales.vreshape AS " + body); }, "PIVOT and UNPIVOT expand expressions",
                  "the shared resolver refuses implicit binding: " + body);
      Check(Contains(s.Refusal("CREATE OR REPLACE VIEW c.sales.vreshape AS " + body),
                     "PIVOT and UNPIVOT expand expressions"),
            "a stored view cannot bind a pivot here and execute it differently at the source: " + body);
    }
  }
  s.NothingShippedSince(before);
  const string explicit_body = "SELECT 'id' AS col, 1 AS val";
  CheckEq(s.Resolve("CREATE VIEW sales.vreshape AS " + explicit_body),
          "CREATE VIEW sales.vreshape AS SELECT 'id' AS col, 1 AS val;",
          "the explicit equivalent remains available through the shared resolver");
  s.t.Query("CREATE OR REPLACE VIEW c.sales.vreshape AS " + explicit_body);
  Connection stored(*s.world.remote_db);
  CheckEq(RowsOf(stored, "SELECT * FROM sales.vreshape"), "id|1", "the explicit stored view reads back");
}

FED_TEST(ShadowViewBodyOrderingChecksImplicitMacros) {
  Shadowed s;
  const string body = "SELECT i FROM (VALUES (1), (2)) t(i) ORDER BY i LIMIT 1";
  s.t.Query("CREATE MACRO create_sort_key(x, y) AS -x");
  s.t.Query("SET debug_order_verification = 'create_sort_key'");
  CheckEq(RowsOf(s.t.con, body), "2", "the generated sort key binds the session macro");
  const auto before = s.world.Shipped().size();
  for (const auto &query : {body, "SELECT * FROM (" + body + ") q", "WITH q AS (" + body + ") SELECT * FROM q",
                            "SELECT (" + body + ") AS i", string("SELECT id FROM c.main.t ORDER BY id LIMIT 1")}) {
    CheckThrows([&] { s.Resolve("CREATE VIEW sales.vsort AS " + query); }, "session scalar macro",
                "the shared resolver checks generated ordering calls: " + query);
    Check(Contains(s.Refusal("CREATE OR REPLACE VIEW c.sales.vsort AS " + query), "session scalar macro"),
          "the public write refuses the generated session call: " + query);
  }
  s.NothingShippedSince(before);
  Connection stored(*s.world.remote_db);
  for (const char *query : {"SELECT i FROM (VALUES (1), (2)) t(i) ORDER BY 1 LIMIT 1",
                            "SELECT i FROM (VALUES (1), (2)) t(i) ORDER BY ALL LIMIT 1",
                            "SELECT i FROM range(1, 3) t(i) ORDER BY 1 LIMIT 1",
                            "SELECT 1 AS i UNION ALL SELECT 2 AS i ORDER BY i LIMIT 1", "SELECT 1 AS i"}) {
    Check(!s.Resolve(string("CREATE VIEW sales.vsort AS ") + query).empty(),
          "ordering without a generated call remains resolvable");
    s.t.Query(string("CREATE OR REPLACE VIEW c.sales.vsort AS ") + query);
    CheckEq(RowsOf(stored, "SELECT * FROM sales.vsort"), "1", "the supported view reads back unchanged");
  }
  s.t.Query("SET debug_order_verification = 'none'");
  CheckEq(RowsOf(s.t.con, body), "1", "ordinary ordering does not bind the macro");
  Check(!s.Resolve("CREATE VIEW sales.vsort AS " + body).empty(), "ordinary ordering remains resolvable");
  s.t.Query("CREATE OR REPLACE VIEW c.sales.vsort AS " + body);
  CheckEq(RowsOf(stored, "SELECT * FROM sales.vsort"), "1", "ordinary ordering remains shippable");
  s.t.Query("SET debug_order_verification = 'create_sort_key'");
  s.t.Query("DROP MACRO create_sort_key");
  Check(!s.Resolve("CREATE VIEW sales.vsort AS " + body).empty(), "built-in sort keys remain resolvable");
  s.t.Query("CREATE OR REPLACE VIEW c.sales.vsort AS " + body);
  CheckEq(RowsOf(stored, "SELECT * FROM sales.vsort"), "1", "the built-in ordering reads back unchanged");
}

FED_TEST(ShadowViewBodyRowReferencesCheckImplicitMacros) {
  Shadowed s;
  s.t.Query("CREATE TABLE localonly AS SELECT 555 AS id");
  s.t.Query("CREATE MACRO struct_pack(id) AS (SELECT max(localonly.id) FROM localonly)");
  const string body = "SELECT x AS packed FROM (SELECT 1 AS id) x";
  CheckEq(RowsOf(s.t.con, body), "555", "a whole-row reference expands to the session macro");
  const auto before = s.world.Shipped().size();
  for (const auto &query : {body, string("WITH x AS (SELECT 1 AS id) SELECT x AS packed FROM x"),
                            string("SELECT x AS packed FROM c.sales.v x")}) {
    CheckThrows([&] { s.Resolve("CREATE VIEW sales.vrow AS " + query); }, "session scalar macro",
                "the direct resolver checks the implicit struct_pack call");
    Check(Contains(s.Refusal("CREATE OR REPLACE VIEW c.sales.vrow AS " + query), "session scalar macro"),
          "a whole-row session macro cannot be stored at the source");
  }
  s.NothingShippedSince(before);
  const string column = "SELECT x FROM (SELECT 1 AS x) x";
  Check(!s.Resolve("CREATE VIEW sales.vcolumn AS " + column).empty(),
        "a column named like its table wins over whole-row expansion");
  s.t.Query("CREATE VIEW c.sales.vcolumn AS " + column);
  Connection stored(*s.world.remote_db);
  CheckEq(RowsOf(stored, "SELECT * FROM sales.vcolumn"), "1", "the ordinary column reads back with the macro present");
  s.t.Query("DROP MACRO struct_pack");
  Check(!s.Resolve("CREATE VIEW sales.vrow AS " + body).empty(), "the built-in whole-row reference resolves");
  s.t.Query("CREATE OR REPLACE VIEW c.sales.vrow AS " + body);
  CheckEq(RowsOf(stored, "SELECT packed.id FROM sales.vrow"), "1", "the built-in whole row reads back");
}

FED_TEST(ShadowViewBodyFilteredStarsCheckImplicitMacros) {
  Shadowed s;
  s.t.Query("CREATE MACRO list_filter(x,y) AS ['b']");
  const string body = "SELECT * LIKE 'a' FROM (SELECT 1 AS a, 2 AS b)";
  CheckEq(RowsOf(s.t.con, body), "2", "star filtering expands to the session macro");
  const auto before = s.world.Shipped().size();
  CheckThrows([&] { s.Resolve("CREATE VIEW sales.vfilter AS " + body); }, "session scalar macro",
              "the shared resolver checks the generated list_filter");
  Check(Contains(s.Refusal("CREATE OR REPLACE VIEW c.sales.vfilter AS " + body), "session scalar macro"),
        "a filtered star cannot change meaning at the source");
  s.NothingShippedSince(before);
  const string plain = "SELECT * FROM (SELECT 1 AS a, 2 AS b)";
  Check(!s.Resolve("CREATE VIEW sales.vplain AS " + plain).empty(), "an ordinary star needs no list_filter");
  s.t.Query("CREATE VIEW c.sales.vplain AS " + plain);
  Connection stored(*s.world.remote_db);
  CheckEq(RowsOf(stored, "SELECT * FROM sales.vplain"), "1|2", "the ordinary star reads back with the macro present");
  s.t.Query("DROP MACRO list_filter");
  Check(!s.Resolve("CREATE VIEW sales.vfilter AS " + body).empty(), "the built-in star filter resolves");
  s.t.Query("CREATE OR REPLACE VIEW c.sales.vfilter AS " + body);
  CheckEq(RowsOf(stored, "SELECT * FROM sales.vfilter"), "1", "the built-in filter reads back");
}

FED_TEST(ShadowViewBodyRecursiveKeysCheckImplicitRowMacros) {
  Shadowed s;
  s.t.Query("CREATE MACRO struct_pack(k,v) AS 555");
  const string recursive =
      "WITH RECURSIVE r(k,v) USING KEY(k,max(hash(r)) AS v) AS "
      "(VALUES(1,1::UBIGINT) UNION ALL SELECT k+1,v+1 FROM r WHERE k<2) ";
  CheckEq(RowsOf(s.t.con, recursive + "SELECT bool_and(v=hash(555)) FROM r"), "true",
          "the recursive key binds its own implicit row macro");
  const string body = recursive + "SELECT count(*) AS n FROM r";
  const auto before = s.world.Shipped().size();
  CheckThrows([&] { s.Resolve("CREATE VIEW sales.vkeyrow AS " + body); }, "recursive USING KEY expressions",
              "the direct resolver checks the independent recursive binding scope");
  Check(Contains(s.Refusal("CREATE VIEW c.sales.vkeyrow AS " + body), "recursive USING KEY expressions"),
        "the stored view cannot bind a session row macro in its key");
  s.NothingShippedSince(before);
  s.t.Query("DROP MACRO struct_pack");
  Check(!s.Resolve("CREATE VIEW sales.vkeyrow AS " + body).empty(), "the built-in recursive key resolves");
  s.t.Query("CREATE OR REPLACE VIEW c.sales.vkeyrow AS " + body);
  Connection stored(*s.world.remote_db);
  CheckEq(RowsOf(stored, "SELECT * FROM sales.vkeyrow"), "2", "the built-in recursive query reads back");
}

FED_TEST(ShadowViewBodyBuiltInMacroBodiesAreWalked) {
  Shadowed s;
  CheckThrows([&] { s.Resolve("CREATE VIEW sales.vh AS SELECT * FROM histogram_values('t', id)"); },
              "expands relations during binding", "a built-in table macro's body is walked like the view body");
  s.t.Query("CREATE MACRO range(n) AS TABLE SELECT 555 AS id");
  for (const char *call : {"x.range(2)", "c.other.range(2)"}) {
    string rendered;
    CheckNoThrow([&] { rendered = s.Resolve(string("CREATE VIEW sales.vq AS SELECT * FROM ") + call); },
                 "a qualified table function never falls back to the session table macro of its bare name");
    Check(Contains(rendered, "\"range\"(2)") && !Contains(rendered, "main"),
          string(call) + " keeps its qualifier: " + rendered);
  }
  s.t.Query("DROP MACRO TABLE range");
  string with_default;
  CheckNoThrow(
      [&] {
        with_default = s.Resolve("CREATE VIEW sales.vdefault AS SELECT array_to_string_comma_default(['a', 'b']) AS s");
      },
      "a built-in scalar macro's default parameter is walked and keeps the call shippable");
  Check(Contains(with_default, "array_to_string_comma_default(list_value('a', 'b'))"), with_default);
}

FED_TEST(ShadowViewBodyImplicitBindingNamesWhatItCannotBind) {
  Shadowed s;
  s.t.Query("CREATE MACRO struct_pack(id) AS 555");
  s.t.Query("CREATE MACRO current_date() AS DATE '1999-01-01'");
  const auto before = s.world.Shipped().size();
  const string prefix = "CREATE VIEW c.sales.vimplicit AS SELECT ";
  for (const auto &refused : duckdb::vector<std::pair<string, string>>{
           {"pg_get_viewdef(1) AS d, x AS packed FROM (SELECT 1 AS id) x", "without binding duckdb_views()"},
           {"current_date FROM c.main.t AT (VERSION => length(pg_get_viewdef(1)))", "without binding duckdb_views()"},
           {"x AS packed FROM range(3) x", "without binding \"range\"(3) AS x"},
           {"x AS packed FROM c.main.nonexistent x", "without binding main.nonexistent"},
           {"x AS packed FROM c.main.v x", "session scalar macro memory.main.struct_pack"}}) {
    const auto error = s.Refusal(prefix + refused.first);
    Check(Contains(error, refused.second),
          refused.first + ": " + (error.empty() ? "shipped: " + s.LastShipped() : error));
  }
  s.NothingShippedSince(before);
  s.t.Query("DROP MACRO struct_pack");
  s.t.Query("DROP MACRO current_date");
  s.t.Query(prefix + "x AS packed FROM c.main.v x");
  Check(Contains(s.LastShipped(), "CREATE VIEW sales.vimplicit AS"),
        "without the session macros the view ships: " + s.LastShipped());
}
