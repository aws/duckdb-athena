// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <cstdio>
#include <string>

#include "duckdb/common/exception.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "engine/engine_compat.hpp"
#include "source/dialect/athena_dialect.hpp"
#include "source/profile.hpp"

using namespace duckdb;

namespace {

int g_failures = 0;
int g_checks = 0;

void Check(bool condition, const string& what) {
  g_checks++;
  if (!condition) {
    g_failures++;
    std::fprintf(stderr, "FAIL: %s\n", what.c_str());
  }
}

void CheckEq(const string& got, const string& want, const string& what) {
  Check(got == want, what + "\n    got:  [" + got + "]\n    want: [" + want + "]");
}

unique_ptr<QueryNode> Parse(const string& sql) {
  auto parser = FederationBuiltinParser();
  parser.ParseQuery(sql);
  if (parser.statements.size() != 1 || parser.statements[0]->type != StatementType::SELECT_STATEMENT) {
    throw InternalException("test SQL is not one SELECT: %s", sql);
  }
  return std::move(parser.statements[0]->Cast<SelectStatement>().node);
}

const Identifier CATALOG("ath");

string Refusal(const string& sql) { return ATHENA_DIALECT_V4.refusal(*Parse(sql), CATALOG); }

string PredicateRefusal(const string& predicate) {
  auto node = Parse("SELECT * FROM t WHERE " + predicate);
  return ATHENA_DIALECT_V4.expression_refusal(*node->Cast<SelectNode>().where_clause, CATALOG);
}

struct Refused {
  const char* sql;
  const char* construct;
};

template <size_t N>
void CheckRefused(const Refused (&refused)[N]) {
  for (const auto& entry : refused) {
    CheckEq(Refusal(entry.sql), entry.construct, string("refuses: ") + entry.sql);
  }
}

void TestProfileSelection() {
  Check(AthenaEngineVersionFor(ATHENA_ENGINE_DUCKDB) == AthenaEngineVersion::V4,
        "DuckDB, the name the service reports for the DuckDB engine after its rename, is V4");
  Check(AthenaEngineVersionFor("Athena DuckDB") == AthenaEngineVersion::V4, "Athena DuckDB also selects V4");
  Check(AthenaEngineVersionFor("athena duckdb") == AthenaEngineVersion::UNKNOWN,
        "the former name in another case is not the engine: the comparison is exact");

  const auto& v4 = AthenaProfileFor(AthenaEngineVersion::V4);
  Check(v4.engine_version == AthenaEngineVersion::V4, "V4 profile engine version");
  Check(&v4.dialect == &ATHENA_DIALECT_V4, "V4 profile selects the V4 dialect");
  Check(v4.dialect.name == "athena-v4", "V4 dialect name");

  Check(AthenaEngineVersionFor(ATHENA_ENGINE_VERSION_3) == AthenaEngineVersion::V3, "engine 3 is V3");

  const char* unknown[] = {"AUTO", "", "Athena engine version 4", "Athena DuckDB ", "DuckDB ", "duckdb", "DUCKDB"};
  for (const auto* version : unknown) {
    const string label = string("engine '") + version + "'";
    Check(AthenaEngineVersionFor(version) == AthenaEngineVersion::UNKNOWN, label + " is UNKNOWN");
  }

  const auto& none = AthenaProfileFor(AthenaEngineVersion::UNKNOWN);
  Check(&none.dialect == &ATHENA_DIALECT_NONE, "UNKNOWN profile selects the no-pushdown dialect");
  CheckEq(none.dialect.refusal(*Parse("SELECT * FROM db.orders"), CATALOG), "an engine without a pushdown dialect",
          "no-pushdown dialect refuses a plain scan fragment");
  CheckEq(
      none.dialect.expression_refusal(*Parse("SELECT * FROM t WHERE x > 1")->Cast<SelectNode>().where_clause, CATALOG),
      "", "no-pushdown dialect admits a portable conjunct: a read is kept whole by its node, a write ships its text");
  CheckEq(none.dialect.expression_refusal(*Parse("SELECT * FROM t WHERE x / 2 = 1")->Cast<SelectNode>().where_clause,
                                          CATALOG),
          "an engine without a pushdown dialect",
          "but not an expression outside the portable subset, whose meaning the two engines may not share");
  CheckEq(none.dialect.refusal(*Parse("SELECT 1 AS id"), CATALOG), "",
          "no-pushdown dialect admits a SELECT that names no table, the shape a write's VALUES or USING source takes");
  CheckEq(none.dialect.refusal(*Parse("VALUES (1, 'a')"), CATALOG), "", "and a VALUES list");
  CheckEq(none.dialect.refusal(*Parse("SELECT DISTINCT ON (1) 1 AS id"), CATALOG),
          "an engine without a pushdown dialect",
          "but not a table-free SELECT outside the portable subset's node rules");
  CheckEq(none.dialect.refusal(*Parse("SELECT 1 AS id LIMIT 10%"), CATALOG), "an engine without a pushdown dialect",
          "nor one with a percentage LIMIT");
  CheckEq(none.dialect.refusal(*Parse("SELECT * FROM (VALUES (1, 'a')) v(id, name)"), CATALOG),
          "an engine without a pushdown dialect", "but not a subquery, which is a read's shape");
  CheckEq(none.dialect.refusal(*Parse("SELECT (SELECT max(id) FROM db.orders) AS m"), CATALOG),
          "an engine without a pushdown dialect", "nor a table-free SELECT whose scalar subquery reads a table");
  CheckEq(none.dialect.refusal(*Parse("SELECT 1 AS id WHERE 1 IN (SELECT id FROM db.orders)"), CATALOG),
          "an engine without a pushdown dialect", "nor one whose IN subquery reads a table");
  CheckEq(none.dialect.refusal(*Parse("VALUES ((SELECT max(id) FROM db.orders))"), CATALOG),
          "an engine without a pushdown dialect", "nor a VALUES cell whose scalar subquery reads a table");
  CheckEq(none.dialect.refusal(*Parse("WITH q AS (SELECT 1) SELECT * FROM q"), CATALOG),
          "an engine without a pushdown dialect", "but not one that reads a CTE");
}

void TestAccepted() {
  const char* accepted[] = {
      "SELECT * FROM db.orders",
      "SELECT o.id, c.name FROM a.orders AS o JOIN b.customers AS c ON o.cid = c.cid",
      "SELECT * FROM a.orders NATURAL JOIN b.customers",
      "SELECT * FROM a.orders CROSS JOIN b.customers",
      "WITH c AS (SELECT * FROM db.orders) SELECT * FROM c",
      "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT * FROM r",
      "SELECT x FROM db.t QUALIFY row_number() OVER (ORDER BY x) = 1",
      "SELECT x, count(*) FROM db.t GROUP BY ALL",
      "SELECT * EXCLUDE (b) FROM db.t",
      "SELECT * REPLACE (a + 1 AS a) FROM db.t",
      "SELECT x FROM db.t GROUP BY ROLLUP (x)",
      "SELECT DISTINCT ON (x) x FROM db.t",
      "SELECT TRY_CAST(x AS INTEGER), x::BIGINT FROM db.t",
      "SELECT list_transform([1, 2], lambda x: x + 1)",
      "SELECT [1, 2], {'a': 1}, MAP {'a': 1}",
      "SELECT CAST(x AS TIME), INTERVAL 1 DAY, CAST(x AS TIMESTAMP WITH TIME ZONE) FROM db.t",
      "SELECT CAST(x AS UBIGINT), CAST(x AS HUGEINT), CAST(x AS UUID) FROM db.t",
      "SELECT * FROM db.t ORDER BY x LIMIT 10 OFFSET 5",
      "SELECT x FROM db.t WHERE x IN (SELECT y FROM db.u)",
      "SELECT 1 UNION ALL SELECT 2",
      "SELECT tags[1], meta.src, attrs['k'] FROM db.orders",
      "SELECT CAST(x AS TIMESTAMP WITH TIME ZONE), bitcount, orbit, current_timestamp FROM db.t",
      "SELECT t.current_time FROM db.t AS t",
      "SELECT CAST(x AS STRUCT(bit INTEGER, timetz VARCHAR, uhugeint BIGINT)) FROM db.t",
      "SELECT CAST(x AS DECIMAL(38, 0)), CAST(x AS INTEGER[3]) FROM db.t",
      "SELECT 170141183460469231731687303715884105727, -170141183460469231731687303715884105728",
      "SELECT 000000000000000000000000000000000000001",
      "SELECT 'BIT TIMETZ UHUGEINT 340282366920938463463374607431768211455'",
      "SELECT * FROM (VALUES (1, 'a'), (2, 'b')) AS v(id, s)",
  };
  for (const auto* sql : accepted) {
    CheckEq(Refusal(sql), "", string("accepts: ") + sql);
  }
  CheckEq(PredicateRefusal("x > 10 AND CAST(y AS VARCHAR) <> 'a'"), "", "accepts conjunct: portable cast");
}

void TestAcceptedFormerRefusals() {
  const char* accepted[] = {
      "WITH c AS MATERIALIZED (SELECT * FROM db.t) SELECT * FROM c",
      "WITH c AS NOT MATERIALIZED (SELECT * FROM db.t) SELECT * FROM c",
      "SELECT * FROM (WITH c AS MATERIALIZED (SELECT 1) SELECT * FROM c) AS s",
      "SELECT * FROM db.t LIMIT 10%",
      "SELECT * FROM db.t JOIN db.u ON true USING SAMPLE 10%",
      "SELECT * FROM db.t TABLESAMPLE 10%",
      "SELECT * FROM a.t AS x POSITIONAL JOIN b.u AS y",
      "SELECT * FROM a.t AS x ASOF JOIN b.u AS y ON x.ts >= y.ts",
      "SELECT * FROM db.t PIVOT (sum(v) FOR k IN ('a', 'b'))",
      "SELECT * FROM db.t UNPIVOT (v FOR k IN (a, b))",
      "SELECT * FROM db.t WHERE x IN (SELECT y FROM db.u TABLESAMPLE 10%)",
      "SELECT 1 UNION ALL SELECT * FROM db.t LIMIT 10%",
      "SELECT CAST(x AS UHUGEINT), CAST(x AS UINT128) FROM db.t",
      "SELECT CAST(x AS UHUGEINT[3]), CAST(x AS STRUCT(a UHUGEINT)) FROM db.t",
      "SELECT md5_number(x) FROM db.t",
      "SELECT 340282366920938463463374607431768211455",
      "SELECT * FROM db.t ORDER BY CAST(x AS UHUGEINT)",
      "SELECT * FROM db.t WHERE x IN (SELECT y FROM db.u JOIN db.v ON true USING SAMPLE 10%)",
      "WITH c AS (COPY (SELECT x FROM db.t) TO 'out.csv') SELECT * FROM db.t",
  };
  for (const auto* sql : accepted) {
    CheckEq(Refusal(sql), "", string("accepts: ") + sql);
  }
  CheckEq(PredicateRefusal("CAST(x AS UHUGEINT) > 10"), "", "accepts conjunct: UHUGEINT cast");
}

void TestRefused() {
  const Refused refused[] = {
      {"SELECT * FROM db.t WHERE id IN (SELECT * FROM read_csv('/home/me/ids.csv'))", "a table function"},
      {"SELECT * FROM db.t AS a JOIN (SELECT * FROM (SELECT * FROM read_parquet('/tmp/f.parquet'))) AS b ON true",
       "a table function"},
      {"SELECT * FROM read_csv('kv.csv') PIVOT (sum(v) FOR k IN ('a', 'b'))", "a table function"},
      {"SELECT * FROM range(3)", "a table function"},
      {"WITH g AS (SELECT * FROM range(3)) SELECT * FROM g", "a table function"},
      {"SELECT id FROM db.t UNION ALL SELECT * FROM generate_series(1, 5)", "a table function"},
      {"SELECT * FROM a.t AS x JOIN b.u AS y NEAREST 1 BY DISTANCE abs(x.v - y.v)", "NEAREST JOIN"},
      {"SELECT * FROM (SHOW TABLES)", "a SHOW, DESCRIBE or SUMMARIZE"},
      {"SELECT * FROM (DESCRIBE db.t)", "a SHOW, DESCRIBE or SUMMARIZE"},
      {"SELECT * FROM db.t WHERE x IN (SELECT column_name FROM (SUMMARIZE db.u))", "a SHOW, DESCRIBE or SUMMARIZE"},
      {"SELECT ath.db.t.s.f FROM ath.db.t",
       "a column reference qualified down to the catalog and into a struct field, which the engine strips to its last "
       "two names unless the table alias qualifies it"},
      {"SELECT * FROM ath.db.t PIVOT (sum(ath.db.t.s.f) FOR k IN ('a', 'b'))",
       "a column reference qualified down to the catalog and into a struct field, which the engine strips to its last "
       "two names unless the table alias qualifies it"},
      {"SELECT * FROM ath.db.t UNPIVOT (v FOR k IN (ath.db.t.s.f))",
       "a column reference qualified down to the catalog and into a struct field, which the engine strips to its last "
       "two names unless the table alias qualifies it"},
      {"WITH c AS (COPY (SELECT * FROM (SHOW TABLES)) TO 'out.csv') SELECT * FROM db.t",
       "a SHOW, DESCRIBE or SUMMARIZE"},
      {"WITH c AS (COPY (SELECT x FROM db.t) TO ((SELECT 'f' FROM (SHOW TABLES) LIMIT 1))) SELECT * FROM db.t",
       "a SHOW, DESCRIBE or SUMMARIZE"},
      {"WITH c AS (COPY (SELECT x FROM db.t) TO 'out.csv' (DELIMITER lower((SELECT ',' FROM (SHOW TABLES))))) SELECT * "
       "FROM "
       "db.t",
       "a SHOW, DESCRIBE or SUMMARIZE"},
  };
  CheckRefused(refused);
  CheckEq(PredicateRefusal("x IN (SELECT column_name FROM (SUMMARIZE db.u))"), "a SHOW, DESCRIBE or SUMMARIZE",
          "refuses conjunct: SUMMARIZE in a subquery");
  CheckEq(PredicateRefusal("id IN (SELECT * FROM read_csv('/home/me/ids.csv'))"), "a table function",
          "refuses conjunct: table function in a subquery");
  CheckEq(Refusal("SELECT ath.db.t.s.f FROM ath.db.t, (SELECT * FROM (SHOW TABLES)) AS s"),
          "a column reference qualified down to the catalog and into a struct field, which the engine strips to its "
          "last two names unless the table alias qualifies it",
          "the first refusal wins");
}

void TestRefusedLossyTypes() {
  const char* refused[] = {
      "SELECT CAST(x AS BIT), CAST(x AS BITSTRING) FROM db.t",
      "SELECT B'101', bitstring('101', 4)",
      "SELECT bitstring_agg(x) FROM db.t",
      "SELECT bitstring_agg(x, 1, 3) OVER () FROM db.t",
      "SELECT CAST(x AS TIMETZ), CAST(x AS TIME WITH TIME ZONE), TIMETZ '10:00:00+05' FROM db.t",
      "SELECT CAST(x AS TIMETZ[3]), CAST(x AS STRUCT(a TIME WITH TIME ZONE)) FROM db.t",
      "SELECT get_current_time(), current_time FROM db.t",
      "SELECT * FROM db.t ORDER BY CAST(x AS TIMETZ)",
      "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT CAST(n AS BIT) FROM r) SELECT * FROM r",
      "SELECT x FROM db.t QUALIFY bitstring_agg(x) OVER () IS NOT NULL",
      "SELECT x::TIMETZ, CAST(m AS MAP(VARCHAR, UINT128)), CAST(u AS UNION(a BIT, b INTEGER)) FROM db.t",
      "SELECT * FROM (VALUES (TIMETZ '10:00:00+05', B'101')) AS v(t, b)",
      "SELECT count(*) FROM db.t HAVING bitstring_agg(x) IS NOT NULL",
      "SELECT CAST(x AS BIT) FROM db.t GROUP BY CAST(x AS BIT)",
      "SELECT CURRENT_TIME FROM db.t",
      "SELECT TRY_CAST(x AS bitstring) FROM db.t",
      "SELECT CAST(x AS MAP(VARCHAR, TIMETZ)) FROM db.t",
      "SELECT * FROM db.t PIVOT (sum(CAST(v AS BIT)) FOR k IN ('a', 'b'))",
      "WITH c AS MATERIALIZED (SELECT TIMETZ '07:08:09+03' FROM db.t) SELECT * FROM c",
  };
  for (const auto* sql : refused) {
    Check(!Refusal(sql).empty(), string("keeps BIT and TIMETZ local: ") + sql);
  }
  CheckEq(PredicateRefusal("CAST(x AS BIT) IS NOT NULL"), "a CAST to BIT or TIMETZ", "refuses a BIT predicate");
  CheckEq(PredicateRefusal("x > 1 AND current_time > CAST('10:00' AS TIME)"), "current_time",
          "refuses a current_time predicate");
}

void TestRender() {
  const char* queries[] = {"SELECT count(*) AS n FROM db.orders WHERE order_id > 10",
                           "WITH c AS (SELECT * FROM db.t) SELECT * FROM c"};
  for (const auto* sql : queries) {
    auto node = Parse(sql);
    Check(ATHENA_DIALECT_V4.render(*node) == node->ToString(), string("renders as DuckDB prints: ") + sql);
  }
}

}

int main() {
  TestProfileSelection();
  TestAccepted();
  TestAcceptedFormerRefusals();
  TestRefused();
  TestRefusedLossyTypes();
  TestRender();
  std::printf("dialect_tests: %d checks, %d failures\n", g_checks, g_failures);
  return g_failures == 0 ? 0 : 1;
}
