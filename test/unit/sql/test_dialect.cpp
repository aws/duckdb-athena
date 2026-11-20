// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <limits>

#include "duckdb/common/exception.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/query_node/cte_node.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/result_modifier.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "engine/engine_compat.hpp"
#include "source/dialect/dialect.hpp"
#include "unit.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

const Identifier GATE_CATALOG("Ath");

unique_ptr<QueryNode> ParseNode(const string& sql) {
  auto parser = FederationBuiltinParser();
  parser.ParseQuery(sql);
  if (parser.statements.size() != 1 || parser.statements[0]->type != StatementType::SELECT_STATEMENT) {
    throw InternalException("test SQL is not one SELECT: %s", sql);
  }
  return std::move(parser.statements[0]->Cast<SelectStatement>().node);
}

bool Accepts(const string& sql) { return PortableSqlAccepts(*ParseNode(sql), GATE_CATALOG); }

bool AcceptsWhere(const string& predicate) {
  auto node = ParseNode("SELECT 1 FROM t WHERE " + predicate);
  return PortableSqlAccepts(*node->Cast<SelectNode>().where_clause, GATE_CATALOG);
}

bool AcceptsLiteral(unique_ptr<ConstantExpression> literal) { return PortableSqlAccepts(*literal, GATE_CATALOG); }

bool HasModifiers(const string& sql) {
  return StarHasModifiers(ParseNode(sql)->Cast<SelectNode>().select_list[0]->Cast<StarExpression>());
}

bool AcceptsValue(const Value& value) {
  auto expr = ConstantExpression::FromValue(value);
  return PortableSqlAccepts(*expr, GATE_CATALOG);
}

}  // namespace

FED_TEST(DialectParseDeclaredName) {
  Check(ParseFederationDialect("") == FederationDialect::DUCKDB, "absent dialect is duckdb");
  Check(ParseFederationDialect("DuckDB") == FederationDialect::DUCKDB, "duckdb matches ignoring case");
  Check(ParseFederationDialect("postgres") == FederationDialect::FOREIGN, "postgres is foreign");
  Check(ParseFederationDialect("anything") == FederationDialect::FOREIGN, "an unknown name is foreign");
  CheckEq(FederationDialectDefaultName(FederationDialect::DUCKDB), "duckdb", "duckdb default name");
  CheckEq(FederationDialectDefaultName(FederationDialect::FOREIGN), "foreign", "foreign default name");
  CheckEq(FederationDialectDefaultName(FederationDialect::SOURCE), "source", "source default name");
}

FED_TEST(DialectIdentifierFolding) {
  Check(IdentifierFoldsSafely("order_id_2"), "lower case, digits and underscore fold safely");
  Check(IdentifierFoldsSafely(""), "the empty name folds safely");
  Check(IdentifierFoldsSafely("caf\xc3\xa9"), "non-ASCII bytes are not upper case");
  Check(!IdentifierFoldsSafely("orderId"), "an ASCII capital does not fold safely");
  Check(!Accepts("SELECT orderId FROM s.t"), "a mixed-case column refuses the fragment");
  Check(!Accepts("SELECT x AS Total FROM s.t"), "a mixed-case select alias refuses");
  Check(!Accepts("SELECT x FROM s.T"), "a mixed-case table refuses");
  Check(!Accepts("SELECT x FROM s.t AS T"), "a mixed-case table alias refuses");
  Check(!Accepts("SELECT x FROM s.t AS u(X)"), "a mixed-case column alias refuses");
  Check(Accepts("SELECT x FROM Ath.s.t"), "the attached catalog name is exempt whatever its case");
  Check(!Accepts("SELECT x FROM Other.s.t"), "another mixed-case catalog is not exempt");
  Check(Accepts("SELECT Ath.t.x FROM Ath.s.t"), "a column led by the catalog loses it first");
  Check(!Accepts("SELECT s.t.x FROM s.t"), "three parts not led by the catalog refuse");
  Check(Accepts("SELECT t.x FROM s.t"), "two parts are accepted");
  Check(!Accepts("SELECT t.X FROM s.t"), "a mixed-case second part refuses");
}

FED_TEST(DialectCastTargets) {
  const char* accepted[] = {
      "CAST(x AS INTEGER) = 1",   "CAST(x AS DECIMAL(10, 2)) = 1", "CAST(x AS TIMESTAMP WITH TIME ZONE) IS NULL",
      "CAST(x AS VARCHAR) = 'a'", "CAST(x AS date) IS NOT NULL",   "CAST(x AS INTERVAL) IS NULL"};
  for (auto* predicate : accepted) {
    Check(AcceptsWhere(predicate), string("accepted cast: ") + predicate);
  }
  const char* refused[] = {"CAST(x AS DOUBLE) = 1",       "CAST(x AS HUGEINT) = 1",
                           "CAST(x AS s.mytype) IS NULL", "CAST(x AS c.s.mytype) IS NULL",
                           "TRY_CAST(x AS INTEGER) = 1",  "CAST(x AS STRUCT(a INTEGER)) IS NULL"};
  for (auto* predicate : refused) {
    Check(!AcceptsWhere(predicate), string("refused cast: ") + predicate);
  }
}

FED_TEST(DialectRefusesContainerCasts) {
  Check(!AcceptsWhere("CAST(x AS INTEGER[]) IS NULL"), "a list cast target keeps its bracket and refuses");
  Check(!AcceptsWhere("CAST(x AS INTEGER[3]) IS NULL"), "a sized array cast target refuses");
  Check(!AcceptsWhere("CAST(x AS DECIMAL(10, 2)[]) IS NULL"), "a list of a parameterized type refuses");
  Check(!AcceptsWhere("CAST(x AS DECIMAL(10, 2)[3]) IS NULL"), "a sized array of a parameterized type refuses");
  Check(!AcceptsWhere("CAST(x AS TIMESTAMP WITH TIME ZONE[]) IS NULL"), "a list of a spaced type name refuses");
  Check(AcceptsWhere("CAST(x AS DECIMAL(10, 2)) IS NULL"), "the bare parameterized type is still accepted");
  Check(!AcceptsWhere("CAST(x AS MAP(VARCHAR, INTEGER)) IS NULL"), "a MAP cast target keeps its paren and refuses");
}

FED_TEST(DialectLiterals) {
  Check(AcceptsWhere("x = 1"), "an INTEGER literal");
  Check(AcceptsWhere("x = 'a'"), "a string literal");
  Check(AcceptsWhere("x = true"), "a boolean literal");
  Check(AcceptsWhere("x = 1.5"), "a DECIMAL literal");
  Check(AcceptsWhere("x IS NULL"), "IS NULL");
  Check(AcceptsWhere("x = NULL"), "an untyped NULL");
  Check(!AcceptsWhere("x = 170141183460469231731687303715884105727"), "a HUGEINT literal names its type");
  Check(AcceptsWhere("x = 2.5e0"), "a finite DOUBLE literal prints as a bare number");
  Check(!AcceptsLiteral(ConstantExpression::Number("1e1000")), "an out-of-range DOUBLE literal (infinity) refuses");
  Check(AcceptsLiteral(ConstantExpression::Number("-2.5e3")), "a negative finite DOUBLE literal");
  Check(!AcceptsWhere("x = X'AA'"), "a BLOB literal names its type");
  Check(!AcceptsLiteral(ConstantExpression::Bit("101")), "a BIT literal names its type");
  Check(AcceptsLiteral(ConstantExpression::Null()), "an untyped NULL literal");
  Check(!AcceptsValue(Value::DOUBLE(std::numeric_limits<double>::infinity())),
        "an infinite DOUBLE value refuses: FromValue spells it as the bare literal 1e1000 and the literal rule refuses "
        "infinity");
  Check(!AcceptsValue(Value::FLOAT(std::numeric_limits<float>::infinity())), "an infinite FLOAT value refuses");
  Check(!AcceptsValue(Value(LogicalType::DOUBLE)),
        "a NULL::DOUBLE refuses: FromValue renders it as a cast and the cast rules decide");
  Check(AcceptsValue(Value(LogicalType::INTEGER)), "a NULL::INTEGER is a portable cast");
  Check(!AcceptsValue(Value::UUID("12345678-1234-1234-1234-123456789012")), "a UUID value refuses");
}

FED_TEST(DialectOperatorsAndFunctions) {
  const char* accepted[] = {
      "x = 1 AND y <> 2 OR NOT z",    "x BETWEEN 1 AND 2",  "CASE WHEN x = 1 THEN 'a' ELSE 'b' END = 'a'",
      "x IN (1, 2) AND y NOT IN (3)", "COALESCE(x, 1) = 1", "lower(x) = 'a' AND LENGTH(trim(x)) > 1",
      "substring(x, 1, 2) = 'ab'",    "x IS NOT NULL"};
  for (auto* predicate : accepted) {
    Check(AcceptsWhere(predicate), string("accepted: ") + predicate);
  }
  const char* refused[] = {"round(x, 2) = 1",     "main.lower(x) = 'a'",
                           "s.x.y = 1",           "x[1] = 1",
                           "x LIKE 'a%'",         "x = ?",
                           "lower(x := 1) = 'a'", "(x = 1) = (SELECT y FROM s.u ORDER BY 1 LIMIT 10%)",
                           "lower(Y) = 'a'"};
  for (auto* predicate : refused) {
    Check(!AcceptsWhere(predicate), string("refused: ") + predicate);
  }
  Check(Accepts("SELECT count(*), count_star(), sum(x), min(x), max(x), avg(x), abs(x), upper(y) FROM s.t"),
        "the portable aggregates and count(*)");
  Check(Accepts("SELECT sum(x) FILTER (WHERE y = 1) FROM s.t"), "a FILTER clause with a portable predicate");
  Check(!Accepts("SELECT sum(x) FILTER (WHERE y = 1.0e0 / 0) FROM s.t"), "a FILTER clause is checked");
  Check(!Accepts("SELECT sum(x ORDER BY y) FROM s.t"), "an ordered aggregate refuses");
  Check(!Accepts("SELECT sum(x) EXPORT_STATE FROM s.t"), "EXPORT_STATE refuses");
  Check(!Accepts("SELECT row_number() OVER () FROM s.t"), "a window function refuses");
  Check(!Accepts("SELECT * EXCLUDE (x) FROM s.t"), "a star with EXCLUDE refuses");
  Check(!Accepts("SELECT t.* FROM s.t"), "a qualified star refuses");
  Check(Accepts("SELECT * FROM s.t"), "a bare star is accepted");
  Check(Accepts("SELECT x FROM s.t WHERE x IN (SELECT y FROM s.u)"), "a portable IN subquery");
  Check(!Accepts("SELECT x FROM s.t WHERE x IN (SELECT Y FROM s.u)"), "a subquery is checked");
  Check(!Accepts("SELECT [1, 2] FROM s.t"), "a list literal refuses");
}

FED_TEST(DialectExpressionOverload) {
  Check(AcceptsWhere("x > 1"), "the expression overload accepts a portable conjunct");
  Check(!AcceptsWhere("x > 1.0e0 / 0 OR TRY_CAST(x AS INTEGER) = 1"), "a refused child refuses the whole");
}

FED_TEST(DialectModifiers) {
  Check(Accepts("SELECT x FROM s.t ORDER BY x LIMIT 10 OFFSET 5"), "ORDER BY, LIMIT and OFFSET");
  Check(Accepts("SELECT DISTINCT x FROM s.t"), "plain DISTINCT");
  Check(!Accepts("SELECT DISTINCT ON (x) x FROM s.t"), "DISTINCT ON refuses");
  Check(!Accepts("SELECT x FROM s.t LIMIT 10%"), "LIMIT percent refuses");
  Check(!Accepts("SELECT x FROM s.t ORDER BY X"), "an ORDER BY expression is checked");
  Check(!Accepts("SELECT x FROM s.t LIMIT ? "), "a LIMIT expression is checked");
  Check(!Accepts("SELECT x FROM s.t OFFSET ?"), "an OFFSET expression is checked");
}

FED_TEST(DialectStarShapes) {
  Check(!HasModifiers("SELECT * FROM t"), "a bare star has none");
  Check(!HasModifiers("SELECT t.* FROM t"), "a relation qualifier is not a modifier");
  Check(HasModifiers("SELECT * EXCLUDE (a) FROM t"), "an EXCLUDE list is one");
  Check(HasModifiers("SELECT * REPLACE (1 AS a) FROM t"), "a REPLACE list is one");
  Check(HasModifiers("SELECT * RENAME (a AS b) FROM t"), "a RENAME list is one");
  Check(HasModifiers("SELECT COLUMNS('a') FROM t"), "COLUMNS over a pattern");
  Check(HasModifiers("SELECT COLUMNS(lambda c: c LIKE 'a%') FROM t"), "COLUMNS over a lambda");
  StarExpression columns_only;
  columns_only.IsColumnsMutable() = true;
  Check(StarHasModifiers(columns_only), "the COLUMNS flag alone is one");
}

FED_TEST(DialectSelectClauses) {
  Check(Accepts("SELECT x, count(*) FROM s.t WHERE y = 1 GROUP BY x HAVING count(*) > 1"),
        "WHERE, GROUP BY and HAVING");
  Check(!Accepts("SELECT x FROM s.t USING SAMPLE 10%"), "USING SAMPLE refuses");
  Check(!Accepts("SELECT x FROM s.t TABLESAMPLE 10%"), "a table sample refuses");
  Check(!Accepts("SELECT x FROM s.t QUALIFY x = 1"), "QUALIFY refuses");
  Check(!Accepts("SELECT x, count(*) FROM s.t GROUP BY ALL"), "GROUP BY ALL refuses");
  Check(!Accepts("SELECT x FROM s.t GROUP BY ROLLUP (x)"), "ROLLUP refuses");
  Check(!Accepts("SELECT x FROM s.t GROUP BY X"), "a group expression is checked");
  Check(!Accepts("SELECT x FROM s.t WHERE X = 1"), "WHERE is checked");
  Check(!Accepts("SELECT count(*) FROM s.t HAVING count(X) > 1"), "HAVING is checked");
  Check(Accepts("SELECT 1"), "an empty FROM");
  Check(!Accepts("WITH c AS (SELECT 1) SELECT * FROM c"), "a WITH clause refuses");
}

FED_TEST(DialectTableRefs) {
  Check(Accepts("SELECT a.x FROM s.t AS a JOIN s.u AS b ON a.x = b.x"), "an inner join");
  Check(Accepts("SELECT * FROM s.t LEFT JOIN s.u ON t.x = u.x RIGHT JOIN s.v ON u.x = v.x"), "LEFT and RIGHT");
  Check(Accepts("SELECT * FROM s.t FULL OUTER JOIN s.u ON t.x = u.x"), "FULL OUTER");
  Check(Accepts("SELECT * FROM s.t CROSS JOIN s.u"), "CROSS");
  Check(Accepts("SELECT * FROM s.t NATURAL JOIN s.u"), "NATURAL");
  Check(Accepts("SELECT * FROM s.t JOIN s.u USING (x)"), "USING with a lower-case column");
  Check(!Accepts("SELECT * FROM s.t JOIN s.u USING (X)"), "USING with a mixed-case column");
  Check(!Accepts("SELECT * FROM s.t JOIN s.u ON t.x = u.X"), "a join condition is checked");
  Check(!Accepts("SELECT * FROM s.t JOIN s.U ON true"), "the right side is checked");
  Check(!Accepts("SELECT * FROM s.t POSITIONAL JOIN s.u"), "POSITIONAL refuses");
  Check(!Accepts("SELECT * FROM s.t ASOF JOIN s.u ON t.x >= u.x"), "ASOF refuses");
  Check(!Accepts("SELECT * FROM s.t SEMI JOIN s.u ON t.x = u.x"), "SEMI refuses");
  Check(!Accepts("SELECT * FROM s.t ANTI JOIN s.u ON t.x = u.x"), "ANTI refuses");
  Check(Accepts("SELECT * FROM (SELECT x FROM s.t) AS sub"), "a portable FROM subquery");
  Check(!Accepts("SELECT * FROM (SELECT X FROM s.t) AS sub"), "a FROM subquery is checked");
  Check(!Accepts("SELECT * FROM range(3)"), "a table function refuses");
  Check(Accepts("SELECT * FROM (VALUES (1, 'a')) AS v(x, s)"), "a VALUES list of portable literals is accepted");
  Check(!Accepts("SELECT * FROM (VALUES (B'101')) AS v(x)"), "a VALUES list is checked literal by literal");
  Check(!Accepts("SELECT * FROM (VALUES (1)) AS V(x)"), "a VALUES alias is checked");
  Check(!Accepts("SELECT * FROM s.t AT (VERSION => 1)"), "AT (VERSION => ...) refuses");
}

FED_TEST(DialectSetOperations) {
  Check(Accepts("SELECT x FROM s.t UNION SELECT x FROM s.u"), "UNION");
  Check(Accepts("SELECT x FROM s.t UNION ALL SELECT x FROM s.u"), "UNION ALL");
  Check(Accepts("SELECT x FROM s.t EXCEPT SELECT x FROM s.u"), "EXCEPT");
  Check(Accepts("SELECT x FROM s.t INTERSECT SELECT x FROM s.u"), "INTERSECT");
  Check(!Accepts("SELECT x FROM s.t UNION BY NAME SELECT x FROM s.u"), "UNION BY NAME refuses");
  Check(!Accepts("SELECT x FROM s.t UNION SELECT X FROM s.u"), "each side is checked");
  Check(!Accepts("SELECT x FROM s.t UNION SELECT x FROM s.u ORDER BY X"), "set-operation modifiers are checked");
}

FED_TEST(DialectFoldedLiteralAliases) {
  auto node = ParseNode("SELECT 1 AS x");
  auto& select = node->Cast<SelectNode>();
  const auto day = Date::FromDate(2024, 10, 4);
  auto folded = ConstantExpression::FromValue(Value::DATE(day));
  folded->SetAlias(Identifier("CAST('" + Date::ToString(day) + "' AS DATE)"));
  select.select_list[0] = std::move(folded);
  Check(PortableSqlAccepts(*node, GATE_CATALOG), "a folded literal keeps the engine's generated alias and is accepted");
  Check(!Accepts("SELECT x AS \"Foo\" FROM s.t"), "a column alias that does not fold safely still refuses");
  Check(!Accepts("SELECT 1 AS \"X\", x FROM s.t ORDER BY x"),
        "a user alias on a literal still refuses, the engines resolve the ORDER BY differently");
  for (const string alias : {"A(b)", "It's", "'Y'", "CAST('2024-10-04' AS DATE)"}) {
    Check(!Accepts("SELECT 1 AS \"" + alias + "\" FROM s.t"),
          "punctuation does not exempt a mixed-case literal alias: " + alias);
  }
  Check(Accepts("SELECT 1 AS \"a(b)\", 2 AS \"it's\" FROM s.t"), "punctuated lower-case aliases still fold safely");
  Check(Accepts("SELECT 'A' AS \"'A'\" FROM s.t"), "a literal's exact printed name is accepted");
  Check(!Accepts("SELECT 'A' AS \"'B'\" FROM s.t"), "a different literal's printed name is refused");
  select.select_list[0] = ConstantExpression::FromValue(Value::DATE(Date::FromDate(2024, 1, 2)));
  select.select_list[0]->SetAlias(Identifier("CAST('2024-1-2' AS DATE)"));
  Check(PortableSqlAccepts(*node, GATE_CATALOG), "a pre-fold spelling that folds to the same literal is accepted");
  Check(Accepts("SELECT 'seven' AS \"CAST('seven' AS VARCHAR)\""),
        "a constant folded from a cast keeps the cast's text as its name and is accepted");
  Check(Accepts("SELECT 'It''s' AS \"CAST('It''s' AS VARCHAR)\""), "the name keeps the string's case and escaping");
  Check(Accepts("SELECT 'seven' AS \"TRY_CAST('seven' AS VARCHAR)\""),
        "a TRY_CAST that folds to the literal is accepted");
  Check(Accepts("SELECT 7 AS \"CAST('7' AS INTEGER)\""), "so is a number folded from a cast of its text");
  Check(Accepts("SELECT '7' AS \"CAST(7 AS VARCHAR)\""), "and a string folded from a cast of a number");
  select.select_list[0] = ConstantExpression::FromValue(Value("seven"));
  for (const string alias : {"CAST('seven' AS VARCHAR) AS \"A(b)\"", "CAST('seven' AS VARCHAR) /* A(b) */"}) {
    select.select_list[0]->SetAlias(Identifier(alias));
    Check(!PortableSqlAccepts(*node, GATE_CATALOG),
          "a cast name carrying an inner alias or a comment is refused: " + alias);
  }
  Check(!Accepts("SELECT 1.2 AS \"CAST('1.24' AS DECIMAL(3, 2))\""), "a decimal cast of another precision is refused");
  for (const string alias :
       {"CAST('SEVEN' AS VARCHAR)", "CAST('seven' AS INTEGER)", "CAST(7 AS VARCHAR)", "CAST('seven' AS VARCHAR) extra",
        "CAST('seven' AS VARCHAR) AS other", "CAST('seven' AS VARCHAR) FROM missing_table",
        "CAST('seven' AS VARCHAR) -- note", "CAST('seven' AS STRING)", "CAST('seven' AS missing.VARCHAR)"}) {
    Check(!Accepts("SELECT 'seven' AS \"" + alias + "\""),
          "a name is accepted only as one whole cast of a literal that names the type as the engine prints it and "
          "folds to this literal: " +
              alias);
  }
  Check(!Accepts("SELECT 7 AS \"CAST(7 AS VARCHAR)\""), "a cast to another type is not the literal's name");
  for (const string alias : {"CAST('8' AS INTEGER)", "CAST('7' AS DATE)", "CAST('7' AS DECIMAL(100,90))",
                             "CAST('7' AS missing.INTEGER)", "CAST(7 AS"}) {
    Check(!Accepts("SELECT 7 AS \"" + alias + "\""),
          "a cast folding to another value, an impossible or qualified type, or text that is no expression is "
          "refused: " +
              alias);
  }
  Check(!Accepts("SELECT 0.14 AS \"CAST('0.14' AS DECIMAL(2, 1))\""),
        "a cast whose written precision yields another value is refused");
  select.select_list[0] = ConstantExpression::FromValue(Value::DECIMAL(int16_t(1), 2, 1));
  select.select_list[0]->SetAlias(Identifier("CAST('0.14' AS DECIMAL(2, 1))"));
  Check(PortableSqlAccepts(*node, GATE_CATALOG), "while the value that cast folds to accepts it");
  select.select_list[0]->SetAlias(Identifier("CAST('0.14' AS DECIMAL(2,1))"));
  Check(!PortableSqlAccepts(*node, GATE_CATALOG), "spelled as the engine never prints a type, it is not the name");
  select.select_list[0]->SetAlias(Identifier("CAST('0.10' AS DECIMAL(2.4, 1.4))"));
  Check(!PortableSqlAccepts(*node, GATE_CATALOG), "fractional type parameters are not a type the engine prints");
  Check(!Accepts("SELECT 1.2 AS \"CAST('1.20' AS DECIMAL)\""), "a DECIMAL without width and scale is refused");
  Check(!Accepts("SELECT TIMESTAMPTZ '2024-01-02 03:04:05' AS \"CAST('2024-01-02 03:04:05.000' AS TIMESTAMPTZ)\""),
        "a cast whose result depends on the session time zone is refused");
  select.select_list[0] = ConstantExpression::FromValue(Value::SMALLINT(7));
  select.select_list[0]->SetAlias(Identifier("CAST('7' AS SMALLINT)"));
  Check(PortableSqlAccepts(*node, GATE_CATALOG),
        "a typed number the engine prints as a cast accepts the cast it folded from");
  select.select_list[0] = ConstantExpression::FromValue(Value::BIGINT(7));
  select.select_list[0]->SetAlias(Identifier("CAST('7' AS BIGINT)"));
  Check(PortableSqlAccepts(*node, GATE_CATALOG), "so does a BIGINT");
  select.select_list[0]->SetAlias(Identifier("CAST(CAST('7' AS INTEGER) AS BIGINT)"));
  Check(!PortableSqlAccepts(*node, GATE_CATALOG), "a nested cast is outside the one-literal rule and refused");
  select.select_list[0] = ConstantExpression::FromValue(Value(LogicalType::INTEGER));
  select.select_list[0]->SetAlias(Identifier("TRY_CAST('not-an-integer' AS INTEGER)"));
  Check(PortableSqlAccepts(*node, GATE_CATALOG), "a typed NULL accepts the TRY_CAST that folded to it");
  select.select_list[0]->SetAlias(Identifier("CAST('not-an-integer' AS INTEGER)"));
  Check(!PortableSqlAccepts(*node, GATE_CATALOG), "but not a CAST that would have failed");
}

FED_TEST(DialectTablePermissionIsScopedToEachCall) {
  auto node = ParseNode("SELECT 1 WHERE 1 IN (SELECT id FROM s.t)");
  auto& predicate = *node->Cast<SelectNode>().where_clause;
  Check(!PortableSqlAccepts(*node, GATE_CATALOG, false), "table-free mode checks nested queries");
  Check(PortableSqlAccepts(*node, GATE_CATALOG), "the next node call restores table permission");
  Check(!PortableSqlAccepts(*node, GATE_CATALOG, false), "another restricted call still refuses the table");
  Check(PortableSqlAccepts(predicate, GATE_CATALOG), "an expression call restores table permission");
  auto values = ParseNode("VALUES ((SELECT id FROM s.t))");
  Check(!PortableSqlAccepts(*values, GATE_CATALOG, false), "table-free mode checks subqueries in VALUES");
  Check(PortableSqlAccepts(*values, GATE_CATALOG), "an unrestricted VALUES call accepts a portable subquery");
}

FED_TEST(DialectConstructedNodes) {
  auto legacy = ParseNode("SELECT x FROM s.t");
  legacy->modifiers.push_back(make_uniq<LegacyLimitPercentModifier>());
  Check(!PortableSqlAccepts(*legacy, GATE_CATALOG),
        "a legacy LIMIT percent modifier refuses, one the parser never builds from text");
  CTENode cte;
  Check(!PortableSqlAccepts(cte, GATE_CATALOG), "a bare CTE node refuses");
  auto ranked = ParseNode("SELECT * FROM s.t JOIN s.u ON true");
  Check(PortableSqlAccepts(*ranked, GATE_CATALOG), "the plain join is accepted before the change");
  ranked->Cast<SelectNode>().from_table->Cast<JoinRef>().ranking_expression = ConstantExpression::Number("1");
  Check(!PortableSqlAccepts(*ranked, GATE_CATALOG), "a join carrying a ranking expression refuses");
}
