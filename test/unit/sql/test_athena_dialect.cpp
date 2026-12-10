// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "duckdb/parser/expression/type_expression.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/query_node/cte_node.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/result_modifier.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/delimgetref.hpp"
#include "engine/engine_compat.hpp"
#include "source/dialect/athena_dialect.hpp"
#include "unit.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

const Identifier ATHENA_CATALOG("ath");

unique_ptr<QueryNode> ParseAthenaNode(const string& sql) {
  auto parser = FederationBuiltinParser();
  parser.ParseQuery(sql);
  return std::move(parser.statements[0]->Cast<SelectStatement>().node);
}

string Refusal(const string& sql) { return ATHENA_DIALECT_V4.refusal(*ParseAthenaNode(sql), ATHENA_CATALOG); }

}

FED_TEST(AthenaDialectAcceptsATableRefSample) {
  auto node = ParseAthenaNode("SELECT x FROM db.t");
  node->Cast<SelectNode>().from_table->sample = make_uniq<SampleOptions>();
  CheckEq(ATHENA_DIALECT_V4.refusal(*node, ATHENA_CATALOG), "", "a TABLESAMPLE on the table ref is accepted");
}

FED_TEST(AthenaDialectAcceptsConstructedNodes) {
  auto legacy = ParseAthenaNode("SELECT x FROM db.t");
  legacy->modifiers.push_back(make_uniq<LegacyLimitPercentModifier>());
  CheckEq(ATHENA_DIALECT_V4.refusal(*legacy, ATHENA_CATALOG), "", "a legacy LIMIT percent modifier is accepted");
  CTENode cte;
  CheckEq(ATHENA_DIALECT_V4.refusal(cte, ATHENA_CATALOG), "", "a bare CTE node is accepted");
  auto delim = ParseAthenaNode("SELECT x FROM db.t");
  delim->Cast<SelectNode>().from_table = make_uniq<DelimGetRef>(vector<LogicalType>());
  CheckEq(ATHENA_DIALECT_V4.refusal(*delim, ATHENA_CATALOG), "", "a table ref kind no SQL spells is accepted");
}

FED_TEST(AthenaDialectNamesTheRefusedConstruct) {
  CheckEq(Refusal("SELECT x FROM db.t"), "", "an accepted node has no refusal");
  CheckEq(Refusal("WITH c AS (SELECT * FROM (SHOW TABLES)) SELECT * FROM c, read_csv('ids.csv')"),
          "a SHOW, DESCRIBE or SUMMARIZE", "the first refusal wins");
}

FED_TEST(AthenaDialectTypeExpressions) {
  TypeExpression integer(string("UHUGEINT"), vector<unique_ptr<ParsedExpression>>());
  CheckEq(ATHENA_DIALECT_V4.expression_refusal(integer, ATHENA_CATALOG), "", "UHUGEINT stays eligible");
  TypeExpression bit(string("BIT"), vector<unique_ptr<ParsedExpression>>());
  CheckEq(ATHENA_DIALECT_V4.expression_refusal(bit, ATHENA_CATALOG), "a BIT or TIMETZ type", "a BIT type stays local");
  TypeExpression timetz(string("TIMETZ"), vector<unique_ptr<ParsedExpression>>());
  CheckEq(ATHENA_DIALECT_V4.expression_refusal(timetz, ATHENA_CATALOG), "a BIT or TIMETZ type",
          "a TIMETZ type stays local");
}
