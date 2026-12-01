// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "duckdb/common/enum_util.hpp"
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

FED_TEST(AthenaDialectRefusesATableRefSample) {
  auto node = ParseAthenaNode("SELECT x FROM db.t");
  CheckEq(ATHENA_DIALECT_V4.refusal(*node, ATHENA_CATALOG), "", "the select without a sample is accepted");
  node->Cast<SelectNode>().from_table->sample = make_uniq<SampleOptions>();
  CheckEq(ATHENA_DIALECT_V4.refusal(*node, ATHENA_CATALOG), "TABLESAMPLE", "a TABLESAMPLE on the table ref refuses");
}

FED_TEST(AthenaDialectConstructedNodes) {
  auto legacy = ParseAthenaNode("SELECT x FROM db.t");
  legacy->modifiers.push_back(make_uniq<LegacyLimitPercentModifier>());
  CheckEq(ATHENA_DIALECT_V4.refusal(*legacy, ATHENA_CATALOG), "a percentage LIMIT",
          "a legacy LIMIT percent modifier refuses as the percentage LIMIT it is");
  CTENode cte;
  CheckEq(ATHENA_DIALECT_V4.refusal(cte, ATHENA_CATALOG), EnumUtil::ToChars<QueryNodeType>(QueryNodeType::CTE_NODE),
          "a bare CTE node refuses, named by its type");
  auto delim = ParseAthenaNode("SELECT x FROM db.t");
  delim->Cast<SelectNode>().from_table = make_uniq<DelimGetRef>(vector<LogicalType>());
  CheckEq(ATHENA_DIALECT_V4.refusal(*delim, ATHENA_CATALOG),
          EnumUtil::ToChars<TableReferenceType>(TableReferenceType::DELIM_GET),
          "a table ref kind no SQL spells refuses, named by its kind");
}

FED_TEST(AthenaDialectNamesTheRefusedConstruct) {
  CheckEq(Refusal("SELECT x FROM db.t"), "", "an accepted node has no refusal");
  CheckEq(Refusal("WITH c AS (SELECT CAST(1 AS BIT) AS b), m AS MATERIALIZED (SELECT 1) SELECT x FROM c, m"),
          "CAST to BIT", "the first refusal wins");
}

FED_TEST(AthenaDialectTypeExpressions) {
  TypeExpression lossy(string("BIT"), vector<unique_ptr<ParsedExpression>>());
  CheckEq(ATHENA_DIALECT_V4.expression_refusal(lossy, ATHENA_CATALOG), "the type BIT", "a BIT type expression refuses");
  TypeExpression plain(string("INTEGER"), vector<unique_ptr<ParsedExpression>>());
  CheckEq(ATHENA_DIALECT_V4.expression_refusal(plain, ATHENA_CATALOG), "", "an INTEGER type expression is accepted");
}
