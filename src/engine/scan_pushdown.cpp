// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <algorithm>

#include "duckdb/parser/expression/between_expression.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/comparison_expression.hpp"
#include "duckdb/parser/expression/conjunction_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/operator_expression.hpp"
#include "duckdb/planner/expression/bound_between_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "engine/catalog.hpp"
#include "engine/scan.hpp"
#include "transport/arrow_ipc/stream_result.hpp"

namespace duckdb {

namespace {

struct ScanColumns {
  const LogicalGet& get;
  const case_insensitive_set_t& local_only;
};

unique_ptr<ParsedExpression> ParsedFilter(const Expression& expression, const ScanColumns& scan);

bool ParseAll(const vector<unique_ptr<Expression>>& bound, const ScanColumns& scan,
              vector<unique_ptr<ParsedExpression>>& parsed) {
  for (const auto& child : bound) {
    auto expression = ParsedFilter(*child, scan);
    if (!expression) {
      return false;
    }
    parsed.push_back(std::move(expression));
  }
  return true;
}

unique_ptr<ParsedExpression> ParsedColumn(const BoundColumnRefExpression& ref, const ScanColumns& scan) {
  const auto& binding = ref.Binding();
  if (ref.Depth() != 0 || binding.table_index != scan.get.table_index) {
    return nullptr;
  }
  const auto& column_ids = scan.get.GetColumnIds();
  if (binding.column_index >= column_ids.size()) {
    return nullptr;
  }
  const auto& index = column_ids[binding.column_index];
  if (!index.HasPrimaryIndex() || index.IsVirtualColumn() || index.HasChildren() ||
      index.GetPrimaryIndex() >= scan.get.names.size()) {
    return nullptr;
  }
  const auto& name = scan.get.names[index.GetPrimaryIndex()];
  if (scan.local_only.count(name.GetIdentifierName())) {
    return nullptr;
  }
  return make_uniq<ColumnRefExpression>(name);
}

bool RenderableComparison(ExpressionType type) {
  switch (type) {
    case ExpressionType::COMPARE_EQUAL:
    case ExpressionType::COMPARE_NOTEQUAL:
    case ExpressionType::COMPARE_LESSTHAN:
    case ExpressionType::COMPARE_GREATERTHAN:
    case ExpressionType::COMPARE_LESSTHANOREQUALTO:
    case ExpressionType::COMPARE_GREATERTHANOREQUALTO:
      return true;
    default:
      return false;
  }
}

bool RenderableConstant(const Value& value) {
  const auto& type = value.type();
  if (!type.GetAlias().empty()) {
    return false;
  }
  if (type.id() == LogicalTypeId::VARCHAR && !value.IsNull() && StringValue::Get(value).find('\0') != string::npos) {
    return false;
  }
  switch (type.id()) {
    case LogicalTypeId::SQLNULL:
    case LogicalTypeId::BOOLEAN:
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::BIGINT:
    case LogicalTypeId::HUGEINT:
    case LogicalTypeId::UTINYINT:
    case LogicalTypeId::USMALLINT:
    case LogicalTypeId::UINTEGER:
    case LogicalTypeId::UBIGINT:
    case LogicalTypeId::FLOAT:
    case LogicalTypeId::DOUBLE:
    case LogicalTypeId::DECIMAL:
    case LogicalTypeId::VARCHAR:
    case LogicalTypeId::DATE:
    case LogicalTypeId::TIME:
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_SEC:
    case LogicalTypeId::TIMESTAMP_MS:
    case LogicalTypeId::TIMESTAMP_NS:
    case LogicalTypeId::TIMESTAMP_TZ:
      return true;
    default:
      return false;
  }
}

unique_ptr<ParsedExpression> ParsedComparison(const BoundFunctionExpression& function, const ScanColumns& scan) {
  const auto type = function.GetExpressionType();
  const idx_t arity = type == ExpressionType::COMPARE_BETWEEN ? 3 : RenderableComparison(type) ? 2 : 0;
  vector<unique_ptr<ParsedExpression>> children;
  if (arity == 0 || !ParseAll(function.GetChildren(), scan, children) || children.size() != arity) {
    return nullptr;
  }
  if (arity == 2) {
    return make_uniq<ComparisonExpression>(type, std::move(children[0]), std::move(children[1]));
  }
  if (!BoundBetweenExpression::HasValidBindData(function)) {
    return nullptr;
  }
  if (BoundBetweenExpression::LowerInclusive(function) && BoundBetweenExpression::UpperInclusive(function)) {
    return make_uniq<BetweenExpression>(std::move(children[0]), std::move(children[1]), std::move(children[2]));
  }
  auto lower = make_uniq<ComparisonExpression>(BoundBetweenExpression::LowerComparisonType(function),
                                               children[0]->Copy(), std::move(children[1]));
  auto upper = make_uniq<ComparisonExpression>(BoundBetweenExpression::UpperComparisonType(function),
                                               std::move(children[0]), std::move(children[2]));
  return make_uniq<ConjunctionExpression>(ExpressionType::CONJUNCTION_AND, std::move(lower), std::move(upper));
}

unique_ptr<ParsedExpression> ParsedFilter(const Expression& expression, const ScanColumns& scan) {
  vector<unique_ptr<ParsedExpression>> children;
  switch (expression.GetExpressionClass()) {
    case ExpressionClass::BOUND_COLUMN_REF:
      return ParsedColumn(expression.Cast<BoundColumnRefExpression>(), scan);
    case ExpressionClass::BOUND_CONSTANT: {
      const auto& value = expression.Cast<BoundConstantExpression>().GetValue();
      return RenderableConstant(value) ? ConstantExpression::FromValue(value) : nullptr;
    }
    case ExpressionClass::BOUND_FUNCTION:
      return ParsedComparison(expression.Cast<BoundFunctionExpression>(), scan);
    case ExpressionClass::BOUND_CONJUNCTION:
      if (!ParseAll(expression.Cast<BoundConjunctionExpression>().GetChildren(), scan, children)) {
        return nullptr;
      }
      return make_uniq<ConjunctionExpression>(expression.GetExpressionType(), std::move(children));
    case ExpressionClass::BOUND_OPERATOR:
      if (!ParseAll(expression.Cast<BoundOperatorExpression>().GetChildren(), scan, children)) {
        return nullptr;
      }
      return make_uniq<OperatorExpression>(expression.GetExpressionType(), std::move(children));
    default:
      return nullptr;
  }
}

}

void FederationScanPushdownFilters(ClientContext&, LogicalGet& get, FunctionData* bind_data,
                                   vector<unique_ptr<Expression>>& filters) {
  auto* scan = dynamic_cast<FederationTableScanFunctionData*>(bind_data);
  if (!scan) {
    return;
  }
  auto* narrowing = FederationArrowScanNarrowingOf(*scan);
  const auto& result = FederationStreamResultOf(FederationArrowScanHandle(*scan));
  if (!narrowing || !result.TableRead()) {
    return;
  }
  auto& catalog = scan->table.get().ParentCatalog().Cast<FederationCatalog>();
  const ScanColumns columns{get, result.TableRead()->text_columns};
  auto& conjuncts = narrowing->conjuncts;
  for (const auto& filter : filters) {
    auto parsed = ParsedFilter(*filter, columns);
    if (!parsed || !catalog.SupportsPushdown(*parsed)) {
      continue;
    }
    auto rendered = parsed->ToString();
    if (std::find(conjuncts.begin(), conjuncts.end(), rendered) == conjuncts.end()) {
      conjuncts.push_back(std::move(rendered));
    }
  }
}

}
