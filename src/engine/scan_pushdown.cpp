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
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "engine/catalog.hpp"
#include "engine/scan.hpp"
#include "source/type_registry.hpp"
#include "transport/arrow_ipc/stream_result.hpp"

namespace duckdb {

namespace {

struct ScanColumns {
  const LogicalGet& get;
  const case_insensitive_set_t& local_only;
};

unique_ptr<ParsedExpression> ParsedFilter(const Expression& expression, const ScanColumns& scan);

void PushUnique(vector<string>& list, string text) {
  if (std::find(list.begin(), list.end(), text) == list.end()) {
    list.push_back(std::move(text));
  }
}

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

string ScanColumnName(const BoundColumnRefExpression& ref, const ScanColumns& scan) {
  const auto& binding = ref.Binding();
  if (ref.Depth() != 0 || binding.table_index != scan.get.table_index) {
    return string();
  }
  const auto& column_ids = scan.get.GetColumnIds();
  if (binding.column_index >= column_ids.size()) {
    return string();
  }
  const auto& index = column_ids[binding.column_index];
  if (!index.HasPrimaryIndex() || index.IsVirtualColumn() || index.HasChildren() ||
      index.GetPrimaryIndex() >= scan.get.names.size()) {
    return string();
  }
  return scan.get.names[index.GetPrimaryIndex()].GetIdentifierName();
}

unique_ptr<ParsedExpression> ParsedColumn(const BoundColumnRefExpression& ref, const ScanColumns& scan) {
  const auto name = ScanColumnName(ref, scan);
  if (name.empty() || scan.local_only.count(name)) {
    return nullptr;
  }
  return make_uniq<ColumnRefExpression>(Identifier(name));
}

void CollectScanColumns(const Expression& expression, const ScanColumns& scan, vector<string>& columns) {
  if (expression.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
    const auto name = ScanColumnName(expression.Cast<BoundColumnRefExpression>(), scan);
    if (!name.empty()) {
      PushUnique(columns, name);
    }
    return;
  }
  ExpressionIterator::EnumerateChildren(expression,
                                        [&](const Expression& child) { CollectScanColumns(child, scan, columns); });
}

idx_t ShortestHead(const FederationTableRead& read, const vector<string>& names) {
  if (read.text_columns.empty()) {
    return FederationSelectWhole(read, names).size();
  }
  idx_t shortest = 0;
  for (const auto& name : names) {
    const auto head = FederationSelectColumns(read, {name}).size();
    if (shortest == 0 || head < shortest) {
      shortest = head;
    }
  }
  return shortest;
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
  return type.id() == LogicalTypeId::SQLNULL || AthenaDecisionsOf(type.id()).renderable_constant;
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

void FederationCollectScanConjuncts(ClientContext& context, const LogicalGet& get, FederationCatalog& catalog,
                                    const FederationTableRead& read, const case_insensitive_set_t& local_only,
                                    idx_t limit, const vector<unique_ptr<Expression>>& filters,
                                    FederationScanNarrowing& narrowing) {
  const ScanColumns columns{get, local_only};
  for (const auto& filter : filters) {
    auto parsed = ParsedFilter(*filter, columns);
    if (!parsed || !catalog.SupportsPushdown(*parsed)) {
      narrowing.local_filter_kept = true;
      CollectScanColumns(*filter, columns, narrowing.local_columns);
      continue;
    }
    PushUnique(narrowing.conjuncts, parsed->ToString());
  }
  vector<string> names;
  for (const auto& name : get.names) {
    names.push_back(name.GetIdentifierName());
  }
  const auto budget = FederationBudgetConjuncts(context, ShortestHead(read, names), narrowing.conjuncts, limit, true);
  vector<string> admitted;
  for (idx_t i = 0; i < narrowing.conjuncts.size(); i++) {
    if (budget[i]) {
      admitted.push_back(narrowing.conjuncts[i]);
    } else {
      narrowing.oversize_dropped = true;
    }
  }
  narrowing.conjuncts = std::move(admitted);
  const auto longest_head = FederationSelectColumns(read, names).size();
  const auto widest = FederationBudgetConjuncts(context, longest_head, narrowing.conjuncts, limit, false);
  narrowing.conjuncts_may_not_fit =
      !narrowing.conjuncts.empty() && std::none_of(widest.begin(), widest.end(), [](bool b) { return b; });
  narrowing.filters_decided = true;
}

void FederationScanPushdownFilters(ClientContext& context, LogicalGet& get, FunctionData* bind_data,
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
  FederationCollectScanConjuncts(context, get, catalog, *result.TableRead(), result.TableRead()->text_columns,
                                 result.StatementByteLimit(), filters, *narrowing);
}

}
