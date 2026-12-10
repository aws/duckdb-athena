// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <string_view>

#include "duckdb/common/string_util.hpp"
#include "duckdb/parser/common_table_expression_info.hpp"
#include "duckdb/parser/expression/cast_expression.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/expression/type_expression.hpp"
#include "duckdb/parser/expression/window_expression.hpp"
#include "duckdb/parser/parsed_data/copy_info.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/query_node/copy_query_node.hpp"
#include "duckdb/parser/query_node/recursive_cte_node.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/query_node/set_operation_node.hpp"
#include "duckdb/parser/result_modifier.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/expressionlistref.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/parser/tableref/pivotref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "source/dialect/athena_dialect.hpp"
#include "source/dialect/dialect.hpp"

namespace duckdb {

namespace {

constexpr std::string_view LOSSY_TYPE_NAMES[] = {"TIMETZ", "TIME WITH TIME ZONE", "BIT", "BITSTRING"};

constexpr std::string_view LOSSY_TYPE_PRODUCERS[] = {"get_current_time", "bitstring", "bitstring_agg"};

constexpr std::string_view CURRENT_TIME_NAME = "current_time";

constexpr idx_t CATALOG_QUALIFIED_COLUMN_NAMES = 4;

constexpr const char* NO_PUSHDOWN_DIALECT = "an engine without a pushdown dialect";

template <size_t N>
bool MatchesAnyIgnoringCase(const string& name, const std::string_view (&candidates)[N]) {
  for (const auto candidate : candidates) {
    if (StringUtil::CIEquals(name.c_str(), name.size(), candidate.data(), candidate.size())) {
      return true;
    }
  }
  return false;
}

bool IsOrContainsLossyType(const TypeExpression& type) {
  if (MatchesAnyIgnoringCase(type.GetTypeName().GetIdentifierName(), LOSSY_TYPE_NAMES)) {
    return true;
  }
  for (const auto& child : type.GetChildren()) {
    if (child->GetExpressionClass() == ExpressionClass::TYPE && IsOrContainsLossyType(child->Cast<TypeExpression>())) {
      return true;
    }
  }
  return false;
}

class V4Walker {
 public:
  explicit V4Walker(const Identifier& catalog) : catalog_(catalog) {}

  string Refusal(const QueryNode& node) {
    WalkNode(node);
    return refusal_;
  }

  string Refusal(const ParsedExpression& expression) {
    WalkExpression(expression);
    return refusal_;
  }

 private:
  void Refuse(string construct) {
    if (refusal_.empty()) {
      refusal_ = std::move(construct);
    }
  }

  bool Refused() const { return !refusal_.empty(); }

  bool RefusesLossyProducer(const Identifier& function) {
    const auto& name = function.GetIdentifierName();
    if (!MatchesAnyIgnoringCase(name, LOSSY_TYPE_PRODUCERS)) {
      return false;
    }
    Refuse(name + "()");
    return true;
  }

  void WalkOptional(const unique_ptr<ParsedExpression>& expression) {
    if (expression) {
      WalkExpression(*expression);
    }
  }

  void WalkOptionalNode(const unique_ptr<QueryNode>& node) {
    if (node) {
      WalkNode(*node);
    }
  }

  void WalkOptionalTableRef(const unique_ptr<TableRef>& ref) {
    if (ref) {
      WalkTableRef(*ref);
    }
  }

  void WalkSubquery(const unique_ptr<SelectStatement>& subquery) {
    if (subquery && subquery->node) {
      WalkNode(*subquery->node);
    }
  }

  void WalkModifier(const ResultModifier& modifier) {
    switch (modifier.type) {
      case ResultModifierType::LIMIT_MODIFIER:
        WalkOptional(modifier.Cast<LimitModifier>().limit);
        WalkOptional(modifier.Cast<LimitModifier>().offset);
        break;
      case ResultModifierType::ORDER_MODIFIER:
        for (const auto& order : modifier.Cast<OrderModifier>().orders) {
          WalkOptional(order.expression);
        }
        break;
      case ResultModifierType::DISTINCT_MODIFIER:
        for (const auto& target : modifier.Cast<DistinctModifier>().distinct_on_targets) {
          WalkOptional(target);
        }
        break;
      default:
        break;
    }
  }

  void WalkSelect(const SelectNode& select) {
    for (const auto& entry : select.select_list) {
      WalkOptional(entry);
    }
    for (const auto& entry : select.groups.group_expressions) {
      WalkOptional(entry);
    }
    WalkOptional(select.where_clause);
    WalkOptional(select.having);
    WalkOptional(select.qualify);
    WalkOptionalTableRef(select.from_table);
  }

  void WalkCopy(const CopyInfo& info) {
    WalkOptional(info.file_path_expression);
    for (const auto& option : info.parsed_options) {
      WalkOptional(option.second);
    }
    WalkOptionalNode(info.select_statement);
  }

  void WalkNode(const QueryNode& node) {
    if (Refused()) {
      return;
    }
    for (const auto& entry : node.cte_map.map) {
      WalkOptionalNode(entry.second->query_node);
    }
    for (const auto& modifier : node.modifiers) {
      WalkModifier(*modifier);
    }
    switch (node.type) {
      case QueryNodeType::SELECT_NODE:
        WalkSelect(node.Cast<SelectNode>());
        break;
      case QueryNodeType::SET_OPERATION_NODE:
        for (const auto& child : node.Cast<SetOperationNode>().children) {
          WalkOptionalNode(child);
        }
        break;
      case QueryNodeType::RECURSIVE_CTE_NODE:
        WalkOptionalNode(node.Cast<RecursiveCTENode>().left);
        WalkOptionalNode(node.Cast<RecursiveCTENode>().right);
        break;
      case QueryNodeType::COPY_QUERY_NODE:
        if (node.Cast<CopyQueryNode>().info) {
          WalkCopy(*node.Cast<CopyQueryNode>().info);
        }
        break;
      default:
        break;
    }
  }

  void WalkJoin(const JoinRef& join) {
    if (join.ref_type == JoinRefType::NEAREST) {
      return Refuse("NEAREST JOIN");
    }
    WalkOptional(join.condition);
    WalkOptionalTableRef(join.left);
    WalkOptionalTableRef(join.right);
  }

  void WalkExpressionList(const ExpressionListRef& ref) {
    for (const auto& row : ref.values) {
      for (const auto& value : row) {
        WalkOptional(value);
      }
    }
  }

  void WalkPivot(const PivotRef& pivot) {
    for (const auto& aggregate : pivot.aggregates) {
      WalkOptional(aggregate);
    }
    for (const auto& column : pivot.pivots) {
      for (const auto& expression : column.pivot_expressions) {
        WalkOptional(expression);
      }
      for (const auto& entry : column.entries) {
        WalkOptional(entry.expr);
      }
      WalkOptionalNode(column.subquery);
    }
    WalkOptionalTableRef(pivot.source);
  }

  void WalkTableRef(const TableRef& ref) {
    if (Refused()) {
      return;
    }
    switch (ref.type) {
      case TableReferenceType::JOIN:
        return WalkJoin(ref.Cast<JoinRef>());
      case TableReferenceType::SUBQUERY:
        return WalkSubquery(ref.Cast<SubqueryRef>().subquery);
      case TableReferenceType::EXPRESSION_LIST:
        return WalkExpressionList(ref.Cast<ExpressionListRef>());
      case TableReferenceType::PIVOT:
        return WalkPivot(ref.Cast<PivotRef>());
      case TableReferenceType::TABLE_FUNCTION:
        return Refuse("a table function");
      case TableReferenceType::SHOW_REF:
        return Refuse("a SHOW, DESCRIBE or SUMMARIZE");
      case TableReferenceType::COLUMN_DATA:
        return Refuse("in-memory rows");
      default:
        return;
    }
  }

  bool RefusesColumnRef(const ColumnRefExpression& column) {
    const auto& names = column.ColumnNames();
    if (names.size() > CATALOG_QUALIFIED_COLUMN_NAMES && names[0] == catalog_) {
      Refuse(
          "a column reference qualified down to the catalog and into a struct field, which the engine strips to "
          "its last two names unless the table alias qualifies it");
      return true;
    }
    if (names.size() != 1) {
      return false;
    }
    const auto& name = names[0].GetIdentifierName();
    if (!StringUtil::CIEquals(name.c_str(), name.size(), CURRENT_TIME_NAME.data(), CURRENT_TIME_NAME.size())) {
      return false;
    }
    Refuse(string(CURRENT_TIME_NAME));
    return true;
  }

  bool RefusesExpression(const ParsedExpression& expression) {
    switch (expression.GetExpressionClass()) {
      case ExpressionClass::CAST: {
        const auto& target = expression.Cast<CastExpression>().TargetType();
        if (!IsOrContainsLossyType(target)) {
          return false;
        }
        Refuse("a CAST to BIT or TIMETZ");
        return true;
      }
      case ExpressionClass::TYPE:
        if (!IsOrContainsLossyType(expression.Cast<TypeExpression>())) {
          return false;
        }
        Refuse("a BIT or TIMETZ type");
        return true;
      case ExpressionClass::CONSTANT:
        if (expression.Cast<ConstantExpression>().GetLiteral().kind != LiteralKind::BIT) {
          return false;
        }
        Refuse("a BIT literal");
        return true;
      case ExpressionClass::FUNCTION:
        return RefusesLossyProducer(expression.Cast<FunctionExpression>().FunctionName());
      case ExpressionClass::WINDOW:
        return RefusesLossyProducer(expression.Cast<WindowExpression>().FunctionName());
      case ExpressionClass::COLUMN_REF:
        return RefusesColumnRef(expression.Cast<ColumnRefExpression>());
      default:
        return false;
    }
  }

  void WalkExpression(const ParsedExpression& expression) {
    if (Refused() || RefusesExpression(expression)) {
      return;
    }
    if (expression.GetExpressionClass() == ExpressionClass::SUBQUERY) {
      WalkSubquery(expression.Cast<SubqueryExpression>().Subquery());
    }
    ParsedExpressionIterator::EnumerateChildren(expression,
                                                [&](const ParsedExpression& child) { WalkExpression(child); });
  }

  const Identifier& catalog_;
  string refusal_;
};

string RefusalV4(const QueryNode& node, const Identifier& catalog) { return V4Walker(catalog).Refusal(node); }

string ExpressionRefusalV4(const ParsedExpression& expression, const Identifier& catalog) {
  return V4Walker(catalog).Refusal(expression);
}

string RenderAsDuckDB(const QueryNode& node) { return node.ToString(); }

string RenderStatementAsDuckDB(const SQLStatement& statement) { return statement.ToString(); }

string RefusalNoNode(const QueryNode& node, const Identifier& catalog) {
  return TableFreeSelect(node) && PortableSqlAccepts(node, catalog, false) ? string() : NO_PUSHDOWN_DIALECT;
}

string RefusalNoExpression(const ParsedExpression& expression, const Identifier& catalog) {
  return PortableSqlAccepts(expression, catalog) ? string() : NO_PUSHDOWN_DIALECT;
}

}

const AthenaDialect ATHENA_DIALECT_V4{"athena-v4", RefusalV4, ExpressionRefusalV4, RenderAsDuckDB,
                                      RenderStatementAsDuckDB};

const AthenaDialect ATHENA_DIALECT_NONE{"athena-no-pushdown", RefusalNoNode, RefusalNoExpression, RenderAsDuckDB,
                                        RenderStatementAsDuckDB};

}
