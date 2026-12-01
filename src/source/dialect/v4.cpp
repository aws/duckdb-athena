// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <string_view>

#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/parser/common_table_expression_info.hpp"
#include "duckdb/parser/expression/cast_expression.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/expression/type_expression.hpp"
#include "duckdb/parser/expression/window_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/query_node/recursive_cte_node.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/query_node/set_operation_node.hpp"
#include "duckdb/parser/result_modifier.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/expressionlistref.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "source/dialect/athena_dialect.hpp"
#include "source/dialect/dialect.hpp"

namespace duckdb {

namespace {

constexpr std::string_view LOSSY_TYPE_NAMES[] = {"TIMETZ",   "TIME WITH TIME ZONE", "UHUGEINT", "UINT128", "BIT",
                                                 "BITSTRING"};

constexpr std::string_view LOSSY_TYPE_PRODUCERS[] = {"get_current_time", "bitstring", "bitstring_agg", "md5_number"};

constexpr std::string_view CURRENT_TIME_NAME = "current_time";

constexpr idx_t UHUGEINT_LITERAL_MIN_DIGITS = 39;
constexpr idx_t CATALOG_QUALIFIED_COLUMN_NAMES = 4;

constexpr const char* PERCENTAGE_LIMIT = "a percentage LIMIT";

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

bool LiteralBindsToLossyType(const Literal& literal) {
  switch (literal.kind) {
    case LiteralKind::BIT:
      return true;
    case LiteralKind::INTEGER:
      return !literal.text.empty() && literal.text[0] != '-' && literal.text.size() >= UHUGEINT_LITERAL_MIN_DIGITS &&
             literal.ToValue().type().id() == LogicalTypeId::UHUGEINT;
    default:
      return false;
  }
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

  void WalkCtes(const QueryNode& node) {
    for (const auto& entry : node.cte_map.map) {
      if (entry.second->materialized != CTEMaterialize::CTE_MATERIALIZE_DEFAULT) {
        return Refuse("a CTE materialization hint");
      }
      WalkOptionalNode(entry.second->query_node);
    }
  }

  void WalkModifier(const ResultModifier& modifier) {
    switch (modifier.type) {
      case ResultModifierType::LIMIT_MODIFIER: {
        auto& limit = modifier.Cast<LimitModifier>();
        if (limit.limit_type == LimitValueType::PERCENTAGE) {
          return Refuse(PERCENTAGE_LIMIT);
        }
        WalkOptional(limit.limit);
        WalkOptional(limit.offset);
        break;
      }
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
      case ResultModifierType::LEGACY_LIMIT_PERCENT_MODIFIER:
        return Refuse(PERCENTAGE_LIMIT);
      default:
        return Refuse(EnumUtil::ToChars<ResultModifierType>(modifier.type));
    }
  }

  void WalkSelect(const SelectNode& select) {
    if (select.sample) {
      return Refuse("USING SAMPLE");
    }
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

  void WalkNode(const QueryNode& node) {
    if (Refused()) {
      return;
    }
    WalkCtes(node);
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
      default:
        return Refuse(EnumUtil::ToChars<QueryNodeType>(node.type));
    }
  }

  void WalkJoin(const JoinRef& join) {
    switch (join.ref_type) {
      case JoinRefType::REGULAR:
      case JoinRefType::NATURAL:
      case JoinRefType::CROSS:
        break;
      default:
        return Refuse(StringUtil::Format("%s JOIN", EnumUtil::ToChars<JoinRefType>(join.ref_type)));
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

  void WalkTableRef(const TableRef& ref) {
    if (Refused()) {
      return;
    }
    if (ref.sample) {
      return Refuse("TABLESAMPLE");
    }
    switch (ref.type) {
      case TableReferenceType::JOIN:
        return WalkJoin(ref.Cast<JoinRef>());
      case TableReferenceType::SUBQUERY:
        return WalkSubquery(ref.Cast<SubqueryRef>().subquery);
      case TableReferenceType::EXPRESSION_LIST:
        return WalkExpressionList(ref.Cast<ExpressionListRef>());
      case TableReferenceType::PIVOT:
        return Refuse("PIVOT");
      case TableReferenceType::TABLE_FUNCTION:
        return Refuse("a table function");
      case TableReferenceType::SHOW_REF:
        return Refuse("a SHOW, DESCRIBE or SUMMARIZE");
      case TableReferenceType::COLUMN_DATA:
        return Refuse("in-memory rows");
      case TableReferenceType::BASE_TABLE:
      case TableReferenceType::EMPTY_FROM:
        return;
      default:
        return Refuse(EnumUtil::ToChars<TableReferenceType>(ref.type));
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
        Refuse("CAST to " + target.ToString());
        return true;
      }
      case ExpressionClass::TYPE:
        if (!IsOrContainsLossyType(expression.Cast<TypeExpression>())) {
          return false;
        }
        Refuse("the type " + expression.ToString());
        return true;
      case ExpressionClass::CONSTANT:
        if (!LiteralBindsToLossyType(expression.Cast<ConstantExpression>().GetLiteral())) {
          return false;
        }
        Refuse("the literal " + expression.ToString());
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
