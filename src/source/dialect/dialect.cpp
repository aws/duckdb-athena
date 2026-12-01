// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "source/dialect/dialect.hpp"

#include "diagnostics/log.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/decimal.hpp"
#include "duckdb/common/value_operations/value_operations.hpp"
#include "duckdb/parser/expression/between_expression.hpp"
#include "duckdb/parser/expression/case_expression.hpp"
#include "duckdb/parser/expression/cast_expression.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/comparison_expression.hpp"
#include "duckdb/parser/expression/conjunction_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/operator_expression.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/expression/type_expression.hpp"
#include "duckdb/parser/parsed_data/alter_table_info.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/query_node/set_operation_node.hpp"
#include "duckdb/parser/result_modifier.hpp"
#include "duckdb/parser/statement/alter_statement.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/expressionlistref.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "engine/engine_compat.hpp"

namespace duckdb {

FederationDialect ParseFederationDialect(const string& declared) {
  if (declared.empty() || StringUtil::CIEquals(declared, "duckdb")) {
    return FederationDialect::DUCKDB;
  }
  return FederationDialect::FOREIGN;
}

const char* FederationDialectDefaultName(FederationDialect dialect) {
  switch (dialect) {
    case FederationDialect::DUCKDB:
      return "duckdb";
    case FederationDialect::SOURCE:
      return "source";
    default:
      return "foreign";
  }
}

bool IdentifierFoldsSafely(const string& name) {
  for (auto c : name) {
    if (c >= 'A' && c <= 'Z') {
      return false;
    }
  }
  return true;
}

bool StarHasModifiers(const StarExpression& star) {
  return !star.ExcludeList().empty() || !star.ReplaceList().empty() || !star.RenameList().empty() ||
         star.Expression() || star.IsColumns();
}

namespace {

bool AcceptsCastTargetSpelling(const string& spelling) {
  auto rendered = StringUtil::Upper(spelling);
  if (rendered.find('[') != string::npos) {
    return false;
  }
  const auto cut = rendered.find_first_of("( ");
  const auto base = cut == string::npos ? rendered : rendered.substr(0, cut);
  static const char* const PORTABLE[] = {"BOOLEAN", "SMALLINT", "INTEGER", "BIGINT", "FLOAT",     "DECIMAL",
                                         "NUMERIC", "VARCHAR",  "DATE",    "TIME",   "TIMESTAMP", "INTERVAL"};
  for (const auto* candidate : PORTABLE) {
    if (base == candidate) {
      return true;
    }
  }
  return false;
}

bool AcceptsCastTargetType(const LogicalType& type) {
  if (type.id() != LogicalTypeId::UNBOUND && !type.GetAlias().empty()) {
    return false;
  }
  return AcceptsCastTargetSpelling(type.ToString());
}

bool AcceptsCastTargetType(const TypeExpression& type) {
  if (!type.GetSchema().GetIdentifierName().empty() || !type.GetCatalog().GetIdentifierName().empty()) {
    return false;
  }
  return AcceptsCastTargetSpelling(type.ToString());
}

bool AcceptsLiteralType(const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::SQLNULL:
    case LogicalTypeId::DOUBLE:
      return type.GetAlias().empty();
    default:
      return AcceptsCastTargetType(type);
  }
}

bool AcceptsFunctionName(const string& name) {
  static const char* const PORTABLE[] = {"count", "count_star", "sum",  "min",    "max",      "avg",    "abs",
                                         "lower", "upper",      "trim", "length", "coalesce", "nullif", "substring"};
  for (const auto* candidate : PORTABLE) {
    if (StringUtil::CIEquals(name, candidate)) {
      return true;
    }
  }
  return false;
}

bool AcceptsConstant(const ConstantExpression& constant) {
  const auto value = constant.GetLiteral().ToValue();
  if (value.IsNull()) {
    return value.type().id() == LogicalTypeId::SQLNULL || AcceptsCastTargetType(value.type());
  }
  if (!AcceptsLiteralType(value.type())) {
    return false;
  }
  if (value.type().id() == LogicalTypeId::DOUBLE) {
    return Value::DoubleIsFinite(DoubleValue::Get(value));
  }
  if (value.type().id() == LogicalTypeId::FLOAT) {
    return Value::FloatIsFinite(FloatValue::Get(value));
  }
  return true;
}

bool AcceptsCast(const CastExpression& cast) { return !cast.IsTryCast() && AcceptsCastTargetType(cast.TargetType()); }

bool AcceptsOperator(ExpressionType type) {
  switch (type) {
    case ExpressionType::OPERATOR_NOT:
    case ExpressionType::OPERATOR_IS_NULL:
    case ExpressionType::OPERATOR_IS_NOT_NULL:
    case ExpressionType::COMPARE_IN:
    case ExpressionType::COMPARE_NOT_IN:
    case ExpressionType::OPERATOR_COALESCE:
      return true;
    default:
      return false;
  }
}

class PortableSqlGate {
 public:
  PortableSqlGate(const Identifier& catalog, bool tables_allowed)
      : catalog_(catalog), tables_allowed_(tables_allowed) {}

  bool AcceptsNode(const QueryNode& node) const;
  bool AcceptsExpression(const ParsedExpression& expr) const;

 private:
  bool AcceptsIdentifier(const Identifier& id) const {
    return id == catalog_ || IdentifierFoldsSafely(id.GetIdentifierName());
  }
  bool AcceptsIdentifiers(const vector<Identifier>& ids) const;
  bool AcceptsOptionalExpression(const unique_ptr<ParsedExpression>& expr) const {
    return !expr || AcceptsExpression(*expr);
  }
  bool AcceptsExpressionList(const ExpressionListRef& ref) const;
  bool AcceptsOrderModifier(const OrderModifier& order) const;
  bool AcceptsModifier(const ResultModifier& modifier) const;
  bool AcceptsModifiers(const QueryNode& node) const;
  bool AcceptsSetOperation(const SetOperationNode& setop) const;
  bool AcceptsSelect(const SelectNode& select) const;
  bool AcceptsTableRef(const TableRef& ref) const;
  bool AcceptsJoin(const JoinRef& join) const;
  bool AcceptsColumnRef(const ColumnRefExpression& column) const;
  bool AcceptsFunction(const FunctionExpression& function) const;
  bool AcceptsChildren(const ParsedExpression& expr) const;

  const Identifier& catalog_;
  const bool tables_allowed_;
};

bool PortableSqlGate::AcceptsIdentifiers(const vector<Identifier>& ids) const {
  for (const auto& id : ids) {
    if (!AcceptsIdentifier(id)) {
      return false;
    }
  }
  return true;
}

bool PortableSqlGate::AcceptsExpressionList(const ExpressionListRef& ref) const {
  for (const auto& row : ref.values) {
    for (const auto& value : row) {
      if (!AcceptsOptionalExpression(value)) {
        return false;
      }
    }
  }
  return true;
}

bool PortableSqlGate::AcceptsOrderModifier(const OrderModifier& order) const {
  for (const auto& entry : order.orders) {
    if (!AcceptsOptionalExpression(entry.expression)) {
      return false;
    }
  }
  return true;
}

bool PortableSqlGate::AcceptsModifier(const ResultModifier& modifier) const {
  switch (modifier.type) {
    case ResultModifierType::LIMIT_MODIFIER: {
      auto& limit = modifier.Cast<LimitModifier>();
      return limit.limit_type != LimitValueType::PERCENTAGE && AcceptsOptionalExpression(limit.limit) &&
             AcceptsOptionalExpression(limit.offset);
    }
    case ResultModifierType::ORDER_MODIFIER:
      return AcceptsOrderModifier(modifier.Cast<OrderModifier>());
    case ResultModifierType::DISTINCT_MODIFIER:
      return modifier.Cast<DistinctModifier>().distinct_on_targets.empty();
    default:
      return false;
  }
}

bool PortableSqlGate::AcceptsModifiers(const QueryNode& node) const {
  for (const auto& modifier : node.modifiers) {
    if (!AcceptsModifier(*modifier)) {
      return false;
    }
  }
  return true;
}

bool IsLiteral(const ParsedExpression& expr) {
  if (expr.GetExpressionClass() == ExpressionClass::CAST) {
    return expr.Cast<CastExpression>().Child().GetExpressionClass() == ExpressionClass::CONSTANT;
  }
  return expr.GetExpressionClass() == ExpressionClass::CONSTANT;
}

bool IsIntegerLiteral(const ParsedExpression& expr) {
  return expr.GetExpressionClass() == ExpressionClass::CONSTANT &&
         expr.Cast<ConstantExpression>().GetLiteral().kind == LiteralKind::INTEGER;
}

optional<LogicalType> WrittenType(const TypeExpression& type) {
  const auto id = TransformStringToLogicalTypeId(type.GetTypeName().GetIdentifierName());
  const auto& children = type.GetChildren();
  if (id == LogicalTypeId::UNBOUND || id == LogicalTypeId::INVALID || id == LogicalTypeId::TIMESTAMP_TZ ||
      id == LogicalTypeId::TIME_TZ) {
    return nullopt;
  }
  if (children.empty()) {
    LogicalType plain(id);
    return plain.IsComplete() ? optional<LogicalType>(plain) : nullopt;
  }
  if (id != LogicalTypeId::DECIMAL || children.size() != 2 || !IsIntegerLiteral(*children[0]) ||
      !IsIntegerLiteral(*children[1])) {
    return nullopt;
  }
  const auto width = children[0]->Cast<ConstantExpression>().GetLiteral().ToValue().GetValue<int64_t>();
  const auto scale = children[1]->Cast<ConstantExpression>().GetLiteral().ToValue().GetValue<int64_t>();
  if (width < 1 || width > int64_t(DecimalWidth<hugeint_t>::max) || scale < 0 || scale > width) {
    return nullopt;
  }
  return LogicalType::DECIMAL(uint8_t(width), uint8_t(scale));
}

optional<Value> LiteralValue(const ParsedExpression& expr, const LogicalType& type) {
  if (expr.GetExpressionClass() == ExpressionClass::CONSTANT) {
    return expr.Cast<ConstantExpression>().GetLiteral().ToValue();
  }
  const auto& cast = expr.Cast<CastExpression>();
  auto folded = cast.Child().Cast<ConstantExpression>().GetLiteral().ToValue().DefaultTryCastAs(type);
  if (!folded && cast.IsTryCast()) {
    return Value(type);
  }
  return folded;
}

string LiteralTypeText(const ParsedExpression& expr) {
  if (expr.GetExpressionClass() == ExpressionClass::CAST) {
    return expr.Cast<CastExpression>().TargetType().ToString();
  }
  return TypeExpression::FromLogicalType(expr.Cast<ConstantExpression>().GetLiteral().ToValue().type())->ToString();
}

bool AliasIsTheFoldedCast(const ParsedExpression& expr) {
  const auto& alias = expr.GetAlias().GetIdentifierName();
  try {
    auto parsed = FederationBuiltinParser().ParseExpressionList(alias);
    if (parsed.size() != 1 || parsed[0]->GetExpressionClass() != ExpressionClass::CAST || !IsLiteral(*parsed[0]) ||
        parsed[0]->ToString() != alias) {
      return false;
    }
    const auto& cast = parsed[0]->Cast<CastExpression>();
    if (cast.TargetType().ToString() != LiteralTypeText(expr)) {
      return false;
    }
    const auto type = WrittenType(cast.TargetType());
    if (!type) {
      return false;
    }
    const auto named = LiteralValue(cast, *type);
    const auto value = LiteralValue(expr, *type);
    return named && value && named->type() == value->type() && ValueOperations::NotDistinctFrom(*named, *value);
  } catch (std::exception& ex) {
    FederationRethrowFatal(ex);
    return false;
  }
}

bool AliasMatchesLiteral(const ParsedExpression& expr) {
  return IsLiteral(expr) && (expr.GetAlias().GetIdentifierName() == expr.ToString() || AliasIsTheFoldedCast(expr));
}

bool PortableSqlGate::AcceptsSelect(const SelectNode& select) const {
  if (select.sample || select.qualify) {
    return false;
  }
  if (select.aggregate_handling == AggregateHandling::FORCE_AGGREGATES) {
    return false;
  }
  if (select.groups.grouping_sets.size() > 1) {
    return false;
  }
  for (const auto& entry : select.select_list) {
    if (!entry || !AcceptsExpression(*entry)) {
      return false;
    }
    if (entry->HasAlias() && !AcceptsIdentifier(entry->GetAlias()) && !AliasMatchesLiteral(*entry)) {
      return false;
    }
  }
  for (const auto& entry : select.groups.group_expressions) {
    if (!AcceptsOptionalExpression(entry)) {
      return false;
    }
  }
  if (!AcceptsOptionalExpression(select.where_clause) || !AcceptsOptionalExpression(select.having)) {
    return false;
  }
  return !select.from_table || AcceptsTableRef(*select.from_table);
}

bool PortableSqlGate::AcceptsJoin(const JoinRef& join) const {
  switch (join.ref_type) {
    case JoinRefType::REGULAR:
    case JoinRefType::CROSS:
    case JoinRefType::NATURAL:
      break;
    default:
      return false;
  }
  switch (join.type) {
    case JoinType::INNER:
    case JoinType::LEFT:
    case JoinType::RIGHT:
    case JoinType::OUTER:
      break;
    default:
      return false;
  }
  if (!join.duplicate_eliminated_columns.empty() || join.ranking_expression) {
    return false;
  }
  if (!AcceptsIdentifiers(join.using_columns)) {
    return false;
  }
  if (!AcceptsOptionalExpression(join.condition)) {
    return false;
  }
  return (!join.left || AcceptsTableRef(*join.left)) && (!join.right || AcceptsTableRef(*join.right));
}

bool PortableSqlGate::AcceptsTableRef(const TableRef& ref) const {
  if (ref.sample) {
    return false;
  }
  if (!AcceptsIdentifier(ref.alias) || !AcceptsIdentifiers(ref.column_name_alias)) {
    return false;
  }
  switch (ref.type) {
    case TableReferenceType::BASE_TABLE: {
      auto& base = ref.Cast<BaseTableRef>();
      if (!tables_allowed_ || base.at_clause) {
        return false;
      }
      const auto& qualified = base.GetQualifiedName();
      return AcceptsIdentifier(qualified.Catalog()) && AcceptsIdentifier(qualified.Schema()) &&
             AcceptsIdentifier(qualified.Name());
    }
    case TableReferenceType::JOIN:
      return AcceptsJoin(ref.Cast<JoinRef>());
    case TableReferenceType::SUBQUERY: {
      auto& subquery = ref.Cast<SubqueryRef>();
      return subquery.subquery && subquery.subquery->node && AcceptsNode(*subquery.subquery->node);
    }
    case TableReferenceType::EMPTY_FROM:
      return true;
    case TableReferenceType::EXPRESSION_LIST:
      return AcceptsExpressionList(ref.Cast<ExpressionListRef>());
    default:
      return false;
  }
}

bool PortableSqlGate::AcceptsColumnRef(const ColumnRefExpression& column) const {
  const auto& names = column.ColumnNames();
  const idx_t start = names.size() == 3 && names[0] == catalog_ ? 1 : 0;
  if (names.size() - start > 2) {
    return false;
  }
  for (idx_t i = start; i < names.size(); i++) {
    if (!AcceptsIdentifier(names[i])) {
      return false;
    }
  }
  return true;
}

bool PortableSqlGate::AcceptsFunction(const FunctionExpression& function) const {
  const auto& qualified = function.GetQualifiedName();
  if (!qualified.Catalog().empty() || !qualified.Schema().empty()) {
    return false;
  }
  if (!AcceptsFunctionName(function.FunctionName().GetIdentifierName())) {
    return false;
  }
  if (function.ExportState() || (function.OrderBy() && !function.OrderBy()->orders.empty())) {
    return false;
  }
  for (const auto& argument : function.GetArguments()) {
    if (argument.HasName()) {
      return false;
    }
  }
  return AcceptsOptionalExpression(function.Filter());
}

bool PortableSqlGate::AcceptsChildren(const ParsedExpression& expr) const {
  bool ok = true;
  ParsedExpressionIterator::EnumerateChildren(expr, [&](const ParsedExpression& child) {
    if (!ok) {
      return;
    }
    ok = AcceptsExpression(child);
  });
  return ok;
}

bool PortableSqlGate::AcceptsExpression(const ParsedExpression& expr) const {
  bool ok = true;
  switch (expr.GetExpressionClass()) {
    case ExpressionClass::COLUMN_REF:
      return AcceptsColumnRef(expr.Cast<ColumnRefExpression>());
    case ExpressionClass::CONSTANT:
      return AcceptsConstant(expr.Cast<ConstantExpression>());
    case ExpressionClass::CONJUNCTION:
    case ExpressionClass::COMPARISON:
    case ExpressionClass::BETWEEN:
    case ExpressionClass::CASE:
      break;
    case ExpressionClass::CAST:
      ok = AcceptsCast(expr.Cast<CastExpression>());
      break;
    case ExpressionClass::OPERATOR:
      ok = AcceptsOperator(expr.GetExpressionType());
      break;
    case ExpressionClass::FUNCTION:
      ok = AcceptsFunction(expr.Cast<FunctionExpression>());
      break;
    case ExpressionClass::STAR: {
      auto& star = expr.Cast<StarExpression>();
      return star.RelationName().empty() && !StarHasModifiers(star);
    }
    case ExpressionClass::SUBQUERY: {
      auto& subquery = expr.Cast<SubqueryExpression>();
      ok = subquery.Subquery() && subquery.Subquery()->node && AcceptsNode(*subquery.Subquery()->node);
      break;
    }
    default:
      return false;
  }
  return ok && AcceptsChildren(expr);
}

bool PortableSqlGate::AcceptsNode(const QueryNode& node) const {
  if (!node.cte_map.map.empty()) {
    return false;
  }
  if (!AcceptsModifiers(node)) {
    return false;
  }
  switch (node.type) {
    case QueryNodeType::SELECT_NODE:
      return AcceptsSelect(node.Cast<SelectNode>());
    case QueryNodeType::SET_OPERATION_NODE:
      return AcceptsSetOperation(node.Cast<SetOperationNode>());
    default:
      return false;
  }
}

bool PortableSqlGate::AcceptsSetOperation(const SetOperationNode& setop) const {
  switch (setop.setop_type) {
    case SetOperationType::UNION:
    case SetOperationType::EXCEPT:
    case SetOperationType::INTERSECT:
      break;
    default:
      return false;
  }
  for (const auto& child : setop.children) {
    if (!child || !AcceptsNode(*child)) {
      return false;
    }
  }
  return true;
}

}  // namespace

optional_ptr<const Identifier> DdlRenameTarget(const SQLStatement& statement) {
  if (statement.type != StatementType::ALTER_STATEMENT) {
    return nullptr;
  }
  auto& info = *statement.Cast<AlterStatement>().info;
  if (info.type == AlterType::ALTER_TABLE &&
      info.Cast<AlterTableInfo>().alter_table_type == AlterTableType::RENAME_TABLE) {
    return &info.Cast<RenameTableInfo>().new_table_name;
  }
  if (info.type == AlterType::ALTER_VIEW && info.Cast<AlterViewInfo>().alter_view_type == AlterViewType::RENAME_VIEW) {
    return &info.Cast<RenameViewInfo>().new_view_name;
  }
  return nullptr;
}

bool TableFreeSelect(const QueryNode& node) {
  if (node.type != QueryNodeType::SELECT_NODE) {
    return false;
  }
  const auto& from = node.Cast<SelectNode>().from_table;
  return !from || from->type == TableReferenceType::EMPTY_FROM || from->type == TableReferenceType::EXPRESSION_LIST;
}

bool PortableSqlAccepts(const QueryNode& node, const Identifier& catalog, bool tables_allowed) {
  return PortableSqlGate(catalog, tables_allowed).AcceptsNode(node);
}

bool PortableSqlAccepts(const ParsedExpression& expression, const Identifier& catalog) {
  return PortableSqlGate(catalog, true).AcceptsExpression(expression);
}

}  // namespace duckdb
