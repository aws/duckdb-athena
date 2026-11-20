// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <algorithm>
#include <cstdlib>
#include <functional>
#include <type_traits>

#include "diagnostics/failure.hpp"
#include "diagnostics/log.hpp"
#include "duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/type_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry_retriever.hpp"
#include "duckdb/catalog/catalog_search_path.hpp"
#include "duckdb/catalog/entry_lookup_info.hpp"
#include "duckdb/common/arrow/arrow_wrapper.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/table/arrow.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/connection_manager.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/prepared_statement_data.hpp"
#include "duckdb/parser/column_definition.hpp"
#include "duckdb/parser/constraints/check_constraint.hpp"
#include "duckdb/parser/constraints/not_null_constraint.hpp"
#include "duckdb/parser/constraints/unique_constraint.hpp"
#include "duckdb/parser/expression/cast_expression.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/parameter_expression.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/parsed_data/alter_table_info.hpp"
#include "duckdb/parser/parsed_data/attach_info.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/parsed_data/create_type_info.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/parser/parsed_data/parse_info.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/query_node.hpp"
#include "duckdb/parser/query_node/delete_query_node.hpp"
#include "duckdb/parser/query_node/insert_query_node.hpp"
#include "duckdb/parser/query_node/merge_query_node.hpp"
#include "duckdb/parser/query_node/recursive_cte_node.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/query_node/set_operation_node.hpp"
#include "duckdb/parser/query_node/update_query_node.hpp"
#include "duckdb/parser/result_modifier.hpp"
#include "duckdb/parser/statement/alter_statement.hpp"
#include "duckdb/parser/statement/create_statement.hpp"
#include "duckdb/parser/statement/drop_statement.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/at_clause.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/expressionlistref.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/bound_statement.hpp"
#include "duckdb/planner/expression_binder/constant_binder.hpp"
#include "duckdb/planner/extension_callback.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/storage/database_size.hpp"
#include "duckdb/transaction/duck_transaction_manager.hpp"
#include "engine/catalog.hpp"
#include "engine/engine_compat.hpp"
#include "engine/qualifiers.hpp"
#include "engine/register.hpp"
#include "engine/remote_names.hpp"
#include "engine/scan.hpp"
#include "engine/transaction.hpp"
#include "engine/type_recovery.hpp"
#include "engine/write.hpp"
#include "settings/settings.hpp"
#include "source/dialect/dialect.hpp"
#include "source/remote_source.hpp"
#include "transport/arrow_ipc/arrow_result.hpp"
#include "transport/arrow_ipc/arrow_type_recovery.hpp"
#include "transport/arrow_ipc/stream_result.hpp"
#include "transport/chunk_queue.hpp"
#include "transport/http_stream.hpp"
#include "transport/http_transport.hpp"
#include "transport/service_error.hpp"

namespace duckdb {

namespace {

const char* WriteOperationName(QueryNodeType type) {
  switch (type) {
    case QueryNodeType::INSERT_QUERY_NODE:
      return "INSERT";
    case QueryNodeType::UPDATE_QUERY_NODE:
      return "UPDATE";
    case QueryNodeType::DELETE_QUERY_NODE:
      return "DELETE";
    case QueryNodeType::MERGE_QUERY_NODE:
      return "MERGE";
    case QueryNodeType::COPY_QUERY_NODE:
      return "COPY ... FROM";
    default:
      return "this statement";
  }
}

idx_t WriteNodeReturningCount(const QueryNode& node) {
  switch (node.type) {
    case QueryNodeType::INSERT_QUERY_NODE:
      return node.Cast<InsertQueryNode>().returning_list.size();
    case QueryNodeType::UPDATE_QUERY_NODE:
      return node.Cast<UpdateQueryNode>().returning_list.size();
    case QueryNodeType::DELETE_QUERY_NODE:
      return node.Cast<DeleteQueryNode>().returning_list.size();
    case QueryNodeType::MERGE_QUERY_NODE:
      return node.Cast<MergeQueryNode>().returning_list.size();
    default:
      return 0;
  }
}

StatementType WriteStatementType(QueryNodeType type) {
  switch (type) {
    case QueryNodeType::INSERT_QUERY_NODE:
      return StatementType::INSERT_STATEMENT;
    case QueryNodeType::UPDATE_QUERY_NODE:
      return StatementType::UPDATE_STATEMENT;
    case QueryNodeType::DELETE_QUERY_NODE:
      return StatementType::DELETE_STATEMENT;
    case QueryNodeType::MERGE_QUERY_NODE:
      return StatementType::MERGE_INTO_STATEMENT;
    default:
      return StatementType::INVALID_STATEMENT;
  }
}

void RefuseLocalObjectKind(const SQLStatement& statement, const string& catalog_name) {
  const auto type = DdlEntryKind(statement);
  switch (type) {
    case CatalogType::SEQUENCE_ENTRY:
    case CatalogType::TYPE_ENTRY:
    case CatalogType::MACRO_ENTRY:
    case CatalogType::TABLE_MACRO_ENTRY:
    case CatalogType::INDEX_ENTRY:
      throw FederationError<NotImplementedException>(
          FederationOperation::WRITE,
          "%s %s cannot run on catalog \"%s\": a %s has no counterpart in an Athena data catalog",
          StatementTypeToString(statement.type), ParseInfo::TypeToString(type), catalog_name,
          StringUtil::Lower(ParseInfo::TypeToString(type)));
    default:
      return;
  }
}

[[noreturn]] void RefuseWriteWithoutBaseTable(QueryNodeType type, FederationCatalog& catalog) {
  throw FederationError<NotImplementedException>(FederationOperation::WRITE,
                                                 "%s needs a base table target in catalog \"%s\"",
                                                 WriteOperationName(type), catalog.GetName().GetIdentifierName());
}

bool IsWriteQueryNode(const QueryNode& node) {
  switch (node.type) {
    case QueryNodeType::INSERT_QUERY_NODE:
    case QueryNodeType::UPDATE_QUERY_NODE:
    case QueryNodeType::DELETE_QUERY_NODE:
    case QueryNodeType::MERGE_QUERY_NODE:
      return true;
    default:
      return false;
  }
}

static void RefuseCteTarget(const QueryNode& node, const QualifiedName& target) {
  if (!target.Catalog().empty() || !target.Schema().empty() || !node.cte_map.map.contains(target.Name())) {
    return;
  }
  const char* refusal = node.type == QueryNodeType::DELETE_QUERY_NODE   ? "Can only delete from base table."
                        : node.type == QueryNodeType::UPDATE_QUERY_NODE ? "Can only update base table."
                                                                        : "Can only merge into base tables!";
  throw BinderException("%s Name it catalog.database.table to mean the table rather than the CTE.", refusal);
}

void ValidateWriteTarget(ClientContext& context, FederationCatalog& catalog, const QueryNode& node) {
  QualifiedName target;
  const TableRef* ref = nullptr;
  switch (node.type) {
    case QueryNodeType::INSERT_QUERY_NODE:
      target = node.Cast<InsertQueryNode>().qualified_name;
      break;
    case QueryNodeType::UPDATE_QUERY_NODE:
      ref = node.Cast<UpdateQueryNode>().table.get();
      break;
    case QueryNodeType::DELETE_QUERY_NODE:
      ref = node.Cast<DeleteQueryNode>().table.get();
      break;
    case QueryNodeType::MERGE_QUERY_NODE:
      ref = node.Cast<MergeQueryNode>().target.get();
      break;
    default:
      return;
  }
  if (node.type != QueryNodeType::INSERT_QUERY_NODE) {
    if (!ref || ref->type != TableReferenceType::BASE_TABLE) {
      RefuseWriteWithoutBaseTable(node.type, catalog);
    }
    target = ref->Cast<BaseTableRef>().GetQualifiedName();
    RefuseCteTarget(node, target);
  }
  auto& entry = *Catalog::GetEntry(
      context,
      EntryLookupInfo(CatalogType::TABLE_ENTRY, QualifiedName(catalog.GetName(), target.Schema(), target.Name())),
      OnEntryNotFound::THROW_EXCEPTION);
  if (entry.type == CatalogType::TABLE_ENTRY) {
    if (target.Schema() == DEFAULT_SCHEMA && !(entry.ParentSchema().name == DEFAULT_SCHEMA)) {
      throw FederationError<NotImplementedException>(
          FederationOperation::WRITE,
          "%s cannot run on catalog \"%s\": its target %s names DuckDB's default schema main, and this "
          "catalog lists no database called main, so the write would land in the catalog's default database. Name the "
          "table with its database, as %s.%s.%s.",
          WriteOperationName(node.type), catalog.GetName().GetIdentifierName(), target.ToString(),
          catalog.GetName().GetIdentifierName(), entry.ParentSchema().name.GetIdentifierName(),
          target.Name().GetIdentifierName());
    }
    return;
  }
  if (entry.type != CatalogType::VIEW_ENTRY) {
    RefuseWriteWithoutBaseTable(node.type, catalog);
  }
  throw FederationError<NotImplementedException>(
      FederationOperation::WRITE,
      "%s cannot run on \"%s\" in catalog \"%s\": Athena lists it as a view, and a view takes no writes. "
      "Write to the tables the view reads instead.",
      WriteOperationName(node.type), target.Name().GetIdentifierName(), catalog.GetName().GetIdentifierName());
}

optional_idx EstimateQueryNodeRows(ClientContext& context, const FederationCatalog& catalog, const QueryNode& node);

optional_idx EstimateTableRefRows(ClientContext& context, const FederationCatalog& catalog, const TableRef& ref) {
  switch (ref.type) {
    case TableReferenceType::BASE_TABLE:
      return catalog.DeclaredRowCount(ref.Cast<BaseTableRef>().GetQualifiedName());
    case TableReferenceType::EMPTY_FROM:
      return optional_idx(1);
    case TableReferenceType::SUBQUERY:
      return EstimateQueryNodeRows(context, catalog, *ref.Cast<SubqueryRef>().subquery->node);
    case TableReferenceType::JOIN: {
      auto& join = ref.Cast<JoinRef>();
      if (!join.left || !join.right) {
        return optional_idx();
      }
      const auto left = EstimateTableRefRows(context, catalog, *join.left);
      const auto right = EstimateTableRefRows(context, catalog, *join.right);
      if (!left.IsValid() || !right.IsValid()) {
        return optional_idx();
      }
      return optional_idx(MaxValue<idx_t>(left.GetIndex(), right.GetIndex()));
    }
    default:
      return optional_idx();
  }
}

bool IsAggregateFunctionName(ClientContext& context, const FunctionExpression& func) {
  if (!func.GetQualifiedName().Catalog().empty() || !func.GetQualifiedName().Schema().empty()) {
    return false;
  }
  const EntryLookupInfo lookup(CatalogType::AGGREGATE_FUNCTION_ENTRY,
                               QualifiedName(SYSTEM_CATALOG, DEFAULT_SCHEMA, func.FunctionName()));
  auto entry = Catalog::GetEntry(context, lookup, OnEntryNotFound::RETURN_NULL);
  return entry && entry->type == CatalogType::AGGREGATE_FUNCTION_ENTRY;
}

bool ContainsAggregate(ClientContext& context, const ParsedExpression& expr) {
  if (expr.GetExpressionClass() == ExpressionClass::FUNCTION &&
      IsAggregateFunctionName(context, expr.Cast<FunctionExpression>())) {
    return true;
  }
  bool found = false;
  ParsedExpressionIterator::EnumerateChildren(
      expr, [&](const ParsedExpression& child) { found = found || ContainsAggregate(context, child); });
  return found;
}

optional_idx ConstantLimit(const QueryNode& node) {
  optional_idx smallest;
  for (const auto& modifier : node.modifiers) {
    if (modifier->type != ResultModifierType::LIMIT_MODIFIER) {
      continue;
    }
    auto& limit = modifier->Cast<LimitModifier>();
    if (!limit.limit || limit.limit_type != LimitValueType::ROW_COUNT) {
      continue;
    }
    if (limit.limit->GetExpressionClass() != ExpressionClass::CONSTANT) {
      continue;
    }
    const auto value = limit.limit->Cast<ConstantExpression>().GetLiteral().ToValue();
    if (value.IsNull()) {
      continue;
    }
    int64_t rows = 0;
    try {
      rows = value.GetValue<int64_t>();
    } catch (std::exception& ex) {
      FederationRethrowFatal(ex);
      continue;
    }
    if (rows < 0) {
      continue;
    }
    const auto candidate = NumericCast<idx_t>(rows);
    if (!smallest.IsValid() || candidate < smallest.GetIndex()) {
      smallest = optional_idx(candidate);
    }
  }
  return smallest;
}

optional_idx EstimateQueryNodeRows(ClientContext& context, const FederationCatalog& catalog, const QueryNode& node) {
  optional_idx rows;
  switch (node.type) {
    case QueryNodeType::SELECT_NODE: {
      auto& select = node.Cast<SelectNode>();
      if (!select.from_table) {
        return optional_idx();
      }
      const bool grouped =
          !select.groups.group_expressions.empty() || select.aggregate_handling == AggregateHandling::FORCE_AGGREGATES;
      if (!grouped) {
        for (const auto& entry : select.select_list) {
          if (ContainsAggregate(context, *entry)) {
            return optional_idx(1);
          }
        }
      }
      rows = EstimateTableRefRows(context, catalog, *select.from_table);
      break;
    }
    case QueryNodeType::SET_OPERATION_NODE: {
      auto& setop = node.Cast<SetOperationNode>();
      if (setop.children.empty()) {
        return optional_idx();
      }
      idx_t total = 0;
      idx_t smallest = NumericLimits<idx_t>::Maximum();
      for (const auto& child : setop.children) {
        const auto child_rows = EstimateQueryNodeRows(context, catalog, *child);
        if (!child_rows.IsValid()) {
          return optional_idx();
        }
        total += child_rows.GetIndex();
        smallest = MinValue<idx_t>(smallest, child_rows.GetIndex());
      }
      switch (setop.setop_type) {
        case SetOperationType::EXCEPT:
          rows = EstimateQueryNodeRows(context, catalog, *setop.children[0]);
          break;
        case SetOperationType::INTERSECT:
          rows = optional_idx(smallest);
          break;
        default:
          rows = optional_idx(total);
          break;
      }
      break;
    }
    default:
      return optional_idx();
  }
  if (!rows.IsValid()) {
    return optional_idx();
  }
  const auto limit = ConstantLimit(node);
  if (limit.IsValid()) {
    return optional_idx(MinValue<idx_t>(rows.GetIndex(), limit.GetIndex()));
  }
  return rows;
}

bool FragmentOutputNames(const FederationCatalog& catalog, const QueryNode& node, vector<string>& out, bool& exact) {
  exact = true;
  if (node.type != QueryNodeType::SELECT_NODE) {
    return false;
  }
  auto& select = node.Cast<SelectNode>();
  if (select.select_list.empty()) {
    return false;
  }
  if (select.select_list.size() == 1 && select.select_list[0]->GetExpressionClass() == ExpressionClass::STAR) {
    auto& star = select.select_list[0]->Cast<StarExpression>();
    if (!star.RelationName().empty() || StarHasModifiers(star)) {
      return false;
    }
    if (!select.from_table || select.from_table->type != TableReferenceType::BASE_TABLE) {
      return false;
    }
    if (!select.from_table->column_name_alias.empty() || !node.cte_map.map.empty()) {
      return false;
    }
    auto& base = select.from_table->Cast<BaseTableRef>();
    auto info = catalog.FindTableInfo(base.GetQualifiedName());
    if (!info) {
      return false;
    }
    for (const auto& column : info->columns) {
      out.push_back(column.name);
    }
    return !out.empty();
  }
  for (auto& expr : select.select_list) {
    if (!expr) {
      return false;
    }
    if (expr->HasAlias()) {
      out.push_back(expr->GetAlias().GetIdentifierName());
      continue;
    }
    if (expr->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
      out.push_back(expr->Cast<ColumnRefExpression>().GetColumnName().GetIdentifierName());
      continue;
    }
    if (expr->GetExpressionClass() == ExpressionClass::STAR) {
      return false;
    }
    exact = false;
    out.push_back(expr->ToString());
  }
  return true;
}

void NormalizeCountStarNode(QueryNode& node);

void NormalizeCountStarTableRef(TableRef& ref);

void NormalizeCountStarExpression(ParsedExpression& expr, bool label) {
  if (expr.GetExpressionClass() == ExpressionClass::FUNCTION) {
    auto& function = expr.Cast<FunctionExpression>();
    if (StringUtil::CIEquals(function.FunctionName().GetIdentifierName(), "count_star") &&
        function.GetArguments().empty()) {
      const string printed = expr.ToString();
      function.SetFunctionName("count");
      function.GetArgumentsMutable().emplace_back(make_uniq<StarExpression>());
      if (label && !expr.HasAlias()) {
        expr.SetAlias(Identifier(printed));
      }
    }
  }
  if (expr.GetExpressionClass() == ExpressionClass::SUBQUERY) {
    auto& subquery = expr.Cast<SubqueryExpression>();
    if (subquery.SubqueryMutable() && subquery.SubqueryMutable()->node) {
      NormalizeCountStarNode(*subquery.SubqueryMutable()->node);
    }
  }
  ParsedExpressionIterator::EnumerateChildren(
      expr, [](ParsedExpression& child) { NormalizeCountStarExpression(child, false); });
}

void NormalizeCountStarTableRef(TableRef& ref) {
  switch (ref.type) {
    case TableReferenceType::JOIN: {
      auto& join = ref.Cast<JoinRef>();
      if (join.condition) {
        NormalizeCountStarExpression(*join.condition, false);
      }
      if (join.left) {
        NormalizeCountStarTableRef(*join.left);
      }
      if (join.right) {
        NormalizeCountStarTableRef(*join.right);
      }
      break;
    }
    case TableReferenceType::SUBQUERY: {
      auto& subquery = ref.Cast<SubqueryRef>();
      if (subquery.subquery && subquery.subquery->node) {
        NormalizeCountStarNode(*subquery.subquery->node);
      }
      break;
    }
    default:
      break;
  }
}

void NormalizeCountStarNode(QueryNode& node) {
  ParsedExpressionIterator::EnumerateQueryNodeModifiers(node, [](unique_ptr<ParsedExpression>& child) {
    if (child) {
      NormalizeCountStarExpression(*child, false);
    }
  });
  switch (node.type) {
    case QueryNodeType::SELECT_NODE: {
      auto& select = node.Cast<SelectNode>();
      for (auto& entry : select.select_list) {
        if (entry) {
          NormalizeCountStarExpression(*entry, true);
        }
      }
      for (auto& entry : select.groups.group_expressions) {
        if (entry) {
          NormalizeCountStarExpression(*entry, false);
        }
      }
      for (auto* entry : {&select.where_clause, &select.having, &select.qualify}) {
        if (*entry) {
          NormalizeCountStarExpression(**entry, false);
        }
      }
      if (select.from_table) {
        NormalizeCountStarTableRef(*select.from_table);
      }
      break;
    }
    case QueryNodeType::SET_OPERATION_NODE: {
      for (auto& child : node.Cast<SetOperationNode>().children) {
        if (child) {
          NormalizeCountStarNode(*child);
        }
      }
      break;
    }
    default:
      break;
  }
}

bool OutputNamesAreDistinct(const vector<string>& names) {
  case_insensitive_set_t seen;
  for (const auto& name : names) {
    if (!seen.insert(name).second) {
      return false;
    }
  }
  return true;
}

bool TextFormWouldNeedStarReplace(const FederationCatalog& catalog, const QueryNode& node,
                                  const case_insensitive_set_t& text_columns) {
  if (text_columns.empty()) {
    return false;
  }
  vector<string> outputs;
  bool names_exact = false;
  if (!FragmentOutputNames(catalog, node, outputs, names_exact)) {
    return false;
  }
  bool any_text = false;
  for (const auto& name : outputs) {
    if (FindDeclaredName(name, text_columns) != text_columns.end()) {
      any_text = true;
      break;
    }
  }
  if (!any_text) {
    return false;
  }
  return !names_exact || !OutputNamesAreDistinct(outputs);
}

bool OutputsShareDeclaredName(const FederationCatalog& catalog, const QueryNode& node,
                              const FederationCatalog::DiscoveredState& state) {
  vector<string> outputs;
  bool names_exact = false;
  if (!FragmentOutputNames(catalog, node, outputs, names_exact) || outputs.size() < 2) {
    return false;
  }
  case_insensitive_set_t declared_names;
  for (const auto& schema : state.schemas) {
    if (!schema.second->IsLoaded()) {
      continue;
    }
    for (const auto& table : schema.second->Tables()) {
      for (const auto& column : table.second.columns) {
        const auto type = UnboundType::TryDefaultBind(column.type);
        if (type.id() == LogicalTypeId::UNBOUND || IsRecoverableType(type)) {
          declared_names.insert(column.name);
        }
      }
    }
  }
  case_insensitive_set_t seen;
  for (const auto& name : outputs) {
    const auto found = FindDeclaredName(name, declared_names);
    if (found != declared_names.end() && !seen.insert(*found).second) {
      return true;
    }
  }
  return false;
}

struct WrappedTable {
  Identifier schema;
  Identifier table;
  identifier_set_t columns;
};

using WrappedTables = vector<WrappedTable>;

struct WrappedScope {
  WrappedTables visible;
  WrappedTables hidden;
};

void RequestTextColumns(const FederationCatalog& catalog, QueryNode& node, identifier_set_t ctes,
                        const WrappedScope& outer);

const WrappedTable* WrappedTableNamed(const vector<Identifier>& names, const WrappedTables& tables) {
  for (const auto& table : tables) {
    if (names[0] == table.schema && names[1] == table.table && table.columns.find(names[2]) != table.columns.end()) {
      return &table;
    }
  }
  return nullptr;
}

WrappedScope NarrowedScope(const WrappedScope& outer, const std::function<bool(const Identifier&)>& bound_here) {
  WrappedScope scope;
  scope.hidden = outer.hidden;
  for (const auto& table : outer.visible) {
    (bound_here(table.table) ? scope.hidden : scope.visible).push_back(table);
  }
  return scope;
}

void DropWrappedSchema(ColumnRefExpression& column, const WrappedScope& scope) {
  auto& names = column.ColumnNamesMutable();
  if (names.size() < 3) {
    return;
  }
  if (WrappedTableNamed(names, scope.visible)) {
    names.erase(names.begin());
    return;
  }
  if (const auto* table = WrappedTableNamed(names, scope.hidden)) {
    throw FederationError<InvalidInputException>(
        FederationOperation::QUERY,
        "%s.%s has a column this catalog cannot type, so it is read through a projection named %s, and "
        "the reference %s is bound under a nested FROM with that name. Alias the table or the relation that shares its "
        "name.",
        table->schema.GetIdentifierName(), table->table.GetIdentifierName(), table->table.GetIdentifierName(),
        column.ToString());
  }
}

void RequestTextColumns(const FederationCatalog& catalog, unique_ptr<ParsedExpression>& expr,
                        const identifier_set_t& ctes, const WrappedScope& scope) {
  if (!expr) {
    return;
  }
  switch (expr->GetExpressionClass()) {
    case ExpressionClass::COLUMN_REF:
      DropWrappedSchema(expr->Cast<ColumnRefExpression>(), scope);
      return;
    case ExpressionClass::SUBQUERY: {
      auto& subquery = expr->Cast<SubqueryExpression>();
      if (subquery.Subquery() && subquery.Subquery()->node) {
        RequestTextColumns(catalog, *subquery.Subquery()->node, ctes, scope);
      }
      break;
    }
    default:
      break;
  }
  ParsedExpressionIterator::EnumerateChildren(
      *expr, [&](unique_ptr<ParsedExpression>& child) { RequestTextColumns(catalog, child, ctes, scope); });
}

unique_ptr<SelectNode> TextProjectionOf(const FederationTableInfo& info) {
  auto projection = make_uniq<SelectNode>();
  for (const auto& column : info.columns) {
    auto column_ref = make_uniq<ColumnRefExpression>(Identifier(column.name));
    if (!ReadsAsText(column, column.type, false)) {
      projection->select_list.push_back(std::move(column_ref));
      continue;
    }
    auto as_text = make_uniq<CastExpression>(LogicalType::VARCHAR, std::move(column_ref));
    as_text->SetAlias(Identifier(column.name));
    projection->select_list.push_back(std::move(as_text));
  }
  return projection;
}

void WrapTextRequestedTable(const FederationCatalog& catalog, unique_ptr<TableRef>& ref, const identifier_set_t& ctes,
                            const identifier_map_t<idx_t>& counts, WrappedTables& wrapped) {
  auto& base = ref->Cast<BaseTableRef>();
  if (base.GetQualifiedName().Path().size() == 1 && ctes.find(base.Table()) != ctes.end()) {
    return;
  }
  const auto& schema = base.GetQualifiedName().Schema();
  auto info = catalog.FindTableInfo(base.GetQualifiedName());
  if (!info) {
    return;
  }
  if (std::none_of(info->columns.begin(), info->columns.end(),
                   [](const FederationColumnInfo& column) { return ReadsAsText(column, column.type, false); })) {
    return;
  }
  const Identifier alias = base.alias.empty() ? base.Table() : base.alias;
  auto count = counts.find(alias);
  if (count != counts.end() && count->second > 1) {
    throw FederationError<InvalidInputException>(
        FederationOperation::QUERY,
        "%s has a column this catalog cannot type, and its text projection needs the name '%s' to belong "
        "to this table alone in the query. Alias the table or the relation that shares its name.",
        base.ToString(), alias.GetIdentifierName());
  }
  auto projection = TextProjectionOf(*info);
  if (base.alias.empty() && !schema.empty()) {
    WrappedTable entry{schema, base.Table(), identifier_set_t()};
    for (const auto& column : info->columns) {
      entry.columns.insert(Identifier(column.name));
    }
    wrapped.push_back(std::move(entry));
  }
  auto column_name_alias = std::move(base.column_name_alias);
  base.alias = Identifier();
  base.column_name_alias.clear();
  projection->from_table = std::move(ref);
  auto statement = make_uniq<SelectStatement>();
  statement->node = std::move(projection);
  auto projected = make_uniq<SubqueryRef>(std::move(statement), alias);
  projected->column_name_alias = std::move(column_name_alias);
  ref = std::move(projected);
}

void WrapTextRequestedTables(const FederationCatalog& catalog, unique_ptr<TableRef>& ref, const identifier_set_t& ctes,
                             const identifier_map_t<idx_t>& counts, WrappedScope& scope) {
  if (!ref) {
    return;
  }
  switch (ref->type) {
    case TableReferenceType::JOIN: {
      auto& join = ref->Cast<JoinRef>();
      WrapTextRequestedTables(catalog, join.left, ctes, counts, scope);
      WrapTextRequestedTables(catalog, join.right, ctes, counts, scope);
      RequestTextColumns(catalog, join.condition, ctes, scope);
      return;
    }
    case TableReferenceType::SUBQUERY: {
      auto& subquery = ref->Cast<SubqueryRef>();
      if (subquery.subquery && subquery.subquery->node) {
        RequestTextColumns(catalog, *subquery.subquery->node, ctes, scope);
      }
      return;
    }
    case TableReferenceType::EXPRESSION_LIST:
      for (auto& row : ref->Cast<ExpressionListRef>().values) {
        for (auto& value : row) {
          RequestTextColumns(catalog, value, ctes, scope);
        }
      }
      return;
    case TableReferenceType::TABLE_FUNCTION: {
      auto& function = ref->Cast<TableFunctionRef>();
      RequestTextColumns(catalog, function.function, ctes, scope);
      if (function.subquery && function.subquery->node) {
        RequestTextColumns(catalog, *function.subquery->node, ctes, scope);
      }
      return;
    }
    case TableReferenceType::BASE_TABLE:
      WrapTextRequestedTable(catalog, ref, ctes, counts, scope.visible);
      return;
    default:
      return;
  }
}

void RequestTextColumnsInCtes(const FederationCatalog& catalog, QueryNode& node, identifier_set_t& ctes,
                              const WrappedScope& scope) {
  for (auto& entry : node.cte_map.map) {
    auto* body = entry.second ? entry.second->query_node.get() : nullptr;
    const bool recursive = body && body->type == QueryNodeType::RECURSIVE_CTE_NODE;
    if (recursive) {
      ctes.insert(Identifier(entry.first));
    }
    if (body) {
      RequestTextColumns(catalog, *body, ctes, scope);
    }
    if (!recursive) {
      ctes.insert(Identifier(entry.first));
    }
  }
}

void RequestTextColumnsInSelect(const FederationCatalog& catalog, SelectNode& select, identifier_set_t& ctes,
                                const WrappedScope& outer) {
  identifier_map_t<idx_t> counts;
  if (select.from_table) {
    CountRelationNames(*select.from_table, counts);
  }
  RequestTextColumnsInCtes(catalog, select, ctes, outer);
  auto scope = NarrowedScope(outer, [&](const Identifier& name) { return counts.find(name) != counts.end(); });
  WrapTextRequestedTables(catalog, select.from_table, ctes, counts, scope);
  for (auto& expr : select.select_list) {
    RequestTextColumns(catalog, expr, ctes, scope);
  }
  RequestTextColumns(catalog, select.where_clause, ctes, scope);
  for (auto& expr : select.groups.group_expressions) {
    RequestTextColumns(catalog, expr, ctes, scope);
  }
  RequestTextColumns(catalog, select.having, ctes, scope);
  RequestTextColumns(catalog, select.qualify, ctes, scope);
  ParsedExpressionIterator::EnumerateQueryNodeModifiers(
      select, [&](unique_ptr<ParsedExpression>& child) { RequestTextColumns(catalog, child, ctes, scope); });
}

void RequestTextColumns(const FederationCatalog& catalog, QueryNode& node, identifier_set_t ctes,
                        const WrappedScope& outer) {
  if (node.type == QueryNodeType::SELECT_NODE) {
    RequestTextColumnsInSelect(catalog, node.Cast<SelectNode>(), ctes, outer);
    return;
  }
  RequestTextColumnsInCtes(catalog, node, ctes, outer);
  switch (node.type) {
    case QueryNodeType::SET_OPERATION_NODE:
      for (auto& child : node.Cast<SetOperationNode>().children) {
        if (child) {
          RequestTextColumns(catalog, *child, ctes, outer);
        }
      }
      break;
    case QueryNodeType::RECURSIVE_CTE_NODE: {
      auto& recursive = node.Cast<RecursiveCTENode>();
      if (recursive.left) {
        RequestTextColumns(catalog, *recursive.left, ctes, outer);
      }
      if (recursive.right) {
        RequestTextColumns(catalog, *recursive.right, ctes, outer);
      }
      break;
    }
    default:
      return;
  }
  ParsedExpressionIterator::EnumerateQueryNodeModifiers(
      node, [&](unique_ptr<ParsedExpression>& child) { RequestTextColumns(catalog, child, ctes, outer); });
}

void RequestTextColumns(const FederationCatalog& catalog, QueryNode& node) {
  RequestTextColumns(catalog, node, identifier_set_t(), WrappedScope());
}

void RequestTextForm(const FederationCatalog& catalog, unique_ptr<QueryNode>& node, DeclaredTypeMap& declared) {
  bool any_needs_text = false;
  for (const auto& entry : declared) {
    if (NeedsTextForm(entry.second)) {
      any_needs_text = true;
      break;
    }
  }
  if (!any_needs_text) {
    return;
  }

  vector<string> outputs;
  vector<string> as_text;
  bool names_exact = false;
  if (FragmentOutputNames(catalog, *node, outputs, names_exact)) {
    for (const auto& name : outputs) {
      const auto* type = LookupDeclaredType(name, declared);
      if (type && NeedsTextForm(*type)) {
        as_text.push_back(name);
      }
    }
  }
  std::sort(as_text.begin(), as_text.end());

  vector<string> drop;
  for (const auto& entry : declared) {
    if (!NeedsTextForm(entry.second)) {
      continue;
    }
    bool asked = false;
    for (const auto& name : as_text) {
      if (LookupDeclaredType(name, declared) == &entry.second) {
        asked = true;
        break;
      }
    }
    if (!asked) {
      drop.push_back(entry.first);
    }
  }
  for (const auto& name : drop) {
    declared.erase(name);
  }
  if (as_text.empty()) {
    return;
  }

  auto wrapper = make_uniq<SelectNode>();
  if (names_exact && OutputNamesAreDistinct(outputs)) {
    for (const auto& name : outputs) {
      auto column = make_uniq<ColumnRefExpression>(Identifier(name));
      const auto* type = LookupDeclaredType(name, declared);
      if (!type || !NeedsTextForm(*type)) {
        wrapper->select_list.push_back(std::move(column));
        continue;
      }
      auto as_varchar = make_uniq<CastExpression>(LogicalType::VARCHAR, std::move(column));
      as_varchar->SetAlias(Identifier(name));
      wrapper->select_list.push_back(std::move(as_varchar));
    }
  } else {
    auto star = make_uniq<StarExpression>();
    for (const auto& name : as_text) {
      star->ReplaceListMutable()[Identifier(name)] =
          make_uniq<CastExpression>(LogicalType::VARCHAR, make_uniq<ColumnRefExpression>(Identifier(name)));
    }
    wrapper->select_list.push_back(std::move(star));
  }

  auto statement = make_uniq<SelectStatement>();
  statement->node = std::move(node);
  auto subquery = make_uniq<SubqueryRef>(std::move(statement));
  subquery->alias = "__fed_text";
  wrapper->from_table = std::move(subquery);
  node = std::move(wrapper);
}

}

static bool NamesATableFunction(const TableRef& ref) {
  switch (ref.type) {
    case TableReferenceType::TABLE_FUNCTION:
      return true;
    case TableReferenceType::JOIN: {
      auto& join = ref.Cast<JoinRef>();
      return (join.left && NamesATableFunction(*join.left)) || (join.right && NamesATableFunction(*join.right));
    }
    case TableReferenceType::SUBQUERY: {
      auto& subquery = ref.Cast<SubqueryRef>();
      if (subquery.subquery && subquery.subquery->node && subquery.subquery->node->type == QueryNodeType::SELECT_NODE) {
        auto& inner = subquery.subquery->node->Cast<SelectNode>();
        return inner.from_table && NamesATableFunction(*inner.from_table);
      }
      return false;
    }
    default:
      return false;
  }
}

static constexpr const char* REMOTE_PUSHDOWN_OFF_REFUSAL = "athena_enable_remote_pushdown = false at ATTACH";
static constexpr const char* PORTABLE_DIALECT_REFUSAL = "SQL outside the portable dialect";
static constexpr const char* TEXT_FORM_REFUSAL = "a text-form column under * REPLACE";

template <class Printable>
static bool PushdownAdmitted(FederationCatalog& catalog, const string& refusal, const Printable& printable) {
  if (refusal.empty()) {
    return true;
  }
  FEDERATION_LOG(catalog.GetDatabase(),
                 FederationMessage(FederationOperation::QUERY, "pushdown declined on %s by %s: %s"),
                 catalog.GetName().GetIdentifierName(), refusal, printable.ToString());
  return false;
}

bool FederationCatalog::SupportsPushdown(const TableRef& ref) {
  if (ref.type != TableReferenceType::BASE_TABLE || !ref.Cast<BaseTableRef>().at_clause) {
    return true;
  }
  return PushdownAdmitted(*this, ExpressionRefusal(*ref.Cast<BaseTableRef>().at_clause->ExpressionMutable()), ref);
}

bool FederationCatalog::SupportsPushdown(const QueryNode& node) {
  return PushdownAdmitted(*this, PushdownRefusal(node), node);
}

[[noreturn]] static void RefuseShadowedTable(const string& operation, const Identifier& catalog_name,
                                             const QualifiedName& table) {
  throw FederationError<BinderException>(
      FederationOperation::WRITE,
      "%s cannot run on catalog \"%s\": %s names a table while the statement also defines a CTE named "
      "%s, and with the catalog name dropped both would read the same. %s or rename the CTE.",
      operation, catalog_name.GetIdentifierName(), table.ToString(), SQLIdentifier(table.Name()),
      NameTheDatabaseRemedy(catalog_name, table.Name()));
}

static string ShadowedTableRefusal(const FederationCatalog& catalog, const QueryNode& node,
                                   const string& write_operation) {
  const auto shadowed = TableShadowedByCte(catalog, node);
  if (shadowed.Path().empty()) {
    return string();
  }
  if (!write_operation.empty()) {
    RefuseShadowedTable(write_operation, catalog.GetName(), shadowed);
  }
  return "a CTE named like the table " + shadowed.ToString();
}

static void RefuseUnpushableWrite(const FederationCatalog& catalog, const QueryNode& node) {
  FederationRefuseIfReadOnly(catalog, WriteStatementType(node.type));
  if (WriteNodeReturningCount(node) > 0) {
    throw FederationError<NotImplementedException>(
        FederationOperation::WRITE,
        "%s ... RETURNING is not supported on catalog %s: Athena answers a write with a row count, "
        "not rows. Run the write without RETURNING and read the rows back with a SELECT.",
        WriteOperationName(node.type), catalog.GetName());
  }
  ShadowedTableRefusal(catalog, node, WriteOperationName(node.type));
  if (const auto refusal = RemoteNameRefusal(catalog, node); !refusal.empty()) {
    throw FederationError<NotImplementedException>(FederationOperation::WRITE, "%s cannot run on catalog %s: %s.",
                                                   WriteOperationName(node.type), catalog.GetName(), refusal);
  }
}

string FederationCatalog::PushdownRefusal(const QueryNode& node) {
  if (!remote_pushdown_ && !IsWriteQueryNode(node) && !TableFreeSelect(node)) {
    return REMOTE_PUSHDOWN_OFF_REFUSAL;
  }
  if (node.type == QueryNodeType::SELECT_NODE) {
    auto& select = node.Cast<SelectNode>();
    if (select.from_table && NamesATableFunction(*select.from_table)) {
      return "a table function in FROM";
    }
  }
  switch (node.type) {
    case QueryNodeType::RECURSIVE_CTE_NODE:
      return "a recursive CTE";
    case QueryNodeType::INSERT_QUERY_NODE:
    case QueryNodeType::UPDATE_QUERY_NODE:
    case QueryNodeType::DELETE_QUERY_NODE:
    case QueryNodeType::MERGE_QUERY_NODE:
      RefuseUnpushableWrite(*this, node);
      return string();
    case QueryNodeType::COPY_QUERY_NODE:
      return WriteOperationName(node.type);
    default:
      break;
  }
  auto refusal = ShadowedTableRefusal(*this, node, string());
  if (refusal.empty()) {
    refusal = RemoteNameRefusal(*this, node);
  }
  if (refusal.empty()) {
    refusal = FragmentDialectRefusal(node);
  }
  if (refusal.empty() && source_->RecoversDeclaredTypes() && OutputsShareDeclaredName(*this, node, *State())) {
    return "outputs sharing a declared recovery name";
  }
  if (!refusal.empty() || dialect_ != FederationDialect::FOREIGN) {
    return refusal;
  }
  return TextFormWouldNeedStarReplace(*this, node, TextFormColumns()) ? TEXT_FORM_REFUSAL : string();
}

string FederationCatalog::FragmentDialectRefusal(const QueryNode& node) {
  auto refusal = source_->FragmentRefusal(node, GetName());
  if (!refusal.empty() || dialect_ != FederationDialect::FOREIGN) {
    return refusal;
  }
  return PortableSqlAccepts(node, GetName()) ? string() : PORTABLE_DIALECT_REFUSAL;
}

bool FederationCatalog::SupportsPushdown(const ParsedExpression& expression) {
  return PushdownAdmitted(*this, ExpressionRefusal(expression), expression);
}

string FederationCatalog::ExpressionRefusal(const ParsedExpression& expression) {
  auto refusal = source_->ExpressionRefusal(expression, GetName());
  if (!refusal.empty()) {
    return refusal;
  }
  if (expression.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
    const auto& names = expression.Cast<ColumnRefExpression>().ColumnNames();
    const idx_t start = names.size() == 3 && names[0] == GetName() ? 1 : 0;
    if (names.size() == start + 2) {
      auto info = FindTableInfo(names[start].GetIdentifierName(), names[start + 1].GetIdentifierName());
      if (info && std::any_of(info->columns.begin(), info->columns.end(), [](const FederationColumnInfo& column) {
            return ReadsAsText(column, column.type, false);
          })) {
        return "a possible whole-row reference to a table requiring text projection";
      }
    }
  }
  if (dialect_ == FederationDialect::FOREIGN && !PortableSqlAccepts(expression, GetName())) {
    return PORTABLE_DIALECT_REFUSAL;
  }
  return expression.HasParameter() && !source_->SupportsParameters() ? "a parameter" : string();
}

bool FederationCatalog::SupportsPushdown(const SQLStatement& statement) {
  switch (statement.type) {
    case StatementType::CREATE_STATEMENT:
    case StatementType::DROP_STATEMENT:
    case StatementType::ALTER_STATEMENT:
      break;
    default:
      return false;
  }
  FederationRefuseIfReadOnly(*this, statement.type);
  RefuseLocalObjectKind(statement, GetName().GetIdentifierName());
  if (statement.type != StatementType::CREATE_STATEMENT) {
    return true;
  }
  const auto kind = DdlEntryKind(statement);
  auto& info = *statement.Cast<CreateStatement>().info;
  optional_ptr<QueryNode> body;
  string operation;
  if (kind == CatalogType::VIEW_ENTRY) {
    auto& view = info.Cast<CreateViewInfo>();
    body = view.query ? view.query->node.get() : nullptr;
    operation = "CREATE VIEW";
    if (body) {
      ShadowedTableRefusal(*this, *body, operation);
    }
    auto refusal = body ? RemoteNameRefusal(*this, *body) : string();
    if (refusal.empty() && body) {
      refusal = FragmentDialectRefusal(*body);
    }
    if (!refusal.empty()) {
      throw FederationError<NotImplementedException>(
          FederationOperation::WRITE,
          "CREATE VIEW cannot run on catalog \"%s\" because its body is not pushed down: %s. Create the "
          "view through athena_query in Athena's own SQL.",
          GetName().GetIdentifierName(), refusal);
    }
  } else if (kind == CatalogType::TABLE_ENTRY) {
    auto& table = info.Cast<CreateTableInfo>();
    body = table.query ? table.query->node.get() : nullptr;
    operation = "CREATE TABLE AS";
  }
  if (body && kind != CatalogType::VIEW_ENTRY) {
    ShadowedTableRefusal(*this, *body, operation);
    if (const auto refusal = RemoteNameRefusal(*this, *body); !refusal.empty()) {
      throw FederationError<NotImplementedException>(FederationOperation::WRITE, "%s cannot run on catalog %s: %s.",
                                                     operation, GetName(), refusal);
    }
  }
  return true;
}

void FederationCatalog::QualifyDdlTarget(ClientContext& context, SQLStatement& statement) {
  if (auto target = DdlRenameTarget(statement)) {
    if (target->GetIdentifierName().find('.') != string::npos) {
      throw FederationError<InvalidInputException>(
          FederationOperation::WRITE,
          "%s cannot run on catalog \"%s\": the new name \"%s\" has a dot in it. Give the new name "
          "without a database prefix, since a rename keeps the table in its database.",
          StatementTypeToString(statement.type), GetName().GetIdentifierName(), target->GetIdentifierName());
    }
  }
  auto name = DdlQualifiedName(statement);
  if (!name) {
    return;
  }
  const auto kind = DdlEntryKind(statement);
  const bool schema_kind = kind == CatalogType::SCHEMA_ENTRY;
  const bool bare = !schema_kind && name->Schema().empty();
  if (bare && statement.type != StatementType::CREATE_STATEMENT) {
    auto entry = Catalog::GetEntry(context, EntryLookupInfo(kind, QualifiedName(GetName(), Identifier(), name->Name())),
                                   OnEntryNotFound::RETURN_NULL);
    if (entry) {
      *name = entry->ParentSchema().GetQualifiedName(name->Name());
      name->StripCatalog();
    }
  }
  if (bare && name->Schema().empty()) {
    const auto fallback = ClientData::Get(context).catalog_search_path->GetDefaultSchema(context, GetName());
    const auto state = State();
    if (fallback && ListedSchema(*state, fallback->GetIdentifierName())) {
      *name = QualifiedName(Identifier(), *fallback, name->Name());
    }
  }
  const auto& path = name->Path();
  const bool lands_on_main =
      schema_kind ? std::any_of(path.begin(), path.end(), [](const Identifier& part) { return part == DEFAULT_SCHEMA; })
                  : name->Schema().empty() || name->Schema() == DEFAULT_SCHEMA;
  if (!lands_on_main) {
    return;
  }
  const auto remedy =
      schema_kind ? string("Run the statement through athena_query, since this catalog cannot address that database.")
                  : NameTheDatabaseRemedy(GetName(), name->Name()) + ".";
  throw FederationError<NotImplementedException>(
      FederationOperation::WRITE, "%s cannot run on catalog \"%s\" %s: %s. %s", StatementTypeToString(statement.type),
      GetName().GetIdentifierName(), bare ? "without a database" : "in database main",
      schema_kind ? "main is DuckDB's default schema here, with no database of the source behind it"
      : bare      ? "DuckDB prints its default schema main unqualified, so Athena would resolve the bare name against "
                    "its own default database"
                  : "main is DuckDB's default schema name: a read through it means this catalog's default database, "
                    "and a write or a DDL statement names its database itself",
      remedy);
}

namespace {

using ParameterVisitor = std::function<void(unique_ptr<ParsedExpression>&)>;

class ParameterPrepareState : public ClientContextState {
 public:
  explicit ParameterPrepareState(ClientContext& context) : context_(context) {}

  static string Key() { return FedNames().results_state_key + "_parameters"; }

  bool CanRequestRebind() override { return DatabaseManager::Get(context_).GetRemoteCatalogCount() > 0; }

  void QueryBegin(ClientContext&) override { parameters.clear(); }
  void QueryEnd() override { parameters.clear(); }

  RebindQueryInfo OnFinalizePrepare(ClientContext&, PreparedStatementData& prepared, PreparedStatementMode) override {
    if (prepared.statement_type != StatementType::PREPARE_STATEMENT &&
        prepared.statement_type != StatementType::EXECUTE_STATEMENT) {
      prepared.properties.parameter_count = MaxValue<idx_t>(prepared.properties.parameter_count, parameters.size());
    }
    parameters.clear();
    return RebindQueryInfo::DO_NOT_REBIND;
  }

  identifier_set_t parameters;

 private:
  ClientContext& context_;
};

class ParameterConnectionCallback : public ExtensionCallback {
 public:
  void OnConnectionOpened(ClientContext& context) override {
    context.registered_state->GetOrCreate<ParameterPrepareState>(ParameterPrepareState::Key(), context);
  }
};

void VisitParameters(QueryNode& node, const ParameterVisitor& visit);

void VisitParameters(unique_ptr<ParsedExpression>& expression, const ParameterVisitor& visit) {
  if (!expression) {
    return;
  }
  if (expression->GetExpressionClass() == ExpressionClass::PARAMETER) {
    visit(expression);
    return;
  }
  if (expression->GetExpressionClass() == ExpressionClass::SUBQUERY) {
    auto& query = expression->Cast<SubqueryExpression>().SubqueryMutable();
    if (query && query->node) {
      VisitParameters(*query->node, visit);
    }
  }
  ParsedExpressionIterator::EnumerateChildren(
      *expression, [&](unique_ptr<ParsedExpression>& child) { VisitParameters(child, visit); });
}

void VisitParameters(QueryNode& node, const ParameterVisitor& visit) {
  ParsedExpressionIterator::EnumerateQueryNodeChildren(
      node, [&](unique_ptr<ParsedExpression>& expression) { VisitParameters(expression, visit); },
      [&](TableRef& ref) {
        if (ref.type == TableReferenceType::BASE_TABLE && ref.Cast<BaseTableRef>().at_clause) {
          VisitParameters(ref.Cast<BaseTableRef>().at_clause->ExpressionMutable(), visit);
        }
      });
}

void VisitParameters(SQLStatement& statement, const ParameterVisitor& visit) {
  if (statement.type != StatementType::CREATE_STATEMENT) {
    return;
  }
  auto& info = *statement.Cast<CreateStatement>().info;
  if (info.type == CatalogType::TABLE_ENTRY && info.Cast<CreateTableInfo>().query) {
    VisitParameters(*info.Cast<CreateTableInfo>().query->node, visit);
  } else if (info.type == CatalogType::VIEW_ENTRY && info.Cast<CreateViewInfo>().query) {
    VisitParameters(*info.Cast<CreateViewInfo>().query->node, visit);
  }
}

struct ParameterScanInfo : TableFunctionInfo {
  string catalog;
  unique_ptr<QueryNode> node;
  unique_ptr<SQLStatement> statement;
};

string ParameterScanName() { return FedNames().artifact + "_parameter_scan"; }

template <class T>
unique_ptr<TableRef> DeferParameters(ClientContext& context, const Identifier& catalog, unique_ptr<T>& tree) {
  vector<unique_ptr<ParsedExpression>> parameters;
  VisitParameters(*tree, [&](unique_ptr<ParsedExpression>& expression) {
    auto state = context.registered_state->GetOrCreate<ParameterPrepareState>(ParameterPrepareState::Key(), context);
    state->parameters.insert(expression->Cast<ParameterExpression>().Identifier());
    auto parameter = expression->Copy();
    parameter->SetAlias(Identifier());
    parameters.push_back(std::move(parameter));
  });
  if (parameters.empty()) {
    return nullptr;
  }
  auto info = make_shared_ptr<ParameterScanInfo>();
  info->catalog = catalog.GetIdentifierName();
  if constexpr (std::is_same<T, QueryNode>::value) {
    info->node = std::move(tree);
  } else {
    info->statement = std::move(tree);
  }
  auto ref = make_uniq<TableFunctionRef>();
  ref->bind_info = std::move(info);
  ref->function = make_uniq<FunctionExpression>(
      QualifiedName(Identifier(SYSTEM_CATALOG), Identifier(DEFAULT_SCHEMA), Identifier(ParameterScanName())),
      std::move(parameters));
  return std::move(ref);
}

unique_ptr<TableRef> BindParameterScan(ClientContext& context, TableFunctionBindInput& input) {
  auto info = dynamic_cast<ParameterScanInfo*>(input.ref.bind_info.get());
  if (!info) {
    throw FederationError<BinderException>(FederationOperation::QUERY,
                                           "parameter scans need a planned remote statement");
  }
  auto& catalog = Catalog::GetCatalog(context, Identifier(info->catalog)).Cast<FederationCatalog>();
  idx_t index = 0;
  auto replace = [&](unique_ptr<ParsedExpression>& expression) {
    if (index >= input.inputs.size()) {
      throw FederationError<InternalException>(FederationOperation::QUERY,
                                               "a remote statement is missing a bound parameter");
    }
    auto value = ConstantExpression::FromValue(input.inputs[index++]);
    value->SetAlias(expression->GetAlias());
    if (!catalog.SupportsPushdown(*value)) {
      throw FederationError<NotImplementedException>(
          FederationOperation::QUERY, "catalog \"%s\" cannot render this parameter value", info->catalog);
    }
    expression = std::move(value);
  };
  if (info->node) {
    auto node = info->node->Copy();
    VisitParameters(*node, replace);
    return catalog.RemoteExecute(context, std::move(node));
  }
  auto statement = info->statement->Copy();
  VisitParameters(*statement, replace);
  return catalog.RemoteExecute(context, std::move(statement));
}

vector<string> AlteredColumns(const SQLStatement& statement) {
  if (statement.type != StatementType::ALTER_STATEMENT) {
    return {};
  }
  const auto& info = *statement.Cast<AlterStatement>().info;
  if (info.type != AlterType::ALTER_TABLE) {
    return {};
  }
  const auto& alter = info.Cast<AlterTableInfo>();
  switch (alter.alter_table_type) {
    case AlterTableType::RENAME_COLUMN:
      return {alter.Cast<RenameColumnInfo>().old_name.GetIdentifierName(),
              alter.Cast<RenameColumnInfo>().new_name.GetIdentifierName()};
    case AlterTableType::ADD_COLUMN:
      return {alter.Cast<AddColumnInfo>().new_column.Name().GetIdentifierName()};
    case AlterTableType::REMOVE_COLUMN:
    case AlterTableType::ALTER_COLUMN_TYPE:
    case AlterTableType::ADD_FIELD:
    case AlterTableType::REMOVE_FIELD:
    case AlterTableType::RENAME_FIELD:
      return {alter.GetColumnName().GetIdentifierName()};
    default:
      return {};
  }
}

}

void RegisterFederationParameterScan(ExtensionLoader& loader) {
  auto& db = loader.GetDatabaseInstance();
  auto callback = make_shared_ptr<ParameterConnectionCallback>();
  ExtensionCallback::Register(DBConfig::GetConfig(db), callback);
  for (auto& context : ConnectionManager::Get(db).GetConnectionList()) {
    callback->OnConnectionOpened(*context);
  }
  FunctionSignature signature;
  signature.AddParameter(Identifier("values"), LogicalType::ANY, {}, FunctionParameterKind::VAR_POSITIONAL);
  TableFunction function(Identifier(ParameterScanName()), std::move(signature), nullptr);
  function.bind_replace = BindParameterScan;
  loader.RegisterFunction(function);
}

unique_ptr<TableRef> FederationCatalog::RemoteExecute(ClientContext& context, unique_ptr<SQLStatement> statement) {
  if (source_->SupportsParameters()) {
    if (auto deferred = DeferParameters(context, GetName(), statement)) {
      return deferred;
    }
  }
  auto result = FederationStatementResult::EMPTY_SUCCESS;
  if (statement->type == StatementType::CREATE_STATEMENT) {
    const auto& info = *statement->Cast<CreateStatement>().info;
    const bool ctas = info.type == CatalogType::TABLE_ENTRY && info.Cast<CreateTableInfo>().query;
    result = ctas ? FederationStatementResult::COUNT : FederationStatementResult::EMPTY_COUNT;
  }
  QualifyDdlTarget(context, *statement);
  FederationDdlTable ddl_table;
  const bool creates = statement->type == StatementType::CREATE_STATEMENT;
  const bool drops = statement->type == StatementType::DROP_STATEMENT;
  if ((creates || drops || statement->type == StatementType::ALTER_STATEMENT) &&
      DdlEntryKind(*statement) == CatalogType::TABLE_ENTRY) {
    if (const auto name = DdlQualifiedName(*statement)) {
      ddl_table.name = QualifiedName(GetName(), name->Schema(), name->Name());
      ddl_table.stale = creates || drops || DdlRenameTarget(*statement) != nullptr;
      ddl_table.altered_columns = AlteredColumns(*statement);
    }
    if (creates && !ddl_table.name.Name().empty()) {
      const auto& info = statement->Cast<CreateStatement>().info->Cast<CreateTableInfo>();
      ddl_table.may_reuse_types = !info.query && info.on_conflict == OnCreateConflict::IGNORE_ON_CONFLICT;
      ddl_table.declared = FederationResolvedDeclaredTypes(context, info.columns);
      ddl_table.probe = info.query || FederationDeclaresGlueMirroredType(ddl_table.declared);
    }
  }
  SplitRemoteCatalogNames(*this, *statement, &context);
  const auto sql = source_->RenderStatement(*statement);
  auto shipped = source_->ShipStatement(context, GetName().GetIdentifierName(), sql, true, result, ddl_table);
  FEDERATION_LOG(context, FederationMessage(FederationOperation::WRITE, "DDL to %s: %s"), endpoint_.c_str(),
                 sql.c_str());
  return shipped;
}

namespace {

struct DeclaredRelation {
  string name;
  FederationTableInfo info;
  optional_ptr<TableCatalogEntry> entry;
};

bool OverlayCurrentColumnTypes(const TableCatalogEntry& entry, FederationTableInfo& info) {
  const auto& columns = entry.GetColumns();
  if (columns.LogicalColumnCount() != info.columns.size()) {
    return false;
  }
  for (idx_t i = 0; i < info.columns.size(); i++) {
    if (!StringUtil::CIEquals(info.columns[i].name, columns.GetColumn(LogicalIndex(i)).Name().GetIdentifierName())) {
      return false;
    }
  }
  for (idx_t i = 0; i < info.columns.size(); i++) {
    info.columns[i].type = columns.GetColumn(LogicalIndex(i)).Type();
  }
  return true;
}

void CollectBaseTables(ClientContext& context, FederationCatalog& catalog, const TableRef& ref,
                       vector<DeclaredRelation>& tables, bool& usable) {
  if (ref.type == TableReferenceType::JOIN) {
    auto& join = ref.Cast<JoinRef>();
    CollectBaseTables(context, catalog, *join.left, tables, usable);
    CollectBaseTables(context, catalog, *join.right, tables, usable);
    return;
  }
  if (ref.type != TableReferenceType::BASE_TABLE || !ref.column_name_alias.empty()) {
    usable = false;
    return;
  }
  auto& base = ref.Cast<BaseTableRef>();
  auto info = catalog.FindTableInfo(base.GetQualifiedName());
  if (!info || base.at_clause) {
    usable = false;
    return;
  }
  optional_ptr<TableCatalogEntry> entry = catalog.FindDeclaredEntry(context, *info).get();
  if (entry && !OverlayCurrentColumnTypes(*entry, *info)) {
    entry = nullptr;
  }
  const auto& alias = base.alias;
  tables.push_back(
      DeclaredRelation{alias.empty() ? base.Table().GetIdentifierName() : alias.GetIdentifierName(), *info, entry});
}

bool DeclareUnlistedColumns(ClientContext& context, const FederationCatalog& catalog,
                            const vector<DeclaredRelation>& tables) {
  bool declared = false;
  for (const auto& table : tables) {
    if (!table.info.columns.empty()) {
      continue;
    }
    const EntryLookupInfo lookup(
        CatalogType::TABLE_ENTRY,
        QualifiedName(catalog.GetName(), Identifier(table.info.declared_namespace), Identifier(table.info.name)));
    auto entry = Catalog::GetEntry(context, lookup, OnEntryNotFound::RETURN_NULL);
    if (entry && entry->type == CatalogType::TABLE_ENTRY) {
      entry->Cast<FederationTableCatalogEntry>().DeclareColumnsFromEngine(context);
      declared = true;
    } else if (entry && entry->type == CatalogType::VIEW_ENTRY) {
      entry->Cast<ViewCatalogEntry>().BindView(context);
      declared = true;
    }
  }
  return declared;
}

vector<DeclaredRelation> DeclaredRelations(ClientContext& context, FederationCatalog& catalog, const TableRef& from,
                                           bool& usable) {
  vector<DeclaredRelation> tables;
  CollectBaseTables(context, catalog, from, tables, usable);
  if (usable && DeclareUnlistedColumns(context, catalog, tables)) {
    tables.clear();
    usable = true;
    CollectBaseTables(context, catalog, from, tables, usable);
  }
  return tables;
}

LogicalType DeclaredOutputType(ClientContext& context, const ColumnRefExpression& ref,
                               const vector<DeclaredRelation>& tables, string& name, FederationPlannedOrigin& origin) {
  const auto& parts = ref.ColumnNames();
  if (parts.empty() || parts.size() > 2) {
    return LogicalType(LogicalTypeId::INVALID);
  }
  LogicalType found(LogicalTypeId::INVALID);
  FederationPlannedOrigin match;
  for (const auto& table : tables) {
    if (parts.size() == 2 && !StringUtil::CIEquals(table.name, parts[0].GetIdentifierName())) {
      continue;
    }
    for (idx_t i = 0; i < table.info.columns.size(); i++) {
      const auto& column = table.info.columns[i];
      if (!StringUtil::CIEquals(column.name, parts.back().GetIdentifierName())) {
        continue;
      }
      LogicalType resolved = column.type;
      if (!FederationTryResolveDeclared(resolved, context) || found.id() != LogicalTypeId::INVALID) {
        return LogicalType(LogicalTypeId::INVALID);
      }
      found = resolved;
      name = column.name;
      match = FederationPlannedOrigin{table.entry, i, column.name};
    }
  }
  origin = match;
  return found;
}

vector<FederationPlannedOrigin> DeclaredFragmentOrigins(ClientContext& context, FederationCatalog& catalog,
                                                        const QueryNode& node, const vector<string>& bound_names,
                                                        const vector<LogicalType>& bound_types) {
  if (bound_types.empty() || node.type != QueryNodeType::SELECT_NODE || !node.cte_map.map.empty()) {
    return {};
  }
  auto& select = node.Cast<SelectNode>();
  bool usable = select.from_table != nullptr;
  const auto tables =
      usable ? DeclaredRelations(context, catalog, *select.from_table, usable) : vector<DeclaredRelation>();
  if (!usable) {
    return {};
  }
  vector<LogicalType> types;
  vector<string> names;
  vector<FederationPlannedOrigin> origins;
  for (const auto& expr : select.select_list) {
    if (expr->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
      string name;
      FederationPlannedOrigin origin;
      types.push_back(DeclaredOutputType(context, expr->Cast<ColumnRefExpression>(), tables, name, origin));
      names.push_back(expr->HasAlias() ? expr->GetAlias().GetIdentifierName() : name);
      origins.push_back(origin);
      continue;
    }
    if (expr->GetExpressionClass() == ExpressionClass::STAR && select.select_list.size() == 1 && tables.size() == 1) {
      auto& star = expr->Cast<StarExpression>();
      if (!star.RelationName().empty() || StarHasModifiers(star)) {
        return {};
      }
      for (idx_t i = 0; i < tables[0].info.columns.size(); i++) {
        const auto& column = tables[0].info.columns[i];
        LogicalType resolved = column.type;
        const bool usable_column = FederationTryResolveDeclared(resolved, context);
        types.push_back(usable_column ? resolved : LogicalType(LogicalTypeId::INVALID));
        names.push_back(column.name);
        origins.push_back(FederationPlannedOrigin{tables[0].entry, i, column.name});
      }
      continue;
    }
    if (expr->GetExpressionClass() == ExpressionClass::STAR) {
      return {};
    }
    types.emplace_back(LogicalTypeId::INVALID);
    names.emplace_back();
    origins.emplace_back();
  }
  if (names.size() != bound_names.size() || types.size() != bound_types.size()) {
    return {};
  }
  for (idx_t i = 0; i < types.size(); i++) {
    if (!StringUtil::CIEquals(names[i], bound_names[i]) || types[i] != bound_types[i]) {
      origins[i] = FederationPlannedOrigin();
    }
  }
  return origins;
}

struct TypingBindScope {
  explicit TypingBindScope(ClientContext& context) : context(context), owner(!FederationTypingBind::Active(context)) {
    if (owner) {
      context.registered_state->Insert(FederationTypingBind::StateKey(), make_shared_ptr<FederationTypingBind>());
    }
  }
  ~TypingBindScope() {
    if (owner) {
      context.registered_state->Remove(FederationTypingBind::StateKey());
    }
  }
  ClientContext& context;
  const bool owner;
};

struct BoundOutputs {
  vector<string> names;
  vector<LogicalType> types;
  vector<bool> fixed_names;
};

bool FromIsBaseTables(optional_ptr<const TableRef> ref) {
  if (!ref || ref->type == TableReferenceType::BASE_TABLE) {
    return true;
  }
  if (ref->type != TableReferenceType::JOIN) {
    return false;
  }
  auto& join = ref->Cast<JoinRef>();
  return FromIsBaseTables(join.left.get()) && FromIsBaseTables(join.right.get());
}

vector<bool> FixedOutputNames(const QueryNode& node, const BoundStatement& bound) {
  vector<bool> fixed(bound.names.size(), false);
  const auto& expressions = bound.extra_info.original_expressions;
  if (node.type != QueryNodeType::SELECT_NODE || !node.cte_map.map.empty() || expressions.size() != fixed.size() ||
      !FromIsBaseTables(node.Cast<SelectNode>().from_table.get())) {
    return fixed;
  }
  for (idx_t i = 0; i < fixed.size(); i++) {
    fixed[i] = expressions[i]->HasAlias() || expressions[i]->GetExpressionClass() == ExpressionClass::COLUMN_REF;
  }
  return fixed;
}

bool SelectsAStar(const QueryNode& node) {
  if (node.type == QueryNodeType::SET_OPERATION_NODE) {
    const auto& children = node.Cast<SetOperationNode>().children;
    return std::any_of(children.begin(), children.end(),
                       [](const unique_ptr<QueryNode>& child) { return SelectsAStar(*child); });
  }
  if (node.type != QueryNodeType::SELECT_NODE) {
    return true;
  }
  bool star = false;
  for (const auto& expression : node.Cast<SelectNode>().select_list) {
    star = star || expression->GetExpressionClass() == ExpressionClass::STAR;
    ParsedExpressionIterator::VisitExpressionClass(*expression, ExpressionClass::STAR,
                                                   [&](const ParsedExpression&) { star = true; });
  }
  return star;
}

bool ReadsOnlyCatalog(const LogicalOperator& op, const Catalog& catalog) {
  if (op.type == LogicalOperatorType::LOGICAL_GET) {
    const auto table = op.Cast<LogicalGet>().GetTable();
    if (!table || &table->ParentCatalog() != &catalog) {
      return false;
    }
  }
  for (const auto& child : op.children) {
    if (!ReadsOnlyCatalog(*child, catalog)) {
      return false;
    }
  }
  return true;
}

BoundOutputs BindFragmentLocally(ClientContext& context, const FederationCatalog& catalog, const QueryNode& node) {
  BoundOutputs outputs;
  const TypingBindScope typing(context);
  try {
    auto copy = node.Copy();
    auto binder = Binder::CreateBinder(context);
    const auto schema = catalog.GetDefaultSchema();
    binder->EntryRetriever().SetSearchPath(
        {CatalogSearchEntry(catalog.GetName(), schema ? *schema : Identifier(DEFAULT_SCHEMA))});
    auto bound = binder->Bind(*copy);
    if (!bound.plan || !ReadsOnlyCatalog(*bound.plan, catalog)) {
      throw BinderException("a table of the fragment resolves outside catalog %s", catalog.GetName());
    }
    for (const auto& name : bound.names) {
      outputs.names.push_back(name.GetIdentifierName());
    }
    outputs.types = std::move(bound.types);
    outputs.fixed_names = FixedOutputNames(node, bound);
    const auto& fixed = outputs.fixed_names;
    if (SelectsAStar(node) && std::none_of(fixed.begin(), fixed.end(), [](bool name_fixed) { return name_fixed; })) {
      throw BinderException("the fragment expands a star in a shape whose result names cannot be checked at arrival");
    }
  } catch (std::exception& ex) {
    FederationRethrowFatal(ex);
    if (FederationTypingBind::DeclarationRefused(context)) {
      throw;
    }
    FEDERATION_LOG(context,
                   FederationMessage(FederationOperation::QUERY,
                                     "the fragment's result types are read from Athena because DuckDB cannot bind it "
                                     "locally: %s"),
                   FederationNestedMessage(ex));
    return BoundOutputs();
  }
  return outputs;
}

void PruneRecoveriesContradictingPlan(const vector<string>& names, const vector<LogicalType>& types,
                                      DeclaredTypeMap& declared) {
  for (idx_t i = 0; i < types.size() && !declared.empty(); i++) {
    if (types[i].id() == LogicalTypeId::INVALID || names[i].empty()) {
      continue;
    }
    const auto found = FindDeclaredName(names[i], declared);
    if (found != declared.end() && found->second != types[i]) {
      declared.erase(found);
    }
  }
}

void FoldAtClause(ClientContext& context, AtClause& clause) {
  auto binder = Binder::CreateBinder(context);
  ConstantBinder constant_binder(*binder, context, "AT clause");
  auto bound = constant_binder.Bind(clause.ExpressionMutable());
  clause.ExpressionMutable() = ConstantExpression::FromValue(ExpressionExecutor::EvaluateScalar(context, *bound));
}

void FoldAtClauses(ClientContext& context, QueryNode& node);

void FoldInExpression(ClientContext& context, ParsedExpression& expression) {
  if (expression.GetExpressionClass() == ExpressionClass::SUBQUERY) {
    auto& subquery = expression.Cast<SubqueryExpression>().SubqueryMutable();
    if (subquery && subquery->node) {
      FoldAtClauses(context, *subquery->node);
    }
  }
  ParsedExpressionIterator::EnumerateChildren(expression,
                                              [&](ParsedExpression& child) { FoldInExpression(context, child); });
}

void FoldAtClauses(ClientContext& context, QueryNode& node) {
  ParsedExpressionIterator::EnumerateQueryNodeChildren(
      node,
      [&](unique_ptr<ParsedExpression>& child) {
        if (child) {
          FoldInExpression(context, *child);
        }
      },
      [&](TableRef& ref) {
        if (ref.type == TableReferenceType::BASE_TABLE && ref.Cast<BaseTableRef>().at_clause) {
          FoldAtClause(context, *ref.Cast<BaseTableRef>().at_clause);
        }
      });
}

}

unique_ptr<TableRef> FederationCatalog::RemoteExecute(ClientContext& context, unique_ptr<QueryNode> node) {
  if (source_->SupportsParameters()) {
    if (auto deferred = DeferParameters(context, GetName(), node)) {
      return deferred;
    }
  }
  if (IsWriteQueryNode(*node)) {
    ValidateWriteTarget(context, *this, *node);
  }
  FoldAtClauses(context, *node);
  if (IsWriteQueryNode(*node)) {
    SplitRemoteCatalogNames(*this, *node, &context);
    const auto sql = source_->RenderFragment(*node);
    auto shipped = source_->ShipStatement(context, GetName().GetIdentifierName(), sql, false);
    FEDERATION_LOG(context, FederationMessage(FederationOperation::WRITE, "statement to %s: %s"), endpoint_.c_str(),
                   sql.c_str());
    return shipped;
  }
  ResolveRemoteTableNames(*this, context, *node);
  const optional_idx estimated_rows = EstimateQueryNodeRows(context, *this, *node);
  auto outputs = BindFragmentLocally(context, *this, *node);
  auto output_origins = DeclaredFragmentOrigins(context, *this, *node, outputs.names, outputs.types);

  DropRedundantQualifiers(*this, context, *node);

  auto declared = RecoverableDeclaredTypes(context);
  PruneRecoveriesContradictingPlan(outputs.names, outputs.types, declared);
  RequestTextForm(*this, node, declared);
  RequestTextColumns(*this, *node);

  NormalizeCountStarNode(*node);

  const auto refused = source_->FragmentRefusal(*node, GetName());
  if (!refused.empty()) {
    throw FederationError<NotImplementedException>(
        FederationOperation::QUERY,
        "catalog %s produced a fragment its dialect %s does not take: %s. This is a bug in the "
        "extension. Fragment: %s",
        GetName(), dialect_name_.empty() ? FederationDialectDefaultName(dialect_) : dialect_name_, refused,
        node->ToString());
  }

  SplitRemoteCatalogNames(*this, *node, nullptr, false);

  const string fragment_sql = source_->RenderFragment(*node);

  const auto transaction_id = OpenRemoteTransactionId(context);

  FedFragmentRequest request{context,        *this,          fragment_sql,           declared,
                             estimated_rows, transaction_id, STREAM_QUEUE_MAX_BYTES, true};
  request.output_types = std::move(outputs.types);
  request.output_names = std::move(outputs.names);
  request.output_names_fixed = std::move(outputs.fixed_names);
  request.output_origins = std::move(output_origins);
  return source_->ExecuteFragment(request);
}

unique_ptr<TableRef> FederationCatalog::ExecutePassthrough(ClientContext& context, const string& sql,
                                                           vector<string> execution_parameters) {
  const DeclaredTypeMap declared;
  const auto transaction_id = OpenRemoteTransactionId(context);
  FedFragmentRequest request{context, *this, sql, declared, optional_idx(), transaction_id, STREAM_QUEUE_MAX_BYTES};
  request.execution_parameters = std::move(execution_parameters);
  return source_->ExecuteFragment(request);
}

}
