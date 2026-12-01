// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "engine/qualifiers.hpp"

#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/query_node/set_operation_node.hpp"
#include "duckdb/parser/result_modifier.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/planner/binder.hpp"
#include "engine/catalog.hpp"
#include "source/dialect/dialect.hpp"

namespace duckdb {

namespace {

struct FragmentScope {
  bool usable = true;
  bool enumerable = true;
  identifier_set_t relations;
  identifier_set_t unaliased;
  identifier_map_t<Identifier> schema_of;
  identifier_map_t<idx_t> declared_by;
  identifier_map_t<Identifier> owner;
  identifier_set_t shadowing_aliases;
  identifier_set_t select_aliases;
};

struct DropContext {
  const FederationCatalog& catalog;
  ClientContext& context;
  shared_ptr<Binder> binder;

  bool IsSQLValueFunction(const Identifier& name) {
    if (!binder) {
      binder = Binder::CreateBinder(context);
    }
    return binder->GetSQLValueFunction(name) != nullptr;
  }
};

bool DeclaredColumns(const FederationCatalog& catalog, const BaseTableRef& base, vector<Identifier>& out) {
  const auto name = base.GetQualifiedName();
  if (!name.Catalog().empty() || base.at_clause) {
    return false;
  }
  auto info = catalog.FindTableInfo(name);
  if (!info || info->columns.empty()) {
    return false;
  }
  for (const auto& column : info->columns) {
    out.push_back(Identifier(column.name));
  }
  return true;
}

void CollectNames(const TableRef& ref, FragmentScope& scope) {
  identifier_map_t<idx_t> counts;
  CountRelationNames(ref, counts);
  for (const auto& entry : counts) {
    scope.relations.insert(entry.first);
  }
}

void CollectScope(const FederationCatalog& catalog, const TableRef& ref, const identifier_set_t& cte_names,
                  FragmentScope& scope) {
  if (!scope.usable) {
    return;
  }
  switch (ref.type) {
    case TableReferenceType::BASE_TABLE: {
      auto& base = ref.Cast<BaseTableRef>();
      const auto name = base.alias.empty() ? base.Table() : base.alias;
      if (!scope.relations.insert(name).second) {
        scope.usable = false;
        return;
      }
      if (base.alias.empty()) {
        scope.unaliased.insert(name);
        scope.schema_of[name] = base.GetQualifiedName().Schema();
      }
      if (!base.column_name_alias.empty()) {
        scope.enumerable = false;
        return;
      }
      if (base.GetQualifiedName().Path().size() == 1 && cte_names.find(name) != cte_names.end()) {
        scope.enumerable = false;
        return;
      }
      vector<Identifier> columns;
      if (!DeclaredColumns(catalog, base, columns)) {
        scope.enumerable = false;
        return;
      }
      for (auto& column : columns) {
        scope.declared_by[column]++;
        scope.owner[column] = name;
      }
      return;
    }
    case TableReferenceType::JOIN: {
      auto& join = ref.Cast<JoinRef>();
      if (join.ref_type == JoinRefType::NATURAL || !join.using_columns.empty()) {
        scope.usable = false;
        return;
      }
      if (!join.left || !join.right) {
        scope.usable = false;
        return;
      }
      const bool walkable = (join.ref_type == JoinRefType::REGULAR || join.ref_type == JoinRefType::CROSS) &&
                            (join.type == JoinType::INNER || join.type == JoinType::LEFT ||
                             join.type == JoinType::RIGHT || join.type == JoinType::OUTER);
      if (!walkable) {
        scope.enumerable = false;
        CollectNames(ref, scope);
        return;
      }
      CollectScope(catalog, *join.left, cte_names, scope);
      CollectScope(catalog, *join.right, cte_names, scope);
      return;
    }
    case TableReferenceType::EMPTY_FROM:
      return;
    default:
      scope.enumerable = false;
      CollectNames(ref, scope);
      return;
  }
}

identifier_map_t<Identifier> ProvidedNames(const FragmentScope& scope) {
  identifier_map_t<Identifier> provided;
  if (!scope.usable || !scope.enumerable) {
    return provided;
  }
  for (auto& entry : scope.declared_by) {
    if (entry.second != 1) {
      continue;
    }
    const auto& owner = scope.owner.find(entry.first)->second;
    if (scope.unaliased.find(owner) == scope.unaliased.end()) {
      continue;
    }
    if (scope.shadowing_aliases.find(entry.first) != scope.shadowing_aliases.end()) {
      continue;
    }
    if (scope.relations.find(entry.first) != scope.relations.end()) {
      continue;
    }
    provided[entry.first] = owner;
  }
  return provided;
}

identifier_map_t<Identifier> InheritedNames(DropContext& ctx, const identifier_map_t<Identifier>& inherited,
                                            const FragmentScope& scope) {
  identifier_map_t<Identifier> out;
  if (inherited.empty() || !scope.usable || !scope.enumerable) {
    return out;
  }
  for (auto& entry : inherited) {
    if (scope.declared_by.find(entry.first) != scope.declared_by.end()) {
      continue;
    }
    if (scope.select_aliases.find(entry.first) != scope.select_aliases.end()) {
      continue;
    }
    if (scope.relations.find(entry.first) != scope.relations.end()) {
      continue;
    }
    if (scope.relations.find(entry.second) != scope.relations.end()) {
      continue;
    }
    if (ctx.IsSQLValueFunction(entry.first)) {
      continue;
    }
    out[entry.first] = entry.second;
  }
  return out;
}

void DropInColumnRef(ColumnRefExpression& col_ref, const FragmentScope& scope,
                     const identifier_map_t<Identifier>& resolvable) {
  auto& names = col_ref.ColumnNamesMutable();
  if (names.size() < 2) {
    return;
  }
  auto names_a_relation = [&](idx_t relation_at) {
    auto entry = resolvable.find(names[relation_at + 1]);
    return entry != resolvable.end() && entry->second == names[relation_at];
  };
  idx_t relation_at = 0;
  if (!names_a_relation(0)) {
    if (names.size() < 3 || scope.declared_by.find(names[0]) != scope.declared_by.end() || !names_a_relation(1)) {
      return;
    }
    auto schema = scope.schema_of.find(names[1]);
    if (schema == scope.schema_of.end() || !(schema->second == names[0])) {
      return;
    }
    relation_at = 1;
  }
  for (idx_t i = 0; i <= relation_at; i++) {
    names.erase(names.begin());
  }
}

void DropInStar(StarExpression& star, const FragmentScope& scope) {
  if (star.RelationName().empty() || StarHasModifiers(star)) {
    return;
  }
  if (!scope.usable || !scope.enumerable || scope.relations.size() != 1) {
    return;
  }
  if (scope.unaliased.find(star.RelationName()) == scope.unaliased.end()) {
    return;
  }
  star.RelationNameMutable() = Identifier();
}

void DropInNode(DropContext& ctx, QueryNode& node, const identifier_set_t& cte_names,
                const identifier_map_t<Identifier>& inherited);

void DropInExpression(DropContext& ctx, unique_ptr<ParsedExpression>& expr, const FragmentScope& scope,
                      const identifier_map_t<Identifier>& resolvable, const identifier_set_t& cte_names) {
  if (!expr) {
    return;
  }
  switch (expr->GetExpressionClass()) {
    case ExpressionClass::COLUMN_REF:
      DropInColumnRef(expr->Cast<ColumnRefExpression>(), scope, resolvable);
      return;
    case ExpressionClass::STAR:
      DropInStar(expr->Cast<StarExpression>(), scope);
      return;
    case ExpressionClass::LAMBDA:
      return;
    case ExpressionClass::SUBQUERY: {
      auto& subquery = expr->Cast<SubqueryExpression>();
      if (subquery.Subquery() && subquery.Subquery()->node) {
        DropInNode(ctx, *subquery.Subquery()->node, cte_names, resolvable);
      }
      break;
    }
    default:
      break;
  }
  ParsedExpressionIterator::EnumerateChildren(
      *expr, [&](unique_ptr<ParsedExpression>& child) { DropInExpression(ctx, child, scope, resolvable, cte_names); });
}

void DropInTableRef(DropContext& ctx, TableRef& ref, const FragmentScope& scope,
                    const identifier_map_t<Identifier>& resolvable, const identifier_set_t& cte_names) {
  switch (ref.type) {
    case TableReferenceType::JOIN: {
      auto& join = ref.Cast<JoinRef>();
      DropInExpression(ctx, join.condition, scope, resolvable, cte_names);
      if (join.left) {
        DropInTableRef(ctx, *join.left, scope, resolvable, cte_names);
      }
      if (join.right) {
        DropInTableRef(ctx, *join.right, scope, resolvable, cte_names);
      }
      return;
    }
    case TableReferenceType::SUBQUERY: {
      auto& subquery = ref.Cast<SubqueryRef>();
      if (subquery.subquery && subquery.subquery->node) {
        DropInNode(ctx, *subquery.subquery->node, cte_names, identifier_map_t<Identifier>());
      }
      return;
    }
    default:
      return;
  }
}

bool ItemIsTheColumnItself(const ParsedExpression& expr, const Identifier& name, const FragmentScope& scope) {
  if (expr.GetExpressionClass() != ExpressionClass::COLUMN_REF) {
    return false;
  }
  auto& names = expr.Cast<ColumnRefExpression>().ColumnNames();
  if (names.back() != name) {
    return false;
  }
  switch (names.size()) {
    case 1:
      return true;
    case 2:
      return scope.relations.find(names[0]) != scope.relations.end();
    case 3:
      return scope.relations.find(names[1]) != scope.relations.end() &&
             scope.declared_by.find(names[0]) == scope.declared_by.end();
    default:
      return false;
  }
}

void DropInSelectNode(DropContext& ctx, SelectNode& node, const identifier_set_t& cte_names,
                      const identifier_map_t<Identifier>& inherited) {
  FragmentScope scope;
  if (node.from_table) {
    CollectScope(ctx.catalog, *node.from_table, cte_names, scope);
  }
  for (auto& expr : node.select_list) {
    if (!expr || expr->GetAlias().empty()) {
      continue;
    }
    scope.select_aliases.insert(expr->GetAlias());
    if (!ItemIsTheColumnItself(*expr, expr->GetAlias(), scope)) {
      scope.shadowing_aliases.insert(expr->GetAlias());
    }
  }
  auto resolvable = InheritedNames(ctx, inherited, scope);
  for (auto& entry : ProvidedNames(scope)) {
    resolvable[entry.first] = entry.second;
  }
  for (auto& expr : node.select_list) {
    DropInExpression(ctx, expr, scope, resolvable, cte_names);
  }
  DropInExpression(ctx, node.where_clause, scope, resolvable, cte_names);
  for (auto& expr : node.groups.group_expressions) {
    DropInExpression(ctx, expr, scope, resolvable, cte_names);
  }
  DropInExpression(ctx, node.having, scope, resolvable, cte_names);
  DropInExpression(ctx, node.qualify, scope, resolvable, cte_names);
  ParsedExpressionIterator::EnumerateQueryNodeModifiers(
      node, [&](unique_ptr<ParsedExpression>& child) { DropInExpression(ctx, child, scope, resolvable, cte_names); });
  if (node.from_table) {
    DropInTableRef(ctx, *node.from_table, scope, resolvable, cte_names);
  }
}

void DropInNode(DropContext& ctx, QueryNode& node, const identifier_set_t& cte_names,
                const identifier_map_t<Identifier>& inherited) {
  identifier_set_t in_scope = cte_names;
  for (auto& entry : node.cte_map.map) {
    in_scope.insert(Identifier(entry.first));
  }
  for (auto& entry : node.cte_map.map) {
    if (entry.second && entry.second->query_node) {
      DropInNode(ctx, *entry.second->query_node, in_scope, identifier_map_t<Identifier>());
    }
  }
  switch (node.type) {
    case QueryNodeType::SELECT_NODE:
      DropInSelectNode(ctx, node.Cast<SelectNode>(), in_scope, inherited);
      return;
    case QueryNodeType::SET_OPERATION_NODE: {
      auto& setop = node.Cast<SetOperationNode>();
      for (auto& child : setop.children) {
        if (child) {
          DropInNode(ctx, *child, in_scope, inherited);
        }
      }
      return;
    }
    default:
      return;
  }
}

}  // namespace

void CountRelationNames(const TableRef& ref, identifier_map_t<idx_t>& counts) {
  switch (ref.type) {
    case TableReferenceType::BASE_TABLE: {
      auto& base = ref.Cast<BaseTableRef>();
      counts[base.alias.empty() ? base.Table() : base.alias]++;
      return;
    }
    case TableReferenceType::JOIN: {
      auto& join = ref.Cast<JoinRef>();
      if (join.left) {
        CountRelationNames(*join.left, counts);
      }
      if (join.right) {
        CountRelationNames(*join.right, counts);
      }
      return;
    }
    default:
      if (!ref.alias.empty()) {
        counts[ref.alias]++;
      }
      return;
  }
}

void DropRedundantQualifiers(const FederationCatalog& catalog, ClientContext& context, QueryNode& node) {
  DropContext ctx{catalog, context, nullptr};
  DropInNode(ctx, node, identifier_set_t(), identifier_map_t<Identifier>());
}

}  // namespace duckdb
