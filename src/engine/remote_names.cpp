// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "engine/remote_names.hpp"

#include <algorithm>
#include <functional>

#include "diagnostics/failure.hpp"
#include "duckdb/catalog/catalog_entry/macro_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/view_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry_retriever.hpp"
#include "duckdb/catalog/catalog_search_path.hpp"
#include "duckdb/catalog/entry_lookup_info.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/function/replacement_scan.hpp"
#include "duckdb/function/scalar_macro_function.hpp"
#include "duckdb/function/table_macro_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/expression/window_expression.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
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
#include "duckdb/parser/statement/insert_statement.hpp"
#include "duckdb/parser/statement/merge_into_statement.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/statement/update_statement.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/bound_ref_wrapper.hpp"
#include "duckdb/parser/tableref/expressionlistref.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/parser/tableref/pivotref.hpp"
#include "duckdb/parser/tableref/showref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression_binder/constant_binder.hpp"
#include "duckdb/planner/operator/logical_dummy_scan.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "engine/catalog.hpp"
#include "source/dialect/dialect.hpp"
#include "source/remote_source.hpp"

namespace duckdb {

string NameTheDatabaseRemedy(const Identifier& catalog_name, const Identifier& table_name) {
  return StringUtil::Format("Name the database, as %s.<database>.%s", catalog_name.GetIdentifierName(),
                            SQLIdentifier::ToString(table_name));
}

namespace {

CatalogEntry& LookupBareTable(ClientContext& context, const FederationCatalog& catalog, const Identifier& name) {
  const QualifiedName in_catalog(catalog.GetName(), Identifier(), name);
  for (const auto& qualified : {in_catalog, QualifiedName(name)}) {
    auto entry =
        Catalog::GetEntry(context, EntryLookupInfo(CatalogType::TABLE_ENTRY, qualified), OnEntryNotFound::RETURN_NULL);
    if (entry && &entry->ParentCatalog() == &catalog) {
      return *entry;
    }
  }
  if (catalog.HasDatabaseOnSearchPath(context)) {
    return *Catalog::GetEntry(context, EntryLookupInfo(CatalogType::TABLE_ENTRY, in_catalog),
                              OnEntryNotFound::THROW_EXCEPTION);
  }
  throw FederationError<CatalogException>(
      FederationOperation::QUERY,
      "%s is not a table of catalog \"%s\" on the search path, so it cannot be named with its database. "
      "%s.",
      SQLIdentifier(name), catalog.GetName().GetIdentifierName(), NameTheDatabaseRemedy(catalog.GetName(), name));
}

[[noreturn]] void RefuseViewBodyRead(const FederationCatalog& catalog, const Identifier& name, const string& reads) {
  const auto& catalog_name = catalog.GetName();
  throw FederationError<BinderException>(
      FederationOperation::WRITE,
      "CREATE VIEW cannot run on catalog \"%s\": its body reads %s Name an unambiguous source table "
      "as %s.<database>.%s, or create the view through athena_query in Athena's own SQL; to read "
      "this session's, create the view outside catalog \"%s\".",
      catalog_name.GetIdentifierName(), reads, SQLIdentifier(catalog_name), SQLIdentifier(name),
      catalog_name.GetIdentifierName());
}

string ReadsOutsideCatalog(const FederationCatalog& catalog, const QualifiedName& name, const string& binding) {
  return StringUtil::Format("%s or %s.%s, %s, outside that catalog, and a view Athena stores cannot read it.",
                            name.ToString(), SQLIdentifier(catalog.GetName()), name.ToString(), binding);
}

void RefuseViewBodyDatabaseHere(ClientContext& context, const FederationCatalog& catalog, const QualifiedName& name) {
  const auto& first = name.Path()[0];
  auto database = Catalog::GetCatalogEntry(context, first);
  if (!database || database.get() == &catalog || database->IsSystemCatalog()) {
    return;
  }
  if (name.Path().size() == 2 &&
      !Catalog::GetEntry(context,
                         EntryLookupInfo(CatalogType::TABLE_ENTRY, QualifiedName(first, Identifier(), name.Name())),
                         OnEntryNotFound::RETURN_NULL) &&
      Catalog::GetEntry(context,
                        EntryLookupInfo(CatalogType::TABLE_ENTRY, QualifiedName(catalog.GetName(), first, name.Name())),
                        OnEntryNotFound::RETURN_NULL)) {
    return;
  }
  RefuseViewBodyRead(catalog, name.Name(),
                     StringUtil::Format("%s, and %s names a database attached here, outside that catalog, which a view "
                                        "Athena stores cannot read.",
                                        name.ToString(), SQLIdentifier(first)));
}

optional_ptr<CatalogEntry> OutsideCatalog(optional_ptr<CatalogEntry> entry, const FederationCatalog& catalog) {
  if (!entry || &entry->ParentCatalog() == &catalog || entry->ParentCatalog().IsSystemCatalog()) {
    return nullptr;
  }
  return entry;
}

bool ClaimedByReplacementScan(ClientContext& context, const QualifiedName& name) {
  if (!context.config.use_replacement_scans) {
    return false;
  }
  ReplacementScanInput input(name);
  for (const auto& scan : context.config.replacement_scans) {
    if (scan->function(context, input, scan->data.get())) {
      return true;
    }
  }
  for (const auto& scan : DBConfig::GetConfig(context).replacement_scans.Snapshot()) {
    if (scan->function(context, input, scan->data.get())) {
      return true;
    }
  }
  return false;
}

optional_ptr<CatalogEntry> BindViewBodyName(CatalogEntryRetriever& retriever, const FederationCatalog& catalog,
                                            const QualifiedName& name) {
  for (const auto& entry : retriever.GetSearchPath().Get()) {
    if (!entry.GetCatalog().empty() && !Catalog::GetCatalogEntry(retriever.GetContext(), entry.GetCatalog())) {
      throw FederationError<BinderException>(
          FederationOperation::WRITE,
          "CREATE VIEW cannot run on catalog \"%s\": the search path names %s, which is not attached "
          "here, so the names in its body cannot be bound. Set the search path again.",
          catalog.GetName().GetIdentifierName(), SQLIdentifier(entry.GetCatalog()));
    }
  }
  if (name.Path().size() > 1) {
    RefuseViewBodyDatabaseHere(retriever.GetContext(), catalog, name);
  }
  if (name.Path().size() > 2) {
    auto database = Catalog::GetCatalogEntry(retriever.GetContext(), name.Path()[0]);
    if (database && (database->IsSystemCatalog() || database.get() == &catalog)) {
      return nullptr;
    }
  }
  const auto bound_name = name.Path().size() > 2 ? Binder::BindTableName(retriever, name) : name;
  auto entry =
      Catalog::GetEntry(retriever, EntryLookupInfo(CatalogType::TABLE_ENTRY, bound_name), OnEntryNotFound::RETURN_NULL);
  auto outside = OutsideCatalog(entry, catalog);
  if (!outside) {
    const FederationResolvingLookupScope probing(false);
    CatalogEntryRetriever session_retriever(retriever.GetContext());
    const auto session_name = name.Path().size() > 2 ? Binder::BindTableName(session_retriever, name) : name;
    auto session = Catalog::GetEntry(session_retriever, EntryLookupInfo(CatalogType::TABLE_ENTRY, session_name),
                                     OnEntryNotFound::RETURN_NULL);
    outside = OutsideCatalog(session, catalog);
    if (!session && ClaimedByReplacementScan(retriever.GetContext(), name)) {
      RefuseViewBodyRead(
          catalog, name.Name(),
          ReadsOutsideCatalog(catalog, name, "which this session reads as a client-side object such as a data frame"));
    }
  }
  if (!outside) {
    return entry && &entry->ParentCatalog() == &catalog ? entry : nullptr;
  }
  RefuseViewBodyRead(
      catalog, name.Name(),
      ReadsOutsideCatalog(
          catalog, name,
          StringUtil::Format("which binds to the %s %s here", StringUtil::Lower(CatalogTypeToString(outside->type)),
                             outside->ParentSchema().GetQualifiedName(outside->name).ToString())));
}

bool IsTableMacro(CatalogType kind) { return kind == CatalogType::TABLE_MACRO_ENTRY; }

optional_ptr<CatalogEntry> LookupViewBodyFunction(CatalogEntryRetriever& retriever, const QualifiedName& name,
                                                  CatalogType macro_kind) {
  D_ASSERT(macro_kind == CatalogType::MACRO_ENTRY || IsTableMacro(macro_kind));
  const auto bound_name = Binder::BindTableName(retriever, name);
  const auto lookup = [&](const QualifiedName& qualified) {
    return Catalog::GetEntry(retriever, EntryLookupInfo(macro_kind, qualified), OnEntryNotFound::RETURN_NULL);
  };
  const auto bare_name = [&]() -> optional_ptr<CatalogEntry> {
    return IsTableMacro(macro_kind) ? nullptr
                                    : LookupViewBodyFunction(retriever, QualifiedName(name.Name()), macro_kind);
  };
  if (!bound_name.Catalog().empty()) {
    if (auto entry = lookup(bound_name)) {
      return entry;
    }
    return bare_name();
  }
  const auto& search = retriever.GetSearchPath();
  vector<CatalogSearchEntry> paths;
  if (bound_name.Schema().empty()) {
    paths = search.GetWithPrecedenceSchemas(retriever.GetContext());
  } else {
    for (const auto& catalog : search.GetCatalogsForSchema(bound_name.Schema())) {
      paths.emplace_back(catalog, bound_name.Schema());
    }
    if (paths.empty()) {
      paths.emplace_back(search.ResolveCatalog(bound_name.Schema()), bound_name.Schema());
    }
  }
  const auto function_kind =
      IsTableMacro(macro_kind) ? CatalogType::TABLE_FUNCTION_ENTRY : CatalogType::SCALAR_FUNCTION_ENTRY;
  for (const auto behavior : {CatalogLookupBehavior::STANDARD, CatalogLookupBehavior::LOWER_PRIORITY}) {
    for (const auto& path : paths) {
      auto catalog = Catalog::GetCatalogEntry(retriever.GetContext(), path.GetCatalog());
      if (!catalog || catalog->CatalogTypeLookupRule(function_kind) != behavior) {
        continue;
      }
      if (auto entry = lookup(QualifiedName(catalog->GetName(), path.GetSchema(), name.Name()))) {
        return entry;
      }
    }
  }
  if (bound_name.Schema().empty()) {
    for (const auto& path : search.GetImplicitSearchCatalogs()) {
      auto catalog = Catalog::GetCatalogEntry(retriever.GetContext(), path.GetCatalog());
      if (!catalog) {
        continue;
      }
      if (auto schema = catalog->GetDefaultSchema()) {
        if (auto entry = lookup(QualifiedName(catalog->GetName(), *schema, name.Name()))) {
          return entry;
        }
      }
    }
  }
  return bound_name.Schema().empty() ? nullptr : bare_name();
}

void RefuseSessionViewBodyMacro(const FederationCatalog& catalog, CatalogEntry& entry) {
  if ((entry.type == CatalogType::MACRO_ENTRY || entry.type == CatalogType::TABLE_MACRO_ENTRY) &&
      !entry.ParentCatalog().IsSystemCatalog()) {
    throw FederationError<BinderException>(
        FederationOperation::WRITE,
        "CREATE VIEW cannot run on catalog \"%s\": its body uses the session %s macro %s, "
        "whose definition is not available to a view Athena stores. Inline its expression using source relations, "
        "create the view through athena_query in Athena's own SQL, or create the view outside catalog \"%s\".",
        catalog.GetName().GetIdentifierName(), entry.type == CatalogType::TABLE_MACRO_ENTRY ? "table" : "scalar",
        entry.ParentSchema().GetQualifiedName(entry.name).ToString(), catalog.GetName().GetIdentifierName());
  }
}

optional_ptr<CatalogEntry> RefuseViewBodyMacro(CatalogEntryRetriever& retriever, const FederationCatalog& catalog,
                                               const QualifiedName& name, CatalogType macro_kind) {
  auto entry = LookupViewBodyFunction(retriever, name, macro_kind);
  if (entry) {
    RefuseSessionViewBodyMacro(catalog, *entry);
  }
  if (entry && entry->type == CatalogType::TABLE_FUNCTION_ENTRY) {
    auto& functions = entry->Cast<TableFunctionCatalogEntry>().functions;
    for (idx_t i = 0; i < functions.Size(); i++) {
      const auto& function = *functions.GetFunctionByOffset(i);
      if (function.bind_replace || function.bind_operator) {
        throw FederationError<BinderException>(
            FederationOperation::WRITE,
            "CREATE VIEW cannot run on catalog \"%s\": table function %s expands relations during "
            "binding, which cannot be checked in a stored view body. Write the source relations explicitly or create "
            "the view through athena_query in Athena's own SQL.",
            catalog.GetName().GetIdentifierName(), name.ToString());
      }
    }
  }
  return entry && entry->type == macro_kind ? entry : nullptr;
}

struct SplitContext {
  const FederationCatalog& catalog;
  bool refuse_dotted_database;
  ClientContext* context;
};

void ResolveBareTable(const FederationCatalog& catalog, ClientContext* context, QualifiedName& name) {
  if (!context || !name.Catalog().empty()) {
    return;
  }
  if (name.Schema() == DEFAULT_SCHEMA) {
    auto entry = Catalog::GetEntry(
        *context,
        EntryLookupInfo(CatalogType::TABLE_ENTRY, QualifiedName(catalog.GetName(), name.Schema(), name.Name())),
        OnEntryNotFound::RETURN_NULL);
    if (entry && &entry->ParentCatalog() == &catalog) {
      name = entry->ParentSchema().GetQualifiedName(name.Name());
      name.StripCatalog();
    }
    return;
  }
  if (!name.Schema().empty()) {
    return;
  }
  auto& entry = LookupBareTable(*context, catalog, name.Name());
  name = entry.ParentSchema().GetQualifiedName(name.Name());
  name.StripCatalog();
}

void SplitQualifiedName(const SplitContext& ctx, QualifiedName& name, bool names_a_schema) {
  if (!names_a_schema) {
    ResolveBareTable(ctx.catalog, ctx.context, name);
  }
  if (!name.Catalog().empty()) {
    return;
  }
  if (!name.Schema().empty()) {
    if (auto origin = ctx.catalog.InferredSchemaOrigin(name.Schema().GetIdentifierName(), ctx.refuse_dotted_database)) {
      name = QualifiedName(Identifier(origin->remote_catalog), Identifier(origin->remote_database), name.Name());
      return;
    }
    const auto remote = ctx.catalog.RemoteSchemaName(name.Schema().GetIdentifierName());
    if (!remote.remote_catalog.empty()) {
      name = QualifiedName(Identifier(remote.remote_catalog), Identifier(remote.remote_database), name.Name());
    }
    return;
  }
  if (!names_a_schema || name.Name().empty()) {
    return;
  }
  if (auto origin = ctx.catalog.InferredSchemaOrigin(name.Name().GetIdentifierName(), ctx.refuse_dotted_database)) {
    name = QualifiedName(Identifier(), Identifier(origin->remote_catalog), Identifier(origin->remote_database));
    return;
  }
  const auto remote = ctx.catalog.RemoteSchemaName(name.Name().GetIdentifierName());
  if (!remote.remote_catalog.empty()) {
    name = QualifiedName(Identifier(), Identifier(remote.remote_catalog), Identifier(remote.remote_database));
  }
}

void RefuseCompoundQualified(const string& reference, const Identifier& prefix) {
  throw FederationError<InvalidInputException>(
      FederationOperation::QUERY,
      "the column reference %s cannot be sent as written: its leading name %s may be a schema, an alias "
      "or a STRUCT column. Give the table an alias and refer to its columns through it.",
      reference, SQLIdentifier(prefix));
}

void SplitInColumnRef(const SplitContext& ctx, const ColumnRefExpression& col_ref) {
  const auto& names = col_ref.ColumnNames();
  const idx_t first = names.size() >= 4 && names[0] == ctx.catalog.GetName() ? 1 : 0;
  if (names.size() >= first + 3 && ctx.catalog.InferredSchemaOrigin(names[first].GetIdentifierName(), false)) {
    RefuseCompoundQualified(col_ref.ToString(), names[first]);
  }
}

void SplitInStar(const SplitContext& ctx, const StarExpression& star) {
  for (const auto& excluded : star.ExcludeList()) {
    if (!excluded.schema.empty() && ctx.catalog.InferredSchemaOrigin(excluded.schema.GetIdentifierName(), false)) {
      RefuseCompoundQualified(excluded.ToString(), excluded.schema);
    }
  }
  for (const auto& renamed : star.RenameList()) {
    if (!renamed.first.schema.empty() &&
        ctx.catalog.InferredSchemaOrigin(renamed.first.schema.GetIdentifierName(), false)) {
      RefuseCompoundQualified(renamed.first.ToString(), renamed.first.schema);
    }
  }
}

bool NamesACte(const QualifiedName& name, const identifier_set_t& ctes) {
  return name.Path().size() == 1 && ctes.count(name.Name());
}

struct NameWalk {
  std::function<void(QualifiedName& name, const identifier_set_t& ctes)> table;
  std::function<void(ParsedExpression& expression)> expression;
  std::function<void(FunctionExpression& function)> table_function;
  std::function<void(unique_ptr<TableRef>& reference, const NameWalk& scope)> table_reference;
  std::function<void(unique_ptr<ParsedExpression>& target)> key_target;
  std::function<void(QueryNode& node)> modifiers;
  identifier_set_t ctes;
  identifier_set_t recurring_ctes;
  std::function<void(QueryNode&, const identifier_set_t&, bool)> query_scope;
};

void WalkNode(NameWalk& walk, QueryNode& node);
void WalkExpression(NameWalk& walk, unique_ptr<ParsedExpression>& expr);

void WalkBaseTable(NameWalk& walk, BaseTableRef& base) {
  if (base.at_clause) {
    WalkExpression(walk, base.at_clause->ExpressionMutable());
  }
  auto name = base.GetQualifiedName();
  if (name.Schema() == "recurring" && walk.recurring_ctes.count(name.Name())) {
    return;
  }
  const auto before = name;
  walk.table(name, walk.ctes);
  if (name.ToString() != before.ToString()) {
    base.SetQualifiedName(std::move(name));
  }
}

void WalkExpression(NameWalk& walk, unique_ptr<ParsedExpression>& expr) {
  if (!expr) {
    return;
  }
  const auto expression_class = expr->GetExpressionClass();
  if (walk.expression) {
    walk.expression(*expr);
  }
  if (expression_class == ExpressionClass::SUBQUERY) {
    auto& subquery = expr->Cast<SubqueryExpression>();
    if (subquery.Subquery() && subquery.Subquery()->node) {
      WalkNode(walk, *subquery.Subquery()->node);
    }
  }
  ParsedExpressionIterator::EnumerateChildren(
      *expr, [&](unique_ptr<ParsedExpression>& child) { WalkExpression(walk, child); });
}

void WalkTableRef(NameWalk& walk, unique_ptr<TableRef>& reference) {
  if (walk.table_reference) {
    walk.table_reference(reference, walk);
  }
  auto& ref = *reference;
  switch (ref.type) {
    case TableReferenceType::BASE_TABLE:
      WalkBaseTable(walk, ref.Cast<BaseTableRef>());
      return;
    case TableReferenceType::JOIN: {
      auto& join = ref.Cast<JoinRef>();
      if (join.left) {
        WalkTableRef(walk, join.left);
      }
      if (join.right) {
        WalkTableRef(walk, join.right);
      }
      WalkExpression(walk, join.condition);
      WalkExpression(walk, join.ranking_expression);
      return;
    }
    case TableReferenceType::SUBQUERY: {
      auto& subquery = ref.Cast<SubqueryRef>();
      if (subquery.subquery && subquery.subquery->node) {
        WalkNode(walk, *subquery.subquery->node);
      }
      return;
    }
    case TableReferenceType::PIVOT: {
      auto& pivot = ref.Cast<PivotRef>();
      for (auto& aggregate : pivot.aggregates) {
        WalkExpression(walk, aggregate);
      }
      for (auto& column : pivot.pivots) {
        for (auto& expr : column.pivot_expressions) {
          WalkExpression(walk, expr);
        }
        for (auto& entry : column.entries) {
          WalkExpression(walk, entry.expr);
        }
      }
      if (pivot.source) {
        WalkTableRef(walk, pivot.source);
      }
      return;
    }
    case TableReferenceType::TABLE_FUNCTION: {
      auto& function = ref.Cast<TableFunctionRef>();
      if (function.function && walk.table_function) {
        walk.table_function(function.function->Cast<FunctionExpression>());
        ParsedExpressionIterator::EnumerateChildren(
            *function.function, [&](unique_ptr<ParsedExpression>& child) { WalkExpression(walk, child); });
      } else {
        WalkExpression(walk, function.function);
      }
      if (function.subquery && function.subquery->node) {
        WalkNode(walk, *function.subquery->node);
      }
      return;
    }
    case TableReferenceType::EXPRESSION_LIST: {
      auto& list = ref.Cast<ExpressionListRef>();
      for (auto& row : list.values) {
        for (auto& value : row) {
          WalkExpression(walk, value);
        }
      }
      return;
    }
    case TableReferenceType::SHOW_REF: {
      auto& show = ref.Cast<ShowRef>();
      if (show.query) {
        WalkNode(walk, *show.query);
      }
      return;
    }
    default:
      return;
  }
}

void WalkSetInfo(NameWalk& walk, unique_ptr<UpdateSetInfo>& set_info) {
  if (!set_info) {
    return;
  }
  WalkExpression(walk, set_info->condition);
  for (auto& expr : set_info->expressions) {
    WalkExpression(walk, expr);
  }
}

void WalkModifiers(NameWalk& walk, QueryNode& node) {
  if (walk.modifiers) {
    walk.modifiers(node);
  }
  ParsedExpressionIterator::EnumerateQueryNodeModifiers(
      node, [&](unique_ptr<ParsedExpression>& child) { WalkExpression(walk, child); });
}

void WalkSelectNode(NameWalk& walk, SelectNode& node) {
  if (node.from_table) {
    WalkTableRef(walk, node.from_table);
  }
  for (auto& expr : node.select_list) {
    WalkExpression(walk, expr);
  }
  WalkExpression(walk, node.where_clause);
  for (auto& expr : node.groups.group_expressions) {
    WalkExpression(walk, expr);
  }
  WalkExpression(walk, node.having);
  WalkExpression(walk, node.qualify);
  WalkModifiers(walk, node);
}

void WalkSetOperationNode(NameWalk& walk, SetOperationNode& setop) {
  for (auto& child : setop.children) {
    if (child) {
      WalkNode(walk, *child);
    }
  }
  WalkModifiers(walk, setop);
}

void WalkRecursiveCteNode(NameWalk& walk, RecursiveCTENode& recursive) {
  for (auto& target : recursive.key_targets) {
    if (walk.key_target) {
      walk.key_target(target);
    }
    WalkExpression(walk, target);
  }
  if (recursive.left) {
    WalkNode(walk, *recursive.left);
  }
  walk.ctes.insert(recursive.ctename);
  walk.recurring_ctes.insert(recursive.ctename);
  if (recursive.right) {
    WalkNode(walk, *recursive.right);
  }
  WalkModifiers(walk, recursive);
}

void WalkInsertNode(NameWalk& walk, InsertQueryNode& insert) {
  walk.table(insert.qualified_name, identifier_set_t());
  if (insert.table_ref) {
    WalkTableRef(walk, insert.table_ref);
  }
  if (insert.select_statement && insert.select_statement->node) {
    WalkNode(walk, *insert.select_statement->node);
  }
  if (insert.on_conflict_info) {
    WalkExpression(walk, insert.on_conflict_info->condition);
    WalkSetInfo(walk, insert.on_conflict_info->set_info);
  }
}

void WalkDeleteNode(NameWalk& walk, DeleteQueryNode& del) {
  if (del.table) {
    WalkTableRef(walk, del.table);
  }
  for (auto& using_clause : del.using_clauses) {
    if (using_clause) {
      WalkTableRef(walk, using_clause);
    }
  }
  WalkExpression(walk, del.condition);
}

void WalkUpdateNode(NameWalk& walk, UpdateQueryNode& update) {
  if (update.table) {
    WalkTableRef(walk, update.table);
  }
  if (update.from_table) {
    WalkTableRef(walk, update.from_table);
  }
  WalkSetInfo(walk, update.set_info);
}

void WalkMergeNode(NameWalk& walk, MergeQueryNode& merge) {
  if (merge.target) {
    WalkTableRef(walk, merge.target);
  }
  if (merge.source) {
    WalkTableRef(walk, merge.source);
  }
  WalkExpression(walk, merge.join_condition);
  for (auto& entry : merge.actions) {
    for (auto& action : entry.second) {
      if (!action) {
        continue;
      }
      WalkExpression(walk, action->condition);
      WalkSetInfo(walk, action->update_info);
      for (auto& expr : action->expressions) {
        WalkExpression(walk, expr);
      }
    }
  }
}

void WalkNodeBody(NameWalk& walk, QueryNode& node) {
  switch (node.type) {
    case QueryNodeType::SELECT_NODE:
      WalkSelectNode(walk, node.Cast<SelectNode>());
      return;
    case QueryNodeType::SET_OPERATION_NODE:
      WalkSetOperationNode(walk, node.Cast<SetOperationNode>());
      return;
    case QueryNodeType::RECURSIVE_CTE_NODE:
      WalkRecursiveCteNode(walk, node.Cast<RecursiveCTENode>());
      return;
    case QueryNodeType::INSERT_QUERY_NODE:
      WalkInsertNode(walk, node.Cast<InsertQueryNode>());
      return;
    case QueryNodeType::DELETE_QUERY_NODE:
      WalkDeleteNode(walk, node.Cast<DeleteQueryNode>());
      return;
    case QueryNodeType::UPDATE_QUERY_NODE:
      WalkUpdateNode(walk, node.Cast<UpdateQueryNode>());
      return;
    case QueryNodeType::MERGE_QUERY_NODE:
      WalkMergeNode(walk, node.Cast<MergeQueryNode>());
      return;
    default:
      return;
  }
}

void WalkNode(NameWalk& walk, QueryNode& node) {
  const auto outer_ctes = walk.ctes;
  const auto outer_recurring_ctes = walk.recurring_ctes;
  for (auto& entry : node.cte_map.map) {
    if (entry.second) {
      for (auto& target : entry.second->key_targets) {
        if (walk.key_target) {
          walk.key_target(target);
        }
        WalkExpression(walk, target);
      }
      if (entry.second->query_node) {
        WalkNode(walk, *entry.second->query_node);
      }
    }
    walk.ctes.insert(Identifier(entry.first));
  }
  if (walk.query_scope) {
    walk.query_scope(node, walk.ctes, true);
  }
  WalkNodeBody(walk, node);
  if (walk.query_scope) {
    walk.query_scope(node, walk.ctes, false);
  }
  walk.ctes = outer_ctes;
  walk.recurring_ctes = outer_recurring_ctes;
}

void WalkMacroDefinitions(NameWalk& walk, CatalogEntry& macro) {
  for (const auto& definition : macro.Cast<MacroCatalogEntry>().macros) {
    if (IsTableMacro(macro.type)) {
      auto body = definition->Cast<TableMacroFunction>().query_node->Copy();
      WalkNode(walk, *body);
    } else {
      auto body = definition->Cast<ScalarMacroFunction>().expression->Copy();
      WalkExpression(walk, body);
    }
    for (const auto& parameter : definition->default_parameters) {
      auto value = parameter.second->Copy();
      WalkExpression(walk, value);
    }
  }
}

void SplitInExpression(const SplitContext& ctx, ParsedExpression& expression) {
  if (expression.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
    SplitInColumnRef(ctx, expression.Cast<ColumnRefExpression>());
  } else if (expression.GetExpressionClass() == ExpressionClass::STAR) {
    SplitInStar(ctx, expression.Cast<StarExpression>());
  }
}

NameWalk SplittingWalk(const SplitContext& ctx) {
  return NameWalk{[&ctx](QualifiedName& name, const identifier_set_t& ctes) {
                    if (!NamesACte(name, ctes)) {
                      SplitQualifiedName(ctx, name, false);
                    }
                  },
                  [&ctx](ParsedExpression& expression) { SplitInExpression(ctx, expression); }};
}

bool SplitsNothing(const FederationCatalog& catalog, optional_ptr<ClientContext> context) {
  return !context && !catalog.HasNonDefaultCatalogSchemas() && catalog.Source().PlainSchemaCatalog().empty();
}

unique_ptr<ParsedExpression> ViewBodyOrderingFunction(ClientContext& context, const QueryNode& node) {
  if (node.type != QueryNodeType::SELECT_NODE ||
      DBConfig::GetConfig(context).options.debug_order_verification != DebugOrderVerification::CREATE_SORT_KEY) {
    return nullptr;
  }
  for (const auto& modifier : node.modifiers) {
    if (modifier->type != ResultModifierType::ORDER_MODIFIER) {
      continue;
    }
    const auto& orders = modifier->Cast<OrderModifier>().orders;
    bool generated = !orders.empty();
    for (const auto& order : orders) {
      if (order.expression->GetExpressionType() == ExpressionType::VALUE_CONSTANT) {
        generated = false;
      }
    }
    if (orders.size() == 1 && orders[0].expression->GetExpressionType() == ExpressionType::STAR) {
      const auto& star = orders[0].expression->Cast<StarExpression>();
      if (star.ExcludeList().empty() && star.ReplaceList().empty() && !star.Expression()) {
        generated = false;
      }
    }
    if (generated) {
      return make_uniq<FunctionExpression>("create_sort_key", vector<unique_ptr<ParsedExpression>>());
    }
  }
  return nullptr;
}

bool ImplicitFunctionMayUseSessionMacro(Binder& binder, CatalogEntryRetriever& retriever,
                                        unique_ptr<ParsedExpression>& value_function) {
  bool found = false;
  reference_set_t<CatalogEntry> visited;
  CatalogEntryRetriever session_retriever(retriever.GetContext());
  NameWalk walk{[](QualifiedName&, const identifier_set_t&) {}, nullptr};
  walk.expression = [&](ParsedExpression& expression) {
    if (expression.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
      const auto& column = expression.Cast<ColumnRefExpression>();
      if (!column.IsQualified()) {
        auto value = binder.GetSQLValueFunction(column.GetColumnName());
        WalkExpression(walk, value);
      }
      unique_ptr<ParsedExpression> row_function =
          make_uniq<FunctionExpression>("struct_pack", vector<unique_ptr<ParsedExpression>>());
      WalkExpression(walk, row_function);
      return;
    }
    if (expression.GetExpressionClass() == ExpressionClass::STAR) {
      unique_ptr<ParsedExpression> filter_function =
          make_uniq<FunctionExpression>("list_filter", vector<unique_ptr<ParsedExpression>>());
      WalkExpression(walk, filter_function);
      return;
    }
    QualifiedName name;
    if (expression.GetExpressionClass() == ExpressionClass::FUNCTION) {
      name = expression.Cast<FunctionExpression>().GetQualifiedName();
    } else if (expression.GetExpressionClass() == ExpressionClass::WINDOW) {
      name = expression.Cast<WindowExpression>().GetQualifiedName();
    } else {
      return;
    }
    for (auto lookup : {&retriever, &session_retriever}) {
      auto macro = LookupViewBodyFunction(*lookup, name, CatalogType::MACRO_ENTRY);
      if (!macro || macro->type != CatalogType::MACRO_ENTRY) {
        continue;
      }
      if (!macro->ParentCatalog().IsSystemCatalog()) {
        found = true;
      } else if (visited.insert(*macro).second) {
        WalkMacroDefinitions(walk, *macro);
      }
    }
  };
  walk.table_function = [](FunctionExpression&) {};
  walk.modifiers = [&](QueryNode& node) {
    auto ordering = ViewBodyOrderingFunction(retriever.GetContext(), node);
    WalkExpression(walk, ordering);
  };
  WalkExpression(walk, value_function);
  return found;
}

class ViewBodyMetadataRef : public BoundRefWrapper {
 public:
  ViewBodyMetadataRef(shared_ptr<Binder> owner, StandardEntry& entry, vector<Identifier> names,
                      vector<LogicalType> types, Identifier ref_alias)
      : BoundRefWrapper(BoundStatement(), Binder::CreateBinder(owner->context, owner.get())),
        owner_(std::move(owner)),
        entry_(entry),
        names_(std::move(names)),
        types_(std::move(types)),
        ref_alias_(std::move(ref_alias)) {
    auto index = binder->GenerateTableIndex();
    binder->bind_context.AddEntryBinding(index, ref_alias_, names_, types_, entry_);
    vector<unique_ptr<Expression>> expressions;
    for (const auto& type : types_) {
      expressions.push_back(make_uniq<BoundConstantExpression>(Value(type)));
    }
    auto projection = make_uniq<LogicalProjection>(index, std::move(expressions));
    projection->AddChild(make_uniq<LogicalDummyScan>(binder->GenerateTableIndex()));
    bound_ref.plan = std::move(projection);
    bound_ref.names = names_;
    bound_ref.types = types_;
  }

  unique_ptr<TableRef> Copy() override {
    return make_uniq<ViewBodyMetadataRef>(owner_, entry_, names_, types_, ref_alias_);
  }

  string ToString() const override { return entry_.ParentSchema().GetQualifiedName(entry_.name).ToString(); }

  bool Equals(const TableRef& other) const override {
    const auto metadata = dynamic_cast<const ViewBodyMetadataRef*>(&other);
    return metadata && &entry_ == &metadata->entry_ && ref_alias_ == metadata->ref_alias_ &&
           names_ == metadata->names_ && types_ == metadata->types_;
  }

 private:
  shared_ptr<Binder> owner_;
  StandardEntry& entry_;
  vector<Identifier> names_;
  vector<LogicalType> types_;
  Identifier ref_alias_;
};

[[noreturn]] void RefuseViewBodyImplicitBinding(const FederationCatalog& catalog, const string& relation) {
  throw FederationError<BinderException>(
      FederationOperation::WRITE,
      "CREATE VIEW cannot run on catalog \"%s\": an implicit function may bind to a session macro, "
      "and its column scope cannot be checked without binding %s. Remove the session macro, use declared source "
      "relations, or create the view through athena_query in Athena's own SQL.",
      catalog.GetName().GetIdentifierName(), relation);
}

void RefuseImplicitViewBodyEntry(const FederationCatalog& catalog, CatalogEntry& entry) {
  RefuseSessionViewBodyMacro(catalog, entry);
  if (entry.type == CatalogType::TABLE_ENTRY || entry.type == CatalogType::VIEW_ENTRY ||
      entry.type == CatalogType::TABLE_FUNCTION_ENTRY || entry.type == CatalogType::TABLE_MACRO_ENTRY) {
    RefuseViewBodyImplicitBinding(catalog, entry.ParentSchema().GetQualifiedName(entry.name).ToString());
  }
  if (entry.type != CatalogType::MACRO_ENTRY) {
    return;
  }
  NameWalk generated{
      [&](QualifiedName& name, const identifier_set_t&) { RefuseViewBodyImplicitBinding(catalog, name.ToString()); },
      nullptr};
  generated.table_function = [&](FunctionExpression& function) {
    RefuseViewBodyImplicitBinding(catalog, function.ToString());
  };
  generated.table_reference = [&](unique_ptr<TableRef>& ref, const NameWalk&) {
    if (ref->type == TableReferenceType::SHOW_REF) {
      RefuseViewBodyImplicitBinding(catalog, ref->ToString());
    }
  };
  WalkMacroDefinitions(generated, entry);
}

unique_ptr<TableRef> MetadataRefFor(const SplitContext& ctx, CatalogEntryRetriever& retriever,
                                    const shared_ptr<Binder>& binder, BaseTableRef& base) {
  const auto& name = base.GetQualifiedName();
  if (base.at_clause) {
    auto expression = base.at_clause->ExpressionMutable()->Copy();
    ConstantBinder constant(*binder, *ctx.context, "AT clause");
    constant.Bind(expression);
  }
  const auto qualified = Binder::BindTableName(retriever, name);
  auto entry =
      Catalog::GetEntry(retriever, EntryLookupInfo(CatalogType::TABLE_ENTRY, qualified), OnEntryNotFound::RETURN_NULL);
  vector<Identifier> names;
  vector<LogicalType> types;
  if (entry && entry->type == CatalogType::TABLE_ENTRY) {
    for (const auto& column : entry->Cast<TableCatalogEntry>().GetColumns().Logical()) {
      names.push_back(column.Name());
      types.push_back(column.Type());
    }
  } else if (entry && entry->type == CatalogType::VIEW_ENTRY) {
    if (const auto columns = entry->Cast<ViewCatalogEntry>().GetColumnInfo()) {
      names = columns->names;
      types = columns->types;
    }
  }
  if (names.empty()) {
    RefuseViewBodyImplicitBinding(ctx.catalog, name.ToString());
  }
  names = BindContext::AliasColumnNames(name.Name(), names, base.column_name_alias);
  return make_uniq<ViewBodyMetadataRef>(binder, entry->Cast<StandardEntry>(), std::move(names), std::move(types),
                                        base.alias);
}

void BindViewBodyImplicitFunctions(const SplitContext& ctx, CatalogEntryRetriever& retriever, QueryNode& body) {
  CatalogEntryRetriever session_retriever(*ctx.context);
  for (auto lookup : {&retriever, &session_retriever}) {
    auto binder = Binder::CreateBinder(*ctx.context);
    binder->EntryRetriever().Inherit(*lookup);
    binder->SetCanContainNulls(true);
    binder->SetCatalogLookupCallback([&](CatalogEntry& entry) { RefuseImplicitViewBodyEntry(ctx.catalog, entry); });
    NameWalk walk{[](QualifiedName&, const identifier_set_t&) {}, nullptr};
    walk.key_target = [&](unique_ptr<ParsedExpression>& target) {
      if (ImplicitFunctionMayUseSessionMacro(*binder, retriever, target)) {
        RefuseViewBodyImplicitBinding(ctx.catalog, "recursive USING KEY expressions");
      }
    };
    walk.table_reference = [&](unique_ptr<TableRef>& ref, const NameWalk& scope) {
      if (ref->type == TableReferenceType::TABLE_FUNCTION || ref->type == TableReferenceType::SHOW_REF ||
          ref->type == TableReferenceType::PIVOT) {
        RefuseViewBodyImplicitBinding(ctx.catalog, ref->ToString());
      }
      if (ref->type != TableReferenceType::BASE_TABLE) {
        return;
      }
      auto& base = ref->Cast<BaseTableRef>();
      const auto& name = base.GetQualifiedName();
      if (NamesACte(name, scope.ctes) || (name.Schema() == "recurring" && scope.recurring_ctes.count(name.Name()))) {
        return;
      }
      ref = MetadataRefFor(ctx, retriever, binder, base);
    };
    auto copy = body.Copy();
    WalkNode(walk, *copy);
    binder->Bind(*copy);
  }
}

void RefuseDynamicViewBodyRelation(const FederationCatalog& catalog, const TableRef& ref) {
  const char* construct = nullptr;
  if (ref.type == TableReferenceType::SHOW_REF) {
    construct = "SHOW, DESCRIBE and SUMMARIZE";
  } else if (ref.type == TableReferenceType::PIVOT) {
    construct = "PIVOT and UNPIVOT";
  }
  if (construct) {
    throw FederationError<BinderException>(
        FederationOperation::WRITE,
        "CREATE VIEW cannot run on catalog \"%s\": %s expand expressions and resolve objects during binding. "
        "Write the source query explicitly or create the view through athena_query in Athena's own SQL.",
        catalog.GetName().GetIdentifierName(), construct);
  }
}

struct ViewBodySplit {
  const SplitContext& ctx;
  CatalogEntryRetriever retriever;
  NameWalk walk;
  shared_ptr<Binder> implicit_binder;
  reference_set_t<CatalogEntry> checked_macros;
  bool bind_implicit_functions = false;

  ViewBodySplit(const SplitContext& split_context, const Identifier& view_schema)
      : ctx(split_context),
        retriever(*split_context.context),
        implicit_binder(Binder::CreateBinder(*split_context.context)) {
    retriever.SetSearchPath({CatalogSearchEntry(ctx.catalog.GetName(), view_schema),
                             CatalogSearchEntry(ctx.catalog.GetName(), Identifier::InvalidSchema(), true)});
    walk.table = [this](QualifiedName& name, const identifier_set_t& ctes) { SplitTable(name, ctes); };
    walk.expression = [this](ParsedExpression& expression) { CheckExpression(expression); };
    walk.table_function = [this](FunctionExpression& function) {
      CheckFunction(function.GetQualifiedName(), CatalogType::TABLE_MACRO_ENTRY);
    };
    walk.table_reference = [this](unique_ptr<TableRef>& ref, const NameWalk&) {
      RefuseDynamicViewBodyRelation(ctx.catalog, *ref);
    };
    walk.modifiers = [this](QueryNode& node) { CheckModifiers(node); };
  }
  ViewBodySplit(const ViewBodySplit&) = delete;

  void CheckFunction(const QualifiedName& name, CatalogType macro_kind) {
    CatalogEntryRetriever session_retriever(*ctx.context);
    for (auto lookup : {&retriever, &session_retriever}) {
      auto macro = RefuseViewBodyMacro(*lookup, ctx.catalog, name, macro_kind);
      if (macro && checked_macros.insert(*macro).second) {
        WalkMacroDefinitions(walk, *macro);
      }
    }
  }

  void CheckExpression(ParsedExpression& expression) {
    SplitInExpression(ctx, expression);
    if (expression.GetExpressionClass() == ExpressionClass::FUNCTION) {
      CheckFunction(expression.Cast<FunctionExpression>().GetQualifiedName(), CatalogType::MACRO_ENTRY);
    } else if (expression.GetExpressionClass() == ExpressionClass::WINDOW) {
      CheckFunction(expression.Cast<WindowExpression>().GetQualifiedName(), CatalogType::MACRO_ENTRY);
    } else if (!bind_implicit_functions && (expression.GetExpressionClass() == ExpressionClass::COLUMN_REF ||
                                            expression.GetExpressionClass() == ExpressionClass::STAR)) {
      auto implicit = expression.Copy();
      bind_implicit_functions = ImplicitFunctionMayUseSessionMacro(*implicit_binder, retriever, implicit);
    }
  }

  void CheckModifiers(QueryNode& node) {
    if (bind_implicit_functions) {
      return;
    }
    auto ordering = ViewBodyOrderingFunction(*ctx.context, node);
    if (ordering) {
      bind_implicit_functions = ImplicitFunctionMayUseSessionMacro(*implicit_binder, retriever, ordering);
    }
  }

  void SplitTable(QualifiedName& name, const identifier_set_t& ctes) {
    if (NamesACte(name, ctes)) {
      return;
    }
    auto bound = BindViewBodyName(retriever, ctx.catalog, name);
    if (bound && name.Catalog().empty() && name.Schema().empty()) {
      name = bound->ParentSchema().GetQualifiedName(name.Name());
      name.StripCatalog();
    }
    SplitQualifiedName(ctx, name, false);
  }
};

void SplitViewBody(const SplitContext& ctx, const Identifier& view_schema, QueryNode& body) {
  if (!ctx.context) {
    auto walk = SplittingWalk(ctx);
    WalkNode(walk, body);
    return;
  }
  auto original_body = body.Copy();
  ViewBodySplit split(ctx, view_schema);
  WalkNode(split.walk, body);
  if (split.bind_implicit_functions) {
    BindViewBodyImplicitFunctions(ctx, split.retriever, *original_body);
  }
}

}

void SplitRemoteCatalogNames(const FederationCatalog& catalog, QueryNode& node, optional_ptr<ClientContext> context,
                             bool refuse_dotted_database) {
  if (SplitsNothing(catalog, context)) {
    return;
  }
  const SplitContext ctx{catalog, refuse_dotted_database, context.get()};
  auto walk = SplittingWalk(ctx);
  WalkNode(walk, node);
}

void ResolveRemoteTableNames(const FederationCatalog& catalog, ClientContext& context, QueryNode& node,
                             bool qualify_catalog) {
  NameWalk walk{[&](QualifiedName& name, const identifier_set_t& ctes) {
                  if (!NamesACte(name, ctes)) {
                    ResolveBareTable(catalog, &context, name);
                    if (qualify_catalog) {
                      name = QualifiedName(catalog.GetName(), name.Schema(), name.Name());
                    }
                  }
                },
                nullptr};
  WalkNode(walk, node);
}

namespace {

struct RowRelation {
  Identifier schema;
  Identifier name;
  Identifier base_table;
  identifier_set_t columns;
  bool unresolved_schema = false;
  bool snapshot = false;
  bool needs_projection = false;
};

struct RowScope {
  vector<RowRelation> relations;
  identifier_map_t<identifier_set_t> ctes;
};

bool RowNeedsProjection(const FederationTableInfo& info) {
  return (info.columns.empty() && !info.is_view) ||
         std::any_of(info.columns.begin(), info.columns.end(),
                     [](const FederationColumnInfo& column) { return column.text_requested; });
}

void AddStarColumns(const FederationCatalog& catalog, const SelectNode& select, const StarExpression& star,
                    const vector<Identifier>& aliases, const identifier_set_t& ctes, identifier_set_t& result) {
  if (!aliases.empty() || StarHasModifiers(star) || !star.RelationName().empty() || !select.from_table ||
      select.from_table->type != TableReferenceType::BASE_TABLE) {
    return;
  }
  const auto& base = select.from_table->Cast<BaseTableRef>();
  if (!base.column_name_alias.empty() || base.at_clause || base.GetQualifiedName().Path().size() == 1 ||
      NamesACte(base.GetQualifiedName(), ctes)) {
    return;
  }
  const auto info = catalog.FindTableInfo(base.GetQualifiedName());
  if (!info) {
    return;
  }
  for (const auto& column : info->columns) {
    result.insert(Identifier(column.name));
  }
}

identifier_set_t RowOutputColumns(const FederationCatalog& catalog, const QueryNode& node,
                                  const vector<Identifier>& aliases, const identifier_set_t& ctes) {
  identifier_set_t result;
  for (const auto& alias : aliases) {
    result.insert(alias);
  }
  if (node.type != QueryNodeType::SELECT_NODE) {
    return result;
  }
  const auto& select = node.Cast<SelectNode>();
  const auto& columns = select.select_list;
  for (idx_t i = 0; i < columns.size(); i++) {
    if (columns[i]->GetExpressionClass() == ExpressionClass::STAR) {
      AddStarColumns(catalog, select, columns[i]->Cast<StarExpression>(), aliases, ctes, result);
      break;
    }
    if (i < aliases.size()) {
      continue;
    }
    if (columns[i]->HasAlias()) {
      result.insert(columns[i]->GetAlias());
    } else if (columns[i]->GetExpressionClass() == ExpressionClass::COLUMN_REF) {
      result.insert(columns[i]->Cast<ColumnRefExpression>().GetColumnName());
    }
  }
  return result;
}

void CollectRowRelations(const FederationCatalog& catalog, const TableRef& ref, const identifier_set_t& ctes,
                         RowScope& scope) {
  if (ref.type == TableReferenceType::JOIN) {
    const auto& join = ref.Cast<JoinRef>();
    for (const auto* child : {join.left.get(), join.right.get()}) {
      if (child) {
        CollectRowRelations(catalog, *child, ctes, scope);
      }
    }
    return;
  }
  RowRelation relation;
  relation.name = ref.alias;
  if (ref.type == TableReferenceType::BASE_TABLE) {
    const auto& base = ref.Cast<BaseTableRef>();
    const auto name = base.GetQualifiedName();
    relation.name = base.alias.empty() ? base.Table() : base.alias;
    if (NamesACte(name, ctes)) {
      const auto found = scope.ctes.find(name.Name());
      if (found != scope.ctes.end()) {
        relation.columns = found->second;
      }
      if (!base.column_name_alias.empty()) {
        relation.columns.clear();
        for (const auto& alias : base.column_name_alias) {
          relation.columns.insert(alias);
        }
      }
    } else if (name.Catalog().empty() || name.Catalog() == catalog.GetName()) {
      relation.base_table = base.Table();
      relation.schema = name.Schema();
      relation.needs_projection = true;
      relation.snapshot = base.at_clause != nullptr;
      relation.unresolved_schema = name.Schema().empty() || name.Schema() == DEFAULT_SCHEMA ||
                                   (name.Path().size() == 2 && name.Schema() == catalog.GetName());
      if (!relation.unresolved_schema && !relation.snapshot) {
        if (const auto info = catalog.FindTableInfo(name)) {
          relation.schema = Identifier(info->declared_namespace);
          relation.needs_projection = RowNeedsProjection(*info);
          for (idx_t i = 0; i < info->columns.size(); i++) {
            relation.columns.insert(i < base.column_name_alias.size() ? base.column_name_alias[i]
                                                                      : Identifier(info->columns[i].name));
          }
        }
      }
    }
  } else if (ref.type == TableReferenceType::SUBQUERY) {
    const auto& subquery = ref.Cast<SubqueryRef>();
    if (subquery.subquery && subquery.subquery->node) {
      relation.columns = RowOutputColumns(catalog, *subquery.subquery->node, subquery.column_name_alias, ctes);
    }
  }
  scope.relations.push_back(std::move(relation));
}

RowScope WholeRowScope(const FederationCatalog& catalog, const QueryNode& node, const identifier_set_t& ctes,
                       const identifier_map_t<identifier_set_t>& outer_ctes) {
  RowScope scope;
  scope.ctes = outer_ctes;
  for (const auto& entry : node.cte_map.map) {
    scope.ctes[Identifier(entry.first)] =
        entry.second && entry.second->query_node
            ? RowOutputColumns(catalog, *entry.second->query_node, entry.second->aliases, ctes)
            : identifier_set_t();
  }
  auto collect = [&](const unique_ptr<TableRef>& ref) {
    if (ref) {
      CollectRowRelations(catalog, *ref, ctes, scope);
    }
  };
  switch (node.type) {
    case QueryNodeType::SELECT_NODE:
      collect(node.Cast<SelectNode>().from_table);
      break;
    case QueryNodeType::UPDATE_QUERY_NODE:
      collect(node.Cast<UpdateQueryNode>().table);
      collect(node.Cast<UpdateQueryNode>().from_table);
      break;
    case QueryNodeType::DELETE_QUERY_NODE:
      collect(node.Cast<DeleteQueryNode>().table);
      for (const auto& ref : node.Cast<DeleteQueryNode>().using_clauses) {
        collect(ref);
      }
      break;
    case QueryNodeType::MERGE_QUERY_NODE:
      collect(node.Cast<MergeQueryNode>().target);
      collect(node.Cast<MergeQueryNode>().source);
      break;
    default:
      break;
  }
  return scope;
}

}

string WholeRowRefusal(const FederationCatalog& catalog, const QueryNode& node) {
  string refusal;
  vector<RowScope> scopes;
  NameWalk walk{[](QualifiedName&, const identifier_set_t&) {}, nullptr};
  walk.query_scope = [&](QueryNode& child, const identifier_set_t& ctes, bool entering) {
    if (entering) {
      scopes.push_back(WholeRowScope(catalog, child, ctes,
                                     scopes.empty() ? identifier_map_t<identifier_set_t>() : scopes.back().ctes));
    } else {
      scopes.pop_back();
    }
  };
  walk.expression = [&](ParsedExpression& expression) {
    if (!refusal.empty() || expression.GetExpressionClass() != ExpressionClass::COLUMN_REF) {
      return;
    }
    const auto& names = expression.Cast<ColumnRefExpression>().ColumnNames();
    const idx_t start = names.size() == 3 && names[0] == catalog.GetName() ? 1 : 0;
    if (names.size() != start + 2) {
      return;
    }
    for (auto scope = scopes.rbegin(); scope != scopes.rend(); ++scope) {
      if (start == 0 && std::any_of(scope->relations.begin(), scope->relations.end(), [&](const RowRelation& relation) {
            return (relation.name == names[0] && relation.columns.count(names[1])) || relation.columns.count(names[0]);
          })) {
        return;
      }
      for (const auto& relation : scope->relations) {
        if (relation.name != names[start + 1]) {
          continue;
        }
        bool needs_projection = relation.needs_projection;
        if (relation.unresolved_schema && !relation.snapshot) {
          const auto info =
              catalog.FindTableInfo(names[start].GetIdentifierName(), relation.base_table.GetIdentifierName());
          needs_projection = !info || RowNeedsProjection(*info);
        } else if (!relation.unresolved_schema && relation.schema != names[start]) {
          continue;
        }
        if (needs_projection) {
          refusal = "a whole-row reference to a table whose columns are undeclared or require text projection";
        }
        return;
      }
    }
  };
  WalkNode(walk, const_cast<QueryNode&>(node));
  return refusal;
}

QualifiedName TableShadowedByCte(const FederationCatalog& catalog, const QueryNode& node) {
  QualifiedName shadowed;
  NameWalk walk{[&](QualifiedName& name, const identifier_set_t& ctes) {
                  if (shadowed.Path().empty() && name.Path().size() == 2 && name.Path()[0] == catalog.GetName() &&
                      ctes.count(name.Name())) {
                    shadowed = name;
                  }
                },
                nullptr};
  WalkNode(walk, const_cast<QueryNode&>(node));
  return shadowed;
}

string RemoteNameRefusal(const FederationCatalog& catalog, const QueryNode& node) {
  string refusal;
  NameWalk walk{[&](QualifiedName& name, const identifier_set_t& ctes) {
                  if (name.Path().size() == 2 && name.Schema() == catalog.GetName() && ctes.count(name.Name())) {
                    refusal = "a CTE and a two-part table both named " + name.Name().GetIdentifierName();
                  }
                },
                [&](ParsedExpression& expression) {
                  if (expression.GetExpressionClass() == ExpressionClass::COLUMN_REF) {
                    const auto& names = expression.Cast<ColumnRefExpression>().ColumnNames();
                    if (names.size() >= 3 && names[0] == catalog.GetName()) {
                      refusal =
                          "a column reference beginning with the catalog name; use a distinct table alias to "
                          "preserve STRUCT field binding";
                    }
                  }
                }};
  WalkNode(walk, const_cast<QueryNode&>(node));
  return refusal;
}

CatalogType DdlEntryKind(const SQLStatement& statement) {
  switch (statement.type) {
    case StatementType::CREATE_STATEMENT:
      return statement.Cast<CreateStatement>().info->type;
    case StatementType::DROP_STATEMENT:
      return statement.Cast<DropStatement>().info->type;
    case StatementType::ALTER_STATEMENT: {
      auto& info = *statement.Cast<AlterStatement>().info;
      return info.type == AlterType::SET_COLUMN_COMMENT ? CatalogType::TABLE_ENTRY : info.GetCatalogType();
    }
    default:
      return CatalogType::INVALID;
  }
}

optional_ptr<QualifiedName> DdlQualifiedName(SQLStatement& statement) {
  switch (statement.type) {
    case StatementType::CREATE_STATEMENT:
      return &statement.Cast<CreateStatement>().info->GetQualifiedNameMutable();
    case StatementType::DROP_STATEMENT:
      return &statement.Cast<DropStatement>().info->GetQualifiedNameMutable();
    case StatementType::ALTER_STATEMENT:
      return &statement.Cast<AlterStatement>().info->GetQualifiedNameMutable();
    default:
      return nullptr;
  }
}

void SplitRemoteCatalogNames(const FederationCatalog& catalog, SQLStatement& statement,
                             optional_ptr<ClientContext> context) {
  if (SplitsNothing(catalog, context)) {
    return;
  }
  const SplitContext ctx{catalog, true, context.get()};
  const auto kind = DdlEntryKind(statement);
  Identifier target_schema;
  if (auto name = DdlQualifiedName(statement)) {
    target_schema = name->Schema();
    SplitQualifiedName(ctx, *name, kind == CatalogType::SCHEMA_ENTRY);
  }
  if (statement.type != StatementType::CREATE_STATEMENT) {
    return;
  }
  auto& info = *statement.Cast<CreateStatement>().info;
  auto walk = SplittingWalk(ctx);
  if (kind == CatalogType::TABLE_ENTRY) {
    auto& table = info.Cast<CreateTableInfo>();
    if (table.query && table.query->node) {
      WalkNode(walk, *table.query->node);
    }
  } else if (kind == CatalogType::VIEW_ENTRY) {
    auto& view = info.Cast<CreateViewInfo>();
    if (view.query && view.query->node) {
      SplitViewBody(ctx, target_schema, *view.query->node);
    }
  }
}

}
