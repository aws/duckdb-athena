// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "engine/catalog.hpp"

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <mutex>

#include "diagnostics/failure.hpp"
#include "diagnostics/log.hpp"
#include "duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/type_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry_retriever.hpp"
#include "duckdb/catalog/default/default_schemas.hpp"
#include "duckdb/catalog/entry_lookup_info.hpp"
#include "duckdb/common/arrow/arrow_wrapper.hpp"
#include "duckdb/common/enums/optimizer_type.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/function/table/arrow.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/optimizer/optimizer.hpp"
#include "duckdb/parser/column_definition.hpp"
#include "duckdb/parser/constraints/check_constraint.hpp"
#include "duckdb/parser/constraints/not_null_constraint.hpp"
#include "duckdb/parser/constraints/unique_constraint.hpp"
#include "duckdb/parser/expression/cast_expression.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/parsed_data/attach_info.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/parsed_data/create_type_info.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/query_node.hpp"
#include "duckdb/parser/query_node/delete_query_node.hpp"
#include "duckdb/parser/query_node/insert_query_node.hpp"
#include "duckdb/parser/query_node/merge_query_node.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/query_node/set_operation_node.hpp"
#include "duckdb/parser/query_node/update_query_node.hpp"
#include "duckdb/parser/result_modifier.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include "duckdb/storage/database_size.hpp"
#include "duckdb/transaction/duck_transaction_manager.hpp"
#include "engine/engine_compat.hpp"
#include "engine/qualifiers.hpp"
#include "engine/register.hpp"
#include "engine/scan.hpp"
#include "engine/transaction.hpp"
#include "engine/type_recovery.hpp"
#include "engine/write.hpp"
#include "settings/settings.hpp"
#include "source/remote_source.hpp"
#include "source/result_source.hpp"
#include "source/time_travel.hpp"
#include "source/type_registry.hpp"
#include "transport/arrow_ipc/arrow_result.hpp"
#include "transport/arrow_ipc/arrow_type_recovery.hpp"
#include "transport/arrow_ipc/schema_cache_key.hpp"
#include "transport/arrow_ipc/stream_result.hpp"
#include "transport/chunk_queue.hpp"
#include "transport/http_stream.hpp"
#include "transport/http_transport.hpp"
#include "transport/service_error.hpp"

namespace duckdb {

void FederationRefuseIfReadOnly(const Catalog& catalog, StatementType type) {
  if (!catalog.GetAttached().IsReadOnly()) {
    return;
  }
  throw InvalidInputException(
      "Cannot execute statement of type \"%s\" on database %s which is attached in read-only mode!",
      StatementTypeToString(type), catalog.GetName());
}

static string LocalSourceName(const PhysicalOperator& op) {
  if (op.type == PhysicalOperatorType::TABLE_SCAN) {
    const auto name = FederationTableFunctionName(op.Cast<PhysicalTableScan>().function);
    if (StringUtil::StartsWith(name, FedNames().artifact + "_")) {
      return string();
    }
    return name == "seq_scan" ? string("a local table") : "the table function " + name;
  }
  for (auto& child : op.GetChildren()) {
    auto found = LocalSourceName(child.get());
    if (!found.empty()) {
      return found;
    }
  }
  return string();
}

static bool ReadsOnlyGivenRows(const PhysicalOperator& op) {
  const auto children = op.GetChildren();
  if (children.empty()) {
    return op.type == PhysicalOperatorType::DUMMY_SCAN || op.type == PhysicalOperatorType::COLUMN_DATA_SCAN;
  }
  for (auto& child : children) {
    if (!ReadsOnlyGivenRows(child.get())) {
      return false;
    }
  }
  return true;
}

static bool RemotePushdownRuns(ClientContext& context) {
  return !Optimizer::OptimizerDisabled(context, OptimizerType::REMOTE_PUSHDOWN);
}

static string UnshippableWriteRemedy(const string& catalog_name, const string& table, const string& source) {
  const string in_catalog = "every table it reads in catalog \"" + catalog_name + "\"";
  if (!source.empty()) {
    return "This statement reads " + source +
           " on this side; move those rows into a table at the source first, or read " +
           "them from a table in catalog \"" + catalog_name + "\" named with its database.";
  }
  if (!table.empty()) {
    return "The table it writes is " + table + "; keep it and " + in_catalog +
           " named with its database, or move those rows into a table at the source first.";
  }
  return "Keep " + in_catalog + ", named with its database, or move those rows into a table at the source first.";
}

[[noreturn]] static void RefuseUnshippableWrite(const char* operation, const string& catalog_name,
                                                const string& table = string(), const string& source = string(),
                                                bool reads_only_given_rows = false) {
  if (reads_only_given_rows && !table.empty()) {
    throw FederationError<NotImplementedException>(
        FederationOperation::WRITE,
        "%s cannot run on catalog \"%s\": a write is sent to Athena as one statement, and DuckDB kept "
        "this one on this side although its plan reads no table: usually its table was not named with its database, "
        "or the catalog declined it, which a pushdown declined log line reports after CALL enable_logging('%s'); an "
        "expression, macro, view or table DuckDB will not ship has the same effect. The table it writes is %s.",
        operation, catalog_name, FederationLogTypeName(), table);
  }
  throw FederationError<NotImplementedException>(
      FederationOperation::WRITE,
      "%s cannot run on catalog \"%s\": a write is sent to Athena as one statement, so %s must be in "
      "that "
      "catalog and the query it reads must be one the catalog pushes down, which a pushdown declined log line reports "
      "when it does not. %s",
      operation, catalog_name, table.empty() ? "every table it reads" : "the table it writes and every table it reads",
      UnshippableWriteRemedy(catalog_name, table, source));
}

static string ThreePartName(const TableCatalogEntry& table) {
  return table.ParentSchema().GetQualifiedName(table.name).ToString();
}

[[noreturn]] static void RefuseTableWrite(ClientContext& context, const char* operation, Catalog& catalog,
                                          const TableCatalogEntry& table, optional_ptr<PhysicalOperator> plan) {
  if (!RemotePushdownRuns(context)) {
    throw FederationError<NotImplementedException>(
        FederationOperation::WRITE,
        "%s cannot run on catalog \"%s\": DuckDB's remote pushdown optimizer is off, so no write is "
        "pushed "
        "down to Athena; see enable_optimizer and disabled_optimizers. The table it writes is %s.",
        operation, catalog.GetName().GetIdentifierName(), ThreePartName(table));
  }
  RefuseUnshippableWrite(operation, catalog.GetName().GetIdentifierName(), ThreePartName(table),
                         plan ? LocalSourceName(*plan) : string(), !plan || ReadsOnlyGivenRows(*plan));
}

FederationSchema::FederationSchema(Catalog& catalog, CreateSchemaInfo& info) : SchemaCatalogEntry(catalog, info) {}

std::unique_lock<std::timed_mutex> FederationLockInterruptibly(std::timed_mutex& lock, ClientContext& context) {
  const auto clock = FederationClock::Get(*context.db);
  while (!clock->TryLockFor(lock, std::chrono::milliseconds(100))) {
    FederationThrowInterrupt(FederationCheckInterrupt(&context));
  }
  return std::unique_lock<std::timed_mutex>(lock, std::adopt_lock);
}

void FederationSchema::SetLazyLoader(LazyLoader loader, FailureMatches failure_matches) {
  loader_ = std::move(loader);
  failure_matches_ = std::move(failure_matches);
}

bool FederationSchema::IsLoaded() const { return !loader_ || loaded_.load(std::memory_order_acquire); }

void FederationSchema::MarkVanished() { vanished_.store(true, std::memory_order_release); }

bool FederationSchema::Vanished() const { return vanished_.load(std::memory_order_acquire); }

void FederationSchema::EnsureLoaded(optional_ptr<ClientContext> context) {
  if (!loader_ || loaded_.load(std::memory_order_acquire)) {
    return;
  }
  if (!context) {
    return;
  }
  const auto finished_before = loads_finished_.load();
  auto loading = FederationLockInterruptibly(load_lock_, *context);
  if (loaded_.load(std::memory_order_relaxed)) {
    return;
  }
  if (loads_finished_.load() != finished_before && load_failure_ && failure_matches_) {
    FederationThrowInterrupt(FederationCheckInterrupt(context));
    try {
      std::rethrow_exception(load_failure_);
    } catch (const std::exception& ex) {
      bool matches = false;
      try {
        matches = failure_matches_(*context, ex);
      } catch (std::exception& judgement) {
        FederationSkipCaught(context, judgement, "the inherited schema failure's credential check");
      }
      if (matches) {
        throw;
      }
    }
  }
  try {
    loader_(*context, *this);
  } catch (std::exception& ex) {
    load_failure_ = nullptr;
    ++loads_finished_;
    FederationRethrowFatal(ex);
    load_failure_ = std::current_exception();
    throw;
  }
  load_failure_ = nullptr;
  ++loads_finished_;
  loaded_.store(true, std::memory_order_release);
}

optional_ptr<CatalogEntry> FederationSchema::CreateTable(CatalogTransaction, BoundCreateTableInfo&) {
  RefuseUnshippableWrite("CREATE TABLE", catalog.GetName().GetIdentifierName());
}
optional_ptr<CatalogEntry> FederationSchema::CreateFunction(CatalogTransaction, CreateFunctionInfo&) {
  RefuseUnshippableWrite("CREATE FUNCTION", catalog.GetName().GetIdentifierName());
}
optional_ptr<CatalogEntry> FederationSchema::CreateIndex(CatalogTransaction, CreateIndexInfo&, TableCatalogEntry&) {
  RefuseUnshippableWrite("CREATE INDEX", catalog.GetName().GetIdentifierName());
}
optional_ptr<CatalogEntry> FederationSchema::CreateView(CatalogTransaction, CreateViewInfo&) {
  RefuseUnshippableWrite("CREATE VIEW", catalog.GetName().GetIdentifierName());
}
optional_ptr<CatalogEntry> FederationSchema::CreateSequence(CatalogTransaction, CreateSequenceInfo&) {
  RefuseUnshippableWrite("CREATE SEQUENCE", catalog.GetName().GetIdentifierName());
}
optional_ptr<CatalogEntry> FederationSchema::CreateTableFunction(CatalogTransaction, CreateTableFunctionInfo&) {
  RefuseUnshippableWrite("CREATE TABLE FUNCTION", catalog.GetName().GetIdentifierName());
}
optional_ptr<CatalogEntry> FederationSchema::CreateCopyFunction(CatalogTransaction, CreateCopyFunctionInfo&) {
  RefuseUnshippableWrite("CREATE COPY FUNCTION", catalog.GetName().GetIdentifierName());
}
optional_ptr<CatalogEntry> FederationSchema::CreatePragmaFunction(CatalogTransaction, CreatePragmaFunctionInfo&) {
  RefuseUnshippableWrite("CREATE PRAGMA FUNCTION", catalog.GetName().GetIdentifierName());
}
optional_ptr<CatalogEntry> FederationSchema::CreateCollation(CatalogTransaction, CreateCollationInfo&) {
  RefuseUnshippableWrite("CREATE COLLATION", catalog.GetName().GetIdentifierName());
}
optional_ptr<CatalogEntry> FederationSchema::CreateType(CatalogTransaction, CreateTypeInfo&) {
  RefuseUnshippableWrite("CREATE TYPE", catalog.GetName().GetIdentifierName());
}
void FederationSchema::Alter(CatalogTransaction, AlterInfo&) {
  RefuseUnshippableWrite("ALTER", catalog.GetName().GetIdentifierName());
}
void FederationSchema::Scan(ClientContext& context, CatalogType type,
                            const std::function<void(CatalogEntry&)>& callback) {
  if (type == CatalogType::TYPE_ENTRY) {
    for (auto& entry : type_order_) {
      callback(entry.get());
    }
    return;
  }
  if (type != CatalogType::TABLE_ENTRY && type != CatalogType::VIEW_ENTRY) {
    return;
  }
  EnsureLoaded(context);
  for (auto& entry : entry_order_) {
    ResolveDeclaredTypes(entry.get(), context);
    callback(entry.get());
  }
}
void FederationSchema::Scan(CatalogType type, const std::function<void(CatalogEntry&)>& callback) {
  if (type == CatalogType::TYPE_ENTRY) {
    for (auto& entry : type_order_) {
      callback(entry.get());
    }
    return;
  }
  if (type != CatalogType::TABLE_ENTRY && type != CatalogType::VIEW_ENTRY) {
    return;
  }
  if (!IsLoaded()) {
    return;
  }
  for (auto& entry : entry_order_) {
    callback(entry.get());
  }
}
void FederationSchema::ResolveDeclaredTypes(CatalogEntry& entry, ClientContext& context) {
  if (entry.type == CatalogType::TABLE_ENTRY) {
    entry.Cast<FederationTableCatalogEntry>().ResolveDeclaredTypes(context);
  } else if (entry.type == CatalogType::VIEW_ENTRY) {
    entry.Cast<FederationViewCatalogEntry>().ResolveDeclaredTypes(context);
  }
}
void FederationSchema::DropEntry(ClientContext&, DropInfo&) {
  RefuseUnshippableWrite("DROP", catalog.GetName().GetIdentifierName());
}
namespace {

bool LookupNamesCatalog(const EntryLookupInfo& lookup, const Identifier& catalog_name) {
  return !lookup.GetCatalog().empty() && lookup.GetCatalog() == catalog_name;
}

}

SimilarCatalogEntry FederationSchema::GetSimilarEntry(CatalogTransaction transaction, const EntryLookupInfo& lookup) {
  SimilarCatalogEntry result;
  if (lookup.GetCatalogType() != CatalogType::TABLE_ENTRY) {
    return result;
  }
  EnsureLoaded(transaction.context);
  if (!IsLoaded()) {
    return result;
  }
  const auto& wanted = lookup.GetEntryIdentifier().GetIdentifierName();
  if (lookup.GetSchema() == name && LookupNamesCatalog(lookup, catalog.GetName())) {
    auto refused = refused_names_.find(wanted);
    if (refused != refused_names_.end()) {
      throw FederationError<CatalogException>(FederationOperation::SCAN, refused->second);
    }
  }
  for (auto& entry : entry_order_) {
    const auto& candidate = entry.get().name.GetIdentifierName();
    auto score = StringUtil::SimilarityRating(candidate, wanted);
    if (score > result.score) {
      result.score = score;
      result.name = Identifier(candidate);
      result.schema = this;
    }
  }
  return result;
}

static constexpr const char* VIEW_BACKING_PREFIX = "__fed_view_";

string FederationSchema::ViewBackingName(const string& view_name) { return string(VIEW_BACKING_PREFIX) + view_name; }

bool FederationSchema::HasEntry(const string& name) const { return entries_.find(name) != entries_.end(); }

optional_ptr<FederationTableCatalogEntry> FederationSchema::FindTable(const string& name) const {
  auto found = entries_.find(name);
  return found == entries_.end() ? nullptr : dynamic_cast<FederationTableCatalogEntry*>(found->second.get());
}

optional_ptr<FederationTableCatalogEntry> FederationSchema::FindViewBacking(const string& view_name) const {
  for (const auto& entry : entries_) {
    auto* table = dynamic_cast<FederationTableCatalogEntry*>(entry.second.get());
    if (table && StringUtil::CIEquals(table->SourceRelation(), view_name)) {
      return table;
    }
  }
  return nullptr;
}

void FederationSchema::DeclareFromEngine(FederationTableInfo& info) const {
  const auto found = entries_.find(info.name);
  if (found != entries_.end()) {
    const auto* table = dynamic_cast<const FederationTableCatalogEntry*>(found->second.get());
    if (table && StringUtil::CIEquals(table->SourceRelation(), info.name)) {
      FederationDeclareFromEngine(info, table->ColumnInfos());
      return;
    }
  }
  for (const auto& entry : entries_) {
    const auto* table = dynamic_cast<const FederationTableCatalogEntry*>(entry.second.get());
    if (table && StringUtil::CIEquals(table->SourceRelation(), info.name)) {
      FederationDeclareFromEngine(info, table->ColumnInfos());
      return;
    }
  }
}

bool FederationSchema::RegisterTable(const string& name, CreateTableInfo& info,
                                     optional<FederationTableInfo> declared) {
  if (entries_.find(name) != entries_.end()) {
    return false;
  }
  info.SetQualifiedName(QualifiedName(catalog.GetName(), this->name, Identifier(name)));
  info.temporary = false;
  info.internal = false;
  if (declared) {
    tables_[name] = *declared;
  }
  auto entry = make_uniq<FederationTableCatalogEntry>(catalog, *this, info, string(), std::move(declared));
  auto& registered = *entry;
  entries_[name] = std::move(entry);
  entry_order_.push_back(registered);
  return true;
}

bool FederationSchema::RegisterView(const string& name, CreateViewInfo& info, vector<ColumnDefinition> columns,
                                    const case_insensitive_set_t& reserved_names,
                                    optional<FederationTableInfo> declared) {
  if (HasEntry(name)) {
    return false;
  }
  const string backing_base = ViewBackingName(name);
  string backing_name = backing_base;
  for (idx_t suffix = 1; HasEntry(backing_name) || reserved_names.count(backing_name); suffix++) {
    backing_name = backing_base + "_" + std::to_string(suffix);
  }
  CreateTableInfo backing;
  backing.SetQualifiedName(QualifiedName(catalog.GetName(), this->name, Identifier(backing_name)));
  backing.columns = ColumnList(std::move(columns));
  backing.temporary = false;
  backing.internal = true;
  if (declared) {
    tables_[name] = *declared;
  }
  entries_[backing_name] = make_uniq<FederationTableCatalogEntry>(catalog, *this, backing, name, std::move(declared));

  info.SetQualifiedName(QualifiedName(catalog.GetName(), this->name, Identifier(name)));
  info.temporary = false;
  info.internal = false;
  info.query = FederationParseSelect("SELECT * FROM " + SQLIdentifier::ToString(catalog.GetName().GetIdentifierName()) +
                                     "." + SQLIdentifier::ToString(this->name.GetIdentifierName()) + "." +
                                     SQLIdentifier::ToString(backing_name));
  auto entry = make_uniq<FederationViewCatalogEntry>(catalog, *this, info);
  auto& registered = *entry;
  entries_[name] = std::move(entry);
  entry_order_.push_back(registered);
  return true;
}

void FederationSchema::RefuseName(const string& name, string reason) {
  refused_names_.try_emplace(name, std::move(reason));
}

bool FederationSchema::RegisterType(const string& name, CreateTypeInfo& info) {
  if (type_entries_.find(name) != type_entries_.end()) {
    return false;
  }
  info.SetQualifiedName(QualifiedName(catalog.GetName(), this->name, Identifier(name)));
  info.temporary = false;
  info.internal = false;
  auto entry = make_uniq<TypeCatalogEntry>(catalog, *this, info);
  auto& registered = *entry;
  type_entries_[name] = std::move(entry);
  type_order_.push_back(registered);
  return true;
}

string FederationViewCatalogEntry::ToSQL() const {
  if (sql.empty()) {
    return string();
  }
  return "CREATE VIEW " + SQLIdentifier::ToString(name.GetIdentifierName()) + " AS " + sql + ";";
}

bool FederationTryResolveDeclared(LogicalType& type, ClientContext& context) {
  if (type.id() != LogicalTypeId::UNBOUND) {
    return true;
  }
  try {
    type = TransformStringToLogicalType(type.ToString(), context);
    return true;
  } catch (std::exception& ex) {
    FederationSkipCaught(&context, ex, "resolving a declared type");
    return false;
  }
}

void FederationViewCatalogEntry::ResolveDeclaredTypes(ClientContext& context) {
  lock_guard<mutex> guard(resolve_lock_);
  if (types_resolved_) {
    return;
  }
  types_resolved_ = true;
  auto columns = GetColumnInfo();
  if (!columns) {
    return;
  }
  vector<LogicalType> resolved = columns->types;
  bool changed = false;
  for (auto& type : resolved) {
    if (type.id() != LogicalTypeId::UNBOUND) {
      continue;
    }
    if (FederationTryResolveDeclared(type, context)) {
      changed = true;
    }
  }
  if (changed) {
    UpdateBinding(resolved, columns->names);
  }
}

void FederationTableCatalogEntry::ResolveDeclaredTypes(ClientContext& context) {
  if (types_resolved_) {
    return;
  }
  lock_guard<mutex> guard(resolve_lock_);
  if (types_resolved_) {
    return;
  }
  const auto count = columns.LogicalColumnCount();
  for (idx_t i = 0; i < count; i++) {
    auto& column = columns.GetColumnMutable(LogicalIndex(i));
    if (column.Type().id() != LogicalTypeId::UNBOUND) {
      continue;
    }
    FederationTryResolveDeclared(column.TypeMutable(), context);
  }
  types_resolved_ = true;
}

void FederationSchema::InheritEngineTypes(ClientContext& context, FederationSchema& previous) {
  for (auto& entry : entries_) {
    auto* table = dynamic_cast<FederationTableCatalogEntry*>(entry.second.get());
    const auto before = previous.entries_.find(entry.first);
    if (!table || before == previous.entries_.end()) {
      continue;
    }
    auto* earlier = dynamic_cast<FederationTableCatalogEntry*>(before->second.get());
    if (earlier && table->DeclaresAs(*earlier) && table->CopyEngineTypesFrom(*earlier)) {
      FEDERATION_LOG(context,
                     FederationMessage(FederationOperation::NONE,
                                       "table %s of namespace %s keeps the column types it had, since the listing read "
                                       "again declares its columns unchanged"),
                     entry.first, name.GetIdentifierName());
    }
  }
}

optional_ptr<CatalogEntry> FederationSchema::LookupEntry(CatalogTransaction transaction,
                                                         const EntryLookupInfo& lookup_info) {
  auto table_name = lookup_info.GetEntryIdentifier().GetIdentifierName();
  if (lookup_info.GetCatalogType() == CatalogType::TYPE_ENTRY) {
    auto type_entry = type_entries_.find(table_name);
    return type_entry != type_entries_.end() ? optional_ptr<CatalogEntry>(type_entry->second.get())
                                             : optional_ptr<CatalogEntry>();
  }
  const auto lookup_type = lookup_info.GetCatalogType();
  const bool relation = lookup_type == CatalogType::TABLE_ENTRY || lookup_type == CatalogType::VIEW_ENTRY;
  const bool listed_before = relation && loader_ && loaded_.load(std::memory_order_acquire);
  if (relation) {
    EnsureLoaded(transaction.context);
    if (Vanished()) {
      return nullptr;
    }
  }
  auto it = entries_.find(table_name);
  if (it == entries_.end()) {
    if (!relation || !loader_) {
      return nullptr;
    }
    auto fresh = catalog.Cast<FederationCatalog>().ReloadForTable(transaction, *this, table_name, listed_before);
    return fresh && fresh.get() != this ? fresh->LookupEntry(transaction, lookup_info) : nullptr;
  }
  if (transaction.context) {
    ResolveDeclaredTypes(*it->second, *transaction.context);
  }
  const optional_ptr<const BoundAtClause> at_clause = lookup_info.GetAtClause().get();
  if (at_clause && it->second->type == CatalogType::TABLE_ENTRY) {
    auto& table = it->second->Cast<FederationTableCatalogEntry>();
    if (table.SupportsSnapshots()) {
      return table.SnapshotEntry(FederationTimeTravelClause(at_clause));
    }
  }
  return it->second.get();
}

FederationCatalog::FederationCatalog(AttachedDatabase& db, string endpoint, optional_ptr<ClientContext> context,
                                     optional_ptr<const unordered_map<string, Value>> attach_options)
    : Catalog(db), state_(make_shared_ptr<const DiscoveredState>()) {
  remote_pushdown_ = FederationBoolSetting(context, FederationSettingName::ENABLE_REMOTE_PUSHDOWN, true);
  source_ = FedCreateRemoteSource(*this, endpoint, context, attach_options);
  endpoint_ = source_->Endpoint();
}

FederationCatalog::~FederationCatalog() {
  for (auto& weak : borrowers_) {
    if (auto borrower = weak.lock()) {
      borrower->Forget(this);
    }
  }
}

shared_ptr<FederationSchema> FederationCatalog::MakeSchema(const string& schema_name) {
  CreateSchemaInfo schema_info;
  schema_info.SetSchema(Identifier(schema_name));
  schema_info.internal = false;
  return make_shared_ptr<FederationSchema>(*this, schema_info);
}

FederationSchema& FederationCatalog::GetOrCreateSchema(DiscoveredState& state, const string& schema_name) {
  auto existing = state.schemas.find(schema_name);
  if (existing != state.schemas.end()) {
    return *existing->second;
  }
  auto schema = MakeSchema(schema_name);
  auto& registered = *schema;
  state.schemas[schema_name] = std::move(schema);
  state.schema_order.push_back(registered);
  return registered;
}

shared_ptr<const FederationCatalog::DiscoveredState> FederationCatalog::State() const {
  lock_guard<mutex> guard(state_lock_);
  return state_;
}

void FederationCatalog::PublishState(shared_ptr<const DiscoveredState> state) {
  lock_guard<mutex> guard(state_lock_);
  state_ = std::move(state);
  ++listing_generation_;
}

const string& FederationBorrowedStates::StateKey() {
  static const string key = "athena_borrowed_states";
  return key;
}

const string& FederationTypingBind::StateKey() {
  static const string key = "athena_typing_bind";
  return key;
}

bool FederationTypingBind::Active(ClientContext& context) {
  return context.registered_state->Get<FederationTypingBind>(StateKey()) != nullptr;
}

void FederationTypingBind::MarkDeclarationRefused(ClientContext& context) {
  if (auto typing = context.registered_state->Get<FederationTypingBind>(StateKey())) {
    typing->declaration_refused = true;
  }
}

bool FederationTypingBind::DeclarationRefused(ClientContext& context) {
  const auto typing = context.registered_state->Get<FederationTypingBind>(StateKey());
  return typing && typing->declaration_refused;
}

void FederationBorrowedStates::Keep(const void* catalog, shared_ptr<const void> state) {
  lock_guard<mutex> guard(lock_);
  auto& states = states_[catalog];
  if (states.empty() || states.back() != state) {
    states.push_back(std::move(state));
  }
  if (states.size() > FederationCatalog::PINNED_GENERATIONS) {
    states.erase(states.begin());
  }
}

void FederationBorrowedStates::Forget(const void* catalog) {
  lock_guard<mutex> guard(lock_);
  states_.erase(catalog);
}

shared_ptr<const FederationCatalog::DiscoveredState> FederationCatalog::PinState(optional_ptr<Transaction> transaction,
                                                                                 optional_ptr<ClientContext> context) {
  if (context && ClearPending()) {
    auto waiting = LockRediscovery(*context);
    if (ClearPending()) {
      FEDERATION_LOG(*context,
                     FederationMessage(FederationOperation::NONE, "the listing of %s was cleared, so it is read again"),
                     endpoint_);
      ReadListingLocked(
          *context, [&] { return source_->Relist(*this, *context); }, false);
    }
    if (auto* federation_transaction = dynamic_cast<FederationTransaction*>(transaction.get())) {
      federation_transaction->MarkListingRead();
    }
  }
  shared_ptr<const DiscoveredState> state;
  {
    lock_guard<mutex> guard(state_lock_);
    borrowers_.erase(
        std::remove_if(borrowers_.begin(), borrowers_.end(),
                       [](const weak_ptr<FederationBorrowedStates>& borrower) { return borrower.expired(); }),
        borrowers_.end());
    state = state_;
    if (transaction || !context) {
      auto& pinned = pinned_states_[transaction.get()];
      if (pinned.empty() || pinned.back() != state) {
        pinned.push_back(state);
      }
      if (!transaction && pinned.size() > PINNED_GENERATIONS) {
        pinned.erase(pinned.begin());
      }
      return state;
    }
  }
  auto borrower =
      context->registered_state->GetOrCreate<FederationBorrowedStates>(FederationBorrowedStates::StateKey());
  borrower->Keep(this, state);
  lock_guard<mutex> guard(state_lock_);
  for (const auto& known : borrowers_) {
    if (known.lock() == borrower) {
      return state;
    }
  }
  borrowers_.push_back(borrower);
  return state;
}

void FederationCatalog::ReleaseState(const Transaction& transaction) {
  lock_guard<mutex> guard(state_lock_);
  pinned_states_.erase(&transaction);
}

idx_t FederationCatalog::RetiredStateCount() const {
  lock_guard<mutex> guard(state_lock_);
  unordered_set<const DiscoveredState*> retired;
  for (const auto& pinned : pinned_states_) {
    for (const auto& state : pinned.second) {
      if (state != state_) {
        retired.insert(state.get());
      }
    }
  }
  return retired.size();
}

void FederationCatalog::Rediscover(ClientContext& context, optional_ptr<const FederationDdlTable> ddl_table) {
  auto waiting = LockRediscovery(context);
  ReadListingLocked(
      context, [&] { return source_->Discover(*this, context); }, true, true, ddl_table);
}

std::unique_lock<std::timed_mutex> FederationCatalog::LockRediscovery(ClientContext& context) {
  return FederationLockInterruptibly(rediscover_lock_, context);
}

bool FederationCatalog::ReadListingLocked(ClientContext& context,
                                          const std::function<shared_ptr<const DiscoveredState>()>& read,
                                          bool forget_described, bool carry,
                                          optional_ptr<const FederationDdlTable> ddl_table) {
  const auto requested = clears_requested_.load(std::memory_order_acquire);
  const bool clearing = ClearPending();
  auto listing = read();
  if (!listing) {
    return false;
  }
  if (carry && !clearing) {
    CarryAdoptedTypes(*listing, ddl_table);
  }
  PublishState(std::move(listing));
  if (forget_described) {
    ForgetDescribedSource(context);
  }
  clears_answered_.store(requested, std::memory_order_release);
  return true;
}

void FederationCatalog::CarryAdoptedTypes(const DiscoveredState& next,
                                          optional_ptr<const FederationDdlTable> ddl_table) const {
  const auto previous = State();
  for (const auto& schema : previous->schema_order) {
    const auto schema_name = schema.get().name.GetIdentifierName();
    const auto target = next.schemas.find(schema_name);
    if (target == next.schemas.end() || target->second.get() == &schema.get()) {
      continue;
    }
    const bool affected_schema =
        ddl_table && StringUtil::CIEquals(ddl_table->name.Schema().GetIdentifierName(), schema_name);
    case_insensitive_map_t<FederationCarriedTypes> carried;
    const auto keep = [&](const string& table_name, FederationCarriedTypes types) {
      const bool affected =
          affected_schema && StringUtil::CIEquals(ddl_table->name.Name().GetIdentifierName(), table_name);
      if (affected && ddl_table->stale &&
          !(ddl_table->may_reuse_types && ddl_table->probe && types.AgreesWithDeclared(ddl_table->declared))) {
        return;
      }
      if (affected && !ddl_table->altered_columns.empty()) {
        if (types.types.size() != types.declared.columns.size()) {
          return;
        }
        for (idx_t i = types.declared.columns.size(); i > 0; i--) {
          if (std::any_of(ddl_table->altered_columns.begin(), ddl_table->altered_columns.end(),
                          [&](const string& column) {
                            return StringUtil::CIEquals(types.declared.columns[i - 1].name, column);
                          })) {
            types.declared.columns.erase(types.declared.columns.begin() + i - 1);
            types.types.erase(types.types.begin() + i - 1);
          }
        }
      }
      carried[table_name] = std::move(types);
    };
    if (!schema.get().IsLoaded()) {
      for (const auto& kept : schema.get().CarriedTypes()) {
        keep(kept.first, kept.second);
      }
    } else {
      schema.get().Scan(CatalogType::TABLE_ENTRY, [&](CatalogEntry& entry) {
        auto* table = dynamic_cast<FederationTableCatalogEntry*>(&entry);
        const auto table_name = entry.name.GetIdentifierName();
        if (!table) {
          return;
        }
        if (auto types = table->Carry()) {
          keep(table_name, std::move(*types));
        }
      });
    }
    if (!schema.get().Vanished()) {
      target->second->CarryTypes(std::move(carried));
    }
  }
}

void FederationSchema::CarryTypes(case_insensitive_map_t<FederationCarriedTypes> carried) {
  carried_ = std::move(carried);
}

optional_ptr<const FederationCarriedTypes> FederationSchema::Carried(const string& table_name) const {
  const auto found = carried_.find(table_name);
  return found == carried_.end() ? nullptr : &found->second;
}

bool FederationCatalog::ClearPending() const {
  return clears_requested_.load(std::memory_order_acquire) != clears_answered_.load(std::memory_order_acquire);
}

void FederationCatalog::ClearCache() {
  FederationBumpSchemaCacheGeneration(endpoint_);
  clears_requested_.fetch_add(1, std::memory_order_acq_rel);
}

void FederationCatalog::ForgetDescribedSource(ClientContext& context) {
  {
    lock_guard<mutex> guard(declared_types_lock_);
    declared_types_state_.reset();
    declared_types_cache_.clear();
  }
  FederationBumpSchemaCacheGeneration(endpoint_);
  if (auto results = context.registered_state->Get<FederationArrowResults>(FederationArrowResults::StateKey())) {
    results->ClearSchemaCacheForEndpoint(endpoint_);
  }
}

void FederationCatalog::Initialize(bool load_builtin) { Initialize(nullptr, load_builtin); }

void FederationCatalog::Initialize(optional_ptr<ClientContext> context, bool load_builtin) {
  PublishState(source_->Discover(*this, context));
  const auto state = State();
  const auto databases = std::count_if(state->schemas.begin(), state->schemas.end(), [](const auto& schema) {
    return !schema.second->IsLoaded() || !schema.second->Tables().empty();
  });
  FEDERATION_LOG(context, FederationMessage(FederationOperation::ATTACH, "discovered %zu namespaces at %s"),
                 static_cast<size_t>(databases), endpoint_.c_str());
}

bool FederationCatalog::Supports(RemoteCapability capability) const {
  return capability == RemoteCapability::IS_REMOTE || capability == RemoteCapability::EXECUTE_QUERY_NODE ||
         capability == RemoteCapability::EXECUTE_STATEMENT;
}

string FederationCatalog::SourceKind() const { return source_->Kind(); }

DeclaredTypeMap FederationCatalog::RecoverableDeclaredTypes(ClientContext& context) const {
  if (!source_->RecoversDeclaredTypes()) {
    return DeclaredTypeMap();
  }
  const auto state = State();
  {
    lock_guard<mutex> guard(declared_types_lock_);
    if (declared_types_state_ == state) {
      return declared_types_cache_;
    }
  }
  DeclaredTypeMap seen;
  case_insensitive_set_t ambiguous;
  bool unresolved_any = false;

  for (const auto& schema : state->schemas) {
    if (!schema.second->IsLoaded()) {
      continue;
    }
    for (const auto& table : schema.second->Tables()) {
      for (const auto& column : table.second.columns) {
        LogicalType resolved = column.type;
        if (!FederationTryResolveDeclared(resolved, context)) {
          ambiguous.insert(column.name);
          unresolved_any = true;
          continue;
        }
        auto existing = seen.find(column.name);
        if (existing == seen.end()) {
          seen[column.name] = std::move(resolved);
        } else if (existing->second != resolved) {
          ambiguous.insert(column.name);
        }
      }
    }
  }

  DeclaredTypeMap recoverable;
  for (auto& entry : seen) {
    if (ambiguous.find(entry.first) != ambiguous.end()) {
      continue;
    }
    if (!IsRecoverableType(entry.second)) {
      continue;
    }
    recoverable[entry.first] = entry.second;
  }
  if (!unresolved_any) {
    lock_guard<mutex> guard(declared_types_lock_);
    declared_types_cache_ = recoverable;
    declared_types_state_ = state;
  }
  return recoverable;
}

void FederationCatalog::DeclareSource(SourceDeclarations declarations) {
  dialect_ = declarations.dialect;
  dialect_name_ = std::move(declarations.dialect_name);
}

string FederationCatalog::JsonEscape(const string& value) {
  string out;
  out.reserve(value.size() + 16);
  for (unsigned char c : value) {
    switch (c) {
      case '"':
        out += "\\\"";
        break;
      case '\\':
        out += "\\\\";
        break;
      case '\n':
        out += "\\n";
        break;
      case '\r':
        out += "\\r";
        break;
      case '\t':
        out += "\\t";
        break;
      case '\b':
        out += "\\b";
        break;
      case '\f':
        out += "\\f";
        break;
      default:
        if (c < 0x20) {
          char buf[7];
          snprintf(buf, sizeof(buf), "\\u%04x", c);
          out += buf;
        } else {
          out += static_cast<char>(c);
        }
        break;
    }
  }
  return out;
}

string FederationCatalog::OpenRemoteTransactionId(ClientContext& context) const {
  if (context.transaction.IsAutoCommit() || !context.transaction.HasActiveTransaction()) {
    return string();
  }
  auto transaction = Transaction::TryGet(context, db);
  if (!transaction) {
    return string();
  }
  return transaction->Cast<FederationTransaction>().RemoteId();
}

static bool DeclaredPlainText(const LogicalType& declared) {
  return declared.id() == LogicalTypeId::VARCHAR && declared.GetAlias().empty();
}

static bool MirrorMayHideTheType(const LogicalType& declared) {
  return DeclaredPlainText(declared) || (declared.IsNested() && IcebergMirrorSpellsAmbiguously(declared));
}

bool FederationDeclaresProvisionally(const FederationTableInfo& table, const FederationColumnInfo& column) {
  return table.iceberg && !table.engine_declared && !column.text_requested && MirrorMayHideTheType(column.type);
}

bool FederationDeclaresProvisionally(const FederationTableInfo& table) {
  for (const auto& column : table.columns) {
    if (FederationDeclaresProvisionally(table, column)) {
      return true;
    }
  }
  return false;
}

static bool GlueMirrorsAsAnotherType(const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::TIME:
    case LogicalTypeId::TIME_TZ:
    case LogicalTypeId::UUID:
    case LogicalTypeId::TIMESTAMP_TZ:
      return true;
    default:
      return false;
  }
}

case_insensitive_map_t<LogicalType> FederationResolvedDeclaredTypes(ClientContext& context, const ColumnList& columns) {
  case_insensitive_map_t<LogicalType> declared;
  for (const auto& column : columns.Logical()) {
    auto type = column.Type();
    if (FederationTryResolveDeclared(type, context)) {
      declared.emplace(column.Name().GetIdentifierName(), type);
    }
  }
  return declared;
}

bool FederationDeclaresGlueMirroredType(const case_insensitive_map_t<LogicalType>& declared) {
  for (const auto& entry : declared) {
    if (TypeVisitor::Contains(entry.second, GlueMirrorsAsAnotherType)) {
      return true;
    }
  }
  return false;
}

bool FederationCarriedTypes::AgreesWithDeclared(const case_insensitive_map_t<LogicalType>& columns) const {
  if (!confirmed || types.size() != declared.columns.size()) {
    return false;
  }
  for (const auto& entry : columns) {
    const auto found = std::find_if(declared.columns.begin(), declared.columns.end(),
                                    [&](const auto& column) { return StringUtil::CIEquals(column.name, entry.first); });
    if (found == declared.columns.end()) {
      return false;
    }
    const auto& type = types[found - declared.columns.begin()];
    if (type != entry.second) {
      return false;
    }
  }
  return true;
}

vector<FederationColumnInfo> FederationTableCatalogEntry::ColumnInfos() const {
  const auto& current = GetColumns();
  vector<FederationColumnInfo> infos;
  for (const auto& column : current.Logical()) {
    const auto& name = column.Name().GetIdentifierName();
    infos.push_back(FederationColumnInfo{name, column.Type(), engine_text_columns_.count(name) != 0});
  }
  return infos;
}

const char* FederationRelationKind(bool is_view) { return is_view ? "view" : "table"; }

void FederationDeclareFromEngine(FederationTableInfo& info, vector<FederationColumnInfo> columns) {
  if (!info.columns.empty() || columns.empty()) {
    return;
  }
  info.columns = std::move(columns);
  info.engine_declared = true;
}

bool ReadsAsText(const FederationColumnInfo& column, const LogicalType& resolved, bool whole_table) {
  if (column.text_requested) {
    return true;
  }
  return whole_table && AthenaDecisionsOf(resolved.id()).text_request != AthenaTextRequest::NEVER;
}

namespace {

struct ScanProjection {
  case_insensitive_map_t<LogicalType> declared;
  FederationTableRead read;
};

}

static bool DeclaredPlainTimestamp(const LogicalType& declared);

static FederationStreamResult* HoldTableRead(ClientContext& context, FedRemoteSource& source,
                                             const optional<FederationTableInfo>& table_info,
                                             ScanProjection& projection, const string& time_travel,
                                             TableCatalogEntry& entry, const ColumnList& current,
                                             bool stream_types_seen) {
  vector<string> names;
  vector<LogicalType> types;
  vector<FederationPlannedOrigin> origins;
  if (table_info) {
    const bool aligned = current.LogicalColumnCount() == table_info->columns.size();
    for (idx_t i = 0; i < table_info->columns.size(); i++) {
      const auto& column = table_info->columns[i];
      names.push_back(column.name);
      origins.push_back(FederationPlannedOrigin{&entry, i, column.name});
      const auto& type = aligned ? current.GetColumn(LogicalIndex(i)).Type() : column.type;
      const bool unplanned = column.text_requested ||
                             (!stream_types_seen &&
                              (FederationDeclaresProvisionally(*table_info, column) || DeclaredPlainTimestamp(type)));
      types.push_back(unplanned ? LogicalType(LogicalTypeId::INVALID) : type);
    }
  }
  const string sql = FederationSelectHead(projection.read, names, true);
  auto result = source.MakeStreamResult(context, sql, FederationCatalog::STREAM_QUEUE_MAX_BYTES, string());
  result->MarkOpenedByTableScan();
  result->SetDeclaredTypes(std::move(projection.declared));
  if (time_travel.empty() && table_info) {
    result->TrySetDeclaredSchema(names, types, std::move(origins));
  }
  auto* held = context.registered_state->GetOrCreate<FederationArrowResults>(FederationArrowResults::StateKey())
                   ->AddStream(std::move(result));
  if (table_info && table_info->row_count.IsValid()) {
    SetFederationScanRowEstimate(held->Handle(), table_info->row_count.GetIndex());
  }
  return held;
}

static ScanProjection BuildProjection(const FederationTableInfo& table_info, ClientContext& context) {
  ScanProjection projection;
  for (const auto& column : table_info.columns) {
    LogicalType resolved = column.type;
    const bool resolvable = FederationTryResolveDeclared(resolved, context);
    if (ReadsAsText(column, resolvable ? resolved : LogicalType(LogicalTypeId::INVALID), true)) {
      projection.read.text_columns.insert(column.name);
    }
    if (resolvable && !FederationDeclaresProvisionally(table_info, column)) {
      projection.declared[column.name] = std::move(resolved);
    }
  }
  return projection;
}

TableFunction FederationCatalog::TableScanFunction(ClientContext& context, const string& schema_name,
                                                   const string& table_name, TableCatalogEntry& entry,
                                                   const ColumnList& planned_columns,
                                                   unique_ptr<FunctionData>& bind_data, const string& time_travel,
                                                   const optional<FederationTableInfo>& table_info,
                                                   bool stream_types_seen) {
  auto projection = table_info ? BuildProjection(*table_info, context) : ScanProjection();
  projection.read.from = RemoteTableReference(schema_name, table_name) + time_travel;
  auto* held =
      HoldTableRead(context, *source_, table_info, projection, time_travel, entry, planned_columns, stream_types_seen);

  auto data = make_uniq<FederationTableScanFunctionData>(&FederationStreamResult::Produce,
                                                         &FederationStreamResult::GetSchema, held->Handle(), entry);
  FederationStreamResult::GetSchema(reinterpret_cast<ArrowArrayStream*>(held->Handle()),
                                    data->schema_root.arrow_schema);
  ArrowTableFunction::PopulateArrowTableSchema(context, data->arrow_table, data->schema_root.arrow_schema);
  data->all_types = data->arrow_table.GetTypes();
  if (data->all_types.empty()) {
    throw FederationError<IOException>(FederationOperation::SCAN, "table '%s' at endpoint '%s' returned no columns",
                                       table_name, endpoint_);
  }
  auto* narrowing = FederationArrowScanNarrowingOf(*data);
  const bool narrows = narrowing && table_info && held->DefersDataQuery();
  if (narrows) {
    held->SetTableRead(std::move(projection.read));
    narrowing->narrows = true;
  }
  data->projection_pushdown_enabled = narrows;
  bind_data = std::move(data);

  auto& function_entry = Catalog::GetEntry<TableFunctionCatalogEntry>(
      context, QualifiedName(SYSTEM_CATALOG, DEFAULT_SCHEMA, Identifier(FedNames().arrow_scan)));
  auto function = TableFunction(*function_entry.functions.GetFunctionByOffset(0));
  FederationSetTableScanHook(function);
  function.projection_pushdown = narrows;
  function.filter_pushdown = false;
  function.filter_prune = false;
  if (narrows && FederationBoolSetting(context, FederationSettingName::ENABLE_FILTER_PUSHDOWN, true)) {
    function.pushdown_complex_filter = FederationScanPushdownFilters;
  }
  return function;
}

optional_ptr<FederationSchema> FederationCatalog::ListedSchema(const DiscoveredState& state,
                                                               const string& schema_name) {
  auto schema = state.schemas.find(schema_name);
  if (schema == state.schemas.end() || schema->second->Vanished()) {
    return nullptr;
  }
  return schema->second.get();
}

static const FederationTableInfo* FindDeclaredTable(const FederationCatalog::DiscoveredState& state,
                                                    const string& schema_name, const string& table_name) {
  auto schema = state.schemas.find(schema_name);
  if (schema == state.schemas.end() || !schema->second->IsLoaded()) {
    return nullptr;
  }
  const auto& tables = schema->second->Tables();
  auto found = tables.find(table_name);
  return found == tables.end() ? nullptr : &found->second;
}

optional<FederationTableInfo> FederationCatalog::FindTableInfo(const string& schema_name,
                                                               const string& table_name) const {
  const auto state = State();
  const auto* table = FindDeclaredTable(*state, schema_name, table_name);
  if (!table) {
    return nullopt;
  }
  auto info = *table;
  const auto schema = state->schemas.find(schema_name);
  if (info.columns.empty() && schema != state->schemas.end()) {
    schema->second->DeclareFromEngine(info);
  }
  return info;
}

static string SchemaOrDefault(const QualifiedName& name) {
  const auto& schema = name.Schema();
  return schema.empty() ? string(DEFAULT_SCHEMA) : schema.GetIdentifierName();
}

optional<FederationTableInfo> FederationCatalog::FindTableInfo(const QualifiedName& name) const {
  return FindTableInfo(SchemaOrDefault(name), name.Name().GetIdentifierName());
}

optional_ptr<FederationTableCatalogEntry> FederationCatalog::FindDeclaredEntry(ClientContext& context,
                                                                               const FederationTableInfo& info) {
  optional_ptr<Transaction> transaction;
  if (context.transaction.HasActiveTransaction()) {
    transaction = &Transaction::Get(context, GetAttached());
  }
  const auto state = PinState(transaction, &context);
  auto schema = state->schemas.find(info.declared_namespace);
  if (schema == state->schemas.end() || !schema->second->IsLoaded()) {
    return nullptr;
  }
  return info.is_view ? schema->second->FindViewBacking(info.name) : schema->second->FindTable(info.name);
}

optional_idx FederationCatalog::DeclaredRowCount(const string& schema_name, const string& table_name) const {
  const auto state = State();
  const auto* table = FindDeclaredTable(*state, schema_name, table_name);
  return table ? table->row_count : optional_idx();
}

optional_idx FederationCatalog::DeclaredRowCount(const QualifiedName& name) const {
  return DeclaredRowCount(SchemaOrDefault(name), name.Name().GetIdentifierName());
}

case_insensitive_set_t FederationCatalog::TextFormColumns() const { return State()->text_form_columns; }

optional<FederationSchemaOrigin> FederationCatalog::SchemaOrigin(const string& schema_name) const {
  const auto state = State();
  auto found = state->schema_origins.find(schema_name);
  if (found == state->schema_origins.end()) {
    return nullopt;
  }
  return found->second;
}

namespace {

optional<string> CompoundSchemaDatabase(const string& schema_name, const string& remote_catalog) {
  if (schema_name.size() <= remote_catalog.size() + 1 || schema_name[remote_catalog.size()] != '.' ||
      !StringUtil::CIEquals(schema_name.c_str(), remote_catalog.size(), remote_catalog.c_str(),
                            remote_catalog.size())) {
    return nullopt;
  }
  return schema_name.substr(remote_catalog.size() + 1);
}

}

optional<FederationSchemaOrigin> FederationCatalog::InferredSchemaOrigin(const string& schema_name,
                                                                         bool refuse_dotted_database) const {
  const auto state = State();
  if (auto found = state->schema_origins.find(schema_name); found != state->schema_origins.end()) {
    return found->second;
  }
  if (state->schemas.find(schema_name) != state->schemas.end()) {
    return nullopt;
  }
  for (const auto& remote_catalog : state->remote_catalogs) {
    auto database = CompoundSchemaDatabase(schema_name, remote_catalog);
    if (!database) {
      continue;
    }
    if (database->find('.') != string::npos) {
      if (!refuse_dotted_database) {
        return nullopt;
      }
      throw FederationError<InvalidInputException>(
          FederationOperation::ATTACH,
          "schema name '%s' would be database '%s' of data catalog '%s', and a database name with a dot "
          "cannot be split back into catalog and database. Use a database name with no dot.",
          schema_name, *database, remote_catalog);
    }
    return FederationSchemaOrigin{remote_catalog, std::move(*database)};
  }
  return nullopt;
}

string FederationCatalog::CompoundSchemaName(const string& remote_catalog, const string& database) {
  return remote_catalog + "." + database;
}

bool FederationCatalog::HasNonDefaultCatalogSchemas() const { return !State()->remote_catalogs.empty(); }

FederationSchemaOrigin FederationCatalog::RemoteSchemaName(const string& schema_name) const {
  const auto origin = SchemaOrigin(schema_name);
  if (origin) {
    return *origin;
  }
  return FederationSchemaOrigin{source_->PlainSchemaCatalog(), schema_name};
}

string FederationCatalog::RemoteTableReference(const string& schema_name, const string& table_name) const {
  const auto remote = RemoteSchemaName(schema_name);
  const auto database = SQLIdentifier::ToString(remote.remote_database);
  const auto qualifier =
      remote.remote_catalog.empty() ? database : SQLIdentifier::ToString(remote.remote_catalog) + "." + database;
  return qualifier + "." + SQLIdentifier::ToString(table_name);
}

optional<FederationTableInfo> FederationTableCatalogEntry::DeclaredInfo() const {
  auto info = declared_;
  if (info && info->columns.empty()) {
    FederationDeclareFromEngine(*info, ColumnInfos());
  }
  return info;
}

bool FederationTableCatalogEntry::MarkedIceberg() const {
  const auto info = DeclaredInfo();
  return info && info->iceberg;
}

bool FederationTableCatalogEntry::SupportsSnapshots() const {
  if (!source_relation_.empty()) {
    return false;
  }
  const auto info = DeclaredInfo();
  return !(info && info->is_view);
}

FederationTableCatalogEntry& FederationTableCatalogEntry::SnapshotEntry(const string& time_travel) {
  lock_guard<mutex> guard(resolve_lock_);
  auto existing = snapshot_entries_.find(time_travel);
  if (existing != snapshot_entries_.end()) {
    return *existing->second;
  }
  CreateTableInfo info;
  info.SetQualifiedName(QualifiedName(ParentCatalog().GetName(), ParentSchema().name, name));
  info.columns = columns.Copy();
  info.temporary = false;
  info.internal = internal;
  auto entry =
      make_uniq<FederationTableCatalogEntry>(ParentCatalog(), ParentSchema(), info, source_relation_, declared_);
  auto& registered = *entry;
  snapshot_entries_[time_travel] = std::move(entry);
  return registered;
}

TableStorageInfo FederationTableCatalogEntry::GetStorageInfo(ClientContext&) {
  TableStorageInfo result;
  const auto table_info = DeclaredInfo();
  if (table_info && table_info->row_count.IsValid()) {
    result.cardinality = table_info->row_count.GetIndex();
  }
  for (auto& constraint : constraints) {
    if (constraint->type != ConstraintType::UNIQUE) {
      continue;
    }
    auto& unique = constraint->Cast<UniqueConstraint>();
    IndexInfo index_info;
    index_info.is_unique = true;
    index_info.is_primary = unique.IsPrimaryKey();
    index_info.is_foreign = false;
    if (unique.HasIndex()) {
      index_info.column_set.insert(columns.LogicalToPhysical(unique.GetIndex()).index);
    } else {
      for (auto& logical : unique.GetLogicalIndexes(columns)) {
        index_info.column_set.insert(columns.LogicalToPhysical(logical).index);
      }
    }
    result.index_info.push_back(std::move(index_info));
  }
  return result;
}

static bool WriterSpells(ClientContext& context, const ArrowSchema& field, const LogicalType& arrived) {
  const auto spelled = AthenaTypeDetailsOf(field);
  if (spelled.empty()) {
    return true;
  }
  LogicalType bound;
  string why;
  return TryBindSpelling(context, spelled, bound, why) && bound == arrived;
}

static bool DeclaredPlainTimestamp(const LogicalType& declared) {
  return declared.id() == LogicalTypeId::TIMESTAMP && declared.GetAlias().empty();
}

bool FederationEngineDeclaresZoned(const LogicalType& declared, const LogicalType& arrived) {
  return DeclaredPlainTimestamp(declared) && arrived.id() == LogicalTypeId::TIMESTAMP_TZ;
}

static bool EngineRedeclares(const LogicalType& declared, const LogicalType& arrived, bool provisional) {
  return FederationEngineDeclaresZoned(declared, arrived) || (provisional && arrived != declared);
}

static bool Provisional(const optional<FederationTableInfo>& info, idx_t index) {
  return info && index < info->columns.size() && FederationDeclaresProvisionally(*info, info->columns[index]);
}

static void VerifyArrivedName(const string& relation, idx_t index, const ColumnDefinition& declared_column,
                              const string& arrived) {
  if (StringUtil::CIEquals(declared_column.Name().GetIdentifierName(), arrived)) {
    return;
  }
  throw FederationError<InvalidInputException>(
      FederationOperation::SCAN,
      "cannot read table '%s' by column position: column %llu is declared '%s' but Athena returned '%s'", relation,
      static_cast<unsigned long long>(index), declared_column.Name().GetIdentifierName(), arrived);
}

static void VerifyArrivedType(ClientContext& context, const string& relation, idx_t index,
                              const ColumnDefinition& declared_column, const LogicalType& arrived,
                              const ArrowSchema& field, optional_ptr<vector<idx_t>> redeclared, bool provisional,
                              vector<idx_t>& widened) {
  const auto& declared = declared_column.Type();
  if (declared == arrived) {
    return;
  }
  if (redeclared && EngineRedeclares(declared, arrived, provisional) && WriterSpells(context, field, arrived)) {
    redeclared->push_back(index);
    return;
  }
  if (FederationIntegerTypeDiffers(declared, arrived)) {
    widened.push_back(index);
    return;
  }
  throw FederationError<InvalidInputException>(
      FederationOperation::SCAN,
      "cannot read table '%s' without pushdown: column '%s' is declared %s but arrives as %s over Arrow "
      "IPC. Write the query so the catalog pushes it down to Athena.",
      relation, declared_column.Name().GetIdentifierName(), declared.ToString(), arrived.ToString());
}

static bool SameTypes(const ColumnList& a, const ColumnList& b) {
  if (a.LogicalColumnCount() != b.LogicalColumnCount()) {
    return false;
  }
  for (idx_t i = 0; i < a.LogicalColumnCount(); i++) {
    if (a.GetColumn(LogicalIndex(i)).Type() != b.GetColumn(LogicalIndex(i)).Type()) {
      return false;
    }
  }
  return true;
}

void FederationTableCatalogEntry::AdoptEngineTypes(ClientContext& context, const string& relation,
                                                   const vector<idx_t>& redeclared, const vector<idx_t>& widened,
                                                   const vector<LogicalType>& arrived) {
  engine_types_adopted_ = engine_types_adopted_ || !redeclared.empty();
  const auto& current = GetColumns();
  vector<idx_t> changing;
  for (const auto* adopting : {&redeclared, &widened}) {
    for (const auto index : *adopting) {
      if (current.GetColumn(LogicalIndex(index)).Type() != arrived[index] &&
          std::find(changing.begin(), changing.end(), index) == changing.end()) {
        changing.push_back(index);
      }
    }
  }
  if (changing.empty()) {
    return;
  }
  auto adopted = make_uniq<ColumnList>(current.Copy());
  for (const auto index : changing) {
    auto& column = adopted->GetColumnMutable(LogicalIndex(index));
    FEDERATION_LOG(
        context,
        FederationMessage(
            FederationOperation::SCAN,
            "column %s of %s is %s in the catalog entry and %s at the engine, so the entry takes the engine's type"),
        column.Name().GetIdentifierName().c_str(), relation.c_str(), column.Type().ToString().c_str(),
        arrived[index].ToString().c_str());
    column.SetType(arrived[index]);
  }
  const ColumnList* generation = SameTypes(columns, *adopted) ? &columns : nullptr;
  for (const auto& kept : engine_columns_) {
    if (!generation && SameTypes(*kept, *adopted)) {
      generation = kept.get();
    }
  }
  if (!generation) {
    generation = adopted.get();
    engine_columns_.push_back(std::move(adopted));
  }
  current_columns_.store(generation, std::memory_order_release);
}

static bool DeclaresTheSame(const FederationTableInfo& before, const FederationTableInfo& after) {
  if (before.is_view != after.is_view || before.iceberg != after.iceberg ||
      before.columns.size() != after.columns.size()) {
    return false;
  }
  for (idx_t i = 0; i < after.columns.size(); i++) {
    if (!StringUtil::CIEquals(before.columns[i].name, after.columns[i].name) ||
        before.columns[i].type != after.columns[i].type ||
        before.columns[i].text_requested != after.columns[i].text_requested) {
      return false;
    }
  }
  return true;
}

bool FederationTableCatalogEntry::DeclaresAs(const FederationTableCatalogEntry& other) const {
  return declared_ && other.declared_ && !declared_->is_view && !declared_->columns.empty() &&
         DeclaresTheSame(*other.declared_, *declared_);
}

bool FederationTableCatalogEntry::CopyEngineTypesFrom(FederationTableCatalogEntry& previous) {
  lock_guard<mutex> theirs(previous.resolve_lock_);
  lock_guard<mutex> mine(resolve_lock_);
  const auto* adopted = previous.current_columns_.load(std::memory_order_acquire);
  const bool retyped = adopted != &previous.columns && adopted != &previous.discovered_columns_;
  if (retyped) {
    engine_columns_.push_back(make_uniq<ColumnList>(adopted->Copy()));
    current_columns_.store(engine_columns_.back().get(), std::memory_order_release);
  }
  engine_types_discovered_ = previous.engine_types_discovered_;
  engine_types_adopted_ = previous.engine_types_adopted_;
  stream_types_seen_.store(previous.StreamTypesSeen(), std::memory_order_release);
  typing_read_failed_.store(previous.TypingReadFailed(), std::memory_order_release);
  return retyped || engine_types_discovered_ || engine_types_adopted_ || StreamTypesSeen() || TypingReadFailed();
}

void FederationTableCatalogEntry::AdoptArrivedTypes(ClientContext& context, const vector<idx_t>& widened,
                                                    const vector<LogicalType>& arrived) {
  lock_guard<mutex> guard(resolve_lock_);
  AdoptEngineTypes(context, SourceRelation(), {}, widened, arrived);
}

void FederationTableCatalogEntry::AdoptEngineColumns(ClientContext& context, const vector<string>& names,
                                                     const vector<LogicalType>& types,
                                                     case_insensitive_set_t text_columns) {
  lock_guard<mutex> guard(resolve_lock_);
  if (!Undeclared()) {
    return;
  }
  vector<ColumnDefinition> declared;
  vector<string> spelled;
  for (idx_t i = 0; i < names.size(); i++) {
    declared.emplace_back(Identifier(names[i]), types[i]);
    spelled.push_back(names[i] + " " + types[i].ToString());
  }
  discovered_columns_ = ColumnList(std::move(declared));
  engine_text_columns_ = std::move(text_columns);
  current_columns_.store(&discovered_columns_, std::memory_order_release);
  FEDERATION_LOG(context,
                 FederationMessage(FederationOperation::SCAN,
                                   "%s %s was listed without columns, so it takes the columns the engine declares: %s"),
                 Kind(), SourceRelation(), StringUtil::Join(spelled, ", "));
}

const char* FederationTableCatalogEntry::Kind() const {
  return FederationRelationKind(declared_ && declared_->is_view);
}

void FederationTableCatalogEntry::ThrowUndeclared(ClientContext& context, const string& why) {
  const auto reason = StringUtil::Format(
      "%s \"%s\" in schema \"%s\" cannot be read: Athena listed no columns for it, and they could not be "
      "declared from the engine: %s. The next statement that names it tries again.",
      Kind(), SourceRelation(), ParentSchema().name.GetIdentifierName(), FederationWithoutTrailingPeriod(why));
  FEDERATION_LOG(context, "%s", FederationMessage(FederationOperation::SCAN, reason));
  throw FederationError<CatalogException>(FederationOperation::SCAN, reason);
}

std::unique_lock<std::timed_mutex> FederationTableCatalogEntry::LockDiscovery(ClientContext& context) {
  return FederationLockInterruptibly(discovery_lock_, context);
}

void FederationTableCatalogEntry::DeclareColumnsFromEngine(ClientContext& context) {
  unique_ptr<FunctionData> bind_data;
  ScanDeclaringEngineColumns(context, bind_data, nullptr, DeclaredInfo());
}

void FederationTableCatalogEntry::TypeColumnsFromEngine(ClientContext& context) {
  if (!MarkedIceberg() || !AwaitsEngineTypes(DeclaredInfo())) {
    return;
  }
  unique_ptr<FunctionData> bind_data;
  try {
    GetScanFunction(context, bind_data);
  } catch (NotImplementedException&) {
    if (AwaitsEngineTypes(DeclaredInfo())) {
      throw;
    }
  }
}

bool FederationTableCatalogEntry::HasEngineTypes() {
  lock_guard<mutex> guard(resolve_lock_);
  return engine_types_discovered_ || engine_types_adopted_;
}

optional<FederationCarriedTypes> FederationTableCatalogEntry::Carry() {
  lock_guard<mutex> guard(resolve_lock_);
  auto declared = DeclaredInfo();
  if (!declared) {
    return optional<FederationCarriedTypes>();
  }
  FederationCarriedTypes carried{std::move(*declared), {}, StreamTypesSeen()};
  bool differs = false;
  for (const auto& column : GetColumns().Logical()) {
    const auto i = column.Logical().index;
    differs = differs || (i < carried.declared.columns.size() && column.Type() != carried.declared.columns[i].type);
    carried.types.push_back(column.Type());
  }
  carried.confirmed = engine_types_discovered_ || engine_types_adopted_;
  if (!differs && !carried.confirmed) {
    return optional<FederationCarriedTypes>();
  }
  return carried;
}

namespace {

struct CarriedMatch {
  vector<idx_t> changing;
  vector<LogicalType> arrived;
  idx_t matched = 0;
  bool unmatched_awaits = false;
};

CarriedMatch MatchCarried(const FederationTableInfo& declared, const ColumnList& mine,
                          const FederationCarriedTypes& carried) {
  CarriedMatch match;
  for (idx_t i = 0; i < mine.LogicalColumnCount(); i++) {
    const auto& glue = declared.columns[i];
    auto type = mine.GetColumn(LogicalIndex(i)).Type();
    bool found = false;
    for (idx_t j = 0; j < carried.declared.columns.size() && !found; j++) {
      const auto& theirs = carried.declared.columns[j];
      found = StringUtil::CIEquals(glue.name, theirs.name) && glue.type == theirs.type &&
              glue.text_requested == theirs.text_requested;
      if (found) {
        type = carried.types[j];
        match.matched++;
      }
    }
    match.unmatched_awaits =
        match.unmatched_awaits ||
        (!found && (FederationDeclaresProvisionally(declared, glue) || DeclaredPlainTimestamp(glue.type)));
    if (mine.GetColumn(LogicalIndex(i)).Type() != type) {
      match.changing.push_back(i);
    }
    match.arrived.push_back(std::move(type));
  }
  return match;
}

}

void FederationTableCatalogEntry::AdoptCarried(ClientContext& context, const FederationCarriedTypes& carried) {
  const auto declared = DeclaredInfo();
  const auto& mine = GetColumns();
  if (!declared || declared->iceberg != carried.declared.iceberg ||
      mine.LogicalColumnCount() != declared->columns.size() ||
      carried.types.size() != carried.declared.columns.size()) {
    return;
  }
  const auto match = MatchCarried(*declared, mine, carried);
  if (match.matched == 0) {
    return;
  }
  lock_guard<mutex> guard(resolve_lock_);
  if (engine_types_discovered_ || engine_types_adopted_) {
    return;
  }
  AdoptEngineTypes(context, SourceRelation(), {}, match.changing, match.arrived);
  engine_types_discovered_ = carried.confirmed && !match.unmatched_awaits;
  if (engine_types_discovered_ && carried.stream_types_seen) {
    stream_types_seen_.store(true, std::memory_order_release);
  }
}

optional<TableFunction> FederationTableCatalogEntry::ScanDeclaringEngineColumns(
    ClientContext& context, unique_ptr<FunctionData>& bind_data, optional_ptr<const BoundAtClause> at_clause,
    const optional<FederationTableInfo>& info) {
  auto declaring = LockDiscovery(context);
  if (!Undeclared()) {
    return optional<TableFunction>();
  }
  const string relation = SourceRelation();
  const string schema_name = ParentSchema().name.GetIdentifierName();
  auto& federation = ParentCatalog().Cast<FederationCatalog>();
  try {
    if (federation.Source().ProvidesTableScan(context)) {
      return federation.Source().ProvideTableScan(context, schema_name, relation, *this, bind_data, at_clause);
    }
    auto function = federation.TableScanFunction(context, schema_name, relation, *this, GetColumns(), bind_data,
                                                 FederationTimeTravelClause(at_clause), info);
    auto& arrow_data = bind_data->Cast<ArrowScanFunctionData>();
    AdoptEngineColumns(context, arrow_data.arrow_table.GetNames(), arrow_data.all_types);
    return function;
  } catch (std::exception& ex) {
    if (FederationErrorData(ex).Type() == ExceptionType::NOT_IMPLEMENTED) {
      FederationTypingBind::MarkDeclarationRefused(context);
      throw;
    }
    if (!FederationAthenaQueryFailed(context, ex) || !Undeclared()) {
      throw;
    }
    FederationTypingBind::MarkDeclarationRefused(context);
    ThrowUndeclared(context, FederationNestedMessage(ex));
  }
}

static bool AnyDeclaredPlainTimestamp(const ColumnList& columns) {
  for (const auto& column : columns.Logical()) {
    if (DeclaredPlainTimestamp(column.Type())) {
      return true;
    }
  }
  return false;
}

bool FederationTableCatalogEntry::AwaitsEngineTypes(const optional<FederationTableInfo>& info) {
  lock_guard<mutex> guard(resolve_lock_);
  if (engine_types_discovered_ || engine_types_adopted_) {
    return false;
  }
  return AnyDeclaredPlainTimestamp(columns) || (info && FederationDeclaresProvisionally(*info));
}

bool FederationTableCatalogEntry::AwaitsNestedEngineTypes() {
  const auto info = DeclaredInfo();
  lock_guard<mutex> guard(resolve_lock_);
  if (engine_types_discovered_ || engine_types_adopted_ || !info) {
    return false;
  }
  return std::any_of(info->columns.begin(), info->columns.end(), [&](const FederationColumnInfo& column) {
    return column.type.IsNested() && FederationDeclaresProvisionally(*info, column);
  });
}

void FederationTableCatalogEntry::AdoptDiscoveredEngineTypes(
    ClientContext& context, const std::function<case_insensitive_map_t<LogicalType>()>& discover) {
  auto discovering = LockDiscovery(context);
  const auto info = DeclaredInfo();
  if (!AwaitsEngineTypes(info)) {
    return;
  }
  const auto discovered = discover();
  lock_guard<mutex> guard(resolve_lock_);
  const auto& declared_columns = GetColumns();
  if (engine_types_discovered_ || engine_types_adopted_) {
    return;
  }
  vector<idx_t> redeclared;
  vector<idx_t> widened;
  vector<LogicalType> arrived;
  for (const auto& column : declared_columns.Logical()) {
    const auto found = discovered.find(column.Name().GetIdentifierName());
    arrived.push_back(found == discovered.end() ? column.Type() : found->second);
    if (EngineRedeclares(column.Type(), arrived.back(), Provisional(info, column.Logical().index))) {
      redeclared.push_back(column.Logical().index);
    } else if (FederationIntegerTypeDiffers(column.Type(), arrived.back())) {
      widened.push_back(column.Logical().index);
    }
  }
  AdoptEngineTypes(context, SourceRelation(), redeclared, widened, arrived);
  engine_types_discovered_ = true;
}

TableFunction FederationTableCatalogEntry::GetScanFunction(ClientContext& context,
                                                           unique_ptr<FunctionData>& bind_data) {
  return GetScanFunction(context, bind_data, EntryLookupInfo(CatalogType::TABLE_ENTRY, QualifiedName(name)));
}

TableFunction FederationTableCatalogEntry::GetScanFunction(ClientContext& context, unique_ptr<FunctionData>& bind_data,
                                                           const EntryLookupInfo& lookup_info) {
  const string relation = SourceRelation();
  auto& federation = ParentCatalog().Cast<FederationCatalog>();
  auto info = DeclaredInfo();
  const optional_ptr<const BoundAtClause> at_clause = lookup_info.GetAtClause().get();
  if (at_clause) {
    if (!source_relation_.empty() || (info && info->is_view)) {
      throw FederationError<BinderException>(
          FederationOperation::QUERY,
          "%s is a view and has no snapshots to read at a version or a time. Name the Iceberg table the "
          "view reads instead.",
          relation);
    }
  }
  if (Undeclared()) {
    auto declaring = ScanDeclaringEngineColumns(context, bind_data, at_clause, info);
    if (declaring) {
      return *declaring;
    }
    info = DeclaredInfo();
  }
  if (federation.Source().ProvidesTableScan(context)) {
    return federation.Source().ProvideTableScan(context, ParentSchema().name.GetIdentifierName(), relation, *this,
                                                bind_data, at_clause);
  }
  const string time_travel = FederationTimeTravelClause(at_clause);
  auto discovering = LockDiscovery(context);
  const bool typing = FederationTypingBind::Active(context);
  if (typing && TypingReadFailed()) {
    throw BinderException(
        "the schema read of %s failed earlier in this process; CALL athena_clear_cache() to read it again", relation);
  }
  const bool seen = StreamTypesSeen();
  const auto& declared_columns = GetColumns();
  TableFunction function;
  try {
    function = federation.TableScanFunction(context, ParentSchema().name.GetIdentifierName(), relation, *this,
                                            declared_columns, bind_data, time_travel, info, seen);
  } catch (FederationExecutionEnded&) {
    if (typing) {
      typing_read_failed_.store(true, std::memory_order_release);
    }
    throw;
  }
  const string read = relation + time_travel;

  auto& arrow_data = bind_data->Cast<ArrowScanFunctionData>();
  const auto& wire_types = arrow_data.all_types;
  const auto& wire_names = arrow_data.arrow_table.GetNames();
  lock_guard<mutex> guard(resolve_lock_);
  const auto declared_count = declared_columns.LogicalColumnCount();

  if (wire_types.size() != declared_count) {
    throw FederationError<InvalidInputException>(
        FederationOperation::SCAN,
        "cannot read table '%s' by column position: it is declared with %llu columns but Athena returned "
        "%llu",
        read, static_cast<unsigned long long>(declared_count), static_cast<unsigned long long>(wire_types.size()));
  }
  vector<idx_t> redeclared;
  vector<idx_t> widened;
  const bool adoptable = !engine_types_adopted_;
  for (idx_t i = 0; i < declared_count; i++) {
    const auto& declared_column = declared_columns.GetColumn(LogicalIndex(i));
    if (i < wire_names.size()) {
      VerifyArrivedName(read, i, declared_column, wire_names[i]);
    }
    VerifyArrivedType(context, read, i, declared_column, wire_types[i],
                      *arrow_data.schema_root.arrow_schema.children[i], adoptable ? &redeclared : nullptr,
                      Provisional(info, i), widened);
  }
  AdoptEngineTypes(context, read, redeclared, widened, wire_types);
  if (!FederationStreamResultOf(FederationArrowScanHandle(arrow_data)).HasDeclaredSchema()) {
    stream_types_seen_.store(true, std::memory_order_release);
    typing_read_failed_.store(false, std::memory_order_release);
  }
  return function;
}

void FederationCatalog::ScanSchemas(ClientContext& context, std::function<void(SchemaCatalogEntry&)> callback) {
  optional_ptr<Transaction> transaction;
  if (context.transaction.HasActiveTransaction()) {
    transaction = &Transaction::Get(context, GetAttached());
  }
  const auto state = PinState(transaction, &context);
  for (auto& schema : state->schema_order) {
    if (!schema.get().Vanished()) {
      callback(schema.get());
    }
  }
}

string FederationCatalog::GetCatalogType() { return source_->CatalogTypeName(); }

bool FederationCatalog::HasConflictingAttachOptions(const string&, const AttachOptions&) { return true; }

optional_ptr<CatalogEntry> FederationCatalog::CreateSchema(CatalogTransaction, CreateSchemaInfo&) {
  RefuseUnshippableWrite("CREATE SCHEMA", GetName().GetIdentifierName());
}

void FederationCatalog::DropSchema(ClientContext&, DropInfo&) {
  RefuseUnshippableWrite("DROP SCHEMA", GetName().GetIdentifierName());
}

DatabaseSize FederationCatalog::GetDatabaseSize(ClientContext&) { return DatabaseSize{}; }

static bool PlaceholderSchema(const FederationCatalog::DiscoveredState& state, const string& schema_name) {
  const auto schema = state.schemas.find(schema_name);
  return schema == state.schemas.end() || (!schema->second->Lazy() && schema->second->Tables().empty());
}

optional_ptr<SchemaCatalogEntry> FederationCatalog::LookupSchema(CatalogTransaction transaction,
                                                                 const EntryLookupInfo& schema_lookup,
                                                                 OnEntryNotFound if_not_found) {
  auto& qualified_path = schema_lookup.GetQualifiedName().Path();
  vector<Identifier> schema_path;
  for (idx_t i = 0; i < qualified_path.size(); i++) {
    if (i == 0 && qualified_path.size() > 1) {
      continue;
    }
    if (qualified_path[i].empty()) {
      continue;
    }
    schema_path.push_back(qualified_path[i]);
  }
  auto state = PinState(transaction.transaction, transaction.context);
  if (schema_path.size() == 1) {
    const auto& schema_name = schema_path[0].GetIdentifierName();
    auto entry = ListedSchema(*state, schema_name);
    if (schema_path[0] == DEFAULT_SCHEMA && PlaceholderSchema(*state, schema_name)) {
      if (const auto selected = SelectedDefaultSchema(transaction.context)) {
        if (auto mapped = ListedSchema(*state, selected->GetIdentifierName())) {
          entry = mapped;
        }
      }
    }
    if (!entry && !DefaultSchemaGenerator::IsDefaultSchema(schema_path[0]) &&
        RelistForSchema(transaction, schema_name)) {
      state = PinState(transaction.transaction, transaction.context);
      entry = ListedSchema(*state, schema_name);
    }
    if (entry) {
      return entry.get();
    }
  }
  if (if_not_found == OnEntryNotFound::THROW_EXCEPTION) {
    throw FederationError<CatalogException>(FederationOperation::NONE, "endpoint '%s' has no namespace %s", endpoint_,
                                            schema_lookup.GetEntryName());
  }
  return nullptr;
}

bool FederationCatalog::RelistForSchema(CatalogTransaction transaction, const string& schema_name) {
  auto federation_transaction = dynamic_cast<FederationTransaction*>(transaction.transaction.get());
  if (!transaction.context || !federation_transaction) {
    return false;
  }
  auto& context = *transaction.context;
  try {
    auto waiting = LockRediscovery(context);
    if (ListedSchema(*State(), schema_name)) {
      return true;
    }
    auto relisted = federation_transaction->ListingForQuery(listing_generation_);
    if (!relisted) {
      if (!federation_transaction->FirstRelistFor(schema_name)) {
        return false;
      }
      FEDERATION_LOG(context,
                     FederationMessage(
                         FederationOperation::NONE,
                         "namespace %s is not in the listing this catalog holds for %s, so the listing is read again"),
                     schema_name, endpoint_);
      relisted = source_->Relist(*this, context);
    }
    auto listed = relisted->schemas.find(schema_name);
    if (listed == relisted->schemas.end()) {
      return false;
    }
    AdmitSchema(*relisted, listed->first);
    federation_transaction->MarkListingRead(std::move(relisted), listing_generation_);
    return true;
  } catch (std::exception& ex) {
    FederationRethrowFatal(ex);
    FEDERATION_LOG(context,
                   FederationMessage(FederationOperation::NONE,
                                     "could not read the listing of %s again, so namespace %s stays unknown: %s"),
                   endpoint_, schema_name, FederationNestedMessage(ex));
    return false;
  }
}

static void ReplaceInSchemaOrder(FederationCatalog::DiscoveredState& state, const FederationSchema& retired,
                                 FederationSchema& current) {
  for (auto& ordered : state.schema_order) {
    if (&ordered.get() == &retired) {
      ordered = current;
    }
  }
}

void FederationCatalog::AdmitSchema(const DiscoveredState& relisted, const string& schema_name) {
  lock_guard<mutex> guard(state_lock_);
  const auto held = state_->schemas.find(schema_name);
  if (held != state_->schemas.end() && !held->second->Vanished()) {
    return;
  }
  auto admitted = make_shared_ptr<DiscoveredState>(*state_);
  auto schema = relisted.schemas.at(schema_name);
  if (held == state_->schemas.end()) {
    admitted->schema_order.push_back(*schema);
  } else {
    ReplaceInSchemaOrder(*admitted, *held->second, *schema);
  }
  admitted->schemas[schema_name] = schema;
  admitted->text_form_columns.insert(relisted.text_form_columns.begin(), relisted.text_form_columns.end());
  auto origin = relisted.schema_origins.find(schema_name);
  if (origin != relisted.schema_origins.end()) {
    admitted->schema_origins[schema_name] = origin->second;
  }
  auto& catalogs = admitted->remote_catalogs;
  for (const auto& remote_catalog : relisted.remote_catalogs) {
    if (std::find(catalogs.begin(), catalogs.end(), remote_catalog) == catalogs.end()) {
      catalogs.push_back(remote_catalog);
    }
  }
  state_ = std::move(admitted);
}

optional<Identifier> FederationCatalog::SelectedDefaultSchema(optional_ptr<ClientContext> context) const {
  if (context) {
    const auto selected = ClientData::Get(*context).catalog_search_path->GetDefaultSchema(*context, GetName());
    if (selected && !(*selected == DEFAULT_SCHEMA)) {
      return selected;
    }
  }
  return GetDefaultSchema();
}

static bool DeclaresTheSameTables(const FederationSchema& before, const FederationSchema& after) {
  if (before.Tables().size() != after.Tables().size() || before.Vanished() != after.Vanished() ||
      before.RefusedNames().size() != after.RefusedNames().size()) {
    return false;
  }
  for (const auto& refused : before.RefusedNames()) {
    const auto current = after.RefusedNames().find(refused.first);
    if (current == after.RefusedNames().end() || current->second != refused.second) {
      return false;
    }
  }
  for (const auto& table : before.Tables()) {
    const auto current = after.Tables().find(table.first);
    if (current == after.Tables().end() || !DeclaresTheSame(table.second, current->second) ||
        table.second.row_count != current->second.row_count) {
      return false;
    }
  }
  return true;
}

static bool RedeclaresATable(const FederationSchema& before, const FederationSchema& after) {
  for (const auto& table : before.Tables()) {
    const auto current = after.Tables().find(table.first);
    if (current == after.Tables().end()) {
      return true;
    }
    if (!DeclaresTheSame(table.second, current->second)) {
      return true;
    }
  }
  return false;
}

optional_ptr<FederationSchema> FederationCatalog::ReloadForTable(CatalogTransaction transaction,
                                                                 FederationSchema& stale, const string& table_name,
                                                                 bool listed_before) {
  auto federation_transaction = dynamic_cast<FederationTransaction*>(transaction.transaction.get());
  if (!transaction.context || !federation_transaction) {
    return nullptr;
  }
  auto& context = *transaction.context;
  const auto& schema_name = stale.name.GetIdentifierName();
  if (!listed_before) {
    federation_transaction->MarkReloaded(schema_name);
    return nullptr;
  }
  auto waiting = LockRediscovery(context);
  const auto published = State();
  const auto slot = published->schemas.find(schema_name);
  if (slot == published->schemas.end()) {
    return nullptr;
  }
  if (slot->second.get() == &stale) {
    if (federation_transaction->Reloaded(schema_name)) {
      return nullptr;
    }
    FEDERATION_LOG(
        context,
        FederationMessage(FederationOperation::NONE,
                          "table %s is not among the tables this catalog holds for namespace %s of %s, so the "
                          "namespace's tables are listed again"),
        table_name, schema_name, endpoint_);
    auto fresh = MakeSchema(schema_name);
    fresh->SetLazyLoader(stale.Loader());
    fresh->EnsureLoaded(&context);
    if (DeclaresTheSameTables(stale, *fresh)) {
      federation_transaction->MarkReloaded(schema_name);
      return nullptr;
    }
    fresh->InheritEngineTypes(context, stale);
    const bool redeclared = RedeclaresATable(stale, *fresh);
    ReplaceSchema(schema_name, std::move(fresh));
    if (redeclared) {
      FederationBumpSchemaCacheGeneration(endpoint_);
    }
    federation_transaction->MarkReloaded(schema_name);
  }
  waiting.unlock();
  const auto pinned = PinState(transaction.transaction, transaction.context);
  const auto current = pinned->schemas.find(schema_name);
  return current == pinned->schemas.end() ? nullptr : current->second.get();
}

void FederationCatalog::ReplaceSchema(const string& schema_name, shared_ptr<FederationSchema> fresh) {
  lock_guard<mutex> guard(state_lock_);
  const auto slot = state_->schemas.find(schema_name);
  if (slot == state_->schemas.end()) {
    return;
  }
  auto replaced = make_shared_ptr<DiscoveredState>(*state_);
  ReplaceInSchemaOrder(*replaced, *slot->second, *fresh);
  replaced->schemas[schema_name] = std::move(fresh);
  state_ = std::move(replaced);
}

optional<Identifier> FederationCatalog::GetDefaultSchema() const {
  const auto state = State();
  if (const auto declared = source_->DefaultSchema(); !declared.empty() && ListedSchema(*state, declared)) {
    return Identifier(declared);
  }
  if (state->schemas.find(DEFAULT_SCHEMA) != state->schemas.end()) {
    return Identifier(DEFAULT_SCHEMA);
  }
  return optional<Identifier>();
}

PhysicalOperator& FederationCatalog::PlanCreateTableAs(ClientContext&, PhysicalPlanGenerator&, LogicalCreateTable&,
                                                       PhysicalOperator& plan) {
  FederationRefuseIfReadOnly(*this, StatementType::CREATE_STATEMENT);
  RefuseUnshippableWrite("CREATE TABLE AS", GetName().GetIdentifierName(), string(), LocalSourceName(plan));
}
PhysicalOperator& FederationCatalog::PlanInsert(ClientContext& context, PhysicalPlanGenerator&, LogicalInsert& op,
                                                optional_ptr<PhysicalOperator> plan) {
  FederationRefuseIfReadOnly(*this, StatementType::INSERT_STATEMENT);
  RefuseTableWrite(context, "INSERT", *this, op.table, plan);
}
PhysicalOperator& FederationCatalog::PlanDelete(ClientContext& context, PhysicalPlanGenerator&, LogicalDelete& op,
                                                PhysicalOperator& plan) {
  FederationRefuseIfReadOnly(*this, StatementType::DELETE_STATEMENT);
  RefuseTableWrite(context, "DELETE", *this, op.table, plan);
}
PhysicalOperator& FederationCatalog::PlanUpdate(ClientContext& context, PhysicalPlanGenerator&, LogicalUpdate& op,
                                                PhysicalOperator& plan) {
  FederationRefuseIfReadOnly(*this, StatementType::UPDATE_STATEMENT);
  RefuseTableWrite(context, "UPDATE", *this, op.table, plan);
}
PhysicalOperator& FederationCatalog::PlanMergeInto(ClientContext& context, PhysicalPlanGenerator&, LogicalMergeInto& op,
                                                   PhysicalOperator& plan) {
  FederationRefuseIfReadOnly(*this, StatementType::MERGE_INTO_STATEMENT);
  RefuseTableWrite(context, "MERGE INTO", *this, op.table, plan);
}

}
