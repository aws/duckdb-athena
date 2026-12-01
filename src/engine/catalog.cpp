// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "engine/catalog.hpp"

#if defined(FEDERATION_DUCKDB_SCHEMAS_FOR_SCAN)
#include "duckdb/catalog/entry_scan_filters.hpp"
#include "duckdb/catalog/schema_scan_filters.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#endif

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
#include "duckdb/catalog/catalog_search_path.hpp"
#include "duckdb/catalog/default/default_schemas.hpp"
#include "duckdb/catalog/entry_lookup_info.hpp"
#include "duckdb/common/arrow/arrow_wrapper.hpp"
#include "duckdb/common/enums/optimizer_type.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/serializer/async_task_queue.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/function/table/arrow.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_config.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/prepared_statement.hpp"
#include "duckdb/main/prepared_statement_data.hpp"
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
#include "duckdb/parser/statement/execute_statement.hpp"
#include "duckdb/parser/statement/prepare_statement.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/bound_parameter_map.hpp"
#include "duckdb/planner/operator_extension.hpp"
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
  FederationRefuseIfStatementNestsAWrite(context, catalog.GetName());
  RefuseUnshippableWrite(operation, catalog.GetName().GetIdentifierName(), ThreePartName(table),
                         plan ? LocalSourceName(*plan) : string(), !plan || ReadsOnlyGivenRows(*plan));
}

FederationSchema::FederationSchema(Catalog& catalog, CreateSchemaInfo& info) : SchemaCatalogEntry(catalog, info) {}

constexpr std::chrono::milliseconds INTERRUPT_POLL{100};

std::unique_lock<std::timed_mutex> FederationLockInterruptibly(std::timed_mutex& lock, ClientContext& context,
                                                               const std::function<bool()>& settled) {
  const auto clock = FederationClock::Get(*context.db);
  while (!clock->TryLockFor(lock, INTERRUPT_POLL)) {
    if (settled && settled()) {
      return std::unique_lock<std::timed_mutex>();
    }
    FederationThrowIfInterrupted(&context);
  }
  return std::unique_lock<std::timed_mutex>(lock, std::adopt_lock);
}

void FederationSchema::SetLazyLoader(LazyLoader loader, FailureMatches failure_matches) {
  loader_ = std::move(loader);
  failure_matches_ = std::move(failure_matches);
}

case_insensitive_set_t FederationSchema::EntryNames() const {
  std::lock_guard<std::mutex> guard(entries_lock_);
  case_insensitive_set_t names;
  for (const auto& entry : entries_) {
    names.insert(entry.first);
  }
  return names;
}

vector<reference<StandardEntry>> FederationSchema::Entries() const {
  std::lock_guard<std::mutex> guard(entries_lock_);
  return entry_order_;
}

case_insensitive_map_t<FederationTableInfo> FederationSchema::Tables() const {
  std::lock_guard<std::mutex> guard(entries_lock_);
  return tables_;
}

void FederationSchema::ForEachTable(const std::function<void(const FederationTableInfo&)>& callback) const {
  const auto tables = Tables();
  for (const auto& table : tables) {
    callback(table.second);
  }
}

bool FederationSchema::HasTables() const {
  std::lock_guard<std::mutex> guard(entries_lock_);
  return !tables_.empty();
}

optional<FederationTableInfo> FederationSchema::TableInfo(const string& name) const {
  std::lock_guard<std::mutex> guard(entries_lock_);
  const auto found = tables_.find(name);
  return found == tables_.end() ? nullopt : optional<FederationTableInfo>(found->second);
}

void FederationSchema::SetRowCount(const string& name, optional_idx row_count) {
  std::lock_guard<std::mutex> guard(entries_lock_);
  const auto found = tables_.find(name);
  if (found != tables_.end()) {
    found->second.row_count = row_count;
  }
}

void FederationSchema::SetPartialLoaders(TableLoader table, PageLoader page, RefreshLoader refresh) {
  table_loader_ = std::move(table);
  page_loader_ = std::move(page);
  refresh_loader_ = std::move(refresh);
}

void FederationSchema::SetTableFetcher(TableFetcher fetcher) { fetcher_ = std::move(fetcher); }

bool FederationSchema::ReadPartially() const {
  std::lock_guard<std::mutex> guard(entries_lock_);
  return direct_lookups_.load() > 0 || !fingerprints_.empty();
}

string FederationSchema::Fingerprint(const string& name) const {
  std::lock_guard<std::mutex> guard(entries_lock_);
  auto found = fingerprints_.find(name);
  return found == fingerprints_.end() ? string() : found->second;
}

void FederationSchema::SetFingerprint(const string& name, string fingerprint) {
  std::lock_guard<std::mutex> guard(entries_lock_);
  fingerprints_[name] = std::move(fingerprint);
}

void FederationSchema::Retire(const string& name) {
  std::lock_guard<std::mutex> guard(entries_lock_);
  fingerprints_.erase(name);
  refused_names_.erase(name);
  auto found = entries_.find(name);
  if (found == entries_.end()) {
    return;
  }
  vector<string> names{found->first};
  if (found->second->type == CatalogType::VIEW_ENTRY) {
    if (auto backing = FindViewBackingLocked(found->first)) {
      names.push_back(backing->name.GetIdentifierName());
    }
  }
  for (const auto& retired_name : names) {
    auto entry = entries_.find(retired_name);
    if (entry == entries_.end()) {
      continue;
    }
    auto* address = entry->second.get();
    entry_order_.erase(std::remove_if(entry_order_.begin(), entry_order_.end(),
                                      [&](reference<StandardEntry> listed) { return &listed.get() == address; }),
                       entry_order_.end());
    retired_.push_back(std::move(entry->second));
    entries_.erase(entry);
    tables_.erase(retired_name);
  }
}

optional_ptr<CatalogEntry> FederationSchema::LookupOne(ClientContext& context, const string& name) {
  auto cache = FederationMetadataCache::Of(context, catalog);
  auto guard = FederationLockInterruptibly(load_lock_, context);
  const bool known = HasEntry(name);
  if (!known && cache && page_loader_ && direct_lookups_.load() > 0 && page_cache_id_ != cache->Id()) {
    page_cache_id_ = cache->Id();
    try {
      page_loader_(context, *this, *cache);
    } catch (std::exception& ex) {
      FederationRethrowFatal(ex);
      FEDERATION_LOG(context,
                     FederationMessage(FederationOperation::NONE,
                                       "could not read a listing page of %s, so its tables are read one at a time: %s"),
                     this->name.GetIdentifierName(), FederationLogFailure(ex));
    }
  }
  bool asked = false;
  table_loader_(context, *this, name, cache.get(), asked);
  if (!known && asked) {
    direct_lookups_++;
  }
  std::lock_guard<std::mutex> entries(entries_lock_);
  auto it = entries_.find(name);
  return it == entries_.end() ? nullptr : optional_ptr<CatalogEntry>(it->second.get());
}

bool FederationSchema::IsLoaded() const { return !loader_ || loaded_.load(std::memory_order_acquire); }

void FederationSchema::MarkVanished() { vanished_.store(true, std::memory_order_release); }

bool FederationSchema::Vanished() const { return vanished_.load(std::memory_order_acquire); }

namespace {

class FederationListingSlot {
 public:
  FederationListingSlot(ClientContext& context, Catalog& catalog, bool enabled = true) {
    if (!enabled) {
      return;
    }
    auto& slots = catalog.Cast<FederationCatalog>().ListingSlots();
    slots.Acquire(context, FederationUIntSetting(&context, FederationSettingName::METADATA_CONCURRENCY,
                                                 FEDERATION_DEFAULT_METADATA_CONCURRENCY));
    slots_ = &slots;
  }

  ~FederationListingSlot() {
    if (slots_) {
      slots_->Release();
    }
  }

 private:
  optional_ptr<FederationListingSlots> slots_;
};

}

void FederationSchema::EnsureLoaded(optional_ptr<ClientContext> context, bool limit_concurrency) {
  if (!loader_ || loaded_.load(std::memory_order_acquire)) {
    return;
  }
  if (!context) {
    return;
  }
  const auto finished_before = loads_finished_.load();
  auto loading =
      FederationLockInterruptibly(load_lock_, *context, [this] { return loaded_.load(std::memory_order_acquire); });
  if (!loading.owns_lock() || loaded_.load(std::memory_order_relaxed)) {
    return;
  }
  if (loads_finished_.load() != finished_before && load_failure_ && failure_matches_) {
    FederationThrowIfInterrupted(context);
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
  FederationListingSlot slot(*context, catalog, limit_concurrency);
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

void FederationSchema::CopyLoadersFrom(const FederationSchema& other) {
  loader_ = other.loader_;
  failure_matches_ = other.failure_matches_;
  table_loader_ = other.table_loader_;
  page_loader_ = other.page_loader_;
  refresh_loader_ = other.refresh_loader_;
  fetcher_ = other.fetcher_;
}

namespace {

constexpr const char* DATABASES_LISTED_KEY = "databases";
constexpr const char* DATABASES_REFUSED_KEY = "databases refused";

string ListingKey(const FederationSchema& schema) { return "tables\n" + schema.name.GetIdentifierName(); }

struct FederationCachedListing : FederationCachedValue {
  shared_ptr<FederationSchema> schema;
  vector<reference<StandardEntry>> entries;
};

}

bool FederationSchema::ListingDue(optional_ptr<FederationMetadataCache> cache) const {
  if (refresh_loader_ && cache) {
    return !cache->HasListed(ListingKey(*this));
  }
  return (loader_ || refresh_loader_) && !loaded_.load(std::memory_order_acquire);
}

vector<reference<StandardEntry>> FederationSchema::ListForScan(ClientContext& context,
                                                               optional_ptr<FederationMetadataCache> cache) {
  if (!refresh_loader_) {
    EnsureLoaded(context, true);
    return Vanished() ? vector<reference<StandardEntry>>() : Entries();
  }
  auto load = [&]() -> shared_ptr<const FederationCachedValue> {
    auto guard = FederationLockInterruptibly(load_lock_, context);
    if (ListingDue(cache)) {
      FederationListingSlot slot(context, catalog);
      if (refresh_loader_(context, *this, cache)) {
        loaded_.store(true, std::memory_order_release);
      }
    }
    auto listing = make_shared_ptr<FederationCachedListing>();
    listing->schema = shared_from_this();
    if (!Vanished()) {
      listing->entries = Entries();
    }
    return listing;
  };
  const auto listing = cache ? cache->Get(ListingKey(*this), load) : load();
  if (cache) {
    cache->MarkListed(ListingKey(*this));
  }
  return static_cast<const FederationCachedListing&>(*listing).entries;
}

void FederationListingSlots::Acquire(ClientContext& context, idx_t limit) {
  std::unique_lock<std::mutex> guard(lock_);
  while (in_use_ >= MaxValue<idx_t>(limit, 1)) {
    freed_.wait_for(guard, INTERRUPT_POLL);
    FederationThrowIfInterrupted(&context);
  }
  in_use_++;
}

void FederationListingSlots::Release() {
  {
    std::lock_guard<std::mutex> guard(lock_);
    in_use_--;
  }
  freed_.notify_one();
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
namespace {
thread_local idx_t hook_pinned_schema = DConstants::INVALID_INDEX;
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
  if (const auto pinned = FederationTableScanScope::Current(); pinned && SingleTableLookup()) {
    if (auto entry = LookupOneForScan(context, *pinned)) {
      ResolveDeclaredTypes(*entry, context);
      callback(*entry);
    }
    return;
  }
  auto cache = FederationMetadataCache::Of(context, catalog);
  if (ListingDue(cache.get())) {
    catalog.Cast<FederationCatalog>().ReadListingsAhead(context);
  }
  for (auto& entry : ListForScan(context, cache.get())) {
    ResolveDeclaredTypes(entry.get(), context);
    callback(entry.get());
  }
}

optional_ptr<CatalogEntry> FederationSchema::LookupOneForScan(ClientContext& context, const string& table_name) {
  try {
    return LookupOne(context, table_name);
  } catch (std::exception& ex) {
    FederationRethrowFatal(ex);
    const string message = ex.what();
    if (message.find("AccessDeniedException") == string::npos &&
        message.find("Insufficient Lake Formation permission") == string::npos) {
      throw;
    }
    FEDERATION_LOG(context, FederationMessage(FederationOperation::NONE, "not listing table '%s.%s': %s"),
                   this->name.GetIdentifierName(), table_name, FederationLogFailure(ex));
    return nullptr;
  }
}
optional_ptr<FederationTransaction> FederationSchema::Fetching(CatalogTransaction transaction) const {
  auto* federation_transaction = dynamic_cast<FederationTransaction*>(transaction.transaction.get());
  return transaction.context && (fetcher_ || SingleTableLookup()) ? federation_transaction : nullptr;
}

void FederationSchema::AdmitAnotherSessionsRead(CatalogTransaction transaction, const string& table_name) {
  auto fetching = Fetching(transaction);
  const auto& schema_name = name.GetIdentifierName();
  if (!fetching || !fetching->TableMissedInQuery(schema_name, table_name)) {
    return;
  }
  fetching->MarkTableFetched(schema_name, table_name);
  FederationTableAdmissions::RunAgain(*transaction.context, table_name, schema_name);
}

void FederationSchema::RecordMiss(CatalogTransaction transaction, const string& table_name, bool fetchable) {
  auto fetching = Fetching(transaction);
  if (!fetching) {
    return;
  }
  const auto& schema_name = name.GetIdentifierName();
  if (fetchable) {
    fetching->RecordTableMiss(schema_name, table_name);
    FederationTableAdmissions::RecordMiss(
        *transaction.context, {catalog.GetName().GetIdentifierName(), schema_name, table_name, SingleTableLookup()});
  } else {
    fetching->MarkTableFetched(schema_name, table_name);
  }
}

bool FederationSchema::ReadOnItsOwn(ClientContext& context, const string& table_name) {
  if (SingleTableLookup() && FederationNameFitsMetadataCall(table_name)) {
    return LookupOne(context, table_name) != nullptr;
  }
  if (!fetcher_) {
    return false;
  }
  auto guard = FederationLockInterruptibly(load_lock_, context);
  return fetcher_(context, *this, table_name);
}

bool FederationSchema::ShadowedByALaterLocalSchema(ClientContext& context, const string& table_name) const {
  bool after = false;
  for (const auto& entry : ClientData::Get(context).catalog_search_path->Get()) {
    const auto entry_catalog =
        entry.GetCatalog() == INVALID_CATALOG ? DatabaseManager::TryGetDefaultDatabase(context) : entry.GetCatalog();
    if (!after) {
      after = entry_catalog == catalog.GetName() && entry.GetSchema() == name;
      continue;
    }
    if (entry_catalog == INVALID_CATALOG || entry_catalog == SYSTEM_CATALOG || entry_catalog == catalog.GetName()) {
      continue;
    }
    auto other = Catalog::GetCatalogEntry(context, entry_catalog);
    if (!other || dynamic_cast<FederationCatalog*>(other.get())) {
      continue;
    }
    if (other->GetEntry(context, CatalogType::TABLE_ENTRY, entry.GetSchema(), Identifier(table_name),
                        OnEntryNotFound::RETURN_NULL)) {
      return true;
    }
  }
  return false;
}

bool FederationSchema::Fetch(ClientContext& context, FederationTransaction& transaction, const string& table_name) {
  const auto& schema_name = name.GetIdentifierName();
  FEDERATION_LOG(context,
                 FederationMessage(FederationOperation::NONE,
                                   "table %s is not among the tables this catalog holds for namespace %s, so it is "
                                   "read on its own"),
                 table_name, schema_name);
  const bool found = ReadOnItsOwn(context, table_name);
  transaction.MarkTableFetched(schema_name, table_name);
  return found;
}

optional_ptr<FederationSchema> FederationSchema::FetchWhereMissed(ClientContext& context, const string& table_name,
                                                                  optional_ptr<const FederationSchema> before,
                                                                  bool unlisted_only) {
  for (const auto& miss : FederationTableAdmissions::Misses(context)) {
    if (!StringUtil::CIEquals(miss.table, table_name) || (unlisted_only && !miss.unlisted)) {
      continue;
    }
    if (before && StringUtil::CIEquals(miss.catalog, before->catalog.GetName().GetIdentifierName()) &&
        StringUtil::CIEquals(miss.schema, before->name.GetIdentifierName())) {
      return nullptr;
    }
    auto catalog = dynamic_cast<FederationCatalog*>(Catalog::GetCatalogEntry(context, Identifier(miss.catalog)).get());
    if (!catalog) {
      continue;
    }
    auto transaction = catalog->GetCatalogTransaction(context);
    auto schema = dynamic_cast<FederationSchema*>(
        catalog->GetSchema(transaction, Identifier(miss.schema), OnEntryNotFound::RETURN_NULL).get());
    if (!schema || schema->Vanished() ||
        (!schema->SingleTableLookup() && schema->RefusedNames().count(table_name) != 0)) {
      continue;
    }
    auto fetching = schema->Fetching(transaction);
    if (fetching && fetching->TableMissedInQuery(miss.schema, table_name) &&
        schema->Fetch(context, *fetching, table_name)) {
      return schema;
    }
  }
  return nullptr;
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
  for (auto& entry : Entries()) {
    callback(entry.get());
  }
}
#if defined(FEDERATION_DUCKDB_SCHEMA_SCAN_INFO)
void FederationSchema::Scan(ClientContext& context, SchemaScanInfo& info) {
  string name;
  if ((info.type != CatalogType::TABLE_ENTRY && info.type != CatalogType::VIEW_ENTRY) || !info.filter ||
      info.filter->GetOid() || !SingleTableLookup() || hook_pinned_schema != oid ||
      !FederationTryGetNameEquality(info.filter->GetName(), name)) {
    SchemaCatalogEntry::Scan(context, info);
    return;
  }
  if (auto entry = LookupOneForScan(context, name)) {
    ResolveDeclaredTypes(*entry, context);
    info.callback(*entry);
  }
}
#endif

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
  const auto& wanted = lookup.GetEntryIdentifier().GetIdentifierName();
  auto fetching = Fetching(transaction);
  const bool unknown = fetching && !Vanished() &&
                       fetching->TableMissedInQuery(this->name.GetIdentifierName(), wanted) &&
                       (SingleTableLookup() || RefusedNames().count(wanted) == 0);
  if (unknown) {
    FederationTableAdmissions::AdmitEarlierMiss(*transaction.context, wanted, nullptr, false);
    if (Vanished()) {
      throw FederationError<CatalogException>(
          FederationOperation::NONE, "Table with name \"%s.%s\" does not exist because schema \"%s\" does not exist.",
          this->name.GetIdentifierName(), wanted, this->name.GetIdentifierName());
    }
  }
  if (lookup.GetSchema() == name && LookupNamesCatalog(lookup, catalog.GetName())) {
    const auto refused_names = RefusedNames();
    auto refused = refused_names.find(wanted);
    if (refused != refused_names.end()) {
      throw FederationError<CatalogException>(FederationOperation::SCAN, refused->second);
    }
  }
  for (auto& entry : Entries()) {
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

bool FederationNameFitsMetadataCall(const string& name) {
  const auto characters =
      std::count_if(name.begin(), name.end(), [](char c) { return (static_cast<unsigned char>(c) & 0xC0) != 0x80; });
  return !name.empty() && characters <= 128;
}

bool FederationSchemaNameLookable(const string& name) {
  return FederationNameFitsMetadataCall(name) && !DefaultSchemaGenerator::IsDefaultSchema(Identifier(name));
}

static constexpr const char* VIEW_BACKING_PREFIX = "\x1f__fed_view_";

string FederationSchema::ViewBackingName(const string& view_name) { return string(VIEW_BACKING_PREFIX) + view_name; }

bool FederationSchema::IsViewBackingName(const string& name) {
  return StringUtil::StartsWith(name, VIEW_BACKING_PREFIX);
}

bool FederationSchema::HasEntry(const string& name) const {
  std::lock_guard<std::mutex> guard(entries_lock_);
  return HasEntryLocked(name);
}

optional_ptr<FederationTableCatalogEntry> FederationSchema::FindTable(const string& name) const {
  std::lock_guard<std::mutex> guard(entries_lock_);
  auto found = entries_.find(name);
  return found == entries_.end() ? nullptr : dynamic_cast<FederationTableCatalogEntry*>(found->second.get());
}

optional_ptr<FederationTableCatalogEntry> FederationSchema::FindViewBackingLocked(const string& view_name) const {
  for (const auto& entry : entries_) {
    auto* table = dynamic_cast<FederationTableCatalogEntry*>(entry.second.get());
    if (table && StringUtil::CIEquals(table->SourceRelation(), view_name)) {
      return table;
    }
  }
  return nullptr;
}

optional_ptr<FederationTableCatalogEntry> FederationSchema::FindViewBacking(const string& view_name) const {
  std::lock_guard<std::mutex> guard(entries_lock_);
  return FindViewBackingLocked(view_name);
}

void FederationSchema::DeclareFromEngine(FederationTableInfo& info) const {
  std::lock_guard<std::mutex> guard(entries_lock_);
  const auto found = entries_.find(info.name);
  if (found != entries_.end()) {
    const auto* table = dynamic_cast<const FederationTableCatalogEntry*>(found->second.get());
    if (table && StringUtil::CIEquals(table->SourceRelation(), info.name)) {
      FederationDeclareFromEngine(info, table->ColumnInfos());
      return;
    }
  }
  if (auto table = FindViewBackingLocked(info.name)) {
    FederationDeclareFromEngine(info, table->ColumnInfos());
  }
}

static void QualifyEntry(CreateInfo& info, const Catalog& catalog, const Identifier& schema, Identifier name) {
  info.SetQualifiedName(QualifiedName(catalog.GetName(), schema, std::move(name)));
  info.temporary = false;
}

bool FederationSchema::RegisterTable(const string& name, CreateTableInfo& info,
                                     optional<FederationTableInfo> declared) {
  std::lock_guard<std::mutex> guard(entries_lock_);
  if (HasEntryLocked(name)) {
    return false;
  }
  QualifyEntry(info, catalog, this->name, Identifier(name));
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
  std::lock_guard<std::mutex> guard(entries_lock_);
  if (HasEntryLocked(name)) {
    return false;
  }
  const string backing_base = ViewBackingName(name);
  string backing_name = backing_base;
  for (idx_t suffix = 1; HasEntryLocked(backing_name) || reserved_names.count(backing_name); suffix++) {
    backing_name = backing_base + "_" + std::to_string(suffix);
  }
  CreateTableInfo backing;
  QualifyEntry(backing, catalog, this->name, Identifier(backing_name));
  backing.columns = ColumnList(std::move(columns));
  backing.internal = true;
  if (declared) {
    tables_[name] = *declared;
  }
  entries_[backing_name] = make_uniq<FederationTableCatalogEntry>(catalog, *this, backing, name, std::move(declared));

  QualifyEntry(info, catalog, this->name, Identifier(name));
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
  std::lock_guard<std::mutex> guard(entries_lock_);
  refused_names_.try_emplace(name, std::move(reason));
}

case_insensitive_map_t<string> FederationSchema::RefusedNames() const {
  std::lock_guard<std::mutex> guard(entries_lock_);
  return refused_names_;
}

bool FederationSchema::RegisterType(const string& name, CreateTypeInfo& info) {
  if (type_entries_.find(name) != type_entries_.end()) {
    return false;
  }
  QualifyEntry(info, catalog, this->name, Identifier(name));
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
  if (relation && IsViewBackingName(table_name) && !HasEntry(table_name)) {
    return nullptr;
  }
  const bool backing = relation && IsViewBackingName(table_name);
  const bool single = relation && SingleTableLookup();
  const bool listed_before = relation && loader_ && loaded_.load(std::memory_order_acquire);
  if (relation && !backing && transaction.context && HasEntry(table_name)) {
    FederationTableAdmissions::AdmitEarlierMiss(*transaction.context, table_name, this, false);
    AdmitAnotherSessionsRead(transaction, table_name);
  }
  if (single && transaction.context && !backing && HasEntry(table_name)) {
    LookupOne(*transaction.context, table_name);
  } else if (relation && !single && !backing) {
    EnsureLoaded(transaction.context);
  }
  if (relation && Vanished()) {
    return nullptr;
  }
  const auto find = [&]() -> StandardEntry* {
    std::lock_guard<std::mutex> guard(entries_lock_);
    auto it = entries_.find(table_name);
    return it == entries_.end() ? nullptr : it->second.get();
  };
  auto found = find();
  bool read = false;
  const auto fetching = Fetching(transaction);
  const bool fetched_before = fetching && fetching->TableFetched(name.GetIdentifierName(), table_name);
  if (!found && relation && !backing && transaction.context && !fetched_before &&
      (FederationResolvingLookupScope::Active() || ShadowedByALaterLocalSchema(*transaction.context, table_name))) {
    read = true;
    if (ReadOnItsOwn(*transaction.context, table_name)) {
      found = find();
    }
  }
  if (!found) {
    if (relation && !backing) {
      RecordMiss(transaction, table_name, (single || listed_before) && !read);
    }
    return nullptr;
  }
  if (!read && relation && !backing && transaction.context) {
    FederationTableAdmissions::AdmitEarlierMiss(*transaction.context, table_name, this, false);
    AdmitAnotherSessionsRead(transaction, table_name);
  }
  return EntryOrSnapshot(*found, transaction, lookup_info);
}

optional_ptr<CatalogEntry> FederationSchema::EntryOrSnapshot(StandardEntry& found, CatalogTransaction transaction,
                                                             const EntryLookupInfo& lookup_info) {
  if (transaction.context) {
    ResolveDeclaredTypes(found, *transaction.context);
  }
  const optional_ptr<const BoundAtClause> at_clause = lookup_info.GetAtClause().get();
  if (at_clause && found.type == CatalogType::TABLE_ENTRY) {
    auto& table = found.Cast<FederationTableCatalogEntry>();
    if (table.SupportsSnapshots()) {
      return table.SnapshotEntry(FederationTimeTravelClause(at_clause));
    }
  }
  return &found;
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

const string& FederationTableAdmissions::StateKey() {
  static const string key = "athena_table_admissions";
  return key;
}

void FederationTableAdmissions::Register(ClientContext& context) {
  context.registered_state->GetOrCreate<FederationTableAdmissions>(StateKey(), context);
}

namespace {

class FederationAdmissionParameterCapture : public OperatorExtension {
 public:
  FederationAdmissionParameterCapture() {
    Bind = [](ClientContext& context, Binder& binder, OperatorExtensionInfo*, SQLStatement&) {
      FederationTableAdmissions::CaptureParameters(context, binder);
      return BoundStatement();
    };
  }
  string GetName() override { return "athena_admission_parameters"; }
  unique_ptr<LogicalExtensionOperator> Deserialize(Deserializer&) override {
    throw NotImplementedException("the admission parameter observer has no serialized operator");
  }
};

}

void FederationTableAdmissions::RegisterParameterCapture(DBConfig& config) {
  OperatorExtension::Register(config, make_shared_ptr<FederationAdmissionParameterCapture>());
}

void FederationTableAdmissions::CaptureParameters(ClientContext& context, Binder& binder) {
  const auto admissions = context.registered_state->Get<FederationTableAdmissions>(StateKey());
  if (!admissions || !admissions->admitted_ || admissions->binding_ || admissions->parameters_captured_) {
    return;
  }
  admissions->parameters_captured_ = true;
  if (auto parameters = binder.GetParameters()) {
    admissions->parameters_ = parameters->GetParameterData();
  }
}

void FederationTableAdmissions::Mark(ClientContext& context) {
  context.registered_state->GetOrCreate<FederationTableAdmissions>(StateKey(), context)->admitted_ = true;
}

bool FederationTableAdmissions::CanRequestRebind() {
  return DatabaseManager::Get(context_).GetRemoteCatalogCount() > 0;
}

bool FederationTableAdmissions::Binding(ClientContext& context) {
  const auto admissions = context.registered_state->Get<FederationTableAdmissions>(StateKey());
  return admissions && admissions->binding_;
}

idx_t FederationTableAdmissions::Pass(ClientContext& context) {
  const auto admissions = context.registered_state->Get<FederationTableAdmissions>(StateKey());
  return admissions ? admissions->pass_ : 0;
}

void FederationTableAdmissions::RecordMiss(ClientContext& context, Miss miss) {
  auto& misses = context.registered_state->GetOrCreate<FederationTableAdmissions>(StateKey(), context)->misses_;
  const auto same = [&](const Miss& other) {
    return StringUtil::CIEquals(other.catalog, miss.catalog) && StringUtil::CIEquals(other.schema, miss.schema) &&
           StringUtil::CIEquals(other.table, miss.table);
  };
  if (std::none_of(misses.begin(), misses.end(), same)) {
    misses.push_back(std::move(miss));
  }
}

const vector<FederationTableAdmissions::Miss>& FederationTableAdmissions::Misses(ClientContext& context) {
  static const vector<Miss> none;
  const auto admissions = context.registered_state->Get<FederationTableAdmissions>(StateKey());
  return admissions ? admissions->misses_ : none;
}

void FederationTableAdmissions::AdmitEarlierMiss(ClientContext& context, const string& table_name,
                                                 optional_ptr<const FederationSchema> before, bool unlisted_only) {
  const auto admitted = FederationSchema::FetchWhereMissed(context, table_name, before, unlisted_only);
  if (!admitted) {
    return;
  }
  RunAgain(context, table_name, admitted->name.GetIdentifierName());
}

void FederationTableAdmissions::RunAgain(ClientContext& context, const string& table_name, const string& schema_name) {
  Mark(context);
  throw FederationError<CatalogException>(
      FederationOperation::NONE,
      "table %s in namespace %s was not known to this catalog when the statement was planned; it is known now, so run "
      "the statement again",
      table_name, schema_name);
}

static bool KeepsParametersWhenPlannedAgain(const SQLStatement& statement) {
  return statement.type == StatementType::SELECT_STATEMENT || statement.type == StatementType::EXPLAIN_STATEMENT;
}

static void PushDownKeepingParameters(ClientContext& context, SQLStatement& statement) {
  auto copy = statement.Copy();
  auto binder = Binder::CreateBinder(context);
  Optimizer optimizer(*binder, context);
  optimizer.OptimizeStatement(copy);
  statement.Cast<SelectStatement>().node = std::move(copy->Cast<SelectStatement>().node);
}

static unique_ptr<SQLStatement> AdmissionTarget(ClientContext& context, const SQLStatement& statement) {
  if (statement.type == StatementType::EXECUTE_STATEMENT) {
    auto& prepared = ClientData::Get(context).prepared_statements;
    const auto found = prepared.find(statement.Cast<ExecuteStatement>().name);
    return found != prepared.end() && found->second && found->second->unbound_statement
               ? found->second->unbound_statement->Copy()
               : nullptr;
  }
  auto copy = statement.Copy();
  if (copy->type == StatementType::PREPARE_STATEMENT) {
    return std::move(copy->Cast<PrepareStatement>().statement);
  }
  return copy;
}

RebindQueryInfo FederationTableAdmissions::OnPlanningError(ClientContext& context, SQLStatement& statement,
                                                           ErrorData&) {
  if (!admitted_) {
    return RebindQueryInfo::DO_NOT_REBIND;
  }
  binding_ = true;
  try {
    while (admitted_) {
      admitted_ = false;
      pass_++;
      auto target = AdmissionTarget(context, statement);
      if (!target) {
        break;
      }
      identifier_map_t<BoundParameterData> values;
      for (const auto& parameter : target->named_param_map) {
        const auto found = parameters_.find(parameter.first);
        if (found != parameters_.end()) {
          values.emplace(parameter.first, found->second);
        } else {
          Value value;
          if (statement.type != StatementType::PREPARE_STATEMENT &&
              PreparedStatement::AllowsUserVariableFallback(parameter.first)) {
            ClientConfig::GetConfig(context).GetUserVariable(parameter.first, value);
          }
          values.emplace(parameter.first, BoundParameterData(std::move(value)));
        }
      }
      BoundParameterMap parameters(values);
      auto binder = Binder::CreateBinder(context);
      binder->SetParameters(parameters);
      try {
        binder->Bind(*target);
      } catch (const std::exception& ex) {
        FederationRethrowFatal(ex);
      }
    }
  } catch (...) {
    binding_ = false;
    throw;
  }
  binding_ = false;
  pass_++;
  FederationDeclineLog::Arm();
  const bool parameterized = !statement.named_param_map.empty();
  if (parameterized && !KeepsParametersWhenPlannedAgain(statement)) {
    return RebindQueryInfo::DO_NOT_REBIND;
  }
  if (parameterized && statement.type == StatementType::SELECT_STATEMENT) {
    PushDownKeepingParameters(context, statement);
  }
  return RebindQueryInfo::ATTEMPT_TO_REBIND;
}

template <class STATE>
static void RememberGeneration(vector<shared_ptr<STATE>>& generations, shared_ptr<STATE> state, optional_idx cap) {
  if (generations.empty() || generations.back() != state) {
    generations.push_back(std::move(state));
  }
  if (cap.IsValid() && generations.size() > cap.GetIndex()) {
    generations.erase(generations.begin());
  }
}

void FederationBorrowedStates::Keep(const void* catalog, shared_ptr<const void> state) {
  lock_guard<mutex> guard(lock_);
  RememberGeneration(states_[catalog], std::move(state), FederationCatalog::PINNED_GENERATIONS);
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
      RememberGeneration(pinned_states_[transaction.get()], state,
                         transaction ? optional_idx() : optional_idx(PINNED_GENERATIONS));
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

static shared_ptr<FederationCatalog::DiscoveredState> MergeFullListing(const FederationCatalog::DiscoveredState& held,
                                                                       const FederationCatalog::DiscoveredState& full,
                                                                       bool refresh);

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
  if (lazy_listing_ && !listing->complete && !clearing) {
    listing = MergeFullListing(*State(), *listing, false);
    if (ddl_table) {
      RetireDdlTable(*listing, *ddl_table);
    }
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

static optional<FederationCarriedTypes> CarriedAfterDdl(FederationCarriedTypes types,
                                                        optional_ptr<const FederationDdlTable> ddl_table,
                                                        const string& schema_name, const string& table_name) {
  const bool affected = ddl_table && StringUtil::CIEquals(ddl_table->name.Schema().GetIdentifierName(), schema_name) &&
                        StringUtil::CIEquals(ddl_table->name.Name().GetIdentifierName(), table_name);
  if (!affected) {
    return types;
  }
  if (ddl_table->stale &&
      !(ddl_table->may_reuse_types && ddl_table->probe && types.AgreesWithDeclared(ddl_table->declared))) {
    return nullopt;
  }
  if (!ddl_table->altered_columns.empty()) {
    if (types.types.size() != types.declared.columns.size()) {
      return nullopt;
    }
    for (idx_t i = types.declared.columns.size(); i > 0; i--) {
      if (std::any_of(ddl_table->altered_columns.begin(), ddl_table->altered_columns.end(), [&](const string& column) {
            return StringUtil::CIEquals(types.declared.columns[i - 1].name, column);
          })) {
        types.declared.columns.erase(types.declared.columns.begin() + i - 1);
        types.types.erase(types.types.begin() + i - 1);
      }
    }
  }
  return types;
}

void FederationCatalog::RetireDdlTable(const DiscoveredState& listing, const FederationDdlTable& ddl_table) {
  auto schema = ListedSchema(listing, ddl_table.name.Schema().GetIdentifierName());
  if (!schema) {
    return;
  }
  const auto table_name = ddl_table.name.Name().GetIdentifierName();
  auto entry = schema->FindTable(table_name);
  if (!entry) {
    return;
  }
  auto carried = schema->CarriedTypes();
  carried.erase(table_name);
  if (auto types = entry->Carry()) {
    if (auto kept = CarriedAfterDdl(std::move(*types), &ddl_table, schema->name.GetIdentifierName(), table_name)) {
      carried[table_name] = std::move(*kept);
    }
  }
  schema->Retire(table_name);
  schema->CarryTypes(std::move(carried));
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
    case_insensitive_map_t<FederationCarriedTypes> carried;
    const auto keep = [&](const string& table_name, FederationCarriedTypes types) {
      if (auto kept = CarriedAfterDdl(std::move(types), ddl_table, schema_name, table_name)) {
        carried[table_name] = std::move(*kept);
      }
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
  std::lock_guard<std::mutex> guard(entries_lock_);
  carried_ = std::move(carried);
}

case_insensitive_map_t<FederationCarriedTypes> FederationSchema::CarriedTypes() const {
  std::lock_guard<std::mutex> guard(entries_lock_);
  return carried_;
}

optional<FederationCarriedTypes> FederationSchema::Carried(const string& table_name) const {
  std::lock_guard<std::mutex> guard(entries_lock_);
  const auto found = carried_.find(table_name);
  return found == carried_.end() ? nullopt : optional<FederationCarriedTypes>(found->second);
}

bool FederationCatalog::ClearPending() const {
  return clears_requested_.load(std::memory_order_acquire) != clears_answered_.load(std::memory_order_acquire);
}

void FederationCatalog::ClearCache() {
  FederationBumpSchemaCacheGeneration(endpoint_);
  clears_requested_.fetch_add(1, std::memory_order_acq_rel);
  main_database_.store(MainDatabase::UNKNOWN);
}

void FederationCatalog::ForgetDatabase(const string& schema_name) {
  if (auto held = ListedSchema(*State(), schema_name)) {
    held->MarkVanished();
  }
}

bool FederationCatalog::HasMainDatabase(CatalogTransaction transaction) {
  auto known = main_database_.load();
  if (known == MainDatabase::UNKNOWN) {
    known = ResolveLazySchema(transaction, DEFAULT_SCHEMA) ? MainDatabase::PRESENT : MainDatabase::ABSENT;
    main_database_.store(known);
  }
  return known == MainDatabase::PRESENT;
}

void FederationCatalog::ClearSchemaCaches(optional_ptr<ClientContext> context) {
  FederationBumpSchemaCacheGeneration(endpoint_);
  if (context) {
    if (auto results = context->registered_state->Get<FederationArrowResults>(FederationArrowResults::StateKey())) {
      results->ClearSchemaCacheForEndpoint(endpoint_);
    }
  }
}

void FederationCatalog::ForgetDescribedSource(ClientContext& context) {
  {
    lock_guard<mutex> guard(declared_types_lock_);
    declared_types_state_.reset();
    declared_types_cache_.clear();
  }
  ClearSchemaCaches(&context);
}

void FederationCatalog::Initialize(bool load_builtin) { Initialize(nullptr, load_builtin); }

void FederationCatalog::Initialize(optional_ptr<ClientContext> context, bool load_builtin) {
  PublishState(source_->Discover(*this, context));
  const auto state = State();
  lazy_listing_ = !state->complete;
  const auto databases = std::count_if(state->schemas.begin(), state->schemas.end(), [](const auto& schema) {
    return !schema.second->IsLoaded() || schema.second->HasTables();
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
    schema.second->ForEachTable([&](const FederationTableInfo& table) {
      for (const auto& column : table.columns) {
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
    });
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

bool FederationDeclaresUnconfirmed(const FederationTableInfo& table, const FederationColumnInfo& column) {
  return (table.iceberg || table.is_view) && !table.engine_declared && MirrorMayHideTheType(column.type);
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

static bool ReadsAsText(const FederationColumnInfo& column, const LogicalType& resolved) {
  return column.text_requested || AthenaDecisionsOf(resolved.id()).text_request != AthenaTextRequest::NEVER;
}

namespace {

struct ScanProjection {
  case_insensitive_map_t<LogicalType> declared;
  FederationTableRead read;
};

struct PlannedSchema {
  vector<string> names;
  vector<LogicalType> types;
  vector<FederationPlannedOrigin> origins;
};

}

static bool DeclaredPlainTimestamp(const LogicalType& declared);

static PlannedSchema PlanSchema(FederationTableCatalogEntry& entry, const FederationTableInfo& table_info) {
  PlannedSchema planned;
  const auto& current = entry.GetColumns();
  const bool aligned = current.LogicalColumnCount() == table_info.columns.size();
  const bool stream_types_seen = entry.StreamTypesSeen();
  for (idx_t i = 0; i < table_info.columns.size(); i++) {
    const auto& column = table_info.columns[i];
    planned.names.push_back(column.name);
    planned.origins.push_back(FederationPlannedOrigin{&entry, i, column.name});
    const auto& type = aligned ? current.GetColumn(LogicalIndex(i)).Type() : column.type;
    const bool unplanned =
        column.text_requested ||
        (!stream_types_seen && (FederationDeclaresProvisionally(table_info, column) || DeclaredPlainTimestamp(type)));
    planned.types.push_back(unplanned ? LogicalType(LogicalTypeId::INVALID) : type);
  }
  return planned;
}

static FederationStreamResult* HoldTableRead(ClientContext& context, FederationTableCatalogEntry& entry,
                                             const optional<FederationTableInfo>& table_info,
                                             ScanProjection& projection, const string& time_travel) {
  auto& catalog = entry.ParentCatalog().Cast<FederationCatalog>();
  auto planned = table_info ? PlanSchema(entry, *table_info) : PlannedSchema();
  const string sql = FederationSelectWhole(projection.read, planned.names);
  const FedFragmentRequest request{
      context, catalog, sql, projection.declared, optional_idx(), string(), FederationCatalog::STREAM_QUEUE_MAX_BYTES};
  auto result = catalog.Source().MakeStreamResult(request);
  result->SetDeclaredTypes(std::move(projection.declared));
  if (time_travel.empty() && table_info) {
    result->TrySetDeclaredSchema(planned.names, planned.types, std::move(planned.origins));
  }
  auto* held = FederationArrowResults::Of(context).AddStream(std::move(result));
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
    if (ReadsAsText(column, resolvable ? resolved : LogicalType(LogicalTypeId::INVALID))) {
      projection.read.text_columns.insert(column.name);
    }
    if (resolvable && !FederationDeclaresProvisionally(table_info, column)) {
      projection.declared[column.name] = std::move(resolved);
    }
  }
  return projection;
}

static unique_ptr<FederationTableScanFunctionData> BindTableScan(ClientContext& context, FederationStreamResult& held,
                                                                 FederationTableCatalogEntry& entry,
                                                                 const string& endpoint) {
  auto data = make_uniq<FederationTableScanFunctionData>(&FederationStreamResult::Produce,
                                                         &FederationStreamResult::GetSchema, held.Handle(), entry);
  FederationStreamResult::GetSchema(reinterpret_cast<ArrowArrayStream*>(held.Handle()), data->schema_root.arrow_schema);
  ArrowTableFunction::PopulateArrowTableSchema(context, data->arrow_table, data->schema_root.arrow_schema);
  data->all_types = data->arrow_table.GetTypes();
  if (data->all_types.empty()) {
    throw FederationError<IOException>(FederationOperation::SCAN, "table '%s' at endpoint '%s' returned no columns",
                                       entry.SourceRelation(), endpoint);
  }
  return data;
}

static TableFunction NarrowableArrowScan(ClientContext& context, FederationScanNarrowing* narrowing) {
  auto& function_entry = Catalog::GetEntry<TableFunctionCatalogEntry>(
      context, QualifiedName(SYSTEM_CATALOG, DEFAULT_SCHEMA, Identifier(FedNames().arrow_scan)));
  auto function = TableFunction(*function_entry.functions.GetFunctionByOffset(0));
  FederationSetTableScanHook(function);
  function.projection_pushdown = narrowing != nullptr;
  function.filter_pushdown = false;
  function.filter_prune = false;
  if (narrowing) {
    if (FederationBoolSetting(context, FederationSettingName::ENABLE_FILTER_PUSHDOWN, true)) {
      function.pushdown_complex_filter = FederationScanPushdownFilters;
    } else {
      narrowing->filters_decided = true;
      narrowing->blocked =
          StringUtil::Format("no filter can travel while %s = false", FederationSettingName::ENABLE_FILTER_PUSHDOWN);
    }
  }
  return function;
}

TableFunction FederationCatalog::TableScanFunction(ClientContext& context, FederationTableCatalogEntry& entry,
                                                   const optional<FederationTableInfo>& table_info,
                                                   const string& time_travel, unique_ptr<FunctionData>& bind_data) {
  auto projection = table_info ? BuildProjection(*table_info, context) : ScanProjection();
  const string relation = RemoteTableReference(entry.ParentSchema().name.GetIdentifierName(), entry.SourceRelation());
  projection.read.from = relation + time_travel;
  auto* held = HoldTableRead(context, entry, table_info, projection, time_travel);
  held->MarkOpenedByTableScan(relation);
  auto data = BindTableScan(context, *held, entry, endpoint_);
  auto* narrowing = FederationArrowScanNarrowingOf(*data);
  const bool narrows = narrowing && table_info && held->DefersDataQuery();
  if (narrows) {
    held->SetTableRead(std::move(projection.read));
    narrowing->narrows = true;
  } else if (narrowing) {
    narrowing->unnarrowed = true;
  }
  data->projection_pushdown_enabled = narrows;
  bind_data = std::move(data);
  return NarrowableArrowScan(context, narrows ? narrowing : nullptr);
}

optional_ptr<FederationSchema> FederationCatalog::ListedSchema(const DiscoveredState& state,
                                                               const string& schema_name) {
  auto schema = state.schemas.find(schema_name);
  if (schema == state.schemas.end() || schema->second->Vanished()) {
    return nullptr;
  }
  return schema->second.get();
}

optional<FederationTableInfo> FederationCatalog::FindTableInfo(const string& schema_name,
                                                               const string& table_name) const {
  const auto state = State();
  const auto schema = state->schemas.find(schema_name);
  if (schema == state->schemas.end()) {
    return nullopt;
  }
  auto info = schema->second->TableInfo(table_name);
  if (info && info->columns.empty()) {
    schema->second->DeclareFromEngine(*info);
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
  if (schema == state->schemas.end()) {
    return nullptr;
  }
  return info.is_view ? schema->second->FindViewBacking(info.name) : schema->second->FindTable(info.name);
}

optional_idx FederationCatalog::DeclaredRowCount(const string& schema_name, const string& table_name) const {
  const auto state = State();
  const auto schema = state->schemas.find(schema_name);
  if (schema == state->schemas.end()) {
    return optional_idx();
  }
  const auto table = schema->second->TableInfo(table_name);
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
  QualifyEntry(info, ParentCatalog(), ParentSchema().name, name);
  info.internal = internal;
  auto declared = declared_;
  if (declared) {
    declared->columns.clear();
  }
  auto entry = make_uniq<FederationTableCatalogEntry>(ParentCatalog(), ParentSchema(), info, source_relation_,
                                                      std::move(declared));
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

static bool NestingDiffers(const LogicalType& declared, const LogicalType& arrived) {
  return declared.IsNested() != arrived.IsNested();
}

static string NestingRemedy() {
  return FederationSchemaChangedRemedy() + " Otherwise read the table through athena_query.";
}

static bool EngineRedeclares(const LogicalType& declared, const LogicalType& arrived, bool provisional,
                             bool nesting_differs) {
  return FederationEngineDeclaresZoned(declared, arrived) || (provisional && arrived != declared && !nesting_differs);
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

namespace {

enum class ArrivalVerdict { MATCHES, REDECLARED, WIDENED };

struct ArrivedTypes {
  vector<idx_t> redeclared;
  vector<idx_t> widened;
};

}

static ArrivalVerdict VerifyArrivedType(ClientContext& context, const string& relation,
                                        const ColumnDefinition& declared_column, const LogicalType& arrived,
                                        const ArrowSchema& field, bool adoptable, bool provisional) {
  const auto& declared = declared_column.Type();
  if (declared == arrived) {
    return ArrivalVerdict::MATCHES;
  }
  const bool nesting_differs = NestingDiffers(declared, arrived);
  if (adoptable && EngineRedeclares(declared, arrived, provisional, nesting_differs) &&
      WriterSpells(context, field, arrived)) {
    return ArrivalVerdict::REDECLARED;
  }
  if (FederationIntegerTypeDiffers(declared, arrived)) {
    return ArrivalVerdict::WIDENED;
  }
  if (provisional && nesting_differs) {
    throw FederationError<InvalidInputException>(
        FederationOperation::SCAN,
        "cannot read table '%s': column '%s' is declared %s but arrives as %s over Arrow IPC, a different "
        "nesting, which the catalog does not adopt. %s",
        relation, declared_column.Name().GetIdentifierName(), declared.ToString(), arrived.ToString(), NestingRemedy());
  }
  throw FederationError<InvalidInputException>(
      FederationOperation::SCAN,
      "cannot read table '%s' without pushdown: column '%s' is declared %s but arrives as %s over Arrow "
      "IPC. Write the query so the catalog pushes it down to Athena.",
      relation, declared_column.Name().GetIdentifierName(), declared.ToString(), arrived.ToString());
}

static ArrivedTypes VerifyArrival(ClientContext& context, const string& read, const ColumnList& declared_columns,
                                  ArrowScanFunctionData& arrow_data, const optional<FederationTableInfo>& info,
                                  bool adoptable) {
  const auto& wire_types = arrow_data.all_types;
  const auto& wire_names = arrow_data.arrow_table.GetNames();
  const auto declared_count = declared_columns.LogicalColumnCount();
  if (wire_types.size() != declared_count) {
    throw FederationError<InvalidInputException>(
        FederationOperation::SCAN,
        "cannot read table '%s' by column position: it is declared with %llu columns but Athena returned "
        "%llu",
        read, static_cast<unsigned long long>(declared_count), static_cast<unsigned long long>(wire_types.size()));
  }
  ArrivedTypes arrival;
  for (idx_t i = 0; i < declared_count; i++) {
    const auto& declared_column = declared_columns.GetColumn(LogicalIndex(i));
    if (i < wire_names.size()) {
      VerifyArrivedName(read, i, declared_column, wire_names[i]);
    }
    switch (VerifyArrivedType(context, read, declared_column, wire_types[i],
                              *arrow_data.schema_root.arrow_schema.children[i], adoptable, Provisional(info, i))) {
      case ArrivalVerdict::REDECLARED:
        arrival.redeclared.push_back(i);
        break;
      case ArrivalVerdict::WIDENED:
        arrival.widened.push_back(i);
        break;
      case ArrivalVerdict::MATCHES:
        break;
    }
  }
  return arrival;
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
    engine_confirmed_columns_.erase(column.Name().GetIdentifierName());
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

void FederationTableCatalogEntry::AdoptArrivedTypes(ClientContext& context, const vector<idx_t>& widened,
                                                    const vector<LogicalType>& arrived) {
  lock_guard<mutex> guard(resolve_lock_);
  AdoptEngineTypes(context, SourceRelation(), {}, widened, arrived);
  for (const auto index : widened) {
    const auto& column = GetColumns().GetColumn(LogicalIndex(index));
    if (column.Type() == arrived[index]) {
      engine_confirmed_columns_.insert(column.Name().GetIdentifierName());
    }
  }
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
  FEDERATION_LOG(context, FederationMessage(FederationOperation::SCAN, "%s %s could not be declared from the engine"),
                 Kind(), SourceRelation());
  throw FederationError<CatalogException>(FederationOperation::SCAN, reason);
}

std::unique_lock<std::timed_mutex> FederationTableCatalogEntry::LockDiscovery(ClientContext& context) {
  return FederationLockInterruptibly(discovery_lock_, context);
}

void FederationTableCatalogEntry::DeclareColumnsFromEngine(ClientContext& context,
                                                           optional_ptr<const BoundAtClause> at_clause) {
  unique_ptr<FunctionData> bind_data;
  ScanDeclaringEngineColumns(context, bind_data, at_clause, DeclaredInfo());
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

case_insensitive_set_t FederationTableCatalogEntry::ConfirmedEngineColumns() {
  lock_guard<mutex> guard(resolve_lock_);
  return engine_confirmed_columns_;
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
  carried.confirmed_columns = engine_confirmed_columns_;
  if (!differs && !carried.confirmed && carried.confirmed_columns.empty()) {
    return optional<FederationCarriedTypes>();
  }
  return carried;
}

namespace {

struct CarriedMatch {
  vector<idx_t> changing;
  vector<LogicalType> arrived;
  case_insensitive_set_t confirmed_columns;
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
        if (carried.confirmed_columns.count(theirs.name)) {
          match.confirmed_columns.insert(glue.name);
        }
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
  engine_confirmed_columns_ = match.confirmed_columns;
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
  auto& federation = ParentCatalog().Cast<FederationCatalog>();
  try {
    if (federation.Source().ProvidesTableScan(context)) {
      return federation.Source().ProvideTableScan(context, ParentSchema().name.GetIdentifierName(), relation, *this,
                                                  bind_data, at_clause);
    }
    auto function =
        federation.TableScanFunction(context, *this, info, FederationTimeTravelClause(at_clause), bind_data);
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
    const bool provisional = Provisional(info, column.Logical().index);
    const bool nesting_differs = NestingDiffers(column.Type(), arrived.back());
    if (EngineRedeclares(column.Type(), arrived.back(), provisional, nesting_differs)) {
      redeclared.push_back(column.Logical().index);
    } else if (FederationIntegerTypeDiffers(column.Type(), arrived.back())) {
      widened.push_back(column.Logical().index);
    } else if (provisional && nesting_differs) {
      FEDERATION_LOG(context,
                     FederationMessage(FederationOperation::SCAN,
                                       "column %s of %s is %s in the catalog entry and %s at the engine, a different "
                                       "nesting, so the entry keeps Glue's type. %s"),
                     column.Name().GetIdentifierName().c_str(), SourceRelation().c_str(),
                     column.Type().ToString().c_str(), arrived.back().ToString().c_str(), NestingRemedy().c_str());
    }
  }
  AdoptEngineTypes(context, SourceRelation(), redeclared, widened, arrived);
  for (const auto& column : GetColumns().Logical()) {
    const auto& name = column.Name().GetIdentifierName();
    const auto found = discovered.find(name);
    engine_confirmed_columns_.erase(name);
    if (found != discovered.end() && found->second == column.Type()) {
      engine_confirmed_columns_.insert(name);
    }
  }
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
    RefuseSnapshotOfView(info);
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
  const auto& declared_columns = GetColumns();
  TableFunction function;
  try {
    function = federation.TableScanFunction(context, *this, info, time_travel, bind_data);
  } catch (FederationExecutionEnded&) {
    if (typing) {
      typing_read_failed_.store(true, std::memory_order_release);
    }
    throw;
  }
  const string read = relation + time_travel;

  auto& arrow_data = bind_data->Cast<ArrowScanFunctionData>();
  const auto& wire_types = arrow_data.all_types;
  lock_guard<mutex> guard(resolve_lock_);
  const auto arrival = VerifyArrival(context, read, declared_columns, arrow_data, info, !engine_types_adopted_);
  AdoptEngineTypes(context, read, arrival.redeclared, arrival.widened, wire_types);
  ConfirmArrivedTypes(wire_types, !FederationStreamResultOf(FederationArrowScanHandle(arrow_data)).HasDeclaredSchema());
  return function;
}

void FederationTableCatalogEntry::RefuseSnapshotOfView(const optional<FederationTableInfo>& info) const {
  if (!source_relation_.empty() || (info && info->is_view)) {
    throw FederationError<BinderException>(
        FederationOperation::QUERY,
        "%s is a view and has no snapshots to read at a version or a time. Name the Iceberg table the "
        "view reads instead.",
        SourceRelation());
  }
}

void FederationTableCatalogEntry::ConfirmArrivedTypes(const vector<LogicalType>& wire_types, bool stream_types_seen) {
  for (const auto& column : GetColumns().Logical()) {
    const auto& name = column.Name().GetIdentifierName();
    engine_confirmed_columns_.erase(name);
    if (column.Type() == wire_types[column.Logical().index]) {
      engine_confirmed_columns_.insert(name);
    }
  }
  if (stream_types_seen) {
    stream_types_seen_.store(true, std::memory_order_release);
    typing_read_failed_.store(false, std::memory_order_release);
  }
}

namespace {
thread_local const FederationSchemaScanScope::Entries* scan_scope = nullptr;
}

FederationSchemaScanScope::FederationSchemaScanScope(const Entries& accepted) : previous_(scan_scope) {
  scan_scope = &accepted;
}

FederationSchemaScanScope::~FederationSchemaScanScope() { scan_scope = previous_; }

const FederationSchemaScanScope::Entries* FederationSchemaScanScope::Current() { return scan_scope; }

namespace {
thread_local const string* table_scan_scope = nullptr;
}

FederationTableScanScope::FederationTableScanScope(const string& table_name) : previous_(table_scan_scope) {
  table_scan_scope = &table_name;
}

FederationTableScanScope::~FederationTableScanScope() { table_scan_scope = previous_; }

const string* FederationTableScanScope::Current() { return table_scan_scope; }

thread_local bool resolving_lookup_scope = false;

FederationResolvingLookupScope::FederationResolvingLookupScope(bool resolving) : previous_(resolving_lookup_scope) {
  resolving_lookup_scope = resolving;
}

FederationResolvingLookupScope::~FederationResolvingLookupScope() { resolving_lookup_scope = previous_; }

bool FederationResolvingLookupScope::Active() { return resolving_lookup_scope; }

namespace {
thread_local unordered_set<string> declines_logged;
thread_local bool declines_armed = false;
}

bool FederationDeclineLog::First(const string& message) { return declines_logged.insert(message).second; }

void FederationDeclineLog::Arm() { declines_armed = true; }

bool FederationDeclineLog::Armed() { return declines_armed; }

void FederationDeclineLog::Reset() {
  declines_logged.clear();
  declines_armed = false;
}

void FederationCatalog::ScanSchemas(ClientContext& context, std::function<void(SchemaCatalogEntry&)> callback) {
  ScanSchemas(context, std::move(callback), true);
}

void FederationCatalog::ScanSchemas(ClientContext& context, std::function<void(SchemaCatalogEntry&)> callback,
                                    bool skip_refused) {
  hook_pinned_schema = DConstants::INVALID_INDEX;
  if (const auto scope = FederationSchemaScanScope::Current()) {
    for (auto& entry : *scope) {
      if (&entry.get().catalog == this) {
        callback(entry.get());
      }
    }
    return;
  }
  optional_ptr<Transaction> transaction;
  if (context.transaction.HasActiveTransaction()) {
    transaction = &Transaction::Get(context, GetAttached());
  }
  auto state = PinStateForScan(transaction, context, skip_refused);
  if (!state) {
    return;
  }
  auto cache = lazy_listing_ ? FederationMetadataCache::Of(context, *this) : nullptr;
  if (!state->complete ||
      (cache && (!cache->HasListed(DATABASES_LISTED_KEY) || cache->HasListed(DATABASES_REFUSED_KEY)))) {
    if (!CompleteListing(context, state->complete, cache, skip_refused)) {
      return;
    }
    if (cache) {
      cache->MarkListed(DATABASES_LISTED_KEY);
    }
    state = PinState(transaction, &context);
  }
  for (auto& schema : state->schema_order) {
    if (!schema.get().Vanished()) {
      callback(schema.get());
    }
  }
}

namespace {

constexpr idx_t READ_AHEAD_AT_DUE_SCHEMA = 2;

class FederationReadAheadState : public ClientContextState {
 public:
  static string StateKey(const FederationCatalog& catalog) {
    return "athena_read_ahead\n" + std::to_string(catalog.GetAttached().oid);
  }
  mutex lock;
  idx_t query = DConstants::INVALID_INDEX;
  idx_t reached = 0;
  bool filtered = false;
  bool done = false;
};

}

bool FederationCatalog::TrackReadAhead(ClientContext& context, bool filtered) {
  if (!context.transaction.HasActiveTransaction()) {
    return false;
  }
  const auto query = context.transaction.GetActiveQuery();
  auto state =
      context.registered_state->GetOrCreate<FederationReadAheadState>(FederationReadAheadState::StateKey(*this));
  lock_guard<mutex> guard(state->lock);
  if (query != state->query) {
    state->query = query;
    state->reached = 0;
    state->filtered = false;
    state->done = false;
  }
  if (filtered) {
    state->filtered = true;
    return false;
  }
  if (state->filtered || state->done || ++state->reached < READ_AHEAD_AT_DUE_SCHEMA) {
    return false;
  }
  state->done = true;
  return true;
}

void FederationCatalog::NoteFilteredScan(ClientContext& context) { TrackReadAhead(context, true); }

namespace {

class FederationListingTask : public AsyncTask {
 public:
  FederationListingTask(ClientContext& context, shared_ptr<FederationSchema> schema,
                        shared_ptr<FederationMetadataCache> cache, idx_t throttles_before)
      : context_(context), schema_(std::move(schema)), cache_(std::move(cache)), throttles_before_(throttles_before) {}

  void Execute() override {
    FederationThrowIfInterrupted(&context_);
    if (FederationThrottleTally::Count(context_) != throttles_before_) {
      return;
    }
    schema_->ListForScan(context_, cache_.get());
  }

 private:
  ClientContext& context_;
  shared_ptr<FederationSchema> schema_;
  shared_ptr<FederationMetadataCache> cache_;
  idx_t throttles_before_;
};

}

vector<shared_ptr<FederationSchema>> FederationCatalog::ListingsDue(ClientContext& context,
                                                                    optional_ptr<FederationMetadataCache> cache) {
  auto state = PinState(&Transaction::Get(context, GetAttached()), &context);
  vector<shared_ptr<FederationSchema>> pending;
  for (auto& schema : state->schema_order) {
    auto& entry = schema.get();
    if (!entry.Vanished() && entry.ListingDue(cache)) {
      pending.push_back(state->schemas.at(entry.name.GetIdentifierName()));
    }
  }
  return pending;
}

void FederationCatalog::ReadListingsAhead(ClientContext& context) {
  const auto limit = FederationUIntSetting(&context, FederationSettingName::METADATA_CONCURRENCY,
                                           FEDERATION_DEFAULT_METADATA_CONCURRENCY);
  if (limit <= 1 || !TrackReadAhead(context, false)) {
    return;
  }
  auto cache = FederationMetadataCache::Of(context, *this);
  auto pending = ListingsDue(context, cache.get());
  if (pending.size() <= 1) {
    return;
  }
  const auto at_once = MinValue<idx_t>(limit, pending.size());
  FEDERATION_LOG(
      context,
      FederationMessage(FederationOperation::NONE, "listing the tables of %llu databases of %s, %llu at a time"),
      static_cast<unsigned long long>(pending.size()), endpoint_, static_cast<unsigned long long>(at_once));
  const auto throttles = FederationThrottleTally::Count(context);
  AsyncTaskQueue queue(context, at_once);
  try {
    for (auto& schema : pending) {
      queue.Submit(AsyncTaskRequest(make_uniq<FederationListingTask>(context, schema, cache, throttles), 0));
    }
  } catch (...) {
    queue.Close();
    throw;
  }
  queue.Close();
  if (FederationThrottleTally::Count(context) != throttles) {
    FEDERATION_LOG(context,
                   FederationMessage(FederationOperation::NONE,
                                     "a metadata call of %s was throttled, so the databases still due are listed one "
                                     "at a time as the scan reaches them"),
                   endpoint_);
  }
}

bool FederationCatalog::ListingComplete() const { return State()->complete; }

shared_ptr<const FederationCatalog::DiscoveredState> FederationCatalog::PinStateForScan(
    optional_ptr<Transaction> transaction, ClientContext& context, bool skip_refused) {
  auto cache = lazy_listing_ && skip_refused ? FederationMetadataCache::Of(context, *this) : nullptr;
  if (cache && cache->HasListed(DATABASES_REFUSED_KEY)) {
    return nullptr;
  }
  try {
    return PinState(transaction, &context);
  } catch (std::exception& ex) {
    FederationRethrowFatal(ex);
    if (!skip_refused || !lazy_listing_ || !source_->RefusesListing(ex)) {
      throw;
    }
    if (!CompleteListing(context, true, cache, true)) {
      return nullptr;
    }
    if (cache) {
      cache->MarkListed(DATABASES_LISTED_KEY);
    }
    return PinState(transaction, &context);
  }
}

optional_ptr<SchemaCatalogEntry> FederationCatalog::SchemaWithOid(ClientContext& context, idx_t oid,
                                                                  bool skip_refused) {
  optional_ptr<Transaction> transaction;
  if (context.transaction.HasActiveTransaction()) {
    transaction = &Transaction::Get(context, GetAttached());
  }
  const auto state = PinStateForScan(transaction, context, skip_refused);
  if (!state) {
    return nullptr;
  }
  for (auto& schema : state->schema_order) {
    if (schema.get().oid == oid) {
      return schema.get();
    }
  }
  return nullptr;
}

optional_ptr<SchemaCatalogEntry> FederationCatalog::ResolveNamedSchema(ClientContext& context, const string& name) {
  EntryLookupInfo lookup(CatalogType::SCHEMA_ENTRY, QualifiedName(Identifier(name)));
  return LookupSchema(CatalogTransaction(*this, context), lookup, OnEntryNotFound::RETURN_NULL);
}

optional_ptr<SchemaCatalogEntry> FederationCatalog::ResolveNamedSchemaForScan(ClientContext& context,
                                                                              const string& name) {
  optional_ptr<Transaction> transaction;
  if (context.transaction.HasActiveTransaction()) {
    transaction = &Transaction::Get(context, GetAttached());
  }
  auto cache = lazy_listing_ ? FederationMetadataCache::Of(context, *this) : nullptr;
  const string missing_key = "missing database for scan\n" + name;
  if (cache && (cache->HasListed(DATABASES_REFUSED_KEY) ||
                (!ClearPending() && cache->HasListed(missing_key) && !ListedSchema(*State(), name)))) {
    return nullptr;
  }
  try {
    return ResolveNamedSchema(context, name);
  } catch (std::exception& ex) {
    FederationRethrowFatal(ex);
    if (!source_->RefusesListing(ex)) {
      throw;
    }
    const bool listed = !ClearPending() && cache && cache->HasListed(DATABASES_LISTED_KEY);
    if (!listed && !CompleteListing(context, true, cache, true)) {
      return nullptr;
    }
    if (cache && !listed) {
      cache->MarkListed(DATABASES_LISTED_KEY);
    }
    auto schema = ListedSchema(*PinState(transaction, &context), name);
    if (!schema && cache) {
      cache->MarkListed(missing_key);
    }
    return schema.get();
  }
}

bool FederationCatalog::RememberRefusedListing(ClientContext& context, const std::exception& ex,
                                               optional_ptr<FederationMetadataCache> cache) {
  FederationRethrowFatal(ex);
  if (!source_->RefusesListing(ex)) {
    return false;
  }
  const bool promoted = FederationLogWarning(
      context, FederationMessage(FederationOperation::NONE,
                                 StringUtil::Format("catalog \"%s\" is left out of catalog-wide listings: %s",
                                                    GetName().GetIdentifierName(), FederationLogFailure(ex))));
  if (promoted) {
    return false;
  }
  if (cache) {
    cache->MarkListed(DATABASES_REFUSED_KEY);
  }
  return true;
}

#if defined(FEDERATION_DUCKDB_SCHEMAS_FOR_SCAN)
namespace {

bool IsNameOperand(const Expression& expr) {
  if (ExpressionFilter::IsSimpleFilterColumnRef(expr)) {
    return true;
  }
  if (expr.GetExpressionClass() != ExpressionClass::BOUND_FUNCTION) {
    return false;
  }
  auto& function = expr.Cast<BoundFunctionExpression>();
  return function.Function().GetName() == "lower" && function.GetChildren().size() == 1 &&
         ExpressionFilter::IsSimpleFilterColumnRef(*function.GetChildren()[0]);
}

}

bool FederationTryGetNameEquality(optional_ptr<const TableFilter> filter, string& name) {
  if (!filter) {
    return false;
  }
  auto& expr = *ExpressionFilter::GetExpressionFilter(*filter, "FederationTryGetNameEquality").expr;
  if (!BoundComparisonExpression::IsComparison(expr) || expr.GetExpressionType() != ExpressionType::COMPARE_EQUAL) {
    return false;
  }
  auto& comparison = expr.Cast<BoundFunctionExpression>();
  auto& left = BoundComparisonExpression::Left(comparison);
  auto& right = BoundComparisonExpression::Right(comparison);
  optional_ptr<const Expression> constant;
  if (IsNameOperand(left) && right.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
    constant = right;
  } else if (IsNameOperand(right) && left.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
    constant = left;
  } else {
    return false;
  }
  auto& value = constant->Cast<BoundConstantExpression>().GetValue();
  if (value.IsNull() || value.type().id() != LogicalTypeId::VARCHAR) {
    return false;
  }
  name = StringValue::Get(value);
  return true;
}

bool FederationTryGetIntegerEquality(optional_ptr<const TableFilter> filter, int64_t& value) {
  if (!filter) {
    return false;
  }
  auto& expr = *ExpressionFilter::GetExpressionFilter(*filter, "FederationTryGetIntegerEquality").expr;
  if (!BoundComparisonExpression::IsComparison(expr) || expr.GetExpressionType() != ExpressionType::COMPARE_EQUAL) {
    return false;
  }
  auto& comparison = expr.Cast<BoundFunctionExpression>();
  auto& left = BoundComparisonExpression::Left(comparison);
  auto& right = BoundComparisonExpression::Right(comparison);
  optional_ptr<const Expression> constant;
  if (ExpressionFilter::IsSimpleFilterColumnRef(left) &&
      right.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
    constant = right;
  } else if (ExpressionFilter::IsSimpleFilterColumnRef(right) &&
             left.GetExpressionClass() == ExpressionClass::BOUND_CONSTANT) {
    constant = left;
  } else {
    return false;
  }
  auto& constant_value = constant->Cast<BoundConstantExpression>().GetValue();
  if (constant_value.IsNull()) {
    return false;
  }
  if (!constant_value.type().IsIntegral()) {
    return false;
  }
  const auto bigint = constant_value.DefaultTryCastAs(LogicalType::BIGINT);
  if (!bigint) {
    return false;
  }
  value = bigint->GetValue<int64_t>();
  return true;
}

vector<reference<SchemaCatalogEntry>> FederationCatalog::GetSchemasForScan(ClientContext& context,
                                                                           const SchemaScanFilters& filters) {
  hook_pinned_schema = DConstants::INVALID_INDEX;
  if (FederationSchemaScanScope::Current()) {
    return Catalog::GetSchemasForScan(context, filters);
  }
  if (filters.GetSchemaName() || filters.GetSchemaOid()) {
    NoteFilteredScan(context);
  }
  string name;
  int64_t oid;
  vector<reference<SchemaCatalogEntry>> result;
  const bool lazy = lazy_listing_ || !ListingComplete();
  if (lazy && FederationTryGetIntegerEquality(filters.GetSchemaOid(), oid)) {
    if (oid < 0) {
      return result;
    }
    if (auto schema = SchemaWithOid(context, NumericCast<idx_t>(oid))) {
      if (filters.Accepts(context, *schema)) {
        result.push_back(*schema);
        hook_pinned_schema = schema->oid;
      }
    }
    return result;
  }
  if (!lazy || filters.GetSchemaOid() || !FederationTryGetNameEquality(filters.GetSchemaName(), name)) {
    return Catalog::GetSchemasForScan(context, filters);
  }
  if (!FederationSchemaNameLookable(name)) {
    return result;
  }
  if (auto schema = ResolveNamedSchema(context, name)) {
    if (filters.Accepts(context, *schema)) {
      result.push_back(*schema);
      hook_pinned_schema = schema->oid;
    }
  }
  return result;
}
#endif

static shared_ptr<FederationCatalog::DiscoveredState> MergeFullListing(const FederationCatalog::DiscoveredState& held,
                                                                       const FederationCatalog::DiscoveredState& full,
                                                                       bool refresh) {
  auto merged = make_shared_ptr<FederationCatalog::DiscoveredState>(full);
  merged->complete = full.complete;
  merged->schema_order.clear();
  for (auto& schema : full.schema_order) {
    const auto& name = schema.get().name.GetIdentifierName();
    auto known = held.schemas.find(name);
    if (known != held.schemas.end() && !known->second->Vanished()) {
      merged->schemas[name] = known->second;
      merged->schema_order.push_back(*known->second);
    } else {
      merged->schema_order.push_back(schema);
    }
  }
  for (auto& schema : held.schema_order) {
    const auto& name = schema.get().name.GetIdentifierName();
    if (merged->schemas.find(name) != merged->schemas.end()) {
      continue;
    }
    if (refresh && !DefaultSchemaGenerator::IsDefaultSchema(schema.get().name)) {
      schema.get().MarkVanished();
    }
    merged->schemas[name] = held.schemas.at(name);
    merged->schema_order.push_back(schema);
  }
  merged->text_form_columns.insert(held.text_form_columns.begin(), held.text_form_columns.end());
  for (const auto& origin : held.schema_origins) {
    merged->schema_origins.emplace(origin.first, origin.second);
  }
  return merged;
}

bool FederationCatalog::CompleteListing(ClientContext& context, bool refresh,
                                        optional_ptr<FederationMetadataCache> cache, bool skip_refused) {
  auto waiting = LockRediscovery(context);
  if (skip_refused && cache && cache->HasListed(DATABASES_REFUSED_KEY)) {
    return false;
  }
  if (State()->complete && !refresh && !ClearPending()) {
    return true;
  }
  try {
    if (ClearPending()) {
      ReadListingLocked(
          context, [&] { return source_->ListAll(*this, context); }, false);
    } else {
      auto full = source_->ListAll(*this, context);
      lock_guard<mutex> guard(state_lock_);
      state_ = MergeFullListing(*state_, *full, true);
    }
  } catch (std::exception& ex) {
    if (!skip_refused || !RememberRefusedListing(context, ex, cache)) {
      throw;
    }
    return false;
  }
  FEDERATION_LOG(context, FederationMessage(FederationOperation::NONE, "read the full listing of %s, %llu schemas"),
                 endpoint_, static_cast<unsigned long long>(State()->schemas.size()));
  if (cache) {
    cache->UnmarkListed(DATABASES_REFUSED_KEY);
  }
  return true;
}

CatalogEntryLookup FederationCatalog::DefaultLookupEntry(CatalogTransaction transaction,
                                                         const EntryLookupInfo& lookup_info) {
  if (lookup_info.GetAtClause() && !SupportsTimeTravel()) {
    return {nullptr, nullptr, ErrorData(BinderException("Catalog type does not support time travel"))};
  }
  auto& full_path = lookup_info.GetQualifiedName().Path();
  vector<Identifier> schema_path(full_path.begin(), full_path.end() - 1);
  auto schema_lookup = EntryLookupInfo::SchemaLookup(lookup_info, std::move(schema_path));
  auto schema_entry = LookupSchema(transaction, schema_lookup, OnEntryNotFound::RETURN_NULL);
  if (!schema_entry) {
    return {nullptr, nullptr, ErrorData()};
  }
  return {schema_entry, schema_entry->LookupEntry(transaction, lookup_info), ErrorData()};
}

string FederationCatalog::MissingDatabaseKey(const string& database_name) {
  return "missing database\n" + database_name;
}

bool FederationCatalog::UsesRegularLookup(CatalogTransaction transaction, const EntryLookupInfo& lookup_info) {
  const auto& database_name = lookup_info.GetSchema().GetIdentifierName();
  const auto& catalog_name = lookup_info.GetCatalog();
  if (lookup_info.GetCatalogType() != CatalogType::TABLE_ENTRY || !transaction.context || database_name.empty() ||
      lookup_info.GetAtClause() || lookup_info.GetQualifiedName().Path().size() > 3 ||
      (!catalog_name.empty() &&
       !StringUtil::CIEquals(catalog_name.GetIdentifierName(), GetName().GetIdentifierName())) ||
      DefaultSchemaGenerator::IsDefaultSchema(lookup_info.GetSchema())) {
    return true;
  }
  const auto state = State();
  if (state->complete || ListedSchema(*state, database_name)) {
    return true;
  }
  auto cache = FederationMetadataCache::Of(*transaction.context, *this);
  return cache && cache->HasListed(MissingDatabaseKey(database_name));
}

CatalogEntryLookup FederationCatalog::TryLookupEntryInternal(CatalogTransaction transaction,
                                                             const EntryLookupInfo& lookup_info) {
  if (UsesRegularLookup(transaction, lookup_info)) {
    return DefaultLookupEntry(transaction, lookup_info);
  }
  const auto& database_name = lookup_info.GetSchema().GetIdentifierName();
  auto& context = *transaction.context;
  DiscoveredState provisional;
  if (!source_->ProvisionalSchema(*this, context, database_name, provisional) || provisional.schema_order.empty()) {
    return DefaultLookupEntry(transaction, lookup_info);
  }
  auto& schema = provisional.schema_order.front().get();
  const auto& table_name = lookup_info.GetEntryIdentifier().GetIdentifierName();
  FederationTableAdmissions::AdmitEarlierMiss(context, table_name, nullptr, true);
  auto entry = FederationNameFitsMetadataCall(table_name) ? schema.LookupOne(context, table_name) : nullptr;
  if (!entry) {
    return DefaultLookupEntry(transaction, lookup_info);
  }
  {
    auto waiting = LockRediscovery(context);
    AdmitSchema(provisional, schema.name.GetIdentifierName());
  }
  auto admitted = ListedSchema(*PinState(transaction.transaction, transaction.context), database_name);
  if (admitted.get() != &schema) {
    return DefaultLookupEntry(transaction, lookup_info);
  }
  CatalogEntryLookup result{admitted.get(), nullptr, ErrorData()};
  result.entry = static_cast<SchemaCatalogEntry&>(*admitted).LookupEntry(transaction, lookup_info);
  return result;
}

bool FederationCatalog::ResolveLazySchema(CatalogTransaction transaction, const string& schema_name) {
  if (!transaction.context) {
    return false;
  }
  auto& context = *transaction.context;
  auto waiting = LockRediscovery(context);
  if (auto listed = ListedSchema(*State(), schema_name); listed && listed->Lazy()) {
    return true;
  }
  auto cache = FederationMetadataCache::Of(context, *this);
  if (cache && cache->HasListed(MissingDatabaseKey(schema_name))) {
    return false;
  }
  DiscoveredState resolved;
  if (!source_->ResolveSchema(*this, context, schema_name, resolved)) {
    if (cache) {
      cache->MarkListed(MissingDatabaseKey(schema_name));
    }
    return false;
  }
  auto listed = resolved.schemas.find(schema_name);
  if (listed == resolved.schemas.end()) {
    return false;
  }
  AdmitSchema(resolved, listed->first);
  return true;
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
  return schema == state.schemas.end() || (!schema->second->Lazy() && !schema->second->HasTables());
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
      if (lazy_listing_ && transaction.context && HasMainDatabase(transaction)) {
        state = PinState(transaction.transaction, transaction.context);
        entry = ListedSchema(*state, schema_name);
      } else if (const auto selected = SelectedDefaultSchema(transaction.context)) {
        if (auto mapped = ListedSchema(*state, selected->GetIdentifierName())) {
          entry = mapped;
        }
      }
    }
    if (!entry && !DefaultSchemaGenerator::IsDefaultSchema(schema_path[0])) {
      entry = ResolveMissingSchema(transaction, schema_name, state);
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

optional_ptr<FederationSchema> FederationCatalog::ResolveMissingSchema(CatalogTransaction transaction,
                                                                       const string& schema_name,
                                                                       shared_ptr<const DiscoveredState>& state) {
  const bool resolved = lazy_listing_ || !state->complete ? ResolveLazySchema(transaction, schema_name)
                                                          : RelistForSchema(transaction, schema_name);
  if (!resolved) {
    return nullptr;
  }
  state = PinState(transaction.transaction, transaction.context);
  return ListedSchema(*state, schema_name);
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
                   endpoint_, schema_name, FederationLogFailure(ex));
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
  if (held != state_->schemas.end() && !held->second->Vanished() && held->second->Lazy()) {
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

bool FederationCatalog::HasDatabaseOnSearchPath(ClientContext& context) const {
  const auto state = State();
  const auto is_database = [&](const Identifier& schema) {
    return !(schema == DEFAULT_SCHEMA) || !PlaceholderSchema(*state, schema.GetIdentifierName());
  };
  const auto selected = SelectedDefaultSchema(&context);
  if (selected && is_database(*selected)) {
    return true;
  }
  const auto schemas = ClientData::Get(context).catalog_search_path->GetSchemasForCatalog(GetName());
  return std::any_of(schemas.begin(), schemas.end(), is_database);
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

void FederationCatalog::RefreshAfterDdl(ClientContext& context, const FederationDdlTable& ddl_table) {
  auto waiting = LockRediscovery(context);
  ReadListingLocked(
      context, [&] { return ClearPending() ? source_->Relist(*this, context) : ListingAfterDdl(context, ddl_table); },
      true, true, &ddl_table);
}

shared_ptr<const FederationCatalog::DiscoveredState> FederationCatalog::ListingAfterDdl(
    ClientContext& context, const FederationDdlTable& ddl_table) {
  const auto previous = State();
  const auto schema_name = ddl_table.name.Schema().GetIdentifierName();
  const auto held = ListedSchema(*previous, schema_name);
  if (ddl_table.name.Name().empty() || !held || !held->Lazy()) {
    auto relisted = make_shared_ptr<DiscoveredState>(*source_->Relist(*this, context));
    for (auto& slot : relisted->schemas) {
      const auto loaded = previous->schemas.find(slot.first);
      if (loaded == previous->schemas.end() || !slot.second->Lazy() || !loaded->second->Lazy() ||
          !loaded->second->IsLoaded() || loaded->second->Vanished() || StringUtil::CIEquals(slot.first, schema_name)) {
        continue;
      }
      ReplaceInSchemaOrder(*relisted, *slot.second, *loaded->second);
      slot.second = loaded->second;
    }
    return relisted;
  }
  auto fresh = MakeSchema(held->name.GetIdentifierName());
  fresh->CopyLoadersFrom(*held);
  auto refreshed = make_shared_ptr<DiscoveredState>(*previous);
  ReplaceInSchemaOrder(*refreshed, *held, *fresh);
  refreshed->schemas[schema_name] = std::move(fresh);
  return refreshed;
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
