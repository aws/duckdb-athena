// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <condition_variable>
#include <exception>
#include <mutex>

#include "diagnostics/failure.hpp"
#include "diagnostics/log.hpp"
#include "duckdb.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/view_catalog_entry.hpp"
#include "duckdb/catalog/catalog_set.hpp"
#include "duckdb/catalog/standard_entry.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/execution/physical_operator.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/parser/qualified_name.hpp"
#include "duckdb/parser/query_node.hpp"
#include "duckdb/planner/operator/logical_create_table.hpp"
#include "duckdb/planner/operator/logical_delete.hpp"
#include "duckdb/planner/operator/logical_insert.hpp"
#include "duckdb/planner/operator/logical_merge_into.hpp"
#include "duckdb/planner/operator/logical_update.hpp"
#include "duckdb/storage/table_storage_info.hpp"
#include "engine/metadata_cache.hpp"
#include "engine/type_recovery.hpp"
#include "engine/write.hpp"
#include "source/dialect/dialect.hpp"

namespace duckdb {

class BoundAtClause;
class Binder;
struct DBConfig;

void FederationRefuseIfReadOnly(const Catalog& catalog, StatementType type);

struct FederationColumnInfo {
  string name;
  LogicalType type;
  bool text_requested = false;
};

bool FederationTryResolveDeclared(LogicalType& type, ClientContext& context);

struct FederationSchemaOrigin {
  string remote_catalog;
  string remote_database;
};

bool FederationEngineDeclaresZoned(const LogicalType& declared, const LogicalType& arrived);

inline bool FederationIntegerTypeDiffers(const LogicalType& planned, const LogicalType& arrived) {
  return planned != arrived && planned.IsIntegral() && arrived.IsIntegral();
}

constexpr const char* FEDERATION_CLEAR_CACHE_REMEDY = "CALL athena_clear_cache(), then run the query again.";

inline string FederationSchemaChangedRemedy() {
  return string("If the table's schema changed, ") + FEDERATION_CLEAR_CACHE_REMEDY;
}

struct FederationTableInfo {
  string name;
  vector<FederationColumnInfo> columns;
  string declared_namespace;
  optional_idx row_count;
  bool is_view = false;
  bool iceberg = false;
  bool engine_declared = false;
};

struct FederationCarriedTypes {
  FederationTableInfo declared;
  vector<LogicalType> types;
  bool stream_types_seen = false;
  bool confirmed = false;
  case_insensitive_set_t confirmed_columns;

  bool AgreesWithDeclared(const case_insensitive_map_t<LogicalType>& columns) const;
};

bool FederationDeclaresProvisionally(const FederationTableInfo& table, const FederationColumnInfo& column);

bool FederationDeclaresProvisionally(const FederationTableInfo& table);

bool FederationDeclaresUnconfirmed(const FederationTableInfo& table, const FederationColumnInfo& column);

case_insensitive_map_t<LogicalType> FederationResolvedDeclaredTypes(ClientContext& context, const ColumnList& columns);

bool FederationDeclaresGlueMirroredType(const case_insensitive_map_t<LogicalType>& declared);

void FederationDeclareFromEngine(FederationTableInfo& info, vector<FederationColumnInfo> columns);

const char* FederationRelationKind(bool is_view);

class FederationTableCatalogEntry : public TableCatalogEntry {
 public:
  FederationTableCatalogEntry(Catalog& catalog, SchemaCatalogEntry& schema, CreateTableInfo& info,
                              string source_relation = string(),
                              optional<FederationTableInfo> declared = optional<FederationTableInfo>())
      : TableCatalogEntry(catalog, schema, info),
        columns(info.columns.Copy()),
        declared_(std::move(declared)),
        source_relation_(std::move(source_relation)) {}

  string SourceRelation() const { return source_relation_.empty() ? name.GetIdentifierName() : source_relation_; }

  optional<FederationTableInfo> DeclaredInfo() const;

  bool MarkedIceberg() const;

  bool SupportsSnapshots() const;

  FederationTableCatalogEntry& SnapshotEntry(const string& time_travel);

  void ResolveDeclaredTypes(ClientContext& context);

  void AdoptDiscoveredEngineTypes(ClientContext& context,
                                  const std::function<case_insensitive_map_t<LogicalType>()>& discover);

  void AdoptArrivedTypes(ClientContext& context, const vector<idx_t>& widened, const vector<LogicalType>& arrived);

  void AdoptEngineColumns(ClientContext& context, const vector<string>& names, const vector<LogicalType>& types,
                          case_insensitive_set_t text_columns = {});

  vector<FederationColumnInfo> ColumnInfos() const;

  void DeclareColumnsFromEngine(ClientContext& context, optional_ptr<const BoundAtClause> at_clause = nullptr);

  void TypeColumnsFromEngine(ClientContext& context);

  bool HasEngineTypes();

  case_insensitive_set_t ConfirmedEngineColumns();

  optional<FederationCarriedTypes> Carry();

  void AdoptCarried(ClientContext& context, const FederationCarriedTypes& carried);

  bool Undeclared() const { return GetColumns().LogicalColumnCount() == 0; }

  bool StreamTypesSeen() const { return stream_types_seen_.load(std::memory_order_acquire); }
  bool TypingReadFailed() const { return typing_read_failed_.load(std::memory_order_acquire); }
  bool AwaitsEngineTypes() { return AwaitsEngineTypes(DeclaredInfo()); }
  bool AwaitsNestedEngineTypes();

  const ColumnList& GetColumns() const override { return *current_columns_.load(std::memory_order_acquire); }
  unique_ptr<BaseStatistics> GetStatistics(ClientContext&, column_t) override { return nullptr; }
  TableFunction GetScanFunction(ClientContext& context, unique_ptr<FunctionData>& bind_data) override;
  TableFunction GetScanFunction(ClientContext& context, unique_ptr<FunctionData>& bind_data,
                                const EntryLookupInfo& lookup_info) override;
  virtual_column_map_t GetVirtualColumns() const override { return virtual_column_map_t{}; }
  vector<column_t> GetRowIdColumns() const override { return vector<column_t>{}; }
  TableStorageInfo GetStorageInfo(ClientContext& context) override;
  DataTable& GetStorage() override {
    throw FederationError<NotImplementedException>(FederationOperation::SCAN, "an Athena table has no local storage");
  }

 private:
  bool AwaitsEngineTypes(const optional<FederationTableInfo>& info);
  void RefuseSnapshotOfView(const optional<FederationTableInfo>& info) const;
  void AdoptEngineTypes(ClientContext& context, const string& relation, const vector<idx_t>& redeclared,
                        const vector<idx_t>& widened, const vector<LogicalType>& arrived);
  void ConfirmArrivedTypes(const vector<LogicalType>& wire_types, bool stream_types_seen);
  const char* Kind() const;
  std::unique_lock<std::timed_mutex> LockDiscovery(ClientContext& context);
  optional<TableFunction> ScanDeclaringEngineColumns(ClientContext& context, unique_ptr<FunctionData>& bind_data,
                                                     optional_ptr<const BoundAtClause> at_clause,
                                                     const optional<FederationTableInfo>& info);
  [[noreturn]] void ThrowUndeclared(ClientContext& context, const string& why);

  ColumnList columns;
  vector<unique_ptr<ColumnList>> engine_columns_;
  ColumnList discovered_columns_;
  case_insensitive_set_t engine_text_columns_;
  case_insensitive_set_t engine_confirmed_columns_;
  optional<FederationTableInfo> declared_;
  atomic<const ColumnList*> current_columns_{&columns};
  unordered_map<string, unique_ptr<FederationTableCatalogEntry>> snapshot_entries_;
  mutex resolve_lock_;
  std::timed_mutex discovery_lock_;
  atomic<bool> types_resolved_{false};
  atomic<bool> stream_types_seen_{false};
  atomic<bool> typing_read_failed_{false};
  bool engine_types_discovered_ = false;
  bool engine_types_adopted_ = false;
  string source_relation_;
};

class FederationViewCatalogEntry : public ViewCatalogEntry {
 public:
  FederationViewCatalogEntry(Catalog& catalog, SchemaCatalogEntry& schema, CreateViewInfo& info)
      : ViewCatalogEntry(catalog, schema, info) {}

  string ToSQL() const override;

  void ResolveDeclaredTypes(ClientContext& context);

 private:
  mutex resolve_lock_;
  bool types_resolved_ = false;
};

#if defined(FEDERATION_DUCKDB_SCHEMAS_FOR_SCAN)
class TableFilter;
bool FederationTryGetNameEquality(optional_ptr<const TableFilter> filter, string& name);
bool FederationTryGetIntegerEquality(optional_ptr<const TableFilter> filter, int64_t& value);
#endif
std::unique_lock<std::timed_mutex> FederationLockInterruptibly(std::timed_mutex& lock, ClientContext& context,
                                                               const std::function<bool()>& settled = nullptr);
bool FederationNameFitsMetadataCall(const string& name);
bool FederationSchemaNameLookable(const string& name);

class FederationTransaction;

class FederationSchema : public SchemaCatalogEntry, public enable_shared_from_this<FederationSchema> {
 public:
  FederationSchema(Catalog& catalog, CreateSchemaInfo& info);

  [[nodiscard]] bool RegisterTable(const string& name, CreateTableInfo& info,
                                   optional<FederationTableInfo> declared = optional<FederationTableInfo>());
  [[nodiscard]] bool RegisterView(const string& name, CreateViewInfo& info, vector<ColumnDefinition> columns,
                                  const case_insensitive_set_t& reserved_names = {},
                                  optional<FederationTableInfo> declared = optional<FederationTableInfo>());
  [[nodiscard]] bool RegisterType(const string& name, CreateTypeInfo& info);
  void RefuseName(const string& name, string reason);
  bool HasEntry(const string& name) const;
  optional_ptr<FederationTableCatalogEntry> FindTable(const string& name) const;
  optional_ptr<FederationTableCatalogEntry> FindViewBacking(const string& view_name) const;
  void DeclareFromEngine(FederationTableInfo& info) const;
  static string ViewBackingName(const string& view_name);
  static bool IsViewBackingName(const string& name);
  static void ResolveDeclaredTypes(CatalogEntry& entry, ClientContext& context);

  void Scan(CatalogType type, const std::function<void(CatalogEntry&)>& callback) override;

  using LazyLoader = std::function<void(ClientContext&, FederationSchema&)>;
  using FailureMatches = std::function<bool(ClientContext&, const std::exception&)>;
  void SetLazyLoader(LazyLoader loader, FailureMatches failure_matches = {});

  using TableLoader = std::function<bool(ClientContext&, FederationSchema&, const string&,
                                         optional_ptr<FederationMetadataCache>, bool& asked)>;
  using PageLoader = std::function<void(ClientContext&, FederationSchema&, FederationMetadataCache&)>;
  using RefreshLoader = std::function<bool(ClientContext&, FederationSchema&, optional_ptr<FederationMetadataCache>)>;
  void SetPartialLoaders(TableLoader table, PageLoader page, RefreshLoader refresh);
  using TableFetcher = std::function<bool(ClientContext&, FederationSchema&, const string&)>;
  void SetTableFetcher(TableFetcher fetcher);
  bool SingleTableLookup() const { return table_loader_ != nullptr; }
  optional_ptr<CatalogEntry> LookupOne(ClientContext& context, const string& name);
  optional_ptr<CatalogEntry> LookupOneForScan(ClientContext& context, const string& table_name);
  case_insensitive_set_t EntryNames() const;
  bool ReadPartially() const;
  string Fingerprint(const string& name) const;
  void SetFingerprint(const string& name, string fingerprint);
  void Retire(const string& name);
  void EnsureLoaded(optional_ptr<ClientContext> context, bool limit_concurrency = false);
  vector<reference<StandardEntry>> ListForScan(ClientContext& context, optional_ptr<FederationMetadataCache> cache);
  bool ListingDue(optional_ptr<FederationMetadataCache> cache) const;
  bool IsLoaded() const;
  void MarkVanished();
  bool Vanished() const;
  bool Lazy() const { return loader_ != nullptr; }
  void CopyLoadersFrom(const FederationSchema& other);
  case_insensitive_map_t<FederationTableInfo> Tables() const;
  void ForEachTable(const std::function<void(const FederationTableInfo&)>& callback) const;
  bool HasTables() const;
  optional<FederationTableInfo> TableInfo(const string& name) const;
  void SetRowCount(const string& name, optional_idx row_count);
  case_insensitive_map_t<string> RefusedNames() const;
  void CarryTypes(case_insensitive_map_t<FederationCarriedTypes> carried);
  case_insensitive_map_t<FederationCarriedTypes> CarriedTypes() const;
  optional<FederationCarriedTypes> Carried(const string& table_name) const;

 private:
  mutable std::mutex entries_lock_;
  case_insensitive_map_t<unique_ptr<StandardEntry>> entries_;
  case_insensitive_map_t<FederationTableInfo> tables_;
  case_insensitive_map_t<FederationCarriedTypes> carried_;
  case_insensitive_map_t<unique_ptr<StandardEntry>> type_entries_;
  vector<reference<StandardEntry>> type_order_;
  vector<reference<StandardEntry>> entry_order_;
  case_insensitive_map_t<string> refused_names_;

  LazyLoader loader_;
  FailureMatches failure_matches_;
  atomic<bool> loaded_{false};
  atomic<bool> vanished_{false};
  std::timed_mutex load_lock_;
  atomic<idx_t> loads_finished_{0};
  std::exception_ptr load_failure_;

  TableLoader table_loader_;
  PageLoader page_loader_;
  RefreshLoader refresh_loader_;
  friend class FederationTableAdmissions;
  TableFetcher fetcher_;
  bool ReadOnItsOwn(ClientContext& context, const string& table_name);
  bool ShadowedByALaterLocalSchema(ClientContext& context, const string& table_name) const;
  optional_ptr<FederationTransaction> Fetching(CatalogTransaction transaction) const;
  void RecordMiss(CatalogTransaction transaction, const string& table_name, bool fetchable);
  void AdmitAnotherSessionsRead(CatalogTransaction transaction, const string& table_name);
  bool Fetch(ClientContext& context, FederationTransaction& transaction, const string& table_name);
  static optional_ptr<FederationSchema> FetchWhereMissed(ClientContext& context, const string& table_name,
                                                         optional_ptr<const FederationSchema> before,
                                                         bool unlisted_only);
  atomic<idx_t> direct_lookups_{0};
  idx_t page_cache_id_ = 0;
  case_insensitive_map_t<string> fingerprints_;
  vector<unique_ptr<StandardEntry>> retired_;

  bool HasEntryLocked(const string& name) const { return entries_.find(name) != entries_.end(); }
  static optional_ptr<CatalogEntry> EntryOrSnapshot(StandardEntry& found, CatalogTransaction transaction,
                                                    const EntryLookupInfo& lookup_info);
  optional_ptr<FederationTableCatalogEntry> FindViewBackingLocked(const string& view_name) const;
  vector<reference<StandardEntry>> Entries() const;

  optional_ptr<CatalogEntry> CreateTable(CatalogTransaction transaction, BoundCreateTableInfo& info) override;
  optional_ptr<CatalogEntry> CreateFunction(CatalogTransaction transaction, CreateFunctionInfo& info) override;
  optional_ptr<CatalogEntry> CreateIndex(CatalogTransaction transaction, CreateIndexInfo& info,
                                         TableCatalogEntry& table) override;
  optional_ptr<CatalogEntry> CreateView(CatalogTransaction transaction, CreateViewInfo& info) override;
  optional_ptr<CatalogEntry> CreateSequence(CatalogTransaction transaction, CreateSequenceInfo& info) override;
  optional_ptr<CatalogEntry> CreateTableFunction(CatalogTransaction transaction,
                                                 CreateTableFunctionInfo& info) override;
  optional_ptr<CatalogEntry> CreateCopyFunction(CatalogTransaction transaction, CreateCopyFunctionInfo& info) override;
  optional_ptr<CatalogEntry> CreatePragmaFunction(CatalogTransaction transaction,
                                                  CreatePragmaFunctionInfo& info) override;
  optional_ptr<CatalogEntry> CreateCollation(CatalogTransaction transaction, CreateCollationInfo& info) override;
  optional_ptr<CatalogEntry> CreateType(CatalogTransaction transaction, CreateTypeInfo& info) override;
  void Alter(CatalogTransaction transaction, AlterInfo& info) override;
  void Scan(ClientContext& context, CatalogType type, const std::function<void(CatalogEntry&)>& callback) override;
#if defined(FEDERATION_DUCKDB_SCHEMA_SCAN_INFO)
  void Scan(ClientContext& context, SchemaScanInfo& info) override;
#endif
  void DropEntry(ClientContext& context, DropInfo& info) override;
  optional_ptr<CatalogEntry> LookupEntry(CatalogTransaction transaction, const EntryLookupInfo& lookup_info) override;
  SimilarCatalogEntry GetSimilarEntry(CatalogTransaction transaction, const EntryLookupInfo& lookup_info) override;
};

class FederationBorrowedStates : public ClientContextState {
 public:
  static const string& StateKey();
  void Keep(const void* catalog, shared_ptr<const void> state);
  void Forget(const void* catalog);

 private:
  mutex lock_;
  unordered_map<const void*, vector<shared_ptr<const void>>> states_;
};

class FederationTypingBind : public ClientContextState {
 public:
  static const string& StateKey();
  static bool Active(ClientContext& context);
  static void MarkDeclarationRefused(ClientContext& context);
  static bool DeclarationRefused(ClientContext& context);
  bool declaration_refused = false;
};

class FederationListingSlots {
 public:
  void Acquire(ClientContext& context, idx_t limit);
  void Release();

 private:
  std::mutex lock_;
  std::condition_variable freed_;
  idx_t in_use_ = 0;
};

class FederationSchemaScanScope {
 public:
  using Entries = vector<reference<SchemaCatalogEntry>>;
  explicit FederationSchemaScanScope(const Entries& accepted);
  ~FederationSchemaScanScope();
  static const Entries* Current();

 private:
  const Entries* previous_;
};

class FederationTableScanScope {
 public:
  explicit FederationTableScanScope(const string& table_name);
  ~FederationTableScanScope();
  static const string* Current();

 private:
  const string* previous_;
};

class FederationDeclineLog {
 public:
  static bool First(const string& message);
  static void Arm();
  static bool Armed();
  static void Reset();
};

class FederationTableAdmissions : public ClientContextState {
 public:
  explicit FederationTableAdmissions(ClientContext& context) : context_(context) {}
  static const string& StateKey();
  static void Register(ClientContext& context);
  static void RegisterParameterCapture(DBConfig& config);
  static void CaptureParameters(ClientContext& context, Binder& binder);
  static void Mark(ClientContext& context);
  static bool Binding(ClientContext& context);
  static idx_t Pass(ClientContext& context);
  struct Miss {
    string catalog;
    string schema;
    string table;
    bool unlisted;
  };
  static void RecordMiss(ClientContext& context, Miss miss);
  static const vector<Miss>& Misses(ClientContext& context);
  static void AdmitEarlierMiss(ClientContext& context, const string& table_name,
                               optional_ptr<const FederationSchema> before, bool unlisted_only);
  [[noreturn]] static void RunAgain(ClientContext& context, const string& table_name, const string& schema_name);
  bool CanRequestRebind() override;
  void QueryBegin(ClientContext&) override {
    admitted_ = binding_ = false;
    pass_++;
    misses_.clear();
    parameters_.clear();
    parameters_captured_ = false;
    FederationDeclineLog::Reset();
  }
  void QueryEnd() override {
    parameters_.clear();
    parameters_captured_ = false;
    FederationDeclineLog::Reset();
  }
  RebindQueryInfo OnPlanningError(ClientContext& context, SQLStatement& statement, ErrorData& error) override;

 private:
  ClientContext& context_;
  bool admitted_ = false;
  bool binding_ = false;
  idx_t pass_ = 0;
  vector<Miss> misses_;
  identifier_map_t<BoundParameterData> parameters_;
  bool parameters_captured_ = false;
};

class FederationResolvingLookupScope {
 public:
  explicit FederationResolvingLookupScope(bool resolving = true);
  ~FederationResolvingLookupScope();
  static bool Active();

 private:
  bool previous_;
};

class FederationCatalog : public Catalog {
 public:
  FederationCatalog(AttachedDatabase& db, string endpoint, optional_ptr<ClientContext> context = nullptr,
                    optional_ptr<const unordered_map<string, Value>> attach_options = nullptr);
  ~FederationCatalog() override;

  static constexpr bool SUPPORTS_WRITES = true;
  static constexpr idx_t PINNED_GENERATIONS = 4;

  bool Supports(RemoteCapability capability) const override;
  unique_ptr<TableRef> RemoteExecute(ClientContext& context, unique_ptr<QueryNode> node) override;
  unique_ptr<TableRef> RemoteExecute(ClientContext& context, unique_ptr<SQLStatement> statement) override;
  bool SupportsPushdown(const TableRef& ref) override;
  bool SupportsPushdown(const QueryNode& node) override;
  bool SupportsPushdown(const ParsedExpression& expression) override;
  bool SupportsPushdown(const SQLStatement& statement) override;

  void Initialize(bool load_builtin) override;
  void Initialize(optional_ptr<ClientContext> context, bool load_builtin) override;
  string GetCatalogType() override;
  bool HasConflictingAttachOptions(const string& path, const AttachOptions& options) override;
  void ScanSchemas(ClientContext& context, std::function<void(SchemaCatalogEntry&)> callback) override;
  void ScanSchemas(ClientContext& context, std::function<void(SchemaCatalogEntry&)> callback, bool skip_refused);
#if defined(FEDERATION_DUCKDB_SCHEMAS_FOR_SCAN)
  vector<reference<SchemaCatalogEntry>> GetSchemasForScan(ClientContext& context,
                                                          const SchemaScanFilters& filters) override;
#endif
  optional_ptr<CatalogEntry> CreateSchema(CatalogTransaction transaction, CreateSchemaInfo& info) override;
  void DropSchema(ClientContext& context, DropInfo& info) override;
  DatabaseSize GetDatabaseSize(ClientContext& context) override;
  bool InMemory() override { return false; }
  string GetDBPath() override { return endpoint_; }
  bool SupportsTimeTravel() const override { return true; }

  optional_ptr<SchemaCatalogEntry> LookupSchema(CatalogTransaction transaction, const EntryLookupInfo& schema_lookup,
                                                OnEntryNotFound if_not_found) override;
  bool ResolveLazySchema(CatalogTransaction transaction, const string& schema_name);
  bool ListingComplete() const;
  bool LazyListing() const { return lazy_listing_; }
  void ForgetDatabase(const string& schema_name);
  static string MissingDatabaseKey(const string& database_name);
  optional_ptr<SchemaCatalogEntry> SchemaWithOid(ClientContext& context, idx_t oid, bool skip_refused = false);
  optional_ptr<SchemaCatalogEntry> ResolveNamedSchema(ClientContext& context, const string& name);
  optional_ptr<SchemaCatalogEntry> ResolveNamedSchemaForScan(ClientContext& context, const string& name);

  CatalogEntryLookup TryLookupEntryInternal(CatalogTransaction transaction,
                                            const EntryLookupInfo& lookup_info) override;
  CatalogEntryLookup DefaultLookupEntry(CatalogTransaction transaction, const EntryLookupInfo& lookup_info);

  void ReadListingsAhead(ClientContext& context);
  void NoteFilteredScan(ClientContext& context);
  FederationListingSlots& ListingSlots() { return listing_slots_; }

  optional<Identifier> GetDefaultSchema() const override;
  bool HasDatabaseOnSearchPath(ClientContext& context) const;

  PhysicalOperator& PlanCreateTableAs(ClientContext& context, PhysicalPlanGenerator& planner, LogicalCreateTable& op,
                                      PhysicalOperator& plan) override;
  PhysicalOperator& PlanInsert(ClientContext& context, PhysicalPlanGenerator& planner, LogicalInsert& op,
                               optional_ptr<PhysicalOperator> plan) override;
  PhysicalOperator& PlanDelete(ClientContext& context, PhysicalPlanGenerator& planner, LogicalDelete& op,
                               PhysicalOperator& plan) override;
  PhysicalOperator& PlanUpdate(ClientContext& context, PhysicalPlanGenerator& planner, LogicalUpdate& op,
                               PhysicalOperator& plan) override;
  PhysicalOperator& PlanMergeInto(ClientContext& context, PhysicalPlanGenerator& planner, LogicalMergeInto& op,
                                  PhysicalOperator& plan) override;

  const string& GetEndpoint() const { return endpoint_; }

  void Rediscover(ClientContext& context, optional_ptr<const FederationDdlTable> ddl_table = nullptr);
  void RefreshAfterDdl(ClientContext& context, const FederationDdlTable& ddl_table);
  void ClearCache();
  void ClearSchemaCaches(optional_ptr<ClientContext> context);
  void ForgetDescribedSource(ClientContext& context);
  void ReleaseState(const Transaction& transaction);
  idx_t RetiredStateCount() const;

  optional<FederationTableInfo> FindTableInfo(const string& schema_name, const string& table_name) const;
  optional<FederationTableInfo> FindTableInfo(const QualifiedName& name) const;
  optional<FederationTableInfo> FindTableInfo(const Identifier& table_name) const = delete;
  optional_ptr<FederationTableCatalogEntry> FindDeclaredEntry(ClientContext& context, const FederationTableInfo& info);
  optional_idx DeclaredRowCount(const string& schema_name, const string& table_name) const;
  optional_idx DeclaredRowCount(const QualifiedName& name) const;
  optional_idx DeclaredRowCount(const Identifier& table_name) const = delete;
  case_insensitive_set_t TextFormColumns() const;

  optional<FederationSchemaOrigin> SchemaOrigin(const string& schema_name) const;
  optional<FederationSchemaOrigin> InferredSchemaOrigin(const string& schema_name,
                                                        bool refuse_dotted_database = true) const;
  bool HasNonDefaultCatalogSchemas() const;
  FederationSchemaOrigin RemoteSchemaName(const string& schema_name) const;
  string RemoteTableReference(const string& schema_name, const string& table_name) const;

  static string CompoundSchemaName(const string& remote_catalog, const string& database);

  struct SourceDeclarations {
    FederationDialect dialect = FederationDialect::DUCKDB;
    string dialect_name;
  };

  void DeclareSource(SourceDeclarations declarations);

  FederationDialect GetSourceDialect() const { return dialect_; }

  const string& GetSourceDialectName() const { return dialect_name_; }

  TableFunction TableScanFunction(ClientContext& context, FederationTableCatalogEntry& entry,
                                  const optional<FederationTableInfo>& table_info, const string& time_travel,
                                  unique_ptr<FunctionData>& bind_data);

 public:
  struct DiscoveredState {
    case_insensitive_map_t<shared_ptr<FederationSchema>> schemas;
    vector<reference<FederationSchema>> schema_order;
    case_insensitive_map_t<FederationSchemaOrigin> schema_origins;
    vector<string> remote_catalogs;
    case_insensitive_set_t text_form_columns;
    bool complete = true;
  };

 private:
  string endpoint_;
  unique_ptr<class FedRemoteSource> source_;
  shared_ptr<const DiscoveredState> state_;
  unordered_map<const Transaction*, vector<shared_ptr<const DiscoveredState>>> pinned_states_;
  vector<weak_ptr<FederationBorrowedStates>> borrowers_;
  mutable mutex state_lock_;
  std::timed_mutex rediscover_lock_;
  idx_t listing_generation_ = 0;
  bool lazy_listing_ = false;
  atomic<idx_t> clears_requested_{0};
  atomic<idx_t> clears_answered_{0};
  FederationDialect dialect_ = FederationDialect::DUCKDB;
  string dialect_name_;
  bool remote_pushdown_ = true;
  FederationListingSlots listing_slots_;
  bool TrackReadAhead(ClientContext& context, bool filtered);
  bool UsesRegularLookup(CatalogTransaction transaction, const EntryLookupInfo& lookup_info);
  enum class MainDatabase : uint8_t { UNKNOWN, ABSENT, PRESENT };
  atomic<MainDatabase> main_database_{MainDatabase::UNKNOWN};
  bool HasMainDatabase(CatalogTransaction transaction);
  void RetireDdlTable(const DiscoveredState& listing, const FederationDdlTable& ddl_table);
  vector<shared_ptr<FederationSchema>> ListingsDue(ClientContext& context, optional_ptr<FederationMetadataCache> cache);

  mutable mutex declared_types_lock_;
  mutable shared_ptr<const DiscoveredState> declared_types_state_;
  mutable DeclaredTypeMap declared_types_cache_;

  void PublishState(shared_ptr<const DiscoveredState> state);
  bool ClearPending() const;
  std::unique_lock<std::timed_mutex> LockRediscovery(ClientContext& context);
  bool ReadListingLocked(ClientContext& context, const std::function<shared_ptr<const DiscoveredState>()>& read,
                         bool forget_described, bool carry = false,
                         optional_ptr<const FederationDdlTable> ddl_table = nullptr);
  void CarryAdoptedTypes(const DiscoveredState& next, optional_ptr<const FederationDdlTable> ddl_table) const;
  shared_ptr<const DiscoveredState> State() const;
  shared_ptr<const DiscoveredState> PinState(optional_ptr<Transaction> transaction,
                                             optional_ptr<ClientContext> context);
  shared_ptr<const DiscoveredState> PinStateForScan(optional_ptr<Transaction> transaction, ClientContext& context,
                                                    bool skip_refused);
  bool RelistForSchema(CatalogTransaction transaction, const string& schema_name);
  optional_ptr<FederationSchema> ResolveMissingSchema(CatalogTransaction transaction, const string& schema_name,
                                                      shared_ptr<const DiscoveredState>& state);
  bool CompleteListing(ClientContext& context, bool refresh, optional_ptr<FederationMetadataCache> cache,
                       bool skip_refused);
  bool RememberRefusedListing(ClientContext& context, const std::exception& ex,
                              optional_ptr<FederationMetadataCache> cache);
  void AdmitSchema(const DiscoveredState& relisted, const string& schema_name);
  static optional_ptr<FederationSchema> ListedSchema(const DiscoveredState& state, const string& schema_name);
  shared_ptr<FederationSchema> MakeSchema(const string& schema_name);
  optional<Identifier> SelectedDefaultSchema(optional_ptr<ClientContext> context) const;

 public:
  FederationSchema& GetOrCreateSchema(DiscoveredState& state, const string& schema_name);

  FedRemoteSource& Source() const { return *source_; }

 private:
  DeclaredTypeMap RecoverableDeclaredTypes(ClientContext& context) const;
  shared_ptr<const DiscoveredState> ListingAfterDdl(ClientContext& context, const FederationDdlTable& ddl_table);
  string PushdownRefusal(const QueryNode& node);
  void QualifyDdlTarget(ClientContext& context, SQLStatement& statement);
  string FragmentDialectRefusal(const QueryNode& node);
  string ExpressionRefusal(const ParsedExpression& expression);

 public:
  string OpenRemoteTransactionId(ClientContext& context) const;

  static constexpr idx_t STREAM_QUEUE_MAX_BYTES = 8ULL * 1024 * 1024;
  static constexpr idx_t STREAM_LINE_MAX_BYTES = 64ULL * 1024 * 1024;

  unique_ptr<TableRef> ExecutePassthrough(ClientContext& context, const string& sql,
                                          vector<string> execution_parameters, optional_idx call_location);

  string SourceKind() const;

  static string JsonEscape(const string& value);
};

}
