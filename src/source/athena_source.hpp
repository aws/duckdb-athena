// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <atomic>

#include "aws/athena_client.hpp"
#include "engine/metadata_cache.hpp"
#include "settings/attach_options.hpp"
#include "source/profile.hpp"
#include "source/remote_source.hpp"

namespace duckdb {

struct AthenaEngineSelection;

struct FederationCachedTable : FederationCachedValue {
  FederationGlueTable table;
};

struct FederationCachedDatabase : FederationCachedValue {
  string name;
};

class AthenaRemoteSource : public FedRemoteSource {
 public:
  AthenaRemoteSource(const string& endpoint, optional_ptr<ClientContext> context,
                     optional_ptr<const unordered_map<string, Value>> options);
  AthenaRemoteSource(const string& endpoint, FederationAthenaConfig config);

  string Kind() const override { return "athena"; }

  string CatalogTypeName() const override { return "athena"; }

  shared_ptr<const FederationCatalog::DiscoveredState> Discover(FederationCatalog& catalog,
                                                                optional_ptr<ClientContext> context) override;

  shared_ptr<const FederationCatalog::DiscoveredState> Relist(FederationCatalog& catalog,
                                                              ClientContext& context) override;

  bool ResolveSchema(FederationCatalog& catalog, ClientContext& context, const string& schema_name,
                     FederationCatalog::DiscoveredState& into) override;

  bool RefusesListing(const std::exception& ex) const override;
  bool ProvisionalSchema(FederationCatalog& catalog, ClientContext& context, const string& schema_name,
                         FederationCatalog::DiscoveredState& into) override;

  shared_ptr<const FederationCatalog::DiscoveredState> ListAll(FederationCatalog& catalog,
                                                               ClientContext& context) override;

  string DefaultSchema() const override { return config_.default_database; }

  string PlainSchemaCatalog() const override {
    return FederationAthenaQueryContextFor(config_).catalog == config_.catalog ? string() : config_.catalog;
  }

  bool RecoversDeclaredTypes() const override { return false; }

  bool SupportsParameters() const override { return engine_ == AthenaEngineVersion::V4; }

  string FragmentRefusal(const QueryNode& node, const Identifier& catalog) const override;
  string ExpressionRefusal(const ParsedExpression& expression, const Identifier& catalog) const override;
  string RenderFragment(const QueryNode& node) const override;
  string RenderStatement(const SQLStatement& statement) const override;

  unique_ptr<TableRef> ShipStatement(ClientContext& context, const string& catalog_name, const string& sql, bool is_ddl,
                                     FederationStatementResult result = FederationStatementResult::COUNT,
                                     const FederationDdlTable& ddl_table = FederationDdlTable()) const override;

  unique_ptr<TableRef> ExecuteFragment(FedFragmentRequest& request) override;

  unique_ptr<TableRef> RunStatement(ClientContext& context, const string& sql, FederationStatementResult result,
                                    const string& clear) const;

  unique_ptr<FederationStreamResult> MakeStreamResult(const FedFragmentRequest& request) override;

  bool ProvidesTableScan(ClientContext& context) const override;
  TableFunction ProvideTableScan(ClientContext& context, const string& schema_name, const string& table_name,
                                 TableCatalogEntry& entry, unique_ptr<FunctionData>& bind_data,
                                 optional_ptr<const BoundAtClause> at_clause) override;

  AthenaEngineVersion ResolvedEngine(optional_ptr<ClientContext> context) const;
  AthenaEngineVersion EngineRoutedBy(const string& engine_version) const;

 private:
  unique_ptr<class AthenaResultSource> ResultSource(optional_ptr<ClientContext> context) const;

  void PublishWorkgroupChange(ClientContext& context, const FederationAthenaWorkGroupInfo& workgroup,
                              bool customer_bucket);

  shared_ptr<const FederationCatalog::DiscoveredState> Attach(FederationCatalog& catalog, ClientContext& context,
                                                              const FederationAthenaWorkGroupInfo& workgroup,
                                                              const AthenaEngineSelection& selection,
                                                              bool customer_bucket);

  shared_ptr<const FederationCatalog::DiscoveredState> Rediscover(FederationCatalog& catalog, ClientContext& context,
                                                                  const FederationAthenaWorkGroupInfo& workgroup,
                                                                  const AthenaEngineSelection& selection,
                                                                  bool customer_bucket);

  void SelectDefaultDatabase(const FederationCatalog::DiscoveredState& state);

  shared_ptr<FederationCatalog::DiscoveredState> ListSchemas(FederationCatalog& catalog, ClientContext& context,
                                                             bool attaching, bool full = false);

  bool LazyListing() const { return lazy_listing_; }

  void RegisterCatalogSchemas(ClientContext& context, FederationCatalog& catalog,
                              FederationCatalog::DiscoveredState& state, const string& catalog_name,
                              const vector<string>& databases, bool compound);

  void LoadSchema(ClientContext& context, const string& catalog_name, const string& database, const string& schema_name,
                  FederationSchema& schema);
  case_insensitive_set_t RefuseCollidingNames(ClientContext& context, const string& database,
                                              const vector<FederationGlueTable>& tables, FederationSchema& schema);

  static string TableCacheKey(const string& catalog_name, const string& database, const string& table_name);
  static string DatabaseCacheKey(const string& catalog_name, const string& database);
  shared_ptr<const FederationCachedValue> ReadDatabase(ClientContext& context, const string& catalog_name,
                                                       const string& database,
                                                       optional_ptr<FederationMetadataCache> cache);
  static string TableFingerprint(const FederationGlueTable& table);
  void ListDefaultDatabase(ClientContext& context, FederationCatalog& catalog,
                           FederationCatalog::DiscoveredState& state);
  void RegisterExtraBuckets(ClientContext& context, FederationCatalog& catalog,
                            FederationCatalog::DiscoveredState& state, const vector<string>& extra, bool attaching);
  void InstallLoaders(FederationSchema& schema, const string& catalog_name, const string& database,
                      const string& schema_name);
  bool DatabaseExists(ClientContext& context, const string& catalog_name, const string& database,
                      optional_ptr<FederationMetadataCache> cache);
  bool FetchTable(ClientContext& context, const string& catalog_name, const string& database, const string& schema_name,
                  const string& table_name, FederationSchema& schema);
  bool LoadOneTable(ClientContext& context, const string& catalog_name, const string& database,
                    const string& schema_name, const string& table_name, optional_ptr<FederationMetadataCache> cache,
                    bool& asked, FederationSchema& schema);
  void LoadOnePage(ClientContext& context, const string& catalog_name, const string& database,
                   FederationMetadataCache& cache);
  void ReconcileTable(ClientContext& context, const string& database, const string& schema_name,
                      const FederationGlueTable& table, FederationSchema& schema);
  bool RefreshSchema(ClientContext& context, const string& catalog_name, const string& database,
                     const string& schema_name, FederationSchema& schema, optional_ptr<FederationMetadataCache> cache);

  void RegisterListedTable(ClientContext& context, const string& database, const string& schema_name,
                           const FederationGlueTable& table, const case_insensitive_set_t& reserved_names,
                           FederationSchema& schema);

  const AthenaProfile& Profile() const;

  FederationAthenaConfig config_;
  bool lazy_listing_ = true;
  bool single_table_lookup_ = true;
  const AthenaProfile* profile_ = nullptr;
  AthenaEngineVersion engine_ = AthenaEngineVersion::UNKNOWN;
  bool customer_bucket_ = false;
  std::atomic<bool> reported_customer_bucket_{false};
};

void FedRegisterAthenaSource();

}
