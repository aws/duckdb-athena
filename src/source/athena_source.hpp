// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <atomic>

#include "aws/athena_client.hpp"
#include "settings/attach_options.hpp"
#include "source/profile.hpp"
#include "source/remote_source.hpp"

namespace duckdb {

class AthenaRemoteSource : public FedRemoteSource {
 public:
  AthenaRemoteSource(FederationCatalog& catalog, const string& endpoint, optional_ptr<ClientContext> context,
                     optional_ptr<const unordered_map<string, Value>> options);
  AthenaRemoteSource(const string& endpoint, FederationAthenaConfig config);

  string Kind() const override { return "athena"; }

  string CatalogTypeName() const override { return "athena"; }

  shared_ptr<const FederationCatalog::DiscoveredState> Discover(FederationCatalog& catalog,
                                                                optional_ptr<ClientContext> context) override;

  shared_ptr<const FederationCatalog::DiscoveredState> Relist(FederationCatalog& catalog,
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

  unique_ptr<FederationStreamResult> MakeStreamResult(ClientContext& context, const string& sql, idx_t queue_max_bytes,
                                                      const string& transaction_id) override;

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

  shared_ptr<FederationCatalog::DiscoveredState> ListSchemas(FederationCatalog& catalog, ClientContext& context,
                                                             bool attaching);

  void RegisterCatalogSchemas(FederationCatalog& catalog, FederationCatalog::DiscoveredState& state,
                              const string& catalog_name, const vector<string>& databases, bool compound);

  void LoadSchema(ClientContext& context, const string& catalog_name, const string& database, const string& schema_name,
                  FederationSchema& schema);

  const AthenaProfile& Profile() const;

  FederationAthenaConfig config_;
  const AthenaProfile* profile_ = nullptr;
  AthenaEngineVersion engine_ = AthenaEngineVersion::UNKNOWN;
  bool customer_bucket_ = false;
  std::atomic<bool> reported_customer_bucket_{false};
};

void FedRegisterAthenaSource();

}
