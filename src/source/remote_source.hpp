// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <functional>

#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/function/table_function.hpp"
#include "engine/catalog.hpp"
#include "transport/arrow_ipc/stream_result.hpp"

namespace duckdb {
class ClientContext;
class SQLStatement;
class TableRef;
class Value;

struct FedFragmentRequest {
  ClientContext& context;
  FederationCatalog& catalog;
  const string& fragment_sql;
  const case_insensitive_map_t<LogicalType>& declared;
  optional_idx estimated_rows;
  string transaction_id;
  idx_t queue_max_bytes;
  bool rendered = false;
  optional_idx call_location;
  vector<LogicalType> output_types;
  vector<string> execution_parameters;
  vector<string> output_names;
  vector<FederationPlannedOrigin> output_origins;
  vector<bool> output_names_fixed;
};

class FedRemoteSource {
 public:
  explicit FedRemoteSource(string endpoint) : endpoint_(std::move(endpoint)) {}
  virtual ~FedRemoteSource() = default;

  FedRemoteSource(const FedRemoteSource&) = delete;
  FedRemoteSource& operator=(const FedRemoteSource&) = delete;

  const string& Endpoint() const { return endpoint_; }

  virtual string Kind() const = 0;

  virtual string CatalogTypeName() const = 0;

  virtual shared_ptr<const FederationCatalog::DiscoveredState> Discover(FederationCatalog& catalog,
                                                                        optional_ptr<ClientContext> context) = 0;

  virtual shared_ptr<const FederationCatalog::DiscoveredState> Relist(FederationCatalog& catalog,
                                                                      ClientContext& context) {
    return Discover(catalog, &context);
  }

  virtual bool ResolveSchema(FederationCatalog& catalog, ClientContext& context, const string& schema_name,
                             FederationCatalog::DiscoveredState& into) {
    return false;
  }

  virtual bool ProvisionalSchema(FederationCatalog& catalog, ClientContext& context, const string& schema_name,
                                 FederationCatalog::DiscoveredState& into) {
    return false;
  }

  virtual bool RefusesListing(const std::exception& ex) const { return false; }

  virtual shared_ptr<const FederationCatalog::DiscoveredState> ListAll(FederationCatalog& catalog,
                                                                       ClientContext& context) {
    return Relist(catalog, context);
  }

  virtual string DefaultSchema() const { return string(); }

  virtual string PlainSchemaCatalog() const { return string(); }

  virtual bool RecoversDeclaredTypes() const { return true; }

  virtual bool SupportsParameters() const { return false; }

  virtual string FragmentRefusal(const QueryNode& node, const Identifier& catalog) const { return string(); }

  virtual string ExpressionRefusal(const ParsedExpression& expression, const Identifier& catalog) const {
    return string();
  }

  virtual string RenderFragment(const QueryNode& node) const;

  virtual string RenderStatement(const SQLStatement& statement) const;

  virtual unique_ptr<TableRef> ShipStatement(ClientContext& context, const string& catalog_name, const string& sql,
                                             bool is_ddl,
                                             FederationStatementResult result = FederationStatementResult::COUNT,
                                             const FederationDdlTable& ddl_table = FederationDdlTable()) const;

  virtual FederationExecuteOutcome ExecuteStatement(optional_ptr<ClientContext> context, const string& sql,
                                                    const string& transaction_id) const;

  virtual unique_ptr<TableRef> ExecuteFragment(FedFragmentRequest& request) = 0;

  virtual unique_ptr<FederationStreamResult> MakeStreamResult(const FedFragmentRequest& request) = 0;

  virtual bool ProvidesTableScan(ClientContext& context) const { return false; }

  virtual TableFunction ProvideTableScan(ClientContext& context, const string& schema_name, const string& table_name,
                                         TableCatalogEntry& entry, unique_ptr<FunctionData>& bind_data,
                                         optional_ptr<const BoundAtClause> at_clause);

 protected:
  string endpoint_;
};

unique_ptr<FedRemoteSource> FedCreateRemoteSource(FederationCatalog& catalog, const string& endpoint,
                                                  optional_ptr<ClientContext> context,
                                                  optional_ptr<const unordered_map<string, Value>> options);

using FedRemoteSourceFactory =
    std::function<unique_ptr<FedRemoteSource>(FederationCatalog&, const string& endpoint, optional_ptr<ClientContext>,
                                              optional_ptr<const unordered_map<string, Value>>)>;
void FedRegisterRemoteSource(string kind, std::function<bool(const string&)> claims, FedRemoteSourceFactory factory);

}
