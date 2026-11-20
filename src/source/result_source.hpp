// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>

#include "aws/athena_client.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/function/table_function.hpp"
#include "engine/write.hpp"
#include "settings/attach_options.hpp"
#include "source/profile.hpp"
#include "source/row_scan.hpp"

namespace duckdb {

class BoundAtClause;
class FederationStreamResult;
struct FedFragmentRequest;
class TableRef;
class TableCatalogEntry;

enum class AthenaResultSourceKind : uint8_t { ARROW_STREAM, OUTPUT_LOCATION_FILE };

enum class AthenaResultFetcher : uint8_t {
  AUTO,
  S3,
  GET_QUERY_RESULTS_STREAM,
  GET_QUERY_RESULTS,
  GET_QUERY_RESULT_STREAM
};

constexpr const char* ATHENA_RESULT_FETCHER_AUTO = "auto";
constexpr const char* ATHENA_RESULT_FETCHER_S3 = "S3";
constexpr const char* ATHENA_RESULT_FETCHER_STREAM = "GetQueryResultsStream";
constexpr const char* ATHENA_RESULT_FETCHER_PAGED = "GetQueryResults";
constexpr const char* ATHENA_RESULT_FETCHER_ARROW = "GetQueryResultStream";

AthenaResultFetcher AthenaResultFetcherFor(const string& spelling);

const char* AthenaResultFetcherName(AthenaResultFetcher fetcher);

AthenaResultFetcher FederationAthenaResultFetcher(optional_ptr<ClientContext> context);

bool AthenaResultFetcherAvailable(AthenaResultFetcher fetcher, AthenaEngineVersion engine, bool customer_bucket);

void AthenaRequireResultFetcherAvailable(AthenaResultFetcher fetcher, AthenaEngineVersion engine, bool customer_bucket,
                                         const string& workgroup);

struct AthenaRowRoute;

class AthenaResultSource {
 public:
  AthenaResultSource(string endpoint, const FederationAthenaConfig& config, AthenaEngineVersion engine,
                     string engine_version)
      : endpoint_(std::move(endpoint)), config_(config), engine_(engine), engine_version_(std::move(engine_version)) {}
  virtual ~AthenaResultSource() = default;

  AthenaResultSource(const AthenaResultSource&) = delete;
  AthenaResultSource& operator=(const AthenaResultSource&) = delete;

  virtual unique_ptr<FederationStreamResult> MakeStreamResult(ClientContext& context, const string& sql,
                                                              idx_t queue_max_bytes, const string& transaction_id,
                                                              const vector<string>& execution_parameters,
                                                              const string& metadata_sql = string()) = 0;
  virtual unique_ptr<TableRef> ExecuteFragment(FedFragmentRequest& request) = 0;
  virtual AthenaResultSourceKind Route() const = 0;
  virtual AthenaRowRoute WriteRoute() const = 0;

  unique_ptr<TableRef> ShipStatement(ClientContext& context, const string& sql, const string& rediscover,
                                     FederationStatementResult result = FederationStatementResult::COUNT,
                                     const string& clear = string(),
                                     const FederationDdlTable& ddl_table = FederationDdlTable()) const;

  virtual TableFunction TableScan(ClientContext& context, const string& schema_name, const string& table_name,
                                  TableCatalogEntry& entry, unique_ptr<FunctionData>& bind_data,
                                  optional_ptr<const BoundAtClause> at_clause);

 protected:
  const string endpoint_;
  const FederationAthenaConfig& config_;
  const AthenaEngineVersion engine_;
  const string engine_version_;
};

class AthenaArrowStreamResultSource final : public AthenaResultSource {
 public:
  using AthenaResultSource::AthenaResultSource;

  unique_ptr<FederationStreamResult> MakeStreamResult(ClientContext& context, const string& sql, idx_t queue_max_bytes,
                                                      const string& transaction_id,
                                                      const vector<string>& execution_parameters,
                                                      const string& metadata_sql = string()) override;
  unique_ptr<TableRef> ExecuteFragment(FedFragmentRequest& request) override;
  AthenaResultSourceKind Route() const override { return AthenaResultSourceKind::ARROW_STREAM; }
  AthenaRowRoute WriteRoute() const override;
};

struct AthenaRowRoute {
  AthenaEngineVersion engine;
  string engine_version;
  AthenaResultFetcher fetcher;
  bool managed_catalog;
};

class AthenaFileResultSource final : public AthenaResultSource {
 public:
  AthenaFileResultSource(string endpoint, const FederationAthenaConfig& config, AthenaEngineVersion engine,
                         string engine_version, AthenaResultFetcher fetcher, bool managed_catalog)
      : AthenaResultSource(std::move(endpoint), config, engine, engine_version),
        route_{engine, std::move(engine_version), fetcher, managed_catalog} {}

  unique_ptr<FederationStreamResult> MakeStreamResult(ClientContext& context, const string& sql, idx_t queue_max_bytes,
                                                      const string& transaction_id,
                                                      const vector<string>& execution_parameters,
                                                      const string& metadata_sql = string()) override;
  unique_ptr<TableRef> ExecuteFragment(FedFragmentRequest& request) override;
  AthenaResultSourceKind Route() const override { return AthenaResultSourceKind::OUTPUT_LOCATION_FILE; }
  AthenaRowRoute WriteRoute() const override { return route_; }
  TableFunction TableScan(ClientContext& context, const string& schema_name, const string& table_name,
                          TableCatalogEntry& entry, unique_ptr<FunctionData>& bind_data,
                          optional_ptr<const BoundAtClause> at_clause) override;

 private:
  const AthenaRowRoute route_;
};

bool FederationAthenaResultHasHeaderRow(const FederationAthenaExecution& execution);

bool FederationAthenaSelectsOnly(ClientContext& context, AthenaEngineVersion engine, const string& sql,
                                 const char* purpose = "the read-only check");

string FederationAthenaMetadataQuery(const string& sql);

bool FederationAthenaQueryFailed(ClientContext& context, const std::exception& ex);

bool FederationAthenaStatementWrites(ClientContext& context, const FederationAthenaConfig& config,
                                     AthenaEngineVersion routed, const string& sql,
                                     const vector<string>& execution_parameters);

unique_ptr<TableRef> FederationAthenaDeferredWriteScanRef(
    ClientContext& context, const FederationAthenaConfig& config, const AthenaRowRoute& route,
    AthenaResultSourceKind kind, const string& sql, const vector<string>& execution_parameters = {},
    const string& rediscover = string(), FederationStatementResult result = FederationStatementResult::COUNT,
    const string& clear = string(), const FederationDdlTable& ddl_table = FederationDdlTable());

unique_ptr<AthenaRowCursor> FederationAthenaOpenStreamCountCursor(ClientContext& context,
                                                                  const FederationAthenaConfig& config,
                                                                  const FederationAthenaExecution& execution);

AthenaResultSourceKind FederationAthenaChooseResultSource(AthenaEngineVersion engine, bool customer_bucket,
                                                          AthenaResultFetcher fetcher);

string FederationAthenaSubmissionScope(ClientContext& context, const FederationAthenaConfig& config);

unique_ptr<AthenaResultSource> FederationAthenaMakeResultSource(string endpoint, const FederationAthenaConfig& config,
                                                                AthenaEngineVersion engine, string engine_version,
                                                                bool customer_bucket, AthenaResultFetcher fetcher);

}
