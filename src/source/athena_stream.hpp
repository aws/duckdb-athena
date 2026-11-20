// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "aws/athena_client.hpp"
#include "engine/scan.hpp"
#include "settings/attach_options.hpp"
#include "transport/arrow_ipc/arrow_result.hpp"
#include "transport/arrow_ipc/arrow_type_recovery.hpp"
#include "transport/arrow_ipc/stream_result.hpp"

namespace duckdb {

class AthenaStreamResult : public FederationStreamResult {
 public:
  AthenaStreamResult(ClientContext& context, string endpoint, string sql, idx_t queue_max_bytes, string transaction_id,
                     const FederationAthenaConfig& config, string engine_version, string identity_fingerprint,
                     vector<string> execution_parameters, string metadata_sql = string())
      : FederationStreamResult(context, std::move(endpoint), std::move(sql), queue_max_bytes, std::move(transaction_id),
                               std::move(identity_fingerprint)),
        config_(config),
        engine_version_(std::move(engine_version)),
        parameters_(std::move(execution_parameters)),
        metadata_sql_(std::move(metadata_sql)) {}

  idx_t StatementByteLimit() const override { return FEDERATION_MAX_QUERY_BYTES; }

 protected:
  bool SupportsDeclaredSchema() const override { return true; }

  bool DefersDataQuery() const override { return HasDeclaredSchema() || !metadata_sql_.empty(); }

  unique_ptr<FederationFragmentStream> OpenFragmentStream(bool schema_only, const string& sql) override;
  void DiscoverResultSchemaLocked(FederationArrowResults& held, const string& key) override;
  void VerifyCachedSchemaAgainstArrival(const ArrowSchema& got, const vector<idx_t>& wire) override;
  void VerifyBoundSchemaAgainstArrival(const ArrowSchema& got, const vector<idx_t>& wire) override;

 private:
  const FederationAthenaConfig& config_;
  const string engine_version_;
  const vector<string> parameters_;
  const string metadata_sql_;
};

}  // namespace duckdb
