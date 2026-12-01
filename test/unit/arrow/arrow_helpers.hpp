// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <functional>
#include <map>
#include <string>
#include <vector>

#include "engine/register.hpp"
#include "engine/scan.hpp"
#include "fixture.hpp"
#include "transport/arrow_ipc/arrow_result.hpp"
#include "transport/arrow_ipc/arrow_type_recovery.hpp"
#include "transport/arrow_ipc/fragment_stream.hpp"
#include "transport/arrow_ipc/stream_result.hpp"
#include "unit.hpp"

namespace fedtest {

using RefFactory = std::function<duckdb::unique_ptr<duckdb::TableRef>(duckdb::ClientContext&)>;

void RegisterRef(FedTestDB& t, const std::string& name, RefFactory factory);

class SignedGetStreamResult : public duckdb::FederationStreamResult {
 public:
  SignedGetStreamResult(FedTestDB& t, const std::string& bytes, const std::string& sql = "SELECT 1");

 protected:
  duckdb::unique_ptr<duckdb::FederationFragmentStream> OpenFragmentStream(bool schema_only,
                                                                          const duckdb::string& sql) override;
};

void RegisterBytesRef(FedTestDB& t, const std::string& name, const std::string& bytes,
                      duckdb::case_insensitive_map_t<duckdb::LogicalType> declared = {},
                      duckdb::optional_idx rows = duckdb::optional_idx());

class BareStreamResult : public duckdb::FederationStreamResult {
 public:
  using FederationStreamResult::CacheKey;
  using FederationStreamResult::FederationStreamResult;
  using FederationStreamResult::VerifyCachedSchemaAgainstArrival;

 protected:
  duckdb::unique_ptr<duckdb::FederationFragmentStream> OpenFragmentStream(bool, const duckdb::string&) override {
    throw duckdb::IOException("fedtest: this result opens no stream");
  }
};

ArrowSchema SchemaOfBytes(const std::string& bytes);

ArrowSchema SchemaOfQuery(FedTestDB& t, const std::string& sql);

std::string MetadataValue(const ArrowSchema& field, const std::string& key);

void PublishSchemaFor(FedTestDB& t, BareStreamResult& result, const std::string& sql);

duckdb::idx_t FirstHandleOf(duckdb::TableRef& ref);

}  // namespace fedtest
