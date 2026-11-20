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

//===--------------------------------------------------------------------===//
// Scan refs in SQL
//
// A replacement scan resolves `fedref_<name>` by calling a factory at bind time, inside the query that
// binds it - the same moment the catalog builds a remote scan ref in production. So each statement gets
// a fresh result registered against its own context, and SQL around it (joins, CTEs, PREPARE) works.
// The factories belong to the database they were registered on and die with it, so a name a test
// forgot to register fails to bind instead of reaching a factory from an earlier test.
//===--------------------------------------------------------------------===//

using RefFactory = std::function<duckdb::unique_ptr<duckdb::TableRef>(duckdb::ClientContext&)>;

//! Install the replacement scan on `t` once, then map `name` to `factory` for that database.
void RegisterRef(FedTestDB& t, const std::string& name, RefFactory factory);

class SignedGetStreamResult : public duckdb::FederationStreamResult {
 public:
  SignedGetStreamResult(FedTestDB& t, const std::string& bytes, const std::string& sql = "SELECT 1");

 protected:
  duckdb::unique_ptr<duckdb::FederationFragmentStream> OpenFragmentStream(bool schema_only,
                                                                          const duckdb::string& sql) override;
};

//! A streamed scan over fixed IPC bytes.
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

//! The handle a scan ref carries as its first argument, read off its SQL rendering
//! `<scan>(0x1e, 0x..., 0x...)`; 0 if there is none.
duckdb::idx_t FirstHandleOf(duckdb::TableRef& ref);

}  // namespace fedtest
