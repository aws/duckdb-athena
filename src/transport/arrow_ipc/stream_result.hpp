// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <chrono>
#include <condition_variable>
#include <functional>

#include "duckdb.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/arrow/arrow_wrapper.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/function/table/arrow.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include "engine/engine_compat.hpp"
#include "settings/settings.hpp"

namespace duckdb {

class FederationArrowResults;
class FederationFragmentStream;
struct FederationSignedGetRequest;

constexpr const char* FEDERATION_SCHEMA_CACHE_ENTRIES_SETTING = "athena_schema_cache_entries";

struct FederationTableRead {
  string from;
  case_insensitive_set_t text_columns;
};

inline string FederationSelectHead(const FederationTableRead& read, const vector<string>& names, bool identity) {
  if (identity && read.text_columns.empty()) {
    return "SELECT * FROM " + read.from;
  }
  vector<string> items;
  for (const auto& name : names) {
    const auto quoted = SQLIdentifier::ToString(name);
    items.push_back(read.text_columns.count(name) ? "CAST(" + quoted + " AS VARCHAR) AS " + quoted : quoted);
  }
  return "SELECT " + StringUtil::Join(items, ", ") + " FROM " + read.from;
}

struct FederationScanRead {
  string head;
  string sql;
  vector<idx_t> wire;
};

struct FederationPlannedOrigin {
  optional_ptr<TableCatalogEntry> table;
  idx_t column = 0;
  string name;
};

class FederationStreamResult {
 public:
  FederationStreamResult(ClientContext& context, string endpoint, string sql, idx_t queue_max_bytes,
                         string transaction_id = string(), string identity_fingerprint = string());
  virtual ~FederationStreamResult();

  FederationStreamResult(const FederationStreamResult&) = delete;
  FederationStreamResult& operator=(const FederationStreamResult&) = delete;

  idx_t Handle() const { return handle_; }

  static void GetSchema(ArrowArrayStream* factory, ArrowSchema& schema);
  static unique_ptr<ArrowArrayStreamWrapper> Produce(uintptr_t handle, ArrowStreamParameters& parameters);
  static unique_ptr<ArrowArrayStreamWrapper> ProduceRead(uintptr_t handle, const FederationScanNarrowing* narrowing,
                                                         ArrowStreamParameters& parameters);

  void SetDeclaredTypes(case_insensitive_map_t<LogicalType> declared);

  bool TrySetDeclaredSchema(const vector<string>& names, const vector<LogicalType>& types,
                            vector<FederationPlannedOrigin> origins = {}, vector<bool> fixed_names = {});

  const vector<FederationPlannedOrigin>& PlannedOrigins() const { return planned_origins_; }

  bool PlannedNameIsFixed(idx_t column) const { return planned_fixed_names_.empty() || planned_fixed_names_[column]; }

  bool HasDeclaredSchema() const { return !planned_types_.empty(); }

  virtual bool DefersDataQuery() const { return HasDeclaredSchema(); }

  void SetTableRead(FederationTableRead read);

  const FederationTableRead* TableRead() const { return table_read_.get(); }

  void MarkOpenedByTableScan() { opened_by_table_scan_ = true; }

  bool OpenedByTableScan() const { return opened_by_table_scan_; }

  static constexpr std::chrono::milliseconds REOPEN_WAIT_SLICE{100};

  void ReadExecutionAgainOnRescan() { rereads_ = true; }

  FederationScanRead RenderRead(const ArrowProjectedColumns& projection, const vector<string>& conjuncts);

  virtual idx_t StatementByteLimit() const { return 0; }

  void ResolveExecutionSchema(ArrowSchema& schema);

  const vector<pair<string, string>>& ArrivedColumns();

  void CopyArrivedSchema(ArrowSchema& out);

  idx_t DecodeThreads();
  idx_t DecodeBudgetBytes();

 protected:
  virtual bool SupportsDeclaredSchema() const { return false; }

  virtual unique_ptr<FederationFragmentStream> OpenFragmentStream(bool schema_only, const string& sql) = 0;

  virtual void DiscoverResultSchemaLocked(FederationArrowResults& held, const string& key);

  virtual void VerifyBoundSchemaAgainstArrival(const ArrowSchema& got, const vector<idx_t>& wire) {}

  virtual void VerifyCachedSchemaAgainstArrival(const ArrowSchema& got, const vector<idx_t>& wire);

  void EnsureArrivedLocked();

  unique_ptr<ArrowSchemaWrapper> ExpectedArrivalLocked(const vector<idx_t>& wire);

  const char* ForgetStaleCacheEntryLocked();

  string CacheKey() const;

  optional_ptr<ClientContext> context_;
  string sql_;
  idx_t queue_max_bytes_;
  mutex schema_lock_;
  ArrowSchema arrived_{};
  bool arrived_ready_ = false;
  bool schema_from_cache_ = false;
  bool cached_registry_spelled_ = false;
  case_insensitive_map_t<LogicalType> declared_;

 private:
  idx_t handle_ = 0;

  string endpoint_;
  string transaction_id_;
  string identity_fingerprint_;

  void VerifyArrivedNames(const ArrowSchema& got, const string& request_sql);
  void VerifyArrivalTypeDetails(const ArrowSchema& got);
  void VerifyArrival(const ArrowSchema& got, const FederationScanRead& read, bool opened_here);
  unique_ptr<FederationFragmentStream> StreamFor(FederationArrowResults& held, const string& sql, bool& opened_here);
  std::function<FederationSignedGetRequest()> AwaitOrClaimReopen();
  void PublishReopen(std::function<FederationSignedGetRequest()> reopen);
  FederationScanRead ReadFor(const FederationScanNarrowing* narrowing, ArrowStreamParameters& parameters);
  FederationScanRead ProjectedRead(const ArrowProjectedColumns& projection);
  string BudgetedWhere(const string& head, const vector<string>& conjuncts);

  void CopyArrivedLocked(ArrowSchema& out);
  const case_insensitive_map_t<LogicalType>& TypedLocked();

  mutex names_lock_;
  bool names_cached_{false};
  vector<pair<string, string>> arrived_columns_;

  case_insensitive_map_t<LogicalType> typed_;
  bool typed_ready_ = false;
  vector<string> planned_names_;
  vector<LogicalType> planned_types_;
  vector<FederationPlannedOrigin> planned_origins_;
  vector<bool> planned_fixed_names_;

  idx_t PlannedColumnCountLocked();

  unique_ptr<FederationTableRead> table_read_;
  bool opened_by_table_scan_ = false;

  bool rereads_ = false;
  bool opening_ = false;
  mutex reopen_lock_;
  std::condition_variable reopen_ready_;
  std::function<FederationSignedGetRequest()> reopen_;
};

FederationStreamResult& FederationStreamResultOf(uintptr_t handle);

}  // namespace duckdb
