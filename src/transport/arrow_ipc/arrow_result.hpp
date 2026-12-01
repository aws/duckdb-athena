// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <functional>

#include "duckdb.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/arrow/arrow_wrapper.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/function/table/arrow.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include "engine/engine_compat.hpp"
#include "settings/settings.hpp"
#include "transport/arrow_ipc/stream_result.hpp"

namespace duckdb {

class FederationHttpStream;

void FederationWrapWithCompletenessGuard(ArrowArrayStream& inner, FederationHttpStream& http, ArrowArrayStream& out);

class FederationArrowResults : public ClientContextState {
 public:
  static const string& StateKey();

  static FederationArrowResults& Of(ClientContext& context);

  FederationArrowResults();
  ~FederationArrowResults() override;

  FederationStreamResult* AddStream(unique_ptr<FederationStreamResult> result);

  void QueryEnd() override;

  RebindQueryInfo OnRebindPreparedStatement(ClientContext& context, BindPreparedStatementCallbackInfo& info,
                                            RebindQueryInfo current_rebind) override;

  static constexpr idx_t DEFAULT_SCHEMA_CACHE_ENTRIES = 100;

  bool TryGetSchema(const string& key, ArrowSchema& out, bool* registry_spelled = nullptr);

  void PublishSchema(const string& key, const ArrowSchema& schema, unique_ptr<class FederationFragmentStream> stream,
                     bool registry_spelled = false);

  void RefreshSchema(const string& key, const ArrowSchema& schema);

  void SetSchemaCacheEntries(idx_t max_entries);

  void ClearSchemaCache();

  void ClearSchemaCacheForEndpoint(const string& endpoint);

  void ForgetSchema(const string& key);

  void CheckArrivedNames(const string& key, const string& request_sql, const vector<string>& names);

  unique_ptr<class FederationFragmentStream> TakeStream(const string& key);

  void Retain(unique_ptr<class FederationFragmentStream> stream);

 private:
  void EvictLocked(const string& keep);
  void ForgetLocked(const std::function<bool(const string&)>& matches);

 private:
  mutex lock_;
  vector<unique_ptr<FederationStreamResult>> streams_;

  struct KnownFragment;
  unordered_map<string, unique_ptr<KnownFragment>> known_;
  idx_t cache_max_entries_ = DEFAULT_SCHEMA_CACHE_ENTRIES;
  idx_t cache_clock_ = 0;
  vector<unique_ptr<class FederationFragmentStream>> retained_;
};

}
