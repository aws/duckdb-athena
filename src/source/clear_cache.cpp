// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "source/clear_cache.hpp"

#include "duckdb/function/table_function.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "engine/catalog.hpp"
#include "engine/metadata_cache.hpp"
#include "transport/arrow_ipc/arrow_result.hpp"

namespace duckdb {

namespace {

unique_ptr<FunctionData> ClearCacheBind(ClientContext&, TableFunctionBindInput&, vector<LogicalType>& return_types,
                                        vector<Identifier>& names) {
  return_types.emplace_back(LogicalType::BOOLEAN);
  names.emplace_back("Success");
  return make_uniq<TableFunctionData>();
}

void ClearCaches(ClientContext& context, TableFunctionInput&, DataChunk&) {
  for (auto& database : DatabaseManager::Get(context).GetDatabases(context)) {
    if (auto* catalog = dynamic_cast<FederationCatalog*>(&database->GetCatalog())) {
      catalog->ClearCache();
      FederationMetadataCache::Invalidate(context, *catalog);
    }
  }
  if (auto results = context.registered_state->Get<FederationArrowResults>(FederationArrowResults::StateKey())) {
    results->ClearSchemaCache();
  }
}

}

void RegisterFederationAthenaClearCacheFunction(ExtensionLoader& loader) {
  loader.RegisterFunction(TableFunction("athena_clear_cache", {}, ClearCaches, ClearCacheBind));
}

}
