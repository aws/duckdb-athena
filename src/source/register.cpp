// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "source/register.hpp"

#include "aws/athena_client.hpp"
#include "aws/credentials.hpp"
#include "duckdb.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "engine/storage.hpp"
#include "settings/attach_options.hpp"
#include "source/athena_source.hpp"
#include "source/clear_cache.hpp"
#include "source/query.hpp"
#include "source/row_scan.hpp"

namespace duckdb {

void FedRegisterAthena(ExtensionLoader& loader) {
  auto& db = loader.GetDatabaseInstance();
  auto& config = DBConfig::GetConfig(db);
  ExtensionHelper::TryAutoLoadExtension(db, "httpfs");
  StorageExtension::Register(config, "athena", make_shared_ptr<FederationStorageExtension>());
  FedRegisterAthenaSource();
  RegisterFederationAthenaQueryFunction(loader);
  RegisterFederationAthenaClearCacheFunction(loader);
  RegisterAthenaRowScanFunction(loader);
  RegisterFederationAthenaSettings(config);
}

}  // namespace duckdb
