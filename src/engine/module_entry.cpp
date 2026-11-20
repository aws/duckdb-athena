// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#ifndef DUCKDB_EXTENSION_MAIN
#define DUCKDB_EXTENSION_MAIN
#endif

#include "duckdb.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "engine/register.hpp"
#include "source/register.hpp"
#include "source/type_registry.hpp"

namespace duckdb {

static void LoadAthena(ExtensionLoader& loader) {
  FedSharedRegister(loader, "athena", ATHENA_TYPE_DETAILS_KEY);
  FedRegisterAthena(loader);
}

}  // namespace duckdb

extern "C" {
DUCKDB_CPP_EXTENSION_ENTRY(athena, loader) { duckdb::LoadAthena(loader); }
}
