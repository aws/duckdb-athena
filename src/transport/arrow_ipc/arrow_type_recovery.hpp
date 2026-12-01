// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "duckdb.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/arrow/arrow_wrapper.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/function/table/arrow.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include "engine/engine_compat.hpp"
#include "settings/settings.hpp"
#include "transport/arrow_ipc/schema_compare.hpp"

namespace duckdb {

struct DBConfig;

void RegisterFederationArrowExtensions(DBConfig& config);

int AppendArrowFieldMetadata(ArrowSchema& field, const std::vector<std::pair<string, string>>& pairs);

string AthenaTypeDetailsOf(const ArrowSchema& field);

bool TryBindSpelling(ClientContext& context, const string& spelled, LogicalType& bound, string& why);

void FederationDeepCopySchema(const ArrowSchema& from, ArrowSchema& to, const char* out_of_memory);

idx_t RecoverUntaggedColumnTypes(ArrowSchema& schema, const case_insensitive_map_t<LogicalType>& declared);

case_insensitive_map_t<LogicalType> DeclaredWithSourceTypeDetails(ClientContext& context, const ArrowSchema& schema,
                                                                  const case_insensitive_map_t<LogicalType>& declared);

}  // namespace duckdb
