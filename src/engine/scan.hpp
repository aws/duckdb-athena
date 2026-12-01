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
#include "transport/arrow_ipc/stream_result.hpp"

namespace duckdb {

class Expression;
class ExtensionLoader;
class FederationCatalog;
class LogicalGet;

void RegisterFederationArrowScan(ExtensionLoader& loader);

unique_ptr<NodeStatistics> FederationArrowScanCardinality(ClientContext& context, const FunctionData* bind_data);

void SetFederationScanRowEstimate(idx_t handle, idx_t rows);

struct FederationTableScanFunctionData : public FederationArrowScanData {
  FederationTableScanFunctionData(federation_stream_produce_t produce, federation_stream_get_schema_t get_schema,
                                  uintptr_t handle, TableCatalogEntry& table)
      : FederationArrowScanData(produce, get_schema, handle), table(table) {}

  reference<TableCatalogEntry> table;
};

optional_ptr<TableCatalogEntry> FederationTableScanTable(optional_ptr<const FunctionData> bind_data);

void FederationSetTableScanHook(TableFunction& function);

void FederationScanPushdownFilters(ClientContext& context, LogicalGet& get, FunctionData* bind_data,
                                   vector<unique_ptr<Expression>>& filters);

void FederationCollectScanConjuncts(ClientContext& context, const LogicalGet& get, FederationCatalog& catalog,
                                    const FederationTableRead& read, const case_insensitive_set_t& local_only,
                                    idx_t limit, const vector<unique_ptr<Expression>>& filters,
                                    FederationScanNarrowing& narrowing);

unique_ptr<TableRef> MakeArrowIpcStreamScanRef(ClientContext& context, unique_ptr<FederationStreamResult> result,
                                               const case_insensitive_map_t<LogicalType>& declared,
                                               optional_idx estimated_rows = optional_idx());

}  // namespace duckdb
