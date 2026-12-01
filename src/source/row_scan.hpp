// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <functional>

#include "duckdb.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/function/table_function.hpp"

namespace duckdb {

constexpr idx_t ATHENA_TEXT_PREVIEW_BYTES = 200;

class Expression;
class ExtensionLoader;
struct FederationScanNarrowing;
class LogicalGet;
class TableCatalogEntry;
class TableRef;

struct AthenaRowCell {
  string value;
  bool is_null = false;
};

struct AthenaRowColumn {
  string name;
  LogicalType type;
};

class AthenaRowCursor {
 public:
  virtual ~AthenaRowCursor() = default;
  virtual bool Next(ClientContext& context, vector<AthenaRowCell>& row) = 0;
  void Project(vector<bool> wanted) { wanted_ = std::move(wanted); }
  const vector<bool>* Wanted() const { return wanted_.empty() ? nullptr : &wanted_; }

 private:
  vector<bool> wanted_;
};

using AthenaRowCursorOpen = std::function<unique_ptr<AthenaRowCursor>(
    ClientContext& context, const vector<idx_t>& projected, const FederationScanNarrowing& narrowing)>;

struct AthenaRowScanRequest {
  vector<AthenaRowColumn> columns;
  AthenaRowCursorOpen open;
  optional_idx estimated_rows;
  bool narrows = false;
  case_insensitive_set_t local_only;
  bool catalog_read = false;
  string relation;
  string from;
  string blocked;
};

string AthenaTextPreview(const string& text);

bool HasNullInside(const Vector& values, idx_t count);

string AthenaRowScanFunctionName();

TableFunction AthenaRowScanFunction();

void AthenaRowScanPushdownFilters(ClientContext& context, LogicalGet& get, FunctionData* bind_data,
                                  vector<unique_ptr<Expression>>& filters);

void RegisterAthenaRowScanFunction(ExtensionLoader& loader);

unique_ptr<FunctionData> MakeAthenaRowScanBindData(ClientContext& context, AthenaRowScanRequest request,
                                                   optional_ptr<TableCatalogEntry> table = nullptr);

unique_ptr<TableRef> MakeAthenaRowScanRef(ClientContext& context, AthenaRowScanRequest request);

}  // namespace duckdb
