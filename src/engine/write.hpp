// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "duckdb.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/parser/qualified_name.hpp"
#include "duckdb/parser/tableref.hpp"

namespace duckdb {

class ExtensionLoader;
class ClientContext;

constexpr const char* FEDERATION_BEGIN_SQL = "BEGIN TRANSACTION";
constexpr const char* FEDERATION_COMMIT_SQL = "COMMIT";
constexpr const char* FEDERATION_ROLLBACK_SQL = "ROLLBACK";

struct FederationExecuteOutcome {
  int64_t row_count = 0;
  bool unknown_transaction = false;
  string error;

  bool Failed() const { return !error.empty(); }
};

enum class FederationStatementResult : uint8_t { COUNT, STATEMENT_COUNT, EMPTY_COUNT, EMPTY_SUCCESS };

struct FederationDdlTable {
  QualifiedName name;
  bool stale = false;
  bool may_reuse_types = false;
  bool probe = false;
  vector<string> altered_columns;
  case_insensitive_map_t<LogicalType> declared;
};

constexpr const char* FEDERATION_WRITE_COUNT_COLUMN = "Count";
constexpr const char* FEDERATION_WRITE_SUCCESS_COLUMN = "Success";

void FederationRefuseIfStatementNestsAWrite(ClientContext& context, const Identifier& catalog);

}
