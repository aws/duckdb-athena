// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "aws/credentials.hpp"
#include "duckdb.hpp"
#include "duckdb/main/client_context.hpp"

namespace duckdb {

constexpr const char* GLUE_SERVICE = "glue";

struct FederationGlueColumn {
  string name;
  string glue_type;
  LogicalType type;
  bool mapped = false;
  bool ambiguous = false;
  bool partition_key = false;
};

struct FederationGlueTable {
  string name;
  string table_type;
  bool iceberg = false;
  optional_idx row_count;
  vector<FederationGlueColumn> columns;
};

void FederationGlueTypeToDuckDB(FederationGlueColumn& column);

string FederationGlueDefaultEndpoint(const string& region);

vector<string> FederationGlueGetCatalogs(ClientContext& context, const string& region, const string& endpoint,
                                         const string& parent_catalog_id, FederationCredentialProvider& credentials);

}
