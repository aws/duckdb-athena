// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "duckdb/common/identifier.hpp"

namespace duckdb {
class ClientContext;
class FederationCatalog;
class QueryNode;
class TableRef;

void CountRelationNames(const TableRef& ref, identifier_map_t<idx_t>& counts);

void DropRedundantQualifiers(const FederationCatalog& catalog, ClientContext& context, QueryNode& node);

}  // namespace duckdb
