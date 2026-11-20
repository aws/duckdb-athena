// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "duckdb.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/parser/parsed_expression.hpp"
#include "duckdb/parser/query_node.hpp"
#include "duckdb/parser/sql_statement.hpp"

namespace duckdb {

class StarExpression;

enum class FederationDialect : uint8_t { DUCKDB = 0, FOREIGN = 1, SOURCE = 2 };

FederationDialect ParseFederationDialect(const string& declared);

const char* FederationDialectDefaultName(FederationDialect dialect);

bool TableFreeSelect(const QueryNode& node);

bool PortableSqlAccepts(const QueryNode& node, const Identifier& catalog, bool tables_allowed = true);

bool PortableSqlAccepts(const ParsedExpression& expression, const Identifier& catalog);

bool IdentifierFoldsSafely(const string& name);

bool StarHasModifiers(const StarExpression& star);

optional_ptr<const Identifier> DdlRenameTarget(const SQLStatement& statement);

}  // namespace duckdb
