// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "duckdb.hpp"
#include "duckdb/parser/parsed_expression.hpp"
#include "duckdb/parser/query_node.hpp"
#include "duckdb/parser/sql_statement.hpp"

namespace duckdb {

struct AthenaDialect {
  string name;
  string (*refusal)(const QueryNode& node, const Identifier& catalog);
  string (*expression_refusal)(const ParsedExpression& expression, const Identifier& catalog);
  string (*render)(const QueryNode& node);
  string (*render_statement)(const SQLStatement& statement);
};

extern const AthenaDialect ATHENA_DIALECT_V4;

extern const AthenaDialect ATHENA_DIALECT_NONE;

}
