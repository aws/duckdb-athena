// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "source/time_travel.hpp"

#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/tableref/at_clause.hpp"
#include "duckdb/planner/tableref/bound_at_clause.hpp"

namespace duckdb {

string FederationTimeTravelClause(optional_ptr<const BoundAtClause> at_clause) {
  if (!at_clause) {
    return string();
  }
  return " " + AtClause(at_clause->Unit(), ConstantExpression::FromValue(at_clause->GetValue())).ToString();
}

}
