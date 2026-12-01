// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/string.hpp"

namespace duckdb {

class BoundAtClause;

string FederationTimeTravelClause(optional_ptr<const BoundAtClause> at_clause);

}
