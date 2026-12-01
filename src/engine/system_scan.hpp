// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "duckdb.hpp"
#include "duckdb/main/config.hpp"

namespace duckdb {

void FederationRegisterSystemScanPruning(DBConfig& config);

}
