// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <string>

#include "aws/athena_client.hpp"

namespace duckdb {

vector<FederationAthenaColumnMeta> FederationParseAthenaMetadataSidecar(const std::string& raw_metadata);

}  // namespace duckdb
