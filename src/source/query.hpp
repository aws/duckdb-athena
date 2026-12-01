// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "duckdb.hpp"

namespace duckdb {
class ExtensionLoader;

void RegisterFederationAthenaQueryFunction(ExtensionLoader& loader);

}  // namespace duckdb
