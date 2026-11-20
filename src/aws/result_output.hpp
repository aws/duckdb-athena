// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <string>

namespace duckdb {

struct FederationResultOutputDecision {
  bool ok = false;
  std::string error;
};

FederationResultOutputDecision FederationCheckAthenaResultOutput(const std::string& output_location);

FederationResultOutputDecision FederationCheckAthenaResultHome(bool managed_results_enabled, bool has_output_location,
                                                               const std::string& workgroup);

}  // namespace duckdb
