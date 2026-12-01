// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "aws/result_output.hpp"

namespace duckdb {

FederationResultOutputDecision FederationCheckAthenaResultOutput(const std::string& output_location) {
  FederationResultOutputDecision result;
  if (output_location.empty()) {
    result.ok = true;
    return result;
  }
  result.error = "OutputLocation '" + output_location +
                 "' is set from SQL and would let a query write Athena results to a bucket in another account. Drop "
                 "the OutputLocation/S3OutputLocation option, since results go to the location the Athena workgroup "
                 "itself provides, its configured S3 location or Athena-managed storage, which an administrator sets "
                 "and a query cannot redirect to another account.";
  return result;
}

FederationResultOutputDecision FederationCheckAthenaResultHome(bool managed_results_enabled, bool has_output_location,
                                                               const std::string& workgroup) {
  FederationResultOutputDecision result;
  if (managed_results_enabled || has_output_location) {
    result.ok = true;
    return result;
  }
  result.error = "workgroup '" + workgroup +
                 "' has no query result location: it neither stores results in Athena-managed storage nor configures "
                 "an S3 result location, and this extension never supplies a client OutputLocation, so every query it "
                 "submits would fail with \"No output location provided\". Set a result location or enable managed "
                 "query results on the workgroup, or name another one.";
  return result;
}

}  // namespace duckdb
