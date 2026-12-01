// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <string>

#include "aws/athena_client.hpp"
#include "diagnostics/failure.hpp"

namespace fedtest {

inline duckdb::FederationSignedGetRequest RefusingSignedGet(duckdb::ClientContext& context,
                                                            const duckdb::FederationAthenaConfig& config,
                                                            const std::string& url) {
  return duckdb::FederationAthenaSignedGet(
      context, config, url, [](const duckdb::FederationHttpResult&, const duckdb::FederationAwsCredentials&) {
        return duckdb::FederationFailure{duckdb::FederationOperation::REQUEST, "refused"};
      });
}

}
