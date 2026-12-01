// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <string>

namespace duckdb {

std::string FederationSchemaCacheKey(const std::string& endpoint, const std::string& identity,
                                     const std::string& transaction_id, const std::string& sql);

std::string FederationIdentityFingerprint(const std::string& access_key_id, const std::string& session_token_digest);
std::string FederationSchemaCacheGeneration(const std::string& endpoint);
void FederationBumpSchemaCacheGeneration(const std::string& endpoint);

}  // namespace duckdb
