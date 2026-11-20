// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "transport/arrow_ipc/schema_cache_key.hpp"

#include <mutex>
#include <unordered_map>

namespace duckdb {

namespace {

std::mutex generation_lock;
std::unordered_map<std::string, unsigned long long> generations;

}

std::string FederationSchemaCacheKey(const std::string& endpoint, const std::string& identity,
                                     const std::string& transaction_id, const std::string& sql) {
  std::string key = endpoint;
  key += '\n';
  if (!identity.empty()) {
    key += identity;
    key += '\n';
  }
  key += transaction_id;
  key += '\n';
  key += sql;
  return key;
}

std::string FederationIdentityFingerprint(const std::string& access_key_id, const std::string& session_token_digest) {
  if (session_token_digest.empty()) {
    return access_key_id;
  }
  return access_key_id + ":" + session_token_digest;
}

std::string FederationSchemaCacheGeneration(const std::string& endpoint) {
  std::lock_guard<std::mutex> guard(generation_lock);
  return std::to_string(generations[endpoint]);
}

void FederationBumpSchemaCacheGeneration(const std::string& endpoint) {
  std::lock_guard<std::mutex> guard(generation_lock);
  generations[endpoint]++;
}

}  // namespace duckdb
