// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "diagnostics/failure.hpp"

#include "duckdb/common/operator/cast_operators.hpp"

namespace duckdb {

namespace {

constexpr const char* LEADS[] = {
    "Athena: ",       "Athena ATTACH: ",  "Athena query: ",  "Athena scan: ", "Athena result: ",
    "Athena write: ", "Athena request: ", "Athena secret: ", "Athena Glue: ", "Athena S3 Tables: "};

static_assert(sizeof(LEADS) / sizeof(LEADS[0]) == static_cast<size_t>(FederationOperation::COUNT),
              "one lead per operation");

string EnvelopeMessage(const unordered_map<string, string>& fields, const string& raw) {
  const auto message = fields.find("exception_message");
  return message == fields.end() || message->second.empty() ? raw : message->second;
}

}

const char* FederationLead(FederationOperation operation) { return LEADS[static_cast<uint8_t>(operation)]; }

string FederationMessage(FederationOperation operation, const string& detail) {
  return FederationLead(operation) + detail;
}

string UnwrapSerializedException(const string& raw) {
  return EnvelopeMessage(StringUtil::ParseJSONMap(raw, true), raw);
}

FederationFailure FederationNestedFailure(const std::exception& ex) {
  const auto fields = StringUtil::ParseJSONMap(ex.what(), true);
  const auto detail = fields.find(FEDERATION_DETAIL_KEY);
  if (detail == fields.end()) {
    return {FederationOperation::NONE, EnvelopeMessage(fields, ex.what())};
  }
  const auto operation = fields.find(FEDERATION_OPERATION_KEY);
  uint8_t at = 0;
  const bool listed = operation != fields.end() &&
                      TryCast::Operation<string_t, uint8_t>(string_t(operation->second), at, true) &&
                      at < static_cast<uint8_t>(FederationOperation::COUNT);
  return {listed ? static_cast<FederationOperation>(at) : FederationOperation::NONE, detail->second};
}

string FederationNestedMessage(const std::exception& ex) { return FederationNestedFailure(ex).detail; }

}
