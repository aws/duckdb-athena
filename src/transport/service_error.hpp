// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <exception>

#include "duckdb.hpp"
#include "transport/http_transport.hpp"

namespace duckdb {

struct FederationServiceError {
  string service;
  string operation;
  string target;
  int status = -1;
  string error_type;
  string athena_error_code;
  string message;
  string request_id;
  string extended_request_id;
  string hint;

  string Detail() const;

  string Lead() const;

  string Failure() const;

  string Text() const;
};

FederationServiceError FederationServiceErrorFrom(const string& service, const string& operation, const string& target,
                                                  const FederationHttpResult& answer, const string& source = "",
                                                  const string& region = "");

class FederationExecutionEnded final : public IOException {
 public:
  FederationExecutionEnded(const unordered_map<string, string>& extra_info, const string& message)
      : IOException(extra_info, message) {}
  bool warning_promoted = false;
};

constexpr const char* FEDERATION_ERROR_STATUS_KEY = "service_status";
constexpr const char* FEDERATION_ERROR_TYPE_KEY = "service_error_type";

unordered_map<string, string> FederationServiceErrorInfo(const FederationServiceError& error);
bool FederationAnsweredWith(const std::exception& ex, int status, const string& error_type);
string FederationWithoutTrailingPeriod(string text);

string FederationFollowedBy(const string& text, const string& sentence);

}
