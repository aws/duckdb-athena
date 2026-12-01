// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <string>

#include "aws/credentials.hpp"
#include "aws/sigv4.hpp"
#include "fixture.hpp"

namespace sigv4test {

inline constexpr const char* AWS_SUITE_KEY = "AKIDEXAMPLE";
inline constexpr const char* AWS_SUITE_SECRET = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY";
inline constexpr const char* AWS_SUITE_DATE = "20150830T123600Z";
inline constexpr const char* EMPTY_SHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

inline duckdb::FederationAwsCredentials SuiteCredentials() {
  duckdb::FederationAwsCredentials credentials;
  credentials.access_key_id = AWS_SUITE_KEY;
  credentials.secret_access_key = AWS_SUITE_SECRET;
  credentials.region = "us-east-1";
  return credentials;
}

inline duckdb::FederationSignRequestInput SuiteRequest(const std::string& method, const std::string& url) {
  duckdb::FederationSignRequestInput request;
  request.method = method;
  request.url = url;
  request.service = "service";
  request.amz_date = AWS_SUITE_DATE;
  return request;
}

inline std::string HeaderValue(const duckdb::FederationSignedRequest& signed_request, const std::string& name) {
  for (auto& header : signed_request.headers) {
    if (header.first == name) {
      return header.second;
    }
  }
  return "<absent>";
}

inline fedtest::FixtureOptions Bare() {
  fedtest::FixtureOptions options;
  options.register_extension = false;
  options.fake_http = false;
  options.secret_types = false;
  options.default_credentials = false;
  return options;
}

}  // namespace sigv4test
