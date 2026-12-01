// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "aws/sigv4.hpp"
#include "sigv4_fixture.hpp"
#include "unit.hpp"

using namespace duckdb;
using namespace fedtest;
using namespace sigv4test;

FED_TEST(SignV4TrimsAndCollapsesHeaderValues) {
  FedTestDB t(Bare());
  auto request = SuiteRequest("GET", "https://example.amazonaws.com/");
  request.headers.emplace_back("X-Spaced", "  a \t  b   c  ");
  auto signed_request = FederationSignV4(t.Instance(), SuiteCredentials(), request);
  Check(Contains(signed_request.canonical_request, "\nx-spaced:a b c\n"),
        "trimmed and collapsed: " + signed_request.canonical_request);
  CheckEq(HeaderValue(signed_request, "X-Spaced"), "  a \t  b   c  ", "the wire value is not rewritten");
}

FED_TEST(SignV4JoinsDuplicateHeaderNames) {
  FedTestDB t(Bare());
  auto request = SuiteRequest("GET", "https://example.amazonaws.com/");
  request.headers.emplace_back("X-Dup", "one");
  request.headers.emplace_back("x-dup", "two");
  auto signed_request = FederationSignV4(t.Instance(), SuiteCredentials(), request);
  Check(Contains(signed_request.canonical_request, "\nx-dup:one,two\n"),
        "duplicates joined in the order given: " + signed_request.canonical_request);
  CheckEq(signed_request.signed_headers, "host;x-amz-date;x-dup", "a duplicated name is signed once");
}

FED_TEST(SignV4SessionTokenIsSigned) {
  FedTestDB t(Bare());
  auto credentials = SuiteCredentials();
  credentials.session_token = "TOKEN/abc=";
  auto signed_request =
      FederationSignV4(t.Instance(), credentials, SuiteRequest("GET", "https://example.amazonaws.com/"));
  CheckEq(signed_request.signed_headers, "host;x-amz-date;x-amz-security-token", "the token is a signed header");
  Check(Contains(signed_request.canonical_request, "\nx-amz-security-token:TOKEN/abc=\n"),
        "token in the canonical headers");
  CheckEq(HeaderValue(signed_request, "X-Amz-Security-Token"), "TOKEN/abc=", "token goes on the wire");
  Check(signed_request.headers.back().first == "Authorization", "Authorization is the last header");
}

FED_TEST(SignV4RefusesReservedHeaders) {
  FedTestDB t(Bare());
  for (auto name : {"Host", "X-Amz-Date", "authorization", "X-AMZ-SECURITY-TOKEN"}) {
    auto request = SuiteRequest("GET", "https://example.amazonaws.com/");
    request.headers.emplace_back(name, "x");
    CheckThrows([&] { FederationSignV4(t.Instance(), SuiteCredentials(), request); },
                string("header '") + name + "' is set by the signer", string("reserved header ") + name);
  }
}
