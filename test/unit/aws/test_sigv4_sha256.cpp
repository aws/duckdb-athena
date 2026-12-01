// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "aws/sigv4.hpp"
#include "sigv4_fixture.hpp"
#include "unit.hpp"

using namespace duckdb;
using namespace fedtest;
using namespace sigv4test;

namespace {

const char* const ABC_SHA256 = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";

}  // namespace

FED_TEST(Sha256HexOfKnownInputs) {
  FedTestDB t(Bare());
  CheckEq(FederationSha256Hex(t.Instance(), ""), EMPTY_SHA256, "SHA256 of the empty string");
  CheckEq(FederationSha256Hex(t.Instance(), "abc"), ABC_SHA256, "SHA256 of 'abc'");
}

FED_TEST(SignV4PayloadIsHashed) {
  FedTestDB t(Bare());
  auto request = SuiteRequest("POST", "https://example.amazonaws.com/");
  request.payload = "abc";
  auto signed_request = FederationSignV4(t.Instance(), SuiteCredentials(), request);
  CheckEq(signed_request.payload_hash, ABC_SHA256, "payload hash is SHA256 of the body");
  Check(StringUtil::EndsWith(signed_request.canonical_request, "\n" + signed_request.payload_hash),
        "payload hash ends the canonical request");
}
