// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "aws/sigv4.hpp"
#include "sigv4_fixture.hpp"
#include "unit.hpp"

using namespace duckdb;
using namespace fedtest;
using namespace sigv4test;

FED_TEST(SignV4GetVanillaVector) {
  FedTestDB t(Bare());
  auto signed_request =
      FederationSignV4(t.Instance(), SuiteCredentials(), SuiteRequest("GET", "https://example.amazonaws.com/"));
  CheckEq(
      signed_request.canonical_request,
      string("GET\n/\n\nhost:example.amazonaws.com\nx-amz-date:20150830T123600Z\n\nhost;x-amz-date\n") + EMPTY_SHA256,
      "get-vanilla canonical request");
  CheckEq(signed_request.string_to_sign,
          "AWS4-HMAC-SHA256\n20150830T123600Z\n20150830/us-east-1/service/aws4_request\n"
          "bb579772317eb040ac9ed261061d46c1f17a8133879d6129b6e1c25292927e63",
          "get-vanilla string to sign");
  CheckEq(signed_request.credential_scope, "20150830/us-east-1/service/aws4_request", "credential scope");
  CheckEq(signed_request.signed_headers, "host;x-amz-date", "signed headers");
  CheckEq(signed_request.payload_hash, EMPTY_SHA256, "payload hash of an empty body");
  CheckEq(signed_request.signature, "5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31",
          "get-vanilla signature");
  CheckEq(signed_request.authorization,
          "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, "
          "SignedHeaders=host;x-amz-date, Signature=5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31",
          "get-vanilla Authorization header");
  CheckEq(HeaderValue(signed_request, "X-Amz-Date"), AWS_SUITE_DATE, "X-Amz-Date goes on the wire");
  CheckEq(HeaderValue(signed_request, "Authorization"), signed_request.authorization, "Authorization goes on the wire");
  CheckEq(HeaderValue(signed_request, "X-Amz-Security-Token"), "<absent>", "no token for a long-term key");
  Check(signed_request.headers.size() == 2, "only the two signer headers for a request with none of its own");
}

FED_TEST(SignV4GetVanillaQueryOrderKeyCaseVector) {
  FedTestDB t(Bare());
  auto signed_request =
      FederationSignV4(t.Instance(), SuiteCredentials(),
                       SuiteRequest("get", "https://example.amazonaws.com/?Param2=value2&Param1=value1"));
  Check(StringUtil::StartsWith(signed_request.canonical_request, "GET\n/\nParam1=value1&Param2=value2\n"),
        "method upper-cased and query sorted: " + signed_request.canonical_request);
  CheckEq(signed_request.signature, "b97d918cfa904a5beff61c982a1b6f458b799221646efd99d3219ec94cdf2500",
          "get-vanilla-query-order-key-case signature");
}

FED_TEST(SignV4PostVanillaVector) {
  FedTestDB t(Bare());
  auto signed_request =
      FederationSignV4(t.Instance(), SuiteCredentials(), SuiteRequest("POST", "https://example.amazonaws.com/"));
  CheckEq(signed_request.signature, "5da7c1a2acd57cee7505fc6676e4e544621c30862966e37dddb68e92efbe5d6b",
          "post-vanilla signature");
}

FED_TEST(SignV4PostHeaderKeySortVector) {
  FedTestDB t(Bare());
  auto request = SuiteRequest("POST", "https://example.amazonaws.com/");
  request.headers.emplace_back("My-Header1", "value1");
  auto signed_request = FederationSignV4(t.Instance(), SuiteCredentials(), request);
  CheckEq(signed_request.signed_headers, "host;my-header1;x-amz-date", "header names lower-cased and sorted");
  CheckEq(signed_request.signature, "c5410059b04c1ee005303aed430f6e6645f61f4dc9e1461ec8f8916fdf18852c",
          "post-header-key-sort signature");
  CheckEq(HeaderValue(signed_request, "My-Header1"), "value1", "caller headers go on the wire as given");
}
