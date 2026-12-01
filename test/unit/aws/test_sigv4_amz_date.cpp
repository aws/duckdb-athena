// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "aws/sigv4.hpp"
#include "sigv4_fixture.hpp"
#include "unit.hpp"

using namespace duckdb;
using namespace fedtest;
using namespace sigv4test;

FED_TEST(AmzDateNowHasTheAwsShape) {
  auto now = FederationAmzDateNow();
  Check(now.size() == 16 && now[8] == 'T' && now[15] == 'Z', "YYYYMMDDTHHMMSSZ: " + now);
  Check(now.substr(0, 2) == "20", "a plausible year: " + now);
}

FED_TEST(SignV4UsesNowWhenNoDateGiven) {
  FedTestDB t(Bare());
  auto request = SuiteRequest("GET", "https://example.amazonaws.com/");
  request.amz_date.clear();
  auto signed_request = FederationSignV4(t.Instance(), SuiteCredentials(), request);
  auto date = HeaderValue(signed_request, "X-Amz-Date");
  Check(date.size() == 16 && date[8] == 'T', "a current timestamp is used: " + date);
  Check(StringUtil::StartsWith(signed_request.credential_scope, date.substr(0, 8) + "/"),
        "the scope date matches the timestamp");
}

FED_TEST(SignV4RefusesMalformedTimestamps) {
  FedTestDB t(Bare());
  for (auto bad : {"20150830", "20150830X123600Z", "20150830T123600X", "20150830T123600ZZ", "ABCDEFGHTIJKLMNZ",
                   "2015083xT123600Z", "20150830T12360xZ"}) {
    auto request = SuiteRequest("GET", "https://example.amazonaws.com/");
    request.amz_date = bad;
    CheckThrows([&] { FederationSignV4(t.Instance(), SuiteCredentials(), request); }, "is not an AWS request timestamp",
                string("timestamp ") + bad);
  }
}
