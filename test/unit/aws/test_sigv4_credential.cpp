// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "aws/sigv4.hpp"
#include "sigv4_fixture.hpp"
#include "unit.hpp"

using namespace duckdb;
using namespace fedtest;
using namespace sigv4test;

FED_TEST(SignV4RegionPrecedence) {
  FedTestDB t(Bare());
  auto request = SuiteRequest("GET", "https://example.amazonaws.com/");
  request.region = "eu-west-1";
  auto signed_request = FederationSignV4(t.Instance(), SuiteCredentials(), request);
  CheckEq(signed_request.credential_scope, "20150830/eu-west-1/service/aws4_request",
          "the request's region overrides the credentials'");
}

FED_TEST(SignV4RefusesMissingServiceOrRegion) {
  FedTestDB t(Bare());
  auto request = SuiteRequest("GET", "https://example.amazonaws.com/");
  request.service.clear();
  CheckThrows([&] { FederationSignV4(t.Instance(), SuiteCredentials(), request); }, "without a service name",
              "empty service");
  auto no_region = SuiteCredentials();
  no_region.region.clear();
  CheckThrows([&] { FederationSignV4(t.Instance(), no_region, SuiteRequest("GET", "https://example.amazonaws.com/")); },
              "without a region", "no region anywhere");
}

FED_TEST(SignV4RefusesIncompleteCredentials) {
  FedTestDB t(Bare());
  auto request = SuiteRequest("GET", "https://example.amazonaws.com/");
  auto no_key = SuiteCredentials();
  no_key.access_key_id.clear();
  CheckThrows([&] { FederationSignV4(t.Instance(), no_key, request); }, "without an access key id",
              "empty access key id");
  auto no_secret = SuiteCredentials();
  no_secret.secret_access_key.clear();
  CheckThrows([&] { FederationSignV4(t.Instance(), no_secret, request); }, "without an access key id",
              "empty secret access key");
}
