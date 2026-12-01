// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "aws/sigv4.hpp"
#include "sigv4_fixture.hpp"
#include "unit.hpp"

using namespace duckdb;
using namespace fedtest;
using namespace sigv4test;

FED_TEST(SignV4DropsDefaultPortsOnly) {
  FedTestDB t(Bare());
  auto host_of = [&](const string& url) {
    auto signed_request = FederationSignV4(t.Instance(), SuiteCredentials(), SuiteRequest("GET", url));
    auto start = signed_request.canonical_request.find("host:") + 5;
    return signed_request.canonical_request.substr(start, signed_request.canonical_request.find('\n', start) - start);
  };
  CheckEq(host_of("https://h.example:443/"), "h.example", "https :443 dropped");
  CheckEq(host_of("http://h.example:80/"), "h.example", "http :80 dropped");
  CheckEq(host_of("https://h.example:8443/"), "h.example:8443", "non-default port kept");
  CheckEq(host_of("http://h.example:443/"), "h.example:443", ":443 is only default for https");
  CheckEq(host_of("HTTPS://h.example:443"), "h.example", "scheme compared case-insensitively, no path");
  CheckEq(host_of("https://[::1]:443/"), "[::1]", "an IPv6 literal's default port is dropped");
  CheckEq(host_of("https://[::1]:8443/"), "[::1]:8443", "an IPv6 literal's non-default port is kept");
  CheckEq(host_of("https://[::1]/"), "[::1]", "an IPv6 literal's own colons are not a port");
}

FED_TEST(SignV4CanonicalUri) {
  FedTestDB t(Bare());
  auto uri_of = [&](const string& url) {
    auto canonical = FederationSignV4(t.Instance(), SuiteCredentials(), SuiteRequest("GET", url)).canonical_request;
    auto start = canonical.find('\n') + 1;
    return canonical.substr(start, canonical.find('\n', start) - start);
  };
  CheckEq(uri_of("https://h.example"), "/", "no path signs as '/'");
  CheckEq(uri_of("https://h.example?a=1"), "/", "query with no path signs as '/'");
  CheckEq(uri_of("https://h.example/a b/c%20d"), "/a%20b/c%20d", "segments encoded once, escapes not doubled");
  CheckEq(uri_of("https://h.example/x~y/z*"), "/x~y/z%2A", "reserved bytes encoded per segment");
  CheckEq(uri_of("https://h.example/a//b"), "/a//b", "an interior empty segment is kept, as before");
  CheckEq(uri_of("https://h.example/a/"), "/a/", "a trailing slash is kept as S3 requires");
  CheckEq(uri_of("https://h.example/a//"), "/a//", "a double trailing slash is kept as S3 requires");
}

FED_TEST(SignV4RefusesBadUrls) {
  FedTestDB t(Bare());
  CheckThrows(
      [&] { FederationSignV4(t.Instance(), SuiteCredentials(), SuiteRequest("GET", "example.amazonaws.com/")); },
      "must be absolute with a scheme", "URL without a scheme");
  CheckThrows([&] { FederationSignV4(t.Instance(), SuiteCredentials(), SuiteRequest("GET", "https:///path")); },
              "the URL names no host", "URL without a host");
  CheckThrows([&] { FederationSignV4(t.Instance(), SuiteCredentials(), SuiteRequest("GET", "https://")); },
              "the URL names no host", "URL that is only a scheme");
}
