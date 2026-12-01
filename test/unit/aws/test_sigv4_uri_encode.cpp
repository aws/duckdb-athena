// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "aws/sigv4.hpp"
#include "unit.hpp"

using namespace duckdb;
using namespace fedtest;

FED_TEST(UriEncodeLeavesUnreservedBytesAlone) {
  CheckEq(FederationUriEncode("AZaz09-._~", true), "AZaz09-._~", "unreserved characters pass through");
}

FED_TEST(UriEncodeSlashDependsOnFlag) {
  CheckEq(FederationUriEncode("a/b", false), "a/b", "a path keeps its slashes");
  CheckEq(FederationUriEncode("a/b", true), "a%2Fb", "a query value encodes slashes");
}

FED_TEST(UriEncodeUsesUppercasePercentTwenty) {
  CheckEq(FederationUriEncode("a b+c*d=e", true), "a%20b%2Bc%2Ad%3De",
          "space is %20 (not +), reserved bytes are percent-encoded");
  CheckEq(FederationUriEncode("\x1a", true), "%1A", "hex digits are uppercase");
  CheckEq(FederationUriEncode("\xc3\xa9", true), "%C3%A9", "each non-ASCII byte is encoded on its own");
  CheckEq(FederationUriEncode("", true), "", "empty input encodes to empty");
}
