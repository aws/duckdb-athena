// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "aws/sigv4.hpp"
#include "unit.hpp"

using namespace duckdb;
using namespace fedtest;

FED_TEST(CanonicalQueryEmpty) {
  CheckEq(FederationCanonicalQueryString(""), "", "no query canonicalises to the empty string");
  CheckEq(FederationCanonicalQueryString("&&"), "", "only separators canonicalise to the empty string");
}

FED_TEST(CanonicalQuerySortsByEncodedNameThenValue) {
  CheckEq(FederationCanonicalQueryString("b=2&a=1"), "a=1&b=2", "sorted by name");
  CheckEq(FederationCanonicalQueryString("a=2&a=1"), "a=1&a=2", "a repeated name sorts by value");
  CheckEq(FederationCanonicalQueryString("Param2=value2&Param1=value1"), "Param1=value1&Param2=value2",
          "case-sensitive byte order");
  CheckEq(FederationCanonicalQueryString("b=1&a%20b=2"), "a%20b=2&b=1", "sorted after encoding");
}

FED_TEST(CanonicalQueryValuelessParameter) {
  CheckEq(FederationCanonicalQueryString("acl"), "acl=", "a name with no value gets '='");
  CheckEq(FederationCanonicalQueryString("z=1&acl&&"), "acl=&z=1", "empty parts are dropped");
  CheckEq(FederationCanonicalQueryString("k="), "k=", "an explicit empty value stays empty");
}

FED_TEST(CanonicalQueryDecodesThenReencodes) {
  CheckEq(FederationCanonicalQueryString("x=%41%2f"), "x=A%2F", "decoded then re-encoded with uppercase hex");
  CheckEq(FederationCanonicalQueryString("%7E=%7e"), "~=~", "an encoded unreserved byte is decoded");
  CheckEq(FederationCanonicalQueryString("p=a+b"), "p=a%2Bb", "'+' is a literal plus, not a space");
  CheckEq(FederationCanonicalQueryString("x=%zz"), "x=%25zz", "an invalid escape is a literal '%'");
  CheckEq(FederationCanonicalQueryString("x=%4"), "x=%254", "a truncated escape is a literal '%'");
  CheckEq(FederationCanonicalQueryString("x=%Af"), "x=%AF", "mixed-case hex digits decode");
  CheckEq(FederationCanonicalQueryString("x=a=b"), "x=a%3Db", "only the first '=' separates name and value");
}
