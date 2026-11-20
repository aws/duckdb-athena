// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

// SigV4 canonicalisation and signing: URI encoding, the canonical query string, header canonicalisation,
// the request-shape guards, and AWS's published aws-sig-v4-test-suite vectors.

#include "aws/credentials.hpp"
#include "aws/sigv4.hpp"
#include "fixture.hpp"
#include "unit.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

// The aws-sig-v4-test-suite identity and clock.
const char* const SUITE_KEY = "AKIDEXAMPLE";
const char* const SUITE_SECRET = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY";
const char* const SUITE_DATE = "20150830T123600Z";
const char* const EMPTY_SHA256 = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";

FederationAwsCredentials SuiteCredentials() {
  FederationAwsCredentials credentials;
  credentials.access_key_id = SUITE_KEY;
  credentials.secret_access_key = SUITE_SECRET;
  credentials.region = "us-east-1";
  return credentials;
}

FederationSignRequestInput SuiteRequest(const string& method, const string& url) {
  FederationSignRequestInput request;
  request.method = method;
  request.url = url;
  request.service = "service";
  request.amz_date = SUITE_DATE;
  return request;
}

string HeaderValue(const FederationSignedRequest& signed_request, const string& name) {
  for (auto& header : signed_request.headers) {
    if (header.first == name) {
      return header.second;
    }
  }
  return "<absent>";
}

//! Database with nothing registered: signing needs only the mbedtls util every instance has.
FixtureOptions Bare() {
  FixtureOptions options;
  options.register_extension = false;
  options.fake_http = false;
  options.secret_types = false;
  options.default_credentials = false;
  return options;
}

}  // namespace

//===--------------------------------------------------------------------===//
// FederationUriEncode
//===--------------------------------------------------------------------===//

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

//===--------------------------------------------------------------------===//
// FederationCanonicalQueryString
//===--------------------------------------------------------------------===//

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

//===--------------------------------------------------------------------===//
// Helpers
//===--------------------------------------------------------------------===//

FED_TEST(AmzDateNowHasTheAwsShape) {
  auto now = FederationAmzDateNow();
  Check(now.size() == 16 && now[8] == 'T' && now[15] == 'Z', "YYYYMMDDTHHMMSSZ: " + now);
  Check(now.substr(0, 2) == "20", "a plausible year: " + now);
}

FED_TEST(Sha256HexOfKnownInputs) {
  FedTestDB t(Bare());
  CheckEq(FederationSha256Hex(t.Instance(), ""), EMPTY_SHA256, "SHA256 of the empty string");
  CheckEq(FederationSha256Hex(t.Instance(), "abc"), "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
          "SHA256 of 'abc'");
}

//===--------------------------------------------------------------------===//
// AWS test-suite vectors
//===--------------------------------------------------------------------===//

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
  CheckEq(HeaderValue(signed_request, "X-Amz-Date"), SUITE_DATE, "X-Amz-Date goes on the wire");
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

//===--------------------------------------------------------------------===//
// Header canonicalisation
//===--------------------------------------------------------------------===//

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

//===--------------------------------------------------------------------===//
// URL handling
//===--------------------------------------------------------------------===//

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

FED_TEST(SignV4PayloadIsHashed) {
  FedTestDB t(Bare());
  auto request = SuiteRequest("POST", "https://example.amazonaws.com/");
  request.payload = "abc";
  auto signed_request = FederationSignV4(t.Instance(), SuiteCredentials(), request);
  CheckEq(signed_request.payload_hash, "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
          "payload hash is SHA256 of the body");
  Check(StringUtil::EndsWith(signed_request.canonical_request, "\n" + signed_request.payload_hash),
        "payload hash ends the canonical request");
}

FED_TEST(SignV4RegionPrecedence) {
  FedTestDB t(Bare());
  auto request = SuiteRequest("GET", "https://example.amazonaws.com/");
  request.region = "eu-west-1";
  auto signed_request = FederationSignV4(t.Instance(), SuiteCredentials(), request);
  CheckEq(signed_request.credential_scope, "20150830/eu-west-1/service/aws4_request",
          "the request's region overrides the credentials'");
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

//===--------------------------------------------------------------------===//
// Guards
//===--------------------------------------------------------------------===//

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
