// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <cstdio>
#include <string>
#include <utility>
#include <vector>

#include "diagnostics/log_redaction.hpp"

namespace {

int g_failures = 0;
int g_checks = 0;

void Check(bool condition, const std::string& what) {
  g_checks++;
  if (!condition) {
    g_failures++;
    std::fprintf(stderr, "FAIL: %s\n", what.c_str());
  }
}

bool Contains(const std::string& haystack, const std::string& needle) {
  return haystack.find(needle) != std::string::npos;
}

using Headers = std::vector<std::pair<std::string, std::string>>;

const char* kToken = "FwoGZXIvYXdzEExampleSessionTokenValueThatMustNeverBeLogged==";
const char* kSignature = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

void TestSensitiveNamesAreMatchedCaseInsensitively() {
  using duckdb::FederationHeaderValueIsSensitive;
  Check(FederationHeaderValueIsSensitive("Authorization"), "Authorization is sensitive");
  Check(FederationHeaderValueIsSensitive("authorization"), "lowercase authorization is sensitive");
  Check(FederationHeaderValueIsSensitive("AUTHORIZATION"), "uppercase AUTHORIZATION is sensitive");
  Check(FederationHeaderValueIsSensitive("X-Amz-Security-Token"), "X-Amz-Security-Token is sensitive");
  Check(FederationHeaderValueIsSensitive("x-amz-security-token"), "lowercase session token is sensitive");
  Check(FederationHeaderValueIsSensitive("Cookie"), "Cookie is sensitive");
  Check(FederationHeaderValueIsSensitive("cookie"), "lowercase cookie is sensitive");
  Check(FederationHeaderValueIsSensitive("Proxy-Authorization"), "Proxy-Authorization is sensitive");
  Check(!FederationHeaderValueIsSensitive("Host"), "Host is not sensitive");
  Check(!FederationHeaderValueIsSensitive("X-Amz-Date"), "X-Amz-Date is not sensitive");
  Check(!FederationHeaderValueIsSensitive("X-Amz-Target"), "X-Amz-Target is not sensitive");
  Check(!FederationHeaderValueIsSensitive("Content-Type"), "Content-Type is not sensitive");
  Check(!FederationHeaderValueIsSensitive(""), "empty name is not sensitive");
  Check(!FederationHeaderValueIsSensitive("X-Authorization-Scheme"), "a different header is not redacted by substring");
}

void TestSingleHeaderRedaction() {
  using duckdb::FederationRedactHeader;
  Check(FederationRedactHeader("X-Amz-Date", "20260101T000000Z") == "X-Amz-Date=20260101T000000Z",
        "a non-secret header keeps its value");
  Check(FederationRedactHeader("Authorization", kSignature) == "Authorization=<redacted>",
        "Authorization value is replaced");
  Check(FederationRedactHeader("x-amz-security-token", kToken) == "x-amz-security-token=<redacted>",
        "session token value is replaced, name case preserved");
  Check(FederationRedactHeader("Cookie", "sess=abc") == "Cookie=<redacted>", "cookie value is replaced");
}

void TestHeaderLineRedactsSecretsAndKeepsOrder() {
  using duckdb::FederationRedactHeaderLine;
  const Headers headers = {
      {"Host", "athena.us-east-1.amazonaws.com"},
      {"X-Amz-Date", "20260101T000000Z"},
      {"X-Amz-Target", "AmazonAthena.GetWorkGroup"},
      {"X-Amz-Security-Token", kToken},
      {"Authorization", std::string("AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20260101/us-east-1/athena/"
                                    "aws4_request, SignedHeaders=host;x-amz-date, Signature=") +
                            kSignature},
  };
  const std::string line = FederationRedactHeaderLine(headers);

  Check(!Contains(line, kToken), "the session token value is absent");
  Check(!Contains(line, kSignature), "the signature value is absent");
  Check(!Contains(line, "Signature="), "the Signature= field is absent");
  Check(!Contains(line, "AKIDEXAMPLE"), "the access key id in the Authorization value is absent");

  Check(Contains(line, "Authorization=<redacted>"), "Authorization redacted: " + line);
  Check(Contains(line, "X-Amz-Security-Token=<redacted>"), "session token redacted: " + line);
  Check(Contains(line, "Host=athena.us-east-1.amazonaws.com"), "Host value kept: " + line);
  Check(Contains(line, "X-Amz-Target=AmazonAthena.GetWorkGroup"), "target kept: " + line);
  Check(line.find("Host=") < line.find("Authorization="), "input order preserved: " + line);
}

void TestEmptyAndSeparator() {
  using duckdb::FederationRedactHeaderLine;
  Check(FederationRedactHeaderLine({}).empty(), "no headers renders empty");
  const Headers two = {{"A", "1"}, {"Cookie", "x"}};
  Check(FederationRedactHeaderLine(two) == "A=1, Cookie=<redacted>", "pairs are comma-space separated");
}

void TestUrlRedaction() {
  using duckdb::FederationRedactUrl;
  Check(FederationRedactUrl("https://athena.us-east-1.amazonaws.com/") == "https://athena.us-east-1.amazonaws.com/",
        "a plain url is kept");
  Check(FederationRedactUrl("https://host/path/to/thing") == "https://host/path/to/thing",
        "a path with no query is kept");
  const std::string presigned = std::string("https://s3.amazonaws.com/bucket/key?X-Amz-Algorithm=AWS4-HMAC-SHA256") +
                                "&X-Amz-Credential=AKIDEXAMPLE%2F20260101%2Fus-east-1%2Fs3%2Faws4_request" +
                                "&X-Amz-Security-Token=" + kToken + "&X-Amz-Signature=" + kSignature;
  const std::string redacted = FederationRedactUrl(presigned);
  Check(redacted == "https://s3.amazonaws.com/bucket/key?<redacted>",
        "a presigned url's query is redacted: " + redacted);
  Check(!Contains(redacted, kSignature), "the presigned signature value is absent");
  Check(!Contains(redacted, kToken), "the presigned session token value is absent");
  Check(!Contains(redacted, "X-Amz-Credential"), "even the sensitive parameter names are gone");
  Check(!Contains(redacted, "AKIDEXAMPLE"), "the access key id in the credential is absent");
  Check(FederationRedactUrl("https://host/path#section") == "https://host/path", "a fragment is dropped");
  Check(FederationRedactUrl("https://host/path?a=1#frag") == "https://host/path?<redacted>",
        "query redacted and fragment dropped together");
  Check(FederationRedactUrl("https://host/path#a?b=c") == "https://host/path",
        "a '?' inside a fragment is not treated as a query");
  Check(FederationRedactUrl("not a url?secret=1") == "not a url?<redacted>",
        "fail-safe: redact after the first '?' even when the input is not a url");
  Check(FederationRedactUrl("?only-query") == "?<redacted>", "a bare query is redacted");
  Check(FederationRedactUrl("").empty(), "an empty url renders empty");
  Check(FederationRedactUrl("https://user:secret@host/path") == "https://<redacted>@host/path",
        "user:password@ userinfo is redacted");
  Check(FederationRedactUrl("https://user:secret@host/path?a=1") == "https://<redacted>@host/path?<redacted>",
        "userinfo and query are both redacted");
  Check(FederationRedactUrl("https://user:p@ss@host/path") == "https://<redacted>@host/path",
        "a password containing '@' is fully redacted (userinfo ends at the last '@')");
  Check(FederationRedactUrl("https://host/path?user=a@b") == "https://host/path?<redacted>",
        "an '@' inside the query is not treated as userinfo");
  Check(FederationRedactUrl("https://host/foo@bar") == "https://host/foo@bar",
        "an '@' inside the path is not treated as userinfo");
}

void TestRequestStatusText() {
  using duckdb::FederationRequestStatusText;
  Check(FederationRequestStatusText(200, "OK", "") == "200 OK", "a clean answer renders status and reason");
  Check(FederationRequestStatusText(403, "Forbidden", "") == "403 Forbidden", "a non-2xx renders its reason");
  Check(FederationRequestStatusText(200, "", "") == "200", "a missing reason is omitted");
  Check(FederationRequestStatusText(-1, "", "Couldn't connect") == "no answer (Couldn't connect)",
        "no response renders the transport error");
  Check(FederationRequestStatusText(-1, "", "") == "no answer (did not answer)", "no response and no error named");
  Check(FederationRequestStatusText(200, "OK", "Canceled") == "200 OK (transfer ended: Canceled)",
        "a cancelled transfer keeps its 200 and names the break");
  Check(FederationRequestStatusText(200, "OK", "Connection reset by peer") ==
            "200 OK (transfer ended: Connection reset by peer)",
        "a mid-stream break keeps its status");
}

void TestRequestTraceLine() {
  using duckdb::FederationRequestTraceLine;
  const Headers headers = {
      {"Authorization", kSignature},
      {"X-Amz-Target", "AmazonAthena.GetWorkGroup"},
  };
  const std::string url = std::string("https://athena.us-east-1.amazonaws.com/q?id=1&X-Amz-Signature=") + kSignature;
  const std::string line = FederationRequestTraceLine("GET", url, "200 OK", 12, "REQ-abc-123", headers);
  Check(Contains(line, "GET https://athena.us-east-1.amazonaws.com/q?<redacted>"),
        "the url query is stripped in the assembled line: " + line);
  Check(!Contains(line, kSignature), "the signature is absent from the whole line: " + line);
  Check(!Contains(line, "id=1"), "the url query is not present: " + line);
  Check(Contains(line, "-> 200 OK in 12 ms"), "status, reason and elapsed are rendered: " + line);
  Check(Contains(line, "request-id=REQ-abc-123"), "the request id is included: " + line);
  Check(Contains(line, "Authorization=<redacted>"), "the Authorization value is redacted: " + line);
  Check(Contains(line, "X-Amz-Target=AmazonAthena.GetWorkGroup"), "a non-secret header is kept: " + line);
  const std::string no_id =
      FederationRequestTraceLine("GET", "https://host/p", "no answer (Couldn't connect)", 3, "", {});
  Check(!Contains(no_id, "request-id="), "the request-id field is omitted when there is none: " + no_id);
  Check(Contains(no_id, "-> no answer (Couldn't connect) in 3 ms"), "a no-answer status is carried: " + no_id);
}

}  // namespace

int main() {
  TestSensitiveNamesAreMatchedCaseInsensitively();
  TestSingleHeaderRedaction();
  TestHeaderLineRedactsSecretsAndKeepsOrder();
  TestEmptyAndSeparator();
  TestUrlRedaction();
  TestRequestStatusText();
  TestRequestTraceLine();
  std::fprintf(stderr, "log_redaction_tests: %d checks, %d failures\n", g_checks, g_failures);
  return g_failures == 0 ? 0 : 1;
}
