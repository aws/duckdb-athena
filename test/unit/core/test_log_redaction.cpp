// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

// A signed request's Authorization and X-Amz-Security-Token must never reach duckdb_logs.

#include "fixture.hpp"
#include "transport/http_transport.hpp"
#include "unit.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

const char* kSignature = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
const char* kSessionToken = "FwoGZXIvYXdzEExampleSessionTokenValueThatMustNeverBeLogged==";

duckdb::vector<pair<string, string>> SignedHeaders() {
  duckdb::vector<pair<string, string>> headers;
  headers.emplace_back("Host", "athena.us-east-1.amazonaws.com");
  headers.emplace_back("X-Amz-Date", "20260101T000000Z");
  headers.emplace_back("X-Amz-Target", "AmazonAthena.GetWorkGroup");
  headers.emplace_back("X-Amz-Security-Token", kSessionToken);
  headers.emplace_back("Authorization",
                       string("AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20260101/us-east-1/athena/aws4_request, "
                              "SignedHeaders=host;x-amz-date, Signature=") +
                           kSignature);
  return headers;
}

FederationHttpResult SignedTestGet(FedTestDB& t, const string& url) {
  return FederationHttpGet(t.Context(), url, SignedHeaders(), FederationTransportRetries::DUCKDB,
                           UnpinnedSession(t.Context(), url));
}

void CheckNoSecretInAnyLogRow(FedTestDB& t) {
  for (const auto& message : t.Rows("SELECT message FROM duckdb_logs")) {
    Check(!Contains(message, kSessionToken), "no STS session token in any duckdb_logs row");
    Check(!Contains(message, kSignature), "no SigV4 signature in any duckdb_logs row");
    Check(!Contains(message, "Signature="), "no Signature= field in any duckdb_logs row");
    Check(!Contains(message, "AKIDEXAMPLE"), "no access key id in any duckdb_logs row");
  }
}

}  // namespace

FED_TEST(SignedGetTraceRedactsCredentials) {
  FedTestDB t;
  t.http->SetHandler([](const RecordedRequest&) { return FakeResponse::Json("{}"); });
  t.Query("SET enable_logging = true");
  t.Query("SET logging_level = 'debug'");
  auto result = SignedTestGet(t, "https://athena.us-east-1.amazonaws.com/");
  t.Query("SET enable_logging = false");

  Check(result.status == 200, "the signed GET still succeeds");
  auto requests = t.http->Requests();
  Check(requests.size() == 1 && !requests[0].has_logger,
        "core's HTTP logger is detached on the signed GET; the fake skips core's LogRequest, so the duckdb_logs checks "
        "alone would not see a removed detach");
  CheckNoSecretInAnyLogRow(t);

  auto traces = t.Rows("SELECT message FROM duckdb_logs WHERE type = 'athena'");
  Check(traces.size() == 1, "exactly one redacted trace line, got " + std::to_string(traces.size()));
  if (!traces.empty()) {
    Check(Contains(traces[0], "GET https://athena.us-east-1.amazonaws.com/"), "method and URL logged: " + traces[0]);
    Check(Contains(traces[0], "Authorization=<redacted>"), "Authorization value redacted: " + traces[0]);
    Check(Contains(traces[0], "X-Amz-Security-Token=<redacted>"), "session token redacted: " + traces[0]);
    Check(Contains(traces[0], "X-Amz-Target=AmazonAthena.GetWorkGroup"), "non-secret header kept: " + traces[0]);
  }
}

FED_TEST(SignedPostTraceRedactsCredentials) {
  FedTestDB t;
  t.http->SetHandler([](const RecordedRequest&) { return FakeResponse::Json("{}"); });
  t.Query("SET enable_logging = true");
  t.Query("SET logging_level = 'debug'");
  auto result =
      FederationHttpPost(t.Context(), "https://athena.us-east-1.amazonaws.com/", "{\"WorkGroup\":\"primary\"}",
                         "application/x-amz-json-1.1", SignedHeaders(), FederationTransportRetries::DUCKDB,
                         UnpinnedSession(t.Context(), "https://athena.us-east-1.amazonaws.com/"));
  t.Query("SET enable_logging = false");

  Check(result.status == 200, "the signed POST still succeeds");
  auto requests = t.http->Requests();
  Check(requests.size() == 1 && !requests[0].has_logger,
        "core's HTTP logger is detached on the signed POST; the fake skips core's LogRequest, so the duckdb_logs "
        "checks alone would not see a removed detach");
  CheckNoSecretInAnyLogRow(t);

  auto traces = t.Rows("SELECT message FROM duckdb_logs WHERE type = 'athena'");
  Check(traces.size() == 1, "exactly one redacted trace line, got " + std::to_string(traces.size()));
  if (!traces.empty()) {
    Check(Contains(traces[0], "POST https://athena.us-east-1.amazonaws.com/"), "method and URL logged: " + traces[0]);
    Check(Contains(traces[0], "headers: [Content-Type=application/x-amz-json-1.1, "),
          "the POST line leads its headers with the Content-Type: " + traces[0]);
    Check(Contains(traces[0], "Authorization=<redacted>"), "Authorization value redacted: " + traces[0]);
    Check(Contains(traces[0], "X-Amz-Security-Token=<redacted>"), "session token redacted: " + traces[0]);
  }
}

FED_TEST(PostTraceCopiesTheHeadersOnlyWhenTheLineIsWritten) {
  FedTestDB t;
  auto headers = SignedHeaders();
  t.http->SetHandler([&headers](const RecordedRequest&) {
    headers.emplace_back("X-Added-During-Send", "seen");
    return FakeResponse::Json("{}");
  });
  t.Query("SET enable_logging = true");
  t.Query("SET logging_level = 'debug'");
  auto result =
      FederationHttpPost(t.Context(), "https://athena.us-east-1.amazonaws.com/", "{\"WorkGroup\":\"primary\"}",
                         "application/x-amz-json-1.1", headers, FederationTransportRetries::DUCKDB,
                         UnpinnedSession(t.Context(), "https://athena.us-east-1.amazonaws.com/"));
  t.Query("SET enable_logging = false");
  Check(result.status == 200, "the signed POST succeeds");
  auto requests = t.http->Requests();
  Check(requests.size() == 1 && requests[0].Header("X-Added-During-Send").empty(),
        "the wire request was built from the headers as they were before the send");
  auto traces = t.Rows("SELECT message FROM duckdb_logs WHERE type = 'athena'");
  Check(traces.size() == 1 && Contains(traces[0], "X-Added-During-Send=seen"),
        "the trace line copies the headers only when it is written, after the send: " +
            (traces.empty() ? string("<none>") : traces[0]));
}

FED_TEST(NoTraceWhenLoggingOff) {
  FedTestDB t;
  t.http->SetHandler([](const RecordedRequest&) { return FakeResponse::Json("{}"); });
  auto result = SignedTestGet(t, "https://athena.us-east-1.amazonaws.com/");
  Check(result.status == 200, "the signed GET succeeds with logging off");
  auto post = FederationHttpPost(t.Context(), "https://athena.us-east-1.amazonaws.com/", "{\"WorkGroup\":\"primary\"}",
                                 "application/x-amz-json-1.1", SignedHeaders(), FederationTransportRetries::DUCKDB,
                                 UnpinnedSession(t.Context(), "https://athena.us-east-1.amazonaws.com/"));
  Check(post.status == 200, "the signed POST succeeds with logging off");
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_logs WHERE type = 'athena'"), "0", "no trace when logging is off");
}

FED_TEST(DetachesCoreLoggerContextForm) {
  FedTestDB t;
  t.http->SetHandler([](const RecordedRequest&) { return FakeResponse::Json("{}"); });
  const char* url = "https://athena.us-east-1.amazonaws.com/";

  auto undetached = UnpinnedSession(t.Context(), url);
  Check(undetached.Parameters().logger != nullptr, "core attaches a logger on the context form before our detach");

  auto result = FederationHttpGet(optional_ptr<ClientContext>(t.Context()), url, SignedHeaders(),
                                  FederationTransportRetries::DUCKDB, std::move(undetached));
  Check(result.status == 200, "the signed GET succeeds");
  auto requests = t.http->Requests();
  Check(requests.size() == 1 && !requests[0].has_logger, "the transport detaches the logger on the context form");
}

FED_TEST(DatabaseFormRequestCarriesNoLogger) {
  FedTestDB t;
  t.http->SetHandler([](const RecordedRequest&) { return FakeResponse::Json("{}"); });
  auto result = FederationHttpGet(nullptr, "https://athena.us-east-1.amazonaws.com/", SignedHeaders(),
                                  FederationTransportRetries::DUCKDB,
                                  UnpinnedSession(t.Instance(), "https://athena.us-east-1.amazonaws.com/"));
  Check(result.status == 200, "the signed GET succeeds with no context");
  auto requests = t.http->Requests();
  Check(requests.size() == 1 && !requests[0].has_logger,
        "database-form request carries no logger: core attaches none there, so this guards the path rather than "
        "proving the detach");
}

FED_TEST(TraceCarriesRequestIdNotOtherResponseHeaders) {
  FedTestDB t;
  t.http->SetHandler([](const RecordedRequest&) {
    auto response = FakeResponse::Json("{}");
    response.headers.emplace_back("x-amzn-RequestId", "REQ-1234567890");
    response.headers.emplace_back("x-amzn-ErrorType", "InternalServerException");
    return response;
  });
  t.Query("SET enable_logging = true");
  t.Query("SET logging_level = 'debug'");
  auto result = SignedTestGet(t, "https://athena.us-east-1.amazonaws.com/");
  t.Query("SET enable_logging = false");

  Check(result.status == 200, "the signed GET still succeeds");
  Check(result.request_id == "REQ-1234567890", "the request id is carried on the result");
  auto traces = t.Rows("SELECT message FROM duckdb_logs WHERE type = 'athena'");
  Check(traces.size() == 1, "exactly one redacted trace line, got " + std::to_string(traces.size()));
  if (!traces.empty()) {
    Check(Contains(traces[0], "request-id=REQ-1234567890"), "the x-amzn-RequestId is in the trace: " + traces[0]);
    Check(!Contains(traces[0], "InternalServerException"), "other response headers are not dumped: " + traces[0]);
    Check(!Contains(traces[0], "x-amzn-ErrorType"), "other response header names are not dumped: " + traces[0]);
    Check(!Contains(traces[0], "application/x-amz-json-1.1"), "the response Content-Type is not dumped: " + traces[0]);
  }
}

FED_TEST(TraceAcceptsRequestIdHeaderVariants) {
  for (const char* header_name : {"x-amzn-RequestId", "X-Amzn-Requestid", "x-amz-request-id"}) {
    FedTestDB t;
    const std::string name = header_name;
    t.http->SetHandler([name](const RecordedRequest&) {
      auto response = FakeResponse::Json("{}");
      response.headers.emplace_back(name, "REQ-ID-VALUE");
      return response;
    });
    t.Query("SET enable_logging = true");
    t.Query("SET logging_level = 'debug'");
    SignedTestGet(t, "https://athena.us-east-1.amazonaws.com/");
    t.Query("SET enable_logging = false");
    auto traces = t.Rows("SELECT message FROM duckdb_logs WHERE type = 'athena'");
    Check(!traces.empty() && Contains(traces[0], "request-id=REQ-ID-VALUE"),
          std::string("request id carried for header ") + header_name + ": " + (traces.empty() ? "<none>" : traces[0]));
  }
}

FED_TEST(RequestTraceOmitsTransportErrorContent) {
  FedTestDB t;
  const string key(300, 'k');
  const string error =
      "HTTP provider returned no response for HTTP GET to 'https://bucket.s3.us-east-1.amazonaws.com/" + key +
      ".csv' (retry quota\x01 exhausted)";
  t.http->SetHandler([&](const RecordedRequest&) { return FakeResponse::TransportError(error); });
  DebugLogging(t);
  SignedTestGet(t, "https://athena.us-east-1.amazonaws.com/");
  const auto traces = t.Rows("SELECT message FROM duckdb_logs WHERE type = 'athena' AND message LIKE 'GET %'");
  Check(traces.size() == 1, "one trace line, got " + std::to_string(traces.size()));
  if (traces.size() == 1) {
    Check(Contains(traces[0], "no answer (transport failure)") && !Contains(traces[0], key) &&
              !Contains(traces[0], "retry quota"),
          "the trace identifies a transport failure without provider error text: " + traces[0]);
  }
}

FED_TEST(RequestTraceSanitizesAndCapsTheStatusLineAndRequestId) {
  FedTestDB t;
  const string long_reason = string("Blocked\x01") + "by proxy " + string(300, 'r');
  const string long_id = "id\x02" + string(300, 'q');
  t.http->SetHandler([&](const RecordedRequest&) {
    auto answer = FakeResponse::Json("<html>blocked</html>", 502);
    answer.reason = long_reason;
    answer.headers.emplace_back("x-amzn-RequestId", long_id);
    return answer;
  });
  t.Query("SET enable_logging = true");
  t.Query("SET logging_level = 'debug'");
  SignedTestGet(t, "https://athena.us-east-1.amazonaws.com/");
  const auto traces = t.Rows("SELECT message FROM duckdb_logs WHERE type = 'athena' AND message LIKE 'GET %'");
  Check(traces.size() == 1, "one trace line, got " + std::to_string(traces.size()));
  if (traces.size() == 1) {
    Check(Contains(traces[0], "502") && !Contains(traces[0], "Blocked") && !Contains(traces[0], "by proxy"),
          "the trace retains the HTTP status without the reason phrase: " + traces[0].substr(0, 200));
    Check(Contains(traces[0], "request-id=id?q") && !Contains(traces[0], string(260, 'q')),
          "and so is the request id header: " + traces[0].substr(0, 200));
    Check(!Contains(traces[0], "blocked</html>"), "the body is not in the trace line");
  }
}
