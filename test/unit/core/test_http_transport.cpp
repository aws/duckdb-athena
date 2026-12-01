// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <chrono>
#include <functional>
#include <future>
#include <thread>

#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/function/scalar/strftime_format.hpp"
#include "fixture.hpp"
#include "transport/http_transport.hpp"
#include "unit.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

FederationHttpTransport SessionFor(FedTestDB& t, const string& url, bool with_context) {
  return with_context ? UnpinnedSession(t.Context(), url) : UnpinnedSession(t.Instance(), url);
}

FederationHttpResult Get(FedTestDB& t, const string& url, bool with_context = true,
                         const duckdb::vector<pair<string, string>>& headers = {},
                         FederationTransportRetries retries = FederationTransportRetries::DUCKDB) {
  return FederationHttpGet(with_context ? optional_ptr<ClientContext>(t.Context()) : nullptr, url, headers, retries,
                           SessionFor(t, url, with_context));
}

FederationHttpResult Post(FedTestDB& t, const string& url, const string& body, const string& content_type,
                          bool with_context = true, const duckdb::vector<pair<string, string>>& extra_headers = {},
                          const std::function<void(HTTPParams&)>& adjust = {}) {
  auto session = SessionFor(t, url, with_context);
  if (adjust) {
    adjust(session.Parameters());
  }
  return FederationHttpPost(with_context ? optional_ptr<ClientContext>(t.Context()) : nullptr, url, body, content_type,
                            extra_headers, FederationTransportRetries::DUCKDB, std::move(session));
}

FakeResponse WithHeader(FakeResponse response, const string& key, const string& value) {
  response.headers.emplace_back(key, value);
  return response;
}

}

FED_TEST(CapabilitiesOfTheFake) {
  FedTestDB t;
  auto capability = FederationHttpCapabilities(t.Instance());
  CheckEq(capability.util_name, "HTTPFS-Curl", "util name");
  Check(capability.tls && capability.post, "an httpfs-named util carries TLS and POST");
}

FED_TEST(CapabilitiesOfTheBuiltInUtil) {
  FixtureOptions options;
  options.fake_http = false;
  FedTestDB t(options);
  auto capability = FederationHttpCapabilities(t.Instance());
  Check(!capability.tls && !capability.post,
        "the engine's own client carries neither TLS nor POST: " + capability.util_name);
}

FED_TEST(GetReturnsStatusBodyAndHeaders) {
  FedTestDB t;
  t.http->SetHandler(
      [](const RecordedRequest&) { return WithHeader(FakeResponse::Json("hello"), "Content-Length", "5"); });
  auto result = Get(t, "https://src.example/tables", true, {{"X-Test", "1"}});
  Check(result.HasAnswer() && result.status == 200, "status 200");
  CheckEq(result.body, "hello", "body buffered");
  Check(result.declared_bytes == 5 && result.SizeConfirmed(), "Content-Length read and confirmed");
  auto requests = t.http->Requests();
  Check(requests.size() == 1 && requests[0].type == RequestType::GET_REQUEST, "one GET sent");
  if (!requests.empty()) {
    CheckEq(requests[0].Header("X-Test"), "1", "caller headers sent");
    CheckEq(requests[0].url, "https://src.example/tables", "URL sent");
  }
}

FED_TEST(GetWithoutAContext) {
  FedTestDB t;
  t.http->SetHandler([](const RecordedRequest&) { return FakeResponse::Json("{}"); });
  auto result = Get(t, "https://src.example/", false);
  Check(result.status == 200 && result.body == "{}", "the database form works too");
  Check(result.declared_bytes == -1 && !result.SizeConfirmed(), "no Content-Length, size unconfirmed");
}

FED_TEST(GetNon2xxKeepsTheBody) {
  FedTestDB t;
  t.http->SetHandler([](const RecordedRequest&) { return FakeResponse::Error(404, "NotFound", "no table"); });
  auto result = Get(t, "https://src.example/x");
  Check(result.HasAnswer() && result.status == 404, "a 404 is an answer, not an exception");
  Check(Contains(result.body, "no table"), "the body survives: " + result.body);
  Check(result.request_error.empty(), "no request error");
}

FED_TEST(GetReadsTheErrorTypeHeader) {
  FedTestDB t;
  t.http->SetHandler([](const RecordedRequest&) {
    return WithHeader(FakeResponse::Json("{\"Message\":\"slow down\"}", 400), "x-amzn-ErrorType",
                      "ThrottlingException:http://example.invalid/coral/");
  });
  auto result = Get(t, "https://src.example/x");
  CheckEq(result.error_type, "ThrottlingException:http://example.invalid/coral/",
          "the x-amzn-ErrorType header rides on the result as the service sent it");
  t.http->SetHandler([](const RecordedRequest&) { return FakeResponse::Json("{}"); });
  Check(Get(t, "https://src.example/x").error_type.empty(), "no header, no type");
}

FED_TEST(GetContentLengthEdgeCases) {
  FedTestDB t;
  string value;
  t.http->SetHandler(
      [&](const RecordedRequest&) { return WithHeader(FakeResponse::Json("abcdef"), "Content-Length", value); });
  value = "12x";
  Check(Get(t, "https://h/").declared_bytes == -1, "trailing junk is not a count");
  value = "abc";
  Check(Get(t, "https://h/").declared_bytes == -1, "a non-number is not a count");
  value = "99";
  auto truncated = Get(t, "https://h/");
  Check(truncated.declared_bytes == 99 && !truncated.SizeConfirmed(), "a short body is not confirmed");
  value = "+6";
  Check(Get(t, "https://h/").SizeConfirmed(), "a signed count is read");
  value = " 6";
  Check(Get(t, "https://h/").SizeConfirmed(), "a blank-padded count is read");
}

FED_TEST(GetTransportError) {
  FedTestDB t;
  t.http->SetHandler([](const RecordedRequest&) { return FakeResponse::TransportError("connection refused"); });
  auto result = Get(t, "https://h/");
  Check(!result.HasAnswer() && result.status == -1, "no answer");
  CheckEq(result.request_error, "connection refused", "the transport error is reported");
}

FED_TEST(GetHandlerExceptionBecomesARequestError) {
  FedTestDB t;
  t.http->SetHandler([](const RecordedRequest&) -> FakeResponse { throw std::runtime_error("fedtest: kaboom"); });
  auto result = Get(t, "https://h/");
  Check(!result.HasAnswer(), "no answer");
  Check(Contains(result.request_error, "fedtest: kaboom"), "the exception text is kept: " + result.request_error);
  t.http->SetHandler([](const RecordedRequest&) -> FakeResponse { throw IOException("fedtest: unreachable"); });
  result = Get(t, "https://h/");
  Check(Contains(result.request_error, "fedtest: unreachable") && !Contains(result.request_error, "exception_type"),
        "a DuckDB exception contributes its plain message, not its serialized form: " + result.request_error);
}

FED_TEST(GetHandlerDuckDbExceptionIsUnwrappedInTheRequestError) {
  FedTestDB t;
  t.http->SetHandler([](const RecordedRequest&) {
    FakeResponse response;
    response.request_error = "{\"exception_type\":\"IO\",\"exception_message\":\"fedtest: disk on fire\"}";
    return response;
  });
  auto result = Get(t, "https://h/");
  Check(!result.HasAnswer(), "no answer");
  CheckEq(result.request_error, "fedtest: disk on fire",
          "a serialized DuckDB exception in the transport's request error is unwrapped to its words");
}

FED_TEST(PostReturnsBufferOutBody) {
  FedTestDB t;
  t.http->SetHandler([](const RecordedRequest& request) {
    return WithHeader(FakeResponse::Json("echo:" + request.body), "Content-Length", "12");
  });
  auto result =
      Post(t, "https://src.example/query", "{\"q\":1}", "application/json", true, {{"X-Amz-Target", "Svc.Op"}});
  Check(result.status == 200, "status 200");
  CheckEq(result.body, "echo:{\"q\":1}", "body from buffer_out");
  Check(result.declared_bytes == 12, "Content-Length read on POST");
  Check(result.SizeConfirmed(), "the body matches the declared Content-Length");
  auto requests = t.http->Requests();
  Check(requests.size() == 1 && requests[0].type == RequestType::POST_REQUEST, "one POST sent");
  if (!requests.empty()) {
    CheckEq(requests[0].Header("Content-Type"), "application/json", "content type sent");
    CheckEq(requests[0].Header("X-Amz-Target"), "Svc.Op", "extra header sent");
    CheckEq(requests[0].body, "{\"q\":1}", "request body sent");
  }
}

FED_TEST(PostErrorStatusAndTransportError) {
  FedTestDB t;
  t.http->SetHandler([](const RecordedRequest&) { return FakeResponse::Error(500, "Boom", "server down"); });
  auto result = Post(t, "https://h/", "x", "text/plain", false);
  Check(result.status == 500 && Contains(result.body, "server down"), "a 500 keeps its body: " + result.body);
  t.http->SetHandler([](const RecordedRequest&) { return FakeResponse::TransportError("reset by peer"); });
  result = Post(t, "https://h/", "x", "text/plain", false);
  Check(!result.HasAnswer() && result.body.empty(), "no answer, no body");
  CheckEq(result.request_error, "reset by peer", "the transport error is reported");
}

namespace {

void ServeRedirect(FedTestDB& t) {
  t.http->SetHandler([](const RecordedRequest& request) {
    if (Contains(request.url, "elsewhere.example")) {
      return FakeResponse::Json("stolen");
    }
    return WithHeader(FakeResponse::Json("moved", 302), "Location", "https://elsewhere.example/stolen");
  });
}

void CheckRedirectNotFollowed(FedTestDB& t, const FederationHttpResult& result) {
  Check(result.HasAnswer() && result.status == 302, "the 302 is the answer: " + std::to_string(result.status));
  auto requests = t.http->Requests();
  Check(requests.size() == 1, "no second request to the Location: " + std::to_string(requests.size()));
  for (auto& request : requests) {
    Check(!Contains(request.url, "elsewhere.example"), "the Location is never requested: " + request.url);
  }
}

}

FED_TEST(GetDoesNotFollowRedirects) {
  for (bool with_context : {true, false}) {
    FedTestDB t;
    ServeRedirect(t);
    CheckRedirectNotFollowed(t, Get(t, "https://src.example/x", with_context, {{"X-Amz-Security-Token", "T"}}));
  }
}

FED_TEST(PostDoesNotFollowRedirects) {
  for (bool with_context : {true, false}) {
    FedTestDB t;
    ServeRedirect(t);
    auto result =
        Post(t, "https://src.example/query", "{}", "application/json", with_context, {{"X-Amz-Security-Token", "T"}});
    CheckRedirectNotFollowed(t, result);
  }
}

FED_TEST(BareUtilFailsAsARequestError) {
  FixtureOptions options;
  options.fake_http = false;
  FedTestDB t(options);
  DBConfig::GetConfig(t.Instance()).SetHTTPUtil(make_shared_ptr<HTTPUtil>());
  Check(!FederationHttpCapabilities(t.Instance()).tls, "the bare base-class client carries no TLS either");
  auto post = Post(t, "http://127.0.0.1:9/", "x", "text/plain");
  Check(!post.HasAnswer() && !post.request_error.empty(),
        "core's POST is not implemented and is reported as a request error: " + post.request_error);
  auto get = Get(t, "https://127.0.0.1:9/");
  Check(!get.HasAnswer() && !get.request_error.empty(),
        "core's client cannot build an https client: " + get.request_error);
}

FED_TEST(HttpResultDefaults) {
  FederationHttpResult result;
  Check(!result.HasAnswer() && result.declared_bytes == -1 && !result.SizeConfirmed(), "defaults");
  result.status = 0;
  result.declared_bytes = 0;
  Check(result.HasAnswer() && result.SizeConfirmed(), "an empty body confirmed against 0");
}

FED_TEST(RetryAfterHeaderParsing) {
  const idx_t cap_ms = 20000;
  Check(FederationRetryAfterMs("5", cap_ms) == 5000, "whole seconds become milliseconds");
  Check(FederationRetryAfterMs("60", cap_ms) == cap_ms, "seconds beyond the cap are capped");
  Check(FederationRetryAfterMs("", cap_ms) == 0, "no header waits nothing");
  Check(FederationRetryAfterMs("0", cap_ms) == 0, "a zero waits nothing");
  Check(FederationRetryAfterMs("soon", cap_ms) == 0, "garbage waits nothing");
  Check(FederationRetryAfterMs("Wed, 21 Oct 2015 07:28:00 GMT", cap_ms) == 0, "a date in the past waits nothing");
  const auto soon = Timestamp::GetEpochMs(Timestamp::GetCurrentTimestamp()) + 60 * 1000;
  const auto future = StrfTimeFormat::Format(Timestamp::FromEpochMs(soon), "%a, %d %b %Y %H:%M:%S GMT");
  const auto wait = FederationRetryAfterMs(future, cap_ms);
  Check(wait == cap_ms, "a date a minute ahead is capped: " + std::to_string(wait));
}

FED_TEST(ThrottledCodeList) {
  for (const string code :
       {"ThrottlingException", "TooManyRequestsException", "TooManyRequestsException:http://example.invalid/coral/",
        "org.example#ThrottlingException"}) {
    Check(FederationThrottledCode(code), "a throttle: " + code);
  }
  for (const string code : {"", "InvalidRequestException", "Throttling", "InternalServerException"}) {
    Check(!FederationThrottledCode(code), "not a throttle: " + code);
  }
}

FED_TEST(RetryableStatusList) {
  for (int status : {408, 429, 500, 502, 503, 504}) {
    Check(FederationRetryableStatus(status), "retried: " + std::to_string(status));
  }
  for (int status : {200, 206, 301, 400, 401, 403, 404, 416, 501}) {
    Check(!FederationRetryableStatus(status), "not retried: " + std::to_string(status));
  }
}

FED_TEST(NoAnswerVerdictSanitizesTheTransportError) {
  FederationHttpResult silent;
  silent.request_error = string("connection reset\x01") + "by peer " + string(9000, 'e');
  const auto verdict = FederationRetryVerdictByStatus(silent, "Op", nullptr);
  Check(verdict.retryable && !verdict.throttled, "a no-answer result is retryable and not throttled");
  Check(Contains(verdict.failure, ": Op did not answer: connection reset?by peer e") && verdict.failure.size() < 8300,
        "the transport error is sanitized and capped in the failure text: " + verdict.failure.substr(0, 120));
}

FED_TEST(ClockOverridesAreScopedToTheirDatabase) {
  FedTestDB first, second;
  const auto other_time = second.clock->Now();
  first.clock->Advance(std::chrono::hours(1));
  Check(second.clock->Now() == other_time, "advancing one fixture leaves the other database's clock unchanged");
  Check(
      FederationClock::Get(first.Instance()) == first.clock && FederationClock::Get(second.Instance()) == second.clock,
      "connections resolve their database's clock");
  DuckDB ordinary(nullptr);
  Check(FederationClock::Get(*ordinary.instance) == FederationClock::System(),
        "a database without a clock override uses system time");
}

FED_TEST(RetryPolicyParametersDriveTheLoop) {
  FedTestDB t;
  t.Query("CALL enable_logging('athena')");
  idx_t sends = 0;
  auto throttled_twice = [&] {
    FederationHttpResult answer;
    answer.status = ++sends < 3 ? 503 : 200;
    answer.retry_after = "60";
    answer.body = answer.status == 200 ? "ok" : "slow";
    answer.declared_bytes = NumericCast<int64_t>(answer.body.size());
    return answer;
  };
  const FederationRetryPolicy plain{3, 1, 2, 20000, FederationRetryJitter::NONE, false, 0};
  const auto started = t.clock->Now();
  const auto result = FederationRetryRequest(t.Context(), plain, "cannot read the thing", "Op", throttled_twice);
  const auto waited = std::chrono::duration_cast<std::chrono::milliseconds>(t.clock->Now() - started).count();
  Check(result.status == 200 && sends == 3, "two retryable answers are retried and the third is returned");
  const auto lines = RetryLogLines(t);
  Check(lines.size() == 2 && Contains(lines[0], "retrying in 1 ms") && Contains(lines[1], "retrying in 2 ms") &&
            waited == 3 && t.clock->Sleeps() == std::vector<int64_t>{1, 2},
        "with Retry-After ignored and jitter off the waits are exactly the 1 ms and 2 ms ceilings: " + Joined(lines));
  sends = 0;
  const FederationRetryPolicy honouring{2, 1, 2, 20000, FederationRetryJitter::NONE, true, 0};
  auto one_second = [&] {
    FederationHttpResult answer;
    answer.status = ++sends < 2 ? 503 : 200;
    answer.retry_after = "1";
    answer.declared_bytes = 0;
    return answer;
  };
  const auto again = t.clock->Now();
  FederationRetryRequest(t.Context(), honouring, "cannot read the thing", "Op", one_second);
  const auto honoured = std::chrono::duration_cast<std::chrono::milliseconds>(t.clock->Now() - again).count();
  Check(sends == 2 && honoured == 1000,
        "with Retry-After honoured the virtual wait is exactly the asked second: " + std::to_string(honoured) + " ms");
}

FED_TEST(RetryPolicyDoublesTheCeilingUpToTheCap) {
  FedTestDB t;
  t.Query("CALL enable_logging('athena')");
  idx_t sends = 0;
  auto throttled_four_times = [&] {
    FederationHttpResult answer;
    answer.status = ++sends < 5 ? 503 : 200;
    answer.body = "x";
    answer.declared_bytes = NumericCast<int64_t>(answer.body.size());
    return answer;
  };
  const FederationRetryPolicy capped{5, 1, 3, 20000, FederationRetryJitter::NONE, false, 0};
  const auto result = FederationRetryRequest(t.Context(), capped, "cannot read the thing", "Op", throttled_four_times);
  const auto lines = RetryLogLines(t);
  Check(result.status == 200 && lines.size() == 4 && Contains(lines[0], "retrying in 1 ms") &&
            Contains(lines[1], "retrying in 2 ms") && Contains(lines[2], "retrying in 3 ms") &&
            Contains(lines[3], "retrying in 3 ms"),
        "the ceiling doubles from the base while below the cap and then holds at the cap: " + Joined(lines));
  FedTestDB u;
  u.Query("CALL enable_logging('athena')");
  sends = 0;
  const idx_t beyond_the_doublings_of_a_word = 66;
  auto throttled_until_the_last = [&] {
    FederationHttpResult answer;
    answer.status = ++sends < beyond_the_doublings_of_a_word ? 503 : 200;
    answer.declared_bytes = 0;
    return answer;
  };
  const FederationRetryPolicy long_capped{beyond_the_doublings_of_a_word, 1,     3, 20000,
                                          FederationRetryJitter::NONE,    false, 0};
  FederationRetryRequest(u.Context(), long_capped, "cannot read the thing", "Op", throttled_until_the_last);
  const auto late = RetryLogLines(u);
  Check(late.size() == beyond_the_doublings_of_a_word - 1 && Contains(late.back(), "retrying in 3 ms"),
        "the doubling stops at the cap instead of running on until the ceiling overflows to zero: " + late.back());
}

FED_TEST(RetryPolicyWithOneAttemptFailsOnTheFirstRetryableAnswer) {
  FedTestDB t;
  idx_t sends = 0;
  auto throttled = [&] {
    FederationHttpResult answer;
    answer.status = 503;
    answer.body = "slow";
    answer.declared_bytes = NumericCast<int64_t>(answer.body.size());
    sends++;
    return answer;
  };
  const FederationRetryPolicy single{1, 1, 2, 20000, FederationRetryJitter::NONE, false, 0};
  CheckThrows([&] { FederationRetryRequest(t.Context(), single, "cannot read the thing", "Op", throttled); },
              "cannot read the thing after 1 attempts, last failure: Op answered HTTP 503: " + CountedAnswer(4),
              "a one-attempt policy fails on the first retryable answer counting the body, not quoting it");
  Check(sends == 1, "and sends once");
  TraceLogging(t);
  CheckThrows([&] { FederationRetryRequest(t.Context(), single, "cannot read the thing", "Op", throttled); },
              "cannot read the thing", "the same refusal at trace");
  Check(AnyContains(TraceLogLines(t), "Athena request: Op answered HTTP 503 with " + CountedAnswer(4)) &&
            !AnyContains(TraceLogLines(t), "slow"),
        "and a trace row of the generic path carries the count without body content: " + Joined(TraceLogLines(t)));
  const string huge(20000, 'x');
  auto huge_answer = [&] {
    FederationHttpResult answer;
    answer.status = 503;
    answer.body = huge;
    answer.declared_bytes = NumericCast<int64_t>(answer.body.size());
    return answer;
  };
  const FederationRetryPolicy two{2, 1, 2, 20000, FederationRetryJitter::NONE, false, 0};
  t.Query("SET logging_level = 'debug'");
  CheckThrows([&] { FederationRetryRequest(t.Context(), two, "cannot read the thing", "Op", huge_answer); },
              CountedAnswer(huge.size()) + ", body truncated at 8192 bytes", "two attempts count a huge body");
  const auto retries = RetryLogLines(t);
  Check(retries.size() == 1 && Contains(retries[0], "cannot read the thing returned HTTP status 503") &&
            !Contains(retries[0], string(64, 'x')),
        "the DEBUG retry row carries the operation and status without the body: " + Joined(retries).substr(0, 300));
  t.Query("SET logging_level = 'trace'");
  CheckThrows([&] { FederationRetryRequest(t.Context(), two, "cannot read the thing", "Op", huge_answer); },
              "cannot read the thing", "the same at trace");
  const auto excerpts =
      t.Rows("SELECT message FROM duckdb_logs WHERE log_level = 'TRACE' AND message LIKE '%20000-byte%'");
  Check(!excerpts.empty() && Contains(excerpts[0], "body truncated at 8192 bytes") &&
            !AnyContains(excerpts, string(64, 'x')),
        "TRACE retains the byte count and truncation boundary without body content");
}

namespace {

const string ATHENA_URL = "https://athena.example/";
const string S3_URL = "https://s3.example/results/object.csv";

void AnswerJson(FakeHttpUtil& http) {
  http.SetHandler([](const RecordedRequest&) { return FakeResponse::Json("{}"); });
}

void AnswerJson(FedTestDB& t) { AnswerJson(*t.http); }

void AnswerReset(FedTestDB& t) {
  t.http->SetHandler([](const RecordedRequest&) { return FakeResponse::TransportError(CONNECTION_RESET); });
}

string Ids(FakeHttpUtil& http, RequestType type = RequestType::POST_REQUEST) { return Joined(http.Connections(type)); }

FederationHttpResult PostTo(FedTestDB& t, const string& host, bool with_context = true,
                            const std::function<void(HTTPParams&)>& adjust = {}) {
  return Post(t, "https://" + host + "/", "{}", "application/x-amz-json-1.1", with_context, {}, adjust);
}

void UseReusePolicy(FedTestDB& t, HTTPTransportReusePolicy policy) {
  t.http->reuse_policy = policy;
  DBConfig::GetConfig(t.Instance()).SetHTTPUtil(t.http);
}

}

FED_TEST(PostsOfOneConnectionShareOneKeptClient) {
  FedTestDB t;
  AnswerJson(t);
  for (int i = 0; i < 3; i++) {
    Check(PostTo(t, "athena.example").status == 200, "each POST is answered");
  }
  CheckEq(Ids(*t.http), "1;1;1", "three POSTs of one connection go over one kept client");
  Check(t.http->knobs->initializations == 2 && t.http->knobs->cleanups == 3,
        "the kept client is prepared for each reuse and cleared each time it is kept: " +
            std::to_string(t.http->knobs->initializations) + " " + std::to_string(t.http->knobs->cleanups));
}

FED_TEST(GetsOfOneConnectionShareOneKeptClient) {
  FedTestDB t;
  AnswerJson(t);
  for (int i = 0; i < 3; i++) {
    Check(Get(t, S3_URL).status == 200, "each GET is answered");
  }
  CheckEq(Ids(*t.http, RequestType::GET_REQUEST), "1;1;1", "three GETs of one connection go over one kept client");
}

FED_TEST(PostReinitializesAKeptClientFromItsOwnParameters) {
  FedTestDB t;
  AnswerJson(t);
  PostTo(t, "athena.example");
  PostTo(t, "athena.example", true, [](HTTPParams& params) { params.timeout = 7; });
  CheckEq(Ids(*t.http), "1;1", "the second POST reuses the kept client");
  Check(t.http->knobs->initialized_timeout == 7, "the kept client takes the timeout of the request it carries: " +
                                                     std::to_string(t.http->knobs->initialized_timeout));
}

FED_TEST(PostsOfTwoConnectionsShareTheDatabasesClient) {
  FedTestDB t;
  AnswerJson(t);
  PostTo(t, "athena.example");
  duckdb::Connection second(t.db);
  FederationHttpPost(second.context.get(), ATHENA_URL, "{}", "application/x-amz-json-1.1", {},
                     FederationTransportRetries::DUCKDB, UnpinnedSession(*second.context, ATHENA_URL));
  CheckEq(Ids(*t.http), "1;1", "a second DuckDB connection takes the client the first one left in the database's pool");
}

FED_TEST(PostWithoutAContextSharesTheDatabasesClients) {
  FedTestDB t;
  AnswerJson(t);
  PostTo(t, "athena.example", false);
  PostTo(t, "athena.example", false);
  PostTo(t, "athena.example");
  CheckEq(Ids(*t.http), "1;1;1", "a POST made without a connection uses the database's pool too");
}

FED_TEST(PostReusesNoClientWhenTheProviderDoesNotShareThem) {
  for (auto policy : {HTTPTransportReusePolicy::EPHEMERAL, HTTPTransportReusePolicy::SESSION_LOCAL,
                      HTTPTransportReusePolicy::CLIENT_FREE}) {
    FedTestDB t;
    AnswerJson(t);
    UseReusePolicy(t, policy);
    PostTo(t, "athena.example");
    PostTo(t, "athena.example");
    CheckEq(Ids(*t.http), "1;2", "a provider that shares no client across sessions gets a client per POST");
  }
}

FED_TEST(PostsToTwoHostsKeepAClientEach) {
  FedTestDB t;
  AnswerJson(t);
  for (auto host : {"athena.example", "glue.example", "athena.example", "glue.example"}) {
    PostTo(t, host);
  }
  CheckEq(Ids(*t.http), "1;2;1;2", "each host has its own kept client");
}

FED_TEST(PostKeepsAClientPerProxyAndCertificateCheck) {
  FedTestDB t;
  AnswerJson(t);
  auto post = [&](const string& proxy, bool verify) {
    PostTo(t, "athena.example", true, [&](HTTPParams& params) {
      params.http_proxy = proxy;
      params.http_proxy_port = proxy.empty() ? 0 : 8080;
      params.override_verify_ssl = !verify;
      params.verify_ssl = verify;
    });
  };
  post("", true);
  post("proxy.example", true);
  post("", false);
  post("", true);
  post("proxy.example", true);
  CheckEq(Ids(*t.http), "1;2;3;1;2", "a kept client serves only requests with its own proxy and certificate check");
}

FED_TEST(PostThatGetsNoAnswerIsSentOnce) {
  FedTestDB t;
  AnswerJson(t);
  PostTo(t, "athena.example");
  AnswerReset(t);
  auto failed = PostTo(t, "athena.example");
  Check(!failed.HasAnswer() && failed.request_error == CONNECTION_RESET,
        "a POST whose kept client got no answer reports the transport error: " + failed.request_error);
  AnswerJson(t);
  PostTo(t, "athena.example");
  CheckEq(Ids(*t.http), "1;1;2", "the POST is sent once, not resent, and the next POST opens a fresh client");
}

FED_TEST(PostThatGetsNoAnswerRetiresEveryIdleClient) {
  FedTestDB t;
  AnswerJson(t);
  PostTo(t, "athena.example");
  PostTo(t, "glue.example");
  AnswerReset(t);
  Check(!PostTo(t, "athena.example").HasAnswer(), "the POST gets no answer");
  AnswerJson(t);
  PostTo(t, "glue.example");
  CheckEq(Ids(*t.http), "1;2;1;3",
          "a lost POST retires every idle client, so the next request to another host opens a new connection too");
}

FED_TEST(GetThatGetsNoAnswerRetiresEveryIdleClient) {
  FedTestDB t;
  AnswerJson(t);
  Get(t, S3_URL, true, {}, FederationTransportRetries::NONE);
  PostTo(t, "athena.example");
  AnswerReset(t);
  Check(!Get(t, S3_URL, true, {}, FederationTransportRetries::NONE).HasAnswer(), "the GET gets no answer");
  AnswerJson(t);
  PostTo(t, "athena.example");
  CheckEq(Ids(*t.http), "2;3", "a lost GET retires every idle client, so no later request draws another stale one");
}

FED_TEST(GetOnAKeptClientIsLeftToItsCallersRetry) {
  FedTestDB t;
  AnswerJson(t);
  auto get = [&] { return Get(t, S3_URL, true, {}, FederationTransportRetries::NONE); };
  get();
  AnswerReset(t);
  Check(!get().HasAnswer(), "a GET whose kept client got no answer reports it to the caller, whose policy retries");
  AnswerJson(t);
  get();
  CheckEq(Ids(*t.http, RequestType::GET_REQUEST), "1;1;2",
          "the transport sends the GET once and the next GET opens a fresh client");
}

FED_TEST(PostKeepsTheClientAfterAnErrorStatus) {
  FedTestDB t;
  AnswerJson(t);
  t.http->SetHandler([](const RecordedRequest&) { return FakeResponse::Error(500, "InternalServerException", "x"); });
  Check(PostTo(t, "athena.example").status == 500, "the service answered with an error status");
  PostTo(t, "athena.example");
  CheckEq(Ids(*t.http), "1;1", "an answered request leaves its connection reusable, whatever the status");
}

FED_TEST(PostDropsAKeptClientThatCannotBeReused) {
  FedTestDB t;
  AnswerJson(t);
  PostTo(t, "athena.example");
  t.http->knobs->reusable = false;
  PostTo(t, "athena.example");
  t.http->knobs->reusable = true;
  PostTo(t, "athena.example");
  CheckEq(Ids(*t.http), "1;2;2", "a kept client the provider refuses to reuse is dropped for a fresh one");
}

FED_TEST(PostFailsWhenAPooledClientCannotBePrepared) {
  FedTestDB t;
  AnswerJson(t);
  PostTo(t, "athena.example");
  t.http->knobs->initialize_throws = true;
  auto failed = PostTo(t, "athena.example");
  Check(!failed.HasAnswer() && Contains(failed.request_error, "could not prepare the kept connection"),
        "a pooled client that cannot take the request's parameters fails it, as the engine's pool decides: " +
            failed.request_error);
  t.http->knobs->initialize_throws = false;
  PostTo(t, "athena.example");
  CheckEq(Ids(*t.http), "1;2", "the request is not resent and the next POST opens a fresh client");
}

FED_TEST(PostRaisesAFatalErrorFromAPooledClient) {
  FedTestDB t;
  AnswerJson(t);
  PostTo(t, "athena.example");
  t.http->knobs->failures_are_fatal = true;
  t.http->knobs->initialize_throws = true;
  CheckEq(TypeOf([&] { PostTo(t, "athena.example"); }), "INTERRUPT",
          "an interrupt while the pooled client is prepared is raised, not swallowed");
}

FED_TEST(PostThatFailsBeforeItIsSentRetiresEveryIdleClient) {
  FedTestDB t;
  AnswerJson(t);
  PostTo(t, "athena.example");
  PostTo(t, "glue.example");
  t.http->knobs->initialize_throws = true;
  Check(!PostTo(t, "athena.example").HasAnswer(), "a POST whose pooled client cannot be prepared is never sent");
  t.http->knobs->initialize_throws = false;
  PostTo(t, "glue.example");
  CheckEq(Ids(*t.http), "1;2;3", "a request that fails before it is sent retires every idle client too");
}

FED_TEST(PostDropsAKeptClientThatCannotBeCleared) {
  FedTestDB t;
  AnswerJson(t);
  t.http->knobs->cleanup_throws = true;
  PostTo(t, "athena.example");
  t.http->knobs->cleanup_throws = false;
  PostTo(t, "athena.example");
  PostTo(t, "athena.example");
  CheckEq(Ids(*t.http), "1;2;2", "a client that cannot be cleared is not kept");
}

FED_TEST(ConcurrentPostsEachTakeTheirOwnClient) {
  FedTestDB t;
  AnswerJson(t);
  PostTo(t, "athena.example");
  std::promise<void> second_sent;
  auto second_in_flight = second_sent.get_future().share();
  std::atomic<int> arrivals{0};
  t.http->SetHandler([&](const RecordedRequest&) {
    const auto nth = ++arrivals;
    if (nth == 1) {
      Check(second_in_flight.wait_for(std::chrono::seconds(10)) == std::future_status::ready,
            "the second POST is sent while the first is still in flight");
    } else if (nth == 2) {
      second_sent.set_value();
    }
    return FakeResponse::Json("{}");
  });
  t.InTransaction([&](ClientContext&) {
    std::thread first([&] { PostTo(t, "athena.example"); });
    std::thread second([&] { PostTo(t, "athena.example"); });
    first.join();
    second.join();
  });
  const auto ids = Ids(*t.http);
  Check(ids == "1;1;2" || ids == "1;2;1", "two POSTs in flight at once never share the one kept client: " + ids);
}
