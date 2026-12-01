// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "transport/http_transport.hpp"

#include <chrono>
#include <functional>
#include <mutex>
#include <thread>

#include "diagnostics/failure.hpp"
#include "diagnostics/log.hpp"
#include "diagnostics/log_redaction.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/http_util.hpp"
#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/common/pair.hpp"
#include "duckdb/common/random_engine.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/function/scalar/strftime_format.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/profiler/profiling_utils.hpp"
#include "duckdb/main/query_profiler.hpp"
#include "settings/settings.hpp"
#include "transport/http_stream.hpp"
#include "transport/service_error.hpp"

namespace duckdb {

FederationHttpTransport::FederationHttpTransport(HTTPTransportManager::Session session, string url)
    : transport_(std::move(session)), url_(std::move(url)) {}

FederationHttpTransport::FederationHttpTransport(unique_ptr<HTTPParams> params, string url)
    : transport_(std::move(params)), url_(std::move(url)) {}

HTTPParams& FederationHttpTransport::Parameters() {
  if (auto session = std::get_if<HTTPTransportManager::Session>(&transport_)) {
    return session->Parameters();
  }
  auto& params = std::get<unique_ptr<HTTPParams>>(transport_);
  if (!params) {
    throw InvalidInputException("invalid HTTP transport session");
  }
  return *params;
}

void FederationHttpTransport::ValidateUrl(const string& url) const {
  if (url != url_) {
    throw FederationError<InvalidConfigurationException>(FederationOperation::REQUEST,
                                                         "cannot change the destination of a prepared request");
  }
}

unique_ptr<HTTPResponse> FederationHttpTransport::Request(BaseRequest& request) {
  ValidateUrl(request.url);
  string path;
  string origin;
  HTTPUtil::DecomposeURL(url_, path, origin);
  auto& params = Parameters();
  if (request.path != path || request.proto_host_port != origin || &request.params != &params) {
    throw FederationError<InvalidConfigurationException>(FederationOperation::REQUEST,
                                                         "cannot change the transport of a prepared request");
  }
  params.follow_location = false;
  params.logger = logger_;
  if (auto session = std::get_if<HTTPTransportManager::Session>(&transport_)) {
    return session->Request(request);
  }
  return params.http_util.Request(request);
}

void FederationHttpTransport::Invalidate() noexcept {
  if (auto session = std::get_if<HTTPTransportManager::Session>(&transport_)) {
    session->Invalidate();
  }
}

bool FederationParseHttpDate(const string& value, timestamp_t& out) {
  static const auto formats = [] {
    vector<StrpTimeFormat> parsed(2);
    for (idx_t i = 0; i < 2; i++) {
      const auto error =
          StrTimeFormat::ParseFormatSpecifier(i == 0 ? "%a, %d %b %Y %H:%M:%S GMT" : "%Y%m%dT%H%M%SZ", parsed[i]);
      D_ASSERT(error.empty());
      (void)error;
    }
    return parsed;
  }();
  for (auto& format : formats) {
    if (!value.empty() && format.TryParseTimestamp(value.c_str(), value.size(), out)) {
      return true;
    }
  }
  return false;
}

string FederationResponseDate(const HTTPResponse& response) {
  for (auto header : {"x-amz-date", "Date"}) {
    if (response.HasHeader(header) && !response.GetHeaderValue(header).empty()) {
      return response.GetHeaderValue(header);
    }
  }
  return string();
}

string FederationResponseRequestId(const HTTPResponse& response) {
  if (response.HasHeader("x-amzn-RequestId")) {
    return response.GetHeaderValue("x-amzn-RequestId");
  }
  if (response.HasHeader("x-amz-request-id")) {
    return response.GetHeaderValue("x-amz-request-id");
  }
  return string();
}

string FederationResponseErrorType(const HTTPResponse& response) {
  return response.HasHeader("x-amzn-ErrorType") ? response.GetHeaderValue("x-amzn-ErrorType") : string();
}

string FederationResponseRetryAfter(const HTTPResponse& response) {
  return response.HasHeader("Retry-After") ? response.GetHeaderValue("Retry-After") : string();
}

namespace {

constexpr const char* ENGINE_HTTPLIB_CLIENT_NAME = "Built-In";

int64_t WholeDecimal(const string& text) {
  try {
    size_t consumed = 0;
    const auto value = std::stoll(text, &consumed);
    return consumed == text.size() ? value : -1;
  } catch (std::exception&) {
    return -1;
  }
}

FederationHttpResult ToResult(unique_ptr<HTTPResponse> response) {
  FederationHttpResult result;
  if (!response) {
    result.request_error = "no response";
    return result;
  }
  if (response->HasRequestError()) {
    result.request_error = UnwrapSerializedException(response->GetRequestError());
    return result;
  }
  result.status = static_cast<int>(response->status);
  result.reason = response->reason;
  result.request_id = FederationResponseRequestId(*response);
  result.retry_after = FederationResponseRetryAfter(*response);
  if (response->HasHeader("Content-Range")) {
    result.content_range = response->GetHeaderValue("Content-Range");
  }
  result.date = FederationResponseDate(*response);
  result.error_type = FederationResponseErrorType(*response);
  result.declared_bytes = DeclaredContentLength(*response);
  result.body = std::move(response->body);
  return result;
}

FederationHttpResult Attempt(const std::function<unique_ptr<HTTPResponse>()>& send) {
  try {
    return ToResult(send());
  } catch (std::exception& ex) {
    FederationHttpResult result;
    result.request_error = FederationRethrowFatal(ex).RawMessage();
    return result;
  }
}

HTTPParams& PrepareParams(optional_ptr<ClientContext> context, FederationHttpTransport& session,
                          FederationTransportRetries retries) {
  auto& params = session.Parameters();
  if (retries == FederationTransportRetries::NONE) {
    params.retries = 0;
  }
  if (context && FederationBoolSetting(context, FederationSettingName::LOG_HTTP, false)) {
    session.SetLogger(context->logger);
  }
  return params;
}

FederationHttpResult SendOnSession(FederationHttpTransport& session, BaseRequest& request) {
  auto result = Attempt([&] { return session.Request(request); });
  if (!result.HasAnswer()) {
    session.Invalidate();
  }
  return result;
}

void LogRequestLine(optional_ptr<ClientContext> context, const char* method, const string& url,
                    const char* content_type, const std::vector<std::pair<std::string, std::string>>& headers,
                    const FederationHttpResult& result, std::chrono::nanoseconds elapsed) {
  auto logger = FederationLoggerFor(context);
  if (!logger || !logger->ShouldLog(FederationLogTypeName(), FederationLogType::LEVEL)) {
    return;
  }
  const auto elapsed_ms = std::chrono::duration_cast<std::chrono::milliseconds>(elapsed).count();
  std::vector<std::pair<std::string, std::string>> with_content_type;
  if (content_type) {
    with_content_type.reserve(headers.size() + 1);
    with_content_type.emplace_back("Content-Type", content_type);
    with_content_type.insert(with_content_type.end(), headers.begin(), headers.end());
  }
  const auto line = FederationSanitizedRequestTrace(method, url, result.status, result.reason, result.request_error,
                                                    static_cast<long long>(elapsed_ms), result.request_id,
                                                    content_type ? with_content_type : headers);
  logger->WriteLog(FederationLogTypeName(), FederationLogType::LEVEL, line);
}

struct CountedSend {
  optional_ptr<ClientContext> context;
  std::chrono::steady_clock::time_point start = std::chrono::steady_clock::now();
  bool recorded = false;
  std::chrono::nanoseconds Stop() {
    recorded = true;
    const auto elapsed = std::chrono::steady_clock::now() - start;
    FederationRequestMetrics::Record(context, 1, 0, NumericCast<idx_t>(elapsed.count()));
    return elapsed;
  }
  ~CountedSend() {
    if (!recorded) {
      Stop();
    }
  }
};

std::mutex& MetricsLock() {
  static std::mutex lock;
  return lock;
}

QueryProfiler* EnabledProfiler(optional_ptr<ClientContext> context) noexcept {
  if (!context) {
    return nullptr;
  }
  auto& profiler = QueryProfiler::Get(*context);
  return profiler.IsEnabled() ? &profiler : nullptr;
}

}

static void RecordAttempt(ClientContext& context, idx_t attempt, const FederationRetryVerdict& verdict) {
  if (attempt > 1) {
    FederationRequestMetrics::RecordRetry(context);
  }
  if (verdict.throttled) {
    FederationThrottleTally::Add(context);
  }
}

idx_t FederationRetryDelayMs(ClientContext& context, const FederationRetryPolicy& policy, idx_t attempt,
                             const string& retry_after) {
  idx_t ceiling = policy.base_ms;
  for (idx_t retry = 1; retry < attempt && ceiling < policy.cap_ms; retry++) {
    ceiling *= 2;
  }
  ceiling = MinValue<idx_t>(ceiling, policy.cap_ms);
  idx_t delay = ceiling;
  if (policy.jitter != FederationRetryJitter::NONE) {
    const idx_t floor = policy.jitter == FederationRetryJitter::EQUAL ? ceiling / 2 : 0;
    auto& random = RandomEngine::Get(context);
    lock_guard<mutex> guard(random.lock);
    delay = floor + random.NextRandomInteger64() % (ceiling - floor + 1);
  }
  return policy.honor_retry_after
             ? MaxValue<idx_t>(delay, FederationRetryAfterMs(retry_after, policy.retry_after_cap_ms))
             : delay;
}

void FederationSleepInterruptibly(ClientContext& context, idx_t delay_ms, idx_t nap_ms) {
  FederationThrowIfInterrupted(&context);
  const auto clock = FederationClock::Get(*context.db);
  const auto nap = std::chrono::milliseconds(nap_ms == 0 ? delay_ms : nap_ms);
  const auto end = clock->Now() + std::chrono::milliseconds(delay_ms);
  for (auto now = clock->Now(); now < end; now = clock->Now()) {
    clock->SleepUntil(MinValue(now + nap, end));
    FederationThrowIfInterrupted(&context);
  }
}

FederationHttpCapability FederationHttpCapabilities(DatabaseInstance& db) {
  FederationHttpCapability capability;
  capability.util_name = HTTPUtil::Get(db).GetName();
  const bool built_in =
      capability.util_name == HTTPUtil().GetName() || capability.util_name == ENGINE_HTTPLIB_CLIENT_NAME;
  capability.tls = !built_in;
  capability.post = !built_in;
  return capability;
}

FederationHttpResult FederationHttpGet(optional_ptr<ClientContext> context, const string& url,
                                       const vector<pair<string, string>>& headers, FederationTransportRetries retries,
                                       FederationHttpTransport session) {
  auto& params = PrepareParams(context, session, retries);
  HTTPHeaders request_headers;
  for (auto& header : headers) {
    request_headers.Insert(header.first, header.second);
  }
  GetRequestInfo request(url, request_headers, params, nullptr, nullptr);
  request.try_request = true;
  CountedSend counted{context};
  auto result = SendOnSession(session, request);
  LogRequestLine(context, "GET", url, nullptr, headers, result, counted.Stop());
  return result;
}

FederationHttpResult FederationHttpPost(optional_ptr<ClientContext> context, const string& url, const string& body,
                                        const string& content_type, const vector<pair<string, string>>& extra_headers,
                                        FederationTransportRetries retries, FederationHttpTransport session) {
  auto& params = PrepareParams(context, session, retries);
  HTTPHeaders request_headers;
  request_headers.Insert("Content-Type", content_type);
  for (auto& header : extra_headers) {
    request_headers.Insert(header.first, header.second);
  }
  PostRequestInfo request(url, request_headers, params, const_data_ptr_cast(body.c_str()), body.size());
  request.try_request = true;
  CountedSend counted{context};
  auto result = SendOnSession(session, request);
  LogRequestLine(context, "POST", url, content_type.c_str(), extra_headers, result, counted.Stop());
  if (result.HasAnswer()) {
    result.body = std::move(request.buffer_out);
  }
  return result;
}

int64_t DeclaredContentLength(const HTTPResponse& response) {
  return response.HasHeader("Content-Length") ? WholeDecimal(response.GetHeaderValue("Content-Length")) : -1;
}

void FederationParseContentRange(const string& raw, int64_t& start, int64_t& total) {
  start = -1;
  total = -1;
  const auto unit = raw.find("bytes");
  if (unit == string::npos) {
    return;
  }
  auto pos = unit + 5;
  while (pos < raw.size() && (raw[pos] == ' ' || raw[pos] == '=')) {
    pos++;
  }
  const auto read_number = [&raw, &pos]() -> int64_t {
    const auto began = pos;
    while (pos < raw.size() && StringUtil::CharacterIsDigit(raw[pos])) {
      pos++;
    }
    return pos == began ? -1 : WholeDecimal(raw.substr(began, pos - began));
  };
  start = read_number();
  if (pos >= raw.size() || raw[pos] != '-') {
    start = -1;
    return;
  }
  pos++;
  read_number();
  if (pos >= raw.size() || raw[pos] != '/') {
    return;
  }
  pos++;
  total = read_number();
}

string FederationIncompleteBody(const FederationHttpResult& result, const string& what) {
  if (result.SizeConfirmed()) {
    return string();
  }
  if (result.declared_bytes < 0) {
    return StringUtil::Format(
        "%s declared no readable Content-Length, so a truncated result cannot be told from a complete one", what);
  }
  return StringUtil::Format(
      "%s delivered %llu bytes against a declared %lld, so a truncated result cannot be told from a complete one", what,
      static_cast<unsigned long long>(result.body.size()), static_cast<long long>(result.declared_bytes));
}

FederationRetryVerdict FederationRetryClassification(const FederationHttpResult& result) {
  FederationRetryVerdict verdict;
  if (!result.HasAnswer()) {
    verdict.retryable = true;
  } else if (!IsHttpSuccess(result.status)) {
    verdict.retryable = FederationRetryableStatus(result.status);
    verdict.throttled = result.status == 429;
  }
  return verdict;
}

bool FederationThrottledCode(const string& code) {
  return StringUtil::Contains(code, "ThrottlingException") || StringUtil::Contains(code, "TooManyRequestsException");
}

FederationRetryVerdict FederationRetryVerdictByStatus(const FederationHttpResult& result, const string& operation,
                                                      optional_ptr<Logger> logger) {
  auto verdict = FederationRetryClassification(result);
  if (!result.HasAnswer()) {
    verdict.failure = ": " + operation + " did not answer: " + FederationBodyExcerpt(result.request_error);
  } else if (!IsHttpSuccess(result.status)) {
    const auto detail = FederationServiceErrorFrom(string(), operation, string(), result, "", "", logger).Detail();
    verdict.failure = StringUtil::Format(": %s answered HTTP %d: %s", operation, result.status,
                                         detail.empty() ? string("no diagnostic body") : detail);
  }
  return verdict;
}

bool FederationRetryableStatus(int status) {
  switch (status) {
    case 408:
    case 429:
    case 500:
    case 502:
    case 503:
    case 504:
      return true;
    default:
      return false;
  }
}

FederationRetryPolicy FederationTransientRetryPolicy(idx_t attempts) {
  return FederationRetryPolicy{attempts,
                               FEDERATION_RETRY_BASE_MS,
                               FEDERATION_RETRY_CAP_MS,
                               FEDERATION_RETRY_AFTER_CAP_MS,
                               FederationRetryJitter::FULL,
                               true,
                               FEDERATION_RETRY_NAP_MS};
}

idx_t FederationRetryAfterMs(const string& header, idx_t cap_ms) {
  if (header.empty()) {
    return 0;
  }
  uint64_t seconds = 0;
  timestamp_t date;
  int64_t wait_ms = 0;
  if (TryCast::Operation<string_t, uint64_t>(string_t(header), seconds)) {
    wait_ms = NumericCast<int64_t>(MinValue<uint64_t>(seconds, cap_ms / 1000)) * 1000;
  } else if (FederationParseHttpDate(header, date)) {
    wait_ms = Timestamp::GetEpochMs(date) - Timestamp::GetEpochMs(Timestamp::GetCurrentTimestamp());
  }
  return NumericCast<idx_t>(MinValue<int64_t>(MaxValue<int64_t>(wait_ms, 0), NumericCast<int64_t>(cap_ms)));
}

FederationHttpResult FederationRetryRequest(
    ClientContext& context, const FederationRetryPolicy& policy, const string& what, const string& operation,
    const std::function<FederationHttpResult()>& send,
    const std::function<FederationRetryVerdict(const FederationHttpResult&)>& classify) {
  const auto check_interrupt = [&] {
    if (!policy.cleanup) {
      FederationThrowIfInterrupted(&context);
    }
  };
  for (idx_t attempt = 1;; attempt++) {
    check_interrupt();
    auto result = send();
    const auto verdict =
        classify ? classify(result) : FederationRetryVerdictByStatus(result, operation, FederationLoggerFor(&context));
    RecordAttempt(context, attempt, verdict);
    if (verdict.failure.empty()) {
      return result;
    }
    check_interrupt();
    if (!verdict.retryable) {
      throw FederationError<IOException>(FederationOperation::REQUEST, verdict.info,
                                         StringUtil::Format("%s%s", what, verdict.failure));
    }
    if (attempt >= policy.attempts) {
      throw FederationError<IOException>(FederationOperation::REQUEST, "%s after %llu attempts, last failure%s", what,
                                         static_cast<unsigned long long>(policy.attempts), verdict.failure);
    }
    const auto delay_ms = FederationRetryDelayMs(context, policy, attempt, result.retry_after);
    FEDERATION_LOG(context,
                   FederationMessage(FederationOperation::REQUEST,
                                     "%s returned HTTP status %d, attempt %llu of %llu, retrying in %llu ms"),
                   what, result.status, static_cast<unsigned long long>(attempt),
                   static_cast<unsigned long long>(policy.attempts), static_cast<unsigned long long>(delay_ms));
    if (policy.cleanup) {
      const auto clock = FederationClock::Get(*context.db);
      clock->SleepUntil(clock->Now() + std::chrono::milliseconds(delay_ms));
    } else {
      FederationSleepInterruptibly(context, delay_ms, policy.nap_ms);
    }
  }
}

static const string& ThrottleTallyKey() {
  static const string key = "athena_throttle_tally";
  return key;
}

idx_t FederationThrottleTally::Count(ClientContext& context) {
  return context.registered_state->GetOrCreate<FederationThrottleTally>(ThrottleTallyKey())->throttles_.load();
}

void FederationThrottleTally::Add(ClientContext& context) {
  context.registered_state->GetOrCreate<FederationThrottleTally>(ThrottleTallyKey())->throttles_.fetch_add(1);
}

void FederationRequestMetrics::Register(ExtensionLoader& loader) {
  loader.RegisterMetric(
      {REQUESTS, "uint64", "Signed requests the query sent to Athena, Glue and S3, re-sends included", "requests"});
  loader.RegisterMetric(
      {REQUEST_TIME, "double",
       "Time the query spent in signed requests, summed over all requests, so requests sent in "
       "parallel add up beyond wall-clock time; a result stream read to its end counts its whole transfer, waits "
       "for the consumer included",
       "seconds"});
  loader.RegisterMetric({RETRIES, "uint64",
                         "Signed requests sent again: retried after a failed attempt, replayed after a throttle or "
                         "resumed after a cut",
                         "requests"});
}

void FederationRequestMetrics::Record(optional_ptr<ClientContext> context, idx_t requests, idx_t retries,
                                      idx_t elapsed_ns) noexcept {
  auto profiler = EnabledProfiler(context);
  if (!profiler) {
    return;
  }
  if (requests == 0 && retries == 0 && elapsed_ns == 0) {
    return;
  }
  try {
    std::lock_guard<std::mutex> guard(MetricsLock());
    auto& metrics = const_cast<QueryMetrics&>(profiler->GetQueryMetrics());
    metrics.UpdateMetricCounter(REQUESTS, requests);
    metrics.UpdateMetricCounter(RETRIES, retries);
    if (elapsed_ns > 0) {
      metrics.UpdateMetric(REQUEST_TIME, elapsed_ns);
    }
  } catch (...) {
  }
}

}
