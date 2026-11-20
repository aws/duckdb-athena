// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "transport/http_transport.hpp"

#include <chrono>
#include <functional>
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
#include "transport/http_stream.hpp"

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
  params.logger = nullptr;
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

namespace {

constexpr const char* ENGINE_HTTPLIB_CLIENT_NAME = "Built-In";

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
  if (response->HasHeader("Retry-After")) {
    result.retry_after = response->GetHeaderValue("Retry-After");
  }
  if (response->HasHeader("Content-Range")) {
    result.content_range = response->GetHeaderValue("Content-Range");
  }
  result.date = FederationResponseDate(*response);
  if (response->HasHeader("Content-Length")) {
    try {
      size_t consumed = 0;
      const auto declared = response->GetHeaderValue("Content-Length");
      result.declared_bytes = std::stoll(declared, &consumed);
      if (consumed != declared.size()) {
        result.declared_bytes = -1;
      }
    } catch (std::exception&) {
      result.declared_bytes = -1;
    }
  }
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

HTTPParams& PrepareParams(FederationHttpTransport& session, FederationTransportRetries retries) {
  auto& params = session.Parameters();
  if (retries == FederationTransportRetries::NONE) {
    params.retries = 0;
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

idx_t RetryDelayMs(ClientContext& context, const FederationRetryPolicy& policy, idx_t attempt,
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

void LogRequestLine(optional_ptr<ClientContext> context, const char* method, const string& url,
                    const char* content_type, const std::vector<std::pair<std::string, std::string>>& headers,
                    const FederationHttpResult& result, std::chrono::steady_clock::time_point start) {
  auto logger = FederationLoggerFor(context);
  if (!logger || !logger->ShouldLog(FederationLogTypeName(), FederationLogType::LEVEL)) {
    return;
  }
  const auto elapsed_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start).count();
  const auto status_text = FederationRequestStatusText(result.status, result.reason, result.request_error);
  std::vector<std::pair<std::string, std::string>> with_content_type;
  if (content_type) {
    with_content_type.reserve(headers.size() + 1);
    with_content_type.emplace_back("Content-Type", content_type);
    with_content_type.insert(with_content_type.end(), headers.begin(), headers.end());
  }
  const auto line = FederationRequestTraceLine(method, url, status_text, static_cast<long long>(elapsed_ms),
                                               result.request_id, content_type ? with_content_type : headers);
  logger->WriteLog(FederationLogTypeName(), FederationLogType::LEVEL, line);
}

}

void FederationSleepInterruptibly(ClientContext& context, idx_t delay_ms, idx_t nap_ms) {
  FederationThrowInterrupt(FederationCheckInterrupt(&context));
  const auto clock = FederationClock::Get(*context.db);
  const auto nap = std::chrono::milliseconds(nap_ms == 0 ? delay_ms : nap_ms);
  const auto end = clock->Now() + std::chrono::milliseconds(delay_ms);
  for (auto now = clock->Now(); now < end; now = clock->Now()) {
    clock->SleepUntil(MinValue(now + nap, end));
    FederationThrowInterrupt(FederationCheckInterrupt(&context));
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
  auto& params = PrepareParams(session, retries);
  HTTPHeaders request_headers;
  for (auto& header : headers) {
    request_headers.Insert(header.first, header.second);
  }
  GetRequestInfo request(url, request_headers, params, nullptr, nullptr);
  request.try_request = true;
  const auto start = std::chrono::steady_clock::now();
  auto result = SendOnSession(session, request);
  LogRequestLine(context, "GET", url, nullptr, headers, result, start);
  return result;
}

FederationHttpResult FederationHttpPost(optional_ptr<ClientContext> context, const string& url, const string& body,
                                        const string& content_type, const vector<pair<string, string>>& extra_headers,
                                        FederationTransportRetries retries, FederationHttpTransport session) {
  auto& params = PrepareParams(session, retries);
  HTTPHeaders request_headers;
  request_headers.Insert("Content-Type", content_type);
  for (auto& header : extra_headers) {
    request_headers.Insert(header.first, header.second);
  }
  PostRequestInfo request(url, request_headers, params, const_data_ptr_cast(body.c_str()), body.size());
  request.try_request = true;
  const auto start = std::chrono::steady_clock::now();
  auto result = SendOnSession(session, request);
  LogRequestLine(context, "POST", url, content_type.c_str(), extra_headers, result, start);
  if (result.HasAnswer()) {
    result.body = std::move(request.buffer_out);
  }
  return result;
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
    if (pos == began) {
      return -1;
    }
    try {
      return std::stoll(raw.substr(began, pos - began));
    } catch (std::exception&) {
      return -1;
    }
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

FederationRetryVerdict FederationRetryVerdictByStatus(const FederationHttpResult& result, const string& operation) {
  FederationRetryVerdict verdict;
  if (!result.HasAnswer()) {
    verdict.failure = ": " + operation + " did not answer: " + result.request_error;
    verdict.retryable = true;
  } else if (result.status / 100 != 2) {
    const auto excerpt =
        FederationSanitizeDiagnostic(result.body.substr(0, FederationHttpStream::MAX_ERROR_BODY_BYTES));
    verdict.failure = StringUtil::Format(": %s answered HTTP %d: %s", operation, result.status,
                                         excerpt.empty() ? string("no diagnostic body") : excerpt);
    verdict.retryable = FederationRetryableStatus(result.status);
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
      FederationThrowInterrupt(FederationCheckInterrupt(&context));
    }
  };
  for (idx_t attempt = 1;; attempt++) {
    check_interrupt();
    auto result = send();
    const auto verdict = classify ? classify(result) : FederationRetryVerdictByStatus(result, operation);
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
    const auto delay_ms = RetryDelayMs(context, policy, attempt, result.retry_after);
    FEDERATION_LOG(context,
                   FederationMessage(FederationOperation::REQUEST, "%s%s, attempt %llu of %llu, retrying in %llu ms"),
                   what, verdict.failure, static_cast<unsigned long long>(attempt),
                   static_cast<unsigned long long>(policy.attempts), static_cast<unsigned long long>(delay_ms));
    if (policy.cleanup) {
      const auto clock = FederationClock::Get(*context.db);
      clock->SleepUntil(clock->Now() + std::chrono::milliseconds(delay_ms));
    } else {
      FederationSleepInterruptibly(context, delay_ms, policy.nap_ms);
    }
  }
}

}
