// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "transport/http_stream.hpp"

#include <chrono>
#include <cstring>
#include <string>

#include "diagnostics/failure.hpp"
#include "diagnostics/log.hpp"
#include "diagnostics/log_redaction.hpp"
#include "duckdb/common/http_util.hpp"
#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/common/random_engine.hpp"
#include "duckdb/main/database.hpp"
#include "settings/settings.hpp"
#include "transport/chunk_queue.hpp"
#include "utf8proc_wrapper.hpp"

namespace duckdb {

FederationHttpStream::FederationHttpStream(ClientContext& context, FederationSignedGetRequest request,
                                           idx_t queue_max_bytes)
    : context_(&context),
      clock_(FederationClock::Get(*context.db)),
      length_optional_(request.length_optional),
      endpoint_(std::move(request.label)),
      get_url_(std::move(request.url)),
      get_headers_(std::move(request.headers)),
      request_logger_(FederationLoggerHandle(&context)),
      describe_error_(std::move(request.describe_error)),
      sign_(std::move(request.sign)),
      recover_(std::move(request.recover)),
      stall_seconds_(FederationStreamStallSeconds(&context)),
      query_deadline_(context.query_deadline),
      queue_(queue_max_bytes, FederationMaxFragmentBytes(&context), stall_seconds_ * 1000, clock_),
      params_(std::move(request.params)) {}

void FederationHttpStream::Start() {
  D_ASSERT(!worker_.joinable());
  request_start_ = std::chrono::steady_clock::now();
  if (!params_) {
    throw FederationError<InvalidConfigurationException>(
        FederationOperation::REQUEST, "cannot read %s without prepared transport parameters", endpoint_);
  }
  params_->ValidateUrl(get_url_);
  auto& params = params_->Parameters();
  params.retries = 0;
  params.keep_alive = false;
  params.follow_location = false;
  params.logger = nullptr;
  params.timeout =
      stall_seconds_ > 0 ? stall_seconds_ + SIGNED_GET_SOCKET_MARGIN_SECONDS : DEFAULT_SOCKET_READ_TIMEOUT_SECONDS;
  params.timeout_usec = 0;
  worker_ = std::thread([this] { RunSignedGetRequest(); });
}

void FederationHttpStream::Abort() {
  {
    lock_guard<mutex> guard(metrics_lock_);
    FlushMetricsLocked();
    metrics_live_ = false;
  }
  queue_.Cancel();
}

void FederationHttpStream::DetachMetrics() {
  lock_guard<mutex> guard(metrics_lock_);
  metrics_live_ = false;
}

bool FederationHttpStream::MetricsPending() const {
  return (metric_counts_.load(std::memory_order_relaxed) | metric_elapsed_ns_.load(std::memory_order_relaxed)) != 0;
}

void FederationHttpStream::FlushMetrics() {
  if (!MetricsPending()) {
    return;
  }
  lock_guard<mutex> guard(metrics_lock_);
  FlushMetricsLocked();
}

void FederationHttpStream::FlushMetricsLocked() {
  if (!metrics_live_ || !MetricsPending()) {
    return;
  }
  const auto counts = metric_counts_.exchange(0);
  FederationRequestMetrics::Record(context_, counts % RESEND_COUNT_UNIT, counts / RESEND_COUNT_UNIT,
                                   metric_elapsed_ns_.exchange(0));
}

FederationHttpStream::~FederationHttpStream() {
  if (worker_.joinable()) {
    queue_.Cancel();
    worker_.join();
  }
  FEDERATION_TRANSPORT_LOG_FINAL(TraceLogger(), "[fedstream] closing: bytes_read=%llu peak_queued=%llu resumes=%llu",
                                 (unsigned long long)bytes_read_.load(), (unsigned long long)queue_.PeakQueuedBytes(),
                                 (unsigned long long)resumes_);
}

static FederationInterrupt CheckInterruptAgainstDeadline(optional_ptr<ClientContext> context, optional_idx deadline,
                                                         optional_ptr<const FederationClock> clock) {
  if (!context) {
    return FederationInterrupt::NONE;
  }
  if (context->IsInterrupted()) {
    return FederationInterrupt::USER;
  }
  if (!deadline.IsValid()) {
    return FederationInterrupt::NONE;
  }
  const auto now_point = clock ? clock->Now() : FederationClock::Get(*context->db)->Now();
  const auto now =
      NumericCast<idx_t>(std::chrono::duration_cast<std::chrono::milliseconds>(now_point.time_since_epoch()).count());
  return now >= deadline.GetIndex() ? FederationInterrupt::DEADLINE : FederationInterrupt::NONE;
}

FederationInterrupt FederationCheckInterrupt(optional_ptr<ClientContext> context) {
  return CheckInterruptAgainstDeadline(context, context ? context->query_deadline : optional_idx(), nullptr);
}

void FederationThrowInterrupt(FederationInterrupt kind) {
  switch (kind) {
    case FederationInterrupt::DEADLINE:
      throw InterruptException("Query exceeded maximum execution time");
    case FederationInterrupt::USER:
      throw InterruptException();
    default:
      return;
  }
}

void FederationThrowIfInterrupted(optional_ptr<ClientContext> context) {
  FederationThrowInterrupt(FederationCheckInterrupt(context));
}

void FederationHttpStream::RaiseInterrupt(FederationInterrupt kind) {
  if (kind == FederationInterrupt::NONE) {
    return;
  }
  interrupt_ = kind;
  FederationThrowInterrupt(kind);
}

void FederationHttpStream::CheckInterrupt() {
  RaiseInterrupt(
      CheckInterruptAgainstDeadline(context_, context_ ? context_->query_deadline : optional_idx(), clock_.get()));
}

void FederationHttpStream::CheckInterruptOnReaderThread() {
  RaiseInterrupt(CheckInterruptAgainstDeadline(context_, query_deadline_, clock_.get()));
}

bool FederationHttpStream::WasInterrupted() const { return interrupt_.load() != FederationInterrupt::NONE; }

void FederationHttpStream::RethrowInterrupt() const { FederationThrowInterrupt(interrupt_.load()); }

string FederationSanitizeDiagnostic(const string& raw) {
  string out;
  out.reserve(raw.size());
  for (const auto c : raw) {
    const auto byte = static_cast<unsigned char>(c);
    if (byte == '\n' || byte == '\r' || byte == '\t') {
      out += ' ';
    } else if (byte < 0x20 || byte == 0x7f) {
      out += '?';
    } else {
      out += c;
    }
  }
  idx_t begin = 0;
  idx_t end = out.size();
  while (begin < end && out[begin] == ' ') {
    begin++;
  }
  while (end > begin && out[end - 1] == ' ') {
    end--;
  }
  Utf8Proc::MakeValid(&out[0], out.size());
  for (idx_t at = 0; at + 1 < out.size(); at++) {
    const auto lead = static_cast<unsigned char>(out[at]);
    const auto next = static_cast<unsigned char>(out[at + 1]);
    if (lead == 0xC2 && next >= 0x80 && next <= 0x9F) {
      out[at] = out[at + 1] = '?';
    } else if (lead == 0xE2 && next == 0x80 && at + 2 < out.size() &&
               (static_cast<unsigned char>(out[at + 2]) == 0xA8 || static_cast<unsigned char>(out[at + 2]) == 0xA9)) {
      out[at] = out[at + 1] = out[at + 2] = '?';
    }
  }
  return out.substr(begin, end - begin);
}

string FederationSanitizeField(const string& raw) {
  return FederationSanitizeDiagnostic(raw.substr(0, FederationHttpStream::MAX_FIELD_BYTES));
}

string FederationBodyExcerpt(const string& body) {
  return FederationSanitizeDiagnostic(body.substr(0, FederationHttpStream::MAX_ERROR_BODY_BYTES));
}

string FederationSanitizedRequestTrace(const char* method, const string& url, int status, const string& reason,
                                       const string& error, long long elapsed_ms, const string& request_id,
                                       const std::vector<std::pair<std::string, std::string>>& headers) {
  return FederationRequestTraceLine(
      method, url, FederationRequestStatusText(status, string(), error.empty() ? string() : "transport failure"),
      elapsed_ms, FederationSanitizeField(request_id), headers);
}

bool FederationHttpStream::AppendErrorBody(const char* data, idx_t len) {
  const idx_t held = NumericCast<idx_t>(answer_.error_body.size());
  const idx_t room = held < MAX_ERROR_BODY_BYTES ? MAX_ERROR_BODY_BYTES - held : 0;
  const idx_t take = MinValue<idx_t>(room, len);
  if (take > 0) {
    answer_.error_body.append(data, take);
  }
  if (take < len) {
    answer_.error_body_truncated = true;
    return false;
  }
  return true;
}

static string DropSourcePositionBlock(const string& body) {
  const auto at = [&body]() -> size_t {
    for (size_t pos = body.find("LINE "); pos != string::npos; pos = body.find("LINE ", pos + 1)) {
      if (pos > 0 && StringUtil::CharacterIsAlpha(body[pos - 1])) {
        continue;
      }
      auto digits = pos + 5;
      while (digits < body.size() && StringUtil::CharacterIsDigit(body[digits])) {
        digits++;
      }
      if (digits > pos + 5 && digits < body.size() && body[digits] == ':') {
        return pos;
      }
    }
    return string::npos;
  }();
  if (at == string::npos) {
    return body;
  }
  auto out = body.substr(0, at);
  while (!out.empty() && (out.back() == ' ' || out.back() == '\n')) {
    out.pop_back();
  }
  return out;
}

static string StripSourceFraming(const string& body) {
  static const char* prefixes[] = {"query failed: ", "query failed:", "error: "};
  for (const auto* prefix : prefixes) {
    const auto n = strlen(prefix);
    if (body.size() > n && body.compare(0, n, prefix) == 0) {
      return body.substr(n);
    }
  }
  return body;
}

FederationHttpResult FederationHttpStream::SignedGetAnswer::AsResult() const {
  FederationHttpResult result;
  result.status = status;
  result.body = error_body;
  result.request_id = request_id;
  result.date = date;
  result.error_type = error_type;
  result.body_truncated = error_body_truncated;
  return result;
}

FederationFailure FederationHttpStream::StatusErrorMessage() const {
  if (describe_error_) {
    return describe_error_(answer_.AsResult());
  }
  const auto body = DropSourcePositionBlock(StripSourceFraming(FederationSanitizeDiagnostic(answer_.error_body)));
  if (body.empty()) {
    return {FederationOperation::REQUEST,
            StringUtil::Format("the source at %s answered HTTP %d with no diagnostic body", endpoint_, answer_.status)};
  }
  const auto note =
      answer_.error_body_truncated
          ? StringUtil::Format(", body truncated at %llu bytes", static_cast<unsigned long long>(MAX_ERROR_BODY_BYTES))
          : string();
  return {FederationOperation::REQUEST,
          StringUtil::Format("the source at %s answered HTTP %d%s: %s", endpoint_, answer_.status, note, body)};
}

void FederationHttpStream::TraceRead(Logger* logger, idx_t len, idx_t got) {
  FEDERATION_TRANSPORT_LOG_TRACE(logger, "[fedstream] read req=%llu got=%llu total=%llu", (unsigned long long)len,
                                 (unsigned long long)got, (unsigned long long)(bytes_read_.load() + got));
}

idx_t FederationHttpStream::Read(char* out, idx_t len) {
  const idx_t got = queue_.Pop(out, len, [this] { CheckInterrupt(); });
  if (auto* logger = TraceLogger()) {
    TraceRead(logger, len, got);
  }
  bytes_read_ += got;
  return got;
}

void FederationHttpStream::VerifyComplete() {
  queue_.FinishConsuming();
  queue_.WaitForCompletion([this] { CheckInterrupt(); });
  FlushMetrics();
}

idx_t FederationHttpStream::BytesRead() const { return bytes_read_.load(); }

}
