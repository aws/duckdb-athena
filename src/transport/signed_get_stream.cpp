// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <chrono>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <string>

#include "diagnostics/log.hpp"
#include "diagnostics/log_redaction.hpp"
#include "duckdb/common/http_util.hpp"
#include "duckdb/main/database.hpp"
#include "settings/settings.hpp"
#include "transport/chunk_queue.hpp"
#include "transport/http_stream.hpp"
#include "transport/http_transport.hpp"
#include "transport/service_error.hpp"

namespace duckdb {

static FederationFailure AbandonedAtReopenCeiling(FederationFailure failure, idx_t resumes) {
  failure.detail = FederationFollowedBy(
      failure.detail,
      StringUtil::Format(" The read had already been reopened %llu times, the ceiling, so it was abandoned",
                         static_cast<unsigned long long>(resumes)));
  return failure;
}

static bool ThrottleAnswer(int status, const string& error_type, const string& body) {
  return status == 429 || status == 503 || FederationThrottledCode(error_type) || FederationThrottledCode(body);
}

static FederationRetryPolicy StreamReplayPolicy() {
  auto policy = FederationTransientRetryPolicy(FederationHttpStream::MAX_RESUMES);
  policy.base_ms = FederationHttpStream::THROTTLE_BACKOFF_BASE_MS;
  policy.cap_ms = FederationHttpStream::THROTTLE_BACKOFF_CAP_MS;
  policy.retry_after_cap_ms = FederationHttpStream::THROTTLE_BACKOFF_CAP_MS;
  return policy;
}

static bool ServiceFaultAnswer(int status, const string& body) {
  return status / 100 == 5 && FederationRetryableStatus(status) &&
         (FederationSanitizeDiagnostic(body).empty() || body.find("INTERNAL_ERROR_SERVICE") != string::npos);
}

bool FederationHttpStream::Throttled() const {
  return ThrottleAnswer(answer_.status, answer_.error_type, answer_.error_body);
}

void FederationHttpStream::NoteReplayable(idx_t offset) {
  answer_.replayable = (Throttled() || ServiceFaultAnswer(answer_.status, answer_.error_body)) &&
                       queue_.TotalBytes() == offset && !answer_.engine_replayed;
}

bool FederationHttpStream::CanResume() const {
  return stream_total_bytes_ >= 0 && queue_.TotalBytes() > 0 &&
         queue_.TotalBytes() < NumericCast<idx_t>(stream_total_bytes_);
}

namespace {

struct ElapsedInto {
  atomic<idx_t>& into;
  std::chrono::steady_clock::time_point start = std::chrono::steady_clock::now();
  ~ElapsedInto() {
    into.fetch_add(
        NumericCast<idx_t>(
            std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - start).count()),
        std::memory_order_relaxed);
  }
};

}

FederationFailure FederationHttpStream::RunSignedGetAttempt(idx_t offset, bool resend, bool& resumable,
                                                            bool& finished) {
  resumable = false;
  finished = false;
  answer_ = {};
  metric_counts_.fetch_add(1 + (resend ? RESEND_COUNT_UNIT : 0), std::memory_order_relaxed);
  unique_ptr<HTTPResponse> response;
  {
    ElapsedInto timing{metric_elapsed_ns_};
    response = SendAttempt(offset);
  }
  FEDERATION_TRANSPORT_LOG(
      TraceLogger(),
      "[fedstream] signed GET done offset=%llu res=%d status=%d content_length=%lld range_start=%lld "
      "received=%llu",
      (unsigned long long)offset, (int)!!response, answer_.status, (long long)answer_.content_length,
      (long long)answer_.content_range_start, (unsigned long long)queue_.TotalBytes());
  if (offset == 0) {
    EmitRedactedRequestTrace(response.get());
  }
  if (answer_.range_refused) {
    return RefusedRange(offset);
  }
  if (offset == 0) {
    stream_total_bytes_ = answer_.content_length;
  }
  if (answer_.replay_refused) {
    return RefusedReplay(offset, resumable);
  }
  if (!response) {
    return {FederationOperation::RESULT, StringUtil::Format("the source at %s did not answer at all", endpoint_)};
  }
  auto failure = response->HasRequestError() ? ExplainTransportError(*response, offset, resumable)
                                             : ExplainResponse(*response, offset);
  finished = failure.Empty();
  return failure;
}

unique_ptr<HTTPResponse> FederationHttpStream::SendAttempt(idx_t offset) {
  HTTPHeaders request_headers;
  for (auto& header : get_headers_) {
    request_headers.Insert(header.first, header.second);
  }
  if (offset > 0) {
    request_headers.Insert("Range", StringUtil::Format("bytes=%llu-", static_cast<unsigned long long>(offset)));
  }
  idx_t header_sets = 0;
  GetRequestInfo request(
      get_url_, request_headers, params_->Parameters(),
      [this, offset, &header_sets](const HTTPResponse& response) {
        return AcceptResponseHeaders(response, offset, header_sets++ > 0);
      },
      [this](const_data_ptr_t data, idx_t data_length) { return AcceptResponseBody(data, data_length); });
  request.try_request = true;
  try {
    return params_->Request(request);
  } catch (std::exception& ex) {
    if (offset == 0) {
      EmitRedactedRequestTrace(nullptr, ex.what());
    }
    throw;
  } catch (...) {
    if (offset == 0) {
      EmitRedactedRequestTrace(nullptr, "did not answer");
    }
    throw;
  }
}

bool FederationHttpStream::AcceptResponseHeaders(const HTTPResponse& response, idx_t offset, bool engine_replayed) {
  answer_ = {};
  answer_.engine_replayed = engine_replayed;
  answer_.status = static_cast<int>(response.status);
  answer_.date = FederationResponseDate(response);
  answer_.request_id = FederationResponseRequestId(response);
  answer_.error_type = FederationResponseErrorType(response);
  answer_.retry_after = FederationResponseRetryAfter(response);
  answer_.chunked = response.HasHeader("Transfer-Encoding") &&
                    StringUtil::Contains(StringUtil::Lower(response.GetHeaderValue("Transfer-Encoding")), "chunked");
  answer_.content_length = DeclaredContentLength(response);
  if (response.HasHeader("Content-Range")) {
    int64_t declared_total = -1;
    FederationParseContentRange(response.GetHeaderValue("Content-Range"), answer_.content_range_start, declared_total);
    if (declared_total >= 0) {
      answer_.content_length = declared_total;
    } else if (answer_.content_length >= 0 && answer_.content_range_start >= 0) {
      answer_.content_length += answer_.content_range_start;
    }
  }
  const bool success = IsHttpSuccess(answer_.status);
  if (success && queue_.TotalBytes() != offset) {
    answer_.replay_refused = true;
    return false;
  }
  if (success && offset > 0 && (answer_.status != 206 || answer_.content_range_start != NumericCast<int64_t>(offset))) {
    answer_.range_refused = true;
    return false;
  }
  return true;
}

bool FederationHttpStream::AcceptResponseBody(const_data_ptr_t data, idx_t data_length) {
  if (answer_.range_refused) {
    return false;
  }
  if (IsHttpSuccess(answer_.status)) {
    return queue_.Push(const_char_ptr_cast(data), data_length);
  }
  return AppendErrorBody(const_char_ptr_cast(data), data_length);
}

FederationFailure FederationHttpStream::RefusedRange(idx_t offset) {
  return {
      FederationOperation::RESULT,
      StringUtil::Format(
          "the source at %s stopped mid-stream after %llu of %lld bytes, and the request to carry on from byte %llu "
          "was answered with HTTP %d and Content-Range '%s' rather than a 206 starting there, so the result is "
          "incomplete",
          endpoint_, static_cast<unsigned long long>(offset), (long long)stream_total_bytes_,
          static_cast<unsigned long long>(offset), answer_.status,
          answer_.content_range_start >= 0 ? to_string(answer_.content_range_start) : "absent")};
}

FederationFailure FederationHttpStream::RefusedReplay(idx_t offset, bool& resumable) {
  resumable = CanResume();
  return {
      FederationOperation::RESULT,
      StringUtil::Format("the source at %s answered the read at byte %llu with a fresh HTTP %d after %llu bytes had "
                         "already been queued, so its body was not appended and the result is incomplete",
                         endpoint_, static_cast<unsigned long long>(offset), answer_.status,
                         static_cast<unsigned long long>(queue_.TotalBytes()))};
}

FederationFailure FederationHttpStream::ExplainTransportError(const HTTPResponse& response, idx_t offset,
                                                              bool& resumable) {
  if (queue_.WasCancelled()) {
    return {};
  }
  if (answer_.status == -1 && response.status != HTTPStatusCode::INVALID) {
    answer_.status = static_cast<int>(response.status);
  }
  NoteReplayable(offset);
  if (answer_.replayable || answer_.error_body_truncated || answer_.status >= 300) {
    return StatusErrorMessage();
  }
  resumable = CanResume();
  return {
      FederationOperation::RESULT,
      StringUtil::Format("the source at %s stopped mid-stream after %llu bytes with %s, so the result is incomplete",
                         endpoint_, static_cast<unsigned long long>(queue_.TotalBytes()), response.GetRequestError())};
}

FederationFailure FederationHttpStream::ExplainResponse(const HTTPResponse& response, idx_t offset) {
  const auto status = static_cast<int>(response.status);
  if (!IsHttpSuccess(status)) {
    answer_.status = status;
    if (answer_.error_body.empty() && !response.body.empty()) {
      AppendErrorBody(response.body.c_str(), NumericCast<idx_t>(response.body.size()));
    }
    NoteReplayable(offset);
    return StatusErrorMessage();
  }
  if (stream_total_bytes_ >= 0 && NumericCast<idx_t>(stream_total_bytes_) != queue_.TotalBytes()) {
    return {
        FederationOperation::RESULT,
        StringUtil::Format(
            "the source at %s declared %lld bytes in its Content-Length but %llu arrived, so the result is incomplete",
            endpoint_, (long long)stream_total_bytes_, static_cast<unsigned long long>(queue_.TotalBytes()))};
  }
  if (stream_total_bytes_ < 0 && !length_optional_) {
    return {FederationOperation::RESULT,
            StringUtil::Format("the source at %s framed its response with no Content-Length this extension could "
                               "read%s, so a truncated result cannot be told from a complete one",
                               endpoint_,
                               answer_.chunked ? ", answering Transfer-Encoding chunked, which carries no total" : "")};
  }
  return {};
}

void FederationHttpStream::EmitRedactedRequestTrace(const HTTPResponse* response, const string& thrown_error) {
  if (!request_logger_ || !request_logger_->ShouldLog(FederationLogTypeName(), FederationLogType::LEVEL)) {
    return;
  }
  const auto elapsed_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - request_start_).count();
  int status = thrown_error.empty() ? answer_.status : -1;
  const string reason = (thrown_error.empty() && response) ? response->reason : string();
  string error;
  if (!thrown_error.empty()) {
    error = thrown_error;
  } else if (response) {
    error = response->HasRequestError() ? response->GetRequestError() : string();
  } else {
    error = "did not answer";
    status = -1;
  }
  const auto line = FederationSanitizedRequestTrace(
      "GET", get_url_, status, reason, error, static_cast<long long>(elapsed_ms), answer_.request_id, get_headers_);
  request_logger_->WriteLog(FederationLogTypeName(), FederationLogType::LEVEL, line);
}

bool FederationHttpStream::SleepBeforeThrottleReplay(idx_t replay) {
  const auto delay = FederationRetryDelayMs(*context_, StreamReplayPolicy(), replay, answer_.retry_after);
  const auto now = clock_->Now();
  if (replay == 1) {
    replay_started_ = now;
    resumes_++;
  }
  const auto until = MaxValue(MinValue(now + std::chrono::milliseconds(delay), ReplayDeadline()), now);
  FEDERATION_TRANSPORT_LOG(
      TraceLogger(), "[fedstream] replaying a %s read at byte %llu in %llu ms (HTTP %d, replay %llu)",
      Throttled() ? "throttled" : "failed", (unsigned long long)queue_.TotalBytes(),
      (unsigned long long)std::chrono::duration_cast<std::chrono::milliseconds>(until - now).count(), answer_.status,
      (unsigned long long)replay);
  for (auto at = now; at < until && !queue_.WasCancelled(); at = clock_->Now()) {
    CheckInterruptOnReaderThread();
    queue_.NoteSourceAlive();
    clock_->SleepUntil(MinValue(at + std::chrono::milliseconds(FEDERATION_RETRY_NAP_MS), until));
  }
  return !queue_.WasCancelled();
}

FederationClock::TimePoint FederationHttpStream::ReplayDeadline() const {
  return replay_started_ + std::chrono::milliseconds(THROTTLE_REPLAY_BUDGET_MS);
}

bool FederationHttpStream::MayReplay(idx_t replays, idx_t fault_replays) const {
  if (replays == 0) {
    return resumes_ < MAX_RESUMES;
  }
  const auto floor = std::chrono::milliseconds(FederationRetryAfterMs(answer_.retry_after, THROTTLE_BACKOFF_CAP_MS));
  return clock_->Now() + floor < ReplayDeadline() && (Throttled() || fault_replays < SERVICE_FAULT_REPLAYS);
}

bool FederationHttpStream::TryRecover() {
  if (recovered_ || !recover_ || !IsHttpClientError(answer_.status)) {
    return false;
  }
  recovered_ = recover_(answer_.AsResult());
  return recovered_;
}

FederationFailure FederationHttpStream::AbandonedMessage(FederationFailure failure, idx_t throttle_replays) const {
  if (answer_.replayable && throttle_replays == 0) {
    return AbandonedAtReopenCeiling(std::move(failure), resumes_);
  }
  if (throttle_replays == 0) {
    return failure;
  }
  const auto spent = std::chrono::duration<double>(clock_->Now() - replay_started_).count();
  failure.detail = FederationFollowedBy(
      failure.detail,
      StringUtil::Format(" The read was replayed %llu times over %.1f s and the source kept %s, so it was abandoned.",
                         static_cast<unsigned long long>(throttle_replays), spent,
                         Throttled() ? "throttling it" : "failing"));
  return failure;
}

FederationFailure FederationHttpStream::AbandonReason(FederationFailure failure, bool resumable, idx_t barren,
                                                      idx_t throttle_replays) const {
  if (!resumable) {
    return AbandonedMessage(std::move(failure), throttle_replays);
  }
  if (barren > MAX_BARREN_RESUMES) {
    failure.detail = FederationFollowedBy(
        failure.detail,
        StringUtil::Format(" The read was reopened from byte %llu %llu times running and the source delivered nothing "
                           "further each time, so it was abandoned.",
                           static_cast<unsigned long long>(queue_.TotalBytes()),
                           static_cast<unsigned long long>(barren)));
    return failure;
  }
  if (resumes_ >= MAX_RESUMES) {
    return AbandonedAtReopenCeiling(std::move(failure), resumes_);
  }
  return {};
}

bool FederationHttpStream::WaitForRoom() {
  return queue_.WaitForRoom([this] { CheckInterruptOnReaderThread(); });
}

void FederationHttpStream::BeginNextAttempt() {
  request_start_ = std::chrono::steady_clock::now();
  CheckInterruptOnReaderThread();
  if (sign_) {
    get_headers_ = sign_();
  }
}

void FederationHttpStream::NoteResume() {
  resumes_++;
  FEDERATION_TRANSPORT_LOG(TraceLogger(), "[fedstream] reopening at byte %llu of %lld (resume %llu)",
                           (unsigned long long)queue_.TotalBytes(), (long long)stream_total_bytes_,
                           (unsigned long long)resumes_);
}

bool FederationHttpStream::ReopenAfterFailure(FederationFailure failure, bool resumable, bool progressed, idx_t& barren,
                                              idx_t& throttle_replays, idx_t& fault_replays) {
  if (progressed) {
    throttle_replays = 0;
    fault_replays = 0;
    recovered_ = false;
  }
  if (answer_.replayable && MayReplay(throttle_replays, fault_replays)) {
    throttle_replays++;
    if (!Throttled()) {
      fault_replays++;
    }
    if (!SleepBeforeThrottleReplay(throttle_replays)) {
      return false;
    }
  } else if (resumes_ < MAX_RESUMES && TryRecover()) {
    if (!WaitForRoom()) {
      return false;
    }
    resumes_++;
  } else {
    barren = progressed ? 0 : barren + 1;
    auto abandon = AbandonReason(std::move(failure), resumable, barren, throttle_replays);
    if (!abandon.Empty()) {
      queue_.SetError(abandon);
      return false;
    }
    if (!WaitForRoom()) {
      return false;
    }
    NoteResume();
  }
  BeginNextAttempt();
  return true;
}

void FederationHttpStream::RunSignedGetRequest() {
  try {
    idx_t barren = 0;
    idx_t throttle_replays = 0;
    idx_t fault_replays = 0;
    bool more = !queue_.WasCancelled();
    for (idx_t attempt = 0; more; attempt++) {
      const auto before = queue_.TotalBytes();
      bool resumable = false;
      bool finished = false;
      auto failure = RunSignedGetAttempt(before, attempt > 0, resumable, finished);
      more = !finished && ReopenAfterFailure(std::move(failure), resumable, queue_.TotalBytes() > before, barren,
                                             throttle_replays, fault_replays);
    }
  } catch (...) {
    queue_.SetError(std::current_exception());
  }
  queue_.SetDone();
}

}
