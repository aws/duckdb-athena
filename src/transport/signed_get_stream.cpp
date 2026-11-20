// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <chrono>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <random>
#include <string>

#include "diagnostics/log.hpp"
#include "diagnostics/log_redaction.hpp"
#include "duckdb/common/http_util.hpp"
#include "duckdb/common/random_engine.hpp"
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

static bool ThrottleAnswer(int status, const string& body) {
  return status == 429 || status == 503 || body.find("TooManyRequestsException") != string::npos ||
         body.find("ThrottlingException") != string::npos;
}

static bool ServiceFaultAnswer(int status, const string& body) {
  return status / 100 == 5 && FederationRetryableStatus(status) &&
         (FederationSanitizeDiagnostic(body).empty() || body.find("INTERNAL_ERROR_SERVICE") != string::npos);
}

bool FederationHttpStream::Throttled() const { return ThrottleAnswer(status_, error_body_); }

void FederationHttpStream::NoteReplayable(idx_t offset) {
  replayable_ =
      (Throttled() || ServiceFaultAnswer(status_, error_body_)) && queue_.TotalBytes() == offset && !engine_replayed_;
}

bool FederationHttpStream::CanResume() const {
  return stream_total_bytes_ >= 0 && queue_.TotalBytes() > 0 &&
         queue_.TotalBytes() < NumericCast<idx_t>(stream_total_bytes_);
}

void FederationHttpStream::ResetPerResponseState() {
  content_length_ = -1;
  content_range_start_ = -1;
  range_refused_ = false;
  replay_refused_ = false;
  error_body_.clear();
  error_body_truncated_ = false;
  date_.clear();
}

FederationFailure FederationHttpStream::RunSignedGetAttempt(idx_t offset, bool& resumable, bool& finished) {
  resumable = false;
  finished = false;
  status_ = -1;
  request_id_.clear();
  chunked_ = false;
  has_content_length_ = false;
  replayable_ = false;
  engine_replayed_ = false;
  throttle_retry_after_ms_ = 0;
  ResetPerResponseState();
  auto response = SendAttempt(offset);
  FEDERATION_TRANSPORT_LOG(
      TraceLogger(),
      "[fedstream] signed GET done offset=%llu res=%d status=%d content_length=%lld range_start=%lld "
      "received=%llu",
      (unsigned long long)offset, (int)!!response, status_, (long long)content_length_, (long long)content_range_start_,
      (unsigned long long)queue_.TotalBytes());
  if (offset == 0) {
    EmitRedactedRequestTrace(response.get());
  }
  if (range_refused_) {
    return RefusedRange(offset);
  }
  if (offset == 0) {
    stream_total_bytes_ = content_length_;
  }
  if (replay_refused_) {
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
  GetRequestInfo request(
      get_url_, request_headers, params_->Parameters(),
      [this, offset](const HTTPResponse& response) { return AcceptResponseHeaders(response, offset); },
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

bool FederationHttpStream::AcceptResponseHeaders(const HTTPResponse& response, idx_t offset) {
  engine_replayed_ = status_ != -1;
  status_ = static_cast<int>(response.status);
  ResetPerResponseState();
  date_ = FederationResponseDate(response);
  request_id_ = FederationResponseRequestId(response);
  throttle_retry_after_ms_ = FederationRetryAfterMs(
      response.HasHeader("Retry-After") ? response.GetHeaderValue("Retry-After") : string(), THROTTLE_BACKOFF_CAP_MS);
  chunked_ = response.HasHeader("Transfer-Encoding") &&
             StringUtil::Contains(StringUtil::Lower(response.GetHeaderValue("Transfer-Encoding")), "chunked");
  has_content_length_ = response.HasHeader("Content-Length");
  if (has_content_length_) {
    try {
      size_t consumed = 0;
      const auto declared = response.GetHeaderValue("Content-Length");
      content_length_ = std::stoll(declared, &consumed);
      if (consumed != declared.size()) {
        content_length_ = -1;
      }
    } catch (std::exception&) {
      content_length_ = -1;
    }
  }
  if (response.HasHeader("Content-Range")) {
    int64_t declared_total = -1;
    FederationParseContentRange(response.GetHeaderValue("Content-Range"), content_range_start_, declared_total);
    if (declared_total >= 0) {
      content_length_ = declared_total;
    } else if (content_length_ >= 0 && content_range_start_ >= 0) {
      content_length_ += content_range_start_;
    }
  }
  const bool success = status_ >= 200 && status_ < 300;
  if (success && queue_.TotalBytes() != offset) {
    replay_refused_ = true;
    return false;
  }
  if (success && offset > 0 && (status_ != 206 || content_range_start_ != NumericCast<int64_t>(offset))) {
    range_refused_ = true;
    return false;
  }
  return true;
}

bool FederationHttpStream::AcceptResponseBody(const_data_ptr_t data, idx_t data_length) {
  if (range_refused_) {
    return false;
  }
  if (status_ >= 200 && status_ < 300) {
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
          static_cast<unsigned long long>(offset), status_,
          content_range_start_ >= 0 ? to_string(content_range_start_) : "absent")};
}

FederationFailure FederationHttpStream::RefusedReplay(idx_t offset, bool& resumable) {
  resumable = CanResume();
  return {
      FederationOperation::RESULT,
      StringUtil::Format("the source at %s answered the read at byte %llu with a fresh HTTP %d after %llu bytes had "
                         "already been queued, so its body was not appended and the result is incomplete",
                         endpoint_, static_cast<unsigned long long>(offset), status_,
                         static_cast<unsigned long long>(queue_.TotalBytes()))};
}

FederationFailure FederationHttpStream::ExplainTransportError(const HTTPResponse& response, idx_t offset,
                                                              bool& resumable) {
  if (queue_.WasCancelled()) {
    if (queue_.Error().empty()) {
      queue_.Cancel();
    }
    return {};
  }
  if (status_ == -1 && response.status != HTTPStatusCode::INVALID) {
    status_ = static_cast<int>(response.status);
  }
  NoteReplayable(offset);
  if (replayable_ || error_body_truncated_ || status_ >= 300) {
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
  if (status < 200 || status >= 300) {
    status_ = status;
    if (error_body_.empty() && !response.body.empty()) {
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
    return {
        FederationOperation::RESULT,
        StringUtil::Format("the source at %s framed its response with no Content-Length this extension could "
                           "read%s, so a truncated result cannot be told from a complete one",
                           endpoint_, chunked_ ? ", answering Transfer-Encoding chunked, which carries no total" : "")};
  }
  return {};
}

void FederationHttpStream::EmitRedactedRequestTrace(const HTTPResponse* response, const string& thrown_error) {
  if (!request_logger_ || !request_logger_->ShouldLog(FederationLogTypeName(), FederationLogType::LEVEL)) {
    return;
  }
  const auto elapsed_ms =
      std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - request_start_).count();
  int status = thrown_error.empty() ? status_ : -1;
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
  const auto status_text = FederationRequestStatusText(status, reason, error);
  const auto line = FederationRequestTraceLine("GET", get_url_, status_text, static_cast<long long>(elapsed_ms),
                                               request_id_, get_headers_);
  request_logger_->WriteLog(FederationLogTypeName(), FederationLogType::LEVEL, line);
}

bool FederationHttpStream::SleepBeforeThrottleReplay(idx_t replay) {
  static constexpr idx_t BACKOFF_BASE_MS = 100;
  const auto base = MinValue<idx_t>(BACKOFF_BASE_MS << (replay - 1), THROTTLE_BACKOFF_CAP_MS);
  RandomEngine random;
  auto remaining = MaxValue<idx_t>(base - random.NextRandomInteger64() % (base / 2 + 1), throttle_retry_after_ms_);
  FEDERATION_TRANSPORT_LOG(
      TraceLogger(), "[fedstream] replaying a %s read at byte %llu in %llu ms (HTTP %d, replay %llu of %llu)",
      Throttled() ? "throttled" : "failed", (unsigned long long)queue_.TotalBytes(), (unsigned long long)remaining,
      status_, (unsigned long long)replay, (unsigned long long)SIGNED_GET_THROTTLE_REPLAYS);
  while (remaining > 0 && !queue_.WasCancelled()) {
    CheckInterruptOnReaderThread();
    queue_.NoteSourceAlive();
    const auto nap = MinValue<idx_t>(FEDERATION_RETRY_NAP_MS, remaining);
    clock_->SleepUntil(clock_->Now() + std::chrono::milliseconds(nap));
    remaining -= nap;
  }
  return !queue_.WasCancelled();
}

bool FederationHttpStream::TryRecover() {
  if (recovered_ || !recover_ || status_ < 400 || status_ >= 500) {
    return false;
  }
  FederationHttpResult answer;
  answer.status = status_;
  answer.body = error_body_;
  answer.date = date_;
  recovered_ = recover_(answer);
  return recovered_;
}

void FederationHttpStream::FinishAfterConsumerGaveUp() {
  if (queue_.Error().empty()) {
    queue_.Cancel();
  }
  queue_.SetDone();
}

FederationFailure FederationHttpStream::AbandonedMessage(FederationFailure failure, idx_t throttle_replays) const {
  if (replayable_ && resumes_ >= MAX_RESUMES && throttle_replays < SIGNED_GET_THROTTLE_REPLAYS) {
    return AbandonedAtReopenCeiling(std::move(failure), resumes_);
  }
  if (replayable_ || throttle_replays > 0) {
    failure.detail = FederationFollowedBy(
        failure.detail,
        StringUtil::Format(" The read was replayed %llu times and the source kept %s, so it was abandoned.",
                           static_cast<unsigned long long>(throttle_replays),
                           Throttled() ? "throttling it" : "failing"));
  }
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

void FederationHttpStream::BeginNextAttempt() { request_start_ = std::chrono::steady_clock::now(); }

void FederationHttpStream::NoteResume() {
  resumes_++;
  FEDERATION_TRANSPORT_LOG(TraceLogger(), "[fedstream] reopening at byte %llu of %lld (resume %llu)",
                           (unsigned long long)queue_.TotalBytes(), (long long)stream_total_bytes_,
                           (unsigned long long)resumes_);
}

void FederationHttpStream::RunSignedGetRequest() {
  try {
    if (queue_.WasCancelled()) {
      queue_.SetDone();
      return;
    }
    idx_t barren = 0;
    idx_t throttle_replays = 0;
    for (idx_t attempt = 0;; attempt++) {
      const auto before = queue_.TotalBytes();
      if (attempt > 0) {
        CheckInterruptOnReaderThread();
        if (sign_) {
          get_headers_ = sign_();
        }
      }
      bool resumable = false;
      bool finished = false;
      auto failure = RunSignedGetAttempt(before, resumable, finished);
      if (finished) {
        queue_.SetDone();
        return;
      }
      if (queue_.TotalBytes() > before) {
        throttle_replays = 0;
        recovered_ = false;
      }
      if (replayable_ && throttle_replays < SIGNED_GET_THROTTLE_REPLAYS && resumes_ < MAX_RESUMES) {
        throttle_replays++;
        resumes_++;
        if (!SleepBeforeThrottleReplay(throttle_replays)) {
          FinishAfterConsumerGaveUp();
          return;
        }
        BeginNextAttempt();
        continue;
      }
      if (resumes_ < MAX_RESUMES && TryRecover()) {
        if (!queue_.WaitForRoom([this] { CheckInterruptOnReaderThread(); })) {
          FinishAfterConsumerGaveUp();
          return;
        }
        resumes_++;
        BeginNextAttempt();
        continue;
      }
      barren = queue_.TotalBytes() > before ? 0 : barren + 1;
      auto abandon = AbandonReason(std::move(failure), resumable, barren, throttle_replays);
      if (!abandon.Empty()) {
        queue_.SetError(abandon);
        return;
      }
      if (!queue_.WaitForRoom([this] { CheckInterruptOnReaderThread(); })) {
        FinishAfterConsumerGaveUp();
        return;
      }
      NoteResume();
    }
  } catch (...) {
    queue_.SetError(std::current_exception());
  }
}

}
