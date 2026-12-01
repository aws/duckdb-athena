// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <chrono>
#include <functional>
#include <thread>

#include "diagnostics/failure.hpp"
#include "duckdb.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/main/client_context.hpp"
#include "transport/chunk_queue.hpp"
#include "transport/http_transport.hpp"

namespace duckdb {

class Logger;
struct HTTPParams;
struct HTTPResponse;

string FederationSanitizeDiagnostic(const string& raw);

string FederationSanitizeField(const string& raw);

string FederationBodyExcerpt(const string& body);

string FederationSanitizedRequestTrace(const char* method, const string& url, int status, const string& reason,
                                       const string& error, long long elapsed_ms, const string& request_id,
                                       const std::vector<std::pair<std::string, std::string>>& headers);

enum class FederationInterrupt : uint8_t { NONE, USER, DEADLINE };

FederationInterrupt FederationCheckInterrupt(optional_ptr<ClientContext> context);

void FederationThrowInterrupt(FederationInterrupt kind);

void FederationThrowIfInterrupted(optional_ptr<ClientContext> context);

struct FederationSignedGetRequest {
  string url;
  vector<pair<string, string>> headers;
  unique_ptr<FederationHttpTransport> params;
  string label;
  std::function<FederationFailure(const FederationHttpResult& answer)> describe_error;
  std::function<vector<pair<string, string>>()> sign;
  std::function<bool(const FederationHttpResult& answer)> recover;
  bool length_optional = false;
};

class FederationHttpStream {
 public:
  FederationHttpStream(ClientContext& context, FederationSignedGetRequest request, idx_t queue_max_bytes);
  ~FederationHttpStream();

  void Start();

  void Abort();
  void DetachMetrics();
  void FlushMetrics();

  bool WasInterrupted() const;

  void RethrowInterrupt() const;

  void ThrowIfInterrupted() { CheckInterrupt(); }

  void RaiseQueueBound(idx_t max_bytes) { queue_.RaiseMaxBytes(max_bytes); }

  Logger* TraceLogger() const { return request_logger_.get(); }

  FederationHttpStream(const FederationHttpStream&) = delete;
  FederationHttpStream& operator=(const FederationHttpStream&) = delete;

  static constexpr idx_t MAX_ERROR_BODY_BYTES = 8192;
  static constexpr idx_t MAX_FIELD_BYTES = 256;

  idx_t Read(char* out, idx_t len);

  idx_t Available() {
    return queue_.Available([this] { CheckInterrupt(); });
  }

  void VerifyComplete();

  idx_t BytesRead() const;

  idx_t PeakQueuedBytes() const { return queue_.PeakQueuedBytes(); }

  static constexpr idx_t DEFAULT_SOCKET_READ_TIMEOUT_SECONDS = 300;

  static constexpr idx_t SIGNED_GET_SOCKET_MARGIN_SECONDS = 2;

  static constexpr idx_t MAX_BARREN_RESUMES = 3;

  static constexpr idx_t MAX_RESUMES = 64;

  static constexpr idx_t SERVICE_FAULT_REPLAYS = 5;
  static constexpr idx_t THROTTLE_BACKOFF_BASE_MS = 100;
  static constexpr idx_t THROTTLE_BACKOFF_CAP_MS = 10000;
  static constexpr idx_t THROTTLE_REPLAY_BUDGET_MS = 30000;

 private:
  void RunSignedGetRequest();

  FederationFailure RunSignedGetAttempt(idx_t offset, bool resend, bool& resumable, bool& finished);

  unique_ptr<HTTPResponse> SendAttempt(idx_t offset);

  bool AcceptResponseHeaders(const HTTPResponse& response, idx_t offset, bool engine_replayed);

  bool AcceptResponseBody(const_data_ptr_t data, idx_t data_length);

  FederationFailure RefusedRange(idx_t offset);

  FederationFailure RefusedReplay(idx_t offset, bool& resumable);

  FederationFailure ExplainTransportError(const HTTPResponse& response, idx_t offset, bool& resumable);

  FederationFailure ExplainResponse(const HTTPResponse& response, idx_t offset);

  FederationFailure AbandonedMessage(FederationFailure failure, idx_t throttle_replays) const;

  FederationFailure AbandonReason(FederationFailure failure, bool resumable, idx_t barren,
                                  idx_t throttle_replays) const;

  bool ReopenAfterFailure(FederationFailure failure, bool resumable, bool progressed, idx_t& barren,
                          idx_t& throttle_replays, idx_t& fault_replays);

  bool WaitForRoom();

  void BeginNextAttempt();

  void NoteResume();

  bool SleepBeforeThrottleReplay(idx_t replay);

  FederationClock::TimePoint ReplayDeadline() const;

  bool MayReplay(idx_t replays, idx_t fault_replays) const;

  bool TryRecover();

  void NoteReplayable(idx_t offset);

  void FlushMetricsLocked();
  bool MetricsPending() const;

  bool CanResume() const;

  bool Throttled() const;

  void EmitRedactedRequestTrace(const HTTPResponse* response, const string& thrown_error = "");

  void TraceRead(Logger* logger, idx_t len, idx_t got);

  void CheckInterrupt();

  void CheckInterruptOnReaderThread();

  void RaiseInterrupt(FederationInterrupt kind);

  bool AppendErrorBody(const char* data, idx_t len);

  FederationFailure StatusErrorMessage() const;

  optional_ptr<ClientContext> context_;
  shared_ptr<FederationClock> clock_;

  bool length_optional_ = false;

  string endpoint_;
  string get_url_;
  vector<pair<string, string>> get_headers_;
  shared_ptr<Logger> request_logger_;
  std::chrono::steady_clock::time_point request_start_;
  std::function<FederationFailure(const FederationHttpResult&)> describe_error_;
  std::function<vector<pair<string, string>>()> sign_;
  std::function<bool(const FederationHttpResult&)> recover_;
  idx_t stall_seconds_;
  optional_idx query_deadline_;
  HttpChunkQueue queue_;

  struct SignedGetAnswer {
    int status = -1;
    string request_id;
    string date;
    string error_type;
    string error_body;
    bool error_body_truncated = false;
    bool chunked = false;
    int64_t content_length = -1;
    int64_t content_range_start = -1;
    bool range_refused = false;
    bool replay_refused = false;
    bool replayable = false;
    bool engine_replayed = false;
    string retry_after;

    FederationHttpResult AsResult() const;
  };
  SignedGetAnswer answer_;
  int64_t stream_total_bytes_ = -1;
  FederationClock::TimePoint replay_started_;
  idx_t resumes_ = 0;
  bool recovered_ = false;

  atomic<FederationInterrupt> interrupt_{FederationInterrupt::NONE};

  unique_ptr<FederationHttpTransport> params_;

  std::thread worker_;
  atomic<idx_t> bytes_read_{0};
  static constexpr idx_t RESEND_COUNT_UNIT = idx_t(1) << 32;
  atomic<idx_t> metric_counts_{0};
  atomic<idx_t> metric_elapsed_ns_{0};
  mutex metrics_lock_;
  bool metrics_live_ = true;
};

}
