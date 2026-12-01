// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <chrono>
#include <condition_variable>
#include <deque>
#include <exception>
#include <functional>
#include <thread>

#include "diagnostics/failure.hpp"
#include "duckdb.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/main/client_context.hpp"
#include "transport/clock.hpp"

namespace duckdb {

class HttpChunkQueue {
 public:
  HttpChunkQueue(idx_t max_bytes, idx_t max_total_bytes, idx_t stall_ms,
                 shared_ptr<FederationClock> clock = FederationClock::System())
      : max_bytes_(max_bytes),
        max_total_bytes_(max_total_bytes),
        stall_ms_(stall_ms),
        clock_(std::move(clock)),
        last_progress_(clock_->Now()) {}

  static constexpr idx_t DEFAULT_MAX_TOTAL_BYTES = 64ULL * 1024 * 1024 * 1024;

  static constexpr idx_t DEFAULT_STALL_SECONDS = 300;

  static constexpr int64_t INTERRUPT_POLL_MS = 200;

  using InterruptCheck = std::function<void()>;

  bool Push(const char* data, idx_t len);

  void NoteSourceAlive();

  idx_t Pop(char* out, idx_t len, const InterruptCheck& check);

  idx_t Available(const InterruptCheck& check);

  void SetDone();

  void SetError(const FederationFailure& failure);

  void SetError(std::exception_ptr captured);

  void Cancel();

  void RaiseMaxBytes(idx_t max_bytes);

  void FinishConsuming();

  void WaitForCompletion(const InterruptCheck& check);

  bool WaitForRoom(const InterruptCheck& check);

  string Error();

  bool WasCancelled();

  idx_t PeakQueuedBytes() const;

  idx_t TotalBytes() const;

 private:
  void WaitForBatch(unique_lock<mutex>& guard, const InterruptCheck& check);

  bool WaitUntil(unique_lock<mutex>& guard, const InterruptCheck& check, const std::function<bool()>& ready,
                 const char* phase);

  [[noreturn]] void ThrowErrorLocked(unique_lock<mutex>& guard);

  void SetErrorLocked(const FederationFailure& failure);

  mutex lock_;
  std::condition_variable cv_;
  std::deque<string> chunks_;
  idx_t head_offset_ = 0;
  idx_t queued_bytes_ = 0;
  idx_t peak_queued_bytes_ = 0;
  idx_t max_bytes_;
  idx_t total_bytes_ = 0;
  idx_t max_total_bytes_;
  idx_t stall_ms_;
  shared_ptr<FederationClock> clock_;
  std::chrono::steady_clock::time_point last_progress_;
  bool done_ = false;
  bool cancelled_ = false;
  bool consumer_finished_ = false;
  bool failed_ = false;
  std::exception_ptr captured_;
};

}
