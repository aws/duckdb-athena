// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "transport/chunk_queue.hpp"

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <random>
#include <string>

#include "diagnostics/log.hpp"
#include "diagnostics/log_redaction.hpp"
#include "duckdb/common/http_util.hpp"
#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/common/random_engine.hpp"
#include "duckdb/main/database.hpp"
#include "settings/settings.hpp"
#include "transport/http_stream.hpp"
#include "transport/http_transport.hpp"

namespace duckdb {

bool HttpChunkQueue::Push(const char* data, idx_t len) {
  if (len == 0) {
    return true;
  }
  unique_lock<mutex> guard(lock_);
  cv_.wait(guard, [&] { return cancelled_ || consumer_finished_ || queued_bytes_ < max_bytes_; });
  if (cancelled_) {
    return false;
  }
  total_bytes_ += len;
  if (max_total_bytes_ > 0 && total_bytes_ > max_total_bytes_) {
    SetErrorLocked(
        {FederationOperation::RESULT,
         StringUtil::Format(
             "the fragment exceeded %llu bytes from the source and was aborted by "
             "athena_max_fragment_bytes, "
             "a per-fragment volume limit separate from the %llu bytes of transport memory in flight. Raise or disable "
             "the setting if the result is legitimate, or bound the query's run time with max_execution_time.",
             static_cast<unsigned long long>(max_total_bytes_), static_cast<unsigned long long>(max_bytes_))});
    cancelled_ = true;
    cv_.notify_all();
    return false;
  }
  last_progress_ = clock_->Now();
  if (consumer_finished_) {
    return true;
  }
  chunks_.emplace_back(data, len);
  queued_bytes_ += len;
  if (queued_bytes_ > peak_queued_bytes_) {
    peak_queued_bytes_ = queued_bytes_;
  }
  cv_.notify_all();
  return true;
}

bool HttpChunkQueue::WaitUntil(unique_lock<mutex>& guard, const InterruptCheck& check,
                               const std::function<bool()>& ready, const char* phase) {
  const auto began = clock_->Now();
  while (!ready()) {
    if (check) {
      check();
    }
    clock_->WaitFor(cv_, guard, std::chrono::milliseconds(INTERRUPT_POLL_MS));
    if (ready() || stall_ms_ == 0) {
      continue;
    }
    const auto from = last_progress_ > began ? last_progress_ : began;
    const auto since = clock_->Now() - from;
    if (std::chrono::duration_cast<std::chrono::milliseconds>(since).count() < NumericCast<int64_t>(stall_ms_)) {
      continue;
    }
    SetErrorLocked({FederationOperation::RESULT,
                    StringUtil::Format("the source sent nothing for %llu s while %s, so the fragment was abandoned by "
                                       "athena_stream_stall_seconds after %llu bytes had arrived",
                                       static_cast<unsigned long long>(stall_ms_ / 1000), phase,
                                       static_cast<unsigned long long>(total_bytes_))});
    cancelled_ = true;
    cv_.notify_all();
    return false;
  }
  return true;
}

void HttpChunkQueue::WaitForBatch(unique_lock<mutex>& guard, const InterruptCheck& check) {
  std::function<bool()> ready = [&] { return !chunks_.empty() || done_ || failed_ || cancelled_; };
  WaitUntil(guard, check, ready, "waiting for the next batch");
  if (failed_) {
    ThrowErrorLocked(guard);
  }
}

idx_t HttpChunkQueue::Available(const InterruptCheck& check) {
  unique_lock<mutex> guard(lock_);
  WaitForBatch(guard, check);
  return queued_bytes_;
}

idx_t HttpChunkQueue::Pop(char* out, idx_t len, const InterruptCheck& check) {
  unique_lock<mutex> guard(lock_);
  idx_t copied = 0;

  while (copied < len) {
    WaitForBatch(guard, check);
    if (chunks_.empty()) {
      break;
    }

    while (copied < len && !chunks_.empty()) {
      auto& front = chunks_.front();
      const idx_t available = front.size() - head_offset_;
      const idx_t take = MinValue<idx_t>(available, len - copied);
      memcpy(out + copied, front.data() + head_offset_, take);
      copied += take;
      head_offset_ += take;
      queued_bytes_ -= take;
      if (head_offset_ == front.size()) {
        chunks_.pop_front();
        head_offset_ = 0;
      }
    }
    cv_.notify_all();
  }
  return copied;
}

void HttpChunkQueue::SetDone() {
  lock_guard<mutex> guard(lock_);
  done_ = true;
  cv_.notify_all();
}

void HttpChunkQueue::SetError(const FederationFailure& failure) {
  lock_guard<mutex> guard(lock_);
  SetErrorLocked(failure);
  done_ = true;
  cv_.notify_all();
}

void HttpChunkQueue::SetErrorLocked(const FederationFailure& failure) {
  if (!failed_) {
    failed_ = true;
    captured_ = std::make_exception_ptr(FederationError<IOException>(failure));
  }
}

void HttpChunkQueue::SetError(std::exception_ptr captured) {
  lock_guard<mutex> guard(lock_);
  if (!failed_) {
    failed_ = true;
    captured_ = std::move(captured);
  }
  done_ = true;
  cv_.notify_all();
}

void HttpChunkQueue::ThrowErrorLocked(unique_lock<mutex>& guard) {
  auto captured = captured_;
  guard.unlock();
  FederationRethrowCaptured(captured);
}

void HttpChunkQueue::Cancel() {
  lock_guard<mutex> guard(lock_);
  cancelled_ = true;
  done_ = true;
  cv_.notify_all();
}

void HttpChunkQueue::RaiseMaxBytes(idx_t max_bytes) {
  lock_guard<mutex> guard(lock_);
  if (max_bytes <= max_bytes_) {
    return;
  }
  max_bytes_ = max_bytes;
  cv_.notify_all();
}

void HttpChunkQueue::FinishConsuming() {
  lock_guard<mutex> guard(lock_);
  consumer_finished_ = true;
  chunks_.clear();
  head_offset_ = 0;
  queued_bytes_ = 0;
  cv_.notify_all();
}

void HttpChunkQueue::WaitForCompletion(const InterruptCheck& check) {
  unique_lock<mutex> guard(lock_);
  std::function<bool()> ready = [&] { return done_; };
  WaitUntil(guard, check, ready, "waiting for the response to be terminated");
  if (failed_) {
    ThrowErrorLocked(guard);
  }
}

bool HttpChunkQueue::WaitForRoom(const InterruptCheck& check) {
  unique_lock<mutex> guard(lock_);
  while (!cancelled_ && !consumer_finished_ && queued_bytes_ >= max_bytes_) {
    if (check) {
      check();
    }
    clock_->WaitFor(cv_, guard, std::chrono::milliseconds(INTERRUPT_POLL_MS));
  }
  return !cancelled_;
}

string HttpChunkQueue::Error() {
  lock_guard<mutex> guard(lock_);
  return failed_ ? FederationCapturedMessage(captured_) : string();
}

bool HttpChunkQueue::WasCancelled() {
  lock_guard<mutex> guard(lock_);
  return cancelled_;
}

idx_t HttpChunkQueue::PeakQueuedBytes() const {
  lock_guard<mutex> guard(const_cast<mutex&>(lock_));
  return peak_queued_bytes_;
}

idx_t HttpChunkQueue::TotalBytes() const {
  lock_guard<mutex> guard(const_cast<mutex&>(lock_));
  return total_bytes_;
}

void HttpChunkQueue::NoteSourceAlive() {
  lock_guard<mutex> guard(lock_);
  last_progress_ = clock_->Now();
}

}
