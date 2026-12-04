// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <algorithm>
#include <atomic>
#include <functional>
#include <vector>

#include "transport/clock.hpp"

namespace fedtest {

class TestClock final : public duckdb::FederationClock {
 public:
  TimePoint Now() const override { return epoch_ + Duration(elapsed_ms_.load()); }

  void Advance(Duration duration) { elapsed_ms_.fetch_add(duration.count()); }

  void SleepUntil(TimePoint until) override {
    const auto duration = std::chrono::duration_cast<Duration>(until - Now());
    {
      std::lock_guard<std::mutex> guard(lock_);
      sleeps_.push_back(std::max<int64_t>(0, duration.count()));
    }
    const auto target = std::chrono::duration_cast<Duration>(until - epoch_).count();
    auto elapsed = elapsed_ms_.load();
    while (elapsed < target && !elapsed_ms_.compare_exchange_weak(elapsed, target)) {
    }
    if (on_sleep) {
      on_sleep(duration);
    }
  }

  bool TryLockFor(std::timed_mutex& lock, Duration duration) override {
    if (lock.try_lock()) {
      return true;
    }
    return on_lock ? on_lock(lock) : FederationClock::TryLockFor(lock, duration);
  }

  void WaitFor(std::condition_variable& cv, std::unique_lock<std::mutex>& lock, Duration duration) override {
    if (!on_wait) {
      FederationClock::WaitFor(cv, lock, duration);
      return;
    }
    lock.unlock();
    try {
      on_wait(duration);
    } catch (...) {
      lock.lock();
      throw;
    }
    lock.lock();
  }

  std::vector<int64_t> Sleeps() const {
    std::lock_guard<std::mutex> guard(lock_);
    return sleeps_;
  }

  std::function<void(Duration)> on_sleep;
  std::function<bool(std::timed_mutex&)> on_lock;
  std::function<void(Duration)> on_wait;

 private:
  const TimePoint epoch_ = std::chrono::steady_clock::now();
  std::atomic<int64_t> elapsed_ms_{0};
  mutable std::mutex lock_;
  std::vector<int64_t> sleeps_;
};

}
