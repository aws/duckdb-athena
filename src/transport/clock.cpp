// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "transport/clock.hpp"

#include <thread>

#include "duckdb/main/database.hpp"

namespace duckdb {

shared_ptr<FederationClock> FederationClock::Get(DatabaseInstance& db) {
  auto clock = db.GetObjectCache().Get<FederationClock>(ObjectType());
  return clock ? clock : System();
}

shared_ptr<FederationClock> FederationClock::System() {
  static auto clock = make_shared_ptr<FederationClock>();
  return clock;
}

FederationClock::TimePoint FederationClock::Now() const { return std::chrono::steady_clock::now(); }

void FederationClock::SleepUntil(TimePoint until) { std::this_thread::sleep_until(until); }

bool FederationClock::TryLockFor(std::timed_mutex& lock, Duration duration) { return lock.try_lock_for(duration); }

void FederationClock::WaitFor(std::condition_variable& cv, std::unique_lock<std::mutex>& lock, Duration duration) {
  cv.wait_for(lock, duration);
}

}
