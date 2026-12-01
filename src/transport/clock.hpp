// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <chrono>
#include <condition_variable>
#include <mutex>

#include "duckdb/storage/object_cache.hpp"

namespace duckdb {

class DatabaseInstance;

class FederationClock : public ObjectCacheEntry {
 public:
  using TimePoint = std::chrono::steady_clock::time_point;
  using Duration = std::chrono::milliseconds;

  static string ObjectType() { return "athena_clock"; }
  string GetObjectType() override { return ObjectType(); }
  optional_idx GetEstimatedCacheMemory() const override { return optional_idx(); }

  static shared_ptr<FederationClock> Get(DatabaseInstance& db);
  static shared_ptr<FederationClock> System();

  virtual TimePoint Now() const;
  virtual void SleepUntil(TimePoint until);
  virtual bool TryLockFor(std::timed_mutex& lock, Duration duration);
  virtual void WaitFor(std::condition_variable& cv, std::unique_lock<std::mutex>& lock, Duration duration);
};

}
