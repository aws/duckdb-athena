// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdlib>
#include <memory>
#include <string>
#include <vector>

#include "aws/endpoint_validation.hpp"

namespace fedtest {

class ScopedEnv {
 public:
  ScopedEnv(const char* name_p, const char* value) : name(name_p) {
    const char* old = std::getenv(name_p);
    had = old != nullptr;
    if (had) {
      previous = old;
    }
    Set(value);
  }
  ~ScopedEnv() { Set(had ? previous.c_str() : nullptr); }
  ScopedEnv(const ScopedEnv&) = delete;
  ScopedEnv& operator=(const ScopedEnv&) = delete;

 private:
  void Set(const char* value) {
#ifdef _WIN32
    _putenv_s(name.c_str(), value ? value : "");
#else
    if (value) {
      setenv(name.c_str(), value, 1);
    } else {
      unsetenv(name.c_str());
    }
#endif
  }

  std::string name;
  std::string previous;
  bool had = false;
};

class NoAmbientAwsCredentials {
 public:
  NoAmbientAwsCredentials() {
    for (auto name : {"AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "HTTP_PROXY"}) {
      env_.push_back(std::make_unique<ScopedEnv>(name, nullptr));
    }
#ifndef _WIN32
    env_.push_back(std::make_unique<ScopedEnv>("http_proxy", nullptr));
#endif
    for (auto name : duckdb::FEDERATION_CA_BUNDLE_ENV_VARS) {
      env_.push_back(std::make_unique<ScopedEnv>(name, nullptr));
    }
  }

 private:
  std::vector<std::unique_ptr<ScopedEnv>> env_;
};

}  // namespace fedtest
