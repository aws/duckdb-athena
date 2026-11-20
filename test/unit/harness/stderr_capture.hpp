// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#ifdef _WIN32
#include <io.h>
#else
#include <unistd.h>
#endif

#include <cstdio>
#include <functional>
#include <string>

#ifdef _WIN32
#define dup _dup
#define dup2 _dup2
#define close _close
#define fileno _fileno
#endif

namespace fedtest {

struct StderrCapture {
  FILE* file = nullptr;
  int saved_fd = -1;

  bool Start() {
    std::fflush(stderr);
    file = std::tmpfile();
    if (!file) {
      return false;
    }
    saved_fd = dup(fileno(stderr));
    if (saved_fd < 0) {
      std::fclose(file);
      file = nullptr;
      return false;
    }
    if (dup2(fileno(file), fileno(stderr)) < 0) {
      close(saved_fd);
      saved_fd = -1;
      std::fclose(file);
      file = nullptr;
      return false;
    }
    return true;
  }

  std::string Stop() {
    Restore();
    std::string captured;
    if (!file) {
      return captured;
    }
    std::rewind(file);
    char buf[4096];
    size_t n;
    while ((n = std::fread(buf, 1, sizeof(buf), file)) > 0) {
      captured.append(buf, n);
    }
    std::fclose(file);
    file = nullptr;
    return captured;
  }

  void Restore() {
    if (saved_fd >= 0) {
      std::fflush(stderr);
      dup2(saved_fd, fileno(stderr));
      close(saved_fd);
      saved_fd = -1;
    }
  }

  ~StderrCapture() {
    Restore();
    if (file) {
      std::fclose(file);
    }
  }
};

inline std::string CaptureStderr(const std::function<void()>& body, bool& captured) {
  StderrCapture capture;
  captured = capture.Start();
  body();
  return capture.Stop();
}

inline bool SkipWithoutStderr(bool captured, const char* test) {
  if (!captured) {
    std::fprintf(stdout, "SKIP: %s - stderr capture could not start\n", test);
  }
  return !captured;
}

}

#ifdef _WIN32
#undef dup
#undef dup2
#undef close
#undef fileno
#endif
