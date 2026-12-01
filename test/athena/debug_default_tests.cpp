// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <cstdio>
#include <cstdlib>

#include "diagnostics/log.hpp"
#include "duckdb.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "engine/register.hpp"
#include "settings/settings.hpp"

using namespace duckdb;

namespace {

int g_failures = 0;
int g_checks = 0;

void Check(bool condition, const string& what) {
  g_checks++;
  if (!condition) {
    g_failures++;
    std::fprintf(stderr, "FAIL: %s\n", what.c_str());
  }
}

void SetStreamDebugEnv(const char* value) {
#ifdef _WIN32
  _putenv_s("FED_STREAM_DEBUG", value ? value : "");
#else
  if (value) {
    setenv("FED_STREAM_DEBUG", value, 1);
  } else {
    unsetenv("FED_STREAM_DEBUG");
  }
#endif
}

void TestStreamDebugEnvDoesNotEnableLogging() {
  SetStreamDebugEnv("1");
  DuckDB db(nullptr);
  ExtensionLoader loader(*db.instance, "athena");
  FedSharedRegister(loader, "athena");
  Connection con(db);
  auto enabled = con.Query("SELECT current_setting('enable_logging')");
  Check(!enabled->HasError() && !enabled->Collection().GetRows().GetValue(0, 0).GetValue<bool>(),
        "the legacy environment variable leaves native logging disabled");
  FEDERATION_LOG(*con.context, "legacy environment check");
  FEDERATION_TRANSPORT_LOG(*con.context, "[fedstream] legacy environment check");
  auto count = con.Query("SELECT count(*) FROM duckdb_logs");
  Check(!count->HasError() && count->Collection().GetRows().GetValue(0, 0).GetValue<int64_t>() == 0,
        "the legacy environment variable does not enable logging");
  SetStreamDebugEnv(nullptr);
}

void TestLogChannelOffByDefault() {
  SetStreamDebugEnv(nullptr);
  DuckDB db(nullptr);
  ExtensionLoader loader(*db.instance, "athena");
  FedSharedRegister(loader, "athena");
  Connection con(db);

  auto log_count = [&con]() -> int64_t {
    auto result = con.Query("SELECT count(*) FROM duckdb_logs WHERE type IN ('athena', 'athena.transport')");
    if (result->HasError()) {
      Check(false, "duckdb_logs query failed: " + result->GetError());
      return -1;
    }
    return result->Collection().GetRows().GetValue(0, 0).GetValue<int64_t>();
  };

  FEDERATION_LOG(*con.context, "check (default session)");
  FEDERATION_TRANSPORT_LOG(*con.context, "[fedstream] default check");
  Check(log_count() == 0, "duckdb_logs 'athena' empty on a default session (logging off)");

  Check(!con.Query("SET enable_logging = true")->HasError(), "enable_logging set ok");
  FEDERATION_LOG(*con.context, "check (enable_logging only)");
  Check(log_count() == 0, "duckdb_logs 'athena' still empty with enable_logging at the default level");

  Check(!con.Query("SET logging_level = 'debug'")->HasError(), "logging_level=debug set ok");
  FEDERATION_LOG(*con.context, "check (debug level)");
  Check(log_count() >= 1, "duckdb_logs 'athena' captures a trace once logging is at DEBUG (control)");
}

}  // namespace

int main() {
  TestStreamDebugEnvDoesNotEnableLogging();
  TestLogChannelOffByDefault();
  std::printf("debug_default_tests: %d checks, %d failures\n", g_checks, g_failures);
  return g_failures == 0 ? 0 : 1;
}
