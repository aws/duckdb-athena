// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <cstdlib>

#include "engine/scan.hpp"
#include "fixture.hpp"
#include "scoped_env.hpp"
#include "settings/settings.hpp"
#include "transport/arrow_ipc/arrow_result.hpp"
#include "transport/arrow_ipc/arrow_type_recovery.hpp"
#include "transport/chunk_queue.hpp"
#include "transport/http_stream.hpp"
#include "unit.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

void RegisterReaderOptions(FedTestDB& t) {
  auto& config = DBConfig::GetConfig(t.Instance());
  config.AddExtensionOption("fedtest_text", "fedtest", LogicalType::VARCHAR, Value(""));
  config.AddExtensionOption("fedtest_flag", "fedtest", LogicalType::BOOLEAN, Value::BOOLEAN(false));
}

#if defined(NDEBUG)
void CheckSettingIsUnknown(FedTestDB& t, const string& name) {
  Check(Contains(t.QueryError("SET " + name + " = 'none'"), "unrecognized configuration parameter"),
        name + " is not a setting of this artifact");
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_settings() WHERE name = '" + name + "'"), "0",
          name + " is not registered");
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_settings(deprecated := true) WHERE name = '" + name + "'"), "0",
          name + " is not registered as deprecated either");
}
#endif

constexpr const char* CUSTOMER_SETTING_SUFFIXES[] = {"decode_threads",
                                                     "stream_buffer_bytes",
                                                     "schema_cache_entries",
                                                     "max_fragment_bytes",
                                                     "stream_stall_seconds",
                                                     "enable_remote_pushdown",
                                                     "enable_filter_pushdown",
                                                     "allow_unlisted_endpoint",
                                                     "athena_endpoint",
                                                     "glue_endpoint",
                                                     "athena_workgroup",
                                                     "athena_poll_ms",
                                                     "athena_timeout_seconds",
                                                     "athena_fetch_size",
                                                     "athena_engine_version",
                                                     "athena_result_fetcher",
                                                     "lazy_schema_listing",
                                                     "single_table_lookup",
                                                     "log_http",
                                                     "metadata_cache_scope",
                                                     "metadata_concurrency"};

string NewSettingName(const string& suffix) { return suffix.rfind("athena_", 0) == 0 ? suffix : "athena_" + suffix; }

}

FED_TEST(SharedSettingsRegisterWithTheirDefaults) {
  FixtureOptions options;
  options.large_catalog_settings = true;
  FedTestDB t(options);
  auto value_of = [&](const string& name) {
    return t.Scalar("SELECT value FROM duckdb_settings() WHERE name = '" + name + "'");
  };
  CheckEq(value_of(FederationSettingName::DECODE_THREADS), "4", "decode threads default");
  CheckEq(value_of(FederationSettingName::STREAM_BUFFER_BYTES), "8388608", "stream buffer default");
  CheckEq(value_of(FederationSettingName::SCHEMA_CACHE_ENTRIES), "100", "schema cache default");
  CheckEq(value_of(FederationSettingName::MAX_FRAGMENT_BYTES), std::to_string(64ULL * 1024 * 1024 * 1024),
          "max fragment bytes default");
  CheckEq(value_of(FederationSettingName::STREAM_STALL_SECONDS), "300", "stall seconds default");
  CheckEq(value_of(FederationSettingName::ENABLE_REMOTE_PUSHDOWN), "true", "whole-statement pushdown default-on");
  CheckEq(value_of(FederationSettingName::ENABLE_FILTER_PUSHDOWN), "true", "filter pushdown default-on");
  CheckEq(value_of(FederationSettingName::LAZY_SCHEMA_LISTING), "true", "lazy schema listing default-on");
  CheckEq(value_of(FederationSettingName::SINGLE_TABLE_LOOKUP), "true", "single-table lookup default-on");
  CheckEq(value_of(FederationSettingName::LOG_HTTP), "false", "HTTP logging default-off");
  CheckEq(value_of(FederationSettingName::METADATA_CACHE_SCOPE), "transaction", "metadata cache per transaction");
  CheckEq(value_of(FederationSettingName::METADATA_CONCURRENCY), "2", "two metadata calls at once");
#if !defined(NDEBUG)
  CheckEq(value_of(FederationSettingName::ALLOW_UNLISTED_ENDPOINT), "false", "endpoint escape default-off");
#endif
}

FED_TEST(EveryAthenaSettingIsRegistered) {
  FedTestDB t;
  for (auto suffix : CUSTOMER_SETTING_SUFFIXES) {
    const string name = NewSettingName(suffix);
#if defined(NDEBUG)
    const char* expected = name == FederationSettingName::ALLOW_UNLISTED_ENDPOINT ? "0" : "1";
#else
    const char* expected = "1";
#endif
    CheckEq(t.Scalar("SELECT count(*) FROM duckdb_settings() WHERE name = '" + name + "'"), expected,
            name + (expected[0] == '1' ? " is registered" : " is debug-only, absent without NDEBUG"));
  }
#if defined(NDEBUG)
  const char* total = "20";
#else
  const char* total = "21";
#endif
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_settings() WHERE starts_with(name, 'athena_')"), total,
          "and no other athena_ setting is registered");
}

#if !defined(NDEBUG)
FED_TEST(AllowUnlistedEndpointIsABooleanOption) {
  FedTestDB t;
  CheckEq(t.Scalar(string("SELECT input_type FROM duckdb_settings() WHERE name = '") +
                   FederationSettingName::ALLOW_UNLISTED_ENDPOINT + "'"),
          "BOOLEAN", "registered as BOOLEAN");
  Check(Contains(t.QueryError(string("SET ") + FederationSettingName::ALLOW_UNLISTED_ENDPOINT + " = 'perhaps'"),
                 "Could not convert"),
        "a non-boolean value is refused");
  t.Query(string("SET ") + FederationSettingName::ALLOW_UNLISTED_ENDPOINT + " = true");
  Check(FederationBoolSetting(t.Context(), FederationSettingName::ALLOW_UNLISTED_ENDPOINT, false), "SET reads back");
  t.Query(string("RESET ") + FederationSettingName::ALLOW_UNLISTED_ENDPOINT);
  Check(!FederationBoolSetting(t.Context(), FederationSettingName::ALLOW_UNLISTED_ENDPOINT, true),
        "RESET restores default-off");
}
#else
FED_TEST(AllowUnlistedEndpointIsNotASettingOfTheReleaseArtifact) {
  FedTestDB t;
  const string name = FederationSettingName::ALLOW_UNLISTED_ENDPOINT;
  CheckSettingIsUnknown(t, name);
  for (auto statement :
       {"SET GLOBAL " + name + " = true", "SET SESSION " + name + " = true", "SET " + name + " TO true",
        "PRAGMA " + name + " = true", "RESET " + name, "SELECT current_setting('" + name + "')"}) {
    Check(Contains(t.QueryError(statement), "unrecognized configuration parameter"),
          statement + " is refused as unknown");
  }
  Check(FederationBoolSetting(t.Context(), name.c_str(), true), "a read of the absent option takes its fallback");
}
#endif

FED_TEST(PushdownSettingsAreBooleanOptionsDefaultingOn) {
  FedTestDB t;
  for (auto name : {FederationSettingName::ENABLE_REMOTE_PUSHDOWN, FederationSettingName::ENABLE_FILTER_PUSHDOWN}) {
    CheckEq(t.Scalar(string("SELECT input_type FROM duckdb_settings() WHERE name = '") + name + "'"), "BOOLEAN",
            string(name) + " is registered as BOOLEAN");
    Check(Contains(t.QueryError(string("SET ") + name + " = 'perhaps'"), "Could not convert"),
          string(name) + " refuses a non-boolean value");
    t.Query(string("SET ") + name + " = false");
    Check(!FederationBoolSetting(t.Context(), name, true), string(name) + " reads back false after SET");
    t.Query(string("RESET ") + name);
    Check(FederationBoolSetting(t.Context(), name, false), string(name) + " is true again after RESET");
  }
}

FED_TEST(UnsignedSharedSettingsRefuseNegatives) {
  FedTestDB t;
  for (auto name : {FederationSettingName::DECODE_THREADS, FederationSettingName::MAX_FRAGMENT_BYTES,
                    FederationSettingName::STREAM_STALL_SECONDS, FederationSettingName::SCHEMA_CACHE_ENTRIES}) {
    auto error = t.QueryError(string("SET ") + name + " = -1");
    Check(!error.empty(), string(name) + " refuses -1: " + error);
  }
  t.Query("SET athena_stream_stall_seconds = 7");
  t.Query("SET athena_max_fragment_bytes = 1234");
  CheckEq(std::to_string(FederationStreamStallSeconds(t.Context())), "7", "stall seconds read back");
  CheckEq(std::to_string(FederationMaxFragmentBytes(t.Context())), "1234", "max fragment bytes read back");
}

FED_TEST(ReadersWithoutAContextReturnTheFallback) {
  Check(FederationBoolSetting(nullptr, "anything", true), "bool fallback true");
  Check(!FederationBoolSetting(nullptr, "anything", false), "bool fallback false");
  Check(FederationUIntSetting(nullptr, "anything", 42) == 42, "uint fallback");
  CheckEq(FederationStringSetting(nullptr, "anything", "fb"), "fb", "string fallback");
  Check(FederationMaxFragmentBytes(nullptr) == HttpChunkQueue::DEFAULT_MAX_TOTAL_BYTES, "max bytes without a context");
  Check(FederationStreamStallSeconds(nullptr) == HttpChunkQueue::DEFAULT_STALL_SECONDS,
        "stall seconds without a context");
}

FED_TEST(ReadersFallBackOnUnknownOptions) {
  FedTestDB t;
  Check(FederationBoolSetting(t.Context(), "fedtest_no_such_option", true), "unknown bool option");
  Check(FederationUIntSetting(t.Context(), "fedtest_no_such_option", 9) == 9, "unknown uint option");
  CheckEq(FederationStringSetting(t.Context(), "fedtest_no_such_option", "x"), "x", "unknown string option");
}

FED_TEST(ReadersFallBackOnUnconvertibleValues) {
  FedTestDB t;
  RegisterReaderOptions(t);
  t.Query("SET fedtest_text = '50%'");
  Check(FederationBoolSetting(t.Context(), "fedtest_text", true), "'50%' is not a bool");
  Check(FederationUIntSetting(t.Context(), "fedtest_text", 3) == 3, "'50%' is not a number");
  t.Query("SET fedtest_text = '6'");
  Check(FederationUIntSetting(t.Context(), "fedtest_text", 3) == 6, "'6' reads as a number");
  CheckEq(FederationStringSetting(t.Context(), "fedtest_text", "x"), "6", "and as text");
  Check(FederationUIntSetting(t.Context(), FederationSettingName::DECODE_THREADS, 0) == 4, "a UBIGINT option reads");
  Check(!FederationBoolSetting(t.Context(), "fedtest_flag", true), "a BOOLEAN option reads");
}

FED_TEST(ReadersFallBackOnNullValues) {
  FedTestDB t;
  RegisterReaderOptions(t);
  t.Query("SET fedtest_text = NULL");
  t.Query("SET fedtest_flag = NULL");
  CheckEq(t.Scalar("SELECT current_setting('fedtest_text') IS NULL"), "true", "SET stores a NULL");
  Check(FederationBoolSetting(t.Context(), "fedtest_flag", true), "a NULL bool option takes its fallback");
  Check(FederationUIntSetting(t.Context(), "fedtest_text", 5) == 5,
        "a NULL option read as a number takes its fallback");
  CheckEq(FederationStringSetting(t.Context(), "fedtest_text", "x"), "x",
          "a NULL option read as text takes its fallback");
  CheckEq(FederationStringSetting(t.Context(), "fedtest_text", ""), "",
          "a NULL option with an empty fallback reads as empty");
}

FED_TEST(StringSettingTreatsEmptyAsUnset) {
  FedTestDB t;
  RegisterReaderOptions(t);
  CheckEq(FederationStringSetting(t.Context(), "fedtest_text", "fallback"), "fallback", "'' is unset");
  t.Query("SET fedtest_text = 'hello'");
  CheckEq(FederationStringSetting(t.Context(), "fedtest_text", "fallback"), "hello", "a value is returned");
}

FED_TEST(EnvironmentDoesNotSetTheDefaults) {
  ScopedEnv a("FED_STREAM_DEBUG", "1"), b("FED_MAX_FRAGMENT_BYTES", "1048576"), c("FED_STREAM_STALL_SECONDS", "11");
  FedTestDB t;
  CheckEq(t.Scalar("SELECT current_setting('athena_max_fragment_bytes')"), std::to_string(64ULL * 1024 * 1024 * 1024),
          "FED_MAX_FRAGMENT_BYTES does not change the backstop");
  CheckEq(t.Scalar("SELECT current_setting('athena_stream_stall_seconds')"), "300",
          "FED_STREAM_STALL_SECONDS does not change the stall guard");
  t.Query("SET athena_stream_stall_seconds = 5");
  Check(FederationStreamStallSeconds(t.Context()) == 5, "SET still changes it");
  t.Query("RESET athena_stream_stall_seconds");
  Check(FederationStreamStallSeconds(t.Context()) == HttpChunkQueue::DEFAULT_STALL_SECONDS,
        "RESET returns to the constant default");
}
