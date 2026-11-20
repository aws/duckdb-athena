// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "diagnostics/log.hpp"
#include "duckdb/logging/log_manager.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "engine/register.hpp"
#include "engine/write.hpp"
#include "fixture.hpp"
#include "unit.hpp"

using namespace duckdb;
using namespace fedtest;

FED_TEST(RegisterDerivesEveryNameFromTheArtifact) {
  FedTestDB t;
  auto& names = FedNames();
  CheckEq(names.artifact, "athena", "artifact");
  CheckEq(names.arrow_scan, "athena_arrow_scan", "scan function");
  CheckEq(names.arrow_vendor, "athena", "arrow vendor");
  CheckEq(names.arrow_text_type, "declared_from_text", "arrow text type");
  CheckEq(names.declared_type_key, "athena:declared_type", "declared type key");
  CheckEq(names.type_details_key, "ATHENA:type_details",
          "the result writer's per-field type key, injected by the artifact's registration");
  CheckEq(names.log_type, "athena", "log type");
  CheckEq(names.transport_log_type, "athena.transport", "transport log type");
  CheckEq(FederationTransportLogTypeName(), "athena.transport", "transport log name");
  CheckEq(names.results_state_key, "athena.arrow_results", "results state key");
  CheckEq(FederationLogTypeName(), "athena", "the log type name reads the same");
}

FED_TEST(RegisterAddsTheScanFunctions) {
  FedTestDB t;
  auto rows = t.Rows(
      "SELECT DISTINCT function_name FROM duckdb_functions() WHERE function_name LIKE "
      "'athena_arrow_scan%' ORDER BY 1");
  Check(rows.size() == 1 && rows[0] == "athena_arrow_scan", "the scan function is registered");
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_functions() WHERE function_name IN ('federation_sign_v4', "
                   "'federation_glue_databases', 'federation_glue_tables', 'federation_glue_type')"),
          "0", "the prototype's signing and Glue listing functions are gone");
}

FED_TEST(RegisterAddsTheTransportSettingsWithDefaults) {
  FedTestDB t;
  auto setting = [&](const string& name) {
    return t.Scalar("SELECT value FROM duckdb_settings() WHERE name = '" + name + "'");
  };
  CheckEq(setting("athena_decode_threads"), "4", "decode threads default");
  CheckEq(setting("athena_stream_buffer_bytes"), std::to_string(8ULL * 1024 * 1024), "stream buffer default");
  CheckEq(setting("athena_schema_cache_entries"), "100", "schema cache default");
  CheckEq(setting("athena_max_fragment_bytes"), std::to_string(64ULL * 1024 * 1024 * 1024),
          "max fragment bytes default");
  CheckEq(setting("athena_stream_stall_seconds"), "300", "stall seconds default");
}

FED_TEST(RegisterRefusesASecondArtifactName) {
  FedTestDB t;
  FixtureOptions bare;
  bare.register_extension = false;
  bare.fake_http = false;
  bare.secret_types = false;
  bare.default_credentials = false;
  FedTestDB other(bare);
  ExtensionLoader loader(other.Instance(), "remote_pushdown");
  CheckThrows([&] { FedSharedRegister(loader, "remote_pushdown"); },
              "already registered as 'athena' and cannot also be 'remote_pushdown'", "a second name is refused");
  CheckEq(FedNames().artifact, "athena", "the names are unchanged after the refusal");
}

FED_TEST(RegisterAddsTheLogType) {
  FedTestDB t;
  Check(t.Instance().GetLogManager().LookupLogType("athena") != nullptr, "FedSharedRegister registers the log type");
  Check(t.Instance().GetLogManager().LookupLogType("athena.transport") != nullptr, "transport log type is registered");
}

FED_TEST(EnableLoggingByTypeAcceptsTheLogType) {
  FedTestDB t;
  t.Query("CALL enable_logging(['athena'], level := 'debug')");
  FEDERATION_LOG(t.Context(), "fedtest typed %d", 7);
  t.Query("CALL disable_logging()");
  auto rows = t.Rows("SELECT type, message FROM duckdb_logs WHERE type = 'athena'");
  Check(rows.size() == 1, "one trace recorded with the type filter, got " + std::to_string(rows.size()));
  if (!rows.empty()) {
    CheckEq(rows[0], "athena|fedtest typed 7", "type and message");
  }
}

FED_TEST(RegisterLogTypeIsIdempotent) {
  FedTestDB t;
  CheckNoThrow([&] { FedRegisterLogType(t.Instance()); }, "registering the log type twice is a no-op");
  Check(t.Instance().GetLogManager().LookupLogType("athena") != nullptr, "the log type is registered");
}

FED_TEST(LoggerForNoContextIsNull) {
  Check(!FederationLoggerFor(optional_ptr<ClientContext>()), "no context, no logger");
  CheckNoThrow([] { FEDERATION_LOG(optional_ptr<ClientContext>(), "dropped %d", 1); },
               "logging with no context is a no-op");
}

FED_TEST(LoggerHandleWritesTheSameRow) {
  FedTestDB t;
  DebugLogging(t);
  auto* logger = t.Context().logger.get();
  Check(FederationLoggerFor(logger).get() == logger, "a logger handle resolves to itself");
  FEDERATION_LOG(logger, "fedtest through the handle %d", 3);
  t.Query("SET enable_logging = false");
  CheckEq(t.Scalar("SELECT message FROM duckdb_logs WHERE type = 'athena'"), "fedtest through the handle 3",
          "the handle form writes the row a context would");
}

FED_TEST(LogWritesToDuckdbLogsAtDebug) {
  FedTestDB t;
  auto& context = t.Context();
  Check(FederationLoggerFor(context) != nullptr, "a context has a logger");
  FEDERATION_LOG(context, "before enabling %s", "x");
  DebugLogging(t);
  FEDERATION_LOG(context, "fedtest trace %d %s", 42, "ok");
  t.Query("SET enable_logging = false");
  auto rows = t.Rows("SELECT type, log_level, message FROM duckdb_logs WHERE type = 'athena'");
  Check(rows.size() == 1, "exactly one trace recorded, got " + std::to_string(rows.size()));
  if (!rows.empty()) {
    CheckEq(rows[0], "athena|DEBUG|fedtest trace 42 ok", "type, level and formatted message");
  }
}

FED_TEST(LogIsDroppedBelowDebug) {
  FedTestDB t;
  t.Query("SET enable_logging = true");
  t.Query("SET logging_level = 'info'");
  FEDERATION_LOG(t.Context(), "should not appear");
  t.Query("SET enable_logging = false");
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_logs WHERE type = 'athena'"), "0", "debug traces off at info");
}

FED_TEST(WriteConstantsAndOutcome) {
  CheckEq(FEDERATION_BEGIN_SQL, "BEGIN TRANSACTION", "begin");
  CheckEq(FEDERATION_COMMIT_SQL, "COMMIT", "commit");
  CheckEq(FEDERATION_ROLLBACK_SQL, "ROLLBACK", "rollback");
  CheckEq(FEDERATION_WRITE_COUNT_COLUMN, "Count", "count column");
  FederationExecuteOutcome outcome;
  Check(!outcome.Failed() && outcome.row_count == 0 && !outcome.unknown_transaction, "default is success");
  outcome.error = "boom";
  Check(outcome.Failed(), "an error is a failure");
}
