// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "engine/register.hpp"

#include "diagnostics/failure.hpp"
#include "diagnostics/log.hpp"
#include "duckdb.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "engine/metadata_cache.hpp"
#include "engine/scan.hpp"
#include "engine/system_scan.hpp"
#include "settings/settings.hpp"
#include "source/remote_source.hpp"
#include "transport/arrow_ipc/arrow_result.hpp"
#include "transport/arrow_ipc/arrow_type_recovery.hpp"
#include "transport/arrow_ipc/fragment_stream.hpp"
#include "transport/arrow_ipc/ipc_pipeline.hpp"
#include "transport/arrow_ipc/stream_result.hpp"
#include "transport/chunk_queue.hpp"
#include "transport/http_transport.hpp"

namespace duckdb {

namespace {

FedArtifactNames BuildNames(const string& artifact, const string& type_details_key) {
  FedArtifactNames names;
  names.artifact = artifact;
  names.type_details_key = type_details_key;
  names.arrow_scan = artifact + "_arrow_scan";
  names.arrow_vendor = artifact;
  names.arrow_text_type = "declared_from_text";
  names.log_type = artifact;
  names.transport_log_type = artifact + ".transport";
  names.declared_type_key = artifact + ":declared_type";
  names.results_state_key = artifact + ".arrow_results";
  return names;
}

FedArtifactNames& MutableNames() {
  static FedArtifactNames names = BuildNames("unregistered", "");
  return names;
}

bool& NamesWritten() {
  static bool written = false;
  return written;
}

}

const FedArtifactNames& FedNames() { return MutableNames(); }

static void RegisterCatalogSettings(DBConfig& config) {
  config.AddExtensionOption(
      FederationSettingName::LAZY_SCHEMA_LISTING,
      "Whether a catalog attached while this is on lists no database at ATTACH: a database named in a statement is "
      "looked up on its own, and the full list is read when a statement asks for every schema, such as SHOW ALL "
      "TABLES or duckdb_schemas(). Read when the catalog is attached; a catalog with S3Tables lists at ATTACH.",
      LogicalType::BOOLEAN, Value::BOOLEAN(true));
  config.AddExtensionOption(
      FederationSettingName::SINGLE_TABLE_LOOKUP,
      "Whether a catalog attached while this is on reads a table named in a statement on its own with "
      "athena:GetTableMetadata until its database is listed, the second named table of a database reading one "
      "listing page, instead of listing the whole database first. Read when the catalog is attached.",
      LogicalType::BOOLEAN, Value::BOOLEAN(true));
  config.AddExtensionOption(
      FederationSettingName::METADATA_CACHE_SCOPE,
      "How long table definitions and listings read one at a time are reused: 'transaction' reads them again in "
      "each transaction, so changes other clients make show between statements; 'connection' keeps them until a "
      "rollback, a write through this connection or CALL athena_clear_cache(). A change applies from the next "
      "transaction.",
      LogicalType::VARCHAR, Value("transaction"), FederationValidateMetadataCacheScope);
  config.AddExtensionOption(
      FederationSettingName::METADATA_CONCURRENCY,
      "How many databases of one catalog have their tables listed at once. A catalog-wide scan such as SHOW ALL "
      "TABLES lists that many ahead on DuckDB's task pool until a call is throttled; 1 lists them one after another. "
      "Athena throttles its metadata calls by account, not by query, so every caller in the account shares that "
      "rate, and the cap is per attached catalog.",
      LogicalType::UBIGINT, Value::UBIGINT(FEDERATION_DEFAULT_METADATA_CONCURRENCY));
  config.AddExtensionOption(FederationSettingName::LOG_HTTP,
                            "Whether Athena and Glue requests, the result stream's reads excepted, are written to the "
                            "DuckDB HTTP log",
                            LogicalType::BOOLEAN, Value::BOOLEAN(false));
}

void FedSharedRegister(ExtensionLoader& loader, const string& artifact, const string& type_details_key) {
  auto& db = loader.GetDatabaseInstance();
  auto& config = DBConfig::GetConfig(db);
  if (NamesWritten() && FedNames().artifact != artifact) {
    throw FederationError<InvalidInputException>(
        FederationOperation::NONE,
        "this copy of the extension is already registered as '%s' and cannot also be '%s', so two artifacts "
        "share one shared library",
        FedNames().artifact, artifact);
  }
  MutableNames() = BuildNames(artifact, type_details_key);
  NamesWritten() = true;
  FederationRegisterSystemScanPruning(config);
  FedRegisterLogType(db);
  RegisterFederationArrowExtensions(config);
  RegisterFederationArrowScan(loader);
  RegisterFederationParameterScan(loader);
  FederationRequestMetrics::Register(loader);

  config.AddExtensionOption(
      FederationSettingName::DECODE_THREADS,
      "Threads that decode a fragment's Arrow IPC record batches. They take turns cutting whole "
      "messages off the one socket and inflate them in parallel, which is where the wall-time gap "
      "against duckdb-quack was. 1 decodes on the scan's own thread; 0 means the built-in default.",
      LogicalType::UBIGINT, Value::UBIGINT(FederationIpcPipeline::DEFAULT_DECODE_THREADS));
  config.AddExtensionOption(FederationSettingName::STREAM_BUFFER_BYTES,
                            "Bytes ONE STREAM's decode pipeline may hold at once, across framed-but-undecoded messages "
                            "and decoded-but-unyielded batches. A byte bound rather than a batch count, so it does not "
                            "become a slope as rows get wider.",
                            LogicalType::UBIGINT, Value::UBIGINT(FederationIpcPipeline::DEFAULT_BUDGET_BYTES));
  config.AddExtensionOption(
      FederationSettingName::SCHEMA_CACHE_ENTRIES,
      "Fragment schemas one connection remembers across statements, so a repeated fragment costs "
      "the bind-time metadata query once rather than once per statement. The least recently used "
      "entry is dropped when the count is exceeded. 0 keeps a schema no longer than the statement "
      "that fetched it, which costs one metadata query per fragment per statement.",
      LogicalType::UBIGINT, Value::UBIGINT(FederationArrowResults::DEFAULT_SCHEMA_CACHE_ENTRIES));
  config.AddExtensionOption(FederationSettingName::MAX_FRAGMENT_BYTES,
                            "Cumulative wire-byte backstop for ONE streamed fragment; exceeding it aborts the query. 0 "
                            "disables it. Not a memory bound — transport memory is bounded by the in-flight queue "
                            "whatever this says — and not a query bound, since it is per fragment and a query may ship "
                            "several. What it bounds is a source that keeps writing without end. Defaults to 64 GiB.",
                            LogicalType::UBIGINT, Value::UBIGINT(HttpChunkQueue::DEFAULT_MAX_TOTAL_BYTES));
  config.AddExtensionOption(
      FederationSettingName::STREAM_STALL_SECONDS,
      "How long a fragment may receive nothing from its source before it is abandoned. 0 disables "
      "the guard. Checked five times a second, so it cannot outlive a cancellation, and reported "
      "as a stalled source rather than as a read failure. Backpressure cannot trip it: the clock "
      "runs only while the consumer is waiting on an empty queue. Defaults to 300 s.",
      LogicalType::UBIGINT, Value::UBIGINT(HttpChunkQueue::DEFAULT_STALL_SECONDS));
  config.AddExtensionOption(
      FederationSettingName::ENABLE_REMOTE_PUSHDOWN,
      "Whether or not to use remote pushdown for Athena databases attached afterwards; a write or DDL statement "
      "still goes to Athena unless it contains a query, other than a view body, that is not a VALUES list or a "
      "SELECT without FROM",
      LogicalType::BOOLEAN, Value::BOOLEAN(true));
  config.AddExtensionOption(FederationSettingName::ENABLE_FILTER_PUSHDOWN, "Whether or not to use filter pushdown",
                            LogicalType::BOOLEAN, Value::BOOLEAN(true));
  RegisterCatalogSettings(config);
#if !defined(NDEBUG)
  config.AddExtensionOption(
      FederationSettingName::ALLOW_UNLISTED_ENDPOINT,
      "TEST-ONLY BYPASS of the production endpoint allowlist, present only in builds without NDEBUG: a "
      "release build registers no such option. Permits signed Athena, Glue and S3 requests "
      "to an endpoint the allowlist refuses, such as a local test server. Off by "
      "default, and production use must leave it off: the allowlist is what keeps a signed "
      "request, its session token and governed rows from being redirected to an attacker's host. "
      "Every bypassed endpoint is announced loudly on stderr. The bypass covers only where a "
      "request may go (the scheme, the port, an IPv4 literal, the allowlist); a malformed endpoint (a path, "
      "userinfo, a malformed host) stays refused. The certificate-verification-off refusal "
      "still applies, but the https requirement does not: a bypassed endpoint may be plain "
      "http, and a signed request to one travels with no transport protection at all.",
      LogicalType::BOOLEAN, Value::BOOLEAN(false));
#endif
}

}
