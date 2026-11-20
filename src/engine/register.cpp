// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "engine/register.hpp"

#include "diagnostics/failure.hpp"
#include "diagnostics/log.hpp"
#include "duckdb.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "engine/scan.hpp"
#include "settings/settings.hpp"
#include "source/remote_source.hpp"
#include "transport/arrow_ipc/arrow_result.hpp"
#include "transport/arrow_ipc/arrow_type_recovery.hpp"
#include "transport/arrow_ipc/fragment_stream.hpp"
#include "transport/arrow_ipc/ipc_pipeline.hpp"
#include "transport/arrow_ipc/stream_result.hpp"
#include "transport/chunk_queue.hpp"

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
  FedRegisterLogType(db);
  RegisterFederationArrowExtensions(config);
  RegisterFederationArrowScan(loader);
  RegisterFederationParameterScan(loader);

  config.AddExtensionOption(
      "athena_decode_threads",
      "Threads that decode a fragment's Arrow IPC record batches. They take turns cutting whole "
      "messages off the one socket and inflate them in parallel, which is where the wall-time gap "
      "against duckdb-quack was. 1 decodes on the scan's own thread; 0 means the built-in default.",
      LogicalType::UBIGINT, Value::UBIGINT(FederationIpcPipeline::DEFAULT_DECODE_THREADS));
  config.AddExtensionOption("athena_stream_buffer_bytes",
                            "Bytes ONE STREAM's decode pipeline may hold at once, across framed-but-undecoded messages "
                            "and decoded-but-unyielded batches. A byte bound rather than a batch count, so it does not "
                            "become a slope as rows get wider.",
                            LogicalType::UBIGINT, Value::UBIGINT(FederationIpcPipeline::DEFAULT_BUDGET_BYTES));
  config.AddExtensionOption(
      FEDERATION_SCHEMA_CACHE_ENTRIES_SETTING,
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
