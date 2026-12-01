// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "duckdb.hpp"
#include "duckdb/main/client_context.hpp"

namespace duckdb {

struct FederationSettingName {
  static constexpr const char* MAX_FRAGMENT_BYTES = "athena_max_fragment_bytes";
  static constexpr const char* STREAM_STALL_SECONDS = "athena_stream_stall_seconds";
  static constexpr const char* ALLOW_UNLISTED_ENDPOINT = "athena_allow_unlisted_endpoint";
  static constexpr const char* ENABLE_REMOTE_PUSHDOWN = "athena_enable_remote_pushdown";
  static constexpr const char* ENABLE_FILTER_PUSHDOWN = "athena_enable_filter_pushdown";
  static constexpr const char* LAZY_SCHEMA_LISTING = "athena_lazy_schema_listing";
  static constexpr const char* LOG_HTTP = "athena_log_http";
  static constexpr const char* SINGLE_TABLE_LOOKUP = "athena_single_table_lookup";
  static constexpr const char* METADATA_CACHE_SCOPE = "athena_metadata_cache_scope";
  static constexpr const char* METADATA_CONCURRENCY = "athena_metadata_concurrency";
  static constexpr const char* DECODE_THREADS = "athena_decode_threads";
  static constexpr const char* STREAM_BUFFER_BYTES = "athena_stream_buffer_bytes";
  static constexpr const char* SCHEMA_CACHE_ENTRIES = "athena_schema_cache_entries";
  static constexpr const char* ENDPOINT = "athena_endpoint";
  static constexpr const char* GLUE_ENDPOINT = "athena_glue_endpoint";
  static constexpr const char* WORKGROUP = "athena_workgroup";
  static constexpr const char* POLL_MS = "athena_poll_ms";
  static constexpr const char* TIMEOUT_SECONDS = "athena_timeout_seconds";
  static constexpr const char* ENGINE_VERSION = "athena_engine_version";
  static constexpr const char* FETCH_SIZE = "athena_fetch_size";
  static constexpr const char* RESULT_FETCHER = "athena_result_fetcher";
};

constexpr idx_t FEDERATION_DEFAULT_METADATA_CONCURRENCY = 2;

vector<string> FederationSplitKeepingEmpties(const string& text, char separator);

bool FederationBoolSetting(optional_ptr<ClientContext> context, const char* name, bool fallback);

idx_t FederationUIntSetting(optional_ptr<ClientContext> context, const char* name, idx_t fallback);

idx_t FederationBoundedUIntSetting(optional_ptr<ClientContext> context, const char* name, idx_t fallback, idx_t cap);

string FederationStringSetting(optional_ptr<ClientContext> context, const char* name, const string& fallback);

idx_t FederationMaxFragmentBytes(optional_ptr<ClientContext> context);
idx_t FederationStreamStallSeconds(optional_ptr<ClientContext> context);

}
