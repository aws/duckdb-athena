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
};

vector<string> FederationSplitKeepingEmpties(const string& text, char separator);

bool FederationBoolSetting(optional_ptr<ClientContext> context, const char* name, bool fallback);

idx_t FederationUIntSetting(optional_ptr<ClientContext> context, const char* name, idx_t fallback);

idx_t FederationBoundedUIntSetting(optional_ptr<ClientContext> context, const char* name, idx_t fallback, idx_t cap);

string FederationStringSetting(optional_ptr<ClientContext> context, const char* name, const string& fallback);

idx_t FederationMaxFragmentBytes(optional_ptr<ClientContext> context);
idx_t FederationStreamStallSeconds(optional_ptr<ClientContext> context);

}
