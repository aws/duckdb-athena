// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "settings/settings.hpp"

#include "diagnostics/log.hpp"
#include "transport/chunk_queue.hpp"

namespace duckdb {

bool FederationBoolSetting(optional_ptr<ClientContext> context, const char* name, bool fallback) {
  if (!context) {
    return fallback;
  }
  Value value;
  try {
    if (!context->TryGetCurrentSetting(name, value) || value.IsNull()) {
      return fallback;
    }
    return value.GetValue<bool>();
  } catch (std::exception& ex) {
    FederationRethrowFatal(ex);
    return fallback;
  }
}

idx_t FederationUIntSetting(optional_ptr<ClientContext> context, const char* name, idx_t fallback) {
  if (!context) {
    return fallback;
  }
  Value value;
  try {
    if (!context->TryGetCurrentSetting(name, value) || value.IsNull()) {
      return fallback;
    }
    return NumericCast<idx_t>(value.GetValue<uint64_t>());
  } catch (std::exception& ex) {
    FederationRethrowFatal(ex);
    return fallback;
  }
}

idx_t FederationBoundedUIntSetting(optional_ptr<ClientContext> context, const char* name, idx_t fallback, idx_t cap) {
  const auto asked = FederationUIntSetting(context, name, fallback);
  return asked == 0 ? fallback : MinValue<idx_t>(asked, cap);
}

string FederationStringSetting(optional_ptr<ClientContext> context, const char* name, const string& fallback) {
  if (!context) {
    return fallback;
  }
  Value value;
  try {
    if (!context->TryGetCurrentSetting(name, value) || value.IsNull()) {
      return fallback;
    }
    auto text = value.ToString();
    return text.empty() ? fallback : text;
  } catch (std::exception& ex) {
    FederationRethrowFatal(ex);
    return fallback;
  }
}

idx_t FederationMaxFragmentBytes(optional_ptr<ClientContext> context) {
  return FederationUIntSetting(context, FederationSettingName::MAX_FRAGMENT_BYTES,
                               HttpChunkQueue::DEFAULT_MAX_TOTAL_BYTES);
}

idx_t FederationStreamStallSeconds(optional_ptr<ClientContext> context) {
  return FederationUIntSetting(context, FederationSettingName::STREAM_STALL_SECONDS,
                               HttpChunkQueue::DEFAULT_STALL_SECONDS);
}

vector<string> FederationSplitKeepingEmpties(const string& text, char separator) {
  vector<string> parts;
  string current;
  for (auto c : text) {
    if (c == separator) {
      parts.push_back(current);
      current.clear();
      continue;
    }
    current += c;
  }
  parts.push_back(current);
  return parts;
}

}
