// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "duckdb.hpp"
#include "source/dialect/athena_dialect.hpp"

namespace duckdb {

constexpr const char* ATHENA_ENGINE_DUCKDB = "Athena DuckDB";
constexpr const char* ATHENA_ENGINE_VERSION_3 = "Athena engine version 3";

enum class AthenaEngineVersion : uint8_t { UNKNOWN = 0, V4 = 1, V3 = 2 };

AthenaEngineVersion AthenaEngineVersionFor(const string& engine_name);

const char* AthenaEngineVersionName(AthenaEngineVersion engine_version);

void AthenaRequireKnownEngineVersion(const string& engine_version);

string AthenaTextAsEngineLexes(AthenaEngineVersion engine, const string& sql);

struct AthenaProfile {
  AthenaEngineVersion engine_version;
  const AthenaDialect& dialect;
};

const AthenaProfile& AthenaProfileFor(AthenaEngineVersion engine_version);

}
