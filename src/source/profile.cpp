// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "source/profile.hpp"

#include "diagnostics/failure.hpp"
#include "duckdb/common/exception.hpp"

namespace duckdb {

namespace {

const AthenaProfile PROFILE_V4 = {AthenaEngineVersion::V4, ATHENA_DIALECT_V4};
const AthenaProfile PROFILE_UNKNOWN = {AthenaEngineVersion::UNKNOWN, ATHENA_DIALECT_NONE};

idx_t QuotedEnd(const string& sql, idx_t open) {
  for (idx_t i = open + 1; i < sql.size(); i++) {
    if (sql[i] != sql[open]) {
      continue;
    }
    if (i + 1 < sql.size() && sql[i + 1] == sql[open]) {
      i++;
      continue;
    }
    return i + 1;
  }
  return sql.size();
}

string WithoutTrinoComments(const string& sql) {
  string out;
  out.reserve(sql.size());
  idx_t i = 0;
  while (i < sql.size()) {
    if (sql[i] == '\'' || sql[i] == '"') {
      const idx_t end = QuotedEnd(sql, i);
      out.append(sql, i, end - i);
      i = end;
    } else if (sql.compare(i, 2, "--") == 0) {
      const idx_t end = sql.find_first_of("\r\n", i + 2);
      out.push_back(' ');
      i = end == string::npos ? sql.size() : end;
    } else if (sql.compare(i, 2, "/*") == 0) {
      const idx_t end = sql.find("*/", i + 2);
      out.push_back(' ');
      i = end == string::npos ? sql.size() : end + 2;
    } else {
      out.push_back(sql[i++]);
    }
  }
  return out;
}

}

AthenaEngineVersion AthenaEngineVersionFor(const string& engine_name) {
  if (engine_name == ATHENA_ENGINE_DUCKDB || engine_name == "Athena DuckDB") {
    return AthenaEngineVersion::V4;
  }
  if (engine_name == ATHENA_ENGINE_VERSION_3) {
    return AthenaEngineVersion::V3;
  }
  return AthenaEngineVersion::UNKNOWN;
}

const char* AthenaEngineVersionName(AthenaEngineVersion engine_version) {
  switch (engine_version) {
    case AthenaEngineVersion::V4:
      return ATHENA_ENGINE_DUCKDB;
    case AthenaEngineVersion::V3:
      return ATHENA_ENGINE_VERSION_3;
    default:
      return "an engine this extension does not know";
  }
}

void AthenaRequireKnownEngineVersion(const string& engine_version) {
  if (!engine_version.empty() && AthenaEngineVersionFor(engine_version) == AthenaEngineVersion::UNKNOWN) {
    throw FederationError<InvalidInputException>(
        FederationOperation::NONE,
        "EngineVersion '%s' names no engine this extension knows. It knows '%s' and '%s', exactly as written.",
        engine_version, ATHENA_ENGINE_DUCKDB, ATHENA_ENGINE_VERSION_3);
  }
}

string AthenaTextAsEngineLexes(AthenaEngineVersion engine, const string& sql) {
  return engine == AthenaEngineVersion::V3 ? WithoutTrinoComments(sql) : sql;
}

const AthenaProfile& AthenaProfileFor(AthenaEngineVersion engine_version) {
  switch (engine_version) {
    case AthenaEngineVersion::V4:
      return PROFILE_V4;
    default:
      return PROFILE_UNKNOWN;
  }
}

}
