// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "duckdb.hpp"

namespace duckdb {

constexpr const char* ATHENA_TYPE_DETAILS_KEY = "ATHENA:type_details";

enum class AthenaTypeRecovery : uint8_t { NONE = 0, TEXT = 1, DECIMAL128 = 2, BIT_BYTES = 3 };

enum class AthenaTextRequest : uint8_t { NEVER = 0, TABLE_SCAN = 1, EVERY_FRAGMENT = 2 };

struct AthenaTypeDecisions {
  bool renderable_constant = false;
  bool execution_parameter = false;
  bool known_arrow_type = false;
  AthenaTypeRecovery recovery = AthenaTypeRecovery::NONE;
  AthenaTextRequest text_request = AthenaTextRequest::NEVER;
};

constexpr bool operator==(const AthenaTypeDecisions& a, const AthenaTypeDecisions& b) {
  return a.renderable_constant == b.renderable_constant && a.execution_parameter == b.execution_parameter &&
         a.known_arrow_type == b.known_arrow_type && a.recovery == b.recovery && a.text_request == b.text_request;
}

constexpr bool operator!=(const AthenaTypeDecisions& a, const AthenaTypeDecisions& b) { return !(a == b); }

struct AthenaTypeEntry {
  const char* engine_spelling;
  LogicalTypeId duck_type;
  AthenaTypeDecisions decisions;
  bool column_info_parameterized = false;
};

struct AthenaResolvedType {
  LogicalType type = LogicalType(LogicalTypeId::INVALID);
  bool recognized = false;
  bool ambiguous = false;
};

const AthenaTypeEntry* AthenaTypeRowsBegin();

const AthenaTypeEntry* AthenaTypeRowsEnd();

bool AthenaSpellsType(LogicalTypeId type);

AthenaResolvedType AthenaResolveTypeSpelling(const string& spelling);

AthenaResolvedType AthenaResolveColumnInfo(const string& label, int64_t precision, int64_t scale);

bool IcebergMirrorSpellsAmbiguously(const LogicalType& type);

const AthenaTypeDecisions& AthenaDecisionsOf(LogicalTypeId type);

LogicalType AthenaDeclaredType(const LogicalType& type);

}  // namespace duckdb
