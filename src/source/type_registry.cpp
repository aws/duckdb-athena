// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "source/type_registry.hpp"

#include <algorithm>
#include <array>
#include <iterator>
#include <limits>
#include <string_view>
#include <type_traits>

#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/common/types/decimal.hpp"
#include "engine/engine_compat.hpp"

namespace duckdb {

namespace {

constexpr bool COLUMN_INFO_PARAMETERIZED = true;

constexpr bool TRAVELS = true;
constexpr bool STAYS_LOCAL = false;

constexpr bool SENT = true;
constexpr bool REFUSED = false;

constexpr bool KNOWN = true;
constexpr bool DISCOVERED = false;

constexpr AthenaTypeEntry ATHENA_TYPE_ENTRIES[] = {
    {"boolean", LogicalTypeId::BOOLEAN, {TRAVELS, SENT, KNOWN}},
    {"bool", LogicalTypeId::BOOLEAN, {TRAVELS, SENT, KNOWN}},
    {"tinyint", LogicalTypeId::TINYINT, {TRAVELS, SENT, KNOWN}},
    {"byte", LogicalTypeId::TINYINT, {TRAVELS, SENT, KNOWN}},
    {"smallint", LogicalTypeId::SMALLINT, {TRAVELS, SENT, KNOWN}},
    {"short", LogicalTypeId::SMALLINT, {TRAVELS, SENT, KNOWN}},
    {"int", LogicalTypeId::INTEGER, {TRAVELS, SENT, KNOWN}},
    {"integer", LogicalTypeId::INTEGER, {TRAVELS, SENT, KNOWN}},
    {"bigint", LogicalTypeId::BIGINT, {TRAVELS, SENT, KNOWN}},
    {"long", LogicalTypeId::BIGINT, {TRAVELS, SENT, KNOWN}},
    {"float", LogicalTypeId::FLOAT, {TRAVELS, SENT, KNOWN}},
    {"real", LogicalTypeId::FLOAT, {TRAVELS, SENT, KNOWN}},
    {"double", LogicalTypeId::DOUBLE, {TRAVELS, SENT, KNOWN}},
    {"double precision", LogicalTypeId::DOUBLE, {TRAVELS, SENT, KNOWN}},
    {"string", LogicalTypeId::VARCHAR, {TRAVELS, SENT, KNOWN}},
    {"varchar", LogicalTypeId::VARCHAR, {TRAVELS, SENT, KNOWN}},
    {"char", LogicalTypeId::VARCHAR, {TRAVELS, SENT, KNOWN}},
    {"binary", LogicalTypeId::BLOB, {STAYS_LOCAL, SENT, KNOWN}},
    {"varbinary", LogicalTypeId::BLOB, {STAYS_LOCAL, SENT, KNOWN}},
    {"blob", LogicalTypeId::BLOB, {STAYS_LOCAL, SENT, KNOWN}},
    {"varbyte", LogicalTypeId::BLOB, {STAYS_LOCAL, SENT, KNOWN}},
    {"date", LogicalTypeId::DATE, {TRAVELS, SENT, KNOWN}},
    {"decimal", LogicalTypeId::DECIMAL, {TRAVELS, SENT, KNOWN}, COLUMN_INFO_PARAMETERIZED},
    {"numeric", LogicalTypeId::DECIMAL, {TRAVELS, SENT, KNOWN}},
    {"timestamp", LogicalTypeId::TIMESTAMP, {TRAVELS, SENT, KNOWN}},
    {"timestamp with time zone", LogicalTypeId::TIMESTAMP_TZ, {TRAVELS, SENT, KNOWN}},
    {"timestamptz", LogicalTypeId::TIMESTAMP_TZ, {TRAVELS, SENT, KNOWN}},
    {"timestamp_with_local_time_zone", LogicalTypeId::TIMESTAMP_TZ, {TRAVELS, SENT, KNOWN}},
    {"time", LogicalTypeId::TIME, {TRAVELS, SENT, KNOWN}},
    {"time_ns", LogicalTypeId::TIME_NS, {STAYS_LOCAL, REFUSED, DISCOVERED}},
    {"timestamp_s", LogicalTypeId::TIMESTAMP_SEC, {TRAVELS, REFUSED, KNOWN}},
    {"timestamp_ms", LogicalTypeId::TIMESTAMP_MS, {TRAVELS, REFUSED, KNOWN}},
    {"timestamp_ns", LogicalTypeId::TIMESTAMP_NS, {TRAVELS, REFUSED, KNOWN}},
    {"time with time zone",
     LogicalTypeId::TIME_TZ,
     {STAYS_LOCAL, REFUSED, DISCOVERED, AthenaTypeRecovery::TEXT, AthenaTextRequest::EVERY_FRAGMENT}},
    {"timetz",
     LogicalTypeId::TIME_TZ,
     {STAYS_LOCAL, REFUSED, DISCOVERED, AthenaTypeRecovery::TEXT, AthenaTextRequest::EVERY_FRAGMENT}},
    {"utinyint", LogicalTypeId::UTINYINT, {TRAVELS, REFUSED, KNOWN}},
    {"usmallint", LogicalTypeId::USMALLINT, {TRAVELS, REFUSED, KNOWN}},
    {"uinteger", LogicalTypeId::UINTEGER, {TRAVELS, REFUSED, KNOWN}},
    {"ubigint", LogicalTypeId::UBIGINT, {TRAVELS, REFUSED, KNOWN}},
    {"hugeint", LogicalTypeId::HUGEINT, {TRAVELS, REFUSED, KNOWN, AthenaTypeRecovery::DECIMAL128}},
    {"uhugeint", LogicalTypeId::UHUGEINT, {STAYS_LOCAL, REFUSED, KNOWN, AthenaTypeRecovery::DECIMAL128}},
    {"uuid", LogicalTypeId::UUID, {STAYS_LOCAL, REFUSED, KNOWN, AthenaTypeRecovery::TEXT}},
    {"interval", LogicalTypeId::INTERVAL, {STAYS_LOCAL, REFUSED, DISCOVERED}},
    {"interval year to month", LogicalTypeId::INTERVAL, {STAYS_LOCAL, REFUSED, DISCOVERED}},
    {"interval day to second", LogicalTypeId::INTERVAL, {STAYS_LOCAL, REFUSED, DISCOVERED}},
    {nullptr,
     LogicalTypeId::ENUM,
     {STAYS_LOCAL, REFUSED, DISCOVERED, AthenaTypeRecovery::TEXT, AthenaTextRequest::TABLE_SCAN}},
    {nullptr, LogicalTypeId::BIT, {STAYS_LOCAL, REFUSED, DISCOVERED, AthenaTypeRecovery::BIT_BYTES}},
};

constexpr idx_t ATHENA_TYPE_ENTRY_COUNT = std::size(ATHENA_TYPE_ENTRIES);

constexpr bool RegistryIsWellFormed() {
  for (idx_t i = 0; i < ATHENA_TYPE_ENTRY_COUNT; i++) {
    const auto& entry = ATHENA_TYPE_ENTRIES[i];
    if (!entry.engine_spelling && entry.decisions.recovery == AthenaTypeRecovery::NONE) {
      return false;
    }
    if (entry.column_info_parameterized && entry.duck_type != LogicalTypeId::DECIMAL) {
      return false;
    }
    if (entry.decisions.known_arrow_type && entry.decisions.text_request != AthenaTextRequest::NEVER) {
      return false;
    }
    const std::string_view spelling(entry.engine_spelling ? entry.engine_spelling : "");
    if (spelling.find_first_of("ABCDEFGHIJKLMNOPQRSTUVWXYZ") != std::string_view::npos) {
      return false;
    }
    for (idx_t j = i + 1; j < ATHENA_TYPE_ENTRY_COUNT; j++) {
      const auto& other = ATHENA_TYPE_ENTRIES[j];
      if (!spelling.empty() && other.engine_spelling && spelling == std::string_view(other.engine_spelling)) {
        return false;
      }
      if (entry.duck_type == other.duck_type && entry.decisions != other.decisions) {
        return false;
      }
    }
  }
  return true;
}

static_assert(RegistryIsWellFormed(),
              "every registry spelling is lowercase and unique, a row without a spelling exists to read its DuckDB "
              "type from another Arrow type, a row parameterized by ColumnInfo is DECIMAL, a type whose Arrow "
              "arrival is known asks for no text, and rows of one DuckDB type decide alike");

using AthenaTypeIndex = std::underlying_type_t<LogicalTypeId>;

static_assert(sizeof(AthenaTypeIndex) == 1 && std::is_unsigned_v<AthenaTypeIndex>,
              "the decisions index holds one slot per LogicalTypeId value");

constexpr std::array<AthenaTypeDecisions, std::numeric_limits<AthenaTypeIndex>::max() + 1> DECISIONS_BY_TYPE = [] {
  std::array<AthenaTypeDecisions, std::numeric_limits<AthenaTypeIndex>::max() + 1> by_type{};
  for (const auto& entry : ATHENA_TYPE_ENTRIES) {
    by_type[static_cast<AthenaTypeIndex>(entry.duck_type)] = entry.decisions;
  }
  return by_type;
}();

vector<string> SplitAtDepthZero(const string& input) {
  vector<string> parts;
  idx_t depth = 0;
  string current;
  for (auto c : input) {
    if (c == '<' || c == '(') {
      depth++;
    } else if (c == '>' || c == ')') {
      if (depth > 0) {
        depth--;
      }
    } else if (c == ',' && depth == 0) {
      parts.push_back(current);
      current.clear();
      continue;
    }
    current.push_back(c);
  }
  parts.push_back(current);
  return parts;
}

string Trimmed(string value) {
  StringUtil::Trim(value);
  return value;
}

string ParametersAttached(const string& value) {
  string attached;
  attached.reserve(value.size());
  for (auto c : value) {
    if (c == '(') {
      while (!attached.empty() && attached.back() == ' ') {
        attached.pop_back();
      }
    }
    attached.push_back(c);
  }
  return attached;
}

bool SplitGeneric(const string& input, string& name, string& args) {
  const auto open = input.find('<');
  if (open == string::npos || input.back() != '>') {
    return false;
  }
  name = Trimmed(input.substr(0, open));
  args = input.substr(open + 1, input.size() - open - 2);
  return true;
}

bool DecimalWithinBounds(int64_t width, int64_t scale) {
  return width >= 1 && width <= Decimal::MAX_WIDTH_DECIMAL && scale >= 0 && scale <= width;
}

bool ParseDecimal(const string& args, uint8_t& width, uint8_t& scale) {
  auto parts = SplitAtDepthZero(args);
  if (parts.size() != 1 && parts.size() != 2) {
    return false;
  }
  int64_t parsed_width;
  int64_t parsed_scale = 0;
  const auto width_text = Trimmed(parts[0]);
  if (!TryCast::Operation(string_t(width_text), parsed_width)) {
    return false;
  }
  if (parts.size() == 2) {
    const auto scale_text = Trimmed(parts[1]);
    if (!TryCast::Operation(string_t(scale_text), parsed_scale)) {
      return false;
    }
  }
  if (!DecimalWithinBounds(parsed_width, parsed_scale)) {
    return false;
  }
  width = NumericCast<uint8_t>(parsed_width);
  scale = NumericCast<uint8_t>(parsed_scale);
  return true;
}

const AthenaTypeEntry* FindEntry(const string& lower_spelling) {
  const auto* end = ATHENA_TYPE_ENTRIES + ATHENA_TYPE_ENTRY_COUNT;
  const auto* found = std::find_if(ATHENA_TYPE_ENTRIES, end, [&](const AthenaTypeEntry& entry) {
    return entry.engine_spelling && lower_spelling == entry.engine_spelling;
  });
  return found == end ? nullptr : found;
}

AthenaResolvedType Unrecognized() { return AthenaResolvedType(); }

AthenaResolvedType Recognized(LogicalType type, bool ambiguous = false) {
  AthenaResolvedType resolved;
  resolved.type = std::move(type);
  resolved.recognized = true;
  resolved.ambiguous = ambiguous;
  return resolved;
}

bool ParsedDecimalSpelling(const string& lower, const string& trimmed, uint8_t& width, uint8_t& scale) {
  if (trimmed.back() != ')') {
    return false;
  }
  const auto open = lower.find('(');
  return ParseDecimal(trimmed.substr(open + 1, trimmed.size() - open - 2), width, scale);
}

string ParametersStrippedSpelling(const string& lower) {
  const auto open = lower.find('(');
  const auto close = open == string::npos ? string::npos : lower.find(')', open);
  if (close == string::npos) {
    return string();
  }
  const auto suffix = Trimmed(lower.substr(close + 1));
  return Trimmed(lower.substr(0, open)) + (suffix.empty() ? string() : " " + suffix);
}

bool ParsedCharSpelling(const string& lower) {
  if (lower.back() != ')') {
    return false;
  }
  const auto open = lower.find('(');
  const auto length_text = Trimmed(lower.substr(open + 1, lower.size() - open - 2));
  int64_t length;
  return TryCast::Operation(string_t(length_text), length) && length >= 1;
}

bool ResolveParameterized(const string& lower, const string& trimmed, AthenaResolvedType& resolved) {
  if (StringUtil::StartsWith(lower, "char(") || StringUtil::StartsWith(lower, "varchar(")) {
    resolved = ParsedCharSpelling(lower) ? Recognized(LogicalType::VARCHAR) : Unrecognized();
    return true;
  }
  if (StringUtil::StartsWith(lower, "decimal(") || StringUtil::StartsWith(lower, "numeric(")) {
    uint8_t width = 0, scale = 0;
    resolved = ParsedDecimalSpelling(lower, trimmed, width, scale) ? Recognized(LogicalType::DECIMAL(width, scale))
                                                                   : Unrecognized();
    return true;
  }
  const auto* entry = FindEntry(ParametersStrippedSpelling(lower));
  if (entry && entry->duck_type != LogicalTypeId::DECIMAL) {
    resolved = Recognized(LogicalType(entry->duck_type));
    return true;
  }
  return false;
}

AthenaResolvedType ResolveWithinDepth(const string& spelling, idx_t depth);

AthenaResolvedType ResolveGeneric(const string& generic, const string& args, idx_t depth) {
  if (generic == "array" || generic == "list") {
    const auto child = ResolveWithinDepth(args, depth + 1);
    if (!child.recognized) {
      return Unrecognized();
    }
    return Recognized(LogicalType::LIST(child.type),
                      child.ambiguous || (generic == "list" && IcebergMirrorSpellsAmbiguously(child.type)));
  }
  if (generic == "map") {
    auto parts = SplitAtDepthZero(args);
    if (parts.size() != 2) {
      return Unrecognized();
    }
    const auto key = ResolveWithinDepth(parts[0], depth + 1);
    const auto value = ResolveWithinDepth(parts[1], depth + 1);
    if (!key.recognized || !value.recognized) {
      return Unrecognized();
    }
    return Recognized(LogicalType::MAP(key.type, value.type), key.ambiguous || value.ambiguous);
  }
  return Unrecognized();
}

AthenaResolvedType ResolveStruct(const string& args, idx_t depth) {
  child_list_t<LogicalType> children;
  bool ambiguous = false;
  for (auto& field : SplitAtDepthZero(args)) {
    const auto colon = field.find(':');
    if (colon == string::npos) {
      return Unrecognized();
    }
    const auto child = ResolveWithinDepth(field.substr(colon + 1), depth + 1);
    if (!child.recognized) {
      return Unrecognized();
    }
    ambiguous = ambiguous || child.ambiguous;
    children.emplace_back(Trimmed(field.substr(0, colon)), child.type);
  }
  if (children.empty()) {
    return Unrecognized();
  }
  return Recognized(LogicalType::STRUCT(std::move(children)), ambiguous);
}

AthenaResolvedType ResolveWithinDepth(const string& spelling, idx_t depth) {
  if (depth > FEDERATION_TYPE_SPELLING_DEPTH) {
    return Unrecognized();
  }
  const auto trimmed = ParametersAttached(Trimmed(spelling));
  const auto lower = StringUtil::Lower(trimmed);
  if (lower.empty()) {
    return Unrecognized();
  }
  if (const auto* entry = FindEntry(lower)) {
    if (entry->duck_type == LogicalTypeId::DECIMAL) {
      return Recognized(LogicalType::DECIMAL(10, 0));
    }
    return Recognized(LogicalType(entry->duck_type));
  }
  AthenaResolvedType parameterized = Unrecognized();
  if (ResolveParameterized(lower, trimmed, parameterized)) {
    return parameterized;
  }

  string name, args;
  if (!SplitGeneric(trimmed, name, args)) {
    return Unrecognized();
  }
  const auto generic = StringUtil::Lower(name);
  if (generic == "struct") {
    return ResolveStruct(args, depth);
  }
  return ResolveGeneric(generic, args, depth);
}

}  // namespace

bool IcebergMirrorSpellsAmbiguously(const LogicalType& type) {
  return TypeVisitor::Contains(type, [](const LogicalType& node) {
    return node.id() == LogicalTypeId::VARCHAR || node.id() == LogicalTypeId::TIMESTAMP;
  });
}

const AthenaTypeEntry* AthenaTypeRowsBegin() { return ATHENA_TYPE_ENTRIES; }

const AthenaTypeEntry* AthenaTypeRowsEnd() { return ATHENA_TYPE_ENTRIES + ATHENA_TYPE_ENTRY_COUNT; }

bool AthenaSpellsType(LogicalTypeId type) {
  return std::any_of(AthenaTypeRowsBegin(), AthenaTypeRowsEnd(),
                     [&](const AthenaTypeEntry& entry) { return entry.engine_spelling && entry.duck_type == type; });
}

AthenaResolvedType AthenaResolveTypeSpelling(const string& spelling) { return ResolveWithinDepth(spelling, 0); }

AthenaResolvedType AthenaResolveColumnInfo(const string& label, int64_t precision, int64_t scale) {
  const auto* entry = FindEntry(StringUtil::Lower(Trimmed(label)));
  if (!entry || !entry->column_info_parameterized) {
    return AthenaResolveTypeSpelling(label);
  }
  if (!DecimalWithinBounds(precision, scale)) {
    return Unrecognized();
  }
  return Recognized(LogicalType::DECIMAL(NumericCast<uint8_t>(precision), NumericCast<uint8_t>(scale)));
}

const AthenaTypeDecisions& AthenaDecisionsOf(LogicalTypeId type) {
  return DECISIONS_BY_TYPE[static_cast<AthenaTypeIndex>(type)];
}

LogicalType AthenaDeclaredType(const LogicalType& type) {
  return type.id() == LogicalTypeId::INVALID ? LogicalType::VARCHAR : type;
}

}  // namespace duckdb
