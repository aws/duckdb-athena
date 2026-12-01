// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "source/s3_metadata.hpp"

#include <string_view>

#include "diagnostics/failure.hpp"
#include "duckdb/common/exception.hpp"

namespace duckdb {

namespace {

void CheckStringSizeAndThrow(std::string_view& input, size_t size) {
  if (input.size() < size) {
    throw FederationError<InvalidInputException>(FederationOperation::RESULT,
                                                 "the result metadata sidecar ends inside a field");
  }
}

int64_t ReadVarIntValue(std::string_view& input);

void SkipUnknownField(std::string_view& input, int64_t tag) {
  switch (tag & 7) {
    case 0:
      ReadVarIntValue(input);
      return;
    case 1:
      CheckStringSizeAndThrow(input, 8);
      input.remove_prefix(8);
      return;
    case 2: {
      const auto length = static_cast<size_t>(ReadVarIntValue(input));
      CheckStringSizeAndThrow(input, length);
      input.remove_prefix(length);
      return;
    }
    case 5:
      CheckStringSizeAndThrow(input, 4);
      input.remove_prefix(4);
      return;
    default:
      throw FederationError<InvalidInputException>(
          FederationOperation::RESULT,
          "the result metadata sidecar carries field tag %lld, whose wire type cannot be skipped",
          static_cast<long long>(tag));
  }
}

std::string GetStringValue(std::string_view& input) {
  const auto length = static_cast<size_t>(ReadVarIntValue(input));
  CheckStringSizeAndThrow(input, length);
  auto value = input.substr(0, length);
  input.remove_prefix(length);
  return std::string(value);
}

int64_t ReadVarIntValue(std::string_view& input) {
  uint64_t result = 0;
  for (int i = 0; i < 10; i++) {
    CheckStringSizeAndThrow(input, 1);
    const auto byte = static_cast<uint8_t>(input.front());
    input.remove_prefix(1);
    result |= static_cast<uint64_t>(byte & 0x7f) << (7 * i);
    if ((byte & 0x80) == 0) {
      return static_cast<int64_t>(result);
    }
  }
  throw FederationError<InvalidInputException>(FederationOperation::RESULT,
                                               "the result metadata sidecar carries a varint that does not terminate");
}

void ParseColumnInfo(std::string_view column_field, FederationAthenaColumnMeta& column) {
  while (!column_field.empty()) {
    const auto type = ReadVarIntValue(column_field);
    switch (type) {
      case 0x0A:
        GetStringValue(column_field);
        break;
      case 0x22:
        column.name = GetStringValue(column_field);
        break;
      case 0x2A:
        GetStringValue(column_field);
        break;
      case 0x32:
        column.athena_type = GetStringValue(column_field);
        break;
      case 0x38:
        column.precision = ReadVarIntValue(column_field);
        break;
      case 0x40:
        column.scale = ReadVarIntValue(column_field);
        break;
      case 0x48:
      case 0x50:
        ReadVarIntValue(column_field);
        break;
      default:
        SkipUnknownField(column_field, type);
    }
  }
}

}  // namespace

vector<FederationAthenaColumnMeta> FederationParseAthenaMetadataSidecar(const std::string& raw_metadata) {
  std::string_view sv = raw_metadata;
  vector<FederationAthenaColumnMeta> columns;
  while (!sv.empty()) {
    const auto tag = ReadVarIntValue(sv);
    if (tag == 0x22) {
      const auto length = static_cast<size_t>(ReadVarIntValue(sv));
      CheckStringSizeAndThrow(sv, length);
      columns.emplace_back();
      ParseColumnInfo(std::string_view(sv.data(), length), columns.back());
      sv.remove_prefix(length);
      continue;
    }
    SkipUnknownField(sv, tag);
  }
  return columns;
}

}  // namespace duckdb
