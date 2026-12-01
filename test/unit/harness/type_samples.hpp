// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <set>
#include <stdexcept>
#include <string>

#include "duckdb.hpp"
#include "source/type_registry.hpp"

namespace fedtest {

inline std::set<duckdb::LogicalTypeId> RegistryTypes() {
  std::set<duckdb::LogicalTypeId> types;
  for (const auto* row = duckdb::AthenaTypeRowsBegin(); row != duckdb::AthenaTypeRowsEnd(); row++) {
    types.insert(row->duck_type);
  }
  return types;
}

inline std::set<duckdb::LogicalTypeId> TravellingConstantTypes() {
  return {
      duckdb::LogicalTypeId::BOOLEAN,      duckdb::LogicalTypeId::TINYINT,      duckdb::LogicalTypeId::SMALLINT,
      duckdb::LogicalTypeId::INTEGER,      duckdb::LogicalTypeId::BIGINT,       duckdb::LogicalTypeId::HUGEINT,
      duckdb::LogicalTypeId::UTINYINT,     duckdb::LogicalTypeId::USMALLINT,    duckdb::LogicalTypeId::UINTEGER,
      duckdb::LogicalTypeId::UBIGINT,      duckdb::LogicalTypeId::FLOAT,        duckdb::LogicalTypeId::DOUBLE,
      duckdb::LogicalTypeId::DECIMAL,      duckdb::LogicalTypeId::VARCHAR,      duckdb::LogicalTypeId::DATE,
      duckdb::LogicalTypeId::TIME,         duckdb::LogicalTypeId::TIMESTAMP,    duckdb::LogicalTypeId::TIMESTAMP_SEC,
      duckdb::LogicalTypeId::TIMESTAMP_MS, duckdb::LogicalTypeId::TIMESTAMP_NS, duckdb::LogicalTypeId::TIMESTAMP_TZ};
}

inline std::set<duckdb::LogicalTypeId> SentParameterTypes() {
  return {duckdb::LogicalTypeId::BOOLEAN,   duckdb::LogicalTypeId::TINYINT,     duckdb::LogicalTypeId::SMALLINT,
          duckdb::LogicalTypeId::INTEGER,   duckdb::LogicalTypeId::BIGINT,      duckdb::LogicalTypeId::FLOAT,
          duckdb::LogicalTypeId::DOUBLE,    duckdb::LogicalTypeId::DECIMAL,     duckdb::LogicalTypeId::VARCHAR,
          duckdb::LogicalTypeId::BLOB,      duckdb::LogicalTypeId::DATE,        duckdb::LogicalTypeId::TIME,
          duckdb::LogicalTypeId::TIMESTAMP, duckdb::LogicalTypeId::TIMESTAMP_TZ};
}

inline std::set<duckdb::LogicalTypeId> KnownArrowTypes() {
  return {
      duckdb::LogicalTypeId::BOOLEAN,      duckdb::LogicalTypeId::TINYINT,      duckdb::LogicalTypeId::SMALLINT,
      duckdb::LogicalTypeId::INTEGER,      duckdb::LogicalTypeId::BIGINT,       duckdb::LogicalTypeId::UTINYINT,
      duckdb::LogicalTypeId::USMALLINT,    duckdb::LogicalTypeId::UINTEGER,     duckdb::LogicalTypeId::UBIGINT,
      duckdb::LogicalTypeId::HUGEINT,      duckdb::LogicalTypeId::UHUGEINT,     duckdb::LogicalTypeId::FLOAT,
      duckdb::LogicalTypeId::DOUBLE,       duckdb::LogicalTypeId::DECIMAL,      duckdb::LogicalTypeId::VARCHAR,
      duckdb::LogicalTypeId::BLOB,         duckdb::LogicalTypeId::UUID,         duckdb::LogicalTypeId::DATE,
      duckdb::LogicalTypeId::TIME,         duckdb::LogicalTypeId::TIMESTAMP,    duckdb::LogicalTypeId::TIMESTAMP_SEC,
      duckdb::LogicalTypeId::TIMESTAMP_MS, duckdb::LogicalTypeId::TIMESTAMP_NS, duckdb::LogicalTypeId::TIMESTAMP_TZ};
}

inline duckdb::LogicalType SampleOf(duckdb::LogicalTypeId id) {
  switch (id) {
    case duckdb::LogicalTypeId::DECIMAL:
      return duckdb::LogicalType::DECIMAL(18, 9);
    case duckdb::LogicalTypeId::ENUM: {
      duckdb::Vector members(duckdb::LogicalType::VARCHAR, 2);
      members.SetValue(0, duckdb::Value("a"));
      members.SetValue(1, duckdb::Value("b"));
      return duckdb::LogicalType::ENUM(members, 2);
    }
    default:
      return duckdb::LogicalType(id);
  }
}

inline std::string SampleText(const duckdb::LogicalType& type) {
  if (type.IsIntegral()) {
    return "1";
  }
  if (type.IsNumeric()) {
    return "1.5";
  }
  switch (type.id()) {
    case duckdb::LogicalTypeId::BOOLEAN:
      return "true";
    case duckdb::LogicalTypeId::VARCHAR:
    case duckdb::LogicalTypeId::BLOB:
    case duckdb::LogicalTypeId::ENUM:
      return "a";
    case duckdb::LogicalTypeId::DATE:
      return "2024-07-05";
    case duckdb::LogicalTypeId::TIME:
    case duckdb::LogicalTypeId::TIME_NS:
      return "12:34:56";
    case duckdb::LogicalTypeId::TIME_TZ:
      return "12:34:56+00";
    case duckdb::LogicalTypeId::TIMESTAMP_TZ:
      return "2024-07-05 12:34:56+00";
    case duckdb::LogicalTypeId::UUID:
      return "00000000-0000-0000-0000-000000000001";
    case duckdb::LogicalTypeId::INTERVAL:
      return "1 day";
    case duckdb::LogicalTypeId::BIT:
      return "0101";
    default:
      break;
  }
  if (type.IsTemporal()) {
    return "2024-07-05 12:34:56";
  }
  throw std::runtime_error("no sample text for " + type.ToString());
}

inline std::string SampleLiteral(duckdb::LogicalTypeId id) {
  const auto type = SampleOf(id);
  const auto text = SampleText(type);
  return "CAST('" + text + "' AS " + type.ToString() + ")";
}

}
