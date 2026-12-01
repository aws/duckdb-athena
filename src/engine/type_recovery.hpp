// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "duckdb.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/parser/tableref.hpp"

namespace duckdb {

using DeclaredTypeMap = case_insensitive_map_t<LogicalType>;

bool IsRecoverableType(const LogicalType& type);

bool NeedsTextForm(const LogicalType& type);

bool TextFormRecoverable(const LogicalType& type);

template <class Declared>
typename Declared::const_iterator FindDeclaredName(const string& arrived, const Declared& declared) {
  if (arrived.size() >= 2 && arrived[0] == '_' && arrived[1] == '_') {
    return declared.end();
  }
  auto direct = declared.find(arrived);
  if (direct != declared.end()) {
    return direct;
  }
  const auto sep = arrived.find("__");
  if (sep != string::npos && sep + 2 < arrived.size()) {
    return declared.find(arrived.substr(sep + 2));
  }
  return declared.end();
}

const LogicalType* LookupDeclaredType(const string& arrived, const DeclaredTypeMap& declared);

unique_ptr<TableRef> ApplyTypeRecovery(unique_ptr<TableRef> scan, const vector<pair<string, string>>& arrived,
                                       const DeclaredTypeMap& declared);

}  // namespace duckdb
