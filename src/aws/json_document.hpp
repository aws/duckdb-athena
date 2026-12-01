// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "diagnostics/failure.hpp"
#include "duckdb.hpp"
#include "duckdb/common/exception.hpp"
#include "yyjson.hpp"

namespace duckdb {

struct JsonDocument {
  explicit JsonDocument(const string& text, const string& what) {
    doc = duckdb_yyjson::yyjson_read(text.c_str(), text.size(), 0);
    if (!doc) {
      throw FederationError<IOException>(FederationOperation::REQUEST, "%s did not answer JSON", what);
    }
    root = duckdb_yyjson::yyjson_doc_get_root(doc);
    if (!root || !duckdb_yyjson::yyjson_is_obj(root)) {
      duckdb_yyjson::yyjson_doc_free(doc);
      throw FederationError<IOException>(FederationOperation::REQUEST, "%s answered JSON that is not an object", what);
    }
  }
  ~JsonDocument() { duckdb_yyjson::yyjson_doc_free(doc); }
  JsonDocument(const JsonDocument&) = delete;
  JsonDocument& operator=(const JsonDocument&) = delete;

  duckdb_yyjson::yyjson_doc* doc = nullptr;
  duckdb_yyjson::yyjson_val* root = nullptr;
};

inline string ReadString(duckdb_yyjson::yyjson_val* obj, const char* field) {
  if (!obj) {
    return string();
  }
  auto* val = duckdb_yyjson::yyjson_obj_get(obj, field);
  if (!val || !duckdb_yyjson::yyjson_is_str(val)) {
    return string();
  }
  return string(duckdb_yyjson::yyjson_get_str(val), duckdb_yyjson::yyjson_get_len(val));
}

}
