// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstdint>
#include <stdexcept>
#include <string>

#include "duckdb.hpp"
#include "nanoarrow/nanoarrow.h"

namespace pipetest {

struct OwnedArray {
  ArrowArray array{};
  OwnedArray() { array.release = nullptr; }
  ~OwnedArray() { Reset(); }
  void Reset() {
    if (array.release) {
      ArrowArrayRelease(&array);
    }
    array.release = nullptr;
  }
  OwnedArray(const OwnedArray&) = delete;
  OwnedArray& operator=(const OwnedArray&) = delete;
};

struct OwnedSchema {
  ArrowSchema schema{};
  OwnedSchema() { schema.release = nullptr; }
  ~OwnedSchema() {
    if (schema.release) {
      ArrowSchemaRelease(&schema);
    }
  }
  OwnedSchema(const OwnedSchema&) = delete;
  OwnedSchema& operator=(const OwnedSchema&) = delete;
};

inline duckdb::vector<int64_t> IntColumn(const ArrowSchema& schema, ArrowArray& array, int64_t col = 0) {
  ArrowArrayView view;
  ArrowError error;
  if (ArrowArrayViewInitFromSchema(&view, const_cast<ArrowSchema*>(&schema), &error) != NANOARROW_OK ||
      ArrowArrayViewSetArray(&view, &array, &error) != NANOARROW_OK) {
    ArrowArrayViewReset(&view);
    throw std::runtime_error(std::string("IntColumn: ") + error.message);
  }
  duckdb::vector<int64_t> out;
  for (int64_t i = 0; i < view.length; i++) {
    out.push_back(ArrowArrayViewGetIntUnsafe(view.children[col], i));
  }
  ArrowArrayViewReset(&view);
  return out;
}

}  // namespace pipetest
