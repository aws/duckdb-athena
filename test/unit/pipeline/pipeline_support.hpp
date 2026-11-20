// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <chrono>
#include <condition_variable>
#include <cstring>
#include <map>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "duckdb.hpp"
#include "fixture.hpp"
#include "ipc_builder.hpp"
#include "nanoarrow/nanoarrow.h"
#include "nanoarrow/nanoarrow_ipc.h"
#include "transport/arrow_ipc/fragment_stream.hpp"
#include "transport/arrow_ipc/ipc_pipeline.hpp"
#include "transport/chunk_queue.hpp"
#include "transport/http_stream.hpp"
#include "unit.hpp"

namespace pipetest {

using fedtest::IpcMessages;

//===--------------------------------------------------------------------===//
// Reading what a pipeline produced
//===--------------------------------------------------------------------===//

//! Owns an ArrowArray and releases it.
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

//! Integer values of column `col` of `array`, read through a view built from `schema`.
duckdb::vector<int64_t> IntColumn(const ArrowSchema& schema, ArrowArray& array, int64_t col = 0);

//===--------------------------------------------------------------------===//
// Byte sources
//===--------------------------------------------------------------------===//

fedtest::FakeResponse GetBody(const std::string& body, duckdb::idx_t chunk = 0);

duckdb::FederationSignedGetRequest StreamRequest();

//! Answer every GET on `t` with `body` and a matching Content-Length, delivered in `chunk` pieces.
void ServeGet(fedtest::FedTestDB& t, const std::string& body, duckdb::idx_t chunk = 0);

//! A started signed-GET stream reading whatever ServeGet installed.
duckdb::unique_ptr<duckdb::FederationHttpStream> OpenGet(fedtest::FedTestDB& t,
                                                         duckdb::idx_t queue_bytes = 4ULL * 1024 * 1024);

}  // namespace pipetest
