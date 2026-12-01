// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <limits>

#include "harness.hpp"
#include "sidecar_bytes.hpp"
#include "source/s3_metadata.hpp"
#include "source/type_registry.hpp"

extern "C" int LLVMFuzzerInitialize(int* argc, char*** argv) {
  const uint64_t unbounded = std::numeric_limits<int32_t>::max();
  fedfuzz::WriteSeeds(*argc, *argv,
                      {fedtest::Sidecar("q-1", "",
                                        {fedtest::SidecarColumn("id", "varchar", unbounded, 0),
                                         fedtest::SidecarColumn("d", "decimal", 10, 2),
                                         fedtest::SidecarColumn("ts", "timestamp", 3, 0)}),
                       fedtest::Sidecar("q-2", fedtest::BytesField('\x12', "") + fedtest::VarintField('\x18', 0),
                                        {fedtest::SidecarColumn("n", "integer", 10, 0)})});
  return 0;
}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
  fedfuzz::ParseOrRefuse([&] {
    for (const auto& column : duckdb::FederationParseAthenaMetadataSidecar(fedfuzz::Input(data, size))) {
      duckdb::AthenaResolveColumnInfo(column.athena_type, column.precision, column.scale);
    }
  });
  return 0;
}
