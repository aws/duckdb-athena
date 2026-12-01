// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <cstdlib>

#include "arrow_output.hpp"
#include "engine/register.hpp"
#include "fixture.hpp"
#include "harness.hpp"
#include "ipc_builder.hpp"
#include "served_get.hpp"
#include "transport/arrow_ipc/arrow_type_recovery.hpp"
#include "transport/arrow_ipc/ipc_pipeline.hpp"
#include "zstd_ipc.hpp"

namespace {

fedtest::FedTestDB& Fixture() {
  static fedtest::FedTestDB t;
  return t;
}

}  // namespace

extern "C" int LLVMFuzzerInitialize(int* argc, char*** argv) {
  const auto rows = fedtest::ArrowIpcFromQuery(
      Fixture().con, "SELECT range::INTEGER AS i, repeat('v', 64) || range AS s, range * 1.5 AS d FROM range(64)");
  const auto compressed = fedtest::ZstdCompressedIpc(rows);
  if (compressed.compressed_buffers == 0) {
    std::abort();
  }
  const auto tagged =
      fedtest::ArrowIpcFromQuery(Fixture().con, "SELECT '00000000-0000-0000-0000-000000000001' AS u",
                                 fedtest::FieldMetadata{{"u", {{duckdb::FedNames().type_details_key, "UUID"}}}});
  const auto tuples = fedtest::ArrowIpcFromQuery(Fixture().con, "SELECT ROW(1, 'x') AS r, [ROW(1, 'x')] AS l");
  fedfuzz::WriteSeeds(*argc, *argv,
                      {rows, compressed.bytes, tagged, tuples, fedtest::EnumDictionaryStream(),
                       fedtest::SchemaDeclaringFeature(NANOARROW_IPC_FEATURE_COMPRESSED_BODY) + fedtest::Eos(),
                       fedtest::SchemaDeclaringBodyLength(2LL * 1024 * 1024 * 1024)});
  return 0;
}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
  auto& t = Fixture();
  t.http->ClearRequests();
  pipetest::ServeGet(t, fedfuzz::Input(data, size));
  auto http = pipetest::OpenGet(t);
  duckdb::FederationIpcPipeline pipeline(*http, 1, duckdb::FederationIpcPipeline::DEFAULT_BUDGET_BYTES);
  fedfuzz::ParseOrRefuse([&] {
    pipetest::OwnedSchema schema;
    pipeline.CopySchema(schema.schema);
    duckdb::FlattenTopLevelColumns(schema.schema);
    fedfuzz::ParseOrRefuse([&] {
      const auto declared = duckdb::DeclaredWithSourceTypeDetails(t.Context(), schema.schema, {});
      duckdb::RecoverUntaggedColumnTypes(schema.schema, declared);
    });
    for (;;) {
      pipetest::OwnedArray batch;
      pipeline.NextBatch(batch.array);
      if (!batch.array.release) {
        break;
      }
    }
    http->VerifyComplete();
  });
  fedfuzz::ParseOrRefuse([&] {
    pipetest::OwnedArray batch;
    pipeline.NextBatch(batch.array);
  });
  return 0;
}
