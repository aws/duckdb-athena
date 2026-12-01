// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <algorithm>
#include <cstring>

#include "mock_athena.hpp"
#include "nanoarrow/nanoarrow_ipc.hpp"
#include "view_ipc_fixture.hpp"

using namespace fedtest;
using std::string;

#define ns(x) FLATBUFFERS_WRAP_NAMESPACE(org_apache_arrow_flatbuf, x)

namespace {

void TypeDetails(flatcc_builder_t* builder, const char* type) {
  view_fixture::Ok(ns(Field_custom_metadata_start(builder)));
  view_fixture::Ok(ns(Field_custom_metadata_push_start(builder)));
  view_fixture::Ok(ns(KeyValue_key_create_str(builder, "ATHENA:type_details")));
  view_fixture::Ok(ns(KeyValue_value_create_str(builder, type)));
  view_fixture::Require(ns(Field_custom_metadata_push_end(builder)) != nullptr, "Could not finish type metadata");
  view_fixture::Ok(ns(Field_custom_metadata_end(builder)));
}

std::vector<uint8_t> AthenaViewSchema(view_fixture::Kind kind, bool compressed) {
  view_fixture::Builder builder;
  auto* b = &builder.value;
  view_fixture::Ok(ns(Message_start_as_root(b)));
  view_fixture::Ok(ns(Message_version_add(b, ns(MetadataVersion_V5))));
  view_fixture::Ok(ns(Message_header_Schema_start(b)));
  if (compressed) {
    const ns(Feature_enum_t) feature = ns(Feature_COMPRESSED_BODY);
    view_fixture::Ok(ns(Schema_features_create(b, &feature, 1)));
  }
  view_fixture::Ok(ns(Schema_fields_start(b)));
  view_fixture::Ok(ns(Schema_fields_push_start(b)));
  view_fixture::ValueField(b, kind, view_fixture::Shape::Flat, false);
  TypeDetails(b, kind == view_fixture::Kind::Binary   ? "BLOB"
                 : kind == view_fixture::Kind::String ? "VARCHAR"
                                                      : "INTEGER[]");
  view_fixture::Require(ns(Schema_fields_push_end(b)) != nullptr, "Could not finish view field");
  view_fixture::Ok(ns(Schema_fields_push_start(b)));
  view_fixture::Ok(ns(Field_name_create_str(b, "after")));
  view_fixture::Ok(ns(Field_nullable_add(b, true)));
  view_fixture::IntType(b, 32);
  TypeDetails(b, "INTEGER");
  view_fixture::Require(ns(Schema_fields_push_end(b)) != nullptr, "Could not finish scalar field");
  view_fixture::Ok(ns(Schema_fields_end(b)));
  view_fixture::Ok(ns(Message_header_Schema_end(b)));
  view_fixture::Require(ns(Message_end_as_root(b)) != 0, "Could not build Athena view schema");
  return view_fixture::Finish(builder);
}

string ViewStream(view_fixture::Kind kind, int count, view_fixture::Compression compression) {
  auto bytes = AthenaViewSchema(kind, compression != view_fixture::Compression::None);
  const auto batch = view_fixture::Record(view_fixture::Values(kind, count), compression);
  bytes.insert(bytes.end(), batch.header.begin(), batch.header.end());
  bytes.insert(bytes.end(), batch.body.begin(), batch.body.end());
  view_fixture::AppendInteger(bytes, UINT32_MAX, 4);
  view_fixture::AppendInteger(bytes, 0, 4);
  return string(bytes.begin(), bytes.end());
}

string ViewSchema(view_fixture::Kind kind) {
  auto bytes = AthenaViewSchema(kind, true);
  view_fixture::AppendInteger(bytes, UINT32_MAX, 4);
  view_fixture::AppendInteger(bytes, 0, 4);
  return string(bytes.begin(), bytes.end());
}

string DeclaredType(view_fixture::Kind kind) {
  switch (kind) {
    case view_fixture::Kind::Binary:
      return "binary";
    case view_fixture::Kind::String:
      return "string";
    default:
      return "array<int>";
  }
}

string ExpectedViews(view_fixture::Kind kind, int count) {
  if (!view_fixture::IsBinary(kind)) {
    return "[44, 55]|10;NULL|20;[22, 33, 44]|30;[]|40";
  }
  const auto values = view_fixture::ExpectedStrings(kind, count);
  std::vector<string> rows;
  for (size_t i = 0; i < values.size(); i++) {
    string value = i == 1 ? "NULL" : values[i];
    if (i != 1 && kind == view_fixture::Kind::Binary) {
      value = duckdb::Value::BLOB_RAW(values[i]).ToString();
    }
    rows.push_back(value + "|" + std::to_string((i + 1) * 10));
  }
  return Joined(rows);
}

}

#undef ns

FED_TEST(CatalogBindReadsViewEncodings) {
  for (auto kind : {view_fixture::Kind::Binary, view_fixture::Kind::String, view_fixture::Kind::List,
                    view_fixture::Kind::LargeList}) {
    for (bool fallback : {false, true}) {
      FedTestDB t;
      MockAthena athena(t);
      athena.AddTable("sample", Table("items", {{"value", DeclaredType(kind)}, {"after", "int"}}),
                      "SELECT 1 AS value, 10 AS after");
      FastPolling(t);
      AttachAthena(t);
      if (fallback) {
        NoPushdown(t);
      }
      t.Query("SET arrow_output_version = '1.4'");
      t.Query("SET produce_arrow_string_view = true");
      t.Query("SET arrow_output_list_view = true");
      t.Query("PREPARE views AS SELECT value, after FROM ath.sample.items");
      Check(athena.Submissions().empty(), "view output settings bind without an Athena query");
      size_t executions = 0;
      for (auto compression :
           {view_fixture::Compression::None, view_fixture::Compression::Zstd, view_fixture::Compression::Stored}) {
        for (int count : {0, 2, 1, 0}) {
          const string payload = ViewStream(kind, count, compression);
          athena.rewrite_stream = [payload](const string&, const string&) { return payload; };
          CheckEq(Joined(t.Rows("EXECUTE views")), ExpectedViews(kind, count),
                  "prepared scan reads the actual view encoding");
          Check(athena.Submissions().size() == ++executions, "each prepared view scan submits one query");
        }
      }
    }
  }
}

FED_TEST(MetadataBindReadsViewEncodings) {
  for (auto kind : {view_fixture::Kind::Binary, view_fixture::Kind::String, view_fixture::Kind::List,
                    view_fixture::Kind::LargeList}) {
    FedTestDB t;
    MockAthena athena(t);
    athena.AddTable("sample", Table("items", {{"value", DeclaredType(kind)}, {"after", "int"}}),
                    "SELECT 1 AS value, 10 AS after");
    FastPolling(t);
    AttachAthena(t);
    const string metadata = ViewSchema(kind);
    const string payload = ViewStream(kind, 2, view_fixture::Compression::Zstd);
    athena.rewrite_stream = [metadata, payload](const string& sql, const string&) {
      return Contains(sql, "\n) LIMIT 0") ? metadata : payload;
    };
    t.Query("PREPARE views AS SELECT * FROM athena_query('ath', 'SELECT value, after FROM sample.items')");
    Check(athena.Submissions().size() == 1, "arbitrary SQL obtains its view schema with one metadata query");
    CheckEq(Joined(t.Rows("EXECUTE views")), ExpectedViews(kind, 2), "metadata-bound scan reads view buffers");
    CheckEq(Joined(t.Rows("EXECUTE views")), ExpectedViews(kind, 2), "view schema supports prepared reuse");
    Check(athena.Submissions().size() == 3, "each metadata-bound execution submits one data query");
  }
}

namespace {

ArrowBufferView BufferView(const std::vector<uint8_t>& bytes) {
  ArrowBufferView view = {};
  view.data.as_uint8 = bytes.data();
  view.size_bytes = static_cast<int64_t>(bytes.size());
  return view;
}

}

FED_TEST(NanoarrowEndianConversionReadsUnalignedBuffers) {
  struct Case {
    const char* format;
    size_t width;
    size_t swap_width;
  };
  const Case cases[] = {{"s", 2, 2},
                        {"i", 4, 4},
                        {"l", 8, 8},
                        {"d:9,0,32", 4, 4},
                        {"d:18,0,64", 8, 8},
                        {"d:38,0", 16, 16},
                        {"d:76,0,256", 32, 32},
                        {"tiD", 8, 4}};
  const auto opposite = ArrowIpcSystemEndianness() == NANOARROW_IPC_ENDIANNESS_LITTLE ? NANOARROW_IPC_ENDIANNESS_BIG
                                                                                      : NANOARROW_IPC_ENDIANNESS_LITTLE;
  for (const auto& item : cases) {
    for (size_t displacement : {size_t(0), size_t(1), size_t(3), size_t(7)}) {
      nanoarrow::UniqueSchema schema;
      ArrowSchemaInit(schema.get());
      view_fixture::Ok(ArrowSchemaSetTypeStruct(schema.get(), 1));
      view_fixture::Ok(ArrowSchemaSetFormat(schema->children[0], item.format));
      std::vector<uint8_t> expected(item.width * 2);
      for (size_t i = 0; i < expected.size(); ++i) {
        expected[i] = static_cast<uint8_t>(i + 1);
      }
      auto encoded = expected;
      for (size_t i = 0; i < encoded.size(); i += item.swap_width) {
        std::reverse(encoded.begin() + i, encoded.begin() + i + item.swap_width);
      }
      view_fixture::Payload payload;
      payload.length = 2;
      payload.nodes = {{2, 0}};
      payload.buffers = {{}, encoded};
      const auto message = view_fixture::Record(payload, view_fixture::Compression::None, false, 0, displacement);
      nanoarrow::ipc::UniqueDecoder decoder;
      view_fixture::Ok(ArrowIpcDecoderInit(decoder.get()));
      ArrowError error = {};
      view_fixture::Ok(ArrowIpcDecoderSetSchema(decoder.get(), schema.get(), &error));
      view_fixture::Ok(ArrowIpcDecoderSetEndianness(decoder.get(), opposite));
      view_fixture::Ok(ArrowIpcDecoderVerifyHeader(decoder.get(), BufferView(message.header), &error));
      view_fixture::Ok(ArrowIpcDecoderDecodeHeader(decoder.get(), BufferView(message.header), &error));
      nanoarrow::UniqueArray array;
      const int result = ArrowIpcDecoderDecodeArray(decoder.get(), BufferView(message.body), -1, array.get(),
                                                    NANOARROW_VALIDATION_LEVEL_FULL, &error);
      Check(result == NANOARROW_OK, "opposite-endian buffer decodes: " + std::string(error.message));
      if (result == NANOARROW_OK) {
        Check(array->length == 2 && array->n_children == 1, "decoded batch retains its shape");
        Check(std::memcmp(array->children[0]->buffers[1], expected.data(), expected.size()) == 0,
              "aligned and unaligned endian conversion preserves both values");
      }
    }
  }
}
