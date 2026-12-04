// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#ifndef FED_UNIT_VIEW_IPC_FIXTURE_HPP
#define FED_UNIT_VIEW_IPC_FIXTURE_HPP

#include <zstd.h>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "nanoarrow/ipc/flatcc_generated.h"

#define view_ns(x) FLATBUFFERS_WRAP_NAMESPACE(org_apache_arrow_flatbuf, x)

namespace view_fixture {

enum class Kind { Binary, String, List, LargeList };
enum class Shape { Flat, Struct, List };
enum class Compression { None, Zstd, Stored };

inline void Require(bool condition, const std::string& message) {
  if (!condition) {
    throw std::runtime_error(message);
  }
}

inline void Ok(int status) { Require(status == 0, "Unexpected status " + std::to_string(status)); }

inline bool IsBinary(Kind kind) { return kind == Kind::Binary || kind == Kind::String; }

inline void AppendInteger(std::vector<uint8_t>& bytes, uint64_t value, size_t width, bool big_endian = false) {
  for (size_t i = 0; i < width; ++i) {
    size_t shift = big_endian ? width - i - 1 : i;
    bytes.push_back(static_cast<uint8_t>(value >> (shift * 8)));
  }
}

inline std::vector<uint8_t> Integers(const std::vector<int64_t>& values, size_t width, bool big_endian = false) {
  std::vector<uint8_t> bytes;
  for (int64_t value : values) {
    AppendInteger(bytes, static_cast<uint64_t>(value), width, big_endian);
  }
  return bytes;
}

inline void Pad(std::vector<uint8_t>& bytes) {
  while (bytes.size() % 8 != 0) {
    bytes.push_back(0);
  }
}

struct Builder {
  flatcc_builder_t value;
  Builder() { flatcc_builder_init(&value); }
  ~Builder() { flatcc_builder_clear(&value); }
  Builder(const Builder&) = delete;
  Builder& operator=(const Builder&) = delete;
};

inline std::vector<uint8_t> Finish(Builder& builder) {
  size_t size = flatcc_builder_get_buffer_size(&builder.value);
  std::vector<uint8_t> result;
  AppendInteger(result, UINT32_MAX, 4);
  AppendInteger(result, (size + 7) / 8 * 8, 4);
  result.resize(8 + size);
  Require(flatcc_builder_copy_buffer(&builder.value, result.data() + 8, size) != nullptr,
          "Could not finish IPC message");
  Pad(result);
  return result;
}

inline void IntType(flatcc_builder_t* builder, int bits) { Ok(view_ns(Field_type_Int_create(builder, bits, true))); }

inline void ValueField(flatcc_builder_t* builder, Kind kind, Shape shape, bool dictionary, const char* name = "value") {
  Ok(view_ns(Field_name_create_str(builder, name)));
  Ok(view_ns(Field_nullable_add(builder, true)));
  if (dictionary) {
    Ok(view_ns(Field_dictionary_start(builder)));
    Ok(view_ns(DictionaryEncoding_id_add(builder, 0)));
    Ok(view_ns(DictionaryEncoding_indexType_create(builder, 8, true)));
    Ok(view_ns(Field_dictionary_end(builder)));
  }
  if (shape != Shape::Flat) {
    if (shape == Shape::Struct) {
      Ok(view_ns(Field_type_Struct__create(builder)));
    } else {
      Ok(view_ns(Field_type_List_create(builder)));
    }
    Ok(view_ns(Field_children_start(builder)));
    Ok(view_ns(Field_children_push_start(builder)));
    ValueField(builder, kind, Shape::Flat, false);
    Require(view_ns(Field_children_push_end(builder)) != nullptr, "Could not finish nested view field");
    Ok(view_ns(Field_children_end(builder)));
    return;
  }
  switch (kind) {
    case Kind::Binary:
      Ok(view_ns(Field_type_BinaryView_create(builder)));
      break;
    case Kind::String:
      Ok(view_ns(Field_type_Utf8View_create(builder)));
      break;
    case Kind::List:
      Ok(view_ns(Field_type_ListView_create(builder)));
      break;
    case Kind::LargeList:
      Ok(view_ns(Field_type_LargeListView_create(builder)));
      break;
  }
  if (!IsBinary(kind)) {
    Ok(view_ns(Field_children_start(builder)));
    Ok(view_ns(Field_children_push_start(builder)));
    Ok(view_ns(Field_name_create_str(builder, "item")));
    Ok(view_ns(Field_nullable_add(builder, true)));
    IntType(builder, 32);
    Require(view_ns(Field_children_push_end(builder)) != nullptr, "Could not finish list item field");
    Ok(view_ns(Field_children_end(builder)));
  }
}

inline std::vector<uint8_t> Schema(Kind kind, bool big_endian = false, Shape shape = Shape::Flat,
                                   bool dictionary = false, bool second_view = false, bool compressed = false) {
  Builder builder;
  auto* b = &builder.value;
  Ok(view_ns(Message_start_as_root(b)));
  Ok(view_ns(Message_version_add(b, view_ns(MetadataVersion_V5))));
  Ok(view_ns(Message_header_Schema_start(b)));
  Ok(view_ns(Schema_endianness_add(b, big_endian ? view_ns(Endianness_Big) : view_ns(Endianness_Little))));
  if (compressed) {
    const view_ns(Feature_enum_t) feature = view_ns(Feature_COMPRESSED_BODY);
    Ok(view_ns(Schema_features_create(b, &feature, 1)));
  }
  Ok(view_ns(Schema_fields_start(b)));
  Ok(view_ns(Schema_fields_push_start(b)));
  ValueField(b, kind, shape, dictionary);
  Require(view_ns(Schema_fields_push_end(b)) != nullptr, "Could not finish view field");
  if (second_view) {
    Ok(view_ns(Schema_fields_push_start(b)));
    ValueField(b, Kind::Binary, Shape::Flat, false, "other");
    Require(view_ns(Schema_fields_push_end(b)) != nullptr, "Could not finish second view field");
  }
  Ok(view_ns(Schema_fields_push_start(b)));
  Ok(view_ns(Field_name_create_str(b, "after")));
  Ok(view_ns(Field_nullable_add(b, true)));
  IntType(b, 32);
  Require(view_ns(Schema_fields_push_end(b)) != nullptr, "Could not finish scalar field");
  Ok(view_ns(Schema_fields_end(b)));
  Ok(view_ns(Message_header_Schema_end(b)));
  Require(view_ns(Message_end_as_root(b)) != 0, "Could not build view schema");
  return Finish(builder);
}

struct Payload {
  int64_t length = 4;
  std::vector<std::pair<int64_t, int64_t>> nodes;
  std::vector<std::vector<uint8_t>> buffers;
  std::vector<int64_t> counts;
  bool counts_present = false;
};

inline std::vector<std::string> ExpectedStrings(Kind kind, int variadic_count) {
  if (variadic_count == 0) {
    return {"tiny", "", "twelve-bytes", ""};
  }
  if (kind == Kind::Binary) {
    return {"tiny", "", std::string("alpha\0long-value", 16), std::string("second\xfflong-value", 17)};
  }
  return {"tiny", "", "alpha-long-value", "second-long-value"};
}

inline void AppendDescriptor(std::vector<uint8_t>& descriptors, const std::string& value, int32_t buffer_index,
                             int32_t offset, bool big_endian) {
  AppendInteger(descriptors, value.size(), 4, big_endian);
  if (value.size() <= 12) {
    descriptors.insert(descriptors.end(), value.begin(), value.end());
    descriptors.resize(descriptors.size() + 12 - value.size(), 0);
  } else {
    descriptors.insert(descriptors.end(), value.begin(), value.begin() + 4);
    AppendInteger(descriptors, buffer_index, 4, big_endian);
    AppendInteger(descriptors, offset, 4, big_endian);
  }
}

inline Payload Values(Kind kind, int variadic_count = 2, bool big_endian = false, Shape shape = Shape::Flat,
                      bool scalar = true) {
  Payload payload;
  if (shape != Shape::Flat) {
    payload.nodes.push_back({4, 0});
    payload.buffers.push_back({});
    if (shape == Shape::List) {
      payload.buffers.push_back(Integers({0, 1, 2, 3, 4}, 4, big_endian));
    }
  }
  payload.nodes.push_back({4, 1});
  payload.buffers.push_back({13});
  if (IsBinary(kind)) {
    payload.counts_present = true;
    payload.counts.push_back(variadic_count);
    auto values = ExpectedStrings(kind, variadic_count);
    std::vector<std::vector<uint8_t>> data(variadic_count);
    std::vector<uint8_t> descriptors;
    for (size_t i = 0; i < values.size(); ++i) {
      int index = i == 3 && variadic_count == 2 ? 1 : 0;
      int offset = 0;
      if (values[i].size() > 12) {
        data[index].push_back('!');
        offset = static_cast<int>(data[index].size());
        data[index].insert(data[index].end(), values[i].begin(), values[i].end());
      }
      AppendDescriptor(descriptors, values[i], index, offset, big_endian);
    }
    payload.buffers.push_back(descriptors);
    payload.buffers.insert(payload.buffers.end(), data.begin(), data.end());
  } else {
    size_t width = kind == Kind::LargeList ? 8 : 4;
    payload.buffers.push_back(Integers({3, 0, 1, 5}, width, big_endian));
    payload.buffers.push_back(Integers({2, 0, 3, 0}, width, big_endian));
    payload.nodes.push_back({5, 0});
    payload.buffers.push_back({});
    payload.buffers.push_back(Integers({11, 22, 33, 44, 55}, 4, big_endian));
  }
  if (scalar) {
    payload.nodes.push_back({4, 0});
    payload.buffers.push_back({});
    payload.buffers.push_back(Integers({10, 20, 30, 40}, 4, big_endian));
  }
  return payload;
}

inline Payload Indices(bool big_endian = false) {
  Payload payload;
  payload.nodes = {{4, 1}, {4, 0}};
  payload.buffers = {{13}, {0, 1, 2, 3}, {}, Integers({10, 20, 30, 40}, 4, big_endian)};
  return payload;
}

struct Message {
  std::vector<uint8_t> header;
  std::vector<uint8_t> body;
};

inline Message Record(const Payload& payload, Compression compression, bool dictionary = false, int8_t method = 0,
                      size_t displacement = 0) {
  Message message;
  std::vector<view_ns(Buffer_t)> buffers;
  for (const auto& value : payload.buffers) {
    Pad(message.body);
    message.body.insert(message.body.end(), value.empty() ? 0 : displacement, 0);
    int64_t offset = static_cast<int64_t>(message.body.size());
    if (!value.empty()) {
      if (compression == Compression::Zstd) {
        AppendInteger(message.body, value.size(), 8);
        std::vector<uint8_t> encoded(ZSTD_compressBound(value.size()));
        size_t size = ZSTD_compress(encoded.data(), encoded.size(), value.data(), value.size(), 1);
        Require(!ZSTD_isError(size), "Could not compress view fixture");
        message.body.insert(message.body.end(), encoded.begin(), encoded.begin() + size);
      } else {
        if (compression == Compression::Stored) {
          AppendInteger(message.body, UINT64_MAX, 8);
        }
        message.body.insert(message.body.end(), value.begin(), value.end());
      }
    }
    view_ns(Buffer_t) buffer;
    view_ns(Buffer_assign(&buffer, offset, message.body.size() - offset));
    buffers.push_back(buffer);
  }
  Pad(message.body);
  std::vector<view_ns(FieldNode_t)> nodes;
  for (const auto& value : payload.nodes) {
    view_ns(FieldNode_t) node;
    view_ns(FieldNode_assign(&node, value.first, value.second));
    nodes.push_back(node);
  }
  Builder builder;
  auto* b = &builder.value;
  Ok(view_ns(Message_start_as_root(b)));
  Ok(view_ns(Message_version_add(b, view_ns(MetadataVersion_V5))));
  Ok(view_ns(Message_bodyLength_add(b, message.body.size())));
  if (dictionary) {
    Ok(view_ns(Message_header_DictionaryBatch_start(b)));
    Ok(view_ns(DictionaryBatch_id_add(b, 0)));
    Ok(view_ns(DictionaryBatch_data_start(b)));
  } else {
    Ok(view_ns(Message_header_RecordBatch_start(b)));
  }
  Ok(view_ns(RecordBatch_length_add(b, payload.length)));
  Ok(view_ns(RecordBatch_nodes_create(b, nodes.data(), nodes.size())));
  Ok(view_ns(RecordBatch_buffers_create(b, buffers.data(), buffers.size())));
  if (payload.counts_present) {
    Ok(view_ns(RecordBatch_variadicBufferCounts_create(b, payload.counts.data(), payload.counts.size())));
  }
  if (compression != Compression::None) {
    Ok(view_ns(RecordBatch_compression_start(b)));
    Ok(view_ns(BodyCompression_codec_add(b, view_ns(CompressionType_ZSTD))));
    Ok(view_ns(BodyCompression_method_add(b, method)));
    Ok(view_ns(RecordBatch_compression_end(b)));
  }
  if (dictionary) {
    Ok(view_ns(DictionaryBatch_data_end(b)));
    Ok(view_ns(Message_header_DictionaryBatch_end(b)));
  } else {
    Ok(view_ns(Message_header_RecordBatch_end(b)));
  }
  Require(view_ns(Message_end_as_root(b)) != 0, "Could not build view batch");
  message.header = Finish(builder);
  return message;
}

inline std::vector<uint8_t> Stream(Kind kind, int variadic_count = 2, Compression compression = Compression::None,
                                   Shape shape = Shape::Flat) {
  auto result = Schema(kind, false, shape, false, false, compression != Compression::None);
  auto message = Record(Values(kind, variadic_count, false, shape), compression);
  result.insert(result.end(), message.header.begin(), message.header.end());
  result.insert(result.end(), message.body.begin(), message.body.end());
  AppendInteger(result, UINT32_MAX, 4);
  AppendInteger(result, 0, 4);
  return result;
}

}

#undef view_ns

#endif
