// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstring>
#include <string>
#include <utility>

#include "duckdb.hpp"
#include "nanoarrow/nanoarrow.h"
#include "nanoarrow/nanoarrow_ipc.h"

namespace fedtest {

using Int64Pairs = duckdb::vector<std::pair<int64_t, int64_t>>;

constexpr size_t MESSAGE_PREFIX_BYTES = 8;

void Ok(int code, const std::string& what, const ArrowError* error = nullptr);

ArrowBufferView ViewOf(const char* data, size_t size);

std::string Eos();

duckdb::vector<std::string> IpcMessages(const std::string& ipc);

std::string Join(const duckdb::vector<std::string>& parts, size_t from = 0, size_t to = std::string::npos);

template <class T>
std::string Bytes(T value) {
  return std::string(reinterpret_cast<const char*>(&value), sizeof(T));
}

class FlatWriter {
 public:
  struct Slot {
    int id;
    std::string bytes;
    size_t align;
  };

  std::string buf;

  void Pad(size_t align) {
    while (buf.size() % align) {
      buf.push_back('\0');
    }
  }
  template <class T>
  size_t Put(T value) {
    const size_t at = buf.size();
    buf += Bytes(value);
    return at;
  }

  void Link(size_t at, size_t target) {
    const uint32_t rel = static_cast<uint32_t>(target - at);
    std::memcpy(&buf[at], &rel, 4);
  }

  size_t Table(int nslots, const duckdb::vector<Slot>& slots, duckdb::vector<size_t>& positions);

  size_t Vector8(uint32_t count, const std::string& elements);
};

std::string OffsetSlotBytes();

template <class HeaderWriter>
std::string EncapsulatedMessage(uint8_t header_type, int64_t body_length, HeaderWriter header,
                                const std::string& body = "") {
  FlatWriter fb;
  const size_t root_offset = fb.Put<uint32_t>(0);
  duckdb::vector<size_t> pos;
  const size_t message = fb.Table(5,
                                  {{0, Bytes<int16_t>(NANOARROW_IPC_METADATA_VERSION_V5), 2},
                                   {1, Bytes<uint8_t>(header_type), 1},
                                   {2, OffsetSlotBytes(), 4},
                                   {3, Bytes<int64_t>(body_length), 8}},
                                  pos);
  fb.Link(root_offset, message);
  const size_t header_at = header(fb);
  fb.Link(pos[2], header_at);
  fb.Pad(8);
  return std::string("\xFF\xFF\xFF\xFF", 4) + Bytes<int32_t>(static_cast<int32_t>(fb.buf.size())) + fb.buf + body;
}

size_t BodyOffset(const std::string& message);

constexpr uint8_t HEADER_SCHEMA = 1;
constexpr uint8_t HEADER_DICTIONARY_BATCH = 2;
constexpr uint8_t HEADER_RECORD_BATCH = 3;

enum class BodyEncoding { PLAIN, ZSTD_STORED, ZSTD, ZSTD_OR_STORED, LZ4 };

size_t WriteRecordBatch(FlatWriter& fb, int64_t length, const Int64Pairs& nodes, const Int64Pairs& buffers,
                        BodyEncoding encoding = BodyEncoding::PLAIN, int8_t compression_method = 0);

std::string OneColumnRecordBatch(int64_t length, int64_t data_len, int64_t body_length, const std::string& body = "");

std::string EncodedBody(const duckdb::vector<std::string>& buffers, BodyEncoding encoding, Int64Pairs& layout);

std::string EncodedRecordBatch(int64_t length, const Int64Pairs& nodes, const duckdb::vector<std::string>& buffers,
                               BodyEncoding encoding, Int64Pairs* layout_out = nullptr);

std::string EncodedOneColumnRecordBatch(int64_t length, int64_t null_count, const std::string& validity,
                                        const std::string& data, BodyEncoding encoding = BodyEncoding::PLAIN);

std::string SchemaDeclaringFeature(int64_t feature);

std::string SchemaDeclaringBodyLength(int64_t body_length);

std::string SchemaWithAChildlessListField();

std::string DictionaryBatchMessage(int64_t id, int64_t length, const Int64Pairs& layout, BodyEncoding encoding,
                                   const std::string& body, bool is_delta = false);

std::string Utf8DictionaryBatch(int64_t id, const duckdb::vector<std::string>& values,
                                BodyEncoding encoding = BodyEncoding::PLAIN, bool is_delta = false,
                                const std::string& validity = std::string());

std::string DictionarySchemaMessage(ArrowType index_type = NANOARROW_TYPE_INT32);

struct FieldSpec {
  std::string name;
  ArrowType type;
  bool utf8_dictionary = false;
  duckdb::vector<FieldSpec> children;
  duckdb::vector<std::pair<std::string, std::string>> metadata;
};

std::string SchemaMessageOf(const duckdb::vector<FieldSpec>& fields);

FieldSpec EnumField(ArrowType index_type = NANOARROW_TYPE_UINT8);

std::string EnumDictionaryStream(BodyEncoding dictionary_encoding = BodyEncoding::ZSTD_STORED);

}
