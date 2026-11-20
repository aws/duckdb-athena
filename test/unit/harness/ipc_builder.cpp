// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "ipc_builder.hpp"

#include <stdexcept>

#include "nanoarrow/ipc/flatcc_generated.h"
#include "nanoarrow/nanoarrow.h"
#include "nanoarrow/nanoarrow_ipc.h"
#include "nanoarrow/nanoarrow_ipc.hpp"
#include "source/type_registry.hpp"
#include "transport/arrow_ipc/arrow_type_recovery.hpp"
#include "zstd.h"

using duckdb::vector;
using std::string;

namespace fedtest {

void Ok(int code, const string& what, const ArrowError* error) {
  if (code != NANOARROW_OK) {
    throw std::runtime_error(error ? what + ": " + error->message : what);
  }
}

ArrowBufferView ViewOf(const char* data, size_t size) {
  ArrowBufferView view;
  view.data.data = data;
  view.size_bytes = static_cast<int64_t>(size);
  return view;
}

string Eos() { return string("\xFF\xFF\xFF\xFF\x00\x00\x00\x00", 8); }

vector<string> IpcMessages(const string& ipc) {
  vector<string> out;
  nanoarrow::ipc::UniqueDecoder decoder;
  Ok(ArrowIpcDecoderInit(decoder.get()), "IpcMessages: decoder init");
  size_t pos = 0;
  while (pos + MESSAGE_PREFIX_BYTES <= ipc.size()) {
    const auto view = ViewOf(ipc.data() + pos, ipc.size() - pos);
    ArrowError error{};
    int32_t prefix = 0;
    const int peek = ArrowIpcDecoderPeekHeader(decoder.get(), view, &prefix, &error);
    if (peek == ENODATA) {
      out.push_back(ipc.substr(pos, MESSAGE_PREFIX_BYTES));
      break;
    }
    Ok(peek, "IpcMessages: bad message", &error);
    Ok(ArrowIpcDecoderVerifyHeader(decoder.get(), view, &error), "IpcMessages: bad message", &error);
    const size_t len = static_cast<size_t>(decoder->header_size_bytes) + static_cast<size_t>(decoder->body_size_bytes);
    out.push_back(ipc.substr(pos, len));
    pos += len;
  }
  return out;
}

string Join(const vector<string>& parts, size_t from, size_t to) {
  string out;
  for (size_t i = from; i < parts.size() && i < to; i++) {
    out += parts[i];
  }
  return out;
}

size_t FlatWriter::Table(int nslots, const vector<Slot>& slots, vector<size_t>& positions) {
  Pad(2);
  const size_t vtable = buf.size();
  buf.append(4 + 2 * static_cast<size_t>(nslots), '\0');
  Pad(4);
  const size_t table = Put<int32_t>(0);
  positions.clear();
  for (auto& slot : slots) {
    Pad(slot.align);
    positions.push_back(buf.size());
    buf += slot.bytes;
  }
  const uint16_t vt_size = static_cast<uint16_t>(4 + 2 * nslots);
  const uint16_t inline_size = static_cast<uint16_t>(buf.size() - table);
  std::memcpy(&buf[vtable], &vt_size, 2);
  std::memcpy(&buf[vtable + 2], &inline_size, 2);
  for (size_t k = 0; k < slots.size(); k++) {
    const uint16_t off = static_cast<uint16_t>(positions[k] - table);
    std::memcpy(&buf[vtable + 4 + 2 * static_cast<size_t>(slots[k].id)], &off, 2);
  }
  const int32_t soffset = static_cast<int32_t>(table - vtable);
  std::memcpy(&buf[table], &soffset, 4);
  return table;
}

size_t FlatWriter::Vector8(uint32_t count, const string& elements) {
  while ((buf.size() + 4) % 8) {
    buf.push_back('\0');
  }
  const size_t at = Put<uint32_t>(count);
  buf += elements;
  return at;
}

size_t BodyOffset(const string& message) {
  int32_t header = 0;
  std::memcpy(&header, message.data() + 4, sizeof(header));
  return MESSAGE_PREFIX_BYTES + static_cast<size_t>(header);
}

string OffsetSlotBytes() { return string(4, '\0'); }

size_t WriteRecordBatch(FlatWriter& fb, int64_t length, const Int64Pairs& nodes, const Int64Pairs& buffers,
                        BodyEncoding encoding, int8_t compression_method) {
  vector<size_t> pos;
  vector<FlatWriter::Slot> slots = {
      {0, Bytes<int64_t>(length), 8}, {1, OffsetSlotBytes(), 4}, {2, OffsetSlotBytes(), 4}};
  if (encoding != BodyEncoding::PLAIN) {
    slots.push_back({3, OffsetSlotBytes(), 4});
  }
  const size_t table = fb.Table(encoding == BodyEncoding::PLAIN ? 3 : 4, slots, pos);
  string node_bytes;
  for (auto& n : nodes) {
    node_bytes += Bytes(n.first) + Bytes(n.second);
  }
  const size_t nodes_at = fb.Vector8(static_cast<uint32_t>(nodes.size()), node_bytes);
  fb.Link(pos[1], nodes_at);
  string buffer_bytes;
  for (auto& b : buffers) {
    buffer_bytes += Bytes(b.first) + Bytes(b.second);
  }
  const size_t buffers_at = fb.Vector8(static_cast<uint32_t>(buffers.size()), buffer_bytes);
  fb.Link(pos[2], buffers_at);
  if (encoding != BodyEncoding::PLAIN) {
    vector<size_t> compression_pos;
    const int8_t codec = encoding == BodyEncoding::LZ4 ? 0 : 1;
    const size_t compression =
        fb.Table(2, {{0, Bytes<int8_t>(codec), 1}, {1, Bytes<int8_t>(compression_method), 1}}, compression_pos);
    fb.Link(pos[3], compression);
  }
  return table;
}

string EncodedBody(const vector<string>& buffers, BodyEncoding encoding, Int64Pairs& layout) {
  string body;
  layout.clear();
  for (auto& raw : buffers) {
    string encoded;
    if (encoding == BodyEncoding::PLAIN || raw.empty()) {
      encoded = raw;
    } else if (encoding == BodyEncoding::ZSTD_STORED) {
      encoded = Bytes<int64_t>(-1) + raw;
    } else if (encoding == BodyEncoding::LZ4) {
      encoded = Bytes<int64_t>(static_cast<int64_t>(raw.size())) + raw;
    } else {
      string compressed(ZSTD_compressBound(raw.size()), '\0');
      const size_t size = ZSTD_compress(&compressed[0], compressed.size(), raw.data(), raw.size(), 3);
      if (ZSTD_isError(size)) {
        throw std::runtime_error(string("EncodedBody: ") + ZSTD_getErrorName(size));
      }
      compressed.resize(size);
      const bool store = encoding == BodyEncoding::ZSTD_OR_STORED && size >= raw.size();
      encoded = store ? Bytes<int64_t>(-1) + raw : Bytes<int64_t>(static_cast<int64_t>(raw.size())) + compressed;
    }
    layout.emplace_back(static_cast<int64_t>(body.size()), static_cast<int64_t>(encoded.size()));
    body += encoded;
    while (body.size() % 8) {
      body.push_back('\0');
    }
  }
  return body;
}

string OneColumnRecordBatch(int64_t length, int64_t data_len, int64_t body_length, const string& body) {
  return EncapsulatedMessage(
      HEADER_RECORD_BATCH, body_length,
      [length, data_len](FlatWriter& fb) {
        return WriteRecordBatch(fb, length, {{length, 0}}, {{0, 0}, {0, data_len}});
      },
      body);
}

string EncodedRecordBatch(int64_t length, const Int64Pairs& nodes, const vector<string>& buffers, BodyEncoding encoding,
                          Int64Pairs* layout_out) {
  Int64Pairs layout;
  const string body = EncodedBody(buffers, encoding, layout);
  if (layout_out) {
    *layout_out = layout;
  }
  return EncapsulatedMessage(
      HEADER_RECORD_BATCH, static_cast<int64_t>(body.size()),
      [&](FlatWriter& fb) { return WriteRecordBatch(fb, length, nodes, layout, encoding); }, body);
}

string EncodedOneColumnRecordBatch(int64_t length, int64_t null_count, const string& validity, const string& data,
                                   BodyEncoding encoding) {
  return EncodedRecordBatch(length, {{length, null_count}}, {validity, data}, encoding);
}

string SchemaDeclaringFeature(int64_t feature) {
  return EncapsulatedMessage(HEADER_SCHEMA, 0, [feature](FlatWriter& fb) {
    vector<size_t> pos;
    const size_t table = fb.Table(4, {{1, OffsetSlotBytes(), 4}, {3, OffsetSlotBytes(), 4}}, pos);
    fb.Pad(4);
    const size_t fields_at = fb.Put<uint32_t>(0);
    fb.Link(pos[0], fields_at);
    const size_t features_at = fb.Vector8(1, Bytes<int64_t>(feature));
    fb.Link(pos[1], features_at);
    return table;
  });
}

string SchemaDeclaringBodyLength(int64_t body_length) {
  return EncapsulatedMessage(HEADER_SCHEMA, body_length, [](FlatWriter& fb) {
    vector<size_t> pos;
    const size_t table = fb.Table(4, {{1, OffsetSlotBytes(), 4}}, pos);
    fb.Pad(4);
    const size_t fields_at = fb.Put<uint32_t>(0);
    fb.Link(pos[0], fields_at);
    return table;
  });
}

string SchemaWithAChildlessListField() {
  return EncapsulatedMessage(HEADER_SCHEMA, 0, [](FlatWriter& fb) {
    vector<size_t> pos;
    const size_t table = fb.Table(4, {{1, OffsetSlotBytes(), 4}}, pos);
    fb.Pad(4);
    const size_t fields_at = fb.Put<uint32_t>(1);
    const size_t field_slot = fb.Put<uint32_t>(0);
    fb.Link(pos[0], fields_at);
    vector<size_t> field_pos;
    const size_t field = fb.Table(7,
                                  {{2, Bytes<uint8_t>(org_apache_arrow_flatbuf_Type_List), 1},
                                   {3, OffsetSlotBytes(), 4},
                                   {5, OffsetSlotBytes(), 4}},
                                  field_pos);
    fb.Link(field_slot, field);
    vector<size_t> none;
    fb.Link(field_pos[1], fb.Table(0, {}, none));
    fb.Pad(4);
    fb.Link(field_pos[2], fb.Put<uint32_t>(0));
    return table;
  });
}

string DictionaryBatchMessage(int64_t id, int64_t length, const Int64Pairs& layout, BodyEncoding encoding,
                              const string& body, bool is_delta) {
  return EncapsulatedMessage(
      HEADER_DICTIONARY_BATCH, static_cast<int64_t>(body.size()),
      [&](FlatWriter& fb) {
        vector<size_t> pos;
        const size_t table = fb.Table(
            3, {{0, Bytes<int64_t>(id), 8}, {1, OffsetSlotBytes(), 4}, {2, Bytes<uint8_t>(is_delta ? 1 : 0), 1}}, pos);
        const size_t batch = WriteRecordBatch(fb, length, {{length, 0}}, layout, encoding);
        fb.Link(pos[1], batch);
        return table;
      },
      body);
}

string Utf8DictionaryBatch(int64_t id, const vector<string>& values, BodyEncoding encoding, bool is_delta,
                           const string& validity) {
  string offsets = Bytes<int32_t>(0);
  string data;
  for (auto& v : values) {
    data += v;
    offsets += Bytes<int32_t>(static_cast<int32_t>(data.size()));
  }
  Int64Pairs layout;
  const string body = EncodedBody({validity, offsets, data}, encoding, layout);
  return DictionaryBatchMessage(id, static_cast<int64_t>(values.size()), layout, encoding, body, is_delta);
}

namespace {

string WriteSchemaMessage(const ArrowSchema& schema) {
  nanoarrow::UniqueBuffer buffer;
  nanoarrow::ipc::UniqueOutputStream output;
  nanoarrow::ipc::UniqueWriter writer;
  ArrowError error{};
  Ok(ArrowIpcOutputStreamInitBuffer(output.get(), buffer.get()), "WriteSchemaMessage: output");
  Ok(ArrowIpcWriterInit(writer.get(), output.get()), "WriteSchemaMessage: writer");
  Ok(ArrowIpcWriterWriteSchema(writer.get(), &schema, &error), "WriteSchemaMessage: schema", &error);
  return string(reinterpret_cast<const char*>(buffer->data), static_cast<size_t>(buffer->size_bytes));
}

void BuildField(ArrowSchema& out, const FieldSpec& spec) {
  Ok(ArrowSchemaSetType(&out, spec.type), "BuildField: " + spec.name);
  Ok(ArrowSchemaSetName(&out, spec.name.c_str()), "BuildField: " + spec.name);
  if (spec.utf8_dictionary) {
    Ok(ArrowSchemaAllocateDictionary(&out), "BuildField: dictionary");
    ArrowSchemaInit(out.dictionary);
    Ok(ArrowSchemaSetType(out.dictionary, NANOARROW_TYPE_STRING), "BuildField: dictionary values");
  }
  if (!spec.metadata.empty()) {
    Ok(duckdb::AppendArrowFieldMetadata(out, spec.metadata), "BuildField: metadata");
  }
  if (spec.children.empty()) {
    return;
  }
  const bool allocate = out.n_children == 0;
  if (allocate) {
    Ok(ArrowSchemaAllocateChildren(&out, static_cast<int64_t>(spec.children.size())), "BuildField: children");
  }
  if (out.n_children != static_cast<int64_t>(spec.children.size())) {
    throw std::runtime_error("BuildField: " + spec.name + " takes " + std::to_string(out.n_children) + " children");
  }
  for (size_t i = 0; i < spec.children.size(); i++) {
    if (allocate) {
      ArrowSchemaInit(out.children[i]);
    }
    BuildField(*out.children[i], spec.children[i]);
  }
}

}

string SchemaMessageOf(const vector<FieldSpec>& fields) {
  FieldSpec root;
  root.type = NANOARROW_TYPE_STRUCT;
  root.children = fields;
  nanoarrow::UniqueSchema schema;
  ArrowSchemaInit(schema.get());
  BuildField(*schema.get(), root);
  return WriteSchemaMessage(*schema.get());
}

string DictionarySchemaMessage(ArrowType index_type) { return SchemaMessageOf({FieldSpec{"e", index_type, true, {}}}); }

FieldSpec EnumField(ArrowType index_type) {
  return FieldSpec{"en",
                   index_type,
                   true,
                   {},
                   {{"ATHENA:Type", "ENUM"},
                    {"ATHENA:TypeDetail", "ENUM"},
                    {"ATHENA:type", "ENUM"},
                    {duckdb::ATHENA_TYPE_DETAILS_KEY, "ENUM"}}};
}

string EnumDictionaryStream(BodyEncoding dictionary_encoding) {
  const FieldSpec en = EnumField();
  const vector<string> members{"sad", "happy"};
  const int64_t dictionary_id = 0;
  const bool is_delta = false;
  const int64_t one_row = 1;
  const int64_t no_nulls = 0;
  const string all_valid("\xff", 1);
  const string index_of_happy("\x01", 1);
  return SchemaMessageOf({en}) + Utf8DictionaryBatch(dictionary_id, members, dictionary_encoding, is_delta, all_valid) +
         EncodedOneColumnRecordBatch(one_row, no_nulls, all_valid, index_of_happy, BodyEncoding::ZSTD_STORED) + Eos();
}

}
