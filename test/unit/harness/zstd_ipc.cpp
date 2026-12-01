// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "zstd_ipc.hpp"

#include <cstring>
#include <stdexcept>
#include <utility>

#include "ipc_builder.hpp"
#include "nanoarrow/nanoarrow.h"
#include "nanoarrow/nanoarrow_ipc.h"
#include "nanoarrow/nanoarrow_ipc.hpp"

namespace fedtest {

using duckdb::vector;
using std::string;

namespace {

struct BatchLayout {
  Int64Pairs nodes;
  vector<string> buffers;
};

void WalkColumns(const ArrowArrayView& view, BatchLayout& out) {
  for (int64_t c = 0; c < view.n_children; c++) {
    auto& child = *view.children[c];
    if (child.dictionary || child.offset != 0 || child.n_variadic_buffers != 0) {
      throw std::runtime_error("ZstdCompressedIpc: dictionary, offset and variadic-buffer columns are not rewritten");
    }
    out.nodes.emplace_back(child.length, child.null_count);
    for (int b = 0; b < NANOARROW_MAX_FIXED_BUFFERS && child.layout.buffer_type[b] != NANOARROW_BUFFER_TYPE_NONE; b++) {
      const auto& raw = child.buffer_views[b];
      out.buffers.emplace_back(raw.data.as_char, static_cast<size_t>(raw.size_bytes));
    }
    WalkColumns(child, out);
  }
}

void CountEncodings(const string& body, const Int64Pairs& entries, ZstdIpc& counts) {
  for (auto& entry : entries) {
    if (entry.second == 0) {
      continue;
    }
    int64_t prefix = 0;
    std::memcpy(&prefix, body.data() + entry.first, sizeof(prefix));
    (prefix < 0 ? counts.stored_buffers : counts.compressed_buffers)++;
  }
}

string CompressedBatchMessage(const ArrowArrayView& batch, ZstdIpc& counts) {
  BatchLayout layout;
  WalkColumns(batch, layout);
  Int64Pairs entries;
  const string message =
      EncodedRecordBatch(batch.length, layout.nodes, layout.buffers, BodyEncoding::ZSTD_OR_STORED, &entries);
  CountEncodings(message.substr(BodyOffset(message)), entries, counts);
  return message;
}

}  // namespace

ZstdIpc ZstdCompressedIpc(const string& ipc) {
  nanoarrow::ipc::UniqueDecoder decoder;
  nanoarrow::UniqueSchema schema;
  ArrowError error{};
  Ok(ArrowIpcDecoderInit(decoder.get()), "ZstdCompressedIpc: decoder");
  ZstdIpc out;
  size_t consumed = 0;
  for (const auto& message : IpcMessages(ipc)) {
    consumed += message.size();
    if (message.size() == 8) {
      out.bytes += message;
      continue;
    }
    Ok(ArrowIpcDecoderDecodeHeader(decoder.get(), ViewOf(message.data(), message.size()), &error),
       "ZstdCompressedIpc: message header", &error);
    if (decoder->message_type == NANOARROW_IPC_MESSAGE_TYPE_SCHEMA) {
      Ok(ArrowIpcDecoderDecodeSchema(decoder.get(), schema.get(), &error), "ZstdCompressedIpc: schema", &error);
      Ok(ArrowIpcDecoderSetSchema(decoder.get(), schema.get(), &error), "ZstdCompressedIpc: set schema", &error);
    }
    if (decoder->message_type != NANOARROW_IPC_MESSAGE_TYPE_RECORD_BATCH) {
      out.bytes += message;
      continue;
    }
    const auto header_size = static_cast<size_t>(decoder->header_size_bytes);
    ArrowArrayView* batch = nullptr;
    const auto body = ViewOf(message.data() + header_size, message.size() - header_size);
    Ok(ArrowIpcDecoderDecodeArrayView(decoder.get(), body, -1, &batch, &error), "ZstdCompressedIpc: record batch",
       &error);
    out.bytes += CompressedBatchMessage(*batch, out);
    out.record_batches++;
  }
  if (consumed != ipc.size()) {
    throw std::runtime_error("ZstdCompressedIpc: " + std::to_string(ipc.size() - consumed) +
                             " bytes after the last message");
  }
  return out;
}

}  // namespace fedtest
