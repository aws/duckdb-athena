// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "transport/arrow_ipc/ipc_pipeline.hpp"

#include <chrono>
#include <cstdlib>
#include <cstring>

#include "diagnostics/failure.hpp"
#include "diagnostics/log.hpp"
#include "engine/catalog.hpp"
#include "transport/arrow_ipc/arrow_type_recovery.hpp"
#include "transport/arrow_ipc/fragment_stream.hpp"
#include "transport/chunk_queue.hpp"
#include "transport/http_stream.hpp"

namespace duckdb {

namespace {

constexpr const char* DECODER_INIT_FAILED = "could not initialise the Arrow IPC decoder";

constexpr const char* BATCH_OUT_OF_MEMORY = "out of memory decoding an Arrow IPC record batch";

void CheckIpc(int code, const ArrowError& error, const char* what) {
  if (code == NANOARROW_OK) {
    return;
  }
  const char* detail = error.message[0] ? error.message : "no detail reported";
  throw FederationError<IOException>(FederationOperation::RESULT, "%s: %s", what, detail);
}

constexpr int64_t MAX_HEADER_BYTES = 64LL * 1024 * 1024;

constexpr int64_t MAX_BODY_BYTES = 4LL * 1024 * 1024 * 1024;

constexpr int64_t READ_CHUNK_BYTES = 8LL * 1024 * 1024;

void ReadDeclared(FederationHttpStream& http, ArrowBuffer& buffer, int64_t declared, const char* section) {
  int64_t received = 0;
  while (received < declared) {
    const int64_t step = MinValue(declared - received, READ_CHUNK_BYTES);
    if (ArrowBufferReserve(&buffer, step) != NANOARROW_OK) {
      throw FederationError<IOException>(FederationOperation::RESULT,
                                         "out of memory reading a %lld-byte Arrow IPC message %s",
                                         static_cast<long long>(declared), section);
    }
    const idx_t got = http.Read(reinterpret_cast<char*>(buffer.data) + buffer.size_bytes, NumericCast<idx_t>(step));
    buffer.size_bytes += NumericCast<int64_t>(got);
    received += NumericCast<int64_t>(got);
    if (NumericCast<int64_t>(got) != step) {
      throw FederationError<IOException>(
          FederationOperation::RESULT,
          "an Arrow IPC message declared a %lld-byte %s but only %llu bytes arrived, so the result is "
          "incomplete",
          static_cast<long long>(declared), section, static_cast<unsigned long long>(received));
    }
  }
}

bool HasDictionary(const ArrowSchema& schema) {
  if (schema.dictionary) {
    return true;
  }
  for (int64_t i = 0; i < schema.n_children; i++) {
    if (schema.children && schema.children[i] && HasDictionary(*schema.children[i])) {
      return true;
    }
  }
  return false;
}

int64_t SumBufferBytes(const ArrowArrayView& view) {
  int64_t total = 0;
  for (int i = 0; i < NANOARROW_MAX_FIXED_BUFFERS; i++) {
    total += view.buffer_views[i].size_bytes;
  }
  for (int32_t i = 0; i < view.n_variadic_buffers; i++) {
    if (view.variadic_buffer_sizes) {
      total += view.variadic_buffer_sizes[i];
    }
  }
  for (int64_t i = 0; i < view.n_children; i++) {
    if (view.children && view.children[i]) {
      total += SumBufferBytes(*view.children[i]);
    }
  }
  if (view.dictionary) {
    total += SumBufferBytes(*view.dictionary);
  }
  return total;
}

}

FederationIpcPipeline::FederationIpcPipeline(FederationHttpStream& http, idx_t decode_threads, idx_t budget_bytes)
    : http_(http),
      decode_threads_(MaxValue<idx_t>(1, decode_threads)),
      budget_bytes_(MaxValue<idx_t>(1, budget_bytes)) {
  schema_.release = nullptr;
  use_shared_buffers_ = ArrowSharedBufferIsThreadSafe() != 0;
  serial_ = decode_threads_ <= 1;
}

FederationIpcPipeline::~FederationIpcPipeline() {
  Cancel();
  for (auto& worker : workers_) {
    if (worker->thread.joinable()) {
      worker->thread.join();
    }
  }
  if (dictionaries_ready_) {
    ArrowIpcDictionariesReset(&dictionaries_);
  }
  for (auto& entry : ready_) {
    if (entry.second.array.release) {
      ArrowArrayRelease(&entry.second.array);
    }
  }
  ready_.clear();
  if (schema_.release) {
    ArrowSchemaRelease(&schema_);
  }
  FEDERATION_TRANSPORT_LOG_FINAL(http_.TraceLogger(),
                                 "[fedipc] closing: threads=%llu budget=%llu peak_held=%llu batches=%llu",
                                 (unsigned long long)decode_threads_, (unsigned long long)budget_bytes_,
                                 (unsigned long long)peak_held_bytes_, (unsigned long long)batches_emitted_);
}

void FederationIpcPipeline::CheckInterrupt() { http_.ThrowIfInterrupted(); }

void FederationIpcPipeline::Cancel() {
  {
    lock_guard<mutex> guard(lock_);
    cancelled_ = true;
  }
  cv_.notify_all();
  NotifyReady();
  http_.Abort();
}

bool FederationIpcPipeline::FrameNext(FramedMessage& msg, ArrowIpcDecoder& decoder) {
  ArrowError error;
  ArrowErrorInit(&error);

  msg.header.size_bytes = 0;
  msg.body.size_bytes = 0;
  msg.type = NANOARROW_IPC_MESSAGE_TYPE_UNINITIALIZED;
  msg.held_bytes = 0;

  if (ArrowBufferReserve(&msg.header, 8) != NANOARROW_OK) {
    throw FederationError<IOException>(FederationOperation::RESULT,
                                       "out of memory reading an Arrow IPC message header");
  }
  idx_t got = http_.Read(reinterpret_cast<char*>(msg.header.data), 8);
  if (got == 0) {
    return false;
  }
  if (got != 8) {
    throw FederationError<IOException>(
        FederationOperation::RESULT,
        "the Arrow IPC stream ended after %llu of the 8 bytes that begin a message, so the result is "
        "incomplete",
        static_cast<unsigned long long>(got));
  }
  msg.header.size_bytes = 8;

  ArrowBufferView view;
  view.data.data = msg.header.data;
  view.size_bytes = msg.header.size_bytes;
  int32_t prefix_size = 0;
  const int peek = ArrowIpcDecoderPeekHeader(&decoder, view, &prefix_size, &error);
  if (peek == ENODATA) {
    return false;
  }
  CheckIpc(peek, error, "reading an Arrow IPC message prefix");
  if (prefix_size != 8) {
    throw FederationError<IOException>(
        FederationOperation::RESULT,
        "the Arrow IPC stream uses the pre-1.0 four-byte message prefix, which this extension does not "
        "read");
  }
  const int64_t rest = static_cast<int64_t>(decoder.header_size_bytes) - 8;
  if (rest < 0 || rest > MAX_HEADER_BYTES) {
    throw FederationError<IOException>(FederationOperation::RESULT,
                                       "an Arrow IPC message declared a %lld-byte header, which no real message has",
                                       static_cast<long long>(decoder.header_size_bytes));
  }
  if (rest > 0) {
    ReadDeclared(http_, msg.header, rest, "header");
  }

  view.data.data = msg.header.data;
  view.size_bytes = msg.header.size_bytes;
  CheckIpc(ArrowIpcDecoderVerifyHeader(&decoder, view, &error), error, "verifying an Arrow IPC message header");
  CheckIpc(ArrowIpcDecoderDecodeHeader(&decoder, view, &error), error, "decoding an Arrow IPC message header");
  msg.type = decoder.message_type;

  const int64_t body = decoder.body_size_bytes;
  if (body < 0 || body > MAX_BODY_BYTES) {
    throw FederationError<IOException>(FederationOperation::RESULT,
                                       "an Arrow IPC message declared a %lld-byte body, which no real message has",
                                       static_cast<long long>(body));
  }
  if (body > 0) {
    ReadDeclared(http_, msg.body, body, "body");
  }
  msg.held_bytes = NumericCast<idx_t>(msg.header.size_bytes + msg.body.size_bytes);
  return true;
}

void FederationIpcPipeline::ReadSchema() {
  RunRememberingFailure([&] {
    if (!schema_ready_) {
      ReadSchemaOnce();
    }
  });
}

void FederationIpcPipeline::ReadSchemaOnce() {
  serial_worker_ = make_uniq<Worker>();
  if (ArrowIpcDecoderInit(&serial_worker_->decoder) != NANOARROW_OK) {
    throw FederationError<IOException>(FederationOperation::RESULT, DECODER_INIT_FAILED);
  }
  serial_worker_->decoder_ready = true;

  FramedMessage message;
  if (!FrameNext(message, serial_worker_->decoder)) {
    throw FederationError<IOException>(FederationOperation::RESULT,
                                       "the Arrow IPC stream is empty, with no schema message");
  }
  if (message.type != NANOARROW_IPC_MESSAGE_TYPE_SCHEMA) {
    throw FederationError<IOException>(FederationOperation::RESULT,
                                       "the first message of the Arrow IPC stream is not a schema");
  }

  ArrowError error;
  ArrowErrorInit(&error);
  endianness_ = serial_worker_->decoder.endianness;
  const int32_t feature_flags = serial_worker_->decoder.feature_flags;

  CheckIpc(ArrowIpcDecoderDecodeSchema(&serial_worker_->decoder, &schema_, &error), error,
           "reading the Arrow IPC schema");

  if (feature_flags & NANOARROW_IPC_FEATURE_DICTIONARY_REPLACEMENT) {
    throw FederationError<IOException>(
        FederationOperation::RESULT,
        "the Arrow IPC stream declares the DICTIONARY_REPLACEMENT feature, which this extension does "
        "not read");
  }

  if (!serial_ && HasDictionary(schema_)) {
    serial_ = true;
    decode_threads_ = 1;
  }
  if (serial_) {
    PrepareWorker(*serial_worker_);
  }
  schema_ready_ = true;
}

void FederationIpcPipeline::CopySchema(ArrowSchema& out) {
  ReadSchema();
  if (ArrowSchemaDeepCopy(&schema_, &out) != NANOARROW_OK) {
    throw FederationError<IOException>(FederationOperation::RESULT, "out of memory copying the arrived Arrow schema");
  }
}

void FederationIpcPipeline::PrepareWorker(Worker& worker) {
  ArrowError error;
  ArrowErrorInit(&error);
  if (!worker.decoder_ready) {
    if (ArrowIpcDecoderInit(&worker.decoder) != NANOARROW_OK) {
      throw FederationError<IOException>(FederationOperation::RESULT, DECODER_INIT_FAILED);
    }
    worker.decoder_ready = true;
  }
  CheckIpc(ArrowIpcDecoderSetEndianness(&worker.decoder, endianness_), error,
           "setting the Arrow IPC stream's endianness");

  if (serial_) {
    ArrowIpcDictionaryEncodings encodings;
    ArrowIpcDictionaryEncodingsInit(&encodings);
    int code = ArrowIpcDictionaryEncodingsAppendSchema(&encodings, &schema_);
    if (code == NANOARROW_OK && !dictionaries_ready_) {
      code = ArrowIpcDictionariesInit(&dictionaries_, &encodings, &error);
      dictionaries_ready_ = code == NANOARROW_OK;
    }
    if (code == NANOARROW_OK) {
      code = ArrowIpcDecoderSetSchemaWithDictionaries(&worker.decoder, &schema_, &encodings, &error);
    }
    ArrowIpcDictionaryEncodingsReset(&encodings);
    CheckIpc(code, error, "preparing the Arrow IPC decoder for the arrived schema");
  } else {
    CheckIpc(ArrowIpcDecoderSetSchema(&worker.decoder, &schema_, &error), error,
             "preparing the Arrow IPC decoder for the arrived schema");
  }

  if (!worker.view_ready) {
    CheckIpc(ArrowArrayViewInitFromSchema(&worker.view, &schema_, &error), error,
             "preparing to measure decoded Arrow batches");
    worker.view_ready = true;
  }
}

void FederationIpcPipeline::Fail(std::exception_ptr captured) {
  {
    lock_guard<mutex> guard(lock_);
    if (!failed_) {
      failed_ = true;
      captured_ = std::move(captured);
    }
    framing_done_ = true;
    framing_ = false;
  }
  cv_.notify_all();
  NotifyReady();
}

void FederationIpcPipeline::StartWorkers() {
  if (serial_) {
    return;
  }
  lock_guard<mutex> guard(lock_);
  if (workers_started_) {
    return;
  }
  workers_started_ = true;
  for (idx_t i = 0; i < decode_threads_; i++) {
    workers_.push_back(make_uniq<Worker>());
  }
  for (idx_t i = 0; i < decode_threads_; i++) {
    workers_[i]->thread = std::thread([this, i] { RunWorker(i); });
  }
}

void FederationIpcPipeline::RunWorker(idx_t worker_index) {
  auto& worker = *workers_[worker_index];
  try {
    PrepareWorker(worker);
  } catch (...) {
    Fail(std::current_exception());
    return;
  }

  for (;;) {
    idx_t seq;
    {
      unique_lock<mutex> guard(lock_);
      for (;;) {
        if (failed_ || cancelled_ || framing_done_) {
          return;
        }
        if (!framing_ && framed_bytes_ + ready_bytes_ < budget_bytes_) {
          break;
        }
        cv_.wait_for(guard, std::chrono::milliseconds(INTERRUPT_POLL_MS));
      }
      seq = next_frame_seq_++;
      framing_ = true;
    }

    FramedMessage message;
    bool framed = false;
    try {
      framed = FrameNext(message, worker.decoder);
    } catch (...) {
      Fail(std::current_exception());
      return;
    }

    bool reached_end = false;
    {
      lock_guard<mutex> guard(lock_);
      framing_ = false;
      if (!framed) {
        framing_done_ = true;
        total_messages_ = seq;
        reached_end = true;
      } else {
        framed_bytes_ += message.held_bytes;
        peak_held_bytes_ = MaxValue<idx_t>(peak_held_bytes_, framed_bytes_ + ready_bytes_);
      }
    }
    cv_.notify_all();
    if (reached_end) {
      NotifyReady();
      return;
    }

    if (message.type != NANOARROW_IPC_MESSAGE_TYPE_RECORD_BATCH) {
      Fail(std::make_exception_ptr(FederationError<IOException>(
          FederationOperation::RESULT,
          "Arrow IPC message type %d arrived after the schema, where only record batches are expected on this stream",
          static_cast<int>(message.type))));
      return;
    }

    ReadyBatch batch;
    batch.array.release = nullptr;
    try {
      ArrowError error;
      ArrowErrorInit(&error);
      if (use_shared_buffers_) {
        ArrowBuffer shared;
        if (ArrowSharedBufferInit(&shared, &message.body) != NANOARROW_OK) {
          throw FederationError<IOException>(FederationOperation::RESULT, BATCH_OUT_OF_MEMORY);
        }
        const int code = ArrowIpcDecoderDecodeArrayFromShared(&worker.decoder, &shared, -1, &batch.array,
                                                              NANOARROW_VALIDATION_LEVEL_FULL, &error);
        ArrowBufferReset(&shared);
        CheckIpc(code, error, "decoding an Arrow IPC record batch");
      } else {
        ArrowBufferView body_view;
        body_view.data.data = message.body.data;
        body_view.size_bytes = message.body.size_bytes;
        CheckIpc(ArrowIpcDecoderDecodeArray(&worker.decoder, body_view, -1, &batch.array,
                                            NANOARROW_VALIDATION_LEVEL_FULL, &error),
                 error, "decoding an Arrow IPC record batch");
      }
      batch.bytes = NumericCast<idx_t>(message.held_bytes);
      if (ArrowArrayViewSetArray(&worker.view, &batch.array, &error) == NANOARROW_OK) {
        batch.bytes = NumericCast<idx_t>(MaxValue<int64_t>(0, SumBufferBytes(worker.view)));
      }
    } catch (...) {
      if (batch.array.release) {
        ArrowArrayRelease(&batch.array);
      }
      Fail(std::current_exception());
      return;
    }

    {
      lock_guard<mutex> guard(lock_);
      framed_bytes_ -= MinValue<idx_t>(framed_bytes_, message.held_bytes);
      ready_bytes_ += batch.bytes;
      peak_held_bytes_ = MaxValue<idx_t>(peak_held_bytes_, framed_bytes_ + ready_bytes_);
      ready_[seq] = batch;
      batch.array.release = nullptr;
    }
    cv_.notify_all();
    NotifyReady();
  }
}

void FederationIpcPipeline::NextBatchSerial(ArrowArray& out) {
  out.release = nullptr;
  D_ASSERT(dictionaries_ready_);
  auto& worker = *serial_worker_;
  for (;;) {
    FramedMessage message;
    if (!FrameNext(message, worker.decoder)) {
      return;
    }
    ArrowError error;
    ArrowErrorInit(&error);
    if (message.type == NANOARROW_IPC_MESSAGE_TYPE_RECORD_BATCH) {
      if (use_shared_buffers_) {
        ArrowBuffer shared;
        if (ArrowSharedBufferInit(&shared, &message.body) != NANOARROW_OK) {
          throw FederationError<IOException>(FederationOperation::RESULT, BATCH_OUT_OF_MEMORY);
        }
        const int code = ArrowIpcDecoderDecodeArrayFromSharedWithDictionaries(
            &worker.decoder, &shared, -1, &dictionaries_, &out, NANOARROW_VALIDATION_LEVEL_FULL, &error);
        ArrowBufferReset(&shared);
        CheckIpc(code, error, "decoding an Arrow IPC record batch");
      } else {
        ArrowBufferView body_view;
        body_view.data.data = message.body.data;
        body_view.size_bytes = message.body.size_bytes;
        CheckIpc(ArrowIpcDecoderDecodeArrayWithDictionaries(&worker.decoder, body_view, -1, &dictionaries_, &out,
                                                            NANOARROW_VALIDATION_LEVEL_FULL, &error),
                 error, "decoding an Arrow IPC record batch");
      }
      batches_emitted_++;
      return;
    }
    if (message.type == NANOARROW_IPC_MESSAGE_TYPE_DICTIONARY_BATCH) {
      ArrowBufferView body_view;
      body_view.data.data = message.body.data;
      body_view.size_bytes = message.body.size_bytes;
      CheckIpc(ArrowIpcDecoderDecodeDictionary(&worker.decoder, body_view, NANOARROW_VALIDATION_LEVEL_FULL,
                                               &dictionaries_, &error),
               error, "decoding an Arrow IPC dictionary batch");
      continue;
    }
    throw FederationError<IOException>(
        FederationOperation::RESULT,
        "Arrow IPC message type %d arrived after the schema, where only record batches and dictionary "
        "batches are expected",
        static_cast<int>(message.type));
  }
}

void FederationIpcPipeline::RethrowIfFailedLocked(unique_lock<mutex>& guard) {
  if (!failed_) {
    return;
  }
  auto captured = captured_;
  guard.unlock();
  FederationRethrowCaptured(captured);
}

bool FederationIpcPipeline::EmitOrEndLocked(unique_lock<mutex>& guard, ArrowArray& out) {
  RethrowIfFailedLocked(guard);
  auto entry = ready_.find(emit_seq_);
  if (entry != ready_.end()) {
    out = entry->second.array;
    ready_bytes_ -= MinValue<idx_t>(ready_bytes_, entry->second.bytes);
    ready_.erase(entry);
    emit_seq_++;
    batches_emitted_++;
    guard.unlock();
    cv_.notify_all();
    return true;
  }
  if (framing_done_ && emit_seq_ >= total_messages_) {
    guard.unlock();
    return true;
  }
  if (cancelled_) {
    guard.unlock();
    throw FederationError<IOException>(FederationOperation::RESULT,
                                       "the scan of this fragment was abandoned before the stream ended");
  }
  return false;
}

void FederationIpcPipeline::NextBatchParallel(ArrowArray& out) {
  StartWorkers();
  unique_lock<mutex> guard(lock_);
  for (;;) {
    if (EmitOrEndLocked(guard, out)) {
      return;
    }
    CheckInterrupt();
    cv_.wait_for(guard, std::chrono::milliseconds(INTERRUPT_POLL_MS));
  }
}

void FederationIpcPipeline::NextBatch(ArrowArray& out) {
  out.release = nullptr;
  RunRememberingFailure([&] {
    if (!schema_ready_) {
      ReadSchemaOnce();
    }
    if (serial_) {
      NextBatchSerial(out);
    } else {
      NextBatchParallel(out);
    }
  });
}

idx_t FederationIpcPipeline::PeakHeldBytes() const {
  lock_guard<mutex> guard(lock_);
  return peak_held_bytes_;
}

idx_t FederationIpcPipeline::BatchesEmitted() const {
  lock_guard<mutex> guard(lock_);
  return batches_emitted_;
}

namespace {

struct PipelineStreamPrivate {
  FederationIpcPipeline* pipeline;
  string error;
};

int PipelineStreamGetSchema(ArrowArrayStream* stream, ArrowSchema* out) {
  auto* priv = static_cast<PipelineStreamPrivate*>(stream->private_data);
  try {
    priv->pipeline->CopySchema(*out);
    return NANOARROW_OK;
  } catch (std::exception& ex) {
    FederationRethrowFatal(ex);
    priv->error = UnwrapSerializedException(ex.what());
    return EIO;
  }
}

int PipelineStreamGetNext(ArrowArrayStream* stream, ArrowArray* out) {
  auto* priv = static_cast<PipelineStreamPrivate*>(stream->private_data);
  try {
    priv->pipeline->NextBatch(*out);
    return NANOARROW_OK;
  } catch (std::exception& ex) {
    FederationRethrowFatal(ex);
    priv->error = UnwrapSerializedException(ex.what());
    return EIO;
  }
}

const char* PipelineStreamGetLastError(ArrowArrayStream* stream) {
  auto* priv = static_cast<PipelineStreamPrivate*>(stream->private_data);
  return priv->error.c_str();
}

void PipelineStreamRelease(ArrowArrayStream* stream) {
  auto* priv = static_cast<PipelineStreamPrivate*>(stream->private_data);
  if (priv->pipeline) {
    priv->pipeline->Cancel();
  }
  delete priv;
  stream->private_data = nullptr;
  stream->release = nullptr;
}

}

void FederationIpcPipelineAsArrayStream(FederationIpcPipeline& pipeline, ArrowArrayStream& out) {
  auto* priv = new PipelineStreamPrivate{};
  priv->pipeline = &pipeline;
  out.private_data = priv;
  out.get_schema = &PipelineStreamGetSchema;
  out.get_next = &PipelineStreamGetNext;
  out.get_last_error = &PipelineStreamGetLastError;
  out.release = &PipelineStreamRelease;
}

static void FlattenFieldInto(const ArrowSchema& schema, int depth, FederationArrowFieldKind kind,
                             std::vector<FederationArrowField>& out) {
  FederationArrowField field;
  field.depth = depth;
  field.kind = kind;
  field.format = schema.format ? schema.format : "";
  field.type_details = AthenaTypeDetailsOf(schema);
  field.n_children = NumericCast<int>(schema.n_children);
  field.has_dictionary = schema.dictionary != nullptr;
  if (depth > 0) {
    field.name = schema.name ? schema.name : "";
  }
  out.push_back(std::move(field));
  if (schema.dictionary) {
    FlattenFieldInto(*schema.dictionary, depth + 1, FederationArrowFieldKind::DICTIONARY_VALUE, out);
  }
  const auto n = NumericCast<idx_t>(schema.n_children);
  for (idx_t i = 0; i < n; i++) {
    const auto* child = schema.children ? schema.children[i] : nullptr;
    if (child) {
      FlattenFieldInto(*child, depth + 1, FederationArrowFieldKind::CHILD, out);
    }
  }
}

std::vector<FederationArrowField> FlattenField(const ArrowSchema& schema) {
  std::vector<FederationArrowField> out;
  FlattenFieldInto(schema, 0, FederationArrowFieldKind::CHILD, out);
  return out;
}

std::vector<std::vector<FederationArrowField>> FlattenTopLevelColumns(const ArrowSchema& schema) {
  std::vector<std::vector<FederationArrowField>> columns;
  const auto n = NumericCast<idx_t>(schema.n_children);
  columns.reserve(n);
  for (idx_t i = 0; i < n; i++) {
    const auto* child = schema.children ? schema.children[i] : nullptr;
    columns.push_back(child ? FlattenField(*child) : std::vector<FederationArrowField>());
  }
  return columns;
}

}
