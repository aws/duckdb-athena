// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <condition_variable>
#include <exception>
#include <functional>
#include <map>
#include <thread>

#include "duckdb.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/mutex.hpp"
#include "nanoarrow/nanoarrow.h"
#include "nanoarrow/nanoarrow_ipc.h"
#include "transport/arrow_ipc/schema_compare.hpp"
#include "transport/chunk_queue.hpp"
#include "transport/http_stream.hpp"

namespace duckdb {

class FederationHttpStream;

class FederationIpcPipeline {
 public:
  static constexpr idx_t DEFAULT_DECODE_THREADS = 4;

  static constexpr idx_t DEFAULT_BUDGET_BYTES = 8ULL * 1024 * 1024;

  static constexpr int64_t INTERRUPT_POLL_MS = 200;

  FederationIpcPipeline(FederationHttpStream& http, idx_t decode_threads, idx_t budget_bytes);
  ~FederationIpcPipeline();

  FederationIpcPipeline(const FederationIpcPipeline&) = delete;
  FederationIpcPipeline& operator=(const FederationIpcPipeline&) = delete;

  void ReadSchema();

  void CopySchema(ArrowSchema& out);

  const ArrowSchema& ArrivedSchema() const { return schema_; }

  void StartWorkers();

  void NextBatch(ArrowArray& out);

  void SetReadyCallback(std::function<void()> callback) { ready_callback_ = std::move(callback); }

  void Cancel();

  idx_t PeakHeldBytes() const;

  idx_t BatchesEmitted() const;

  idx_t DecodeThreads() const { return decode_threads_; }

 private:
  struct FramedMessage {
    ArrowBuffer header;
    ArrowBuffer body;
    ArrowIpcMessageType type = NANOARROW_IPC_MESSAGE_TYPE_UNINITIALIZED;
    idx_t held_bytes = 0;
    ArrowError error;

    FramedMessage() {
      ArrowBufferInit(&header);
      ArrowBufferInit(&body);
      ArrowErrorInit(&error);
    }
    ~FramedMessage() {
      ArrowBufferReset(&header);
      ArrowBufferReset(&body);
    }
    FramedMessage(const FramedMessage&) = delete;
    FramedMessage& operator=(const FramedMessage&) = delete;
  };

  struct ReadyBatch {
    ArrowArray array{};
    idx_t bytes = 0;
  };

  struct Worker {
    ArrowIpcDecoder decoder{};
    bool decoder_ready = false;
    ArrowArrayView view{};
    bool view_ready = false;
    std::thread thread;

    ~Worker() {
      if (view_ready) {
        ArrowArrayViewReset(&view);
      }
      if (decoder_ready) {
        ArrowIpcDecoderReset(&decoder);
      }
    }
  };

  bool FrameNext(FramedMessage& msg, ArrowIpcDecoder& decoder);

  bool ReadMessagePrefix(FramedMessage& msg, ArrowIpcDecoder& decoder);

  void ReadMessageHeader(FramedMessage& msg, ArrowIpcDecoder& decoder);

  void ReadMessageBody(FramedMessage& msg, const ArrowIpcDecoder& decoder);

  void DecodeRecordBatch(ArrowIpcDecoder& decoder, ArrowBuffer&& body, ArrowIpcDictionaries* dictionaries,
                         ArrowArray& out);

  bool DecodeOrFail(Worker& worker, FramedMessage& message, ReadyBatch& batch);

  void RunWorker(idx_t worker_index);

  bool ClaimFrameSlot(idx_t& seq);

  void NoteFramed(idx_t held);

  void NoteStreamEnd(idx_t total_messages);

  void PublishReady(idx_t seq, ReadyBatch& batch, idx_t held);

  void NotifyReady() {
    if (ready_callback_) {
      ready_callback_();
    }
  }

  void RethrowIfFailedLocked(unique_lock<mutex>& guard);

  template <class Body>
  void RunRememberingFailure(Body&& body) {
    if (failed_) {
      unique_lock<mutex> guard(lock_);
      RethrowIfFailedLocked(guard);
    }
    try {
      body();
    } catch (...) {
      Fail(std::current_exception());
      throw;
    }
  }

  bool EmitOrEndLocked(unique_lock<mutex>& guard, ArrowArray& out);

  void ReadSchemaOnce();

  void PrepareWorker(Worker& worker);

  void NextBatchSerial(ArrowArray& out);

  void NextBatchParallel(ArrowArray& out);

  void Fail(std::exception_ptr captured);

  void CheckInterrupt();

  FederationHttpStream& http_;
  idx_t decode_threads_;
  idx_t budget_bytes_;
  std::function<void()> ready_callback_;

  ArrowSchema schema_{};
  bool schema_ready_ = false;
  ArrowIpcEndianness endianness_ = NANOARROW_IPC_ENDIANNESS_UNINITIALIZED;
  bool serial_ = false;
  bool use_shared_buffers_ = false;

  unique_ptr<Worker> serial_worker_;
  ArrowIpcDictionaries dictionaries_{};
  bool dictionaries_ready_ = false;

  mutable mutex lock_;
  std::condition_variable cv_;

  vector<unique_ptr<Worker>> workers_;
  bool workers_started_ = false;

  bool framing_ = false;
  idx_t next_frame_seq_ = 0;
  bool framing_done_ = false;
  idx_t total_messages_ = 0;
  atomic<bool> failed_{false};
  std::exception_ptr captured_;
  bool cancelled_ = false;

  std::map<idx_t, ReadyBatch> ready_;
  idx_t emit_seq_ = 0;
  idx_t framed_bytes_ = 0;
  idx_t ready_bytes_ = 0;
  idx_t peak_held_bytes_ = 0;
  idx_t batches_emitted_ = 0;
};

void FederationIpcPipelineAsArrayStream(FederationIpcPipeline& pipeline, ArrowArrayStream& out);

std::vector<FederationArrowField> FlattenField(const ArrowSchema& schema);

std::vector<std::vector<FederationArrowField>> FlattenTopLevelColumns(const ArrowSchema& schema);

}
