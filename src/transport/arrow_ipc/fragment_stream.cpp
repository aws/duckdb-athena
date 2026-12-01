// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "transport/arrow_ipc/fragment_stream.hpp"

#include <chrono>
#include <cstdlib>
#include <cstring>

#include "engine/catalog.hpp"
#include "transport/arrow_ipc/ipc_pipeline.hpp"
#include "transport/chunk_queue.hpp"
#include "transport/http_stream.hpp"

namespace duckdb {

FederationFragmentStream::FederationFragmentStream(ClientContext& context, FederationSignedGetRequest request,
                                                   idx_t queue_max_bytes, idx_t decode_threads, idx_t budget_bytes,
                                                   bool schema_only)
    : queue_max_bytes_(queue_max_bytes) {
  const idx_t initial = schema_only ? MinValue<idx_t>(queue_max_bytes, BIND_QUEUE_MAX_BYTES) : queue_max_bytes;
  http_ = make_uniq<FederationHttpStream>(context, std::move(request), initial);
  pipeline_ = make_uniq<FederationIpcPipeline>(*http_, decode_threads, budget_bytes);
}

FederationFragmentStream::~FederationFragmentStream() {
  if (http_) {
    http_->DetachMetrics();
    http_->Abort();
  }
  pipeline_.reset();
  http_.reset();
}

const ArrowSchema& FederationFragmentStream::Schema() {
  Open();
  pipeline_->ReadSchema();
  return pipeline_->ArrivedSchema();
}

void FederationFragmentStream::Open() {
  if (!started_) {
    http_->Start();
    started_ = true;
  }
}

void FederationFragmentStream::Adopt(ArrowArrayStream& out) {
  Schema();
  http_->RaiseQueueBound(queue_max_bytes_);
  FederationIpcPipelineAsArrayStream(*pipeline_, out);
}

void FederationFragmentStream::NextBatch(ArrowArray& out) {
  D_ASSERT(started_);
  pipeline_->NextBatch(out);
}

}  // namespace duckdb
