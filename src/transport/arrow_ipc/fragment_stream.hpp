// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <condition_variable>
#include <functional>
#include <map>
#include <thread>

#include "duckdb.hpp"
#include "duckdb/common/mutex.hpp"
#include "nanoarrow/nanoarrow.h"
#include "nanoarrow/nanoarrow_ipc.h"
#include "transport/arrow_ipc/ipc_pipeline.hpp"
#include "transport/arrow_ipc/schema_compare.hpp"
#include "transport/chunk_queue.hpp"
#include "transport/http_stream.hpp"

namespace duckdb {

class FederationFragmentStream {
 public:
  static constexpr idx_t BIND_QUEUE_MAX_BYTES = 256ULL * 1024;

  FederationFragmentStream(ClientContext& context, FederationSignedGetRequest request, idx_t queue_max_bytes,
                           idx_t decode_threads, idx_t budget_bytes, bool schema_only);
  ~FederationFragmentStream();

  FederationFragmentStream(const FederationFragmentStream&) = delete;
  FederationFragmentStream& operator=(const FederationFragmentStream&) = delete;

  void Open();

  const ArrowSchema& Schema();

  void Adopt(ArrowArrayStream& out);

  void NextBatch(ArrowArray& out);

  FederationHttpStream& Http() { return *http_; }

  void SetReopen(std::function<FederationSignedGetRequest()> reopen) { reopen_ = std::move(reopen); }

  const std::function<FederationSignedGetRequest()>& Reopen() const { return reopen_; }

 private:
  idx_t queue_max_bytes_;
  std::function<FederationSignedGetRequest()> reopen_;
  unique_ptr<FederationHttpStream> http_;
  unique_ptr<FederationIpcPipeline> pipeline_;
  bool started_ = false;
};

}  // namespace duckdb
