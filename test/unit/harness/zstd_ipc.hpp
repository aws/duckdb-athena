// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstddef>
#include <string>

namespace fedtest {

struct ZstdIpc {
  std::string bytes;
  size_t record_batches = 0;
  size_t compressed_buffers = 0;
  size_t stored_buffers = 0;
};

ZstdIpc ZstdCompressedIpc(const std::string& ipc);

}
