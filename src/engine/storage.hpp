// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once
#include "duckdb/storage/storage_extension.hpp"

namespace duckdb {

class FederationStorageExtension : public StorageExtension {
 public:
  FederationStorageExtension();
};

}  // namespace duckdb
