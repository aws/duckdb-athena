// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <string>

#include "duckdb.hpp"
#include "fixture.hpp"
#include "transport/http_stream.hpp"

namespace pipetest {

fedtest::FakeResponse GetBody(const std::string& body, duckdb::idx_t chunk_bytes = 0);

duckdb::FederationSignedGetRequest StreamRequest();

void ServeGet(fedtest::FedTestDB& t, const std::string& body, duckdb::idx_t chunk_bytes = 0);

duckdb::unique_ptr<duckdb::FederationHttpStream> OpenGet(fedtest::FedTestDB& t,
                                                         duckdb::idx_t queue_bytes = 4ULL * 1024 * 1024);

}  // namespace pipetest
