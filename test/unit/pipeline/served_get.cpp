// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "served_get.hpp"

using duckdb::idx_t;
using std::string;

namespace pipetest {

fedtest::FakeResponse GetBody(const string& body, idx_t chunk_bytes) {
  fedtest::FakeResponse response;
  response.status = 200;
  response.body = body;
  response.chunk_bytes = chunk_bytes;
  response.headers.emplace_back("Content-Length", std::to_string(body.size()));
  return response;
}

duckdb::FederationSignedGetRequest StreamRequest() {
  duckdb::FederationSignedGetRequest request;
  request.url = "https://results.example.test/stream";
  request.label = "fake-results";
  return request;
}

void ServeGet(fedtest::FedTestDB& t, const string& body, idx_t chunk_bytes) {
  auto response = GetBody(body, chunk_bytes);
  t.http->SetHandler([response](const fedtest::RecordedRequest&) { return response; });
}

duckdb::unique_ptr<duckdb::FederationHttpStream> OpenGet(fedtest::FedTestDB& t, idx_t queue_bytes) {
  auto request = StreamRequest();
  request.params = fedtest::UnpinnedParams(t.Context(), request.url);
  auto stream = duckdb::make_uniq<duckdb::FederationHttpStream>(t.Context(), std::move(request), queue_bytes);
  stream->Start();
  return stream;
}

}  // namespace pipetest
