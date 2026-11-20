// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "pipeline_support.hpp"

using duckdb::idx_t;
using duckdb::vector;
using std::string;

namespace pipetest {

//===--------------------------------------------------------------------===//
// Reading what a pipeline produced
//===--------------------------------------------------------------------===//

vector<int64_t> IntColumn(const ArrowSchema& schema, ArrowArray& array, int64_t col) {
  ArrowArrayView view;
  ArrowError error;
  if (ArrowArrayViewInitFromSchema(&view, const_cast<ArrowSchema*>(&schema), &error) != NANOARROW_OK ||
      ArrowArrayViewSetArray(&view, &array, &error) != NANOARROW_OK) {
    ArrowArrayViewReset(&view);
    throw std::runtime_error(string("IntColumn: ") + error.message);
  }
  vector<int64_t> out;
  for (int64_t i = 0; i < view.length; i++) {
    out.push_back(ArrowArrayViewGetIntUnsafe(view.children[col], i));
  }
  ArrowArrayViewReset(&view);
  return out;
}

//===--------------------------------------------------------------------===//
// Byte sources
//===--------------------------------------------------------------------===//

fedtest::FakeResponse GetBody(const string& body, idx_t chunk) {
  fedtest::FakeResponse response;
  response.status = 200;
  response.body = body;
  response.chunk_bytes = chunk;
  response.headers.emplace_back("Content-Length", std::to_string(body.size()));
  return response;
}

duckdb::FederationSignedGetRequest StreamRequest() {
  duckdb::FederationSignedGetRequest request;
  request.url = "https://results.example.test/stream";
  request.label = "fake-results";
  return request;
}

void ServeGet(fedtest::FedTestDB& t, const string& body, idx_t chunk) {
  auto response = GetBody(body, chunk);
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
