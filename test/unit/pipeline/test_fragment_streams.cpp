// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "pipeline_support.hpp"

using namespace duckdb;
using duckdb::idx_t;
using duckdb::vector;
using fedtest::ArrowIpcFromQuery;
using fedtest::Check;
using fedtest::CheckEq;
using fedtest::CheckNoThrow;
using fedtest::CheckThrows;
using fedtest::Contains;
using fedtest::FakeResponse;
using fedtest::FedTestDB;
using fedtest::FixtureOptions;
using fedtest::RecordedRequest;
using std::string;
using namespace pipetest;

namespace {

string Ipc(const string& sql) {
  FedTestDB t(FixtureOptions{false, false, false, false});
  return ArrowIpcFromQuery(t.con, sql);
}

idx_t DrainRows(ArrowArrayStream& stream, string& error) {
  idx_t rows = 0;
  for (;;) {
    OwnedArray batch;
    if (stream.get_next(&stream, &batch.array) != NANOARROW_OK) {
      error = stream.get_last_error(&stream);
      return rows;
    }
    if (!batch.array.release) {
      return rows;
    }
    rows += static_cast<idx_t>(batch.array.length);
  }
}

}  // namespace

//===--------------------------------------------------------------------===//
// FederationFragmentStream
//===--------------------------------------------------------------------===//

FED_TEST(FragmentStreamSignedGet) {
  FedTestDB t;
  const auto bytes = Ipc("SELECT range AS i FROM range(2500)");
  ServeGet(t, bytes, 1000);
  FederationSignedGetRequest request;
  request.url = "https://results.example.test/q";
  request.headers.emplace_back("x-test", "1");
  request.label = "fake-results";
  request.params = fedtest::UnpinnedParams(t.Context(), request.url);
  FederationFragmentStream fragment(t.Context(), std::move(request), 1 << 20, 4, 1 << 20, /*schema_only*/ true);
  Check(fragment.Schema().n_children == 1, "schema over a signed GET");
  ArrowArrayStream stream;
  fragment.Adopt(stream);
  string error;
  Check(DrainRows(stream, error) == 2500, "rows over a signed GET");
  stream.release(&stream);
  auto gets = t.http->Requests();
  Check(gets.size() == 1 && gets[0].Header("x-test") == "1", "the GET went out once with the caller's headers");
}
