// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

// Proves the harness end to end: the artifact registers, a signed Athena RPC reaches the fake HTTP
// layer with SigV4 headers, and an Athena error body comes back to SQL as the error.

#include "fixture.hpp"
#include "unit.hpp"

using namespace fedtest;

FED_TEST(HarnessAttachReachesFakeAthena) {
  FedTestDB t;
  t.http->SetHandler([](const RecordedRequest &) {
    return FakeResponse::Error(400, "InvalidRequestException", "fedtest: workgroup refused");
  });
  auto error = t.QueryError("ATTACH 'athena://us-east-1/primary' AS ath (TYPE athena)");
  Check(Contains(error, "fedtest: workgroup refused"), "the fake's error body reaches SQL: " + error);
  auto requests = t.http->Requests();
  Check(!requests.empty(), "ATTACH sent at least one request");
  if (!requests.empty()) {
    auto &first = requests[0];
    Check(first.type == duckdb::RequestType::POST_REQUEST, "an Athena RPC is a POST");
    Check(Contains(first.url, "https://athena.us-east-1.amazonaws.com"), "default regional endpoint: " + first.url);
    Check(Contains(first.Header("Authorization"), "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/"),
          "request is SigV4-signed with the test credentials");
    Check(Contains(first.Header("X-Amz-Target"), "AmazonAthena."), "X-Amz-Target names an Athena operation");
  }
}

FED_TEST(HarnessArrowIpcRoundTrip) {
  FedTestDB t(FixtureOptions{false, false, false, false});
  auto bytes = ArrowIpcFromQuery(t.con, "SELECT range AS i, 'x' || range AS s FROM range(3)");
  Check(bytes.size() > 16, "IPC stream is non-trivial");
  Check(static_cast<unsigned char>(bytes[0]) == 0xFF && static_cast<unsigned char>(bytes[1]) == 0xFF,
        "IPC stream starts with the continuation marker");
}
