// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "mock_athena.hpp"

using namespace fedtest;
using std::string;

namespace {

const char *const ORDER_ROWS = "SELECT id, name FROM ath.sales.orders ORDER BY id";
const char *const EXPECTED_ROWS = "1|ann;2|bob;3|cy";

struct CredentialLifecycleFixture {
  CredentialLifecycleFixture() : athena(t) {
    AddOrders(athena);
    FastPolling(t);
    AttachAthena(t);
    t.Query("CREATE SECRET bogus (TYPE aws, KEY_ID 'BOGUSKEY', SECRET 'bogussecret')");
  }

  FedTestDB t;
  MockAthena athena;
};

void CheckOriginalSigner(CredentialLifecycleFixture &f) {
  const auto requests = f.t.http->Requests();
  Check(!requests.empty(), "the lifecycle sends signed requests");
  for (const auto &request : requests) {
    Check(Contains(request.Header("Authorization"), "Credential=AKIDEXAMPLE/"),
          "the original secret signs " + request.url);
  }
}

void CheckResultReads(CredentialLifecycleFixture &f, size_t expected) {
  CheckEq(std::to_string(f.athena.Submissions().size()), std::to_string(expected),
          "only the expected result queries are submitted");
  CheckEq(std::to_string(f.athena.StreamGets().size()), std::to_string(expected),
          "and each reads its own result stream");
}

}

FED_TEST(AthenaCredentialLifecycleDescribeKeepsTheCatalogSigner) {
  CredentialLifecycleFixture f;
  CheckEq(f.t.Described("ath.sales.orders"), "id|BIGINT;name|VARCHAR;amount|DECIMAL(10,2);day|DATE",
          "DESCRIBE resolves the table after another secret is created");
  CheckResultReads(f, 0);
  CheckOriginalSigner(f);
  CheckEq(Joined(f.t.Rows(ORDER_ROWS)), EXPECTED_ROWS, "the read after DESCRIBE returns the table rows");
  CheckResultReads(f, 1);
  CheckOriginalSigner(f);
}

FED_TEST(AthenaCredentialLifecycleExplainKeepsTheCatalogSigner) {
  CredentialLifecycleFixture f;
  Check(!f.t.Rows(string("EXPLAIN ") + ORDER_ROWS).empty(), "EXPLAIN returns a plan");
  CheckOriginalSigner(f);
  CheckEq(Joined(f.t.Rows(ORDER_ROWS)), EXPECTED_ROWS, "the read after EXPLAIN returns the table rows");
  CheckResultReads(f, 1);
  CheckOriginalSigner(f);
}

FED_TEST(AthenaCredentialLifecycleRepeatedSelectKeepsTheCatalogSigner) {
  CredentialLifecycleFixture f;
  CheckEq(Joined(f.t.Rows(ORDER_ROWS)), EXPECTED_ROWS, "the first SELECT returns the table rows");
  CheckEq(Joined(f.t.Rows(ORDER_ROWS)), EXPECTED_ROWS, "the repeated SELECT returns the same rows");
  CheckResultReads(f, 2);
  CheckOriginalSigner(f);
}

FED_TEST(AthenaCredentialLifecycleTwoScansKeepTheCatalogSigner) {
  CredentialLifecycleFixture f;
  CheckEq(Joined(f.t.Rows("SELECT a.name, b.name FROM "
                          "athena_query('ath', 'SELECT id, name FROM sales.orders WHERE id <= 2') a JOIN "
                          "athena_query('ath', 'SELECT id, name FROM sales.orders WHERE id >= 2') b USING (id)")),
          "bob|bob", "two remote scans in one statement return their joined rows");
  CheckResultReads(f, 2);
  CheckOriginalSigner(f);
}
