// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "aws/credentials.hpp"
#include "fixture_options.hpp"
#include "mock_athena.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

void Query(Connection& con, const string& sql) {
  auto result = con.Query(sql);
  Check(!result->HasError(), sql + ": " + (result->HasError() ? result->GetError() : "ok"));
}

string Resolve(Connection& con, FederationCredentialProvider& provider) {
  string key;
  con.context->RunFunctionInTransaction([&] { key = provider.Get(*con.context).access_key_id; });
  return key;
}

void CheckSigned(FedTestDB& t, const string& key) {
  const auto requests = t.http->Requests();
  Check(!requests.empty(), "the query sends requests");
  for (const auto& request : requests) {
    CheckEq(CredentialOf(request), key, "every request uses the expected signer");
  }
}

void CheckSwapWarned(FedTestDB& t, const string& first, const string& now) {
  const auto warnings = WarningLogLines(t);
  Check(warnings.size() == 1, "one identity warning: " + std::to_string(warnings.size()));
  const string warning = warnings.empty() ? string() : warnings[0];
  Check(Contains(warning, first) && Contains(warning, now) && warning.find(first) < warning.find(now) &&
            Contains(warning, "different access key id"),
        "the warning names the first identity and then the answering one: " + warning);
  for (auto key : {"AKIDEXAMPLE", "OWNKEY", "OWN2KEY", "OWN3KEY", "NEWKEY", "synthetic"}) {
    Check(!Contains(warning, key), string("the warning carries no key material: ") + key);
  }
}

}

FED_TEST(AthenaAttachPreservesSecretNameWhitespace) {
  for (const auto* path :
       {"athena://us-east-1", "arn:aws:athena", "arn:aws:athena:us-east-1:123456789012:workgroup/primary"}) {
    for (const string name : {" padded ", " "}) {
      FedTestDB t(NoDefaultSecret());
      MockAthena athena(t);
      AddOrders(athena);
      FastPolling(t);
      t.Query("CREATE SECRET padded (TYPE aws, KEY_ID 'OTHER', SECRET 'synthetic', REGION 'eu-west-1')");
      t.Query("CREATE SECRET \"" + name + "\" (TYPE aws, KEY_ID 'CHOSEN', SECRET 'synthetic', REGION 'us-east-1')");
      AttachAthena(t, "Secret '" + name + "'", path);
      CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the literal secret name attaches and reads");
      Connection other(t.db);
      Query(other, "SELECT count(*) FROM ath.sales.orders");
      CheckSigned(t, "CHOSEN");
      for (const auto& request : t.http->Requests()) {
        Check(Contains(request.url, "athena.us-east-1.amazonaws.com"), "the literal secret supplies the region");
      }
      t.Query("CREATE OR REPLACE SECRET \"" + name +
              "\" (TYPE aws, KEY_ID 'REPLACEMENT', SECRET 'synthetic', REGION 'us-east-1')");
      t.http->ClearRequests();
      CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "replacement credentials keep the literal name");
      CheckSigned(t, "REPLACEMENT");
    }
  }
}

FED_TEST(AthenaBindingRollsBackWithTheFirstSharedSecret) {
  for (bool own_request : {false, true}) {
    FedTestDB t(NoDefaultSecret());
    MockAthena athena(t);
    FastPolling(t);
    t.Query("CREATE SECRET own IN connection (TYPE aws, KEY_ID 'OWN', SECRET 'synthetic')");
    AttachAthena(t);
    Connection other(t.db);
    auto& owner = own_request ? t.con : other;
    Query(owner, "BEGIN");
    Query(owner, "CREATE SECRET tentative (TYPE aws, KEY_ID 'TENTATIVE', SECRET 'synthetic')");
    t.http->ClearRequests();
    Query(owner, "SELECT * FROM athena_query('ath', 'SELECT 1')");
    CheckSigned(t, own_request ? "OWN" : "TENTATIVE");
    Query(owner, "ROLLBACK");
    Query(other, "CREATE SECRET committed (TYPE aws, KEY_ID 'COMMITTED', SECRET 'synthetic')");
    t.http->ClearRequests();
    Query(other, "SELECT * FROM athena_query('ath', 'SELECT 1')");
    CheckSigned(t, "COMMITTED");
  }
}

FED_TEST(AthenaBindingCommitKeepsTheSelectedSharedSecret) {
  FedTestDB t(NoDefaultSecret());
  FederationCredentialProvider provider;
  t.Query("BEGIN");
  t.Query("CREATE SECRET chosen (TYPE aws, KEY_ID 'CHOSEN', SECRET 'synthetic')");
  CheckEq(Resolve(t.con, provider), "CHOSEN", "the transaction uses its pending binding");
  t.Query("COMMIT");
  t.Query("CREATE SECRET later (TYPE aws, KEY_ID 'LATER', SECRET 'synthetic')");
  Connection other(t.db);
  CheckEq(Resolve(other, provider), "CHOSEN", "commit publishes the original selection to other connections");
}

FED_TEST(AthenaBindingCannotEscapeItsUncommittedTransaction) {
  FedTestDB t(NoDefaultSecret());
  FederationCredentialProvider provider;
  t.Query("BEGIN");
  t.Query("CREATE SECRET tentative (TYPE aws, KEY_ID 'TENTATIVE', SECRET 'synthetic')");
  CheckEq(Resolve(t.con, provider), "TENTATIVE", "the owner can use the pending binding");
  Connection other(t.db);
  Query(other, "CREATE SECRET replacement (TYPE aws, KEY_ID 'REPLACEMENT', SECRET 'synthetic')");
  CheckThrows([&] { Resolve(other, provider); }, "pending in another transaction",
              "another connection cannot consume or replace the pending binding");
  Query(other, "CREATE SECRET own IN connection (TYPE aws, KEY_ID 'OWN', SECRET 'synthetic')");
  CheckEq(Resolve(other, provider), "OWN", "a private signer remains independent of a pending shared binding");
  Query(other, "DROP SECRET own FROM connection");
  t.Query("ROLLBACK");
  CheckEq(Resolve(other, provider), "REPLACEMENT", "rollback allows a new committed signer to bind");
}

FED_TEST(AthenaBindingSurvivesLaterUnrelatedRollbacks) {
  FedTestDB t;
  FederationCredentialProvider provider;
  CheckEq(Resolve(t.con, provider), "AKIDEXAMPLE", "autocommit finalizes the binding");
  t.Query("BEGIN");
  t.Query("CREATE SECRET later (TYPE aws, KEY_ID 'LATER', SECRET 'synthetic')");
  CheckEq(Resolve(t.con, provider), "AKIDEXAMPLE", "a later transaction retains the binding");
  t.Query("ROLLBACK");
  t.Query("DROP SECRET fedtest_identity");
  t.Query("CREATE SECRET replacement (TYPE aws, KEY_ID 'REPLACEMENT', SECRET 'synthetic')");
  CheckThrows([&] { Resolve(t.con, provider); }, "no longer exists or is not yet visible",
              "an unrelated rollback must not clear an established binding");
}

FED_TEST(AthenaBindingDisconnectRollsBackPendingSelection) {
  FedTestDB t(NoDefaultSecret());
  FederationCredentialProvider provider;
  {
    Connection owner(t.db);
    Query(owner, "BEGIN");
    Query(owner, "CREATE SECRET tentative (TYPE aws, KEY_ID 'TENTATIVE', SECRET 'synthetic')");
    CheckEq(Resolve(owner, provider), "TENTATIVE", "the connection has a pending selection");
  }
  t.Query("CREATE SECRET committed (TYPE aws, KEY_ID 'COMMITTED', SECRET 'synthetic')");
  CheckEq(Resolve(t.con, provider), "COMMITTED", "connection teardown clears the rolled-back selection");
}

FED_TEST(AthenaBindingObserverDoesNotRetainDestroyedProviders) {
  FedTestDB t;
  t.Query("BEGIN");
  {
    FederationCredentialProvider first;
    FederationCredentialProvider second;
    CheckEq(Resolve(t.con, first), "AKIDEXAMPLE", "the first provider binds");
    CheckEq(Resolve(t.con, second), "AKIDEXAMPLE", "the second provider binds");
  }
  t.Query("ROLLBACK");
  FederationCredentialProvider surviving;
  CheckEq(Resolve(t.con, surviving), "AKIDEXAMPLE", "expired providers do not disrupt rollback or later bindings");
}

FED_TEST(AthenaIdentityWarnsWhenAConnectionSecretTakesOver) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  t.Query("SET enable_logging = true");
  AttachAthena(t);
  Check(WarningLogLines(t).empty(), "the ATTACH pins the identity without a warning");
  t.Query("CREATE SECRET own IN connection (TYPE aws, KEY_ID 'OWNKEY', SECRET 'synthetic', REGION 'us-east-1')");
  t.http->ClearRequests();
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the statement is answered, not refused");
  CheckSigned(t, "OWNKEY");
  CheckSwapWarned(t, "'fedtest_identity' in memory storage", "'own' in connection storage of connection");
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "a second statement runs");
  Check(WarningLogLines(t).size() == 1, "the swap is reported once, not once per signed request");
}

FED_TEST(AthenaIdentityWarnsOnTheCsvResultRouteToo) {
  FedTestDB t;
  MockAthena athena(t);
  WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, false);
  AddOrders(athena);
  FastPolling(t);
  t.Query("SET enable_logging = true");
  AttachAthena(t);
  t.Query("CREATE SECRET own IN connection (TYPE aws, KEY_ID 'OWNKEY', SECRET 'synthetic', REGION 'us-east-1')");
  t.http->ClearRequests();
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the CSV result route answers");
  Check(!athena.S3Gets().empty(), "the result file was read from S3");
  CheckSigned(t, "OWNKEY");
  CheckSwapWarned(t, "'fedtest_identity'", "'own'");
}

FED_TEST(AthenaIdentityWarnsWhenTheAttachSecretIsDroppedForTheBoundOne) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  t.Query("SET enable_logging = true");
  t.Query("CREATE SECRET own IN connection (TYPE aws, KEY_ID 'OWNKEY', SECRET 'synthetic', REGION 'us-east-1')");
  AttachAthena(t);
  CheckSigned(t, "OWNKEY");
  t.Query("DROP SECRET own FROM connection");
  t.http->ClearRequests();
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the bound shared secret answers");
  CheckSigned(t, "AKIDEXAMPLE");
  CheckSwapWarned(t, "'own' in connection storage of connection", "'fedtest_identity' in memory storage");
}

FED_TEST(AthenaIdentityWarnsOncePerAnsweringIdentityAcrossConnections) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  t.Query("SET enable_logging = true");
  AttachAthena(t);
  Connection other(t.db);
  Query(other, "CREATE SECRET own IN connection (TYPE aws, KEY_ID 'OWNKEY', SECRET 'synthetic', REGION 'us-east-1')");
  t.http->ClearRequests();
  Query(other, "SELECT count(*) FROM ath.sales.orders");
  CheckSigned(t, "OWNKEY");
  CheckSwapWarned(t, "'fedtest_identity'", "'own'");
  t.http->ClearRequests();
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the attaching connection still reads");
  CheckSigned(t, "AKIDEXAMPLE");
  Query(other, "SELECT count(*) FROM ath.sales.orders");
  Check(WarningLogLines(t).size() == 1, "the catalog's own identity and a repeat of the reported one add nothing");
  Query(other, "DROP SECRET own FROM connection");
  Query(other, "CREATE SECRET own2 IN connection (TYPE aws, KEY_ID 'OWN2KEY', SECRET 'synthetic', REGION 'us-east-1')");
  Query(other, "SELECT count(*) FROM ath.sales.orders");
  Check(WarningLogLines(t).size() == 2 && Contains(WarningLogLines(t)[1], "'own2'"),
        "another identity is reported once as well");
}

FED_TEST(AthenaIdentitySameNameRotationStaysSilent) {
  for (const string& options : {string(), string("Secret 'fedtest_identity'")}) {
    FedTestDB t;
    MockAthena athena(t);
    AddOrders(athena);
    FastPolling(t);
    t.Query("SET enable_logging = true");
    AttachAthena(t, options);
    t.Query("DROP SECRET fedtest_identity");
    t.Query(string("CREATE SECRET fedtest_identity ") + (options.empty() ? "" : "IN connection ") +
            "(TYPE aws, KEY_ID 'NEWKEY', SECRET 'synthetic', REGION 'us-east-1')");
    t.http->ClearRequests();
    CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the recreated secret answers: " + options);
    CheckSigned(t, "NEWKEY");
    Check(WarningLogLines(t).empty(), "a new key under the same name is a rotation, not a swap: " + options);
  }
}

FED_TEST(AthenaIdentitySameKeyUnderAnotherNameStaysSilent) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  t.Query("SET enable_logging = true");
  AttachAthena(t);
  t.Query("CREATE SECRET twin IN connection (TYPE aws, KEY_ID 'AKIDEXAMPLE', SECRET 'synthetic', REGION 'us-east-1')");
  t.http->ClearRequests();
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the connection's twin secret answers");
  CheckSigned(t, "AKIDEXAMPLE");
  Check(WarningLogLines(t).empty(), "the same access key id under another name is the same identity");
}

FED_TEST(AthenaIdentitySwapWhileLoggingIsOffIsReportedWhenLoggingStarts) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  AttachAthena(t);
  t.Query("CREATE SECRET own IN connection (TYPE aws, KEY_ID 'OWNKEY', SECRET 'synthetic', REGION 'us-east-1')");
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the swapped statement runs while logging is off");
  t.Query("SET enable_logging = true");
  Check(WarningLogLines(t).empty(), "nothing was recorded while logging was off");
  t.http->ClearRequests();
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the next statement runs");
  CheckSwapWarned(t, "'fedtest_identity'", "'own'");
}

FED_TEST(AthenaIdentityWarningAsErrorFailsTheSwapStatementUntilUndone) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  t.Query("SET enable_logging = true");
  t.Query("SET warnings_as_errors = true");
  AttachAthena(t);
  t.Query("CREATE SECRET own IN connection (TYPE aws, KEY_ID 'OWNKEY', SECRET 'synthetic', REGION 'us-east-1')");
  for (int attempt = 0; attempt < 2; attempt++) {
    const auto error = t.QueryError("SELECT count(*) FROM ath.sales.orders");
    Check(Contains(error, "different access key id"),
          "DuckDB's warnings_as_errors raises the warning as the statement's error every time: " + error);
  }
  Check(WarningLogLines(t).empty(), "a warning raised as an error was never written, so nothing is recorded");
  t.Query("DROP SECRET own FROM connection");
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "back on the pinned signer the statement runs");
}

FED_TEST(AthenaIdentityPinFollowsTheRotatedKey) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  t.Query("SET enable_logging = true");
  AttachAthena(t);
  t.Query("DROP SECRET fedtest_identity");
  t.Query("CREATE SECRET fedtest_identity (TYPE aws, KEY_ID 'NEWKEY', SECRET 'synthetic', REGION 'us-east-1')");
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the rotated secret answers");
  t.Query("CREATE SECRET twin IN connection (TYPE aws, KEY_ID 'NEWKEY', SECRET 'synthetic', REGION 'us-east-1')");
  t.http->ClearRequests();
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "a twin of the current key answers");
  CheckSigned(t, "NEWKEY");
  Check(WarningLogLines(t).empty(), "the pin followed the rotation, so the current key under another name is silent");
  t.Query("DROP SECRET twin FROM connection");
  t.Query("CREATE SECRET old IN connection (TYPE aws, KEY_ID 'AKIDEXAMPLE', SECRET 'synthetic', REGION 'us-east-1')");
  t.http->ClearRequests();
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the retired key under another name answers");
  CheckSigned(t, "AKIDEXAMPLE");
  CheckSwapWarned(t, "'fedtest_identity' in memory storage", "'old' in connection storage of connection");
}

FED_TEST(AthenaIdentitySameNamedOwnSecretsOfOtherConnectionsAreReported) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  t.Query("SET enable_logging = true");
  t.Query("CREATE SECRET own IN connection (TYPE aws, KEY_ID 'OWNKEY', SECRET 'synthetic', REGION 'us-east-1')");
  AttachAthena(t);
  Connection second(t.db);
  Query(second, "CREATE SECRET own IN connection (TYPE aws, KEY_ID 'OWN2KEY', SECRET 'synthetic', REGION 'us-east-1')");
  t.http->ClearRequests();
  Query(second, "SELECT count(*) FROM ath.sales.orders");
  CheckSigned(t, "OWN2KEY");
  const auto own_label = "'own' in connection storage of connection " + t.Scalar("SELECT current_connection_id()");
  const auto second_label = "'own' in connection storage of connection " +
                            second.Query("SELECT current_connection_id()")->Fetch()->GetValue(0, 0).ToString();
  CheckSwapWarned(t, own_label, second_label);
  Connection third(t.db);
  Query(third, "CREATE SECRET own IN connection (TYPE aws, KEY_ID 'OWN3KEY', SECRET 'synthetic', REGION 'us-east-1')");
  Query(third, "SELECT count(*) FROM ath.sales.orders");
  const auto warnings = WarningLogLines(t);
  Check(warnings.size() == 2 && warnings[0] != warnings[1],
        "a same-named own secret of another connection is another signer and is reported on its own");
}
