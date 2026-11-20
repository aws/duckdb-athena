// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "aws/credentials.hpp"
#include "duckdb/catalog/catalog_set.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include "duckdb/main/secret/secret_storage.hpp"
#include "fixture.hpp"
#include "unit.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

FixtureOptions NoDefaultSecret() {
  FixtureOptions options;
  options.default_credentials = false;
  return options;
}

class TestSecretStorage : public CatalogSetSecretStorage {
 public:
  TestSecretStorage(DatabaseInstance& db, const string& name, int64_t priority, bool automatic)
      : CatalogSetSecretStorage(db, name, priority), automatic_(automatic) {
    secrets = make_uniq<CatalogSet>(Catalog::GetSystemCatalog(db));
  }

  bool IncludeInLookups() override { return automatic_; }

 private:
  bool automatic_;
};

void AddStorage(FedTestDB& t, const string& name, int64_t priority, bool automatic = true) {
  SecretManager::Get(t.Instance())
      .LoadSecretStorage(make_uniq<TestSecretStorage>(t.Instance(), name, priority, automatic));
}

void AddTransactionSecret(FedTestDB& t) {
  t.InTransaction([&](ClientContext& context) {
    auto secret = make_uniq<KeyValueSecret>(vector<string>{""}, "aws", "config", "own");
    secret->secret_map["key_id"] = Value("OWN");
    secret->secret_map["secret"] = Value("synthetic");
    SecretManager::Get(context).RegisterSecret(CatalogTransaction::GetSystemCatalogTransaction(context),
                                               std::move(secret), OnCreateConflict::ERROR_ON_CONFLICT,
                                               SecretPersistType::TRANSACTION);
  });
}

string Resolve(FedTestDB& t, FederationCredentialProvider& provider) {
  string key;
  t.InTransaction([&](ClientContext& context) { key = provider.Get(context).access_key_id; });
  return key;
}

string NativeKey(FedTestDB& t, const string& type = "aws", const string& path = "") {
  string key;
  t.InTransaction([&](ClientContext& context) {
    auto match =
        SecretManager::Get(context).LookupSecret(CatalogTransaction::GetSystemCatalogTransaction(context), path, type);
    if (match.HasMatch()) {
      Value value;
      match.GetSecret().Cast<KeyValueSecret>().TryGetValue("key_id", value);
      key = value.ToString();
    }
  });
  return key;
}

}

FED_TEST(CredentialsExcludedStorageRequiresAnExplicitName) {
  FedTestDB t(NoDefaultSecret());
  AddStorage(t, "named_only", 7, false);
  t.Query("CREATE SECRET hidden IN named_only (TYPE aws, KEY_ID 'HIDDEN', SECRET 'synthetic')");
  CheckEq(NativeKey(t), "", "DuckDB excludes the storage from automatic lookup");
  FederationCredentialProvider automatic;
  CheckThrows([&] { Resolve(t, automatic); }, "no AWS credentials are available", "automatic resolution excludes it");
  FederationCredentialProvider named("", "hidden");
  CheckEq(Resolve(t, named), "HIDDEN", "explicit names can still select the excluded storage");
}

FED_TEST(CredentialsExcludedStorageDoesNotCompeteWithMemory) {
  FedTestDB t;
  AddStorage(t, "named_only", 7, false);
  t.Query("CREATE SECRET hidden IN named_only (TYPE aws, KEY_ID 'HIDDEN', SECRET 'synthetic')");
  FederationCredentialProvider provider;
  CheckEq(Resolve(t, provider), NativeKey(t), "an excluded higher-priority storage cannot displace memory");
}

FED_TEST(CredentialsCustomStorageUsesItsNativePriority) {
  FedTestDB t;
  AddStorage(t, "preferred", 7);
  t.Query("CREATE SECRET custom IN preferred (TYPE aws, KEY_ID 'CUSTOM', SECRET 'synthetic')");
  FederationCredentialProvider provider;
  CheckEq(NativeKey(t), "CUSTOM", "DuckDB ranks the custom storage above memory");
  CheckEq(Resolve(t, provider), "CUSTOM", "the provider respects the custom priority");
}

FED_TEST(CredentialsCustomStorageTiesRemainAmbiguous) {
  FedTestDB t;
  AddStorage(t, "preferred", 7);
  t.Query("CREATE SECRET one IN preferred (TYPE aws, KEY_ID 'ONE', SECRET 'synthetic')");
  t.Query("CREATE SECRET two IN preferred (TYPE aws, KEY_ID 'TWO', SECRET 'synthetic')");
  FederationCredentialProvider provider;
  CheckThrows([&] { Resolve(t, provider); }, "2 aws secrets could sign", "names do not break equal-priority ties");
}

FED_TEST(CredentialsNativeAwsWinnerDoesNotGuessOtherCustomPriorities) {
  FedTestDB t;
  AddStorage(t, "preferred", 7);
  AddStorage(t, "last", 30);
  t.Query("CREATE SECRET first IN preferred (TYPE aws, KEY_ID 'FIRST', SECRET 'synthetic')");
  t.Query("CREATE SECRET last IN last (TYPE aws, KEY_ID 'LAST', SECRET 'synthetic')");
  FederationCredentialProvider provider;
  CheckEq(Resolve(t, provider), NativeKey(t), "the native AWS winner remains first across custom storages");
}

FED_TEST(CredentialsCustomWinnerCanHaveAKeylessSibling) {
  FedTestDB t;
  AddStorage(t, "first", 7);
  AddStorage(t, "last", 30);
  t.Query("CREATE SECRET a IN first (TYPE aws, KEY_ID 'EMPTY')");
  t.Query("CREATE SECRET z IN first (TYPE aws, KEY_ID 'SIGNER', SECRET 'synthetic')");
  t.Query("CREATE SECRET last IN last (TYPE aws, KEY_ID 'LAST', SECRET 'synthetic')");
  FederationCredentialProvider provider;
  CheckEq(Resolve(t, provider), "SIGNER", "filtering a keyless sibling does not change the winning backend");
}

FED_TEST(CredentialsKeylessWinnerCannotGuessTheNextCustomStorage) {
  FedTestDB t;
  AddStorage(t, "first", 7);
  AddStorage(t, "next", 8);
  t.Query("CREATE SECRET empty IN first (TYPE aws, KEY_ID 'EMPTY')");
  t.Query("CREATE SECRET next IN next (TYPE aws, KEY_ID 'NEXT', SECRET 'synthetic')");
  FederationCredentialProvider provider;
  CheckThrows([&] { Resolve(t, provider); }, "Name the secret in the Secret option of ATTACH OR REPLACE",
              "unknown fallback priority is refused");
  FederationCredentialProvider named("", "next");
  CheckEq(Resolve(t, named), "NEXT", "an explicit choice resolves the unknown fallback");
}

FED_TEST(CredentialsS3CustomStoragePreservesScopeRanking) {
  FedTestDB t(NoDefaultSecret());
  AddStorage(t, "custom", 7);
  t.Query("CREATE SECRET broad (TYPE s3, SCOPE '', KEY_ID 'BROAD', SECRET 'synthetic')");
  t.Query("CREATE SECRET scoped IN custom (TYPE s3, SCOPE 's3://', KEY_ID 'SCOPED', SECRET 'synthetic')");
  FederationCredentialProvider provider;
  CheckEq(NativeKey(t, "s3", "s3://"), "SCOPED", "the custom S3 scope is the native winner");
  CheckEq(Resolve(t, provider), "SCOPED", "custom scoring includes the matching scope");
}

FED_TEST(CredentialsUnknownS3StorageCannotSilentlyBreakACrossStorageTie) {
  FedTestDB t(NoDefaultSecret());
  AddStorage(t, "broad", 7);
  AddStorage(t, "scoped", 507);
  t.Query("CREATE SECRET a IN broad (TYPE s3, SCOPE '', KEY_ID 'BROAD', SECRET 'synthetic')");
  t.Query("CREATE SECRET z IN scoped (TYPE s3, SCOPE 's3://', KEY_ID 'SCOPED', SECRET 'synthetic')");
  FederationCredentialProvider provider;
  CheckThrows([&] { Resolve(t, provider); }, "Name the secret in the Secret option of ATTACH OR REPLACE",
              "unknown storage offsets cannot hide an equal score at a different scope length");
}

FED_TEST(CredentialsBoundSecretSurvivesUnrelatedCustomCandidates) {
  FedTestDB t;
  FederationCredentialProvider provider;
  CheckEq(Resolve(t, provider), "AKIDEXAMPLE", "the original secret becomes bound");
  AddStorage(t, "custom", 7);
  t.Query("CREATE SECRET half IN custom (TYPE aws, KEY_ID 'HALF')");
  t.Query("CREATE SECRET s3 IN custom (TYPE s3, KEY_ID 'S3', SECRET 'synthetic')");
  CheckEq(Resolve(t, provider), "AKIDEXAMPLE", "new custom candidates do not reselect a bound catalog");
}

FED_TEST(CredentialsOwnSecretCanBindTheNativeSharedCustomWinner) {
  FedTestDB t(NoDefaultSecret());
  AddStorage(t, "custom", 7);
  AddStorage(t, "named_only", 3, false);
  t.Query("CREATE SECRET shared IN custom (TYPE aws, KEY_ID 'SHARED', SECRET 'synthetic')");
  t.Query("CREATE SECRET hidden IN named_only (TYPE aws, KEY_ID 'HIDDEN', SECRET 'synthetic')");
  t.Query("CREATE SECRET own IN connection (TYPE aws, KEY_ID 'OWN', SECRET 'synthetic')");
  FederationCredentialProvider provider;
  CheckEq(Resolve(t, provider), "OWN", "the own secret signs without considering excluded storage");
  t.Query("DROP SECRET own FROM connection");
  CheckEq(Resolve(t, provider), "SHARED", "the native shared signer was bound independently");
}

FED_TEST(CredentialsTransactionSecretCanTieACustomStorage) {
  FedTestDB t(NoDefaultSecret());
  AddStorage(t, "zero", 0);
  t.Query("CREATE SECRET shared IN zero (TYPE aws, KEY_ID 'SHARED', SECRET 'synthetic')");
  t.Query("BEGIN");
  AddTransactionSecret(t);
  FederationCredentialProvider provider;
  CheckThrows([&] { Resolve(t, provider); }, "2 aws secrets could sign",
              "transaction storage and a registered storage may share offset zero");
  t.Query("ROLLBACK");
}

FED_TEST(CredentialsTransactionSecretOutranksLowerCustomStorage) {
  FedTestDB t(NoDefaultSecret());
  AddStorage(t, "custom", 7);
  t.Query("CREATE SECRET shared IN custom (TYPE aws, KEY_ID 'SHARED', SECRET 'synthetic')");
  t.Query("BEGIN");
  AddTransactionSecret(t);
  FederationCredentialProvider provider;
  CheckEq(Resolve(t, provider), "OWN", "transaction priority is proved against the native shared winner");
  t.Query("COMMIT");
  CheckEq(Resolve(t, provider), "SHARED", "committing the transaction keeps its shared binding");
}
