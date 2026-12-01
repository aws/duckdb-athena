// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "aws/credentials.hpp"
#include "duckdb/catalog/catalog_set.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include "duckdb/main/secret/secret_storage.hpp"
#include "fixture.hpp"
#include "fixture_options.hpp"
#include "unit.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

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

constexpr const char* DEFAULT_CREDENTIALS_SETTING = "aws_default_credentials";

void RegisterDefaultCredentialsSetting(FedTestDB& t) {
  DBConfig::GetConfig(t.Instance())
      .AddExtensionOption(DEFAULT_CREDENTIALS_SETTING,
                          "the aws extension's switch, mirrored for the lazy storage double", LogicalType::BOOLEAN,
                          Value::BOOLEAN(true));
}

bool DefaultCredentialsEnabled(ClientContext& context) {
  Value enabled;
  return !context.TryGetCurrentSetting(DEFAULT_CREDENTIALS_SETTING, enabled) || enabled.IsNull() ||
         enabled.GetValue<bool>();
}

class LazySecretStorage : public SecretStorage {
 public:
  explicit LazySecretStorage(bool finds = true) : SecretStorage("aws_default", 1000000000000LL), finds_(finds) {}

  unique_ptr<SecretEntry> StoreSecret(unique_ptr<const BaseSecret>, OnCreateConflict,
                                      optional_ptr<CatalogTransaction>) override {
    throw InvalidInputException("the lazy storage stores nothing");
  }
  vector<SecretEntry> AllSecrets(optional_ptr<CatalogTransaction>) override {
    if (dropped_) {
      return {};
    }
    return {*Entry("aws"), *Entry("s3")};
  }
  void DropSecretByName(const Identifier&, OnEntryNotFound, optional_ptr<CatalogTransaction>) override {
    dropped_ = true;
  }
  SecretMatch LookupSecret(const string& path, const string& type,
                           optional_ptr<CatalogTransaction> transaction) override {
    SecretMatch best;
    if (type != "aws" || dropped_ || !transaction || !transaction->context ||
        !DefaultCredentialsEnabled(*transaction->context)) {
      return best;
    }
    resolved_ = true;
    auto entry = Entry("aws");
    return SelectBestMatch(*entry, path, tie_break_offset, best);
  }
  unique_ptr<SecretEntry> GetSecretByName(const string& name, optional_ptr<CatalogTransaction>) override {
    if (dropped_) {
      return nullptr;
    }
    return name == "__lazy" ? Entry("aws") : name == "__lazy_s3" ? Entry("s3") : nullptr;
  }

 private:
  unique_ptr<SecretEntry> Entry(const string& type) {
    const bool aws = type == "aws";
    const char* provider = !resolved_ ? "lazy" : finds_ ? "credential_chain" : "none";
    auto secret = make_uniq<KeyValueSecret>(vector<string>{aws ? "" : "s3://"}, Identifier(type), Identifier(provider),
                                            Identifier(aws ? "__lazy" : "__lazy_s3"));
    if (resolved_ && finds_) {
      secret->secret_map["key_id"] = Value("LAZY");
      secret->secret_map["secret"] = Value("synthetic");
      secret->secret_map["region"] = Value("eu-north-1");
    }
    auto entry = make_uniq<SecretEntry>(std::move(secret));
    entry->persist_type = SecretPersistType::TEMPORARY;
    entry->storage_mode = storage_name;
    return entry;
  }

  bool finds_;
  bool resolved_ = false;
  bool dropped_ = false;
};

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

FED_TEST(CredentialsLazyDefaultSecretSignsOnTheFirstLookup) {
  FedTestDB t(NoDefaultSecret());
  SecretManager::Get(t.Instance()).LoadSecretStorage(make_uniq<LazySecretStorage>());
  FederationCredentialProvider provider;
  CheckEq(Resolve(t, provider), "LAZY", "a default secret resolved by the lookup itself signs the first request");
  CheckEq(Resolve(t, provider), "LAZY", "and the next");
  string region;
  t.InTransaction([&](ClientContext& context) { region = provider.Get(context).region; });
  CheckEq(region, "eu-north-1", "with the region the resolved secret carries");
}

FED_TEST(CredentialsLazyDefaultSecretSignsWhenNamed) {
  FedTestDB t(NoDefaultSecret());
  SecretManager::Get(t.Instance()).LoadSecretStorage(make_uniq<LazySecretStorage>());
  FederationCredentialProvider named(string(), "__lazy");
  CheckEq(Resolve(t, named), "LAZY",
          "naming the default secret resolves it through the lookup before reading its keys");
}

FED_TEST(CredentialsLazyDefaultS3SiblingSignsWhenNamedFirst) {
  FedTestDB t(NoDefaultSecret());
  SecretManager::Get(t.Instance()).LoadSecretStorage(make_uniq<LazySecretStorage>());
  FederationCredentialProvider s3_named(string(), "__lazy_s3");
  CheckEq(Resolve(t, s3_named), "LAZY", "the s3 sibling, which no s3 lookup resolves, is resolved by the aws lookup");
}

FED_TEST(CredentialsLazyDefaultSecretSignsWhenNamedBesideAnExplicitSecret) {
  FedTestDB t(NoDefaultSecret());
  SecretManager::Get(t.Instance()).LoadSecretStorage(make_uniq<LazySecretStorage>());
  t.Query("CREATE SECRET other (TYPE aws, KEY_ID 'OTHER', SECRET 'synthetic')");
  FederationCredentialProvider named(string(), "__lazy");
  CheckEq(Resolve(t, named), "LAZY", "the named default signs first time although the lookup's best match is 'other'");
}

FED_TEST(CredentialsLazyDefaultTheChainLeftEmptyRefusesNamingTheChain) {
  FedTestDB t(NoDefaultSecret());
  SecretManager::Get(t.Instance()).LoadSecretStorage(make_uniq<LazySecretStorage>(false));
  FederationCredentialProvider named(string(), "__lazy");
  CheckThrows([&] { Resolve(t, named); }, "credential chain found no credentials for it",
              "a named default the chain left empty names the chain");
  FederationCredentialProvider unnamed;
  CheckThrows([&] { Resolve(t, unnamed); }, "no AWS credentials are available", "and unnamed it is no signer");
}

FED_TEST(CredentialsLazyDefaultSwitchedOffRefusesNamingTheSetting) {
  FedTestDB t(NoDefaultSecret());
  RegisterDefaultCredentialsSetting(t);
  SecretManager::Get(t.Instance()).LoadSecretStorage(make_uniq<LazySecretStorage>());
  t.Query("SET aws_default_credentials = false");
  FederationCredentialProvider named(string(), "__lazy");
  CheckThrows([&] { Resolve(t, named); }, "while aws_default_credentials or enable_external_access is off",
              "a named default refuses while the setting is off, before any chain or key check");
  FederationCredentialProvider unnamed;
  CheckThrows([&] { Resolve(t, unnamed); }, "no AWS credentials are available", "and unnamed it is no signer");
}

FED_TEST(CredentialsOwnSecretDoesNotBindOtherConnectionsToTheDefault) {
  FedTestDB t(NoDefaultSecret());
  SecretManager::Get(t.Instance()).LoadSecretStorage(make_uniq<LazySecretStorage>());
  t.Query("CREATE SECRET regiononly (TYPE aws, REGION 'eu-west-3')");
  t.Query("CREATE SECRET own IN connection (TYPE aws, KEY_ID 'OWN', SECRET 'synthetic')");
  FederationCredentialProvider provider;
  CheckEq(Resolve(t, provider), "OWN", "the connection's own secret signs");
  t.Query("CREATE SECRET shared (TYPE aws, KEY_ID 'SHARED', SECRET 'synthetic')");
  t.Query("DROP SECRET own FROM connection");
  CheckEq(
      Resolve(t, provider), "SHARED",
      "the shared pass bound nothing to the default behind the own secret, so the shared secret created later signs");
}

FED_TEST(CredentialsKeylessExplicitAwsSecretDoesNotBlockTheDefault) {
  FedTestDB t(NoDefaultSecret());
  SecretManager::Get(t.Instance()).LoadSecretStorage(make_uniq<LazySecretStorage>());
  t.Query("CREATE SECRET regiononly (TYPE aws, REGION 'eu-west-3')");
  FederationCredentialProvider provider;
  CheckEq(Resolve(t, provider), "LAZY", "a region-only aws secret beside the default leaves the default to sign");
  string region;
  t.InTransaction([&](ClientContext& context) { region = provider.Get(context).region; });
  CheckEq(region, "eu-north-1", "and the signing secret's region is the default's, not the region-only secret's");
}

FED_TEST(CredentialsDefaultSwitchedOffAfterResolvingStopsSigning) {
  FedTestDB t(NoDefaultSecret());
  RegisterDefaultCredentialsSetting(t);
  SecretManager::Get(t.Instance()).LoadSecretStorage(make_uniq<LazySecretStorage>());
  FederationCredentialProvider first;
  CheckEq(Resolve(t, first), "LAZY", "the default signs while it is on");
  t.Query("SET aws_default_credentials = false");
  t.Query("CREATE SECRET regiononly (TYPE aws, REGION 'eu-west-3')");
  FederationCredentialProvider second;
  CheckThrows([&] { Resolve(t, second); }, "no AWS credentials are available",
              "once switched off, the resolved default is no candidate for a new catalog even when a key-less secret "
              "lists it");
  FederationCredentialProvider named(string(), "__lazy");
  CheckThrows([&] { Resolve(t, named); }, "while aws_default_credentials or enable_external_access is off",
              "and naming it refuses the same way although its keys are cached");
}

FED_TEST(CredentialsDroppedDefaultTellsTheBoundCatalogWhatToDo) {
  FedTestDB t(NoDefaultSecret());
  SecretManager::Get(t.Instance()).LoadSecretStorage(make_uniq<LazySecretStorage>());
  FederationCredentialProvider provider;
  CheckEq(Resolve(t, provider), "LAZY", "the catalog binds to the default");
  t.Query("DROP SECRET __lazy");
  CheckThrows([&] { Resolve(t, provider); }, "which was dropped. Name another secret with ATTACH OR REPLACE",
              "a bound catalog whose default was dropped is told to re-attach with another secret");
}

FED_TEST(CredentialsExplicitSecretsBeatTheLazyDefault) {
  FedTestDB t(NoDefaultSecret());
  SecretManager::Get(t.Instance()).LoadSecretStorage(make_uniq<LazySecretStorage>());
  FederationCredentialProvider first;
  CheckEq(Resolve(t, first), "LAZY", "the default signs while no explicit secret exists");
  t.Query("CREATE SECRET mine (TYPE s3, KEY_ID 'MINE', SECRET 'synthetic')");
  FederationCredentialProvider second;
  CheckEq(Resolve(t, second), "MINE", "an explicit s3 secret created later signs a new catalog ahead of the default");
  t.Query("CREATE SECRET theirs (TYPE aws, KEY_ID 'THEIRS', SECRET 'synthetic')");
  FederationCredentialProvider third;
  CheckEq(Resolve(t, third), "THEIRS", "an explicit aws secret ranks first");
  CheckEq(Resolve(t, first), "LAZY", "a catalog bound to the default keeps signing with it");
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
