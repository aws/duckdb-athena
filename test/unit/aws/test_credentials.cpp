// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <filesystem>
#include <random>

#include "aws/credentials.hpp"
#include "aws/sigv4.hpp"
#include "fixture.hpp"
#include "transport/arrow_ipc/schema_cache_key.hpp"
#include "unit.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

FixtureOptions NoDefaultSecret() {
  FixtureOptions options;
  options.default_credentials = false;
  return options;
}

FederationAwsCredentials Resolve(FedTestDB& t, const string& region_override = "", const string& secret_name = "") {
  FederationAwsCredentials credentials;
  t.InTransaction([&](ClientContext& context) {
    credentials = FederationResolveAwsCredentials(context, region_override, secret_name);
  });
  return credentials;
}

string ResolveError(FedTestDB& t, const string& region_override = "", const string& secret_name = "") {
  try {
    Resolve(t, region_override, secret_name);
  } catch (std::exception& ex) {
    return ex.what();
  }
  return "<no error>";
}

}

FED_TEST(CredentialsFromTheDefaultAwsSecret) {
  FedTestDB t;
  auto credentials = Resolve(t);
  CheckEq(credentials.access_key_id, "AKIDEXAMPLE", "key id from the aws secret");
  CheckEq(credentials.secret_access_key, "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY", "secret from the aws secret");
  CheckEq(credentials.region, "us-east-1", "region from the aws secret");
  CheckEq(credentials.session_token, "", "no session token on a long-term key");
}

FED_TEST(CredentialsRegionOverrideWins) {
  FedTestDB t;
  CheckEq(Resolve(t, "ap-south-1").region, "ap-south-1", "region override beats the secret's region");
}

FED_TEST(CredentialsCarrySessionToken) {
  FedTestDB t(NoDefaultSecret());
  t.Query("CREATE SECRET sts (TYPE aws, KEY_ID 'ASIATEMP', SECRET 'tempsecret', SESSION_TOKEN 'tok123')");
  auto credentials = Resolve(t);
  CheckEq(credentials.access_key_id, "ASIATEMP", "temporary key id");
  CheckEq(credentials.session_token, "tok123", "session token read");
  CheckEq(credentials.region, "", "no region on the secret and no override leaves it empty");
}

FED_TEST(CredentialsFallBackToAnS3Secret) {
  FedTestDB t(NoDefaultSecret());
  t.Query(
      "CREATE SECRET s3_only (TYPE s3, KEY_ID 'S3KEY', SECRET 'S3SECRET', SESSION_TOKEN 'S3TOK', REGION "
      "'eu-central-1')");
  auto credentials = Resolve(t);
  CheckEq(credentials.access_key_id, "S3KEY", "key id from the s3 secret");
  CheckEq(credentials.secret_access_key, "S3SECRET", "secret from the s3 secret");
  CheckEq(credentials.session_token, "S3TOK", "session token from the s3 secret");
  CheckEq(credentials.region, "eu-central-1", "region from the s3 secret");
}

FED_TEST(CredentialsPreferAwsOverS3PerKey) {
  FedTestDB t(NoDefaultSecret());
  t.Query("CREATE SECRET a (TYPE aws, KEY_ID 'AWSKEY', SECRET 'AWSSECRET')");
  t.Query("CREATE SECRET s (TYPE s3, KEY_ID 'S3KEY', SECRET 'S3SECRET', REGION 'eu-west-3')");
  auto credentials = Resolve(t);
  CheckEq(credentials.access_key_id, "AWSKEY", "the aws secret's key id wins");
  CheckEq(credentials.secret_access_key, "AWSSECRET", "the aws secret's secret wins");
  CheckEq(credentials.region, "", "the identity is one secret, so the s3 secret's region is not borrowed");
}

FED_TEST(CredentialsNeverMixSecretsForTheIdentity) {
  FedTestDB t(NoDefaultSecret());
  t.Query("CREATE SECRET a (TYPE aws, KEY_ID 'AKIALONGTERM', SECRET 'longtermsecret')");
  t.Query("CREATE SECRET s (TYPE s3, KEY_ID 'ASIATEMP', SECRET 'tempsecret', SESSION_TOKEN 'S3TOK')");
  auto credentials = Resolve(t);
  CheckEq(credentials.access_key_id, "AKIALONGTERM", "the aws secret's key id wins");
  CheckEq(credentials.secret_access_key, "longtermsecret", "with its own secret");
  CheckEq(credentials.session_token, "", "and no session token borrowed from the s3 secret");
}

FED_TEST(CredentialsKeyOnlyAwsSecretDefersToTheS3Secret) {
  FedTestDB t(NoDefaultSecret());
  t.Query("CREATE SECRET half (TYPE aws, KEY_ID 'ONLYKEY')");
  t.Query("CREATE SECRET s (TYPE s3, KEY_ID 'S3KEY', SECRET 'S3SECRET')");
  auto credentials = Resolve(t);
  CheckEq(credentials.access_key_id, "S3KEY", "an aws secret without a secret is no candidate, so the s3 secret signs");
  CheckEq(credentials.secret_access_key, "S3SECRET", "with its own secret; nothing is paired across secrets");
}

FED_TEST(CredentialsSkipAnEmptyAwsKeyId) {
  FedTestDB t(NoDefaultSecret());
  t.Query("CREATE SECRET blank (TYPE aws, KEY_ID '', SECRET 'x', SESSION_TOKEN 'AWSTOK')");
  t.Query("CREATE SECRET s (TYPE s3, KEY_ID 'S3KEY', SECRET 'S3SECRET')");
  auto credentials = Resolve(t);
  CheckEq(credentials.access_key_id, "S3KEY", "an empty aws key id defers to the s3 secret");
  CheckEq(credentials.session_token, "", "without the aws secret's token");
}

FED_TEST(CredentialsRefuseWhenNoSecretExists) {
  FedTestDB t(NoDefaultSecret());
  auto error = ResolveError(t);
  Check(Contains(error, "no AWS credentials are available"), "no secret refused: " + error);
  Check(Contains(error, "LOAD httpfs") && Contains(error, "CREATE SECRET"), "the error says how to fix it");
}

FED_TEST(CredentialsRefuseAnEmptyKeyId) {
  FedTestDB t(NoDefaultSecret());
  t.Query("CREATE SECRET blank (TYPE aws, KEY_ID '', SECRET 'x')");
  Check(Contains(ResolveError(t), "no AWS credentials are available"), "an empty key id is no credentials");
}

FED_TEST(CredentialsKeyOnlySharedSecretIsNoCandidate) {
  FedTestDB t(NoDefaultSecret());
  t.Query("CREATE SECRET half (TYPE aws, KEY_ID 'ONLYKEY')");
  auto error = ResolveError(t);
  Check(Contains(error, "no AWS credentials are available"), "a key without a secret is no credentials: " + error);
  Check(Contains(error, "with KEY_ID and SECRET set"), "and the error says such a secret is no candidate: " + error);
}

FED_TEST(CredentialsRecordTheAnsweringSecretsName) {
  FedTestDB t;
  CheckEq(Resolve(t).secret_name, "fedtest_identity", "the session path records which secret answered");
}

FED_TEST(CredentialsRecordTheS3FallbackSecretsName) {
  FedTestDB t(NoDefaultSecret());
  t.Query("CREATE SECRET s3_only (TYPE s3, KEY_ID 'S3KEY', SECRET 'S3SECRET')");
  CheckEq(Resolve(t).secret_name, "s3_only", "the s3 fallback's name is recorded");
}

FED_TEST(CredentialsNamedSecretResolves) {
  FedTestDB t(NoDefaultSecret());
  t.Query(
      "CREATE SECRET mine (TYPE aws, KEY_ID 'NAMEDKEY', SECRET 'namedsecret', SESSION_TOKEN 'namedtok', REGION "
      "'eu-north-1')");
  auto credentials = Resolve(t, "", "mine");
  CheckEq(credentials.access_key_id, "NAMEDKEY", "key id from the named secret");
  CheckEq(credentials.secret_access_key, "namedsecret", "secret from the named secret");
  CheckEq(credentials.session_token, "namedtok", "session token from the named secret");
  CheckEq(credentials.region, "eu-north-1", "region from the named secret");
  CheckEq(credentials.secret_name, "mine", "the named secret is recorded");
}

FED_TEST(CredentialsNamedSecretBeatsTheSessionSecrets) {
  FedTestDB t;
  t.Query("CREATE SECRET bogus (TYPE aws, KEY_ID 'BOGUSKEY', SECRET 'bogussecret')");
  t.Query("CREATE SECRET mine (TYPE aws, KEY_ID 'NAMEDKEY', SECRET 'namedsecret')");
  CheckEq(Resolve(t, "", "mine").access_key_id, "NAMEDKEY", "the named secret wins whatever else the session holds");
}

FED_TEST(CredentialsNamedSecretMatchedWithoutRegardToCase) {
  FedTestDB t(NoDefaultSecret());
  t.Query("CREATE SECRET cased (TYPE aws, KEY_ID 'CASEDKEY', SECRET 'casedsecret')");
  CheckEq(Resolve(t, "", "CaSeD").access_key_id, "CASEDKEY", "a mixed-case name finds the secret");
}

FED_TEST(CredentialsNamedSecretOfTypeS3Resolves) {
  FedTestDB t(NoDefaultSecret());
  t.Query("CREATE SECRET s3_named (TYPE s3, KEY_ID 'S3NAMED', SECRET 's3namedsecret')");
  CheckEq(Resolve(t, "", "s3_named").access_key_id, "S3NAMED", "a named s3 secret signs");
}

FED_TEST(CredentialsNamedSecretRegionOverrideWins) {
  FedTestDB t(NoDefaultSecret());
  t.Query("CREATE SECRET mine (TYPE aws, KEY_ID 'NAMEDKEY', SECRET 'namedsecret', REGION 'eu-north-1')");
  CheckEq(Resolve(t, "ap-south-1", "mine").region, "ap-south-1", "the override beats the named secret's region");
}

FED_TEST(CredentialsNamedSecretMissingRefusedByName) {
  FedTestDB t;
  auto error = ResolveError(t, "", "absent");
  Check(Contains(error, "no secret named 'absent' is visible to this connection"),
        "a missing named secret is refused, and the error names it: " + error);
  Check(Contains(error, "or drop the Secret option to sign with the shared aws or s3 secrets"),
        "the error says how to fall back: " + error);
}

FED_TEST(CredentialsNamedSecretNeverFallsBackToTheSession) {
  FedTestDB t;
  t.Query("CREATE SECRET mine (TYPE aws, KEY_ID 'NAMEDKEY', SECRET 'namedsecret')");
  t.Query("DROP SECRET mine");
  Check(Contains(ResolveError(t, "", "mine"), "is visible to this connection"),
        "a dropped named secret refuses even though the default aws secret could answer");
}

FED_TEST(CredentialsRecoveryUsesAnAlreadyRotatedSecret) {
  FedTestDB t;
  t.Query("CREATE SECRET rot (TYPE aws, KEY_ID 'OLDKEY', SECRET 'oldsecret', SESSION_TOKEN 'oldtoken')");
  const auto used = Resolve(t, "", "rot");
  t.Query(
      "CREATE OR REPLACE SECRET rot "
      "(TYPE aws, KEY_ID 'NEWKEY', SECRET 'newsecret', SESSION_TOKEN 'newtoken')");
  FederationHttpResult refusal;
  refusal.status = 403;
  refusal.body = "{\"__type\":\"ExpiredTokenException\"}";
  bool recovered = false;
  t.InTransaction([&](ClientContext& context) { recovered = FederationRecoverSignedRequest(context, used, refusal); });
  Check(recovered, "an externally replaced secret satisfies recovery without refresh metadata");
  const auto current = Resolve(t, "", "rot");
  CheckEq(current.access_key_id, "NEWKEY", "recovery retains the replacement key");
  CheckEq(current.secret_access_key, "newsecret", "recovery retains the replacement secret");
  CheckEq(current.session_token, "newtoken", "recovery retains the replacement token");
}

FED_TEST(CredentialsNamedSecretWrongTypeRefused) {
  FedTestDB t;
  t.Query("CREATE SECRET webby (TYPE http)");
  auto error = ResolveError(t, "", "webby");
  Check(Contains(error, "'webby' has TYPE http"), "a non-aws/s3 secret is refused by type: " + error);
  Check(Contains(error, "TYPE aws or s3"), "the error names the accepted types: " + error);
}

FED_TEST(CredentialsNamedSecretWithoutKeyIdRefusedByName) {
  FedTestDB t;
  t.Query("CREATE SECRET keyless (TYPE aws, SECRET 'onlysecret')");
  auto error = ResolveError(t, "", "keyless");
  Check(Contains(error, "'keyless' has no key_id"),
        "a key-less named secret is refused, and the error names it: " + error);
}

FED_TEST(CredentialsNamedSecretWithoutSecretRefusedByName) {
  FedTestDB t;
  t.Query("CREATE SECRET half_named (TYPE aws, KEY_ID 'ONLYKEY')");
  auto error = ResolveError(t, "", "half_named");
  Check(Contains(error, "'half_named' has a key_id but no secret"),
        "a secret-less named secret is refused, and the error names it: " + error);
}

namespace {

constexpr const char* NO_CREDENTIALS_SENTENCE = "credentials are read from DuckDB secrets only";

}

FED_TEST(CredentialsRespectEnableExternalAccess) {
  FixtureOptions options;
  options.default_credentials = false;
  options.external_access = false;
  FedTestDB t(options);
  auto error = ResolveError(t);
  Check(Contains(error, "enable_external_access is false") &&
            Contains(error, "Open the database with enable_external_access on") && !Contains(error, "CREATE SECRET"),
        "with external access off the refusal offers no secret route, which DuckDB would refuse too: " + error);
}

FED_TEST(CredentialsIdentityFingerprintFollowsTheAnsweringKey) {
  FedTestDB t;
  t.Query("CREATE SECRET a (TYPE aws, KEY_ID 'KEYA', SECRET 'sa')");
  t.Query("CREATE SECRET b (TYPE aws, KEY_ID 'KEYB', SECRET 'sb')");
  t.Query("CREATE SECRET twin (TYPE aws, KEY_ID 'KEYA', SECRET 'other')");
  const auto a = FederationIdentityFingerprint(Resolve(t, "", "a").access_key_id, "");
  Check(a != FederationIdentityFingerprint(Resolve(t, "", "b").access_key_id, ""),
        "two secrets with different keys key the schema cache apart");
  Check(a == FederationIdentityFingerprint(Resolve(t, "", "twin").access_key_id, ""),
        "the same key through two secrets shares one cache identity");
}

FED_TEST(CredentialsSourceDescribesTheSecret) {
  FedTestDB t;
  CheckEq(Resolve(t).source, "DuckDB secret 'fedtest_identity'", "a secret source names the secret");
}

FED_TEST(CredentialsRefuseTwoAwsSecretsByName) {
  FedTestDB t;
  t.Query("CREATE SECRET bogus (TYPE aws, KEY_ID 'BOGUSKEY', SECRET 'bogussecret')");
  auto error = ResolveError(t);
  Check(Contains(error, "2 aws secrets could sign this request: 'bogus', 'fedtest_identity'"),
        "two aws secrets with key material are refused, both named in order: " + error);
  Check(Contains(error, "name the one to sign with in the Secret option of ATTACH OR REPLACE."),
        "the refusal says how to name one: " + error);
}

FED_TEST(CredentialsRefuseTwoS3SecretsWithoutAnAwsOne) {
  FedTestDB t(NoDefaultSecret());
  t.Query("CREATE SECRET s3_two (TYPE s3, KEY_ID 'S3TWO', SECRET 'two')");
  t.Query("CREATE SECRET s3_one (TYPE s3, KEY_ID 'S3ONE', SECRET 'one')");
  auto error = ResolveError(t);
  Check(Contains(error, "2 s3 secrets could sign this request: 's3_one', 's3_two'"),
        "two s3 secrets are refused when no aws secret decides: " + error);
}

FED_TEST(CredentialsOneAwsSecretBesideTwoS3SecretsSignsWithTheAwsOne) {
  FedTestDB t(NoDefaultSecret());
  t.Query("CREATE SECRET only_aws (TYPE aws, KEY_ID 'AWSKEY', SECRET 'awssecret', REGION 'eu-west-1')");
  t.Query("CREATE SECRET s3_one (TYPE s3, KEY_ID 'S3ONE', SECRET 'one', REGION 'eu-west-2')");
  t.Query("CREATE SECRET s3_two (TYPE s3, KEY_ID 'S3TWO', SECRET 'two', REGION 'eu-west-3')");
  auto credentials = Resolve(t);
  CheckEq(credentials.access_key_id, "AWSKEY", "the only aws secret signs; the s3 secrets never decide the identity");
  CheckEq(credentials.region, "eu-west-1", "its region is used");
}

FED_TEST(CredentialsBucketScopedS3SecretIsNotACandidate) {
  FedTestDB t(NoDefaultSecret());
  t.Query("CREATE SECRET scoped (TYPE s3, KEY_ID 'SCOPEDKEY', SECRET 'scopedsecret', SCOPE 's3://one-bucket')");
  Check(Contains(ResolveError(t), "no AWS credentials are available"),
        "a secret scoped to one bucket matches no Athena request and never signs one");
  t.Query("CREATE SECRET wide (TYPE s3, KEY_ID 'WIDEKEY', SECRET 'widesecret')");
  CheckEq(Resolve(t).access_key_id, "WIDEKEY",
          "the default-scoped s3 secret signs, and the bucket-scoped one does not make the pair ambiguous");
}

FED_TEST(CredentialsSecretsWithoutKeyMaterialAreNotCandidates) {
  FedTestDB t;
  t.Query("CREATE SECRET blank (TYPE aws, KEY_ID '', SECRET 'x')");
  t.Query("CREATE SECRET keyless (TYPE aws, SECRET 'y')");
  t.Query("CREATE SECRET half (TYPE aws, KEY_ID 'ONLYKEY')");
  t.Query("CREATE SECRET empty (TYPE aws, KEY_ID 'EKEY', SECRET '')");
  CheckEq(Resolve(t).access_key_id, "AKIDEXAMPLE", "secrets that cannot sign never make the choice ambiguous");
}

FED_TEST(CredentialsAConnectionsOwnUnusableSecretIsRefusedByName) {
  FedTestDB t;
  t.Query("CREATE SECRET own IN connection (TYPE aws, KEY_ID 'OWNKEY')");
  auto error = ResolveError(t);
  Check(
      Contains(error, "'own' has a key_id but no secret"),
      "a connection's own secret without a secret is refused with its name, not skipped for the shared one: " + error);
  Check(Contains(error, "DROP SECRET <name> FROM connection"),
        "and the refusal says dropping it takes it out of the candidates: " + error);
  error = ResolveError(t, "", "own");
  Check(Contains(error, "'own' has a key_id but no secret") && !Contains(error, "DROP SECRET"),
        "named, the same secret is refused with its name but without the drop remedy, which would not fall back: " +
            error);
  t.Query("CREATE SECRET own_ok IN connection (TYPE aws, KEY_ID 'OKKEY', SECRET 'oksecret')");
  error = ResolveError(t);
  Check(Contains(error, "'own' has a key_id but no secret") && !Contains(error, "could sign"),
        "beside a usable own secret it is still refused with its name, not reported as an ambiguous pair: " + error);
  t.Query("DROP SECRET own");
  CheckEq(Resolve(t).access_key_id, "OKKEY", "dropped, the usable own secret signs");
  t.Query("DROP SECRET own_ok");
  t.Query("CREATE SECRET own IN connection (TYPE aws, SECRET 'ownsecret')");
  error = ResolveError(t);
  Check(Contains(error, "'own' has no key_id"), "and one without a key id likewise: " + error);
  t.Query("DROP SECRET own");
  CheckEq(Resolve(t).access_key_id, "AKIDEXAMPLE", "dropped, the shared secret signs again");
}

struct TempSecretDir {
  std::filesystem::path path =
      std::filesystem::temp_directory_path() / ("fedtest-secrets-" + std::to_string(std::random_device()()));
  TempSecretDir() { std::filesystem::create_directories(path); }
  ~TempSecretDir() { std::filesystem::remove_all(path); }
};

FED_TEST(CredentialsTemporarySecretOutranksAPersistentOne) {
  TempSecretDir dir;
  FixtureOptions options;
  options.persistent_secret_dir = dir.path.string();
  FedTestDB t(options);
  t.Query("CREATE PERSISTENT SECRET stored (TYPE aws, KEY_ID 'STOREDKEY', SECRET 'storedsecret')");
  CheckEq(Resolve(t).access_key_id, "AKIDEXAMPLE",
          "a temporary secret outranks a persistent one, as DuckDB's own lookup ranks them, so the pair is not "
          "ambiguous");
  t.Query("DROP SECRET fedtest_identity");
  CheckEq(Resolve(t).access_key_id, "STOREDKEY", "with no temporary secret left, the persistent one signs");
}

FED_TEST(CredentialsKeylessTemporarySecretDoesNotHideAPersistentOne) {
  TempSecretDir dir;
  FixtureOptions options;
  options.persistent_secret_dir = dir.path.string();
  options.default_credentials = false;
  FedTestDB t(options);
  t.Query("CREATE SECRET blank (TYPE aws, KEY_ID '', SECRET 'x')");
  t.Query("CREATE SECRET emptied (TYPE aws, KEY_ID 'EKEY', SECRET '')");
  t.Query("CREATE PERSISTENT SECRET stored (TYPE aws, KEY_ID 'STOREDKEY', SECRET 'storedsecret')");
  CheckEq(Resolve(t).access_key_id, "STOREDKEY",
          "a temporary secret that cannot sign does not pin the storage; the persistent one that can sign is chosen");
}

FED_TEST(CredentialsLongerScopeS3SecretOutranksACatchAllOne) {
  FedTestDB t(NoDefaultSecret());
  t.Query("CREATE SECRET catchall (TYPE s3, KEY_ID 'CATCHALLKEY', SECRET 'catchall', SCOPE '')");
  t.Query("CREATE SECRET scheme (TYPE s3, KEY_ID 'SCHEMEKEY', SECRET 'scheme')");
  CheckEq(Resolve(t).access_key_id, "SCHEMEKEY",
          "DuckDB's own scope ranking still decides between two s3 secrets; only its name tie-break is refused");
}

FED_TEST(CredentialsBoundDefaultNameInTwoStoragesStaysReadable) {
  TempSecretDir dir;
  FixtureOptions options;
  options.persistent_secret_dir = dir.path.string();
  options.default_credentials = false;
  FedTestDB t(options);
  t.Query("CREATE PERSISTENT SECRET (TYPE aws, KEY_ID 'PERSISTKEY', SECRET 'persistsecret')");
  t.Query("CREATE SECRET (TYPE aws, KEY_ID 'SESSIONKEY', SECRET 'sessionsecret')");
  FederationCredentialProvider provider("us-east-1", "");
  t.InTransaction([&](ClientContext& context) {
    CheckEq(provider.Get(context).access_key_id, "SESSIONKEY", "the temporary __default_aws is bound");
    CheckEq(provider.Get(context).access_key_id, "SESSIONKEY",
            "the bound secret is re-read from its own storage, not refused as a name in two storages");
  });
}

FED_TEST(CredentialsConnectionScopedAwsSecretOutranksTheSessionOne) {
  FedTestDB t;
  t.Query("CREATE SECRET own IN connection (TYPE aws, KEY_ID 'OWNKEY', SECRET 'ownsecret')");
  auto credentials = Resolve(t);
  CheckEq(credentials.access_key_id, "OWNKEY", "the connection's own secret signs its requests first");
  CheckEq(credentials.secret_storage, "connection", "and it is the connection storage that answered");
}

FED_TEST(CredentialsConnectionScopedS3SecretDoesNotOutrankASessionAwsOne) {
  FedTestDB t;
  t.Query("CREATE SECRET own_s3 IN connection (TYPE s3, KEY_ID 'OWNS3KEY', SECRET 'ownsecret')");
  CheckEq(Resolve(t).access_key_id, "AKIDEXAMPLE", "an aws secret is preferred over an s3 one whatever its storage");
}

FED_TEST(CredentialsNeverComeFromTheEnvironment) {
  FedTestDB t(NoDefaultSecret());
  ScopedEnv key("AWS_ACCESS_KEY_ID", "ENVKEY");
  ScopedEnv secret("AWS_SECRET_ACCESS_KEY", "envsecret");
  ScopedEnv token("AWS_SESSION_TOKEN", "envtoken");
  auto error = ResolveError(t);
  Check(Contains(error, "no AWS credentials are available") && Contains(error, NO_CREDENTIALS_SENTENCE),
        "exported keys are not a credential source: " + error);
  Check(Contains(error, "LOAD httpfs; CREATE SECRET aws_identity (TYPE aws, KEY_ID '...', SECRET '...'") &&
            Contains(error,
                     "LOAD aws; CREATE SECRET aws_identity (TYPE aws, PROVIDER credential_chain, REFRESH 'auto');"),
        "the refusal lists the two secret routes: " + error);
  Check(!Contains(error, "export AWS_ACCESS_KEY_ID") && !Contains(error, "ProfileName") && !Contains(error, "ENVKEY"),
        "and offers neither the environment nor a profile as a route: " + error);
}
