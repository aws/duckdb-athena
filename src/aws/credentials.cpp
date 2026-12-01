// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "aws/credentials.hpp"

#include <algorithm>
#include <cstdlib>
#include <mutex>

#include "aws/sigv4.hpp"
#include "diagnostics/failure.hpp"
#include "diagnostics/log.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/secret/secret.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include "duckdb/main/secret/secret_storage.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/transaction/meta_transaction.hpp"
#include "transport/http_stream.hpp"
#include "transport/http_transport.hpp"
#include "transport/service_error.hpp"

namespace duckdb {

struct FederationCredentialBinding {
  mutex lock;
  string name;
  string storage;
  optional_idx transaction;
  string pinned_key_id;
  string pinned_signer;
  vector<string> reported_signers;
  static constexpr idx_t MAX_REPORTED_SIGNERS = 64;
};

namespace {

struct PendingCredentialBindings : public ClientContextState {
  struct Pending {
    weak_ptr<FederationCredentialBinding> binding;
    transaction_t transaction;
  };

  mutex lock;
  vector<Pending> bindings;

  void Track(const shared_ptr<FederationCredentialBinding>& binding, transaction_t transaction) {
    lock_guard<mutex> guard(lock);
    bindings.push_back({binding, transaction});
  }

  void Finish(bool commit) {
    vector<Pending> pending;
    {
      lock_guard<mutex> guard(lock);
      pending.swap(bindings);
    }
    for (auto& entry : pending) {
      auto binding = entry.binding.lock();
      if (!binding) {
        continue;
      }
      lock_guard<mutex> guard(binding->lock);
      if (binding->transaction.IsValid() && binding->transaction.GetIndex() == entry.transaction) {
        if (!commit) {
          binding->name.clear();
          binding->storage.clear();
        }
        binding->transaction = optional_idx();
      }
    }
  }

  ~PendingCredentialBindings() override { Finish(false); }
  void TransactionCommit(MetaTransaction&, ClientContext&) override { Finish(true); }
  void TransactionRollback(MetaTransaction&, ClientContext&) override { Finish(false); }
};

void BindCredentialSecret(ClientContext& context, const shared_ptr<FederationCredentialBinding>& binding, string name,
                          string storage) {
  auto transaction = MetaTransaction::Get(context).global_transaction_id;
  context.registered_state->GetOrCreate<PendingCredentialBindings>("athena_credential_bindings")
      ->Track(binding, transaction);
  binding->transaction = optional_idx(transaction);
  binding->name = std::move(name);
  binding->storage = std::move(storage);
}

void RequireCommittedBinding(ClientContext& context, const FederationCredentialBinding& binding) {
  if (binding.transaction.IsValid() &&
      binding.transaction.GetIndex() != MetaTransaction::Get(context).global_transaction_id) {
    throw FederationError<TransactionException>(
        FederationOperation::SECRET,
        "this catalog's shared secret binding is pending in another transaction. Commit or roll back "
        "that transaction before using the catalog here, or use this connection's own secret.");
  }
}

constexpr int64_t CLOCK_JITTER_SECONDS = 5;
constexpr const char* AWS_DEFAULT_STORAGE = "aws_default";
constexpr int64_t AWS_DEFAULT_STORAGE_OFFSET = 1000000000000LL;

constexpr const char* NO_CREDENTIALS =
    "no AWS credentials are available: this connection sees no aws or s3 DuckDB secret that can sign "
    "automatically, one with KEY_ID and SECRET set and no narrowing SCOPE, and credentials are read from DuckDB "
    "secrets only, never from the environment or the AWS profile files. Create one with LOAD httpfs; CREATE SECRET "
    "aws_identity (TYPE aws, KEY_ID '...', SECRET '...', SESSION_TOKEN '...'); or with LOAD aws; CREATE SECRET "
    "aws_identity (TYPE aws, PROVIDER credential_chain, REFRESH 'auto'); which reads the environment, the default "
    "profile, SSO, roles and instance metadata.";

bool HasKeyId(const BaseSecret& secret) {
  Value key_id;
  return secret.Cast<KeyValueSecret>().TryGetValue("key_id", key_id) && !key_id.IsNull() && !key_id.ToString().empty();
}

bool HasKeyMaterial(const BaseSecret& secret) {
  Value value;
  return HasKeyId(secret) && secret.Cast<KeyValueSecret>().TryGetValue("secret", value) && !value.IsNull() &&
         !value.ToString().empty();
}

bool StorageOffset(const string& storage, int64_t& offset) {
  if (storage == SecretManager::TRANSACTION_STORAGE_NAME) {
    offset = SecretStorage::TRANSACTION_STORAGE_OFFSET;
  } else if (storage == SecretManager::CONNECTION_STORAGE_NAME) {
    offset = SecretStorage::CONNECTION_STORAGE_OFFSET;
  } else if (storage == SecretManager::TEMPORARY_STORAGE_NAME) {
    offset = SecretStorage::TEMPORARY_STORAGE_OFFSET;
  } else if (storage == SecretManager::LOCAL_FILE_STORAGE_NAME) {
    offset = SecretStorage::LOCAL_FILE_STORAGE_OFFSET;
  } else if (storage == AWS_DEFAULT_STORAGE) {
    offset = AWS_DEFAULT_STORAGE_OFFSET;
  } else {
    return false;
  }
  return true;
}

bool DefaultSecretsEnabled(optional_ptr<ClientContext> context) {
  Value enabled;
  return context && Settings::Get<EnableExternalAccessSetting>(*context) &&
         (!context->TryGetCurrentSetting("aws_default_credentials", enabled) || enabled.IsNull() ||
          enabled.GetValue<bool>());
}

bool EndsWithItsOwner(const string& storage) {
  return storage == SecretManager::CONNECTION_STORAGE_NAME || storage == SecretManager::TRANSACTION_STORAGE_NAME;
}

bool CanSign(const SecretEntry& entry, const char* type, const char* path) {
  const auto& secret = *entry.secret;
  return secret.GetType() == type && secret.MatchScore(path) >= 0 &&
         (HasKeyMaterial(secret) || EndsWithItsOwner(entry.storage_mode));
}

struct Signers {
  const char* type;
  vector<SecretEntry> secrets;
  bool incomplete = false;
};

bool SigningScore(const SecretEntry& entry, const SecretMatch& native, const char* path, int64_t& score) {
  int64_t offset;
  if (entry.storage_mode == native.secret_entry->storage_mode) {
    offset = 100 * native.GetSecret().MatchScore(path) - native.score;
  } else if (!StorageOffset(entry.storage_mode, offset)) {
    return false;
  }
  score = 100 * entry.secret->MatchScore(path) - offset;
  return true;
}

Signers BestSigners(SecretManager& manager, CatalogTransaction transaction, bool session_only) {
  auto lookup = transaction;
  if (session_only) {
    lookup.context = nullptr;
  }
  vector<SecretEntry> all;
  auto signers_of = [&](const char* type, const char* path, bool defaults) {
    Signers signers{type, {}};
    auto native = manager.LookupSecret(lookup, path, type);
    if (!native.HasMatch()) {
      return signers;
    }
    if (all.empty()) {
      all = manager.AllSecrets(transaction);
    }
    const bool default_matches = defaults && DefaultSecretsEnabled(lookup.context);
    SecretMatch shared;
    if (!*path && native.secret_entry->storage_mode == SecretManager::TRANSACTION_STORAGE_NAME) {
      auto shared_transaction = transaction;
      shared_transaction.context = nullptr;
      shared = manager.LookupSecret(shared_transaction, path, type);
    }
    const bool winning_storage_can_sign = std::any_of(all.begin(), all.end(), [&](const SecretEntry& entry) {
      return entry.secret && entry.storage_mode == native.secret_entry->storage_mode && CanSign(entry, type, path);
    });
    auto best = NumericLimits<int64_t>::Minimum();
    for (auto& entry : all) {
      if (!entry.secret || !CanSign(entry, type, path) || (session_only && EndsWithItsOwner(entry.storage_mode)) ||
          (!default_matches && entry.storage_mode == AWS_DEFAULT_STORAGE)) {
        continue;
      }
      int64_t score;
      if (!SigningScore(entry, native, path, score) &&
          !(shared.HasMatch() && entry.storage_mode == shared.secret_entry->storage_mode &&
            SigningScore(entry, shared, path, score))) {
        if (*path || !winning_storage_can_sign) {
          signers.incomplete = true;
        }
        continue;
      }
      if (score > best) {
        best = score;
        signers.secrets.clear();
      }
      if (score == best) {
        signers.secrets.push_back(entry);
      }
    }
    return signers;
  };
  auto best_of = [&](bool defaults) {
    auto aws = signers_of("aws", "", defaults);
    return aws.secrets.empty() && !aws.incomplete ? signers_of("s3", "s3://", defaults) : aws;
  };
  auto named = best_of(false);
  return named.secrets.empty() && !named.incomplete ? best_of(true) : named;
}

void RefuseAmbiguousSigners(const Signers& signers) {
  if (signers.incomplete) {
    throw FederationError<InvalidConfigurationException>(
        FederationOperation::SECRET,
        "no Secret was named, and the %s secrets include one in a custom storage that cannot be ranked. "
        "Name the secret in the Secret option of ATTACH OR REPLACE.",
        signers.type);
  }
  if (signers.secrets.size() < 2) {
    return;
  }
  vector<string> names;
  for (auto& entry : signers.secrets) {
    names.push_back("'" + entry.secret->GetName().GetIdentifierName() + "'");
  }
  std::sort(names.begin(), names.end());
  const bool connection_only = std::all_of(
      signers.secrets.begin(), signers.secrets.end(),
      [](const SecretEntry& entry) { return entry.storage_mode == SecretManager::CONNECTION_STORAGE_NAME; });
  const char* recipe = connection_only
                           ? "Drop the ones you do not mean with DROP SECRET <name> FROM connection, or name one in "
                             "the Secret option of ATTACH OR REPLACE. A secret created IN connection signs for this "
                             "connection only, so other connections cannot use a catalog that names it."
                           : "Drop the ones you do not mean, create one IN connection for this connection's own "
                             "requests, or name the one to sign with in the Secret option of ATTACH OR REPLACE.";
  throw FederationError<InvalidConfigurationException>(
      FederationOperation::SECRET, "no Secret was named, and %llu %s secrets could sign this request: %s. %s",
      static_cast<unsigned long long>(signers.secrets.size()), signers.type, StringUtil::Join(names, ", "), recipe);
}

void RequireSigningType(const BaseSecret& secret, const string& secret_name) {
  const auto& secret_type = static_cast<const string&>(secret.GetType());
  if (!StringUtil::CIEquals(secret_type, "aws") && !StringUtil::CIEquals(secret_type, "s3")) {
    throw FederationError<InvalidConfigurationException>(
        FederationOperation::SECRET, "'%s' has TYPE %s and cannot sign an AWS request. Use a secret of TYPE aws or s3.",
        secret_name, secret_type);
  }
}

unique_ptr<SecretEntry> NamedSecret(SecretManager& manager, CatalogTransaction transaction, const string& secret_name) {
  unique_ptr<SecretEntry> named;
  try {
    named = manager.GetSecretByName(transaction, StringUtil::Lower(secret_name));
  } catch (std::exception& ex) {
    const auto words =
        FederationWithoutTrailingPeriod(FederationRethrowUnless(ex, ExceptionType::INVALID_CONFIGURATION).RawMessage());
    if (!StringUtil::Contains(words, "Ambiguity detected")) {
      throw;
    }
    throw FederationError<InvalidConfigurationException>(
        FederationOperation::SECRET,
        "'%s' exists in more than one secret storage: %s. Drop the copy you do not mean with DROP "
        "SECRET %s FROM <storage>, using the storage name duckdb_secrets() shows.",
        secret_name, words, secret_name);
  }
  if (!named || !named->secret) {
    throw FederationError<InvalidConfigurationException>(
        FederationOperation::SECRET,
        "no secret named '%s' is visible to this connection, which cannot see a secret another "
        "connection created IN connection. Create it with CREATE SECRET %s (TYPE aws, KEY_ID '...', SECRET '...'), or "
        "drop the Secret option to sign with the shared aws or s3 secrets.",
        secret_name, secret_name);
  }
  RequireSigningType(*named->secret, secret_name);
  if (named->storage_mode == AWS_DEFAULT_STORAGE) {
    if (!DefaultSecretsEnabled(transaction.context)) {
      throw FederationError<InvalidConfigurationException>(
          FederationOperation::SECRET,
          "'%s' cannot sign a request while aws_default_credentials or enable_external_access is off. Name another "
          "secret in the Secret option, or run %s.",
          secret_name, FEDERATION_SECRET_RECIPE);
    }
    if (!HasKeyMaterial(*named->secret)) {
      manager.LookupSecret(transaction, "", "aws");
      if (auto resolved = manager.GetSecretByName(transaction, StringUtil::Lower(secret_name), named->storage_mode)) {
        named = std::move(resolved);
      }
    }
  }
  return named;
}

void RequireKeyMaterial(const SecretEntry& entry, const string& secret_name, bool unnamed) {
  const auto& secret = *entry.secret;
  const char* remedy =
      unnamed && EndsWithItsOwner(entry.storage_mode) ? ", or drop it with DROP SECRET <name> FROM connection" : "";
  if (entry.storage_mode == AWS_DEFAULT_STORAGE && !HasKeyMaterial(secret)) {
    if (secret.GetProvider() == Identifier("lazy")) {
      throw FederationError<InvalidConfigurationException>(
          FederationOperation::SECRET,
          "'%s' cannot sign a request: the aws extension has not resolved it, because aws_default_credentials or "
          "enable_external_access is off. Name another secret in the Secret option, or run %s.",
          secret_name, FEDERATION_SECRET_RECIPE);
    }
    throw FederationError<InvalidConfigurationException>(
        FederationOperation::SECRET,
        "'%s' cannot sign a request: the aws extension's credential chain found no credentials for it, and it is not "
        "run again in this database. Name another secret in the Secret option, or run %s.",
        secret_name, FEDERATION_SECRET_RECIPE);
  }
  if (!HasKeyId(secret)) {
    throw FederationError<InvalidConfigurationException>(
        FederationOperation::SECRET,
        "'%s' has no key_id and cannot sign a request. Recreate it with KEY_ID and SECRET set, or name "
        "another secret in the Secret option%s.",
        secret_name, remedy);
  }
  if (!HasKeyMaterial(secret)) {
    throw FederationError<InvalidConfigurationException>(
        FederationOperation::SECRET,
        "'%s' has a key_id but no secret and cannot sign a request. Recreate it with SECRET set, or "
        "name another secret in the Secret option%s.",
        secret_name, remedy);
  }
}

FederationAwsCredentials CredentialsFrom(const SecretEntry& entry, const string& secret_name,
                                         const string& region_override) {
  const auto& secret = *entry.secret;
  FederationAwsCredentials credentials;
  credentials.secret_name = secret_name.empty() ? secret.GetName().GetIdentifierName() : secret_name;
  credentials.secret_storage = entry.storage_mode;
  credentials.source = "DuckDB secret '" + credentials.secret_name + "'";
  RequireKeyMaterial(entry, credentials.secret_name, secret_name.empty());
  const auto& values = secret.Cast<KeyValueSecret>();
  Value value;
  values.TryGetValue("key_id", value);
  credentials.access_key_id = value.ToString();
  values.TryGetValue("secret", value);
  credentials.secret_access_key = value.ToString();
  if (values.TryGetValue("session_token", value) && !value.IsNull()) {
    credentials.session_token = value.ToString();
  }
  credentials.region = region_override;
  if (credentials.region.empty() && values.TryGetValue("region", value) && !value.IsNull()) {
    credentials.region = value.ToString();
  }
  return credentials;
}

FederationAwsCredentials Choose(const Signers& signers, const string& region_override) {
  for (auto& entry : signers.secrets) {
    if (EndsWithItsOwner(entry.storage_mode)) {
      RequireKeyMaterial(entry, entry.secret->GetName().GetIdentifierName(), true);
    }
  }
  RefuseAmbiguousSigners(signers);
  return CredentialsFrom(signers.secrets[0], string(), region_override);
}

FederationAwsCredentials BoundCredentials(SecretManager& manager, CatalogTransaction transaction, const string& name,
                                          const string& storage, const string& region) {
  auto bound = manager.GetSecretByName(transaction, name, storage);
  if ((!bound || !bound->secret) && storage == AWS_DEFAULT_STORAGE) {
    throw FederationError<InvalidConfigurationException>(
        FederationOperation::SECRET,
        "this catalog signs with the aws extension's default secret '%s', which was dropped. Name another secret with "
        "ATTACH OR REPLACE, or create one IN connection.",
        name);
  }
  if (!bound || !bound->secret) {
    throw FederationError<InvalidConfigurationException>(
        FederationOperation::SECRET,
        "this catalog signs with secret '%s' in %s storage, which no longer exists or is not yet "
        "visible to this transaction. Recreate it under that name in that storage, name another secret with ATTACH OR "
        "REPLACE, or create one IN connection.",
        name, storage);
  }
  RequireSigningType(*bound->secret, name);
  return CredentialsFrom(*bound, string(), region);
}

[[noreturn]] void RefuseNoCredentials(ClientContext& context) {
  if (!Settings::Get<EnableExternalAccessSetting>(DBConfig::GetConfig(context))) {
    throw FederationError<InvalidConfigurationException>(
        FederationOperation::SECRET,
        "enable_external_access is false and this session has no aws or s3 secret, so no network "
        "request can be signed. Open the database with enable_external_access on and create a secret.");
  }
  throw FederationError<InvalidConfigurationException>(FederationOperation::SECRET, NO_CREDENTIALS);
}

string SignerOf(ClientContext& context, const FederationAwsCredentials& credentials) {
  auto signer = credentials.source + " in " + credentials.secret_storage + " storage";
  if (EndsWithItsOwner(credentials.secret_storage)) {
    signer += " of connection " + std::to_string(context.GetConnectionId());
  }
  return signer;
}

struct SignerSwap {
  string pinned;
  string signer;
};

SignerSwap SignerSwapToReport(ClientContext& context, FederationCredentialBinding& binding,
                              const FederationAwsCredentials& credentials) {
  lock_guard<mutex> guard(binding.lock);
  SignerSwap swap;
  if (binding.pinned_key_id.empty()) {
    binding.pinned_key_id = credentials.access_key_id;
    binding.pinned_signer = SignerOf(context, credentials);
    return swap;
  }
  if (credentials.access_key_id == binding.pinned_key_id) {
    return swap;
  }
  auto signer = SignerOf(context, credentials);
  if (signer == binding.pinned_signer) {
    binding.pinned_key_id = credentials.access_key_id;
    return swap;
  }
  auto& reported = binding.reported_signers;
  if (std::find(reported.begin(), reported.end(), signer) != reported.end()) {
    return swap;
  }
  swap.pinned = binding.pinned_signer;
  swap.signer = std::move(signer);
  return swap;
}

void RecordReportedSigner(FederationCredentialBinding& binding, const string& signer) {
  lock_guard<mutex> guard(binding.lock);
  auto& reported = binding.reported_signers;
  if (reported.size() == FederationCredentialBinding::MAX_REPORTED_SIGNERS) {
    reported.erase(reported.begin());
  }
  reported.push_back(signer);
}

bool NamesAnyOf(const string& body, std::initializer_list<const char*> names) {
  for (auto* name : names) {
    if (body.find(name) != string::npos) {
      return true;
    }
  }
  return false;
}

bool NamesStaleToken(const string& body) {
  return NamesAnyOf(body, {"ExpiredToken", "InvalidToken", "TokenRefreshRequired", "UnrecognizedClientException",
                           "InvalidAccessKeyId", "InvalidClientTokenId"});
}

bool NamesClockSkew(const string& body) {
  return NamesAnyOf(body, {"RequestTimeTooSkewed", "RequestExpired"}) ||
         (body.find("InvalidSignatureException") != string::npos &&
          NamesAnyOf(body, {"Signature expired", "Signature not yet current"}));
}

bool FollowServiceClock(ClientContext& context, const string& date) {
  timestamp_t server_time;
  if (!FederationParseHttpDate(date, server_time)) {
    return false;
  }
  const auto offset =
      Timestamp::GetEpochSeconds(server_time) - Timestamp::GetEpochSeconds(Timestamp::GetCurrentTimestamp());
  if (std::llabs(offset - FederationSigningClockOffsetSeconds()) > CLOCK_JITTER_SECONDS) {
    FederationSetSigningClockOffset(offset);
    FEDERATION_LOG(context,
                   FederationMessage(FederationOperation::REQUEST,
                                     "signing clock moved %lld s to follow the service's Date header"),
                   static_cast<long long>(offset));
  }
  return true;
}

bool RefreshInfoUsable(const Value& refresh_info) {
  return !refresh_info.IsNull() && refresh_info.type().id() == LogicalTypeId::STRUCT;
}

CreateSecretInput RefreshInput(const SecretEntry& entry, const Value& refresh_info) {
  const auto& secret = entry.secret->Cast<KeyValueSecret>();
  CreateSecretInput input;
  input.on_conflict = OnCreateConflict::REPLACE_ON_CONFLICT;
  input.persist_type = entry.persist_type;
  input.type = secret.GetType();
  input.name = secret.GetName();
  input.provider = secret.GetProvider();
  if (entry.persist_type != SecretPersistType::TRANSACTION) {
    input.storage_type = Identifier(entry.storage_mode);
  }
  input.scope = secret.GetScope();
  const auto& children = StructValue::GetChildren(refresh_info);
  for (idx_t i = 0; i < children.size(); i++) {
    input.options[StructType::GetChildName(refresh_info.type(), i).GetIdentifierName()] = children[i];
  }
  return input;
}

bool MaterialChanged(const FederationAwsCredentials& used, const KeyValueSecret& refreshed) {
  const pair<const char*, const string*> material[] = {
      {"key_id", &used.access_key_id}, {"secret", &used.secret_access_key}, {"session_token", &used.session_token}};
  for (auto& entry : material) {
    Value value;
    const auto now =
        refreshed.TryGetValue(Identifier(entry.first), value) && !value.IsNull() ? value.ToString() : string();
    if (now != *entry.second) {
      return true;
    }
  }
  return false;
}

bool ReplaceSecret(ClientContext& context, const SecretEntry& entry, const FederationAwsCredentials& used) {
  auto& manager = SecretManager::Get(context);
  Value refresh_info;
  const auto& current = entry.secret->Cast<KeyValueSecret>();
  if (!current.TryGetValue(Identifier("refresh_info"), refresh_info) || !RefreshInfoUsable(refresh_info)) {
    return false;
  }
  auto refreshed = manager.CreateSecret(context, RefreshInput(entry, refresh_info));
  if (refreshed && refreshed->secret && HasKeyMaterial(*refreshed->secret)) {
    return MaterialChanged(used, refreshed->secret->Cast<KeyValueSecret>());
  }
  const string storage = entry.persist_type == SecretPersistType::TRANSACTION ? string() : entry.storage_mode;
  manager.RegisterSecret(CatalogTransaction::GetSystemCatalogTransaction(context), entry.secret->Clone(),
                         OnCreateConflict::REPLACE_ON_CONFLICT, entry.persist_type, storage);
  FEDERATION_LOG(
      context,
      FederationMessage(FederationOperation::SECRET, "'%s' found no credentials when refreshed and was left unchanged"),
      used.secret_name);
  return false;
}

unique_ptr<SecretEntry> UsedSecret(ClientContext& context, const FederationAwsCredentials& used) {
  auto& manager = SecretManager::Get(context);
  auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
  const auto name = StringUtil::Lower(used.secret_name);
  return used.secret_storage.empty() ? manager.GetSecretByName(transaction, name)
                                     : manager.GetSecretByName(transaction, name, used.secret_storage);
}

bool RefreshSecret(ClientContext& context, const FederationAwsCredentials& used) {
  static std::mutex refresh_lock;
  std::lock_guard<std::mutex> guard(refresh_lock);
  try {
    auto entry = UsedSecret(context, used);
    if (!entry || !entry->secret) {
      return false;
    }
    if (HasKeyMaterial(*entry->secret) && MaterialChanged(used, entry->secret->Cast<KeyValueSecret>())) {
      return true;
    }
    if (!ReplaceSecret(context, *entry, used)) {
      return false;
    }
    FEDERATION_LOG(
        context,
        FederationMessage(FederationOperation::SECRET, "'%s' was refreshed after the service rejected its credentials"),
        used.secret_name);
    return true;
  } catch (std::exception& ex) {
    FederationRethrowFatal(ex);
    FEDERATION_LOG(context, FederationMessage(FederationOperation::SECRET, "'%s' could not be refreshed: %s"),
                   used.secret_name, FederationLogFailure(ex));
    return false;
  }
}

}

bool FederationRecoverSignedRequest(ClientContext& context, const FederationAwsCredentials& used,
                                    const FederationHttpResult& answer) {
  if (!answer.HasAnswer() || answer.status < 400 || answer.status >= 500) {
    return false;
  }
  if (NamesClockSkew(answer.body)) {
    return FollowServiceClock(context, answer.date);
  }
  if (!NamesStaleToken(answer.body)) {
    return false;
  }
  return RefreshSecret(context, used);
}

FederationSignedAnswer FederationSendSigned(
    ClientContext& context, FederationCredentialProvider& provider,
    const std::function<FederationHttpResult(const FederationAwsCredentials& credentials)>& send, bool cleanup) {
  FederationSignedAnswer sent;
  sent.credentials = provider.Get(context);
  sent.answer = send(sent.credentials);
  if (FederationRecoverSignedRequest(context, sent.credentials, sent.answer)) {
    if (!cleanup) {
      FederationThrowIfInterrupted(&context);
    }
    sent.credentials = provider.Get(context);
    sent.answer = send(sent.credentials);
    FederationRequestMetrics::RecordRetry(context);
  }
  return sent;
}

FederationAwsCredentials FederationResolveAwsCredentials(ClientContext& context, const string& region_override,
                                                         const string& secret_name) {
  if (secret_name.empty()) {
    FederationCredentialProvider provider(region_override, string());
    return provider.Get(context);
  }
  auto& manager = SecretManager::Get(context);
  auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
  return CredentialsFrom(*NamedSecret(manager, transaction, secret_name), secret_name, region_override);
}

FederationCredentialProvider::FederationCredentialProvider() : FederationCredentialProvider(string(), string()) {}

FederationCredentialProvider::FederationCredentialProvider(string region, string secret_name)
    : region_(std::move(region)),
      secret_name_(std::move(secret_name)),
      binding_(make_shared_ptr<FederationCredentialBinding>()) {}

FederationAwsCredentials FederationCredentialProvider::Get(ClientContext& context) {
  if (!secret_name_.empty()) {
    return FederationResolveAwsCredentials(context, region_, secret_name_);
  }
  auto credentials = Resolve(context);
  const auto swap = SignerSwapToReport(context, *binding_, credentials);
  if (swap.signer.empty()) {
    return credentials;
  }
  auto logger = FederationLoggerFor(context);
  if (logger && logger->ShouldLog(FederationLogTypeName(), LogLevel::LOG_WARNING)) {
    logger->WriteLog(FederationLogTypeName(), LogLevel::LOG_WARNING,
                     FederationMessage(FederationOperation::SECRET,
                                       StringUtil::Format("this catalog first signed with %s, and %s now signs with a "
                                                          "different access key id. Name the signer in the Secret "
                                                          "option of ATTACH OR REPLACE if that is not deliberate.",
                                                          swap.pinned, swap.signer)));
    RecordReportedSigner(*binding_, swap.signer);
  }
  return credentials;
}

FederationAwsCredentials FederationCredentialProvider::Resolve(ClientContext& context) {
  auto& secret_manager = SecretManager::Get(context);
  auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
  const auto visible = BestSigners(secret_manager, transaction, false);
  {
    lock_guard<mutex> guard(binding_->lock);
    if (!visible.secrets.empty() && EndsWithItsOwner(visible.secrets[0].storage_mode)) {
      auto credentials = Choose(visible, region_);
      if (binding_->name.empty()) {
        const auto session = BestSigners(secret_manager, transaction, true);
        if (!session.incomplete && session.secrets.size() == 1) {
          BindCredentialSecret(context, binding_, session.secrets[0].secret->GetName().GetIdentifierName(),
                               session.secrets[0].storage_mode);
        }
      }
      FEDERATION_LOG(context,
                     FederationMessage(FederationOperation::SECRET,
                                       "signing with this connection's own secret '%s' in %s storage"),
                     credentials.secret_name, credentials.secret_storage);
      return credentials;
    }
    if (!binding_->name.empty()) {
      RequireCommittedBinding(context, *binding_);
      return BoundCredentials(secret_manager, transaction, binding_->name, binding_->storage, region_);
    }
    if (!visible.secrets.empty() || visible.incomplete) {
      auto credentials = Choose(visible, region_);
      BindCredentialSecret(context, binding_, credentials.secret_name, credentials.secret_storage);
      return credentials;
    }
  }
  RefuseNoCredentials(context);
}

}
