// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "engine/metadata_cache.hpp"

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/transaction/meta_transaction.hpp"
#include "engine/transaction.hpp"
#include "settings/settings.hpp"

namespace duckdb {

const string& FederationMetadataCacheState::StateKey() {
  static const string key = "athena_metadata_cache_state";
  return key;
}

void FederationValidateMetadataCacheScope(ClientContext&, SetScope, Value& parameter) {
  const auto value = parameter.IsNull() ? string() : parameter.ToString();
  if (!StringUtil::CIEquals(value, "transaction") && !StringUtil::CIEquals(value, "connection")) {
    throw InvalidInputException("%s must be 'transaction' or 'connection', not '%s'",
                                FederationSettingName::METADATA_CACHE_SCOPE, value);
  }
}

static bool ConnectionScoped(ClientContext& context) {
  return StringUtil::CIEquals(
      FederationStringSetting(&context, FederationSettingName::METADATA_CACHE_SCOPE, "transaction"), "connection");
}

shared_ptr<FederationMetadataCache> FederationMetadataCache::ForNewTransaction(ClientContext& context,
                                                                               Catalog& catalog) {
  if (!ConnectionScoped(context)) {
    return make_shared_ptr<FederationMetadataCache>();
  }
  auto state =
      context.registered_state->GetOrCreate<FederationMetadataCacheState>(FederationMetadataCacheState::StateKey());
  return state->GetCache(catalog.GetName().GetIdentifierName(), catalog.GetAttached().oid);
}

static FederationTransaction* TransactionOf(ClientContext& context, Catalog& catalog) {
  if (!context.transaction.HasActiveTransaction()) {
    return nullptr;
  }
  auto& meta = MetaTransaction::Get(context);
  auto transaction = meta.TryGetTransaction(catalog.GetAttached());
  return transaction ? dynamic_cast<FederationTransaction*>(transaction.get()) : nullptr;
}

shared_ptr<FederationMetadataCache> FederationMetadataCache::Of(ClientContext& context, Catalog& catalog) {
  auto federation = TransactionOf(context, catalog);
  return federation ? federation->MetadataCache() : nullptr;
}

void FederationMetadataCache::Invalidate(ClientContext& context, Catalog& catalog) {
  if (auto state =
          context.registered_state->Get<FederationMetadataCacheState>(FederationMetadataCacheState::StateKey())) {
    state->Clear(catalog.GetName().GetIdentifierName());
  }
  if (auto federation = TransactionOf(context, catalog)) {
    if (auto current = federation->MetadataCache()) {
      current->Clear();
    }
    federation->ForgetTableLookups();
  }
}

}  // namespace duckdb
