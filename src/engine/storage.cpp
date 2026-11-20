// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "engine/storage.hpp"

#include "diagnostics/failure.hpp"
#include "diagnostics/log.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception/transaction_exception.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/parsed_data/attach_info.hpp"
#include "duckdb/storage/storage_extension.hpp"
#include "duckdb/transaction/transaction.hpp"
#include "duckdb/transaction/transaction_manager.hpp"
#include "engine/catalog.hpp"
#include "engine/register.hpp"
#include "engine/scan.hpp"
#include "engine/transaction.hpp"
#include "engine/write.hpp"
#include "source/remote_source.hpp"
#include "transport/arrow_ipc/arrow_result.hpp"
#include "transport/arrow_ipc/arrow_type_recovery.hpp"
#include "transport/arrow_ipc/schema_cache_key.hpp"
#include "transport/arrow_ipc/stream_result.hpp"
#include "transport/service_error.hpp"

namespace duckdb {

Transaction& FederationTransactionManager::StartTransaction(ClientContext& context) {
  auto txn = make_uniq<FederationTransaction>(*this, context);
  auto& ref = *txn;
  lock_guard<mutex> guard(lock_);
  active_transactions_.push_back(std::move(txn));
  return ref;
}

FederationExecuteOutcome FederationTransactionManager::FinishRemote(FederationTransaction& transaction,
                                                                    const char* sql) {
  const auto id = transaction.RemoteId();
  transaction.ClearRemoteId();
  auto& catalog = db.GetCatalog().Cast<FederationCatalog>();
  auto held_context = transaction.context.lock();
  auto outcome = catalog.Source().ExecuteStatement(held_context ? held_context.get() : nullptr, sql, id);
  if (held_context) {
    if (auto results =
            held_context->registered_state->Get<FederationArrowResults>(FederationArrowResults::StateKey())) {
      results->ClearSchemaCacheForEndpoint(catalog.GetEndpoint());
    }
  }
  FederationBumpSchemaCacheGeneration(catalog.GetEndpoint());
  return outcome;
}

ErrorData FederationTransactionManager::CommitTransaction(ClientContext&, Transaction& txn) {
  auto& transaction = txn.Cast<FederationTransaction>();
  ErrorData error;
  if (transaction.RemoteOpen()) {
    auto outcome = FinishRemote(transaction, FEDERATION_COMMIT_SQL);
    if (outcome.Failed()) {
      error = ErrorData(FederationError<TransactionException>(
          FederationOperation::WRITE, "commit on catalog \"%s\" failed and the transaction was not committed: %s",
          db.GetName().GetIdentifierName(), outcome.error));
    }
  }
  RemoveTransaction(txn);
  return error;
}

void FederationTransactionManager::RollbackTransaction(Transaction& txn) {
  auto& transaction = txn.Cast<FederationTransaction>();
  if (transaction.RemoteOpen()) {
    try {
      FederationExecuteOutcome outcome;
      try {
        outcome = FinishRemote(transaction, FEDERATION_ROLLBACK_SQL);
      } catch (std::exception& ex) {
        outcome.error = FederationNestedMessage(ex);
      }
      if (outcome.Failed()) {
        auto held_context = transaction.context.lock();
        FEDERATION_LOG(
            held_context.get(),
            FederationMessage(FederationOperation::WRITE, "rollback at the source of catalog \"%s\" failed: %s"),
            db.GetName().GetIdentifierName(), outcome.error);
      }
    } catch (...) {
    }
  }
  RemoveTransaction(txn);
}

void FederationTransactionManager::RemoveTransaction(Transaction& txn) {
  db.GetCatalog().Cast<FederationCatalog>().ReleaseState(txn);
  lock_guard<mutex> guard(lock_);
  for (auto it = active_transactions_.begin(); it != active_transactions_.end(); ++it) {
    if (it->get() == &txn) {
      active_transactions_.erase(it);
      break;
    }
  }
}

static unique_ptr<Catalog> FederationAttach(optional_ptr<StorageExtensionInfo> storage_info, ClientContext& context,
                                            AttachedDatabase& db, const string& name, AttachInfo& info,
                                            AttachOptions& options) {
  if (!FederationCatalog::SUPPORTS_WRITES) {
    db.SetReadOnlyDatabase();
  }
  if (auto results = context.registered_state->Get<FederationArrowResults>(FederationArrowResults::StateKey())) {
    results->ClearSchemaCache();
  }
  auto catalog = make_uniq<FederationCatalog>(db, info.path, &context, &options.options);
  return unique_ptr_cast<FederationCatalog, Catalog>(std::move(catalog));
}

static unique_ptr<TransactionManager> FederationCreateTransactionManager(
    optional_ptr<StorageExtensionInfo> storage_info, AttachedDatabase& db, Catalog&) {
  return make_uniq<FederationTransactionManager>(db);
}

FederationStorageExtension::FederationStorageExtension() {
  attach = FederationAttach;
  create_transaction_manager = FederationCreateTransactionManager;
}

}
