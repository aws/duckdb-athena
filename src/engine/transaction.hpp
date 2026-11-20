// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/transaction/transaction.hpp"
#include "duckdb/transaction/transaction_manager.hpp"
#include "engine/catalog.hpp"

namespace duckdb {

class FederationTransaction : public Transaction {
 public:
  FederationTransaction(TransactionManager& manager, ClientContext& context) : Transaction(manager, context) {}

  const string& RemoteId() const { return remote_id_; }

  bool RemoteOpen() const { return !remote_id_.empty(); }

  void SetRemoteId(string id) { remote_id_ = std::move(id); }

  void ClearRemoteId() { remote_id_.clear(); }

  bool FirstRelistFor(const string& schema_name) {
    const auto query = active_query.load();
    return (query == MAXIMUM_QUERY_ID || listing_read_query_ != query) && relisted_schemas_.insert(schema_name).second;
  }

  bool Reloaded(const string& schema_name) const { return reloaded_schemas_.count(schema_name) != 0; }

  void MarkReloaded(const string& schema_name) { reloaded_schemas_.insert(schema_name); }

  shared_ptr<const FederationCatalog::DiscoveredState> ListingForQuery(idx_t generation) const {
    return listing_read_query_ == active_query.load() && listing_generation_ == generation ? listing_ : nullptr;
  }

  void MarkListingRead(shared_ptr<const FederationCatalog::DiscoveredState> listing = nullptr, idx_t generation = 0) {
    listing_read_query_ = active_query.load();
    listing_ = std::move(listing);
    listing_generation_ = generation;
  }

 private:
  string remote_id_;
  case_insensitive_set_t relisted_schemas_;
  case_insensitive_set_t reloaded_schemas_;
  transaction_t listing_read_query_ = MAXIMUM_QUERY_ID;
  shared_ptr<const FederationCatalog::DiscoveredState> listing_;
  idx_t listing_generation_ = 0;
};

class FederationTransactionManager : public TransactionManager {
 public:
  explicit FederationTransactionManager(AttachedDatabase& db) : TransactionManager(db) {}

  Transaction& StartTransaction(ClientContext& context) override;
  ErrorData CommitTransaction(ClientContext& context, Transaction& transaction) override;
  void RollbackTransaction(Transaction& transaction) override;
  void Checkpoint(ClientContext&, bool) override {}

 private:
  FederationExecuteOutcome FinishRemote(FederationTransaction& transaction, const char* sql);
  void RemoveTransaction(Transaction& transaction);

  mutex lock_;
  vector<unique_ptr<FederationTransaction>> active_transactions_;
};

}  // namespace duckdb
