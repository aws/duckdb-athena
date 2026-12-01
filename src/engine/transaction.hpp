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
#include "engine/metadata_cache.hpp"

namespace duckdb {

class FederationTransaction : public Transaction {
 public:
  FederationTransaction(TransactionManager& manager, ClientContext& context) : Transaction(manager, context) {}

  const string& RemoteId() const { return remote_id_; }

  bool RemoteOpen() const { return !remote_id_.empty(); }

  void SetRemoteId(string id) { remote_id_ = std::move(id); }

  void ClearRemoteId() { remote_id_.clear(); }

  const shared_ptr<FederationMetadataCache>& MetadataCache() const { return metadata_cache_; }
  void SetMetadataCache(shared_ptr<FederationMetadataCache> cache) { metadata_cache_ = std::move(cache); }

  bool FirstRelistFor(const string& schema_name) {
    const auto query = active_query.load();
    return (query == MAXIMUM_QUERY_ID || listing_read_query_ != query) && relisted_schemas_.insert(schema_name).second;
  }

  void RecordTableMiss(const string& schema_name, const string& table_name) {
    auto& lookup = table_lookups_[schema_name][table_name];
    if (!lookup.fetched) {
      lookup.query = active_query.load();
    }
  }

  bool TableMissedInQuery(const string& schema_name, const string& table_name) const {
    const auto lookup = FindTableLookup(schema_name, table_name);
    return lookup && !lookup->fetched && lookup->query == active_query.load();
  }

  bool TableFetched(const string& schema_name, const string& table_name) const {
    const auto lookup = FindTableLookup(schema_name, table_name);
    return lookup && lookup->fetched;
  }

  void ForgetTableLookups() { table_lookups_.clear(); }

  void MarkTableFetched(const string& schema_name, const string& table_name) {
    auto& lookup = table_lookups_[schema_name][table_name];
    lookup.query = active_query.load();
    lookup.fetched = true;
  }

  shared_ptr<const FederationCatalog::DiscoveredState> ListingForQuery(idx_t generation) const {
    return listing_read_query_ == active_query.load() && listing_generation_ == generation ? listing_ : nullptr;
  }

  void MarkListingRead(shared_ptr<const FederationCatalog::DiscoveredState> listing = nullptr, idx_t generation = 0) {
    listing_read_query_ = active_query.load();
    listing_ = std::move(listing);
    listing_generation_ = generation;
  }

 private:
  struct TableLookup {
    transaction_t query = MAXIMUM_QUERY_ID;
    bool fetched = false;
  };

  optional_ptr<const TableLookup> FindTableLookup(const string& schema_name, const string& table_name) const {
    const auto schema = table_lookups_.find(schema_name);
    if (schema == table_lookups_.end()) {
      return nullptr;
    }
    const auto lookup = schema->second.find(table_name);
    return lookup == schema->second.end() ? nullptr : &lookup->second;
  }

  string remote_id_;
  case_insensitive_set_t relisted_schemas_;
  case_insensitive_map_t<case_insensitive_map_t<TableLookup>> table_lookups_;
  transaction_t listing_read_query_ = MAXIMUM_QUERY_ID;
  shared_ptr<const FederationCatalog::DiscoveredState> listing_;
  idx_t listing_generation_ = 0;
  shared_ptr<FederationMetadataCache> metadata_cache_;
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
