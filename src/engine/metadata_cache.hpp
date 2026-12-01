// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <atomic>
#include <functional>
#include <mutex>

#include "duckdb.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/main/client_context_state.hpp"

namespace duckdb {

class Catalog;
enum class SetScope : uint8_t;

void FederationValidateMetadataCacheScope(ClientContext& context, SetScope scope, Value& parameter);

struct FederationCachedValue {
  virtual ~FederationCachedValue() = default;
};

class FederationMetadataCache {
 public:
  static shared_ptr<FederationMetadataCache> Of(ClientContext& context, Catalog& catalog);
  static void Invalidate(ClientContext& context, Catalog& catalog);
  static shared_ptr<FederationMetadataCache> ForNewTransaction(ClientContext& context, Catalog& catalog);

  shared_ptr<const FederationCachedValue> Get(const string& key,
                                              const std::function<shared_ptr<const FederationCachedValue>()>& load) {
    shared_ptr<Entry> entry;
    {
      std::lock_guard<std::mutex> guard(lock_);
      auto& slot = entries_[StringUtil::Lower(key)];
      if (!slot) {
        slot = make_shared_ptr<Entry>();
      }
      entry = slot;
    }
    std::lock_guard<std::mutex> guard(entry->load_lock);
    if (!entry->loaded) {
      entry->value = load();
      entry->loaded = true;
    }
    return entry->value;
  }

  bool HasListed(const string& key) {
    std::lock_guard<std::mutex> guard(lock_);
    return listed_.count(StringUtil::Lower(key)) > 0;
  }

  void MarkListed(const string& key) {
    std::lock_guard<std::mutex> guard(lock_);
    listed_.insert(StringUtil::Lower(key));
  }

  void UnmarkListed(const string& key) {
    std::lock_guard<std::mutex> guard(lock_);
    listed_.erase(StringUtil::Lower(key));
  }

  void Clear() {
    std::lock_guard<std::mutex> guard(lock_);
    entries_.clear();
    listed_.clear();
  }

  idx_t Id() const { return id_; }

 private:
  struct Entry {
    std::mutex load_lock;
    bool loaded = false;
    shared_ptr<const FederationCachedValue> value;
  };

  static idx_t NextId() {
    static std::atomic<idx_t> next{1};
    return next.fetch_add(1);
  }

  std::mutex lock_;
  unordered_map<string, shared_ptr<Entry>> entries_;
  unordered_set<string> listed_;
  const idx_t id_ = NextId();
};

class FederationMetadataCacheState : public ClientContextState {
 public:
  static const string& StateKey();

  shared_ptr<FederationMetadataCache> GetCache(const string& catalog_name, idx_t attach_oid) {
    std::lock_guard<std::mutex> guard(lock_);
    auto& entry = caches_[catalog_name];
    if (!entry.cache || entry.attach_oid != attach_oid) {
      entry = {attach_oid, make_shared_ptr<FederationMetadataCache>()};
    }
    return entry.cache;
  }

  void Clear(const string& catalog_name) {
    std::lock_guard<std::mutex> guard(lock_);
    auto entry = caches_.find(catalog_name);
    if (entry != caches_.end()) {
      entry->second.cache->Clear();
    }
  }

  void TransactionRollback(MetaTransaction&, ClientContext&) override {
    std::lock_guard<std::mutex> guard(lock_);
    for (auto& entry : caches_) {
      entry.second.cache->Clear();
    }
  }

 private:
  struct CatalogCache {
    idx_t attach_oid = 0;
    shared_ptr<FederationMetadataCache> cache;
  };
  std::mutex lock_;
  unordered_map<string, CatalogCache> caches_;
};

}  // namespace duckdb
