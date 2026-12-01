// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <atomic>
#include <functional>
#include <mutex>

#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/constraints/unique_constraint.hpp"
#include "duckdb/parser/parsed_data/create_type_info.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/transaction/transaction.hpp"
#include "engine/catalog.hpp"
#include "engine/scan.hpp"
#include "engine/transaction.hpp"
#include "engine/write.hpp"
#include "fixture.hpp"
#include "source/remote_source.hpp"
#include "transport/arrow_ipc/arrow_result.hpp"
#include "transport/arrow_ipc/arrow_type_recovery.hpp"
#include "transport/arrow_ipc/fragment_stream.hpp"
#include "transport/arrow_ipc/ipc_pipeline.hpp"
#include "transport/arrow_ipc/stream_result.hpp"
#include "unit.hpp"

namespace fedtest {

struct SentFragment {
  duckdb::string sql;
  duckdb::string transaction_id;
  duckdb::optional_idx estimated_rows;
  duckdb::vector<duckdb::string> declared;
};

struct SentStatement {
  duckdb::string sql;
  duckdb::string transaction_id;
  bool had_context = false;
};

struct ShippedStatement {
  duckdb::string sql;
  bool is_ddl = false;
};

class TestWorld;

TestWorld *&CurrentWorld();
std::atomic<bool> &CatchAllEnabled();

class TestWorld {
 public:
  using DiscoverFn = std::function<void(duckdb::FederationCatalog &, duckdb::FederationCatalog::DiscoveredState &,
                                        duckdb::optional_ptr<duckdb::ClientContext>)>;

  TestWorld();
  ~TestWorld();

  void Install(FedTestDB &t);

  void Remote(const duckdb::string &sql);
  duckdb::string RemoteIpc(const duckdb::string &sql);
  duckdb::string RemoteRows(const duckdb::string &sql);

  DiscoverFn discover;
  duckdb::string kind = "fedtest";
  duckdb::string catalog_type = "fedtest_type";
  duckdb::string default_schema;
  duckdb::string plain_schema_catalog;
  bool recovers_declared_types = true;
  bool declared_schema = false;
  bool use_base_execute = false;
  bool use_base_ship = false;
  duckdb::string execute_error;
  bool execute_throws = false;
  duckdb::string fragment_error;
  std::function<duckdb::string(const duckdb::QueryNode &)> fragment_refusal;
  std::function<duckdb::string(const duckdb::ParsedExpression &)> expression_refusal;
  duckdb::string discover_error;
  std::function<duckdb::string(const duckdb::string &sql)> stream_override;

  mutable std::mutex lock;
  duckdb::vector<SentFragment> fragments;
  duckdb::vector<SentStatement> statements;
  duckdb::vector<ShippedStatement> shipped;
  duckdb::vector<duckdb::string> stream_sql;
  duckdb::vector<duckdb::string> stream_txn;
  int discover_calls = 0;
  int factory_calls = 0;
  duckdb::string last_factory;
  duckdb::vector<duckdb::string> factory_option_keys;
  bool factory_saw_context = false;

  duckdb::vector<SentFragment> Fragments() const;
  duckdb::vector<SentStatement> Statements() const;
  duckdb::vector<ShippedStatement> Shipped() const;
  duckdb::vector<duckdb::string> StreamSql() const;
  duckdb::string LastFragmentSql() const;

  duckdb::unique_ptr<duckdb::DuckDB> remote_db;
  duckdb::unique_ptr<duckdb::Connection> remote_con;
  std::mutex remote_lock;
};

struct TableSpec {
  duckdb::string ns;
  duckdb::string name;
  duckdb::string columns;
  duckdb::optional_idx row_count;
  duckdb::vector<duckdb::string> primary_key;
  int unique_index = -1;
  int not_null_index = -1;
  bool bound = false;
  bool iceberg = false;
};

void AddTable(duckdb::FederationCatalog &catalog, duckdb::FederationCatalog::DiscoveredState &state,
              const TableSpec &spec);
void AddView(duckdb::FederationCatalog &catalog, duckdb::FederationCatalog::DiscoveredState &state,
             const duckdb::string &ns, const duckdb::string &name, const duckdb::string &columns,
             const duckdb::string &definition, bool declare = true);
void AddType(duckdb::FederationCatalog &catalog, duckdb::FederationCatalog::DiscoveredState &state,
             const duckdb::string &ns, const duckdb::string &name, const duckdb::LogicalType &type);

template <class Printable>
std::function<duckdb::string(const Printable &)> RefusesWhenPrinted(duckdb::string needle, duckdb::string construct) {
  return [needle, construct](const Printable &printable) {
    return Contains(printable.ToString(), needle) ? construct : duckdb::string();
  };
}

void AttachTest(FedTestDB &t, const duckdb::string &name = "c", const duckdb::string &path = "src",
                const duckdb::string &extra = "");

duckdb::FederationCatalog &GetFedCatalog(duckdb::ClientContext &context, const duckdb::string &name);

void StandardWorld(TestWorld &world);

void ExtendDiscover(
    TestWorld &world,
    std::function<void(duckdb::FederationCatalog &, duckdb::FederationCatalog::DiscoveredState &)> extra);

duckdb::idx_t RowCount(FedTestDB &t, const duckdb::string &sql);

}
