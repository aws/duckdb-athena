// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <atomic>
#include <chrono>
#include <memory>
#include <thread>

#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/view_catalog_entry.hpp"
#include "duckdb/catalog/entry_lookup_info.hpp"
#include "duckdb/function/copy_function.hpp"
#include "duckdb/function/pragma_function.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/prepared_statement_data.hpp"
#include "duckdb/parser/parsed_data/create_collation_info.hpp"
#include "duckdb/parser/parsed_data/create_copy_function_info.hpp"
#include "duckdb/parser/parsed_data/create_index_info.hpp"
#include "duckdb/parser/parsed_data/create_macro_info.hpp"
#include "duckdb/parser/parsed_data/create_pragma_function_info.hpp"
#include "duckdb/parser/parsed_data/create_schema_info.hpp"
#include "duckdb/parser/parsed_data/create_sequence_info.hpp"
#include "duckdb/parser/parsed_data/create_table_function_info.hpp"
#include "duckdb/parser/parsed_data/drop_info.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/planner/parsed_data/bound_create_table_info.hpp"
#include "engine/transaction.hpp"
#include "test_source.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

void RegisterIntegerTable(FederationSchema &target, const string &ns, const string &name,
                          optional_idx row_count = optional_idx()) {
  FederationTableInfo info;
  info.name = name;
  info.declared_namespace = ns;
  info.row_count = row_count;
  auto columns = FederationBuiltinParser().ParseColumnList("i INTEGER");
  for (auto &column : columns.Logical()) {
    info.columns.push_back(FederationColumnInfo{column.Name().GetIdentifierName(), column.Type()});
  }
  CreateTableInfo create;
  create.columns = columns.Copy();
  (void)target.RegisterTable(name, create, info);
}

struct Standard {
  FedTestDB t;
  TestWorld world;
  Standard() {
    world.Install(t);
    StandardWorld(world);
    AttachTest(t);
  }
};

template <class T>
struct BorrowerStorageAllocator {
  using value_type = T;
  std::shared_ptr<std::atomic<idx_t>> allocations;

  explicit BorrowerStorageAllocator(std::shared_ptr<std::atomic<idx_t>> allocations_p)
      : allocations(std::move(allocations_p)) {}

  template <class U>
  BorrowerStorageAllocator(const BorrowerStorageAllocator<U> &other) : allocations(other.allocations) {}

  template <class U>
  bool operator==(const BorrowerStorageAllocator<U> &other) const noexcept {
    return allocations == other.allocations;
  }

  template <class U>
  bool operator!=(const BorrowerStorageAllocator<U> &other) const noexcept {
    return allocations != other.allocations;
  }

  T *allocate(size_t count) {
    auto result = std::allocator<T>{}.allocate(count);
    allocations->fetch_add(1);
    return result;
  }

  void deallocate(T *ptr, size_t count) {
    std::allocator<T>{}.deallocate(ptr, count);
    allocations->fetch_sub(1);
  }
};

SchemaCatalogEntry &GetSchema(ClientContext &context, const string &catalog, const string &schema) {
  return Catalog::GetSchema(context, Identifier(catalog), Identifier(schema));
}

void RegisterLazyL(FederationSchema &target) { RegisterIntegerTable(target, "lazy", "l", optional_idx(2)); }

void InstallLazyWorld(FedTestDB &t, TestWorld &world, std::function<void(FederationSchema &)> arm) {
  world.Install(t);
  world.Remote("CREATE SCHEMA lazy; CREATE TABLE lazy.l (i INTEGER); INSERT INTO lazy.l VALUES (1), (2)");
  world.discover = [arm](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                         optional_ptr<ClientContext>) {
    arm(catalog.GetOrCreateSchema(state, "lazy"));
    catalog.GetOrCreateSchema(state, DEFAULT_SCHEMA);
  };
}

struct CountedLazyLoads {
  FedTestDB t;
  TestWorld world;
  std::shared_ptr<int> loads = std::make_shared<int>(0);

  CountedLazyLoads() {
    InstallLazyWorld(t, world, [loads = loads](FederationSchema &schema) {
      schema.SetLazyLoader([loads](ClientContext &, FederationSchema &target) {
        (*loads)++;
        RegisterLazyL(target);
      });
    });
    AttachTest(t);
  }
};

struct RefusedFirstLazyLoad {
  FedTestDB t;
  TestWorld world;
  std::shared_ptr<std::atomic<int>> loads = std::make_shared<std::atomic<int>>(0);
  std::shared_ptr<std::atomic<int>> matches = std::make_shared<std::atomic<int>>(0);
  std::shared_ptr<Gate> entered = std::make_shared<Gate>();
  std::shared_ptr<Gate> release = std::make_shared<Gate>();
  string first;
  std::thread loader;

  RefusedFirstLazyLoad() {
    InstallLazyWorld(t, world, [this](FederationSchema &schema) { Arm(schema); });
    AttachTest(t);
  }

  void Arm(FederationSchema &schema) {
    schema.SetLazyLoader(
        [loads = loads, entered = entered, release = release](ClientContext &, FederationSchema &target) {
          if ((*loads)++ > 0) {
            RegisterLazyL(target);
            return;
          }
          entered->Release();
          if (!release->WaitFor()) {
            throw std::runtime_error("the queued connection never arrived");
          }
          throw IOException("fedtest: the listing was refused");
        },
        [matches = matches](ClientContext &, const std::exception &) -> bool {
          (*matches)++;
          throw InvalidInputException("fedtest: the matcher could not resolve this connection's credentials");
        });
  }

  ~RefusedFirstLazyLoad() {
    release->Release();
    if (loader.joinable()) {
      loader.join();
    }
  }
};

struct LifetimeWorld {
  std::vector<std::weak_ptr<int>> &lifetimes;
  FedTestDB t;
  TestWorld world;
  CatalogTransaction transaction;
  optional_ptr<FederationCatalog> catalog;
  unique_ptr<Connection> borrower;
  unique_ptr<Connection> refresher;
  vector<optional_ptr<SchemaCatalogEntry>> schemas;
  vector<optional_ptr<CatalogEntry>> entries;

  explicit LifetimeWorld(std::vector<std::weak_ptr<int>> &lifetimes_p)
      : lifetimes(lifetimes_p), transaction(CatalogTransaction::GetSystemTransaction(t.Instance())) {
    world.Install(t);
    world.discover = [this](FederationCatalog &discovered, FederationCatalog::DiscoveredState &state,
                            optional_ptr<ClientContext>) {
      auto lifetime = std::make_shared<int>(lifetimes.size());
      lifetimes.push_back(lifetime);
      AddTable(discovered, state, TableSpec{"main", "t", "id INTEGER"});
      discovered.GetOrCreateSchema(state, "main").SetLazyLoader([lifetime](ClientContext &, FederationSchema &) {});
    };
    AttachTest(t);
    t.InTransaction([&](ClientContext &context) { catalog = &GetFedCatalog(context, "c"); });
    borrower = make_uniq<Connection>(t.db);
    refresher = make_uniq<Connection>(t.db);
  }

  void Rediscover() { catalog->Rediscover(*refresher->context); }

  SchemaCatalogEntry &Borrow(bool scan, ClientContext &context) {
    return scan ? catalog->GetSchemas(context).at(0).get() : catalog->GetSchema(transaction, Identifier("main"));
  }

  void BorrowGenerations(bool scan) {
    for (idx_t generation = 0; generation < 6; generation++) {
      auto &context = generation == 0 ? *borrower->context : *refresher->context;
      Check(!context.transaction.HasActiveTransaction(), "the borrowing connection has no active transaction");
      auto &schema = Borrow(scan, context);
      schemas.push_back(&schema);
      entries.push_back(schema.GetEntry(transaction, CatalogType::TABLE_ENTRY, Identifier("t")));
      Check(entries.back() != nullptr, "the borrowed schema exposes its table");
      Check(&Borrow(scan, context) == &schema, "repeated borrowing returns the same published schema");
      Rediscover();
      Rediscover();
      for (idx_t observed = 0; observed <= generation; observed++) {
        const bool windowed = observed + FederationCatalog::PINNED_GENERATIONS <= generation && (!scan || observed > 0);
        Check(lifetimes[observed * 2].expired() == windowed,
              "a reader without a transaction keeps only the newest PINNED_GENERATIONS it observed, per "
              "connection or with the catalog; another connection's borrowed generation stays");
      }
      Check(lifetimes[generation * 2 + 1].expired(), "an unborrowed intermediate generation is released");
      const idx_t retained = generation + 1 < FederationCatalog::PINNED_GENERATIONS
                                 ? generation + 1
                                 : FederationCatalog::PINNED_GENERATIONS;
      Check(catalog->RetiredStateCount() == (scan ? 0 : retained),
            "a scanning connection holds its own generations; a system transaction leaves at most "
            "PINNED_GENERATIONS with the catalog");
    }
  }

  void EndATransactionOnTheBorrower(bool rollback) {
    const auto transactional_generation = lifetimes.size() - 1;
    borrower->BeginTransaction();
    catalog->GetSchema(*borrower->context, Identifier("main"));
    Rediscover();
    Check(!lifetimes[transactional_generation].expired(), "an active transaction retains its observed generation");
    if (rollback) {
      borrower->Rollback();
    } else {
      borrower->Commit();
    }
    Check(lifetimes[transactional_generation].expired(), "transaction-owned entries release on commit and rollback");
  }

  void CheckBorrowedEntriesStillReadable(bool scan) {
    for (idx_t i = 0; i < schemas.size(); i++) {
      const bool windowed = i + FederationCatalog::PINNED_GENERATIONS < schemas.size() && (!scan || i > 0);
      Check(lifetimes[i * 2].expired() == windowed,
            "ending another transaction preserves the nontransactional borrowed entries still retained");
      if (lifetimes[i * 2].expired()) {
        continue;
      }
      CheckEq(schemas[i]->name.GetIdentifierName(), "main", "the borrowed schema remains readable");
      Check(entries[i] && schemas[i]->GetEntry(transaction, CatalogType::TABLE_ENTRY, Identifier("t")) == entries[i],
            "the original table entry remains owned by its schema");
      if (entries[i]) {
        CheckEq(entries[i]->name.GetIdentifierName(), "t", "the borrowed table remains readable");
      }
    }
  }
};

void CheckReleasedOnDestruction(const std::vector<std::weak_ptr<int>> &lifetimes) {
  for (const auto &lifetime : lifetimes) {
    Check(lifetime.expired(), "catalog destruction releases every retained generation");
  }
}

void DropTOnRediscovery(TestWorld &world, std::vector<std::weak_ptr<int>> &lifetimes) {
  auto standard = world.discover;
  world.discover = [&lifetimes, standard](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                                          optional_ptr<ClientContext> context) {
    auto lifetime = std::make_shared<int>(lifetimes.size());
    lifetimes.push_back(lifetime);
    if (lifetimes.size() == 1) {
      standard(catalog, state, context);
    } else {
      AddTable(catalog, state, TableSpec{"", "t2", "id INTEGER, name VARCHAR", optional_idx(3), {"id"}});
    }
    catalog.GetOrCreateSchema(state, "main").SetLazyLoader([lifetime](ClientContext &, FederationSchema &) {});
  };
}

struct HeldReRead {
  Standard s;
  Gate listing;
  Gate hold;
  std::atomic<int> listings{0};
  int discoveries = 0;
  unique_ptr<Connection> other;
  string first;
  string second;
  std::atomic<bool> queued{false};
  std::thread reader;
  std::thread waiter;

  HeldReRead() {
    DebugLogging(s.t);
    CheckEq(s.t.Scalar("SELECT count(*) FROM c.t"), "3", "a read after ATTACH");
    ExtendDiscover(s.world, [this](FederationCatalog &, FederationCatalog::DiscoveredState &) {
      if (listings.fetch_add(1) == 0) {
        listing.Release();
        hold.Wait();
      }
    });
    ClearAthenaCache(s.t);
    discoveries = s.world.discover_calls;
    other = make_uniq<Connection>(s.t.db);
    reader = std::thread([this] {
      first = Count(s.t.con);
      listing.Release();
    });
    listing.Wait();
  }

  ~HeldReRead() {
    listing.Release();
    hold.Release();
    for (auto *thread : {&reader, &waiter}) {
      if (thread->joinable()) {
        thread->join();
      }
    }
  }

  void StartWaiter() {
    waiter = std::thread([this] { second = Count(*other); });
  }

  static string Count(Connection &con) { return Answer(con, "SELECT count(*) FROM c.t"); }
};

void InstallOddTable(FedTestDB &t, TestWorld &world) {
  world.Install(t);
  world.Remote("CREATE TABLE odd (a INTEGER, b INTEGER)");
  world.discover = [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                      optional_ptr<ClientContext>) {
    AddTable(catalog, state, TableSpec{"", "odd", "a INTEGER, b nosuchtype_q"});
  };
}

}

FED_TEST(CatalogDatabaseRowReportsTypePathAndAccess) {
  Standard s;
  auto rows = s.t.Rows("SELECT type, path, readonly FROM duckdb_databases() WHERE database_name = 'c'");
  Check(rows.size() == 1, "one row for the attached catalog");
  if (!rows.empty()) {
    CheckEq(rows[0], "fedtest_type|fedtest://src|false", "type comes from the source, path is the endpoint");
  }
  CheckEq(s.t.Scalar("SELECT database_size FROM pragma_database_size() WHERE database_name = 'c'"), "0 bytes",
          "no local storage, so the size is empty");
  Check(s.world.factory_saw_context, "the factory is handed the attaching connection");
  CheckEq(s.world.last_factory, "fedtest", "the fedtest kind built the source");
}

FED_TEST(CatalogListsTablesInSourceOrderWithStatistics) {
  Standard s;
  auto rows = s.t.Rows(
      "SELECT schema_name, table_name, estimated_size, index_count FROM duckdb_tables() "
      "WHERE database_name = 'c'");
  Check(rows.size() == 2, "views and hidden backing entries are not tables");
  if (rows.size() == 2) {
    CheckEq(rows[0], "main|t|3|1", "declared row count and the PRIMARY KEY index");
    CheckEq(rows[1], "sales|orders|2|0", "the namespaced table, no constraints");
  }
  auto schemas = s.t.Rows("SELECT schema_name FROM duckdb_schemas() WHERE database_name = 'c'");
  Check(schemas.size() == 2 && schemas[0] == "main" && schemas[1] == "sales", "schemas in declared order");
  auto all = s.t.Rows("SELECT schema, name FROM (SHOW ALL TABLES) WHERE database = 'c'");
  Check(all.size() == 3, "SHOW ALL TABLES lists both tables and the view");
  Check(!AnyContains(all, "__fed_view_"), "the view's backing entry never appears in a listing");
}

FED_TEST(CatalogViewsAreListedAsViews) {
  Standard s;
  auto views = s.t.Rows("SELECT view_name, sql FROM duckdb_views() WHERE database_name = 'c'");
  Check(views.size() == 1, "one view");
  if (!views.empty()) {
    CheckEq(views[0], "v|CREATE VIEW v AS SELECT id FROM t;", "ToSQL prints the definition the source disclosed");
  }
  auto types = s.t.Rows(
      "SELECT table_name, table_type FROM information_schema.tables WHERE table_catalog = 'c' "
      "ORDER BY table_name");
  Check(types.size() == 3, "three relations in information_schema");
  Check(AnyContains(types, "v|VIEW") && AnyContains(types, "t|BASE TABLE"), "table_type tells views apart");
  auto columns = s.t.Rows(
      "SELECT table_name, column_name, data_type FROM duckdb_columns() "
      "WHERE database_name = 'c' AND table_name = 'v'");
  Check(columns.size() == 1 && columns[0] == "v|id|INTEGER", "a view's declared column, resolved");
}

FED_TEST(CatalogViewWithoutDefinitionPrintsNothing) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  world.Remote("CREATE TABLE base (x DECIMAL(10,2))");
  world.Remote("CREATE VIEW hidden AS SELECT x FROM base");
  world.discover = [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                      optional_ptr<ClientContext>) {
    AddView(catalog, state, "", "hidden", "x DECIMAL(10,2), y nosuchtype_xyz", "");
  };
  AttachTest(t);
  CheckEq(t.Scalar("SELECT coalesce(sql, '<null>') FROM duckdb_views() WHERE database_name = 'c'"), "",
          "no disclosed definition means no SQL");
  auto columns = t.Rows(
      "SELECT column_name, data_type, numeric_precision FROM duckdb_columns() "
      "WHERE database_name = 'c' ORDER BY column_index");
  Check(columns.size() == 2, "both declared columns listed");
  if (columns.size() == 2) {
    CheckEq(columns[0], "x|DECIMAL(10,2)|10", "a resolvable declared type is bound, precision included");
    Check(Contains(columns[1], "nosuchtype_xyz"), "an unresolvable type is left as declared: " + columns[1]);
  }
}

FED_TEST(CatalogDeclaredTypesAreListedAndResolvable) {
  Standard s;
  CheckEq(s.t.Scalar("SELECT type_name FROM duckdb_types() WHERE database_name = 'c'"), "mood",
          "duckdb_types lists the declared type");
  CheckEq(s.t.Scalar("SELECT 'x'::c.main.mood"), "x", "the declared type resolves by name");
  auto error = s.t.QueryError("SELECT 'x'::c.main.nosuchtype");
  Check(Contains(error, "nosuchtype"), "an undeclared type is not found: " + error);
}

FED_TEST(CatalogMisspelledTableGetsASuggestionFromThisCatalog) {
  Standard s;
  auto error = s.t.QueryError("SELECT * FROM c.tt");
  Check(Contains(error, "Did you mean \"t\"") || Contains(error, "Did you mean \"c.t\""),
        "suggestion comes from the federation schema: " + error);
  error = s.t.QueryError("SELECT * FROM c.orders");
  Check(Contains(error, "c.sales.orders"), "a table in another namespace is suggested: " + error);
}

FED_TEST(CatalogUnknownSchemaIsNotFound) {
  Standard s;
  auto error = s.t.QueryError("SELECT * FROM c.nosuch.t");
  Check(Contains(error, "nosuch"), "a schema the source did not declare is not found: " + error);
  s.t.InTransaction([&](ClientContext &context) {
    string lookup_error;
    try {
      Catalog::GetSchema(context, Identifier("c"), Identifier("nosuch"));
    } catch (const std::exception &ex) {
      lookup_error = ex.what();
    }
    Check(Contains(lookup_error, "has no namespace nosuch"),
          "the THROW form names the missing namespace: " + lookup_error);
    Check(!Contains(lookup_error, "main") && !Contains(lookup_error, "sales"),
          "the error omits available namespaces: " + lookup_error);
    auto found = Catalog::GetSchema(context, Identifier("c"), Identifier("nosuch"), OnEntryNotFound::RETURN_NULL);
    Check(!found, "the RETURN_NULL form answers nothing");
  });
}

FED_TEST(CatalogNoMainSchemaMeansNoDefaultSchema) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  world.Remote("CREATE SCHEMA a; CREATE TABLE a.x (i INTEGER); INSERT INTO a.x VALUES (7)");
  world.discover = [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                      optional_ptr<ClientContext>) {
    AddTable(catalog, state, TableSpec{"a", "x", "i INTEGER"});
  };
  AttachTest(t);
  auto error = t.QueryError("SELECT * FROM c.x");
  Check(Contains(error, "c.a.x"), "no `main`: core searches every schema for a suggestion: " + error);
  t.InTransaction([&](ClientContext &context) {
    CheckThrows([&] { Catalog::GetSchema(context, Identifier("c"), Identifier("zz")); }, "has no namespace zz",
                "an unknown namespace is refused without a default schema");
  });
  CheckEq(t.Scalar("SELECT i FROM c.a.x"), "7", "the qualified name resolves");
}

FED_TEST(CatalogSourceDefaultSchemaResolvesBareNames) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  world.Remote("CREATE SCHEMA a; CREATE TABLE a.x (i INTEGER); INSERT INTO a.x VALUES (7)");
  world.default_schema = "a";
  world.discover = [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                      optional_ptr<ClientContext>) {
    AddTable(catalog, state, TableSpec{"a", "x", "i INTEGER"});
  };
  AttachTest(t);
  CheckEq(t.Scalar("SELECT i FROM c.x"), "7", "a bare name resolves in the source's default schema");
}

FED_TEST(CatalogEmptySourceGetsAMainSchema) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  AttachTest(t);
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_schemas() WHERE database_name = 'c'"), "1", "one schema");
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_tables() WHERE database_name = 'c'"), "0", "no tables");
}

FED_TEST(CatalogDiscoveryFailureFailsTheAttach) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  world.discover_error = "fedtest: endpoint unreachable";
  auto error = t.QueryError("ATTACH 'fedtest://down' AS c (TYPE athena)");
  Check(Contains(error, "fedtest: endpoint unreachable"), "the source's error is the ATTACH error: " + error);
  Check(t.QueryError("SELECT * FROM c.t").size() > 0, "nothing was attached");
}

FED_TEST(CatalogAttachOptionsReachTheSource) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  t.Query("ATTACH 'fedtest://opts' AS c (TYPE athena, WorkGroup 'wg1')");
  Check(AnyContains(world.factory_option_keys, "workgroup") || AnyContains(world.factory_option_keys, "WorkGroup"),
        "a non-core option is passed to the factory");
}

FED_TEST(CatalogAttachOrReplaceRediscovers) {
  Standard s;
  CheckEq(std::to_string(s.world.discover_calls), "1", "one discovery at ATTACH");
  CheckEq(s.t.Scalar("SELECT count(*) FROM c.t"), "3", "a query before the re-attach");
  s.t.Query("ATTACH OR REPLACE 'fedtest://src' AS c (TYPE athena)");
  CheckEq(std::to_string(s.world.discover_calls), "2", "OR REPLACE always re-attaches");
  CheckEq(s.t.Scalar("SELECT count(*) FROM c.t"), "3", "the replaced catalog answers");
  s.t.Query("DETACH c");
  Check(!s.t.QueryError("SELECT * FROM c.t").empty(), "DETACH removes the catalog");
}

FED_TEST(CatalogEntriesBorrowedWithoutATransactionSurviveRediscovery) {
  for (const bool scan : {false, true}) {
    for (const bool rollback : {false, true}) {
      std::vector<std::weak_ptr<int>> lifetimes;
      {
        LifetimeWorld w(lifetimes);
        w.BorrowGenerations(scan);
        w.EndATransactionOnTheBorrower(rollback);
        w.CheckBorrowedEntriesStillReadable(scan);
      }
      CheckReleasedOnDestruction(lifetimes);
    }
  }
}

FED_TEST(CatalogGenerationsBorrowedWithoutATransactionFollowTheirConnection) {
  std::vector<std::weak_ptr<int>> lifetimes;
  LifetimeWorld w(lifetimes);
  Check(!w.borrower->context->transaction.HasActiveTransaction(), "the borrowing connection has no transaction");
  w.catalog->GetSchemas(*w.borrower->context);
  w.Rediscover();
  w.Rediscover();
  Check(!lifetimes[0].expired(), "the generation a connection borrowed without a transaction stays alive for it");
  CheckEq(std::to_string(w.catalog->RetiredStateCount()), "0", "the catalog itself retains nothing for it");
  for (idx_t i = 0; i <= FederationCatalog::PINNED_GENERATIONS; i++) {
    w.catalog->GetSchema(w.transaction, Identifier("main"));
    w.Rediscover();
  }
  Check(!lifetimes[0].expired(),
        "system transactions past the catalog's window do not touch what a connection borrowed");
  CheckEq(std::to_string(w.catalog->RetiredStateCount()), std::to_string(FederationCatalog::PINNED_GENERATIONS),
          "the catalog retains the newest PINNED_GENERATIONS system-transaction generations");
  auto reader = make_uniq<Connection>(w.t.db);
  const idx_t first = lifetimes.size() - 1;
  for (idx_t i = 0; i < FederationCatalog::PINNED_GENERATIONS + 2; i++) {
    w.catalog->GetSchemas(*reader->context);
    w.Rediscover();
  }
  Check(lifetimes[first].expired() && lifetimes[first + 1].expired(),
        "a connection reading without a transaction releases the generations past its own window");
  for (idx_t i = 2; i < FederationCatalog::PINNED_GENERATIONS + 2; i++) {
    Check(!lifetimes[first + i].expired(), "a connection keeps the newest PINNED_GENERATIONS it observed");
  }
  Check(!lifetimes[0].expired(), "another connection's borrowed generation is untouched by that window");
  w.borrower.reset();
  reader.reset();
  Check(lifetimes[0].expired(), "closing that connection releases the generation it borrowed");
  Check(lifetimes[2].expired(), "a generation only system transactions observed is released once the window passes it");
  Check(!lifetimes.back().expired(), "the published generation stays");
}

FED_TEST(CatalogDetachReleasesWhatConnectionsBorrowed) {
  std::vector<std::weak_ptr<int>> lifetimes;
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  world.discover = [&](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                       optional_ptr<ClientContext>) {
    auto lifetime = std::make_shared<int>(lifetimes.size());
    lifetimes.push_back(lifetime);
    AddTable(catalog, state, TableSpec{"main", "t", "id INTEGER"});
    catalog.GetOrCreateSchema(state, "main").SetLazyLoader([lifetime](ClientContext &, FederationSchema &) {});
  };
  AttachTest(t);
  optional_ptr<FederationCatalog> catalog;
  t.InTransaction([&](ClientContext &context) { catalog = &GetFedCatalog(context, "c"); });
  Connection borrower(t.db);
  Check(!borrower.context->transaction.HasActiveTransaction(), "the borrowing connection has no transaction");
  catalog->GetSchemas(*borrower.context);
  Check(!lifetimes[0].expired(), "the borrowing connection keeps the generation while the catalog is attached");
  t.Query("DETACH c");
  Check(lifetimes[0].expired(), "DETACH releases the generations connections borrowed from the detached catalog");
}

FED_TEST(CatalogAccessReclaimsExpiredBorrowerStorage) {
  for (const string route : {"existing borrower", "transaction", "without context", "new borrower"}) {
    Standard s;
    optional_ptr<FederationCatalog> catalog;
    s.t.InTransaction([&](ClientContext &context) { catalog = &GetFedCatalog(context, "c"); });
    Connection reader(s.t.db);
    catalog->GetSchemas(*reader.context);
    auto allocations = std::make_shared<std::atomic<idx_t>>(0);
    {
      Connection closed(s.t.db);
      auto borrowed = std::allocate_shared<FederationBorrowedStates>(
          BorrowerStorageAllocator<FederationBorrowedStates>(allocations));
      closed.context->registered_state->Insert(FederationBorrowedStates::StateKey(),
                                               shared_ptr<FederationBorrowedStates>(std::move(borrowed)));
      catalog->GetSchemas(*closed.context);
    }
    Check(allocations->load() > 0, "the catalog holds the closed connection's weak-pointer storage: " + route);
    if (route == "existing borrower") {
      catalog->GetSchemas(*reader.context);
    } else if (route == "transaction") {
      reader.BeginTransaction();
      catalog->GetSchema(*reader.context, Identifier("main"));
      reader.Commit();
    } else if (route == "without context") {
      auto transaction = CatalogTransaction::GetSystemTransaction(s.t.Instance());
      catalog->GetSchema(transaction, Identifier("main"));
    } else {
      Connection newcomer(s.t.db);
      catalog->GetSchemas(*newcomer.context);
    }
    Check(allocations->load() == 0, "catalog access releases the expired borrower's allocation: " + route);
  }
}

FED_TEST(CatalogTransactionsKeepEveryGenerationPastThePinnedWindow) {
  std::vector<std::weak_ptr<int>> lifetimes;
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  world.discover = [&](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                       optional_ptr<ClientContext>) {
    auto lifetime = std::make_shared<int>(lifetimes.size());
    lifetimes.push_back(lifetime);
    AddTable(catalog, state, TableSpec{"main", "t", "id INTEGER"});
    catalog.GetOrCreateSchema(state, "main").SetLazyLoader([lifetime](ClientContext &, FederationSchema &) {});
  };
  AttachTest(t);
  optional_ptr<FederationCatalog> catalog;
  t.InTransaction([&](ClientContext &context) { catalog = &GetFedCatalog(context, "c"); });
  Connection refresher(t.db);
  Connection reader(t.db);
  reader.BeginTransaction();
  const idx_t generations = FederationCatalog::PINNED_GENERATIONS + 2;
  for (idx_t generation = 0; generation < generations; generation++) {
    catalog->GetSchema(*reader.context, Identifier("main"));
    catalog->Rediscover(*refresher.context);
  }
  for (idx_t generation = 0; generation < generations; generation++) {
    Check(!lifetimes[generation].expired(),
          "a transaction keeps every generation it looked up, past the pinned window");
  }
  CheckEq(std::to_string(catalog->RetiredStateCount()), std::to_string(generations),
          "the transaction's generations stay with the catalog until it ends");
  reader.Commit();
  for (idx_t generation = 0; generation < generations; generation++) {
    Check(lifetimes[generation].expired(), "commit releases every generation the transaction kept");
  }
  Check(!lifetimes.back().expired(), "the published generation stays");
}

FED_TEST(CatalogPlansPreparedInAnotherConnectionRebindAfterTwoRefreshes) {
  for (const char *route : {"pushdown", "catalog scan", "no optimizer"}) {
    std::vector<std::weak_ptr<int>> lifetimes;
    FedTestDB t;
    TestWorld world;
    world.Install(t);
    StandardWorld(world);
    DropTOnRediscovery(world, lifetimes);
    AttachTest(t);
    Connection other(t.db);
    const string what = string(" (") + route + ")";
    if (string(route) == "catalog scan") {
      Check(!other.Query("SET disabled_optimizers = 'remote_pushdown'")->HasError(), "the pushdown rewrite is off");
    } else if (string(route) == "no optimizer") {
      Check(!other.Query("SET enable_optimizer = false")->HasError(), "the optimizer is off");
    }
    Check(!other.Query("PREPARE p AS SELECT * FROM c.t")->HasError(), "the other connection prepares a plan" + what);
    CheckEq(std::to_string(other.Query("EXECUTE p")->RowCount()), "3", "bound against the first generation" + what);
    t.InTransaction([&](ClientContext &context) {
      auto &catalog = GetFedCatalog(context, "c");
      catalog.Rediscover(context);
      catalog.Rediscover(context);
    });
    Check(lifetimes[0].expired(),
          "the preparing transaction ended, so nothing keeps the generation the plan was bound against alive" + what);
    const auto error = other.Query("EXECUTE p")->GetError();
    Check(Contains(error, "does not exist"),
          "the execute rebinds against the published generation, where the table is gone, instead of running the "
          "plan over the freed one" +
              what + ": " + error);
  }
}

FED_TEST(CatalogRegistersNoVersionSoTheNativeIdentityCheckRebinds) {
  Standard s;
  Connection other(s.t.db);
  other.BeginTransaction();
  auto &catalog = GetFedCatalog(*other.context, "c");
  Check(!other.Query("DESCRIBE c.t")->HasError(), "the transaction reads metadata");
  Check(!catalog.GetCatalogVersion(*other.context).IsValid(), "the catalog reports no version before a refresh");
  PreparedStatementData data(StatementType::SELECT_STATEMENT);
  auto parser = FederationBuiltinParser();
  parser.ParseQuery("SELECT 1");
  data.unbound_statement = std::move(parser.statements[0]);
  data.properties.bound_all_parameters = true;
  data.properties.always_require_rebind = false;
  data.properties.RegisterDBRead(catalog, *other.context);
  Check(!data.properties.read_databases.at(catalog.GetName()).catalog_version.IsValid(),
        "a statement reading the catalog records no version");
  Check(data.RequireRebind(*other.context, nullptr), "so the native identity check asks for a rebind on its own");
  s.t.InTransaction([&](ClientContext &context) { GetFedCatalog(context, "c").Rediscover(context); });
  Check(!catalog.GetCatalogVersion(*other.context).IsValid(), "and no version after another connection's refresh");
  Check(!other.Query("DESCRIBE c.t")->HasError(), "the transaction still reads metadata");
  Check(data.RequireRebind(*other.context, nullptr), "and the identity check still asks for a rebind");
  other.Commit();
}

FED_TEST(CatalogAttachLogsTheNamespacesAnEagerSourceDiscovered) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  StandardWorld(world);
  t.Query("CALL enable_logging('athena')");
  AttachTest(t);
  CheckEq(Joined(LogLines(t, "Athena ATTACH: discovered")), "Athena ATTACH: discovered 2 namespaces at fedtest://src",
          "a source that registers its tables at discovery logs every namespace holding a table");
}

FED_TEST(CatalogLazySchemaIsNotLoadedByContextFreeReads) {
  CountedLazyLoads f;
  CheckEq(std::to_string(*f.loads), "0", "nothing is loaded at ATTACH");
  f.t.InTransaction([&](ClientContext &context) {
    auto &catalog = GetFedCatalog(context, "c");
    Check(!catalog.FindTableInfo("lazy", "l"), "an unloaded slot is not read");
    Check(!catalog.DeclaredRowCount("lazy", "l").IsValid(), "nor its row count");
    auto &schema = GetSchema(context, "c", "lazy");
    int seen = 0;
    schema.Scan(CatalogType::TABLE_ENTRY, [&](CatalogEntry &) { seen++; });
    CheckEq(std::to_string(seen), "0", "a context-free scan of an unloaded schema lists nothing");
    Check(!schema.Cast<FederationSchema>().IsLoaded(), "still unloaded");
  });
  CheckEq(std::to_string(*f.loads), "0", "a context-free listing does not load");
  const auto first_error = f.t.QueryError("SELECT * FROM c.lazy.nope");
  Check(Contains(first_error, "nope"), "a missing name in a lazy schema is not found: " + first_error);
  CheckEq(std::to_string(*f.loads), "1", "and the first lookup after those reads still loads the schema");
  CheckEq(f.t.Scalar("SELECT sum(i) FROM c.lazy.l"), "3", "the loaded table answers");
  CheckEq(f.t.Scalar("SELECT estimated_size FROM duckdb_tables() WHERE schema_name = 'lazy'"), "2",
          "the loaded slot is readable");
  CheckEq(std::to_string(*f.loads), "1", "and the listing after those reads leaves the loader at one call");
}

FED_TEST(CatalogLazySchemaLoadsOnFirstReferenceOnce) {
  CountedLazyLoads f;
  auto first_error = f.t.QueryError("SELECT * FROM c.lazy.nope");
  Check(Contains(first_error, "nope"), "a missing name in a lazy schema is not found: " + first_error);
  CheckEq(std::to_string(*f.loads), "1", "the lookup loaded the schema");
  CheckEq(f.t.Scalar("SELECT sum(i) FROM c.lazy.l"), "3", "the loaded table answers");
  CheckEq(f.t.Scalar("SELECT estimated_size FROM duckdb_tables() WHERE schema_name = 'lazy'"), "2",
          "the loaded slot is readable");
  CheckEq(std::to_string(*f.loads), "1", "the loader runs once");
  f.t.InTransaction([&](ClientContext &context) {
    auto &schema = GetSchema(context, "c", "lazy");
    int seen = 0;
    schema.Scan(CatalogType::TABLE_ENTRY, [&](CatalogEntry &) { seen++; });
    CheckEq(std::to_string(seen), "1", "a context-free scan of a loaded schema lists its table");
    schema.Cast<FederationSchema>().EnsureLoaded(nullptr);
    schema.Cast<FederationSchema>().EnsureLoaded(&context);
  });
}

FED_TEST(CatalogEntryPublishedDuringLookupRebindsAnEarlierMissOnce) {
  for (const bool missed : {false, true}) {
    FedTestDB t;
    TestWorld world;
    world.Install(t);
    world.discover = [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                        optional_ptr<ClientContext>) {
      auto &schema = catalog.GetOrCreateSchema(state, "late");
      schema.SetLazyLoader(
          [](ClientContext &, FederationSchema &target) { RegisterIntegerTable(target, "late", "arrived"); });
      schema.SetTableFetcher([](ClientContext &, FederationSchema &, const string &) { return false; });
    };
    AttachTest(t);
    t.InTransaction([&](ClientContext &context) {
      auto &catalog = GetFedCatalog(context, "c");
      auto &schema = GetSchema(context, "c", "late");
      auto transaction = catalog.GetCatalogTransaction(context);
      auto &fetching = transaction.transaction->Cast<FederationTransaction>();
      Check(!schema.Cast<FederationSchema>().HasEntry("arrived"), "the entry is absent before lookup");
      if (missed) {
        fetching.RecordTableMiss("late", "arrived");
        CheckThrows([&] { schema.GetEntry(transaction, CatalogType::TABLE_ENTRY, Identifier("arrived")); },
                    "run the statement again", "an entry published after the early check requests a rebind");
        Check(fetching.TableFetched("late", "arrived"), "the admission is remembered in this transaction");
      }
      Check(schema.GetEntry(transaction, CatalogType::TABLE_ENTRY, Identifier("arrived")) != nullptr,
            "the next lookup returns the entry without another rebind");
    });
  }
}

FED_TEST(CatalogLazySchemaListingLoads) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  auto loads = std::make_shared<int>(0);
  world.discover = [loads](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                           optional_ptr<ClientContext>) {
    auto &schema = catalog.GetOrCreateSchema(state, "lazy");
    schema.SetLazyLoader([loads](ClientContext &, FederationSchema &) { (*loads)++; });
  };
  AttachTest(t);
  t.InTransaction([&](ClientContext &context) {
    auto &schema = GetSchema(context, "c", "lazy");
    auto similar = schema.GetSimilarEntry(CatalogTransaction::GetSystemTransaction(*context.db),
                                          EntryLookupInfo(CatalogType::TABLE_ENTRY, QualifiedName(Identifier("x"))));
    Check(!similar.Found(), "no suggestion from a schema that is not loaded");
    auto other = schema.GetSimilarEntry(CatalogTransaction(GetFedCatalog(context, "c"), context),
                                        EntryLookupInfo(CatalogType::INDEX_ENTRY, QualifiedName(Identifier("x"))));
    Check(!other.Found(), "only tables are suggested");
  });
  CheckEq(std::to_string(*loads), "0", "nothing loaded yet");
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_tables() WHERE database_name = 'c'"), "0", "an empty database");
  CheckEq(std::to_string(*loads), "1", "a listing loads the lazy schema");
}

FED_TEST(CatalogRefusesLocalSchemaAndEntryWrites) {
  Standard s;
  s.t.InTransaction([&](ClientContext &context) {
    auto &catalog = GetFedCatalog(context, "c");
    auto &schema = GetSchema(context, "c", "main");
    auto transaction = CatalogTransaction(catalog, context);
    CreateSchemaInfo schema_info;
    CheckThrows([&] { catalog.CreateSchema(transaction, schema_info); }, "CREATE SCHEMA cannot run",
                "CreateSchema refuses");
    DropInfo drop;
    CheckThrows([&] { catalog.DropSchema(context, drop); }, "DROP SCHEMA cannot run", "DropSchema refuses");
    CheckThrows([&] { schema.DropEntry(context, drop); }, "DROP cannot run", "DropEntry refuses");
    CreateViewInfo view;
    CheckThrows([&] { schema.CreateView(transaction, view); }, "CREATE VIEW", "CreateView refuses");
    CreateSequenceInfo sequence;
    CheckThrows([&] { schema.CreateSequence(transaction, sequence); }, "CREATE SEQUENCE", "CreateSequence");
    CreateTypeInfo type;
    CheckThrows([&] { schema.CreateType(transaction, type); }, "CREATE TYPE", "CreateType refuses");
    auto &table = Catalog::GetEntry<TableCatalogEntry>(
        context, QualifiedName(Identifier("c"), Identifier("main"), Identifier("t")));
    CreateIndexInfo index;
    CheckThrows([&] { schema.CreateIndex(transaction, index, table); }, "CREATE INDEX", "CreateIndex refuses");
    auto bound = make_uniq<BoundCreateTableInfo>(schema, make_uniq<CreateTableInfo>());
    CheckThrows([&] { schema.CreateTable(transaction, *bound); }, "CREATE TABLE cannot", "CreateTable refuses");
  });
}

FED_TEST(CatalogSchemaRefusesLocalFunctionWrites) {
  Standard s;
  s.t.InTransaction([&](ClientContext &context) {
    auto &catalog = GetFedCatalog(context, "c");
    auto &schema = GetSchema(context, "c", "main");
    auto transaction = CatalogTransaction(catalog, context);
    CreateCollationInfo collation("x", ScalarFunction("f", {}, LogicalType::VARCHAR, nullptr), false, false);
    CheckThrows([&] { schema.CreateCollation(transaction, collation); }, "CREATE COLLATION", "CreateCollation");
    CreateTableFunctionInfo table_function(TableFunction("tf", {}, nullptr));
    CheckThrows([&] { schema.CreateTableFunction(transaction, table_function); }, "CREATE TABLE FUNCTION",
                "CreateTableFunction refuses");
    CreateCopyFunctionInfo copy_function(CopyFunction("cf"));
    CheckThrows([&] { schema.CreateCopyFunction(transaction, copy_function); }, "CREATE COPY FUNCTION",
                "CreateCopyFunction refuses");
    CreatePragmaFunctionInfo pragma_function(
        PragmaFunction::PragmaStatement(Identifier("pf"), pragma_query_t(nullptr)));
    CheckThrows([&] { schema.CreatePragmaFunction(transaction, pragma_function); }, "CREATE PRAGMA FUNCTION",
                "CreatePragmaFunction refuses");
    CreateMacroInfo macro(CatalogType::MACRO_ENTRY);
    CheckThrows([&] { schema.CreateFunction(transaction, macro); }, "CREATE FUNCTION", "CreateFunction refuses");
  });
}

FED_TEST(CatalogEntryInternalsDescribeTheSource) {
  Standard s;
  CheckEq(FederationSchema::ViewBackingName("v"), "\x1f__fed_view_v", "backing name prefix");
  s.t.InTransaction([&](ClientContext &context) {
    auto &catalog = GetFedCatalog(context, "c");
    auto &fed_schema = GetSchema(context, "c", "main").Cast<FederationSchema>();
    Check(fed_schema.HasEntry("t") && fed_schema.HasEntry(FederationSchema::ViewBackingName("v")) &&
              !fed_schema.HasEntry("zz"),
          "HasEntry sees hidden entries too");
    CheckEq(catalog.GetEndpoint(), "fedtest://src", "endpoint");
    CheckEq(catalog.SourceKind(), "fedtest", "source kind");
    Check(catalog.Supports(RemoteCapability::IS_REMOTE) && catalog.Supports(RemoteCapability::EXECUTE_STATEMENT),
          "remote capabilities");
    Check(!catalog.InMemory(), "not in memory");
    CheckEq(catalog.GetDBPath(), "fedtest://src", "db path is the endpoint");
    auto info = catalog.FindTableInfo("main", "t");
    Check(info && info->columns.size() == 2, "FindTableInfo returns the declared table");
    Check(!catalog.FindTableInfo("main", "zz") && !catalog.FindTableInfo("nosuch", "t"), "absent tables");
    CheckEq(std::to_string(catalog.DeclaredRowCount("main", "t").GetIndex()), "3", "declared row count");
    Check(!catalog.DeclaredRowCount("main", "zz").IsValid() && !catalog.DeclaredRowCount("nosuch", "t").IsValid(),
          "absent row counts");
    Check(catalog.TextFormColumns().empty(), "no text-form columns");
  });
}

FED_TEST(CatalogTableEntryInternals) {
  Standard s;
  s.t.InTransaction([&](ClientContext &context) {
    auto &catalog = GetFedCatalog(context, "c");
    auto &schema = GetSchema(context, "c", "main");
    auto &table = Catalog::GetEntry<TableCatalogEntry>(
        context, QualifiedName(Identifier("c"), Identifier("main"), Identifier("t")));
    auto &fed_table = table.Cast<FederationTableCatalogEntry>();
    CheckEq(fed_table.SourceRelation(), "t", "an ordinary table reads itself");
    Check(fed_table.GetStatistics(context, 0) == nullptr, "no statistics");
    Check(fed_table.GetVirtualColumns().empty(), "no virtual columns");
    Check(fed_table.GetRowIdColumns().empty(), "no row id");
    CheckThrows([&] { fed_table.GetStorage(); }, "no local storage", "GetStorage refuses");
    auto backing = schema.LookupEntry(
        CatalogTransaction(catalog, context),
        EntryLookupInfo(CatalogType::TABLE_ENTRY, QualifiedName(Identifier(FederationSchema::ViewBackingName("v")))));
    Check(backing && backing->Cast<FederationTableCatalogEntry>().SourceRelation() == "v",
          "the hidden entry reads the view at the source");
    auto none = schema.LookupEntry(CatalogTransaction(catalog, context),
                                   EntryLookupInfo(CatalogType::TYPE_ENTRY, QualifiedName(Identifier("zz"))));
    Check(!none, "an undeclared type is absent");
    int types = 0;
    schema.Scan(CatalogType::TYPE_ENTRY, [&](CatalogEntry &) { types++; });
    schema.Scan(context, CatalogType::INDEX_ENTRY, [&](CatalogEntry &) { types += 100; });
    schema.Scan(CatalogType::INDEX_ENTRY, [&](CatalogEntry &) { types += 100; });
    CheckEq(std::to_string(types), "1", "the context-free type scan lists the type, other kinds list nothing");
  });
}

FED_TEST(CatalogQualifiedNameLookupsDefaultTheSchema) {
  Standard s;
  s.t.InTransaction([&](ClientContext &context) {
    auto &catalog = GetFedCatalog(context, "c");
    const QualifiedName bare(Identifier("t"));
    const QualifiedName qualified(Identifier(), Identifier("main"), Identifier("t"));
    const QualifiedName elsewhere(Identifier(), Identifier("nosuch"), Identifier("t"));
    const QualifiedName unknown(Identifier("zz"));
    auto by_bare_name = catalog.FindTableInfo(bare);
    Check(by_bare_name && by_bare_name->columns.size() == 2, "a bare name is looked up in the default schema");
    auto by_qualified_name = catalog.FindTableInfo(qualified);
    Check(by_qualified_name && by_qualified_name->columns.size() == 2, "a schema-qualified name is looked up there");
    Check(!catalog.FindTableInfo(elsewhere) && !catalog.FindTableInfo(unknown), "a missing schema or table is absent");
    CheckEq(std::to_string(catalog.DeclaredRowCount(bare).GetIndex()), "3", "the bare row count defaults the schema");
    Check(!catalog.DeclaredRowCount(elsewhere).IsValid() && !catalog.DeclaredRowCount(unknown).IsValid(),
          "absent row counts");
  });
}

FED_TEST(CatalogDeclareSourceIsReadBack) {
  Standard s;
  s.t.InTransaction([&](ClientContext &context) {
    auto &catalog = GetFedCatalog(context, "c");
    FederationCatalog::SourceDeclarations declarations;
    declarations.dialect = FederationDialect::DUCKDB;
    declarations.dialect_name = "duckdb";
    catalog.DeclareSource(declarations);
    Check(catalog.GetSourceDialect() == FederationDialect::DUCKDB, "dialect");
    CheckEq(catalog.GetSourceDialectName(), "duckdb", "dialect name");
  });
}

FED_TEST(CatalogJsonEscape) {
  CheckEq(FederationCatalog::JsonEscape("a\"b\\c\nd\re\tf\bg\fh"), "a\\\"b\\\\c\\nd\\re\\tf\\bg\\fh",
          "the named escapes");
  CheckEq(FederationCatalog::JsonEscape(string("x\x01y", 3)), "x\\u0001y", "other control characters as \\u");
  CheckEq(FederationCatalog::JsonEscape("caf\xc3\xa9"), "caf\xc3\xa9", "UTF-8 passes through");
}

FED_TEST(CatalogRediscoverPublishesANewState) {
  Standard s;
  CheckEq(s.t.Scalar("SELECT count(*) FROM c.t"), "3", "a fragment first, so a schema cache exists");
  s.world.Remote("CREATE TABLE added (k INTEGER); INSERT INTO added VALUES (42)");
  auto previous = s.world.discover;
  s.world.discover = [previous](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                                optional_ptr<ClientContext> context) {
    previous(catalog, state, context);
    AddTable(catalog, state, TableSpec{"", "added", "k INTEGER"});
  };
  s.t.InTransaction([&](ClientContext &context) {
    auto &catalog = GetFedCatalog(context, "c");
    Check(!catalog.GetCatalogVersion(context).IsValid(),
          "the catalog reports no stable version, so a prepared plan over it is bound again on every execute");
    catalog.Rediscover(context);
  });
  CheckEq(s.t.Scalar("SELECT k FROM c.added"), "42", "the rediscovered table is visible");
  s.world.discover_error = "fedtest: gone";
  s.t.InTransaction([&](ClientContext &context) {
    CheckThrows([&] { GetFedCatalog(context, "c").Rediscover(context); }, "fedtest: gone",
                "a failed rediscovery throws");
  });
  CheckEq(s.t.Scalar("SELECT k FROM c.added"), "42", "and leaves the previous state in place");
}

FED_TEST(CatalogUnresolvableTypeSkipIsTracedUnderTheDebugGate) {
  FedTestDB t;
  TestWorld world;
  InstallOddTable(t, world);
  t.Query("CALL enable_logging('athena')");
  AttachTest(t);
  const string traced =
      "SELECT message FROM duckdb_logs WHERE message = 'Athena: skipped resolving a declared type after a recoverable "
      "failure' "
      "ORDER BY timestamp";
  CheckEq(t.Scalar("SELECT a FROM c.odd WHERE false UNION ALL SELECT 1"), "1", "the scan binds with the gate off");
  Check(t.Rows(traced).empty(), "nothing is traced with the gate off");
  t.Query("CALL enable_logging('athena')");
  t.Query("SET logging_level = 'trace'");
  CheckEq(t.Scalar("SELECT a FROM c.odd WHERE false UNION ALL SELECT 1"), "1", "the scan binds with the gate on");
  auto lines = t.Rows(traced);
  bool every_line_names_the_site = !lines.empty();
  string joined;
  for (const auto &line : lines) {
    every_line_names_the_site =
        every_line_names_the_site && line == "Athena: skipped resolving a declared type after a recoverable failure";
    joined += (joined.empty() ? "" : " | ") + line;
  }
  Check(every_line_names_the_site, "every skipped resolution is traced without source metadata: " + joined);
}

FED_TEST(CatalogUnresolvableTableColumnIsLeftUnbound) {
  FedTestDB t;
  TestWorld world;
  InstallOddTable(t, world);
  AttachTest(t);
  auto rows = t.Rows("SELECT column_name, data_type FROM duckdb_columns() WHERE database_name = 'c'");
  Check(rows.size() == 2 && Contains(rows[1], "nosuchtype_q"), "the unresolvable type is listed as declared");
  CheckEq(t.Scalar("SELECT a FROM c.odd WHERE false UNION ALL SELECT 1"), "1", "the resolvable column binds");
}

FED_TEST(CatalogUnresolvableTableColumnTraceFollowsTheDebugGate) {
  FedTestDB t;
  TestWorld world;
  InstallOddTable(t, world);
  t.Query("CALL enable_logging('athena')");
  AttachTest(t);
  const string about_b =
      "SELECT message FROM duckdb_logs WHERE message LIKE 'Athena: skipped resolving a declared type%' ORDER BY "
      "timestamp";
  const string columns = "SELECT column_name FROM duckdb_columns() WHERE database_name = 'c'";
  Check(t.Rows(columns).size() == 2, "the table lists both columns with the gate off");
  Check(t.Rows(about_b).empty(),
        "the unresolvable table column is not logged with the gate off: " + Joined(t.Rows(about_b)));
  t.Query("DETACH c");
  t.Query("CALL enable_logging('athena')");
  t.Query("SET logging_level = 'trace'");
  AttachTest(t);
  Check(t.Rows(columns).size() == 2, "the table lists both columns with the gate on");
  auto lines = t.Rows(about_b);
  bool traced_as_a_skip = !lines.empty();
  for (const auto &line : lines) {
    traced_as_a_skip =
        traced_as_a_skip && line == "Athena: skipped resolving a declared type after a recoverable failure";
  }
  Check(traced_as_a_skip, "TRACE records the table skip without source metadata: " + Joined(lines));
}

FED_TEST(CatalogUnresolvableViewColumnTraceFollowsTheDebugGate) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  world.discover = [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                      optional_ptr<ClientContext>) {
    AddView(catalog, state, "", "hidden", "x DECIMAL(10,2), y nosuchtype_v", "");
  };
  t.Query("CALL enable_logging('athena')");
  AttachTest(t);
  const string about_y =
      "SELECT message FROM duckdb_logs WHERE message LIKE 'Athena: skipped resolving a declared type%' ORDER BY "
      "timestamp";
  const string columns = "SELECT column_name FROM duckdb_columns() WHERE database_name = 'c'";
  Check(t.Rows(columns).size() == 2, "the view lists both columns with the gate off");
  Check(t.Rows(about_y).empty(),
        "the unresolvable view column is not logged with the gate off: " + Joined(t.Rows(about_y)));
  t.Query("DETACH c");
  t.Query("CALL enable_logging('athena')");
  t.Query("SET logging_level = 'trace'");
  AttachTest(t);
  Check(t.Rows(columns).size() == 2, "the view lists both columns with the gate on");
  auto lines = t.Rows(about_y);
  bool traced_as_a_skip = !lines.empty();
  for (const auto &line : lines) {
    traced_as_a_skip =
        traced_as_a_skip && line == "Athena: skipped resolving a declared type after a recoverable failure";
  }
  Check(traced_as_a_skip, "TRACE records the view skip without source metadata: " + Joined(lines));
}

FED_TEST(CatalogUniqueConstraintByIndexCountsAsIndex) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  world.discover = [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                      optional_ptr<ClientContext>) {
    TableSpec spec{"", "u", "a INTEGER, b INTEGER"};
    spec.unique_index = 1;
    AddTable(catalog, state, spec);
  };
  AttachTest(t);
  CheckEq(t.Scalar("SELECT index_count FROM duckdb_tables() WHERE database_name = 'c'"), "1",
          "a single-column UNIQUE is an index");
  CheckEq(t.Scalar("SELECT coalesce(estimated_size::VARCHAR, 'null') FROM duckdb_tables() WHERE database_name = 'c'"),
          "null", "no declared row count");
}

FED_TEST(CatalogClearCacheListsAgainOnTheNextStatementOnly) {
  Standard s;
  CheckEq(s.t.Scalar("SELECT count(*) FROM c.t"), "3", "a read after ATTACH");
  s.world.Remote("CREATE TABLE added (k INTEGER); INSERT INTO added VALUES (42)");
  ExtendDiscover(s.world, [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state) {
    AddTable(catalog, state, TableSpec{"", "added", "k INTEGER"});
  });
  Check(Contains(s.t.QueryError("SELECT k FROM c.added"), "does not exist"),
        "a table the source lists since ATTACH is unknown");
  const auto discoveries = s.world.discover_calls;
  ClearAthenaCache(s.t);
  Check(s.world.discover_calls == discoveries, "and lists nothing itself");
  CheckEq(s.t.Scalar("SELECT k FROM c.added"), "42", "the next statement lists again and sees the table");
  CheckEq(s.t.Scalar("SELECT k FROM c.added"), "42", "a later statement answers from that listing");
  Check(s.world.discover_calls == discoveries + 1, "one discovery for the two statements");
  s.world.discover_error = "fedtest: gone";
  ClearAthenaCache(s.t);
  Check(Contains(s.t.QueryError("SELECT k FROM c.added"), "fedtest: gone"),
        "a listing that fails after the call fails the statement");
  s.world.discover_error.clear();
  CheckEq(s.t.Scalar("SELECT k FROM c.added"), "42", "and the statement after it lists again");
  Check(s.world.discover_calls == discoveries + 3, "one failed and one successful listing");
}

FED_TEST(CatalogClearCacheReReadsOnceForTwoConnections) {
  HeldReRead h;
  h.s.t.clock->on_lock = [&](std::timed_mutex &lock) {
    h.queued = true;
    h.hold.Release();
    lock.lock();
    return true;
  };
  h.StartWaiter();
  h.reader.join();
  h.waiter.join();
  CheckEq(h.first, "3", "the connection that re-read answers");
  Check(h.queued, "the second connection queued while the re-read was held");
  CheckEq(h.second, "3", "the connection that waited answers from that re-read");
  Check(h.s.world.discover_calls == h.discoveries + 1, "one re-read for the two connections");
  CheckEq(h.s.t.Scalar("SELECT count(*) FROM duckdb_logs WHERE message LIKE '%was cleared, so it is read again%'"), "1",
          "and one connection logged the re-read");
}

FED_TEST(CatalogClearCacheWaitForAnotherConnectionsReReadAnswersAnInterrupt) {
  HeldReRead h;
  h.s.t.clock->on_lock = [&](std::timed_mutex &) {
    h.queued = true;
    h.other->Interrupt();
    return false;
  };
  h.second = HeldReRead::Count(*h.other);
  Check(h.queued, "the second connection was interrupted at the held re-read lock");
  h.hold.Release();
  h.reader.join();
  CheckEq(h.first, "3", "the connection that re-read answers");
  Check(Contains(h.second, "INTERRUPT"), "the connection waiting for that re-read answered its interrupt: " + h.second);
  Check(h.s.world.discover_calls == 2, "the interrupted connection did not re-read itself");
  CheckEq(HeldReRead::Count(*h.other), "3", "and reads from the re-read afterwards");
}

FED_TEST(CatalogLazySchemaWaiterWhoseMatcherFailsLoadsForItself) {
  RefusedFirstLazyLoad f;
  Connection other(f.t.db);
  f.loader = std::thread([&] { f.first = Answer(f.t.con, "SELECT sum(i) FROM c.lazy.l"); });
  Check(f.entered->WaitFor(), "the loading connection entered the loader");
  std::atomic<bool> queued{false};
  f.t.clock->on_lock = [&](std::timed_mutex &lock) {
    queued = true;
    f.release->Release();
    lock.lock();
    return true;
  };
  const auto second = Answer(other, "SELECT sum(i) FROM c.lazy.l");
  f.loader.join();
  Check(Contains(f.first, "the listing was refused"),
        "the loading connection fails with its listing's refusal: " + f.first);
  Check(queued, "the second connection queued behind the failing load");
  CheckEq(std::to_string(*f.matches), "1", "the queued connection asked the matcher once");
  CheckEq(second, "3",
          "a connection whose matcher cannot judge the inherited failure loads the schema for itself: " + second);
  CheckEq(std::to_string(*f.loads), "2", "the loader ran once for each connection");
}

namespace {

void LazyOrders(FederationCatalog &catalog, FederationCatalog::DiscoveredState &state, const string &name,
                std::shared_ptr<int> loads) {
  catalog.GetOrCreateSchema(state, name).SetLazyLoader([loads, name](ClientContext &, FederationSchema &target) {
    (*loads)++;
    RegisterIntegerTable(target, name, "orders");
  });
}

}

FED_TEST(CatalogMissSuggestsOnlyFromLoadedSchemas) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  world.Remote("CREATE SCHEMA a; CREATE TABLE a.orders (i INTEGER)");
  auto a_loads = std::make_shared<int>(0);
  auto b_loads = std::make_shared<int>(0);
  world.discover = [a_loads, b_loads](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                                      optional_ptr<ClientContext>) {
    LazyOrders(catalog, state, "a", a_loads);
    LazyOrders(catalog, state, "b", b_loads);
    catalog.GetOrCreateSchema(state, DEFAULT_SCHEMA);
  };
  AttachTest(t);
  CheckEq(t.Scalar("SELECT current_setting('catalog_error_max_schemas') > 0"), "true",
          "the engine's hint walk visits other schemas");
  CheckEq(t.Scalar("SELECT count(*) FROM c.a.orders"), "0", "a read loads its schema");
  CheckEq(std::to_string(*a_loads) + "/" + std::to_string(*b_loads), "1/0", "the read loaded a and only a");
  auto error = t.QueryError("SELECT * FROM c.a.order");
  Check(Contains(error, "does not exist") && Contains(error, "orders\""),
        "a typo in a loaded schema is refused with a hint from that schema: " + error);
  CheckEq(std::to_string(*a_loads), "1", "the miss does not list a again");
  CheckEq(std::to_string(*b_loads), "0", "a schema the statement never named is not listed for a hint");
  error = t.QueryError("SELECT * FROM c.order");
  Check(Contains(error, "does not exist") && Contains(error, "a.orders") && !Contains(error, "b.orders"),
        "a two-part name is hinted from the loaded schema only: " + error);
  CheckEq(std::to_string(*b_loads), "0", "the walk over the catalog's schemas listed none of them");
  error = t.QueryError("SELECT * FROM c.b.order");
  Check(Contains(error, "does not exist") && Contains(error, "orders\""),
        "a typo in an unloaded schema still loads that schema and hints from it: " + error);
  CheckEq(std::to_string(*b_loads), "1", "the lookup itself loaded b");
}

FED_TEST(CatalogMissIgnoresASchemaWhoseListingWouldFail) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  world.Remote("CREATE SCHEMA a; CREATE TABLE a.orders (i INTEGER)");
  auto a_loads = std::make_shared<int>(0);
  auto b_loads = std::make_shared<int>(0);
  world.discover = [a_loads, b_loads](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                                      optional_ptr<ClientContext>) {
    LazyOrders(catalog, state, "a", a_loads);
    catalog.GetOrCreateSchema(state, "b").SetLazyLoader([b_loads](ClientContext &, FederationSchema &) {
      (*b_loads)++;
      throw IOException("fedtest: the listing of b was refused");
    });
    catalog.GetOrCreateSchema(state, DEFAULT_SCHEMA);
  };
  AttachTest(t);
  CheckEq(t.Scalar("SELECT current_setting('catalog_error_max_schemas') > 0"), "true",
          "the engine's hint walk visits other schemas");
  CheckEq(t.Scalar("SELECT count(*) FROM c.a.orders"), "0", "a read loads a");
  auto error = t.QueryError("SELECT * FROM c.a.order");
  Check(Contains(error, "does not exist") && Contains(error, "orders\""),
        "the typo keeps its own error and hint instead of the unreferenced schema's listing failure: " + error);
  CheckEq(std::to_string(*b_loads), "0", "the schema whose listing would fail was never listed");
  error = t.QueryError("SELECT * FROM c.b.orders");
  Check(Contains(error, "the listing of b was refused"), "naming b still surfaces its listing failure: " + error);
  CheckEq(std::to_string(*b_loads), "1", "from the lookup that named it");
}
