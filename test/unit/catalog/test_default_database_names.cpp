// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "test_source.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

struct DefaultNames {
  FedTestDB t;
  TestWorld world;

  DefaultNames() {
    world.Install(t);
    world.Remote("CREATE SCHEMA sales");
    world.Remote(
        "CREATE TABLE sales.orders (id INTEGER, orders STRUCT(id INTEGER), "
        "main STRUCT(orders STRUCT(id INTEGER)), "
        "c STRUCT(orders STRUCT(id INTEGER), nested STRUCT(orders STRUCT(id INTEGER))))");
    world.Remote(
        "INSERT INTO sales.orders VALUES "
        "(1, {'id': 7}, {'orders': {'id': 9}}, {'orders': {'id': 13}, 'nested': {'orders': {'id': 17}}})");
    world.Remote("CREATE TABLE sales.structs AS SELECT * FROM sales.orders");
    world.Remote("CREATE TABLE sales.regions (id INTEGER)");
    world.Remote("INSERT INTO sales.regions VALUES (1)");
    world.default_schema = "sales";
    world.discover = [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                        optional_ptr<ClientContext>) {
      AddTable(catalog, state,
               TableSpec{"sales", "orders",
                         "id INTEGER, orders STRUCT(id INTEGER), main STRUCT(orders STRUCT(id INTEGER)), "
                         "c STRUCT(orders STRUCT(id INTEGER), nested STRUCT(orders STRUCT(id INTEGER)))",
                         optional_idx(1)});
      AddTable(catalog, state,
               TableSpec{"sales", "structs",
                         "id INTEGER, orders STRUCT(id INTEGER), main STRUCT(orders STRUCT(id INTEGER)), "
                         "c STRUCT(orders STRUCT(id INTEGER), nested STRUCT(orders STRUCT(id INTEGER)))",
                         optional_idx(1)});
      AddTable(catalog, state, TableSpec{"sales", "regions", "id INTEGER", optional_idx(1)});
    };
    AttachTest(t);
  }

  void Both(const string &sql, const string &expected, bool ships_whole = true) {
    NoPushdown(t);
    CheckEq(Joined(t.Rows(sql)), expected, "local: " + sql);
    Pushdown(t);
    const auto fragments = world.Fragments().size();
    CheckEq(Joined(t.Rows(sql)), expected, "pushed: " + sql);
    if (ships_whole) {
      Check(world.Fragments().size() == fragments + 1, "the complete query ships: " + sql);
    }
  }

  void RealMain() {
    t.Query("DETACH c");
    world.Remote("CREATE TABLE main.orders (id INTEGER)");
    world.Remote("INSERT INTO main.orders VALUES (11)");
    ExtendDiscover(world, [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state) {
      AddTable(catalog, state, TableSpec{"main", "orders", "id INTEGER", optional_idx(1)});
    });
    AttachTest(t);
  }
};

}

FED_TEST(DefaultDatabaseNamesPreserveStructAndAliasReferences) {
  DefaultNames f;
  for (const char *table : {"c.orders", "c.sales.orders", "c.main.orders"}) {
    f.Both("SELECT main.orders.id FROM " + string(table), "9");
    f.Both("SELECT main.orders.id FROM " + string(table) + " AS main", "7");
  }
  f.Both("SELECT main.orders.id FROM (SELECT * FROM c.orders) AS main", "7");
  f.Both("SELECT (SELECT main.orders.id FROM c.sales.orders AS main) FROM c.orders", "7");
  f.Both("WITH q AS (SELECT count(*) FROM c.orders) SELECT main.orders.id FROM c.sales.orders AS main", "7");
}

FED_TEST(DefaultDatabaseNamesPreserveRealMainAcrossScopes) {
  DefaultNames f;
  f.RealMain();
  f.Both("SELECT main.orders.id FROM c.main.orders", "11");
  f.Both("SELECT main.orders.id FROM c.main.orders, (SELECT id FROM c.orders) s", "11");
  f.Both("SELECT main.orders.id FROM c.main.orders, c.orders AS s", "11");
  f.Both("SELECT main.orders.id, (SELECT id FROM c.orders), main.orders.id FROM c.main.orders", "11|1|11");
  f.Both("WITH s AS (SELECT id FROM c.orders) SELECT main.orders.id FROM c.main.orders, s", "11");
}

FED_TEST(DefaultDatabaseNamesPreserveCorrelatedMainReferences) {
  DefaultNames f;
  f.RealMain();
  f.Both("SELECT main.orders.id, (SELECT main.orders.id + id FROM c.regions) FROM c.main.orders", "11|12", false);
  f.Both(
      "SELECT main.orders.id, (SELECT main.orders.id FROM "
      "(SELECT {'id': 8} AS orders) AS main) FROM c.main.orders",
      "11|8");
  f.Both(
      "SELECT main.orders.id, (SELECT main.orders.id FROM "
      "(SELECT {'orders': {'id': 8}} AS main) s) FROM c.main.orders",
      "11|8");
}

FED_TEST(DefaultDatabaseNamesPreserveWritePredicatesAndValues) {
  DefaultNames f;
  CheckEq(f.t.Scalar("UPDATE c.orders SET id = 2 WHERE main.orders.id = 9"), "1",
          "a nested STRUCT field remains the write predicate");
  CheckEq(f.t.Scalar("SELECT id FROM c.orders"), "2", "the matching row was updated");
  CheckEq(f.t.Scalar("INSERT INTO c.regions SELECT main.orders.id FROM c.orders"), "1",
          "a nested STRUCT field remains the inserted value");
  CheckEq(Joined(f.t.Rows("SELECT id FROM c.regions ORDER BY id")), "1;9", "the inserted field is not the scalar id");
}

FED_TEST(DefaultDatabaseNamesPreserveCatalogNamedStructs) {
  DefaultNames f;
  for (const char *table : {"c.structs", "c.sales.structs", "c.main.structs"}) {
    f.Both("SELECT c.orders.id FROM " + string(table), "13", false);
    f.Both("SELECT c.nested.orders.id FROM " + string(table), "17", false);
    f.Both("SELECT c.orders.id FROM " + string(table) + " AS s", "13", false);
    f.Both("SELECT c.orders.id FROM " + string(table) + " AS c", "7", false);
    f.Both("SELECT s.c.orders.id FROM " + string(table) + " AS s", "13");
  }
  f.Both("SELECT c.nested.orders.id FROM c.structs AS s", "17", false);
  f.Both("SELECT c.sales.structs.id FROM c.structs", "1", false);
  f.Both("SELECT \"C\".orders.id FROM c.structs", "13", false);
  f.Both("SELECT c.orders.id FROM (SELECT * FROM c.structs) AS s", "13", false);
  f.Both("SELECT (SELECT c.orders.id FROM c.structs) FROM c.regions", "13", false);
  f.Both("SELECT (SELECT c.orders.id + id FROM c.regions) FROM c.structs", "14", false);
  f.Both("WITH q AS (SELECT c.orders.id AS id FROM c.structs) SELECT id FROM q", "13", false);
  f.Both("SELECT id FROM c.structs WHERE c.orders.id = 13 ORDER BY c.orders.id", "1", false);
  f.t.Query("USE c.sales");
  f.Both("SELECT c.orders.id FROM structs", "13", false);
  f.t.Query("PREPARE catalog_struct AS SELECT c.orders.id FROM structs");
  CheckEq(f.t.Scalar("EXECUTE catalog_struct"), "13", "prepared STRUCT binding is preserved");
}

FED_TEST(DefaultDatabaseNamesRefuseUnsafeStructWritesBeforeShipping) {
  DefaultNames f;
  for (const auto &sql : {
           "UPDATE c.structs SET id = c.orders.id",
           "UPDATE c.structs SET id = 2 WHERE c.orders.id = 7",
           "INSERT INTO c.regions SELECT c.orders.id FROM c.structs",
           "DELETE FROM c.structs WHERE c.orders.id = 7",
           "CREATE TABLE c.sales.struct_copy AS SELECT c.orders.id FROM c.structs",
           "CREATE VIEW c.sales.struct_view AS SELECT c.orders.id FROM c.structs",
           "MERGE INTO c.structs USING c.regions AS r ON c.orders.id = r.id "
           "WHEN MATCHED THEN UPDATE SET id = 2",
       }) {
    const auto shipped = f.world.Shipped().size();
    const auto error = f.t.QueryError(sql);
    Check(Contains(error, "cannot run on catalog"), string(sql) + ": " + error);
    Check(f.world.Shipped().size() == shipped, "an unsafe write never reaches the source");
    CheckEq(f.t.Scalar("SELECT id FROM c.structs"), "1", "the original row is unchanged");
    CheckEq(f.t.Scalar("SELECT count(*) FROM c.regions"), "1", "no row was inserted");
  }
  CheckEq(f.t.Scalar("UPDATE c.structs AS s SET id = s.c.orders.id"), "1", "an explicit alias can update");
  CheckEq(f.t.Scalar("SELECT id FROM c.structs"), "13", "the intended STRUCT value was written");
  CheckEq(f.t.Scalar("INSERT INTO c.regions SELECT s.c.orders.id FROM c.structs AS s"), "1",
          "an explicit alias can insert");
  CheckEq(Joined(f.t.Rows("SELECT id FROM c.regions ORDER BY id")), "1;13", "the intended STRUCT value was inserted");
}
