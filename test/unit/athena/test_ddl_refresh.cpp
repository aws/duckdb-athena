// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "duckdb/catalog/catalog.hpp"
#include "engine/catalog.hpp"
#include "mock_athena.hpp"

using namespace fedtest;
using duckdb::FEDERATION_ATHENA_DEFAULT_CATALOG;
using std::string;

namespace {

const char *kRoutes[] = {"arrow", "duckdb_csv"};
const char ORDERS[] = "SELECT count(*) FROM ath.sales.orders";
const char EVENTS[] = "SELECT id FROM ath.ice.events";
const char CREATE_RECENT[] = "CREATE TABLE ath.sales.recent (id BIGINT)";
const char READ_RECENT[] = "SELECT id FROM ath.sales.recent";
const char VIEWS[] = "SELECT view_name FROM duckdb_views() WHERE database_name = 'ath' AND schema_name = 'sales'";

void AddIce(MockAthena &athena) {
  athena.AddTable("ice", Table("events", {{"id", "bigint"}}), "SELECT 7::BIGINT AS id");
}

void AddIceAndCold(MockAthena &athena) {
  AddIce(athena);
  athena.AddTable("cold", Table("t", {{"id", "bigint"}}), "SELECT 5::BIGINT AS id");
}

struct TwoLoadedDatabases : WritableWorkGroup {
  explicit TwoLoadedDatabases(const string &route_p, const std::function<void(MockAthena &)> &prepare = AddIce)
      : WritableWorkGroup(route_p, "", prepare) {
    CheckEq(t.Scalar(ORDERS), "3", What("the first database is loaded by a read"));
    CheckEq(t.Scalar(EVENTS), "7", What("and so is the second"));
    CheckEq(Reads(), "1 listings, 2 schema loads", What("after one listing and one load per database"));
  }

  void Ddl() {
    ExpectUpdateCountStatement(athena, "", "", ".csv", DUCKDB_COUNT_HEADER_ONLY_RESULTS);
    athena.csv_body = "\"Count\"\n";
    athena.rewrite_stream = [this](const string &, const string &) {
      return athena.StoreIpc("SELECT 0::BIGINT AS Count WHERE false");
    };
  }

  void AsRead() {
    ExpectUpdateCountStatement(athena, "DML", "SELECT", ".csv", "");
    athena.rewrite_stream = nullptr;
    athena.csv_body.clear();
  }

  string Run(const string &ddl) {
    Ddl();
    auto result = t.Query(ddl);
    AsRead();
    return result->HasError() ? result->GetError() : string();
  }

  void Appears(const string &name) {
    athena.AddTable("sales", Table(name, {{"id", "bigint"}}), "SELECT 9::BIGINT AS id");
  }

  string Reads() { return ListingReads(athena); }

  string Schemas() {
    return Joined(t.Rows("SELECT schema_name FROM duckdb_schemas() WHERE database_name = 'ath' ORDER BY 1"));
  }

  void CheckLazyAgain(const string &schema_name) {
    t.InTransaction([&](duckdb::ClientContext &context) {
      auto &schema = duckdb::Catalog::GetSchema(context, duckdb::Identifier("ath"), duckdb::Identifier(schema_name))
                         .Cast<duckdb::FederationSchema>();
      Check(schema.Lazy() && !schema.IsLoaded(), What(schema_name + " is lazy again with its loader"));
    });
  }
};

}

struct ListedCatalogWithSingleTableLookup {
  static FixtureOptions Options() {
    FixtureOptions options;
    options.large_catalog_settings = true;
    return options;
  }

  ListedCatalogWithSingleTableLookup() : t(Options()), athena(t) {
    WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, false);
    AddOrders(athena);
    athena.accept_writes = true;
    FastPolling(t);
    t.Query("SET GLOBAL athena_lazy_schema_listing = false");
    AttachAthena(t);
  }

  string Lookups() {
    return std::to_string(athena.Count("GetTableMetadata")) + " table lookups, " +
           std::to_string(athena.Count("ListTableMetadata")) + " schema loads";
  }

  FedTestDB t;
  MockAthena athena;
};

FED_TEST(DdlRefreshKeepsTheSingleTableLookupOfTheRefreshedDatabase) {
  ListedCatalogWithSingleTableLookup f;
  CheckEq(f.t.Scalar(ORDERS), "3", "a read on a catalog listed at ATTACH with single-table lookup on");
  CheckEq(f.Lookups(), "1 table lookups, 0 schema loads", "looks its table up on its own");
  ExpectUpdateCountStatement(f.athena, "", "", ".csv", DUCKDB_COUNT_HEADER_ONLY_RESULTS);
  f.athena.csv_body = "\"Count\"\n";
  CheckEq(f.t.Query(CREATE_RECENT)->HasError() ? f.t.Query(CREATE_RECENT)->GetError() : string(), "",
          "CREATE TABLE runs");
  ExpectUpdateCountStatement(f.athena, "DML", "SELECT", ".csv", "");
  f.athena.csv_body.clear();
  f.athena.AddTable("sales", Table("recent", {{"id", "bigint"}}), "SELECT 9::BIGINT AS id");
  CheckEq(f.t.Scalar(READ_RECENT), "9", "the new table reads after the DDL refreshed its database");
  CheckEq(f.Lookups(), "2 table lookups, 0 schema loads",
          "with one lookup of its own, not a listing of the database the DDL refreshed");
}

FED_TEST(DdlRefreshATableDdlKeepsTheOtherLoadedDatabaseLoaded) {
  for (const string route : kRoutes) {
    TwoLoadedDatabases f(route);
    f.Appears("recent");
    CheckEq(f.Run(CREATE_RECENT), "", f.What("CREATE TABLE runs"));
    CheckEq(f.Reads(), "1 listings, 2 schema loads", f.What("the DDL reads neither the listing nor a database"));
    f.CheckLazyAgain("sales");
    CheckEq(Tables(f.t, "sales"), "orders;recent", f.What("its database lists the new table at its next reference"));
    CheckEq(f.Reads(), "1 listings, 3 schema loads", f.What("at the cost of one load of that database"));
    CheckEq(f.t.Scalar(EVENTS), "7", f.What("the other database still reads"));
    CheckEq(f.t.Scalar(READ_RECENT), "9", f.What("and the new table reads"));
    CheckEq(f.Reads(), "1 listings, 3 schema loads", f.What("without another load"));
  }
}

FED_TEST(DdlRefreshADroppedTableLeavesOnlyItsDatabaseToBeReadAgain) {
  TwoLoadedDatabases f("arrow");
  f.athena.DropTable("sales", "orders");
  CheckEq(f.Run("DROP TABLE ath.sales.orders"), "", "DROP TABLE runs");
  CheckEq(f.Reads(), "1 listings, 2 schema loads", "the DDL reads nothing");
  CheckEq(f.t.Scalar(EVENTS), "7", "the other database reads");
  CheckEq(f.Reads(), "1 listings, 2 schema loads", "from its loaded listing");
  CheckEq(Tables(f.t, "sales"), "", "the dropped table is gone after one load of its database");
  CheckEq(f.Reads(), "1 listings, 3 schema loads", "and no other");
}

FED_TEST(DdlRefreshAnAlterTableRefreshesItsOwnDatabaseOnly) {
  TwoLoadedDatabases f("arrow");
  f.athena.databases[FEDERATION_ATHENA_DEFAULT_CATALOG]["sales"][0].columns.push_back({"z", "int"});
  f.athena.Gen("ALTER TABLE sales.orders ADD COLUMN z INTEGER");
  CheckEq(f.Run("ALTER TABLE ath.sales.orders ADD COLUMN z INTEGER"), "", "ALTER TABLE runs");
  CheckEq(f.Reads(), "1 listings, 2 schema loads", "the DDL reads neither the listing nor a database");
  CheckEq(f.t.Described("ath.sales.orders"), "id|BIGINT;name|VARCHAR;amount|DECIMAL(10,2);day|DATE;z|INTEGER",
          "the altered table shows its new column at the next bind");
  CheckEq(f.Reads(), "1 listings, 3 schema loads", "after one load of its database");
  CheckEq(f.t.Scalar(EVENTS), "7", "the other database still reads");
  CheckEq(f.Reads(), "1 listings, 3 schema loads", "without a load");
}

FED_TEST(DdlRefreshADdlInAnUnloadedDatabaseLeavesItLazy) {
  TwoLoadedDatabases f("arrow", AddIceAndCold);
  f.athena.AddTable("cold", Table("t2", {{"id", "bigint"}}), "SELECT 6::BIGINT AS id");
  CheckEq(f.Run("CREATE TABLE ath.cold.t2 (id BIGINT)"), "", "CREATE TABLE in a database never read runs");
  CheckEq(f.Reads(), "1 listings, 2 schema loads", "the DDL reads neither the listing nor a database");
  f.CheckLazyAgain("cold");
  CheckEq(Tables(f.t, "cold"), "t;t2", "the database lists both tables at its first reference");
  CheckEq(f.Reads(), "1 listings, 3 schema loads", "after one load of it");
  CheckEq(f.t.Scalar(ORDERS), "3", "the loaded databases still read");
  CheckEq(f.t.Scalar(EVENTS), "7", "both of them");
  CheckEq(f.Reads(), "1 listings, 3 schema loads", "without a load");
}

FED_TEST(DdlRefreshADdlInADatabaseTheListingLacksReReadsTheDatabaseNames) {
  TwoLoadedDatabases f("arrow");
  f.athena.AddTable("late", Table("t", {{"id", "bigint"}}), "SELECT 8::BIGINT AS id");
  CheckEq(f.Run("CREATE TABLE ath.late.t (id BIGINT)"), "", "CREATE TABLE in a database the listing lacks runs");
  CheckEq(f.Reads(), "2 listings, 2 schema loads", "it reads the database names once and no database");
  CheckEq(f.t.Scalar("SELECT id FROM ath.late.t"), "8", "the new database and its table read");
  CheckEq(f.Reads(), "2 listings, 3 schema loads", "after one load of the new database");
  CheckEq(f.t.Scalar(ORDERS), "3", "the loaded databases still read");
  CheckEq(f.t.Scalar(EVENTS), "7", "both of them");
  CheckEq(f.Reads(), "2 listings, 3 schema loads", "without a load");
}

FED_TEST(DdlRefreshAViewDdlRefreshesItsOwnDatabaseOnly) {
  TwoLoadedDatabases f("arrow");
  MockTable view;
  view.name = "recent_v";
  view.columns = {{"id", "bigint"}};
  view.table_type = "VIRTUAL_VIEW";
  f.athena.AddView("sales", view, "SELECT id FROM sales.orders WHERE id > 1");
  CheckEq(f.Run("CREATE VIEW ath.sales.recent_v AS SELECT id FROM ath.sales.orders WHERE id > 1"), "",
          "CREATE VIEW runs");
  CheckEq(f.Reads(), "1 listings, 2 schema loads", "the view DDL reads neither the listing nor a database");
  CheckEq(Joined(f.t.Rows(VIEWS)), "recent_v", "the view is listed at the next reference of its database");
  CheckEq(f.Reads(), "1 listings, 3 schema loads", "after one load of that database");
  CheckEq(f.t.Scalar(EVENTS), "7", "the other database still reads");
  CheckEq(f.Reads(), "1 listings, 3 schema loads", "without a load");
  f.athena.DropTable("sales", "recent_v");
  CheckEq(f.Run("DROP VIEW ath.sales.recent_v"), "", "DROP VIEW runs");
  CheckEq(f.Reads(), "1 listings, 3 schema loads", "and reads nothing");
  CheckEq(Joined(f.t.Rows(VIEWS)), "", "the view is gone after one load of its database");
  CheckEq(f.t.Scalar(EVENTS), "7", "the other database still reads");
  CheckEq(f.Reads(), "1 listings, 4 schema loads", "without a load");
}

FED_TEST(DdlRefreshARenamedTableShowsUnderItsNewName) {
  TwoLoadedDatabases f("arrow");
  f.athena.DropTable("sales", "orders");
  f.athena.AddTable(
      "sales",
      Table("orders_old", {{"id", "bigint"}, {"name", "string"}, {"amount", "decimal(10,2)"}, {"day", "date"}}),
      "SELECT * FROM sales.orders");
  CheckEq(f.Run("ALTER TABLE ath.sales.orders RENAME TO orders_old"), "", "RENAME TO runs");
  CheckEq(f.Reads(), "1 listings, 2 schema loads", "the DDL reads neither the listing nor a database");
  CheckEq(Tables(f.t, "sales"), "orders_old", "the table shows under its new name after one load of its database");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders_old"), "3", "and reads");
  CheckEq(f.t.Scalar(EVENTS), "7", "the other database still reads");
  CheckEq(f.Reads(), "1 listings, 3 schema loads", "without another load");
}

FED_TEST(DdlRefreshADdlInAVanishedDatabaseReReadsTheDatabaseNames) {
  TwoLoadedDatabases f("arrow");
  f.t.Query("SET catalog_error_max_schemas = 0");
  f.athena.databases[FEDERATION_ATHENA_DEFAULT_CATALOG].erase("ice");
  Check(Contains(f.t.QueryError("SELECT id FROM ath.ice.nope"), "schema \"ice\" does not exist"),
        "a miss in the database dropped behind the catalog finds it gone");
  CheckEq(f.Reads(), "1 listings, 2 schema loads",
          "after the read of the name on its own and the check of its database, no listing");
  AddIce(f.athena);
  f.athena.AddTable("ice", Table("t2", {{"id", "bigint"}}), "SELECT 6::BIGINT AS id");
  CheckEq(f.Run("CREATE TABLE ath.ice.t2 (id BIGINT)"), "", "a DDL in the database that came back runs");
  CheckEq(f.Reads(), "2 listings, 2 schema loads", "it reads the database names once and no database");
  CheckEq(f.t.Scalar("SELECT id FROM ath.ice.t2"), "6", "the database is back with its new table");
  CheckEq(f.t.Scalar(ORDERS), "3", "the loaded database still reads");
  CheckEq(f.Reads(), "2 listings, 3 schema loads", "after one load of the returned database alone");
}

FED_TEST(DdlRefreshADatabaseNamedMainCreatedAfterAttachIsListedByTheReRead) {
  for (const char *kind : {"schema", "unlisted", "vanished"}) {
    const string route = string(kind) + ": ";
    TwoLoadedDatabases f("arrow");
    f.t.Query("SET catalog_error_max_schemas = 0");
    string ddl = "CREATE SCHEMA ath.fresh";
    if (string(kind) == "schema") {
      f.athena.AddDatabase("fresh");
    } else if (string(kind) == "unlisted") {
      f.athena.AddTable("late", Table("t", {{"id", "bigint"}}), "SELECT 8::BIGINT AS id");
      ddl = "CREATE TABLE ath.late.t (id BIGINT)";
    } else {
      f.athena.databases[FEDERATION_ATHENA_DEFAULT_CATALOG].erase("ice");
      Check(Contains(f.t.QueryError("SELECT id FROM ath.ice.nope"), "schema \"ice\" does not exist"),
            route + "a miss in the dropped database finds it gone");
      AddIce(f.athena);
      f.athena.AddTable("ice", Table("t2", {{"id", "bigint"}}), "SELECT 6::BIGINT AS id");
      ddl = "CREATE TABLE ath.ice.t2 (id BIGINT)";
    }
    f.athena.AddTable("main", Table("t", {{"id", "bigint"}}), "SELECT 4::BIGINT AS id");
    CheckEq(f.Run(ddl), "", route + "the DDL that re-reads the database names runs");
    CheckEq(Tables(f.t, "main"), "t", route + "the database named main that appeared after ATTACH lists its table");
    CheckEq(f.t.Scalar("SELECT id FROM ath.main.t"), "4", route + "and reads");
    CheckEq(f.t.Scalar(ORDERS), "3", route + "the loaded database still reads");
  }
}

FED_TEST(DdlRefreshADroppedDatabaseNamedMainLeavesTheListingAtTheReRead) {
  TwoLoadedDatabases f("arrow", [](MockAthena &athena) {
    AddIce(athena);
    athena.AddTable("main", Table("t", {{"id", "bigint"}}), "SELECT 3::BIGINT AS id");
  });
  CheckEq(f.t.Scalar("SELECT id FROM ath.main.t"), "3", "a database named main is loaded by a read");
  f.athena.AddDatabase("first");
  CheckEq(f.Run("CREATE SCHEMA ath.first"), "", "a schema DDL runs while main exists");
  CheckEq(f.t.Scalar("SELECT id FROM ath.main.t"), "3", "the loaded database named main is kept");
  CheckEq(f.Reads(), "2 listings, 3 schema loads", "without a load");
  f.athena.databases[FEDERATION_ATHENA_DEFAULT_CATALOG].erase("main");
  f.athena.AddDatabase("fresh");
  CheckEq(f.Run("CREATE SCHEMA ath.fresh"), "", "a schema DDL runs after main was dropped behind the catalog");
  CheckEq(Tables(f.t, "main"), "", "the dropped database main lists no table any more");
  CheckEq(f.t.Scalar(EVENTS), "7", "the other loaded database still reads");
  CheckEq(f.Reads(), "3 listings, 3 schema loads",
          "after the two re-reads of the names; the scan filtered to the dropped database loads nothing, and the "
          "loaded databases are kept");
}

FED_TEST(DdlRefreshASchemaDdlReReadsTheDatabaseNamesAndKeepsLoadedDatabases) {
  TwoLoadedDatabases f("arrow");
  f.athena.AddDatabase("fresh");
  CheckEq(f.Run("CREATE SCHEMA ath.fresh"), "", "CREATE SCHEMA runs");
  CheckEq(f.Reads(), "2 listings, 2 schema loads", "it reads the database names once and no database");
  CheckEq(f.Schemas(), "fresh;ice;main;sales", "the new database is listed");
  CheckEq(f.t.Scalar(ORDERS), "3", "the loaded databases still read");
  CheckEq(f.t.Scalar(EVENTS), "7", "both of them");
  CheckEq(f.Reads(), "2 listings, 2 schema loads", "without a load");
  f.athena.databases[FEDERATION_ATHENA_DEFAULT_CATALOG].erase("fresh");
  CheckEq(f.Run("DROP SCHEMA ath.fresh"), "", "DROP SCHEMA runs");
  CheckEq(f.Schemas(), "ice;main;sales", "the dropped database leaves the listing");
  CheckEq(f.t.Scalar(EVENTS), "7", "the loaded databases still read");
  CheckEq(f.Reads(), "3 listings, 2 schema loads", "after one more read of the names and no load");
  CheckEq(f.Run("CREATE SCHEMA IF NOT EXISTS ath.sales"), "", "CREATE SCHEMA IF NOT EXISTS of a loaded database runs");
  f.CheckLazyAgain("sales");
  CheckEq(f.t.Scalar(EVENTS), "7", "the other loaded database still reads");
  CheckEq(f.Reads(), "4 listings, 2 schema loads", "after one more read of the names and no load");
}

FED_TEST(DdlRefreshASecondConnectionReadsTheNewTableAndKeepsItsLoadedDatabases) {
  TwoLoadedDatabases f("arrow");
  duckdb::Connection other(f.t.db);
  CheckEq(RowsOf(other, EVENTS), "7", "connection B reads the other database before the DDL");
  f.Appears("recent");
  CheckEq(f.Run(CREATE_RECENT), "", "connection A's DDL runs");
  f.CheckLazyAgain("sales");
  CheckEq(RowsOf(other,
                 "SELECT table_name FROM duckdb_tables() WHERE database_name = 'ath' AND schema_name = 'sales' "
                 "ORDER BY 1"),
          "orders;recent", "connection B lists the new table");
  CheckEq(RowsOf(other, READ_RECENT), "9", "and reads it");
  CheckEq(f.Reads(), "1 listings, 3 schema loads", "after one load of the DDL's database");
  CheckEq(RowsOf(other, EVENTS), "7", "and the other database");
  CheckEq(f.Reads(), "1 listings, 3 schema loads", "without a load");
}

FED_TEST(DdlRefreshAClearRequestedDuringTheDdlReadsTheWholeListing) {
  TwoLoadedDatabases f("arrow");
  duckdb::Connection other(f.t.db);
  bool cleared = false;
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
    if (op == "GetQueryExecution" && !cleared) {
      cleared = true;
      Check(!other.Query("CALL athena_clear_cache()")->HasError(), "another connection clears the cache mid-DDL");
    }
  };
  f.Appears("recent");
  CheckEq(f.Run(CREATE_RECENT), "", "the DDL runs");
  f.athena.on_rpc = nullptr;
  Check(cleared, "the clear was requested while the DDL ran");
  CheckEq(f.Reads(), "2 listings, 2 schema loads", "the DDL answers the clear with a whole listing");
  Check(f.athena.Count("GetWorkGroup") == 1, "without reading the workgroup");
  CheckEq(f.t.Scalar(EVENTS), "7", "the other database reads");
  CheckEq(f.t.Scalar(READ_RECENT), "9", "and the new table");
  CheckEq(f.Reads(), "2 listings, 4 schema loads", "every database is read again at its next use, as a clear asks");
}

FED_TEST(DdlRefreshStatementsOverTheOtherDatabaseReadNothingAgain) {
  TwoLoadedDatabases f("arrow");
  f.Appears("recent");
  CheckEq(f.Run(CREATE_RECENT), "", "the DDL runs");
  f.CheckLazyAgain("sales");
  CheckEq(f.t.Described("ath.ice.events"), "id|BIGINT", "DESCRIBE answers");
  f.t.Query("PREPARE events AS SELECT id FROM ath.ice.events WHERE id = $1");
  CheckEq(f.t.Scalar("EXECUTE events(7)"), "7", "EXECUTE answers");
  CheckEq(f.t.Scalar("EXECUTE events(7)"), "7", "and again");
  Check(!f.t.Query(string("EXPLAIN ") + EVENTS)->HasError(), "EXPLAIN answers");
  CheckEq(f.t.Scalar(EVENTS), "7", "a read answers");
  f.t.Query("SET athena_poll_ms = 2");
  CheckEq(f.t.Scalar(EVENTS), "7", "and again after a SET");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.ice.events a JOIN ath.ice.events b ON a.id = b.id"), "1",
          "two scans of one fragment answer");
  CheckEq(f.Reads(), "1 listings, 2 schema loads", "none of them reads the listing or the database again");
}

FED_TEST(DdlRefreshBindingTheNewTableLoadsItsDatabaseAlone) {
  for (const char *bind : {"DESCRIBE ath.sales.recent", "EXPLAIN SELECT id FROM ath.sales.recent",
                           "PREPARE recent AS SELECT id FROM ath.sales.recent"}) {
    TwoLoadedDatabases f("arrow");
    f.Appears("recent");
    CheckEq(f.Run(CREATE_RECENT), "", "the DDL runs");
    f.CheckLazyAgain("sales");
    const auto submitted = f.Submitted();
    Check(!f.t.Query(bind)->HasError(), string(bind) + " binds");
    Check(f.Submitted() == submitted, string(bind) + " submits nothing");
    CheckEq(f.Reads(), "1 listings, 3 schema loads", string(bind) + " loads the DDL's database alone");
    CheckEq(f.t.Scalar(EVENTS), "7", "the other database reads");
    CheckEq(f.Reads(), "1 listings, 3 schema loads", "without a load");
  }
}
