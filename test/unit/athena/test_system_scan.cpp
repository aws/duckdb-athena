// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "mock_athena.hpp"

using namespace fedtest;
using std::string;

namespace {

void AddViewAndStock(MockAthena &athena) {
  MockTable view = Table("orders_view", {{"id", "bigint"}});
  view.table_type = "VIRTUAL_VIEW";
  athena.AddView("sales", view, "SELECT id FROM sales.orders");
  athena.AddTable("stock", Table("items", {{"id", "bigint"}}), "SELECT 1::BIGINT AS id");
}

string Loads(TwoCatalogs &f) { return std::to_string(f.athena.Count("ListTableMetadata")); }

string GetDatabases(TwoCatalogs &f) { return std::to_string(f.athena.Count("GetDatabase")); }

string Rows(TwoCatalogs &f, const string &sql) { return RowsOf(f.t.con, sql); }

const char ALL_SIX[] =
    "a.sales.orders;a.sales.orders_view;a.stock.items;b.sales.orders;b.sales.orders_view;b.stock.items";

}

FED_TEST(SystemScanShowTablesFromOneNamespaceLoadsThatNamespaceAlone) {
  TwoCatalogs f(AddViewAndStock);
  CheckEq(Rows(f, "SHOW TABLES FROM b.sales"), "orders;orders_view", "SHOW TABLES FROM a namespace lists it");
  CheckEq(Loads(f), "1", "and lists only that namespace at the service");
}

FED_TEST(SystemScanBareShowTablesFromUnderUseLoadsThatNamespaceAlone) {
  TwoCatalogs f(AddViewAndStock);
  f.t.Query("USE b");
  CheckEq(Rows(f, "SHOW TABLES FROM stock"), "items", "SHOW TABLES FROM a bare namespace under USE lists it");
  CheckEq(Loads(f), "1", "from one listing call");
}

FED_TEST(SystemScanDuckdbTablesFilteredToOneNamespaceLoadsItAlone) {
  TwoCatalogs f(AddViewAndStock);
  CheckEq(Rows(f, "SELECT table_name FROM duckdb_tables() WHERE database_name = 'b' AND schema_name = 'stock'"),
          "items", "duckdb_tables() filtered to one namespace lists its tables");
  CheckEq(Loads(f), "1", "from one listing call");
}

FED_TEST(SystemScanInformationSchemaFilteredToOneNamespaceLoadsItAlone) {
  TwoCatalogs f(AddViewAndStock);
  CheckEq(Rows(f,
               "SELECT table_name FROM information_schema.tables WHERE table_catalog = 'b' AND table_schema = 'sales' "
               "ORDER BY 1"),
          "orders;orders_view", "information_schema.tables filtered to one namespace lists it");
  CheckEq(Loads(f), "1", "from one listing call");
}

FED_TEST(SystemScanShowTablesUnderUseLoadsTheSearchPathNamespaceAlone) {
  TwoCatalogs f(AddViewAndStock);
  f.t.Query("USE b.stock");
  CheckEq(Rows(f, "SHOW TABLES"), "items", "SHOW TABLES under USE lists the namespace in the search path");
  CheckEq(Loads(f), "1", "from one listing call");
}

FED_TEST(SystemScanDuckdbColumnsFilteredToOneTableLoadsItsNamespaceAlone) {
  TwoCatalogs f(AddViewAndStock);
  CheckEq(Rows(f,
               "SELECT column_name FROM duckdb_columns() WHERE database_name = 'b' AND schema_name = 'sales' AND "
               "table_name = 'orders' ORDER BY column_index"),
          "id;name;amount;day", "duckdb_columns() filtered to one table lists its columns");
  CheckEq(Loads(f), "1", "from one listing call of the table's namespace");
}

FED_TEST(SystemScanDuckdbViewsFilteredToOneNamespaceLoadsItAlone) {
  TwoCatalogs f(AddViewAndStock);
  CheckEq(Rows(f, "SELECT view_name FROM duckdb_views() WHERE database_name = 'b' AND schema_name = 'sales'"),
          "orders_view", "duckdb_views() filtered to one namespace lists its views");
  CheckEq(Loads(f), "1", "from one listing call");
}

FED_TEST(SystemScanANamespaceNotYetListedIsResolvedByOneListingReReadPerCatalog) {
  TwoCatalogs f(AddViewAndStock);
  f.athena.AddTable("scratch", Table("t", {{"id", "bigint"}}), "SELECT 7::BIGINT AS id");
  CheckEq(Rows(f, "SELECT table_name FROM duckdb_tables() WHERE database_name = 'b' AND schema_name = 'scratch'"), "t",
          "a filter naming a namespace created after ATTACH lists its table");
  CheckEq(f.Listings(), "3", "after one listing re-read of that catalog, as a statement naming the namespace costs");
  CheckEq(GetDatabases(f), "0", "and no GetDatabase call, since the catalog listed at ATTACH");
  CheckEq(Loads(f), "1", "and one listing call for that namespace alone");
  CheckEq(Rows(f, "SELECT database_name FROM duckdb_tables() WHERE schema_name = 'scratch' ORDER BY 1"), "a;b",
          "a namespace name without its catalog is resolved in each catalog that does not list it");
  CheckEq(f.Listings(), "4", "with one listing re-read of the other catalog");
  CheckEq(Loads(f), "2", "listing the namespace it admitted");
  f.athena.AddTable("late", Table("u", {{"id", "bigint"}}), "SELECT 8::BIGINT AS id");
  CheckEq(Rows(f, "SELECT table_name FROM duckdb_tables() WHERE database_name = 'a' AND schema_name = 'LATE'"), "",
          "an exact filter in another case lists nothing, as the engine's filter would");
  CheckEq(f.Listings(), "5", "after one listing re-read, which admits the namespace as the service spells it");
  CheckEq(Rows(f, "SELECT schema_name FROM duckdb_schemas() WHERE database_name = 'a' AND schema_name = 'late'"),
          "late", "so the namespace is listed as the service spells it");
  CheckEq(Rows(f, "SELECT table_name FROM duckdb_tables() WHERE database_name = 'a' AND lower(schema_name) = 'late'"),
          "u", "and a case-folded filter lists its table");
  CheckEq(f.Listings(), "5", "without another re-read");
  CheckEq(GetDatabases(f), "0", "and never a GetDatabase call");
}

FED_TEST(SystemScanAVanishedNamespaceCostsOneListingReRead) {
  TwoCatalogs f(AddViewAndStock);
  f.athena.databases[duckdb::FEDERATION_ATHENA_DEFAULT_CATALOG].erase("stock");
  Check(!f.t.QueryError("SELECT * FROM b.stock.items").empty(), "a read of a namespace dropped at the service fails");
  const auto listings = std::stoi(f.Listings());
  const char *stock = "SELECT table_name FROM duckdb_tables() WHERE database_name = 'b' AND schema_name = 'stock'";
  CheckEq(Rows(f, stock), "", "a filter naming the vanished namespace lists nothing");
  CheckEq(f.Listings(), std::to_string(listings + 1), "after one listing re-read that confirms the drop");
  f.athena.AddTable("stock", Table("items", {{"id", "bigint"}}), "SELECT 2::BIGINT AS id");
  CheckEq(Rows(f, stock), "items", "once the database exists again the same filter admits and lists it");
  CheckEq(f.Listings(), std::to_string(listings + 2), "through one more listing re-read");
  CheckEq(GetDatabases(f), "0", "and no GetDatabase call, since the catalog listed at ATTACH");
}

FED_TEST(SystemScanAFilterOnALocalCatalogLoadsNoNamespace) {
  TwoCatalogs f(AddViewAndStock);
  f.t.Query("CREATE TABLE memory.main.local_rows (id INTEGER)");
  CheckEq(Rows(f, "SELECT table_name FROM duckdb_tables() WHERE database_name = 'memory'"), "local_rows",
          "a listing filtered to the local catalog lists its table");
  CheckEq(Loads(f), "0", "without listing any Athena namespace");
}

FED_TEST(SystemScanShowAllTablesLoadsEveryNamespaceAndListsEverything) {
  TwoCatalogs f(AddViewAndStock);
  CheckEq(Rows(f,
               "SELECT database || '.' || schema || '.' || name FROM (SHOW ALL TABLES) WHERE database IN ('a', 'b') "
               "ORDER BY 1"),
          ALL_SIX, "SHOW ALL TABLES lists every table and view of both catalogs");
  CheckEq(Loads(f), "4", "listing every namespace");
}

FED_TEST(SystemScanAParameterInTheFilterIsHonouredAtEachExecute) {
  TwoCatalogs f(AddViewAndStock);
  f.t.Query(
      "PREPARE by_name AS SELECT table_name FROM duckdb_tables() WHERE database_name = 'b' AND schema_name = $1 "
      "ORDER BY 1");
  CheckEq(Rows(f, "EXECUTE by_name('stock')"), "items", "a prepared listing with a parameter answers");
  CheckEq(Loads(f), "1", "listing the namespace the bound value names, since the value is known when the scan starts");
  CheckEq(Rows(f, "EXECUTE by_name('sales')"), "orders", "the next EXECUTE answers for another name");
  CheckEq(Loads(f), "2", "listing that namespace alone");
  CheckEq(Rows(f, "EXECUTE by_name('nope')"), "", "a name no catalog lists answers nothing");
  CheckEq(f.Listings(), "3", "after one listing re-read, as for a literal");
  CheckEq(Loads(f), "2", "listing nothing more");
  f.athena.AddTable("late", Table("u", {{"id", "bigint"}}), "SELECT 8::BIGINT AS id");
  CheckEq(Rows(f, "EXECUTE by_name('late')"), "u",
          "a namespace created after ATTACH is admitted through the bound name");
  CheckEq(f.Listings(), "4", "by one listing re-read");
  CheckEq(Loads(f), "3", "and listed alone");
  f.t.Query("EXPLAIN SELECT * FROM b.sales.orders");
  f.athena.AddTable("later", Table("v", {{"id", "bigint"}}), "SELECT 9::BIGINT AS id");
  CheckEq(Rows(f, "EXECUTE by_name('later')"), "v",
          "and again after an Athena bind made the session rebind prepared plans");
  CheckEq(f.Listings(), "5", "by one listing re-read, whatever the session did before");
  CheckEq(GetDatabases(f), "0", "and never a GetDatabase call, since the catalog listed at ATTACH");
}

FED_TEST(SystemScanConstraintAndTriggerListingsFilteredToOneNamespaceLoadItAlone) {
  for (const char *sql :
       {"SELECT count(*) FROM duckdb_constraints() WHERE database_name = 'b' AND schema_name = 'stock'",
        "SELECT count(*) FROM duckdb_triggers() WHERE database_name = 'b' AND schema_name = 'stock'",
        "SELECT count(*) FROM information_schema.table_constraints WHERE table_catalog = 'b' AND table_schema = "
        "'stock'",
        "SELECT count(*) FROM information_schema.key_column_usage WHERE table_catalog = 'b' AND table_schema = 'stock'",
        "SELECT count(*) FROM information_schema.check_constraints WHERE constraint_catalog = 'b' AND "
        "constraint_schema = 'stock'"}) {
    TwoCatalogs f(AddViewAndStock);
    CheckEq(Rows(f, sql), "0", string("a constraint listing filtered to one namespace answers: ") + sql);
    CheckEq(Loads(f), "1", string("after listing that namespace alone: ") + sql);
  }
  TwoCatalogs f(AddViewAndStock);
  CheckEq(Rows(f,
               "SELECT count(*) FROM information_schema.referential_constraints WHERE constraint_catalog = 'b' AND "
               "constraint_schema = 'stock'"),
          "0", "referential_constraints filtered to one namespace answers");
  CheckEq(Loads(f), "4",
          "after walking every namespace once: the view joins two constraint scans and only the one the filter names "
          "is pruned, the other carries no namespace conjunct");
}

FED_TEST(SystemScanReservedAndImpossibleNamesAreNotLookedUp) {
  TwoCatalogs f(AddViewAndStock);
  for (const char *name : {"'pg_catalog'", "'information_schema'", "repeat('x', 129)", "repeat('x', 300)"}) {
    CheckEq(Rows(f, string("SELECT table_name FROM duckdb_tables() WHERE schema_name = ") + name), "",
            string("a name no Athena namespace can carry lists nothing: ") + name);
  }
  CheckEq(GetDatabases(f), "0", "without a GetDatabase call");
  CheckEq(f.Listings(), "2", "or a listing re-read");
  CheckEq(Rows(f, "SELECT table_name FROM duckdb_tables() WHERE schema_name = 'temp'"), "",
          "any other name, the engine's temp schema included, lists nothing");
  CheckEq(f.Listings(), "4",
          "after one listing re-read per catalog: the guard covers the engine's two generated schemas alone");
}

FED_TEST(SystemScanAHiddenCatalogIsNotProbed) {
  TwoCatalogs f(AddViewAndStock);
  f.athena.workgroups["third"] = f.athena.workgroups["primary"];
  f.t.Query("ATTACH 'athena://us-east-1/third' AS h (TYPE athena, hidden true)");
  CheckEq(Rows(f, "SELECT database_name FROM duckdb_tables() WHERE schema_name = 'stock' ORDER BY 1"), "a;b",
          "a hidden catalog's namespaces are not listed, as the engine never lists them");
  CheckEq(Loads(f), "2", "and not loaded");
  CheckEq(Rows(f, "SELECT table_name FROM duckdb_tables() WHERE schema_name = 'nope'"), "", "a missing name");
  CheckEq(f.Listings(), "5",
          "is looked up in the two visible catalogs only, one listing re-read each after the three ATTACH listings");
}

FED_TEST(SystemScanACompoundS3TablesNamespaceCreatedAfterAttachIsAdmittedByAListingReRead) {
  FedTestDB t;
  MockAthena athena(t);
  AddS3TablesGoodsBucket(athena);
  AddOrders(athena);
  FastPolling(t);
  t.Query("SET catalog_error_max_schemas = 0");
  t.Query("CALL enable_logging('athena')");
  AttachAthena(t, "S3Tables '*'");
  athena.AddTable("tour2", Table("late", {{"id", "bigint"}}), "SELECT 4::BIGINT AS id", "s3tablescatalog/goods",
                  "s3tablescatalog/goods");
  const auto listings = athena.Count("ListDatabases");
  CheckEq(RowsOf(t.con,
                 "SELECT table_name FROM duckdb_tables() WHERE database_name = 'ath' AND schema_name = "
                 "'s3tablescatalog/goods.tour2'"),
          "late", "a namespace created in a listed table bucket after ATTACH is admitted by its compound name");
  Check(athena.Count("GetDatabase") == 0, "without a GetDatabase call, since a catalog with S3Tables lists at ATTACH");
  Check(athena.Count("ListDatabases") > listings,
        "through a listing re-read: " + std::to_string(athena.Count("ListDatabases")));
  CheckEq(RowsOf(t.con,
                 "SELECT schema_name FROM duckdb_schemas() WHERE database_name = 'ath' AND schema_name = "
                 "'s3tablescatalog/goods.tour2'"),
          "s3tablescatalog/goods.tour2", "the namespace is admitted under its compound name");
}

FED_TEST(SystemScanAFilterWithoutNamespaceColumnsWalksEveryNamespace) {
  TwoCatalogs f(AddViewAndStock);
  CheckEq(Rows(f, "SELECT table_name FROM duckdb_tables() WHERE table_name = 'items'"), "items;items",
          "a listing filtered on the table name alone answers");
  CheckEq(Loads(f), "4", "after listing every namespace");
}

FED_TEST(SystemScanOrAndLikeFiltersLoadTheNamespacesTheyAccept) {
  TwoCatalogs f(AddViewAndStock);
  CheckEq(Rows(f,
               "SELECT table_name FROM duckdb_tables() WHERE database_name = 'b' AND (schema_name = 'sales' OR "
               "schema_name = 'stock') ORDER BY 1"),
          "items;orders", "an OR across two namespaces lists both");
  CheckEq(Loads(f), "2", "listing those two alone");
  CheckEq(Rows(f, "SELECT table_name FROM duckdb_tables() WHERE schema_name LIKE 'sto%' ORDER BY 1"), "items;items",
          "a LIKE lists the namespaces it matches in both catalogs");
  CheckEq(Loads(f), "3", "listing the one not yet listed");
}

FED_TEST(SystemScanTwoConnectionsPruneTheirOwnListings) {
  TwoCatalogs f(AddViewAndStock);
  duckdb::Connection other(f.t.db);
  CheckEq(Rows(f, "SHOW TABLES FROM a.sales"), "orders;orders_view", "the first connection lists one namespace");
  CheckEq(RowsOf(other, "SHOW TABLES FROM b.stock"), "items", "the second connection lists another");
  CheckEq(Loads(f), "2", "each listing only its own");
}

FED_TEST(SystemScanStatementLifecycleLoadsOnlyWhenAListingRuns) {
  TwoCatalogs f(AddViewAndStock);
  const char *stock = "SELECT table_name FROM duckdb_tables() WHERE database_name = 'b' AND schema_name = 'stock'";
  f.t.Query(string("PREPARE stock_listing AS ") + stock);
  CheckEq(Loads(f), "0", "PREPARE plans the listing without running it");
  CheckEq(Rows(f, "EXECUTE stock_listing"), "items", "EXECUTE lists the namespace");
  CheckEq(Rows(f, "EXECUTE stock_listing"), "items", "and again");
  CheckEq(Loads(f), "1", "from one listing call");
  f.t.Query("CALL athena_clear_cache()");
  CheckEq(Rows(f, "EXECUTE stock_listing"), "items", "EXECUTE after a cache refresh lists the namespace again");
  CheckEq(Loads(f), "2", "with one more listing call for that namespace alone");
  const auto listings = f.Listings();
  CheckEq(Rows(f, string("DESCRIBE ") + stock), "table_name|VARCHAR|YES|NULL|NULL|NULL", "DESCRIBE binds the listing");
  Check(!f.t.Rows(string("EXPLAIN ") + stock).empty(), "EXPLAIN plans it");
  CheckEq(Loads(f), "2", "neither lists anything");
  CheckEq(f.Listings(), listings, "and neither reads a listing");
  f.t.Query("USE a.stock");
  CheckEq(Rows(f, "SHOW TABLES"), "items", "SHOW TABLES follows USE");
  f.t.Query("USE a.sales");
  CheckEq(Rows(f, "SHOW TABLES"), "orders;orders_view", "and follows the next USE");
  CheckEq(Loads(f), "4", "listing each namespace once as it is shown");
  CheckEq(Rows(f,
               "SELECT table_name FROM duckdb_tables() WHERE database_name = 'b' AND schema_name = 'sales' UNION ALL "
               "SELECT table_name FROM duckdb_tables() WHERE database_name = 'b' AND schema_name = 'stock' ORDER BY 1"),
          "items;orders", "two listings in one statement each list their own namespace");
  CheckEq(Loads(f), "5", "listing the one not yet listed");
}

FED_TEST(SystemScanAPreparedListingFollowsTheSearchPathOfEachExecute) {
  TwoCatalogs f(AddViewAndStock);
  f.t.Query(
      "PREPARE shown AS SELECT table_name FROM duckdb_tables() WHERE in_search_path(database_name, schema_name) "
      "ORDER BY 1");
  f.t.Query("USE a.stock");
  CheckEq(Rows(f, "EXECUTE shown"), "items", "EXECUTE lists the namespace in the search path at that time");
  f.t.Query("USE a.sales");
  CheckEq(Rows(f, "EXECUTE shown"), "orders", "and the next EXECUTE follows the search path set since");
  CheckEq(Loads(f), "2", "listing each namespace once");
  f.t.Query(
      "PREPARE scratch_like AS SELECT table_name FROM duckdb_tables() WHERE database_name = 'b' AND schema_name "
      "LIKE 'scr%'");
  CheckEq(Rows(f, "EXECUTE scratch_like"), "", "nothing matches before the namespace exists");
  f.athena.AddTable("scratch", Table("t", {{"id", "bigint"}}), "SELECT 7::BIGINT AS id");
  CheckEq(f.t.Scalar("SELECT id FROM b.scratch.t"), "7", "a read admits a namespace created after PREPARE");
  CheckEq(Rows(f, "EXECUTE scratch_like"), "t", "and the next EXECUTE lists it");
}

FED_TEST(SystemScanAMissingNameCostsOneListingReReadPerCatalogAndStatement) {
  TwoCatalogs f(AddViewAndStock);
  CheckEq(Rows(f, "SELECT database_name FROM duckdb_tables() WHERE schema_name = 'stock' ORDER BY 1"), "a;b",
          "a schema name without a catalog lists the namespace of every catalog that has it");
  CheckEq(Loads(f), "2", "listing those two alone");
  CheckEq(f.Listings(), "2", "without re-reading a listing for a listed name");
  CheckEq(Rows(f, "SELECT table_name FROM duckdb_tables() WHERE schema_name = 'nope'"), "",
          "a name no catalog lists returns nothing");
  CheckEq(f.Listings(), "4", "after one listing re-read per catalog");
  CheckEq(Rows(f, "SELECT table_name FROM duckdb_tables() WHERE schema_name = 'nope'"), "", "and again");
  CheckEq(f.Listings(), "6", "re-reading again, since a miss is not kept across statements");
  CheckEq(Loads(f), "2", "listing no namespace");
  CheckEq(Rows(f, "SELECT table_name FROM duckdb_tables() WHERE schema_name = ''"), "", "an empty name lists nothing");
  CheckEq(f.Listings(), "6", "and is not looked up, since no namespace has an empty name");
  CheckEq(GetDatabases(f), "0", "and no GetDatabase call, since the catalogs listed at ATTACH");
}

FED_TEST(SystemScanAPreparedListingSeesACatalogAttachedLater) {
  TwoCatalogs f(AddViewAndStock);
  f.t.Query(
      "PREPARE stock_catalogs AS SELECT database_name FROM duckdb_tables() WHERE schema_name = 'stock' ORDER BY 1");
  CheckEq(Rows(f, "EXECUTE stock_catalogs"), "a;b", "EXECUTE lists the catalogs attached at that time");
  f.athena.workgroups["third"] = f.athena.workgroups["primary"];
  f.t.Query("ATTACH 'athena://us-east-1/third' AS c (TYPE athena)");
  CheckEq(Rows(f, "EXECUTE stock_catalogs"), "a;b;c", "and a catalog attached after PREPARE on the next EXECUTE");
  CheckEq(Loads(f), "3", "listing the namespace of each catalog once");
}

FED_TEST(SystemScanOidAndColumnToColumnFiltersPrune) {
  TwoCatalogs f(AddViewAndStock);
  const auto oid = f.t.Scalar("SELECT oid FROM duckdb_schemas() WHERE database_name = 'b' AND schema_name = 'stock'");
  CheckEq(Rows(f, "SELECT table_name FROM duckdb_tables() WHERE schema_oid = " + oid), "items",
          "a schema_oid filter lists that namespace");
  CheckEq(Loads(f), "1", "from one listing call");
  CheckEq(Rows(f, "SELECT table_name FROM duckdb_tables() WHERE schema_name = database_name"), "",
          "a filter comparing two namespace columns answers");
  CheckEq(Loads(f), "1", "without listing any namespace, since none is named after its catalog");
  CheckEq(Rows(f, "SELECT table_name FROM duckdb_tables() WHERE schema_oid = -1"), "",
          "a negative schema_oid names no namespace");
  CheckEq(Rows(f, "SELECT table_name FROM duckdb_tables() WHERE schema_oid = 18446744073709551615"), "",
          "nor does one beyond the signed range");
  CheckEq(Loads(f), "1", "and neither lists a namespace");
}

FED_TEST(SystemScanNonAsciiCatalogAndNamespaceNamesPrune) {
  TwoCatalogs f([](MockAthena &athena) {
    AddViewAndStock(athena);
    athena.AddTable("\303\234bersicht", Table("posten", {{"id", "bigint"}}), "SELECT 1::BIGINT AS id");
  });
  f.athena.workgroups["third"] = f.athena.workgroups["primary"];
  f.t.Query("ATTACH 'athena://us-east-1/third' AS \"\303\204rger\" (TYPE athena)");
  CheckEq(Rows(f, "SHOW TABLES FROM \"\303\204rger\".stock"), "items",
          "SHOW TABLES FROM a non-ASCII catalog alias lists it");
  CheckEq(Loads(f), "1", "from one listing call");
  CheckEq(Rows(f,
               "SELECT table_name FROM duckdb_tables() WHERE lower(database_name) = lower('\303\204RGER') AND "
               "schema_name = 'sales'"),
          "orders", "a lower() match on the alias lists its namespace");
  CheckEq(Loads(f), "2", "from one more listing call");
  CheckEq(Rows(f, "SHOW TABLES FROM b.\"\303\234bersicht\""), "posten",
          "SHOW TABLES FROM a non-ASCII namespace lists it");
  CheckEq(Loads(f), "3", "from one more listing call");
}

FED_TEST(SystemScanAFailingConjunctNamesARowOfTheFilteredNamespace) {
  TwoCatalogs f(AddViewAndStock);
  const auto error = f.t.QueryError(
      "SELECT table_name FROM duckdb_tables() WHERE CAST(table_name AS INTEGER) = 5 AND database_name = 'b' AND "
      "schema_name = 'stock'");
  Check(Contains(error, "items"), "the conversion error names the filtered namespace's row: " + error);
  CheckEq(Loads(f), "1", "after listing that namespace alone");
}

FED_TEST(SystemScanNameFormsThatPinOneNamespace) {
  struct Form {
    const char *where;
    const char *rows;
    const char *loads;
  };
  const Form forms[] = {
      {"schema_name = 'sales' AND database_name = 'b'", "orders", "1"},
      {"'sales' = schema_name AND 'b' = database_name", "orders", "1"},
      {"lower(schema_name) = lower('SALES') AND lower(database_name) = 'b'", "orders", "1"},
      {"schema_name IN ('sales') AND database_name = 'b'", "orders", "1"},
      {"lower(schema_name) = 'SALES' AND database_name = 'b'", "", "0"},
  };
  for (const auto &form : forms) {
    TwoCatalogs f(AddViewAndStock);
    CheckEq(Rows(f, string("SELECT table_name FROM duckdb_tables() WHERE ") + form.where), form.rows,
            string("the listing filtered by ") + form.where + " answers");
    CheckEq(Loads(f), form.loads, string("listing only what ") + form.where + " accepts");
  }
}
