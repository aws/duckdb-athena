// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "mock_athena.hpp"

using namespace fedtest;
using std::string;

namespace {

const char ALL_TABLES[] =
    "SELECT database || '.' || schema || '.' || name FROM (SHOW ALL TABLES) WHERE database IN ('ath', 'bad') ORDER BY "
    "1";
const char ORDERS_ONLY[] = "ath.sales.orders";
const char MISS[] = "SELECT * FROM ath.sales.orderz";
const char REFUSAL[] = "Cannot find catalog nope";

struct BadCatalogBeside {
  explicit BadCatalogBeside(const string &settings = "") : t(LargeCatalogOptions()), athena(t) {
    WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, true);
    AddOrders(athena);
    FastPolling(t);
    t.Query("CALL enable_logging('athena')");
    if (!settings.empty()) {
      t.Query(settings);
    }
    AttachAthena(t);
    t.Query("ATTACH 'athena://us-east-1' AS bad (TYPE athena, Catalog 'nope')");
  }

  static FixtureOptions LargeCatalogOptions() {
    FixtureOptions options;
    options.large_catalog_settings = true;
    return options;
  }

  string NopeRequests(const string &op) {
    duckdb::idx_t requests = 0;
    for (const auto &body : athena.Bodies(op)) {
      requests += MockAthena::Field(body, "CatalogName") == "nope" ? 1 : 0;
    }
    return std::to_string(requests);
  }

  string NopeListings() { return NopeRequests("ListDatabases"); }

  string Warnings() { return std::to_string(WarningLogLines(t).size()); }

  FedTestDB t;
  MockAthena athena;
};

}

FED_TEST(RefusedCatalogListingKeepsTheMissOfAHealthyCatalog) {
  BadCatalogBeside f;
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the healthy catalog reads");
  const auto error = f.t.QueryError(MISS);
  Check(Contains(error, "orderz does not exist") && Contains(error, "Did you mean \"orders\""),
        "a miss on the healthy catalog keeps its own error and the healthy catalog's suggestion: " + error);
  Check(!Contains(error, REFUSAL), "the other catalog's listing refusal stays out of it: " + error);
  CheckEq(f.NopeListings(), "1", "the did-you-mean walk asked the refused catalog once");
  const auto warnings = WarningLogLines(f.t);
  Check(warnings.size() == 1 && Contains(warnings[0], "catalog \"bad\" is left out of catalog-wide listings") &&
            Contains(warnings[0], "Invalid Input error") && !Contains(warnings[0], REFUSAL),
        "one WARNING names the alias and error category without the service's answer: " + Joined(warnings));
}

FED_TEST(RefusedCatalogListingLeavesTheCatalogOutOfCatalogWideListings) {
  BadCatalogBeside f;
  f.t.Query("BEGIN");
  CheckEq(Joined(f.t.Rows(ALL_TABLES)), ORDERS_ONLY, "SHOW ALL TABLES lists the healthy catalog's tables");
  CheckEq(Joined(f.t.Rows("SELECT table_name FROM duckdb_tables() WHERE database_name IN ('ath', 'bad')")), "orders",
          "duckdb_tables() lists them");
  CheckEq(Joined(f.t.Rows("SELECT column_name FROM duckdb_columns() WHERE database_name IN ('ath', 'bad') ORDER BY "
                          "column_index")),
          "id;name;amount;day", "duckdb_columns() lists their columns");
  CheckEq(Joined(f.t.Rows("SELECT table_name FROM information_schema.tables WHERE table_catalog IN ('ath', 'bad')")),
          "orders", "information_schema.tables lists them");
  CheckEq(Joined(f.t.Rows("SELECT schema_name FROM duckdb_schemas() WHERE database_name IN ('bad', 'unattached')")), "",
          "duckdb_schemas() lists no schema of the refused catalog");
  f.t.Query("COMMIT");
  CheckEq(f.NopeListings(), "1", "the refused catalog was asked once for the whole transaction");
  CheckEq(f.Warnings(), "1", "and logged one WARNING");
}

FED_TEST(RefusedCatalogListingLeavesTheCatalogOutOfFilteredListings) {
  BadCatalogBeside f;
  f.t.Query("BEGIN");
  CheckEq(Joined(f.t.Rows("SELECT table_name FROM duckdb_tables() WHERE schema_name = 'sales'")), "orders",
          "duckdb_tables() filtered to a database name lists the healthy catalog's table");
  CheckEq(Joined(f.t.Rows("SELECT table_name FROM information_schema.tables WHERE table_schema = 'sales'")), "orders",
          "so does information_schema.tables");
  CheckEq(Joined(f.t.Rows("SELECT table_name FROM duckdb_tables() WHERE schema_name = 'nowhere'")), "",
          "a database no catalog has lists nothing");
  f.t.Query("COMMIT");
  CheckEq(f.NopeRequests("GetDatabase"), "1", "the refused catalog was asked once for the whole transaction");
  CheckEq(f.Warnings(), "1", "and logged one WARNING");
}

FED_TEST(RefusedCatalogListingLeavesJoinFilteredTablesBroad) {
  BadCatalogBeside f;
  f.t.Query("CREATE TABLE wanted(s VARCHAR)");
  f.t.Query("INSERT INTO wanted VALUES ('sales')");
  CheckEq(Joined(f.t.Rows("SELECT table_name FROM duckdb_tables() JOIN wanted ON schema_name = s")), "orders",
          "a schema supplied by a join leaves the refused catalog out of the broad listing");
}

FED_TEST(RefusedCatalogListingLeavesJoinFilteredViewsBroad) {
  BadCatalogBeside f;
  MockTable view = Table("orders_view", {{"id", "bigint"}});
  view.table_type = "VIRTUAL_VIEW";
  f.athena.AddView("sales", view, "SELECT id FROM sales.orders");
  f.t.Query("CREATE TABLE wanted(s VARCHAR)");
  f.t.Query("INSERT INTO wanted VALUES ('sales')");
  CheckEq(Joined(f.t.Rows("SELECT view_name FROM duckdb_views() JOIN wanted ON schema_name = s")), "orders_view",
          "a schema supplied by a join lists the healthy catalog's view");
}

FED_TEST(RefusedCatalogListingLeavesJoinFilteredInformationSchemaBroad) {
  BadCatalogBeside f;
  f.t.Query("CREATE TABLE wanted(s VARCHAR)");
  f.t.Query("INSERT INTO wanted VALUES ('sales')");
  CheckEq(Joined(f.t.Rows("SELECT table_name FROM information_schema.tables JOIN wanted ON table_schema = s")),
          "orders", "a schema supplied by a join preserves a broad information_schema listing");
}

FED_TEST(RefusedCatalogListingLeavesPreparedJoinFilteredSchemasBroad) {
  BadCatalogBeside f("SET athena_metadata_cache_scope = 'connection'");
  f.t.Query("CREATE TABLE wanted(s VARCHAR)");
  f.t.Query("INSERT INTO wanted VALUES ('sales')");
  f.t.Query("PREPARE listing AS SELECT table_name FROM information_schema.tables JOIN wanted ON table_schema = s");
  CheckEq(Joined(f.t.Rows("EXECUTE listing")), "orders", "the prepared join lists the healthy table");
  f.t.Query("UPDATE wanted SET s = 'nowhere'");
  CheckEq(Joined(f.t.Rows("EXECUTE listing")), "", "a later execution uses the current join values");
  f.t.Query("UPDATE wanted SET s = 'sales'");
  ClearAthenaCache(f.t);
  CheckEq(Joined(f.t.Rows("EXECUTE listing")), "orders", "the prepared join remains broad after clearing the cache");
  CheckEq(f.NopeListings(), "2", "the refused catalog is listed once in each cache scope");
}

FED_TEST(RefusedCatalogListingKeepsTheErrorOfAStatementNamingTheCatalog) {
  BadCatalogBeside f("SET athena_metadata_cache_scope = 'connection'");
  CheckEq(Joined(f.t.Rows(ALL_TABLES)), ORDERS_ONLY, "a catalog-wide listing leaves the refused catalog out");
  auto error = f.t.QueryError("SELECT count(*) FROM bad.sales.orders");
  Check(Contains(error, REFUSAL), "a read naming the catalog reports the service's answer: " + error);
  CheckEq(std::to_string(f.athena.Count("GetTableMetadata")), "1", "from its own metadata call");
  error = f.t.QueryError("SHOW TABLES FROM bad.sales");
  Check(Contains(error, REFUSAL), "so does a listing naming one of its databases: " + error);
  CheckEq(f.NopeListings(), "1", "neither asked for the database listing again");
}

FED_TEST(RefusedCatalogListingIsRememberedForTheTransaction) {
  BadCatalogBeside f;
  f.t.Query("BEGIN");
  CheckEq(Joined(f.t.Rows(ALL_TABLES)), ORDERS_ONLY, "the first listing of the transaction");
  CheckEq(Joined(f.t.Rows(ALL_TABLES)), ORDERS_ONLY, "the second");
  f.t.Query("COMMIT");
  CheckEq(f.NopeListings(), "1", "one transaction asks once");
  CheckEq(Joined(f.t.Rows(ALL_TABLES)), ORDERS_ONLY, "a later transaction lists again");
  CheckEq(f.NopeListings(), "2", "and asks the refused catalog again");
  CheckEq(f.Warnings(), "2", "with one WARNING per refusal");
}

FED_TEST(RefusedCatalogListingIsRememberedForTheConnection) {
  BadCatalogBeside f("SET athena_metadata_cache_scope = 'connection'");
  CheckEq(Joined(f.t.Rows(ALL_TABLES)), ORDERS_ONLY, "the first listing");
  CheckEq(Joined(f.t.Rows(ALL_TABLES)), ORDERS_ONLY, "the second, in another transaction");
  CheckEq(f.NopeListings(), "1", "the connection asks once");
  ClearAthenaCache(f.t);
  CheckEq(Joined(f.t.Rows(ALL_TABLES)), ORDERS_ONLY, "after athena_clear_cache()");
  CheckEq(f.NopeListings(), "2", "the refused catalog is asked again");
  f.t.Query("BEGIN");
  CheckEq(Joined(f.t.Rows(ALL_TABLES)), ORDERS_ONLY, "inside a transaction");
  f.t.Query("ROLLBACK");
  CheckEq(f.NopeListings(), "2", "the transaction reused the connection's answer");
  CheckEq(Joined(f.t.Rows(ALL_TABLES)), ORDERS_ONLY, "after the rollback");
  CheckEq(f.NopeListings(), "3", "the refused catalog is asked again");
}

FED_TEST(RefusedCatalogListingIsRememberedPerConnection) {
  BadCatalogBeside f("SET GLOBAL athena_metadata_cache_scope = 'connection'");
  CheckEq(Joined(f.t.Rows(ALL_TABLES)), ORDERS_ONLY, "the first connection lists");
  duckdb::Connection other(f.t.db);
  CheckEq(RowsOf(other, ALL_TABLES), ORDERS_ONLY, "a second connection lists too");
  CheckEq(f.NopeListings(), "2", "each connection asked the refused catalog once");
  CheckEq(Joined(f.t.Rows(ALL_TABLES)), ORDERS_ONLY, "the first connection again");
  CheckEq(RowsOf(other, ALL_TABLES), ORDERS_ONLY, "the second again");
  CheckEq(f.NopeListings(), "2", "both kept their own answer");
}

FED_TEST(TransientCatalogListingFailureStillFailsTheListingAfterRetries) {
  BadCatalogBeside f;
  f.athena.override_op["ListDatabases"] = FakeResponse::Error(500, "InternalServerException", "busy");
  const auto error = f.t.QueryError("SELECT table_name FROM duckdb_tables() WHERE database_name IN ('ath', 'bad')");
  Check(Contains(error, "could not read the databases") && Contains(error, "InternalServerException"),
        "a catalog-wide listing fails with the transient answer: " + error);
  CheckEq(std::to_string(f.athena.Count("ListDatabases")), std::to_string(duckdb::FEDERATION_ATHENA_ATTEMPTS),
          "after every retry");
  CheckEq(f.Warnings(), "0", "and nothing is left out");
  const auto asked = std::stoull(f.NopeListings());
  f.athena.ClearOverride("ListDatabases");
  CheckEq(Joined(f.t.Rows(ALL_TABLES)), ORDERS_ONLY, "the next listing asks again and lists");
  CheckEq(f.NopeListings(), std::to_string(asked + 1),
          "and the refused catalog is left out only once it answers with a refusal");
}

FED_TEST(RefusedSchemaLookupDoesNotHideOtherSchemas) {
  BadCatalogBeside f("SET athena_metadata_cache_scope = 'connection'");
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &request) {
    if (op != "GetDatabase") {
      return;
    }
    if (MockAthena::Field(request.body, "DatabaseName") == "locked") {
      f.athena.SetOverride(op, FakeResponse::Error(400, "AccessDeniedException", "database lookup denied"));
    } else {
      f.athena.ClearOverride(op);
    }
  };
  CheckEq(Joined(f.t.Rows("SELECT table_name FROM duckdb_tables() WHERE schema_name = 'locked'")), "",
          "a refused lookup uses the catalog listing to resolve the schema");
  CheckEq(Joined(f.t.Rows("SELECT table_name FROM duckdb_tables() WHERE schema_name = 'sales'")), "orders",
          "a refused lookup of another schema does not hide an accessible schema");
  CheckEq(Joined(f.t.Rows(ALL_TABLES)), ORDERS_ONLY, "the catalog remains visible to a full scan");
}

FED_TEST(RefusedCatalogListingKeepsCatalogOnlyFiltersExplicit) {
  BadCatalogBeside f("SET athena_metadata_cache_scope = 'connection'");
  CheckEq(Joined(f.t.Rows(ALL_TABLES)), ORDERS_ONLY, "a wide scan remembers the refused catalog");
  for (const char *function : {"duckdb_tables", "duckdb_columns", "duckdb_schemas"}) {
    const auto error = f.t.QueryError("SELECT * FROM " + string(function) + "() WHERE database_name = 'bad'");
    Check(Contains(error, REFUSAL), "a filter naming one catalog reports its refusal: " + error);
  }
  const auto error = f.t.QueryError("SHOW TABLES FROM bad");
  Check(Contains(error, REFUSAL), "SHOW TABLES FROM the catalog alone reports its refusal: " + error);
}

FED_TEST(RefusedCatalogListingUnderWarningsAsErrorsFailsTheStatement) {
  BadCatalogBeside f("SET athena_metadata_cache_scope = 'connection'");
  f.t.Query("SET warnings_as_errors = true");
  const auto error = f.t.QueryError(ALL_TABLES);
  Check(Contains(error, REFUSAL), "with warnings promoted to errors the refusal is the statement's error: " + error);
  CheckEq(f.Warnings(), "0", "and no WARNING was stored");
  f.t.Query("RESET warnings_as_errors");
  CheckEq(Joined(f.t.Rows(ALL_TABLES)), ORDERS_ONLY, "once warnings are warnings again the catalog is left out");
  CheckEq(f.NopeListings(), "2", "after asking again, since a promoted warning remembers nothing");
  CheckEq(f.Warnings(), "1", "with the WARNING stored this time");
}

FED_TEST(RefusedSchemaLookupListsTheCatalogOnceForTheScope) {
  BadCatalogBeside f("SET athena_metadata_cache_scope = 'connection'");
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &request) {
    if (op != "GetDatabase") {
      return;
    }
    if (MockAthena::Field(request.body, "DatabaseName") == "locked") {
      f.athena.SetOverride(op, FakeResponse::Error(400, "AccessDeniedException", "database lookup denied"));
    } else {
      f.athena.ClearOverride(op);
    }
  };
  const char *locked = "SELECT table_name FROM duckdb_tables() WHERE schema_name = 'locked'";
  CheckEq(Joined(f.t.Rows(locked)), "", "a refused lookup falls back to the catalog listing");
  const auto lookups = f.athena.Count("GetDatabase");
  const auto listings = f.athena.Count("ListDatabases");
  CheckEq(Joined(f.t.Rows(locked)), "", "and again");
  Check(f.athena.Count("GetDatabase") == lookups && f.athena.Count("ListDatabases") == listings,
        "the second lookup in the scope asks the service nothing: " + ListingReads(f.athena));
  const auto error =
      f.t.QueryError("SELECT table_name FROM duckdb_tables() WHERE database_name = 'ath' AND schema_name = 'locked'");
  Check(Contains(error, "database lookup denied"), "a broad miss does not hide an explicit lookup denial: " + error);
  CheckEq(Joined(f.t.Rows(locked)), "", "restore the broad miss after the failed explicit transaction");
  f.athena.on_rpc = nullptr;
  f.athena.ClearOverride("GetDatabase");
  AddRegionTargets(f.athena, duckdb::FEDERATION_ATHENA_DEFAULT_CATALOG, duckdb::FEDERATION_ATHENA_DEFAULT_CATALOG,
                   "locked");
  CheckEq(
      Joined(f.t.Rows("SELECT table_name FROM duckdb_tables() WHERE database_name = 'ath' AND schema_name = 'locked'")),
      "region_targets", "explicit access admits a schema whose permissions recover");
  CheckEq(Joined(f.t.Rows(locked)), "region_targets", "an admitted schema overrides the prior broad miss");
}

FED_TEST(RefusedCatalogListingKeepsBroadCatalogFiltersWide) {
  BadCatalogBeside f;
  CheckEq(Joined(f.t.Rows("SELECT table_name FROM duckdb_tables() WHERE database_name != 'memory' "
                          "AND schema_name = 'sales'")),
          "orders", "excluding a local catalog still scans the remaining catalogs");
  CheckEq(Joined(f.t.Rows("SELECT table_name FROM duckdb_tables() WHERE database_name IN ('ath', 'bad') "
                          "AND schema_name = 'sales'")),
          "orders", "a filter naming multiple catalogs still scans them");
}

FED_TEST(RefusedLookupInsideAWarmScopeKeepsTheCachedListing) {
  BadCatalogBeside f("SET athena_metadata_cache_scope = 'connection'");
  CheckEq(Joined(f.t.Rows(ALL_TABLES)), ORDERS_ONLY, "warm the successful full listing");
  f.athena.SetOverride("GetDatabase", FakeResponse::Error(400, "AccessDeniedException", "database lookup denied"));
  f.athena.SetOverride("ListDatabases", FakeResponse::Error(400, "AccessDeniedException", "database listing denied"));
  const auto listings = f.athena.Count("ListDatabases");
  CheckEq(Joined(f.t.Rows("SELECT table_name FROM duckdb_tables() WHERE schema_name = 'locked'")), "",
          "a refused lookup of a name the cached listing lacks answers from that listing");
  CheckEq(Joined(f.t.Rows(ALL_TABLES)), ORDERS_ONLY, "and the scope keeps the listing it holds");
  Check(f.athena.Count("ListDatabases") == listings, "without asking the service again: " + ListingReads(f.athena));
  ClearAthenaCache(f.t);
  CheckEq(Joined(f.t.Rows(ALL_TABLES)), "", "the next scope asks, is refused and leaves the catalog out");
}

FED_TEST(TransientCatalogListingDoesNotUseCatalogNamesToClassifyErrors) {
  for (const auto &response : {
           FakeResponse::Error(500, "InternalServerException", "busy"),
           FakeResponse::Error(400, "MetadataException", "Error Code: InternalServerException; busy"),
           FakeResponse::Error(400, "MetadataException", "Error Code: AccessDeniedException_Retryable; busy"),
       }) {
    BadCatalogBeside f;
    f.t.Query("ATTACH 'athena://us-east-1' AS collision (TYPE athena, Catalog 'AccessDeniedException')");
    f.athena.on_rpc = [&](const string &op, const RecordedRequest &request) {
      if (op != "ListDatabases") {
        return;
      }
      if (MockAthena::Field(request.body, "CatalogName") == "AccessDeniedException") {
        f.athena.SetOverride(op, response);
      } else {
        f.athena.ClearOverride(op);
      }
    };
    const auto error =
        f.t.QueryError("SELECT table_name FROM duckdb_tables() WHERE database_name IN ('ath', 'collision')");
    Check(Contains(error, "busy"), "a catalog name cannot hide a service failure: " + error);
  }
}

FED_TEST(RefusedCatalogListingRecognizesStructuredServiceDenials) {
  for (const auto &response : {
           FakeResponse::Error(400, "AccessDeniedException", "denied"),
           FakeResponse::Error(403, "AccessDeniedException", "denied"),
           FakeResponse::Error(400, "MetadataException", "Error Code: AccessDeniedException; denied"),
           FakeResponse::Error(400, "MetadataException", "Error Code: EntityNotFoundException; missing"),
           FakeResponse::Error(400, "MetadataException", "Insufficient Lake Formation permission(s) on sales"),
       }) {
    BadCatalogBeside f;
    f.athena.SetOverride("ListDatabases", response);
    CheckEq(Joined(f.t.Rows(ALL_TABLES)), "", "a permanent service refusal omits the catalog");
  }
}

FED_TEST(RefusedCatalogListingSkipsSchemaOidFilters) {
  BadCatalogBeside f("SET athena_metadata_cache_scope = 'connection'");
  CheckEq(Joined(f.t.Rows(ALL_TABLES)), ORDERS_ONLY, "warm the successful full listing");
  const auto oid = f.t.Scalar("SELECT oid FROM duckdb_schemas() WHERE database_name = 'ath' AND schema_name = 'sales'");
  f.athena.SetOverride("GetDatabase", FakeResponse::Error(400, "AccessDeniedException", "database lookup denied"));
  f.athena.SetOverride("ListDatabases", FakeResponse::Error(400, "AccessDeniedException", "database listing denied"));
  const char *by_name = "SELECT table_name FROM duckdb_tables() WHERE schema_name = 'sales'";
  const string by_oid = "SELECT table_name FROM duckdb_tables() WHERE schema_oid = " + oid;
  CheckEq(Joined(f.t.Rows(by_name)), "orders", "inside the warm scope a schema-name filter answers from the listing");
  CheckEq(Joined(f.t.Rows(by_oid)), "orders", "as does a schema-OID filter");
  ClearAthenaCache(f.t);
  CheckEq(Joined(f.t.Rows(by_name)), "", "in the next scope the refused catalog is left out by name");
  CheckEq(Joined(f.t.Rows(by_oid)), "", "and by OID");
  const auto error =
      f.t.QueryError("SELECT table_name FROM duckdb_tables() WHERE database_name = 'ath' AND schema_name = 'sales'");
  Check(Contains(error, "denied"), "an explicit schema-name filter reports the refusal: " + error);
  CheckEq(
      Joined(f.t.Rows("SELECT table_name FROM duckdb_tables() WHERE database_name = 'ath' AND schema_oid = " + oid)),
      "", "the schema OID from before clearing is no longer admitted");
}

FED_TEST(RefusedCatalogListingSkipsSearchPathFilters) {
  BadCatalogBeside f("SET athena_metadata_cache_scope = 'connection'");
  f.t.Query("SET search_path = 'ath.sales'");
  CheckEq(Joined(f.t.Rows(ALL_TABLES)), ORDERS_ONLY, "warm the successful full listing");
  f.athena.SetOverride("GetDatabase", FakeResponse::Error(400, "AccessDeniedException", "database lookup denied"));
  f.athena.SetOverride("ListDatabases", FakeResponse::Error(400, "AccessDeniedException", "database listing denied"));
  const char *broad =
      "SELECT table_name FROM system.main.duckdb_tables() WHERE system.main.in_search_path(database_name, schema_name)";
  CheckEq(Joined(f.t.Rows(broad)), "orders", "inside the warm scope a search-path filter answers from the listing");
  ClearAthenaCache(f.t);
  CheckEq(Joined(f.t.Rows(broad)), "", "in the next scope the refused catalog is left out of the search-path filter");
  const auto error = f.t.QueryError(
      "SELECT table_name FROM system.main.duckdb_tables() WHERE database_name = 'ath' AND "
      "system.main.in_search_path(database_name, "
      "schema_name)");
  Check(Contains(error, "denied"), "while a filter naming the catalog reports the refusal: " + error);
}

namespace {

struct RefusedDefaultDatabase {
  RefusedDefaultDatabase() : t(BadCatalogBeside::LargeCatalogOptions()), athena(t) {
    WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, true);
    AddOrders(athena);
    AddRegionTargets(athena, duckdb::FEDERATION_ATHENA_DEFAULT_CATALOG, duckdb::FEDERATION_ATHENA_DEFAULT_CATALOG,
                     "marketing");
    FastPolling(t);
    t.Query("SET athena_metadata_cache_scope = 'connection'");
    t.Query("CALL enable_logging('athena')");
    AttachAthena(t, "Database 'sales'");
  }

  void DenyDefault() {
    athena.on_rpc = [&](const string &op, const RecordedRequest &request) {
      if (op == "GetDatabase") {
        if (MockAthena::Field(request.body, "DatabaseName") == "sales") {
          athena.SetOverride(op, FakeResponse::Error(400, "AccessDeniedException", "default lookup denied"));
        } else {
          athena.ClearOverride(op);
        }
      }
    };
  }

  FedTestDB t;
  MockAthena athena;
};

const char OTHER_SCHEMA_TABLES[] = "SELECT table_name FROM duckdb_tables() WHERE schema_name = 'marketing'";

}

FED_TEST(RefusedDefaultDatabaseAfterClearUsesFullListing) {
  const std::pair<string, string> scans[] = {
      {"SELECT schema_name FROM duckdb_schemas() WHERE database_name IN ('ath', 'unattached') ORDER BY 1",
       "main;marketing;sales"},
      {"SELECT table_name FROM duckdb_tables() WHERE database_name IN ('ath', 'unattached') ORDER BY 1",
       "orders;region_targets"},
      {"SELECT column_name FROM duckdb_columns() WHERE table_name = 'region_targets' ORDER BY column_index",
       "id;label"},
      {OTHER_SCHEMA_TABLES, "region_targets"},
      {"SELECT table_name FROM system.main.duckdb_tables() WHERE system.main.in_search_path(database_name, "
       "schema_name)",
       "region_targets"},
  };
  for (const auto &scan : scans) {
    RefusedDefaultDatabase f;
    if (scan.first.find("in_search_path") != string::npos) {
      f.t.Query("SET search_path = 'memory.main,ath.marketing'");
    }
    f.DenyDefault();
    ClearAthenaCache(f.t);
    CheckEq(Joined(f.t.Rows(scan.first)), scan.second, "the first broad scan falls back to the full listing");
    const auto lookups = f.athena.Count("GetDatabase");
    const auto listings = f.athena.Count("ListDatabases");
    CheckEq(Joined(f.t.Rows(scan.first)), scan.second, "the next scan reuses the completed refresh");
    CheckEq(std::to_string(f.athena.Count("GetDatabase")), std::to_string(lookups),
            "the pending clear does not repeat the denied default lookup");
    CheckEq(std::to_string(f.athena.Count("ListDatabases")), std::to_string(listings),
            "the completed listing is cached");
    Check(WarningLogLines(f.t).empty(), "a denied default lookup does not omit the readable catalog");
  }
}

FED_TEST(RefusedDefaultDatabaseAfterClearReplacesCachedEntries) {
  RefusedDefaultDatabase f;
  CheckEq(Joined(f.t.Rows(OTHER_SCHEMA_TABLES)), "region_targets", "warm the table metadata");
  const auto oid =
      f.t.Scalar("SELECT oid FROM duckdb_schemas() WHERE database_name = 'ath' AND schema_name = 'marketing'");
  f.athena.DropTable("marketing", "region_targets");
  f.DenyDefault();
  ClearAthenaCache(f.t);
  CheckEq(Joined(f.t.Rows("SELECT table_name FROM duckdb_tables() WHERE schema_oid = " + oid)), "",
          "a schema OID from before clearing does not retain the old table");
  CheckEq(Joined(f.t.Rows(OTHER_SCHEMA_TABLES)), "", "the successful fallback replaced the loaded table cache");
}

FED_TEST(RefusedDefaultAndCatalogAfterClearRemainOmitted) {
  RefusedDefaultDatabase f;
  f.DenyDefault();
  f.athena.SetOverride("ListDatabases", FakeResponse::Error(400, "AccessDeniedException", "catalog listing denied"));
  ClearAthenaCache(f.t);
  const string scan = "SELECT schema_name FROM duckdb_schemas() WHERE database_name IN ('ath', 'unattached')";
  CheckEq(Joined(f.t.Rows(scan)), "", "a refused refresh and full listing omit the catalog");
  const auto lookups = f.athena.Count("GetDatabase");
  const auto listings = f.athena.Count("ListDatabases");
  CheckEq(Joined(f.t.Rows(scan)), "", "the refusal is remembered for the connection");
  CheckEq(std::to_string(f.athena.Count("GetDatabase")), std::to_string(lookups), "no repeated default lookup");
  CheckEq(std::to_string(f.athena.Count("ListDatabases")), std::to_string(listings), "no repeated refused listing");
  CheckEq(std::to_string(WarningLogLines(f.t).size()), "1", "the refusal logs one warning");
  const auto error = f.t.QueryError("SELECT table_name FROM duckdb_tables() WHERE database_name = 'ath'");
  Check(Contains(error, "default lookup denied"), "explicit enumeration still reports the refresh error: " + error);
  f.athena.on_rpc = nullptr;
  f.athena.ClearOverride("GetDatabase");
  f.athena.ClearOverride("ListDatabases");
  ClearAthenaCache(f.t);
  CheckEq(Joined(f.t.Rows(OTHER_SCHEMA_TABLES)), "region_targets", "a later cache clear retries recovered access");
}

FED_TEST(RefusedDefaultDatabaseAfterClearKeepsExplicitLookupStrict) {
  for (const char *sql : {
           "SELECT table_name FROM duckdb_tables() WHERE database_name = 'ath' AND schema_name = 'marketing'",
           "SELECT * FROM ath.sales.orders",
       }) {
    RefusedDefaultDatabase f;
    f.DenyDefault();
    ClearAthenaCache(f.t);
    const auto listings = f.athena.Count("ListDatabases");
    const auto error = f.t.QueryError(sql);
    Check(Contains(error, "default lookup denied"), "explicit access reports the denied refresh: " + error);
    CheckEq(std::to_string(f.athena.Count("ListDatabases")), std::to_string(listings),
            "explicit access does not use the broad fallback");
  }
}

FED_TEST(RefusedDefaultDatabaseAfterClearPreservesTransientFailures) {
  for (const char *operation : {"GetDatabase", "ListDatabases"}) {
    RefusedDefaultDatabase f;
    if (string(operation) == "ListDatabases") {
      f.DenyDefault();
    }
    f.athena.SetOverride(operation, FakeResponse::Error(500, "InternalServerException", "temporarily busy"));
    ClearAthenaCache(f.t);
    const auto error =
        f.t.QueryError("SELECT schema_name FROM duckdb_schemas() WHERE database_name IN ('ath', 'unattached')");
    Check(Contains(error, "temporarily busy"), "transient refresh failures remain visible: " + error);
    Check(WarningLogLines(f.t).empty(), "a transient failure does not remember a catalog refusal");
    f.athena.ClearOverride(operation);
    CheckEq(Joined(f.t.Rows(OTHER_SCHEMA_TABLES)), "region_targets", "the next scan retries the pending refresh");
  }
}
