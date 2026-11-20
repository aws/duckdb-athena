// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <thread>

#include "duckdb/catalog/catalog.hpp"
#include "engine/catalog.hpp"
#include "mock_athena.hpp"

using namespace fedtest;
using duckdb::Catalog;
using duckdb::CatalogType;
using duckdb::ClientContext;
using duckdb::EntryLookupInfo;
using duckdb::FederationCatalog;
using duckdb::Identifier;
using duckdb::OnEntryNotFound;
using duckdb::QualifiedName;
using std::string;

namespace {

struct TwoCatalogs {
  TwoCatalogs() : athena(t) {
    athena.workgroups["second"] = athena.workgroups["primary"];
    AddOrders(athena);
    FastPolling(t);
    t.Query("CALL enable_logging('athena')");
    t.Query("ATTACH 'athena://us-east-1' AS a (TYPE athena)");
    t.Query("ATTACH 'athena://us-east-1/second' AS b (TYPE athena)");
  }

  void ScratchAppearsAtTheService() {
    athena.AddTable("scratch", Table("t", {{"id", "bigint"}}), "SELECT 7::BIGINT AS id");
  }

  string Listings() { return std::to_string(athena.Count("ListDatabases")); }

  string Loads() {
    return std::to_string(athena.Count("ListTableMetadata")) + " table listings, " +
           std::to_string(athena.MetadataQueryCount()) + " metadata queries";
  }

  string Admit(duckdb::Connection &connection, const string &sql) {
    auto result = connection.Query(sql);
    return result->HasError() ? result->GetError() : string();
  }

  FedTestDB t;
  MockAthena athena;
};

const char ORDERS_COLUMNS[] = "id|BIGINT;name|VARCHAR;amount|DECIMAL(10,2);day|DATE";
const char ORDERS_COUNT[] = "SELECT * FROM (SELECT count(*) FROM b.sales.orders) counted";

void AdmitFromASecondThreadWhileTheFirstReadsTheListing(TwoCatalogs &f, duckdb::Connection &other,
                                                        const string &second_sql,
                                                        const std::function<void()> &first_statement) {
  Gate listing;
  const auto first = std::this_thread::get_id();
  std::thread second;
  struct Finish {
    Gate &listing;
    std::thread &second;
    MockAthena &athena;
    ~Finish() {
      listing.Release();
      if (second.joinable()) {
        second.join();
      }
      athena.on_rpc = nullptr;
    }
  } finish{listing, second, f.athena};
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
    if (op == "ListDatabases" && std::this_thread::get_id() == first) {
      listing.Release();
    }
  };
  second = std::thread([&] {
    listing.Wait();
    CheckEq(f.Admit(other, second_sql), "", "a second connection admits while the first is reading the listing");
  });
  first_statement();
}

}

FED_TEST(SchemaVisibilityNamespaceCreatedAfterAttachIsSeenOnFirstReference) {
  TwoCatalogs f;
  CheckEq(f.Listings(), "2", "one ListDatabases per ATTACH");
  f.ScratchAppearsAtTheService();
  CheckEq(f.t.Scalar("SELECT id FROM b.scratch.t"), "7",
          "a namespace created after ATTACH reads through a catalog that never listed it");
  CheckEq(f.Listings(), "3", "at the cost of one listing re-read");
  CheckEq(f.t.Scalar("SELECT id FROM b.scratch.t"), "7", "the next reference hits the re-read listing");
  CheckEq(f.Listings(), "3", "and re-reads nothing");
  CheckEq(f.t.Scalar("SELECT id FROM a.scratch.t"), "7",
          "the sibling catalog attached to the same account and data catalog admits it too");
  CheckEq(f.Listings(), "4", "with one re-read of its own");
}

FED_TEST(SchemaVisibilityAttachLogsTheListedNamespaces) {
  TwoCatalogs f;
  CheckEq(Joined(LogLines(f.t, "Athena ATTACH: discovered")),
          "Athena ATTACH: discovered 1 namespaces at athena://us-east-1;Athena ATTACH: discovered 1 namespaces at "
          "athena://us-east-1/second",
          "each ATTACH logs the databases it listed, not the catalog's default schema entry");
}

FED_TEST(SchemaVisibilityAthenaQueryDdlIsSeenThroughItsOwnCatalogAndTheSibling) {
  TwoCatalogs f;
  f.athena.accept_writes = true;
  ExpectUpdateCountStatement(f.athena, "DDL", "CREATE_DATABASE", ".txt", DDL_RESULTS);
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('a', 'CREATE DATABASE scratch')")), "0",
          "the DDL runs through the first catalog");
  f.ScratchAppearsAtTheService();
  ExpectUpdateCountStatement(f.athena, "DML", "SELECT", ".csv", "");
  CheckEq(f.t.Scalar("SELECT id FROM a.scratch.t"), "7",
          "the catalog whose athena_query ran the DDL sees the namespace on first reference");
  CheckEq(f.t.Scalar("SELECT id FROM b.scratch.t"), "7", "and so does the sibling");
  CheckEq(f.Listings(), "4", "one listing re-read per catalog");
}

FED_TEST(SchemaVisibilityListedNamespacesNeverReReadTheListing) {
  TwoCatalogs f;
  for (int i = 0; i < 3; i++) {
    CheckEq(f.t.Scalar("SELECT count(*) FROM b.sales.orders"), "3", "a listed namespace reads");
  }
  f.t.Query("EXPLAIN SELECT * FROM a.sales.orders");
  CheckEq(f.t.Described("a.sales.orders"), "id|BIGINT;name|VARCHAR;amount|DECIMAL(10,2);day|DATE",
          "DESCRIBE of a listed namespace");
  CheckEq(f.Listings(), "2", "the listing was read once per ATTACH and never again");
  CheckEq(std::to_string(f.athena.Count("GetWorkGroup")), "2", "nor was the workgroup");
}

FED_TEST(SchemaVisibilityOneTransactionReReadsForAMissingNameOnce) {
  TwoCatalogs f;
  f.t.InTransaction([&](ClientContext &context) {
    auto &catalog = Catalog::GetCatalog(context, Identifier("b")).Cast<FederationCatalog>();
    const EntryLookupInfo lookup(CatalogType::SCHEMA_ENTRY,
                                 QualifiedName(Identifier("b"), Identifier(), Identifier("nope")));
    for (int i = 0; i < 3; i++) {
      Check(!catalog.LookupSchema(catalog.GetCatalogTransaction(context), lookup, OnEntryNotFound::RETURN_NULL),
            "a namespace the service does not list stays unknown");
    }
  });
  CheckEq(f.Listings(), "3", "three lookups in one transaction re-read the listing once");
  CheckEq(std::to_string(f.athena.Count("GetWorkGroup")), "2", "a re-read lists databases and nothing else");
  CheckEq(f.t.Scalar("SELECT count(*) FROM b.sales.orders"), "3", "a listed namespace reads before the miss");
  const auto loads = f.athena.Count("ListTableMetadata");
  Check(Contains(f.t.QueryError("SELECT * FROM b.nope.t"), "schema \"nope\" does not exist"),
        "a statement naming it fails as before");
  CheckEq(f.Listings(), "4", "a later transaction re-reads once more, not per lookup");
  CheckEq(f.t.Scalar("SELECT count(*) FROM b.sales.orders"), "3", "the listed namespace reads after the miss");
  Check(f.athena.Count("ListTableMetadata") == loads,
        "a re-read that lists nothing new keeps the loaded namespaces, so no table listing is read again");
  Check(Contains(f.t.QueryError("SELECT * FROM b.x.y.t"), "does not exist"), "a nested schema path is refused");
  CheckEq(f.Listings(), "4", "and is no namespace of this source, so nothing is re-read for it");
  for (const char *statement : {"SELECT * FROM b.information_schema.tables", "SELECT * FROM b.pg_catalog.pg_class"}) {
    Check(Contains(f.t.QueryError(statement), "does not exist"),
          string("DuckDB's own schema names are refused: ") + statement);
  }
  CheckEq(f.Listings(), "4", "and never re-read, since no data catalog lists them");
}

FED_TEST(SchemaVisibilityUnderUseOnlyAMissingNameReReads) {
  TwoCatalogs f;
  f.t.Query("CREATE TABLE memory.main.local_rows AS SELECT 1 AS id");
  f.t.Query("USE b");
  CheckEq(f.t.Scalar("SELECT count(*) FROM sales.orders"), "3", "a two-part name in the default catalog reads");
  CheckEq(f.t.Scalar("SELECT count(*) FROM memory.main.local_rows"), "1", "a three-part local name reads");
  CheckEq(f.Listings(), "2", "neither re-reads the listing");
  f.t.Query("USE memory");
  CheckEq(f.Listings(), "3",
          "leaving the catalog for a local one re-reads once, since the name is first tried as a "
          "schema of the default catalog");
  f.t.Query("USE b");
  CheckEq(f.Listings(), "3", "and naming a listed catalog does not");
}

FED_TEST(SchemaVisibilityAFailedReReadLeavesTheAnswerAsBefore) {
  TwoCatalogs f;
  f.t.Query("CALL enable_logging('athena')");
  f.ScratchAppearsAtTheService();
  f.athena.override_op["ListDatabases"] = FakeResponse::Error(400, "InvalidRequestException", "listing refused");
  Check(Contains(f.t.QueryError("SELECT id FROM b.scratch.t"), "schema \"scratch\" does not exist"),
        "when the listing cannot be re-read the namespace stays unknown with the usual error");
  CheckEq(f.t.Scalar("SELECT count(*) FROM duckdb_logs WHERE message LIKE '%could not read the listing of%'"), "1",
          "and the failed re-read is logged");
  Check(f.athena.Count("ListDataCatalogs") == 0, "without listing the data catalogs for a message nobody sees");
  CheckEq(f.t.Scalar("SELECT count(*) FROM b.sales.orders"), "3", "listed namespaces keep working");
  f.athena.override_op.erase("ListDatabases");
  CheckEq(f.t.Scalar("SELECT id FROM b.scratch.t"), "7", "a later statement re-reads the listing and admits it");
}

FED_TEST(SchemaVisibilityASecondConnectionAdmitsForEveryConnection) {
  TwoCatalogs f;
  f.ScratchAppearsAtTheService();
  duckdb::Connection other(f.t.db);
  auto result = other.Query("SELECT id FROM b.scratch.t");
  Check(!result->HasError() && result->RowCount() == 1 && ValueAt(*result, 0, 0).ToString() == "7",
        "a second connection admits the namespace: " + (result->HasError() ? result->GetError() : string("7")));
  CheckEq(f.Listings(), "3", "with one re-read");
  CheckEq(f.t.Scalar("SELECT id FROM b.scratch.t"), "7", "the first connection then reads it");
  CheckEq(f.Listings(), "3", "without re-reading: the catalog is shared");
}

FED_TEST(SchemaVisibilityBindOnlyStatementsAdmitTheNamespace) {
  TwoCatalogs f;
  f.ScratchAppearsAtTheService();
  f.t.Query("EXPLAIN SELECT id FROM b.scratch.t");
  CheckEq(f.Listings(), "3", "EXPLAIN admits the namespace with one re-read");
  CheckEq(f.t.Described("b.scratch.t"), "id|BIGINT", "DESCRIBE sees its column");
  f.t.Query("PREPARE scratch_rows AS SELECT id FROM b.scratch.t");
  CheckEq(f.t.Scalar("EXECUTE scratch_rows"), "7", "a prepared statement over it executes");
  CheckEq(f.t.Scalar("EXECUTE scratch_rows"), "7", "twice");
  CheckEq(f.Listings(), "3", "none of which re-read the listing again");
}

FED_TEST(SchemaVisibilityAJoinAcrossAListedAndANewNamespaceBindsInOneStatement) {
  TwoCatalogs f;
  CheckEq(f.t.Scalar("SELECT count(*) FROM b.sales.orders"), "3", "the listed namespace is loaded first");
  f.ScratchAppearsAtTheService();
  CheckEq(f.t.Scalar("SELECT o.name FROM b.sales.orders o JOIN b.scratch.t t ON o.id = t.id - 6"), "ann",
          "one statement binds a listed namespace and then admits a new one");
  CheckEq(f.Listings(), "3", "with one re-read");
  CheckEq(f.t.Scalar("SELECT count(*) FROM b.sales.orders"), "3", "and the listed namespace still reads afterwards");
}

FED_TEST(SchemaVisibilityAJoinAcrossNewNamespacesUsesOneListing) {
  TwoCatalogs f;
  CheckEq(f.t.Scalar(ORDERS_COUNT), "3", "the listed namespace is loaded first");
  f.ScratchAppearsAtTheService();
  f.athena.AddTable("extra", Table("u", {{"id", "bigint"}}), "SELECT 8::BIGINT AS id");
  f.athena.AddDatabase("unused");
  CheckEq(Joined(f.t.Rows("SELECT t.id, u.id FROM b.scratch.t t CROSS JOIN b.extra.u u")), "7|8",
          "the first statement admits both newly listed namespaces");
  CheckEq(f.Listings(), "3", "both admissions share one listing re-read");
  CheckEq(f.t.Scalar("SELECT count(*) FROM duckdb_schemas() WHERE database_name = 'b' AND schema_name = 'unused'"), "0",
          "an unreferenced namespace remains unadmitted");
  const auto loads = f.Loads();
  CheckEq(f.t.Scalar(ORDERS_COUNT), "3", "the previously loaded namespace still reads");
  CheckEq(f.Loads(), loads, "its table listing and cached schema are preserved");
}

FED_TEST(SchemaVisibilityALaterStatementReadsAFreshListingInTheSameTransaction) {
  TwoCatalogs f;
  f.ScratchAppearsAtTheService();
  f.athena.AddTable("extra", Table("u", {{"id", "bigint"}}), "SELECT 8::BIGINT AS id");
  f.t.Query("BEGIN");
  CheckEq(Joined(f.t.Rows("SELECT t.id, u.id FROM b.scratch.t t CROSS JOIN b.extra.u u")), "7|8",
          "one statement admits two namespaces in the transaction");
  f.athena.AddTable("later", Table("v", {{"id", "bigint"}}), "SELECT 9::BIGINT AS id");
  CheckEq(f.t.Scalar("SELECT id FROM b.later.v"), "9", "a later statement sees a subsequently created namespace");
  CheckEq(f.Listings(), "4", "the later statement reads a fresh listing");
  f.t.Query("COMMIT");
}

FED_TEST(SchemaVisibilityAFullRefreshInvalidatesTheStatementListing) {
  TwoCatalogs f;
  f.ScratchAppearsAtTheService();
  f.athena.AddTable("extra", Table("u", {{"id", "bigint"}}), "SELECT 8::BIGINT AS id");
  duckdb::Connection other(f.t.db);
  bool refreshed = false;
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &request) {
    if (refreshed || op != "ListTableMetadata" || MockAthena::Field(request.body, "DatabaseName") != "scratch") {
      return;
    }
    refreshed = true;
    f.athena.databases[duckdb::FEDERATION_ATHENA_DEFAULT_CATALOG].erase("extra");
    other.context->RunFunctionInTransaction([&] {
      auto &catalog = Catalog::GetCatalog(*other.context, Identifier("b")).Cast<FederationCatalog>();
      catalog.Rediscover(*other.context);
    });
  };
  const auto error = f.t.QueryError("SELECT t.id, u.id FROM b.scratch.t t CROSS JOIN b.extra.u u");
  f.athena.on_rpc = nullptr;
  Check(refreshed, "another connection refreshed the catalog after the first admission");
  Check(Contains(error, "schema \"extra\" does not exist"), "the dropped namespace stays absent: " + error);
  CheckEq(f.t.Scalar("SELECT count(*) FROM duckdb_schemas() WHERE database_name = 'b' AND schema_name = 'extra'"), "0",
          "the earlier statement listing cannot restore a namespace removed by the refresh");
  CheckEq(f.Listings(), "4", "only the admission and the full refresh read the listing");
}

FED_TEST(SchemaVisibilityStatementsPreparedBeforeTheReReadStillAnswer) {
  TwoCatalogs f;
  f.t.Query("PREPARE orders AS SELECT count(*) FROM b.sales.orders");
  CheckEq(f.t.Scalar("EXECUTE orders"), "3", "a prepared statement answers before the re-read");
  f.ScratchAppearsAtTheService();
  CheckEq(f.t.Scalar("SELECT id FROM b.scratch.t"), "7", "the re-read admits the new namespace");
  CheckEq(f.t.Scalar("EXECUTE orders"), "3", "and the statement prepared before it still answers");
  CheckEq(f.t.Scalar("SELECT count(*) FROM b.sales.orders"), "3", "as does a fresh read of a listed namespace");
}

FED_TEST(SchemaVisibilityInsideAnExplicitTransaction) {
  TwoCatalogs f;
  f.ScratchAppearsAtTheService();
  f.t.Query("BEGIN");
  CheckEq(f.t.Scalar("SELECT id FROM b.scratch.t"), "7", "admitted inside an explicit transaction");
  CheckEq(f.t.Scalar("SELECT id FROM b.scratch.t"), "7", "and read again in it");
  f.t.Query("COMMIT");
  CheckEq(f.Listings(), "3", "with one re-read");
  CheckEq(f.t.Scalar("SELECT id FROM b.scratch.t"), "7", "and read after the commit");
  CheckEq(f.Listings(), "3", "without another");
}

FED_TEST(SchemaVisibilityOneStatementReReadsOnceForANewAndAMissingName) {
  TwoCatalogs f;
  f.ScratchAppearsAtTheService();
  const auto error = f.t.QueryError("SELECT * FROM b.scratch.t JOIN b.nope.u ON true");
  Check(Contains(error, "nope"), "the missing name is reported: " + error);
  CheckEq(f.Listings(), "3",
          "the statement re-read the listing once, for the new name, and trusted that listing for the missing one");
}

FED_TEST(SchemaVisibilityAdmissionKeepsLoadedNamespacesAndCachedSchemas) {
  TwoCatalogs f;
  f.t.Query("PREPARE orders_count AS SELECT count(*) FROM b.sales.orders");
  CheckEq(f.t.Scalar(ORDERS_COUNT), "3", "the first connection reads a listed namespace");
  CheckEq(f.t.Scalar("EXECUTE orders_count"), "3", "and through a prepared statement");
  CheckEq(f.Loads(), "1 table listings, 1 metadata queries",
          "one table listing loaded the namespace and one metadata query filled the schema cache");
  f.ScratchAppearsAtTheService();
  duckdb::Connection other(f.t.db);
  CheckEq(f.Admit(other, "SELECT id FROM b.scratch.t"), "",
          "a second connection admits a namespace created after ATTACH");
  CheckEq(f.Listings(), "3", "with one listing re-read");
  CheckEq(f.Loads(), "2 table listings, 1 metadata queries", "which listed the admitted namespace's tables only");
  CheckEq(f.t.Scalar(ORDERS_COUNT), "3", "the first connection reads the loaded namespace again");
  CheckEq(f.t.Scalar("EXECUTE orders_count"), "3", "executes its prepared statement again");
  Check(!f.t.Rows("EXPLAIN SELECT count(*) FROM b.sales.orders").empty(), "explains the read");
  CheckEq(f.t.Described("b.sales.orders"), ORDERS_COLUMNS, "and describes the table");
  CheckEq(f.Loads(), "2 table listings, 1 metadata queries",
          "all from the table listing and the cached schema it already had: the admission kept both");
  Check(Contains(f.Admit(other, "SELECT * FROM b.nosuch.t"), "does not exist"),
        "a name the service does not list is still not found");
  CheckEq(f.Listings(), "4", "after one listing re-read");
  CheckEq(f.t.Scalar(ORDERS_COUNT), "3", "the first connection reads the loaded namespace once more");
  CheckEq(f.Loads(), "2 table listings, 1 metadata queries", "and that miss kept both as well");
}

FED_TEST(SchemaVisibilityAdmissionKeepsANamespaceLoadedByDescribe) {
  TwoCatalogs f;
  CheckEq(f.t.Described("b.sales.orders"), ORDERS_COLUMNS, "DESCRIBE loads a listed namespace");
  CheckEq(f.Loads(), "1 table listings, 0 metadata queries", "with one table listing and no query");
  f.ScratchAppearsAtTheService();
  duckdb::Connection other(f.t.db);
  CheckEq(f.Admit(other, "DESCRIBE b.scratch.t"), "", "a second connection's DESCRIBE admits a new namespace");
  CheckEq(f.Loads(), "2 table listings, 0 metadata queries", "listing the admitted namespace's tables");
  CheckEq(f.t.Described("b.sales.orders"), ORDERS_COLUMNS, "the first connection's DESCRIBE answers as before");
  CheckEq(f.Loads(), "2 table listings, 0 metadata queries", "from the table listing it already had");
}

FED_TEST(SchemaVisibilityUseAdmitsWithoutReloadingTheOthers) {
  TwoCatalogs f;
  CheckEq(f.t.Scalar(ORDERS_COUNT), "3", "the first connection reads a listed namespace");
  f.ScratchAppearsAtTheService();
  duckdb::Connection other(f.t.db);
  CheckEq(f.Admit(other, "USE b.scratch"), "", "USE of a namespace created after ATTACH admits it");
  CheckEq(f.Listings(), "3", "with one listing re-read");
  auto rows = other.Query("SELECT id FROM t");
  Check(!rows->HasError() && Joined(RenderRows(*rows)) == "7",
        "and the connection reads its table unqualified: " + rows->GetError());
  CheckEq(f.t.Scalar(ORDERS_COUNT), "3", "the first connection reads the loaded namespace again");
  CheckEq(f.Loads(), "2 table listings, 1 metadata queries",
          "from the table listing and the cached schema it already had");
}

FED_TEST(SchemaVisibilityShowTablesFromAdmitsWithoutReloadingTheOthers) {
  TwoCatalogs f;
  CheckEq(f.t.Scalar(ORDERS_COUNT), "3", "the first connection reads a listed namespace");
  f.ScratchAppearsAtTheService();
  duckdb::Connection other(f.t.db);
  auto shown = other.Query("SHOW TABLES FROM b.scratch");
  Check(!shown->HasError() && Joined(RenderRows(*shown)) == "t",
        "SHOW TABLES FROM a namespace created after ATTACH admits it and lists its table: " + shown->GetError());
  CheckEq(f.Listings(), "3", "with one listing re-read");
  CheckEq(f.Loads(), "3 table listings, 1 metadata queries",
          "SHOW TABLES lists every namespace of both catalogs, so the admitted one and the sibling's are listed too");
  CheckEq(f.t.Scalar(ORDERS_COUNT), "3", "the first connection reads the loaded namespace again");
  CheckEq(f.Loads(), "3 table listings, 1 metadata queries",
          "from the table listing and the cached schema it already had");
}

FED_TEST(SchemaVisibilityAListingLoadsOnlyTheAdmittedNamespace) {
  TwoCatalogs f;
  const char *tables = "SELECT table_name FROM duckdb_tables() WHERE database_name = 'b' ORDER BY 1";
  CheckEq(Joined(f.t.Rows(tables)), "orders", "a listing loads every namespace of both catalogs");
  CheckEq(f.Loads(), "2 table listings, 0 metadata queries", "one table listing per namespace");
  f.ScratchAppearsAtTheService();
  duckdb::Connection other(f.t.db);
  CheckEq(f.Admit(other, "SELECT id FROM b.scratch.t"), "", "another connection admits a new namespace");
  CheckEq(f.Loads(), "3 table listings, 0 metadata queries", "listing the admitted namespace's tables");
  CheckEq(Joined(f.t.Rows(tables)), "orders;t", "the listing shows the admitted namespace's table as well");
  CheckEq(f.Loads(), "3 table listings, 0 metadata queries", "without listing any namespace again");
}

FED_TEST(SchemaVisibilityAnAdmittedCompoundNamespaceKeepsItsCatalog) {
  FedTestDB t;
  MockAthena athena(t);
  athena.catalogs = {duckdb::FEDERATION_ATHENA_DEFAULT_CATALOG};
  AddRegionTargets(athena, duckdb::FEDERATION_ATHENA_DEFAULT_CATALOG, duckdb::FEDERATION_ATHENA_DEFAULT_CATALOG,
                   "home");
  athena.glue_catalogs["s3tablescatalog"] = {"goods"};
  AddRegionTargets(athena, "s3tablescatalog/goods", "s3tablescatalog/goods");
  FastPolling(t);
  AttachAthena(t, "S3Tables 'goods'");
  const char *tour = "SELECT count(*) FROM ath.\"s3tablescatalog/goods.tour\".region_targets";
  CheckEq(t.Scalar(tour), "3", "a listed compound namespace reads");
  const auto loads = athena.Count("ListTableMetadata");
  athena.AddTable("fresh", Table("signposts", {{"id", "bigint"}}), "SELECT 9::BIGINT AS id", "s3tablescatalog/goods",
                  "s3tablescatalog/goods");
  CheckEq(t.Scalar("SELECT id FROM ath.\"s3tablescatalog/goods.fresh\".signposts"), "9",
          "a compound namespace created after ATTACH is admitted on first reference");
  Check(Contains(athena.LastQuery(), "\"s3tablescatalog/goods\".fresh.signposts"),
        "and its table travels as a three-part name: " + athena.LastQuery());
  Check(athena.Count("ListTableMetadata") == loads + 1, "listing the admitted namespace's tables only");
  CheckEq(t.Scalar(tour), "3", "the listed compound namespace still reads");
  Check(athena.Count("ListTableMetadata") == loads + 1, "without being listed again");
}

FED_TEST(SchemaVisibilityATableBucketCreatedAfterAttachQualifiesItsNamespaces) {
  FedTestDB t;
  MockAthena athena(t);
  AddRegionTargets(athena, duckdb::FEDERATION_ATHENA_DEFAULT_CATALOG, duckdb::FEDERATION_ATHENA_DEFAULT_CATALOG,
                   "home");
  AddS3TablesGoodsBucket(athena);
  FastPolling(t);
  AttachAthena(t, "S3Tables '*'");
  CheckEq(t.Scalar("SELECT count(*) FROM ath.\"s3tablescatalog/goods.tour\".region_targets"), "3",
          "a table bucket listed at ATTACH reads");
  athena.glue_catalogs["s3tablescatalog"].push_back("crate");
  athena.AddTable("ns", Table("boxes", {{"id", "bigint"}}), "SELECT 4::BIGINT AS id", "s3tablescatalog/crate",
                  "s3tablescatalog/crate");
  athena.AddTable("fresh", Table("t", {{"id", "bigint"}}), "SELECT 7::BIGINT AS id",
                  duckdb::FEDERATION_ATHENA_DEFAULT_CATALOG, duckdb::FEDERATION_ATHENA_DEFAULT_CATALOG);
  CheckEq(t.Scalar("SELECT id FROM ath.fresh.t"), "7",
          "a database created after ATTACH in the default catalog is admitted on first reference");
  athena.accept_writes = true;
  ExpectUpdateCountStatement(athena, "", "", ".csv", DUCKDB_COUNT_HEADER_ONLY_RESULTS);
  athena.csv_body = "\"Count\"\n";
  athena.rewrite_stream = [&](const string &, const string &) {
    return athena.StoreIpc("SELECT 0::BIGINT AS Count WHERE false");
  };
  Check(!t.Query("CREATE TABLE ath.\"s3tablescatalog/crate.ns\".t2 (id INTEGER)")->HasError(),
        "a DDL into a namespace of a table bucket created after ATTACH ships");
  Check(Contains(athena.LastQuery(), "\"s3tablescatalog/crate\".ns.t2"),
        "split into the bucket's catalog and database learned by that re-read: " + athena.LastQuery());
  athena.rewrite_stream = nullptr;
  athena.csv_body.clear();
  ExpectUpdateCountStatement(athena, "DML", "SELECT", ".csv", "");
  CheckEq(t.Scalar("SELECT id FROM ath.\"s3tablescatalog/crate.ns\".boxes"), "4",
          "and a read of the bucket's namespace follows with the bucket as its catalog");
  Check(Contains(athena.LastQuery(), "\"s3tablescatalog/crate\".ns.boxes"),
        "as a three-part name: " + athena.LastQuery());
}

FED_TEST(SchemaVisibilityTwoAdmissionsAtOnceAreBothKept) {
  TwoCatalogs f;
  f.ScratchAppearsAtTheService();
  f.athena.AddTable("extra", Table("u", {{"id", "bigint"}}), "SELECT 8::BIGINT AS id");
  duckdb::Connection other(f.t.db);
  AdmitFromASecondThreadWhileTheFirstReadsTheListing(f, other, "SELECT id FROM b.extra.u", [&] {
    CheckEq(f.t.Scalar("SELECT id FROM b.scratch.t"), "7", "the first connection admits its namespace");
  });
  CheckEq(Joined(f.t.Rows("SELECT schema_name FROM duckdb_schemas() WHERE database_name = 'b' ORDER BY 1")),
          "extra;main;sales;scratch", "both admitted namespaces are kept");
  CheckEq(f.t.Scalar("SELECT id FROM b.extra.u"), "8", "and both read");
  CheckEq(f.Listings(), "4", "each admission re-read the listing once, one after the other");
  CheckEq(f.Loads(), "2 table listings, 0 metadata queries", "and each admitted namespace was listed once");
}

FED_TEST(SchemaVisibilityATransactionOpenAcrossAnAdmissionReadsBothNamespaces) {
  TwoCatalogs f;
  f.t.Query("BEGIN");
  CheckEq(f.t.Scalar(ORDERS_COUNT), "3", "a transaction reads a listed namespace");
  f.ScratchAppearsAtTheService();
  duckdb::Connection other(f.t.db);
  CheckEq(f.Admit(other, "SELECT id FROM b.scratch.t"), "", "another connection admits a new namespace meanwhile");
  CheckEq(f.t.Scalar("SELECT id FROM b.scratch.t"), "7", "the open transaction reads the admitted namespace");
  CheckEq(f.Listings(), "3", "without a listing re-read of its own");
  CheckEq(f.t.Scalar(ORDERS_COUNT), "3", "and the namespace it read before");
  CheckEq(f.Loads(), "2 table listings, 1 metadata queries", "from the table listing and cached schema it already had");
  f.t.Query("COMMIT");
}

FED_TEST(SchemaVisibilityTheSameNameAdmittedByTwoConnectionsAtOnceIsKeptOnce) {
  TwoCatalogs f;
  f.ScratchAppearsAtTheService();
  duckdb::Connection other(f.t.db);
  AdmitFromASecondThreadWhileTheFirstReadsTheListing(f, other, "SELECT id FROM b.scratch.t", [&] {
    CheckEq(f.t.Scalar("SELECT id FROM b.scratch.t"), "7", "the first connection admits the name and reads");
  });
  CheckEq(f.Listings(), "3", "the second connection waited for that re-read and found the name admitted");
  CheckEq(f.t.Scalar("SELECT count(*) FROM duckdb_schemas() WHERE database_name = 'b' AND schema_name = 'scratch'"),
          "1", "and the namespace is kept once");
  CheckEq(f.Loads(), "1 table listings, 0 metadata queries", "with its tables listed once");
}

FED_TEST(SchemaVisibilityAnAdmissionKeepsANamespaceDroppedAtTheService) {
  TwoCatalogs f;
  CheckEq(f.t.Scalar(ORDERS_COUNT), "3", "a listed namespace reads");
  f.athena.databases[duckdb::FEDERATION_ATHENA_DEFAULT_CATALOG].erase("sales");
  f.ScratchAppearsAtTheService();
  CheckEq(f.t.Scalar("SELECT id FROM b.scratch.t"), "7",
          "a later admission re-reads a listing without the dropped name");
  CheckEq(f.t.Scalar("SELECT count(*) FROM duckdb_schemas() WHERE database_name = 'b' AND schema_name = 'sales'"), "1",
          "and keeps the dropped namespace until a DDL through the catalog or a re-ATTACH");
}
