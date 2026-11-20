// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <algorithm>
#include <thread>

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/entry_lookup_info.hpp"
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

const char ORDERS[] = "SELECT count(*) FROM ath.sales.orders";
const char RETURNS[] = "SELECT id FROM ath.sales.returns";
const char NOPE[] = "SELECT * FROM ath.sales.nope";
const char SALES_TABLES[] =
    "SELECT table_name FROM duckdb_tables() WHERE database_name = 'ath' AND schema_name = 'sales' ORDER BY 1";
const char RELISTED[] = "Athena: table ";

struct LoadedCatalog {
  LoadedCatalog() : athena(t) {
    AddOrders(athena);
    FastPolling(t);
    t.Query("SET catalog_error_max_schemas = 0");
    t.Query("CALL enable_logging('athena')");
    AttachAthena(t);
  }

  void Load() { CheckEq(t.Scalar(ORDERS), "3", "the sales listing is loaded by a read"); }

  void TableAppearsAtTheService(const string &name = "returns") {
    athena.AddTable("sales", Table(name, {{"id", "bigint"}}), "SELECT 9::BIGINT AS id");
  }

  string Loads() { return std::to_string(athena.Count("ListTableMetadata")); }

  string Listings() { return std::to_string(athena.Count("ListDatabases")); }

  string ReReads() {
    const auto lines = LogLines(t, RELISTED);
    return std::to_string(std::count_if(lines.begin(), lines.end(),
                                        [](const string &line) { return Contains(line, "is not among the tables"); }));
  }

  FedTestDB t;
  MockAthena athena;
};

}

FED_TEST(TableVisibilityATableCreatedAfterTheListingIsFoundOnLookup) {
  LoadedCatalog f;
  f.Load();
  CheckEq(f.Loads(), "1", "the first reference listed the namespace's tables once");
  f.TableAppearsAtTheService();
  CheckEq(f.t.Scalar(RETURNS), "9", "a table created after the listing reads on first reference");
  CheckEq(f.Loads(), "2", "at the cost of one re-read of the namespace's tables");
  CheckEq(f.Listings(), "1", "and no re-read of the database listing");
  CheckEq(f.ReReads(), "1", "the re-read is logged once");
  CheckEq(f.t.Scalar(RETURNS), "9", "the next reference hits the re-read listing");
  CheckEq(f.t.Scalar(ORDERS), "3", "the tables listed before still read");
  CheckEq(f.Loads(), "2", "and nothing is listed again");
}

FED_TEST(TableVisibilityAthenaQueryDdlIsSeenOnTheNextLookup) {
  LoadedCatalog f;
  f.Load();
  f.athena.accept_writes = true;
  ExpectUpdateCountStatement(f.athena, "DDL", "CREATE_TABLE", ".txt", DDL_RESULTS);
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', 'CREATE TABLE sales.returns (id bigint)')")), "0",
          "the DDL runs through athena_query behind the catalog");
  f.TableAppearsAtTheService();
  ExpectUpdateCountStatement(f.athena, "DML", "SELECT", ".csv", "");
  CheckEq(f.t.Scalar(RETURNS), "9", "the catalog finds the table on its next lookup");
  CheckEq(f.Loads(), "2", "with one re-read of the namespace's tables");
}

FED_TEST(TableVisibilityANamespaceListedByTheLookupItselfIsNotListedTwice) {
  LoadedCatalog f;
  Check(Contains(f.t.QueryError(NOPE), "does not exist"), "a missing table in an unloaded namespace is reported");
  CheckEq(f.Loads(), "1", "after the one listing the lookup itself read, with no re-read");
  CheckEq(f.ReReads(), "0", "and nothing logged as a re-read");
}

FED_TEST(TableVisibilityAMissReReadsOncePerTransaction) {
  LoadedCatalog f;
  f.Load();
  f.t.InTransaction([&](ClientContext &context) {
    auto &catalog = Catalog::GetCatalog(context, Identifier("ath")).Cast<FederationCatalog>();
    const EntryLookupInfo lookup(CatalogType::TABLE_ENTRY,
                                 QualifiedName(Identifier("ath"), Identifier("sales"), Identifier("nope")));
    for (int i = 0; i < 3; i++) {
      auto transaction = catalog.GetCatalogTransaction(context);
      auto schema = catalog.LookupSchema(transaction, EntryLookupInfo::SchemaLookup(lookup, {Identifier("sales")}),
                                         OnEntryNotFound::RETURN_NULL);
      Check(schema && !schema->LookupEntry(transaction, lookup), "a table the service does not list stays unknown");
    }
  });
  CheckEq(f.Loads(), "2", "three lookups in one transaction re-read the namespace's tables once");
  Check(Contains(f.t.QueryError(NOPE), "does not exist"), "a statement naming it fails as before");
  CheckEq(f.Loads(), "3", "a later transaction re-reads once more, not per lookup");
  Check(Contains(f.t.QueryError(NOPE), "does not exist"), "and again");
  CheckEq(f.Loads(), "4", "once per transaction");
  CheckEq(f.t.Scalar(ORDERS), "3", "the listed table reads after the misses");
  CheckEq(f.Loads(), "4", "without a listing of its own");
  CheckEq(f.Listings(), "1", "and the database listing was never read again");
}

FED_TEST(TableVisibilityASecondConnectionSharesTheReRead) {
  LoadedCatalog f;
  f.Load();
  f.TableAppearsAtTheService();
  duckdb::Connection other(f.t.db);
  CheckEq(Answer(other, RETURNS), "9", "a second connection finds the table created after the listing");
  CheckEq(f.Loads(), "2", "with one re-read");
  CheckEq(f.t.Scalar(RETURNS), "9", "the first connection then reads it");
  CheckEq(f.Loads(), "2", "without re-reading: the catalog is shared");
}

FED_TEST(TableVisibilityTwoConnectionsMissingAtOnceShareOneReRead) {
  LoadedCatalog f;
  f.Load();
  f.TableAppearsAtTheService();
  duckdb::Connection other(f.t.db);
  Gate listing;
  const auto first = std::this_thread::get_id();
  string second_answer;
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
    if (op == "ListTableMetadata" && std::this_thread::get_id() == first) {
      listing.Release();
    }
  };
  second = std::thread([&] {
    listing.Wait();
    second_answer = Answer(other, RETURNS);
  });
  CheckEq(f.t.Scalar(RETURNS), "9", "the first connection re-reads the namespace's tables and finds the table");
  listing.Release();
  second.join();
  CheckEq(second_answer, "9", "the second connection, missing the same name meanwhile, finds it too");
  CheckEq(f.Loads(), "2", "after one re-read shared by both");
}

FED_TEST(TableVisibilityAnOpenTransactionSeesATableAnotherConnectionAdmitted) {
  LoadedCatalog f;
  f.Load();
  f.t.Query("BEGIN");
  CheckEq(f.t.Scalar(ORDERS), "3", "a transaction reads the listed namespace");
  f.TableAppearsAtTheService();
  duckdb::Connection other(f.t.db);
  CheckEq(Answer(other, RETURNS), "9", "another connection admits the new table meanwhile");
  CheckEq(f.Loads(), "2", "with one re-read");
  CheckEq(f.t.Scalar(RETURNS), "9", "the open transaction reads the admitted table");
  CheckEq(f.Loads(), "2", "without a re-read of its own");
  CheckEq(f.t.Scalar(ORDERS), "3", "and the table it read before");
  f.t.Query("COMMIT");
  CheckEq(f.Loads(), "2", "and nothing was listed again");
}

FED_TEST(TableVisibilityAnOpenTransactionKeepsTheGenerationItRead) {
  LoadedCatalog f;
  f.Load();
  duckdb::Connection other(f.t.db);
  other.Query("BEGIN");
  CheckEq(Answer(other, ORDERS), "3", "a transaction on another connection reads the loaded namespace");
  f.TableAppearsAtTheService();
  CheckEq(f.t.Scalar(RETURNS), "9", "the first connection's miss publishes a new generation");
  f.t.InTransaction([&](ClientContext &context) {
    auto &catalog = Catalog::GetCatalog(context, Identifier("ath")).Cast<FederationCatalog>();
    CheckEq(std::to_string(catalog.RetiredStateCount()), "1", "the generation the open transaction read stays pinned");
  });
  CheckEq(Answer(other, ORDERS), "3", "the transaction still reads");
  other.Query("COMMIT");
  f.t.InTransaction([&](ClientContext &context) {
    auto &catalog = Catalog::GetCatalog(context, Identifier("ath")).Cast<FederationCatalog>();
    CheckEq(std::to_string(catalog.RetiredStateCount()), "0", "and the old generation goes when the transaction ends");
  });
}

FED_TEST(TableVisibilityAStaleGenerationHandedToALookupIsRedirected) {
  LoadedCatalog f;
  f.Load();
  f.TableAppearsAtTheService();
  f.t.InTransaction([&](ClientContext &context) {
    auto &catalog = Catalog::GetCatalog(context, Identifier("ath")).Cast<FederationCatalog>();
    const EntryLookupInfo lookup(CatalogType::TABLE_ENTRY,
                                 QualifiedName(Identifier("ath"), Identifier("sales"), Identifier("returns")));
    auto transaction = catalog.GetCatalogTransaction(context);
    auto stale = catalog.LookupSchema(transaction, EntryLookupInfo::SchemaLookup(lookup, {Identifier("sales")}),
                                      OnEntryNotFound::RETURN_NULL);
    Check(stale != nullptr, "the lookup holds the generation published before the miss");
    duckdb::Connection other(f.t.db);
    CheckEq(Answer(other, RETURNS), "9", "another connection's miss publishes a new generation meanwhile");
    CheckEq(f.Loads(), "2", "with one re-read");
    auto entry = stale->LookupEntry(transaction, lookup);
    Check(entry && entry->name.GetIdentifierName() == "returns",
          "the lookup on the stale generation is redirected to the published one and finds the table");
    CheckEq(f.Loads(), "2", "without a re-read of its own");
  });
  CheckEq(f.ReReads(), "1", "one re-read was logged, the other connection's");
}

FED_TEST(TableVisibilityAnOpenTransactionReReadsForItsOwnMiss) {
  LoadedCatalog f;
  f.Load();
  f.t.Query("BEGIN");
  CheckEq(f.t.Scalar(ORDERS), "3", "a transaction reads the listed namespace");
  f.TableAppearsAtTheService();
  CheckEq(f.t.Scalar(RETURNS), "9", "the new table reads inside the transaction");
  CheckEq(f.Loads(), "2", "after one re-read");
  CheckEq(f.t.Scalar(RETURNS), "9", "and reads again in it");
  CheckEq(f.t.Scalar(ORDERS), "3", "as does the table read before the re-read");
  f.t.Query("COMMIT");
  CheckEq(f.t.Scalar(RETURNS), "9", "and after the commit");
  CheckEq(f.Loads(), "2", "without another re-read");
}

FED_TEST(TableVisibilityAFailedReReadIsTheServiceError) {
  LoadedCatalog f;
  f.Load();
  f.TableAppearsAtTheService();
  f.athena.override_op["ListTableMetadata"] = FakeResponse::Error(400, "InvalidRequestException", "listing refused");
  const auto error = f.t.QueryError(RETURNS);
  Check(Contains(error, "listing refused"),
        "when the namespace's tables cannot be re-read the statement fails with "
        "the service's answer: " +
            error);
  Check(!Contains(error, "does not exist"), "never as a missing table: " + error);
  CheckEq(f.Loads(), "2", "after the one failed re-read");
  CheckEq(f.t.Scalar(ORDERS), "3", "the tables listed before still read");
  CheckEq(Joined(f.t.Rows(SALES_TABLES)), "orders", "and the namespace keeps the listing it had");
  CheckEq(f.Loads(), "2", "without another read");
  f.athena.override_op.erase("ListTableMetadata");
  CheckEq(f.t.Scalar(RETURNS), "9", "a later statement re-reads the listing and finds the table");
  CheckEq(f.Loads(), "3", "with one more read");
}

FED_TEST(TableVisibilityAFailedReReadInsideATransactionKeepsReportingTheServiceError) {
  LoadedCatalog f;
  f.Load();
  f.TableAppearsAtTheService();
  f.athena.override_op["ListTableMetadata"] = FakeResponse::Error(400, "InvalidRequestException", "listing refused");
  f.t.Query("BEGIN");
  Check(Contains(f.t.QueryError(RETURNS), "listing refused"), "the first failed re-read fails the statement");
  const auto again = f.t.QueryError(RETURNS);
  Check(Contains(again, "listing refused") && !Contains(again, "does not exist"),
        "the same lookup in that transaction re-reads again and reports the service's answer again: " + again);
  CheckEq(f.Loads(), "3", "two failed re-reads, since a failed one leaves no memo");
  f.t.Query("ROLLBACK");
  f.athena.override_op.erase("ListTableMetadata");
  CheckEq(f.t.Scalar(RETURNS), "9", "a later transaction re-reads and finds the table");
}

FED_TEST(TableVisibilityAReReadThatRetypesAColumnReplansItsReads) {
  LoadedCatalog f;
  f.athena.AddTable("sales", Table("shelf", {{"v", "int"}}), "SELECT 7::INTEGER AS v");
  const char *shelf = "SELECT v FROM ath.sales.shelf";
  const char *described_shelf = "SELECT * FROM (SELECT v FROM ath.sales.shelf) s";
  CheckEq(f.t.Scalar(shelf), "7", "the column reads as listed");
  CheckEq(LocalTypes(f.t, shelf), "INTEGER", "planned with the listed type");
  CheckEq(f.t.Scalar(described_shelf), "7", "a fragment the engine describes reads it too");
  Check(f.athena.MetadataQueryCount() == 1, "costing its metadata query once");
  auto &tables = f.athena.databases["AwsDataCatalog"]["sales"];
  tables.erase(
      std::remove_if(tables.begin(), tables.end(), [](const MockTable &table) { return table.name == "shelf"; }),
      tables.end());
  f.athena.AddTable("sales", Table("shelf", {{"v", "string"}}), "SELECT '7' AS v");
  Check(Contains(f.t.QueryError(shelf), "CALL athena_clear_cache()"),
        "after the service retypes the column, the read refuses the arriving type and names the call");
  f.TableAppearsAtTheService();
  CheckEq(f.t.Scalar(RETURNS), "9", "a miss re-reads the namespace's tables");
  CheckEq(DeclaredColumns(f.t, "shelf"), "v:VARCHAR", "the fresh listing carries the new type");
  CheckEq(LocalTypes(f.t, shelf), "VARCHAR", "the read is planned with it");
  CheckEq(f.t.Scalar(shelf), "7", "and answers");
  CheckEq(f.t.Scalar(described_shelf), "7", "the described fragment answers as well");
  Check(f.athena.MetadataQueryCount() == 2,
        "through a new metadata query: the re-read that retyped a column emptied the cached fragment schemas");
}

FED_TEST(TableVisibilityAReReadThatDropsATableEmptiesTheCachedFragmentSchemas) {
  LoadedCatalog f;
  const char *described = "SELECT * FROM (SELECT id FROM ath.sales.orders WHERE id = 1) one";
  CheckEq(f.t.Scalar(described), "1", "a fragment the engine describes reads");
  Check(f.athena.MetadataQueryCount() == 1, "costing its metadata query once");
  f.athena.databases["AwsDataCatalog"]["sales"].clear();
  f.TableAppearsAtTheService();
  CheckEq(f.t.Scalar(RETURNS), "9", "a miss re-reads the namespace's tables, which no longer list orders");
  f.athena.AddTable("sales", Table("orders", {{"id", "string"}}), "SELECT '1' AS id");
  f.athena.AddTable("sales", Table("later", {{"id", "bigint"}}), "SELECT 2::BIGINT AS id");
  CheckEq(f.t.Scalar("SELECT id FROM ath.sales.later"), "2", "a miss re-reads them again, now with orders re-created");
  CheckEq(f.t.Scalar(described), "1", "the described fragment over the re-created table answers");
  Check(f.athena.MetadataQueryCount() == 2,
        "through a new metadata query: the re-read that dropped the table emptied the cached fragment schemas");
}

FED_TEST(TableVisibilityAReReadThatOnlyAddsATableKeepsTheCachedFragmentSchemas) {
  LoadedCatalog f;
  const char *described = "SELECT * FROM (SELECT count(*) FROM ath.sales.orders) counted";
  CheckEq(f.t.Scalar(described), "3", "a fragment the engine describes reads");
  CheckEq(f.t.Scalar(described), "3", "and reads again");
  Check(f.athena.MetadataQueryCount() == 1, "from its cached schema");
  f.TableAppearsAtTheService();
  CheckEq(f.t.Scalar(RETURNS), "9", "a miss re-reads the namespace's tables");
  const auto described_count = f.athena.MetadataQueryCount();
  CheckEq(f.t.Scalar(described), "3", "the fragment read before still answers");
  Check(f.athena.MetadataQueryCount() == described_count,
        "from its cached schema: the re-read that only added a table kept it");
}

FED_TEST(TableVisibilityAMissAfterTheReReadIsReportedAsMissing) {
  LoadedCatalog f;
  f.Load();
  const auto error = f.t.QueryError(NOPE);
  Check(Contains(error, "Table with name nope does not exist"),
        "a name the re-read listing still lacks is missing: " + error);
  CheckEq(f.Loads(), "2", "after one re-read");
  CheckEq(f.ReReads(), "1", "which is logged");
  CheckEq(f.t.Scalar(ORDERS), "3", "the listed table still reads");
  CheckEq(f.Loads(), "2", "from the re-read listing");
}

FED_TEST(TableVisibilityBindOnlyStatementsFindTheNewTable) {
  LoadedCatalog f;
  f.Load();
  f.TableAppearsAtTheService("explained");
  Check(!f.t.Rows("EXPLAIN SELECT id FROM ath.sales.explained").empty(), "EXPLAIN binds the new table");
  CheckEq(f.Loads(), "2", "EXPLAIN re-read the namespace's tables once");
  f.TableAppearsAtTheService("described");
  CheckEq(f.t.Described("ath.sales.described"), "id|BIGINT", "DESCRIBE sees the next new table's column");
  CheckEq(f.Loads(), "3", "DESCRIBE re-read them once");
  f.TableAppearsAtTheService("prepared");
  f.t.Query("PREPARE prepared_rows AS SELECT id FROM ath.sales.prepared");
  CheckEq(f.Loads(), "4", "PREPARE re-read them once");
  CheckEq(f.t.Scalar("EXECUTE prepared_rows"), "9", "the prepared statement executes");
  CheckEq(f.t.Scalar("EXECUTE prepared_rows"), "9", "twice");
  CheckEq(f.t.Described("ath.sales.explained"), "id|BIGINT", "and the first new table describes");
  CheckEq(f.Loads(), "4", "none of which re-read the listing again");
}

FED_TEST(TableVisibilityStatementsPreparedBeforeTheReReadStillAnswer) {
  LoadedCatalog f;
  f.t.Query("PREPARE orders_count AS SELECT count(*) FROM ath.sales.orders");
  CheckEq(f.t.Scalar("EXECUTE orders_count"), "3", "a prepared statement answers before the re-read");
  f.TableAppearsAtTheService();
  CheckEq(f.t.Scalar(RETURNS), "9", "the re-read admits the new table");
  CheckEq(f.t.Scalar("EXECUTE orders_count"), "3", "and the statement prepared before it still answers");
  CheckEq(f.t.Scalar(ORDERS), "3", "as does a fresh read of the table listed before");
  CheckEq(f.t.Described("ath.sales.orders"), "id|BIGINT;name|VARCHAR;amount|DECIMAL(10,2);day|DATE",
          "which still describes");
  CheckEq(f.Loads(), "2", "all from the re-read listing");
}

FED_TEST(TableVisibilityListingsShowTheReReadTables) {
  LoadedCatalog f;
  f.Load();
  CheckEq(Joined(f.t.Rows(SALES_TABLES)), "orders", "a listing shows the tables loaded at first reference");
  f.TableAppearsAtTheService();
  CheckEq(Joined(f.t.Rows(SALES_TABLES)), "orders", "a listing alone does not re-read a loaded namespace");
  CheckEq(f.t.Scalar(RETURNS), "9", "a lookup miss does");
  CheckEq(Joined(f.t.Rows(SALES_TABLES)), "orders;returns", "and the listing then shows the new table");
  CheckEq(f.Loads(), "2", "without listing the namespace again");
}

FED_TEST(TableVisibilityTheReReadDropsATableGoneAtTheService) {
  LoadedCatalog f;
  f.Load();
  auto &tables = f.athena.databases["AwsDataCatalog"]["sales"];
  tables.clear();
  f.TableAppearsAtTheService();
  CheckEq(f.t.Scalar(RETURNS), "9", "a miss re-reads the namespace's tables");
  CheckEq(Joined(f.t.Rows(SALES_TABLES)), "returns", "and the fresh listing no longer has the table dropped behind it");
  Check(Contains(f.t.QueryError(ORDERS), "does not exist"), "which is now missing");
  CheckEq(f.Loads(), "3", "after the miss re-read the listing once more");
}

FED_TEST(TableVisibilityUnderUseABareNameReReadsOncePerTransaction) {
  LoadedCatalog f;
  f.Load();
  f.t.Query("USE ath.sales");
  f.TableAppearsAtTheService();
  CheckEq(f.t.Scalar("SELECT id FROM returns"), "9", "a bare name of a table created after the listing reads");
  CheckEq(f.Loads(), "2", "with one re-read");
  Check(Contains(f.t.QueryError("SELECT * FROM nope"), "does not exist"), "a bare missing name is reported");
  CheckEq(f.Loads(), "3", "after one re-read of its own");
  CheckEq(f.t.Scalar("SELECT count(*) FROM orders"), "3", "a bare listed name reads");
  CheckEq(f.Loads(), "3", "without any");
}

FED_TEST(TableVisibilityUnderUseABareNameOfAnotherCatalogProbesTheSchemaFirst) {
  LoadedCatalog f;
  f.Load();
  f.t.Query("CREATE TABLE memory.main.local_rows AS SELECT 1 AS id");
  f.t.Query("USE ath.sales");
  Check(Contains(f.t.QueryError("SELECT * FROM local_rows"), "does not exist"),
        "a bare name of another catalog is not on the search path under USE of an Athena namespace");
  CheckEq(f.Loads(), "2", "and its probe of that namespace re-read the tables once");
  CheckEq(f.t.Scalar("SELECT count(*) FROM memory.main.local_rows"), "1", "the full name reads");
  CheckEq(f.Loads(), "2", "without a probe");
  f.athena.override_op["ListTableMetadata"] = FakeResponse::Error(400, "InvalidRequestException", "listing refused");
  const auto error = f.t.QueryError("SELECT * FROM local_rows");
  Check(Contains(error, "listing refused"),
        "while the tables cannot be re-read, the probe fails the statement with the service's answer: " + error);
  f.athena.override_op.erase("ListTableMetadata");
  CheckEq(f.t.Scalar("SELECT count(*) FROM orders"), "3", "a bare name of the namespace still reads");
}

FED_TEST(TableVisibilityClearCacheAfterAReReadReadsEverythingAgain) {
  LoadedCatalog f;
  f.Load();
  f.TableAppearsAtTheService();
  CheckEq(f.t.Scalar(RETURNS), "9", "a miss re-reads the namespace's tables");
  ClearAthenaCache(f.t);
  CheckEq(f.t.Scalar(RETURNS), "9", "the statement after the clear reads the table");
  CheckEq(f.Listings() + " listings, " + f.Loads() + " loads", "2 listings, 3 loads",
          "from a fresh database listing and a fresh namespace listing");
  CheckEq(f.t.Scalar(ORDERS), "3", "and the table listed at first reference reads too");
  CheckEq(f.Loads(), "3", "from that listing");
}
