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
const char FETCHED[] = "Athena: table ";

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

  string Fetches() { return fedtest::Fetches(athena); }

  string Listings() { return std::to_string(athena.Count("ListDatabases")); }

  string Reads() { return ReadsOf(athena); }

  string FetchLogLines() {
    const auto lines = LogLines(t, FETCHED);
    return std::to_string(std::count_if(lines.begin(), lines.end(),
                                        [](const string &line) { return Contains(line, "read on its own"); }));
  }

  string Retired() {
    string count;
    t.InTransaction(
        [&](ClientContext &context) { count = std::to_string(AthenaCatalogOf(context).RetiredStateCount()); });
    return count;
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
  CheckEq(f.Fetches(), "1", "at the cost of one read of that table's own metadata");
  CheckEq(f.Loads(), "1", "without listing the namespace's tables again");
  CheckEq(f.Listings(), "1", "and without re-reading the database listing");
  CheckEq(f.FetchLogLines(), "1", "the read is logged once");
  CheckEq(f.t.Scalar(RETURNS), "9", "the next reference finds the admitted table");
  CheckEq(f.t.Scalar(ORDERS), "3", "the tables listed before still read");
  CheckEq(f.Reads(), "1 fetches, 1 loads", "and nothing is read again");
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
  CheckEq(f.Reads(), "1 fetches, 1 loads", "through one read of its metadata");
}

FED_TEST(TableVisibilityANamespaceListedByTheLookupItselfIsNotFetched) {
  LoadedCatalog f;
  Check(Contains(f.t.QueryError(NOPE), "does not exist"), "a missing table in an unloaded namespace is reported");
  CheckEq(f.Loads(), "1", "after the one listing the lookup itself read");
  CheckEq(f.Fetches(), "0", "without reading the name on its own, since the listing is fresh");
  CheckEq(f.FetchLogLines(), "0", "and nothing logged as a read");
}

FED_TEST(TableVisibilityALookupThatMayReturnNullReadsNothing) {
  LoadedCatalog f;
  f.Load();
  f.TableAppearsAtTheService();
  f.t.InTransaction([&](ClientContext &context) {
    auto &catalog = Catalog::GetCatalog(context, Identifier("ath")).Cast<FederationCatalog>();
    const EntryLookupInfo lookup(CatalogType::TABLE_ENTRY,
                                 QualifiedName(Identifier("ath"), Identifier("sales"), Identifier("returns")));
    auto transaction = catalog.GetCatalogTransaction(context);
    auto schema = catalog.LookupSchema(transaction, EntryLookupInfo::SchemaLookup(lookup, {Identifier("sales")}),
                                       OnEntryNotFound::RETURN_NULL);
    Check(schema && !schema->LookupEntry(transaction, lookup), "a lookup that may return null misses the new table");
    Check(!schema->LookupEntry(transaction, lookup), "as does a second one");
    CheckEq(f.Fetches(), "0", "and neither reads it, since a name probed once may be a file, a frame or a function");
  });
  CheckEq(f.t.Scalar(RETURNS), "9", "a statement that cannot resolve the name any other way reads it");
  CheckEq(f.Fetches(), "1", "once");
}

FED_TEST(TableVisibilityAMissFetchesOncePerTransaction) {
  LoadedCatalog f;
  f.Load();
  f.t.Query("BEGIN");
  for (int i = 0; i < 3; i++) {
    Check(Contains(f.t.QueryError(NOPE), "does not exist"), "a name the service lacks is missing");
  }
  CheckEq(f.Fetches(), "1", "three statements in one transaction read the name once");
  f.t.Query("ROLLBACK");
  Check(Contains(f.t.QueryError(NOPE), "does not exist"), "a statement naming it fails as before");
  CheckEq(f.Fetches(), "2", "a later transaction reads the name once more");
  Check(Contains(f.t.QueryError(NOPE), "does not exist"), "and again");
  CheckEq(f.Fetches(), "3", "once per transaction");
  CheckEq(f.t.Scalar(ORDERS), "3", "the listed table reads after the misses");
  CheckEq(f.Reads() + ", " + f.Listings() + " listings", "3 fetches, 1 loads, 1 listings",
          "without a read of its own, and no listing was ever read again");
}

FED_TEST(TableVisibilityASecondConnectionSharesTheAdmission) {
  LoadedCatalog f;
  f.Load();
  f.TableAppearsAtTheService();
  duckdb::Connection other(f.t.db);
  CheckEq(Answer(other, RETURNS), "9", "a second connection finds the table created after the listing");
  CheckEq(f.Fetches(), "1", "with one read of its metadata");
  CheckEq(f.t.Scalar(RETURNS), "9", "the first connection then reads it");
  CheckEq(f.Fetches(), "1", "without a read of its own: the admitted table is shared");
}

FED_TEST(TableVisibilityTwoConnectionsMissingAtOnceAdmitOneEntry) {
  LoadedCatalog f;
  f.Load();
  f.TableAppearsAtTheService();
  duckdb::Connection other(f.t.db);
  Gate fetching;
  Gate started;
  const auto first = std::this_thread::get_id();
  string second_answer;
  std::thread second;
  struct Finish {
    Gate &fetching;
    Gate &started;
    std::thread &second;
    MockAthena &athena;
    ~Finish() {
      fetching.Release();
      started.Release();
      if (second.joinable()) {
        second.join();
      }
      athena.on_rpc = nullptr;
    }
  } finish{fetching, started, second, f.athena};
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
    if (op == "GetTableMetadata" && std::this_thread::get_id() == first) {
      fetching.Release();
      started.Wait();
    }
  };
  second = std::thread([&] {
    fetching.Wait();
    started.Release();
    second_answer = Answer(other, RETURNS);
  });
  CheckEq(f.t.Scalar(RETURNS), "9", "the first connection reads the table's metadata and finds it");
  fetching.Release();
  second.join();
  CheckEq(second_answer, "9", "the second connection, missing the same name meanwhile, finds it too");
  Check(f.Fetches() == "1" || f.Fetches() == "2",
        "the reads take turns under the namespace's lock, so the second connection reads the name at most once: " +
            f.Fetches());
  CheckEq(f.t.Scalar("SELECT count(*) FROM duckdb_tables() WHERE database_name = 'ath' AND table_name = 'returns'"),
          "1", "and the table was admitted once");
}

FED_TEST(TableVisibilityAnOpenTransactionSeesATableAnotherConnectionAdmitted) {
  LoadedCatalog f;
  f.Load();
  f.t.Query("BEGIN");
  CheckEq(f.t.Scalar(ORDERS), "3", "a transaction reads the listed namespace");
  f.TableAppearsAtTheService();
  duckdb::Connection other(f.t.db);
  CheckEq(Answer(other, RETURNS), "9", "another connection admits the new table meanwhile");
  CheckEq(f.Fetches(), "1", "with one read of its metadata");
  CheckEq(f.t.Scalar(RETURNS), "9", "the open transaction reads the admitted table");
  CheckEq(f.Fetches(), "1", "without a read of its own");
  CheckEq(f.t.Scalar(ORDERS), "3", "and the table it read before");
  f.t.Query("COMMIT");
  CheckEq(f.Retired(), "0", "the admission published no new generation, so none was retired");
}

FED_TEST(TableVisibilityAnOpenTransactionFetchesForItsOwnMiss) {
  LoadedCatalog f;
  f.Load();
  f.t.Query("BEGIN");
  CheckEq(f.t.Scalar(ORDERS), "3", "a transaction reads the listed namespace");
  f.TableAppearsAtTheService();
  CheckEq(f.t.Scalar(RETURNS), "9", "the new table reads inside the transaction");
  CheckEq(f.Fetches(), "1", "after one read of its metadata");
  CheckEq(f.t.Scalar(RETURNS), "9", "and reads again in it");
  CheckEq(f.t.Scalar(ORDERS), "3", "as does the table read before");
  f.t.Query("COMMIT");
  CheckEq(f.t.Scalar(RETURNS), "9", "and after the commit");
  CheckEq(f.Fetches(), "1", "without another read");
}

FED_TEST(TableVisibilityAMissInsideATransactionStaysMissingUntilItEnds) {
  LoadedCatalog f;
  f.Load();
  f.t.Query("BEGIN");
  Check(Contains(f.t.QueryError(RETURNS), "does not exist"), "a table the service does not list yet is missing");
  CheckEq(f.Fetches(), "1", "after one read of the name");
  f.t.Query("ROLLBACK");
  f.t.Query("BEGIN");
  Check(Contains(f.t.QueryError(RETURNS), "does not exist"), "a new transaction reads the name again");
  CheckEq(f.Fetches(), "2", "once");
  f.TableAppearsAtTheService();
  Check(Contains(f.t.QueryError(RETURNS), "does not exist"),
        "a table created after that read stays unseen for the rest of the transaction");
  CheckEq(f.Fetches(), "2", "which reads nothing more");
  f.t.Query("ROLLBACK");
  CheckEq(f.t.Scalar(RETURNS), "9", "the next transaction finds it");
  CheckEq(f.Fetches(), "3", "with one read");
}

FED_TEST(TableVisibilityAFailedFetchIsTheServiceError) {
  LoadedCatalog f;
  f.Load();
  f.TableAppearsAtTheService();
  RefuseFetches(f.athena);
  const auto error = f.t.QueryError(RETURNS);
  Check(Contains(error, LOOKUP_REFUSED),
        "when the table's metadata cannot be read the statement fails with the service's answer: " + error);
  Check(!Contains(error, "does not exist"), "never as a missing table: " + error);
  CheckEq(f.Fetches(), "1", "after the one failed read");
  CheckEq(f.t.Scalar(ORDERS), "3", "the tables listed before still read");
  CheckEq(Joined(f.t.Rows(SALES_TABLES)), "orders", "and the namespace keeps the listing it had");
  CheckEq(f.Reads(), "1 fetches, 1 loads", "without another read");
  AllowFetches(f.athena);
  CheckEq(f.t.Scalar(RETURNS), "9", "a later statement reads the metadata and finds the table");
  CheckEq(f.Fetches(), "2", "with one more read");
}

FED_TEST(TableVisibilityAFailedFetchInsideATransactionKeepsReportingTheServiceError) {
  LoadedCatalog f;
  f.Load();
  f.TableAppearsAtTheService();
  RefuseFetches(f.athena);
  f.t.Query("BEGIN");
  Check(Contains(f.t.QueryError(RETURNS), LOOKUP_REFUSED), "the first failed read fails the statement");
  const auto again = f.t.QueryError(RETURNS);
  Check(Contains(again, LOOKUP_REFUSED) && !Contains(again, "does not exist"),
        "the same lookup in that transaction reads again and reports the service's answer again: " + again);
  CheckEq(f.Fetches(), "2", "two failed reads, since a failed one leaves no memo");
  f.t.Query("ROLLBACK");
  AllowFetches(f.athena);
  CheckEq(f.t.Scalar(RETURNS), "9", "a later transaction reads the metadata and finds the table");
}

FED_TEST(TableVisibilityAnAdmissionKeepsTheCachedFragmentSchemas) {
  LoadedCatalog f;
  const char *described = "SELECT * FROM (SELECT count(*) FROM ath.sales.orders) counted";
  CheckEq(f.t.Scalar(described), "3", "a fragment the engine describes reads");
  CheckEq(f.t.Scalar(described), "3", "and reads again");
  Check(f.athena.MetadataQueryCount() == 1, "from its cached schema");
  f.TableAppearsAtTheService();
  CheckEq(f.t.Scalar(RETURNS), "9", "a miss admits the new table");
  CheckEq(f.t.Scalar(described), "3", "the fragment read before still answers");
  Check(f.athena.MetadataQueryCount() == 1, "from its cached schema: a new table changes no fragment");
}

FED_TEST(TableVisibilityAMissAfterTheFetchIsReportedAsMissing) {
  LoadedCatalog f;
  f.Load();
  const auto error = f.t.QueryError(NOPE);
  Check(Contains(error, "Table with name nope does not exist"),
        "a name the service does not know is missing: " + error);
  CheckEq(f.Fetches(), "1", "after one read of the name");
  CheckEq(f.FetchLogLines(), "1", "which is logged");
  CheckEq(f.t.Scalar(ORDERS), "3", "the listed table still reads");
  CheckEq(f.Reads(), "1 fetches, 1 loads", "from the listing it had");
}

FED_TEST(TableVisibilityBindOnlyStatementsFindTheNewTable) {
  LoadedCatalog f;
  f.Load();
  f.TableAppearsAtTheService("explained");
  Check(!f.t.Rows("EXPLAIN SELECT id FROM ath.sales.explained").empty(), "EXPLAIN binds the new table");
  CheckEq(f.Fetches(), "1", "EXPLAIN read its metadata once");
  f.TableAppearsAtTheService("described");
  CheckEq(f.t.Described("ath.sales.described"), "id|BIGINT", "DESCRIBE sees the next new table's column");
  CheckEq(f.Fetches(), "2", "DESCRIBE read it once");
  f.t.Query("SET athena_poll_ms = 2");
  f.TableAppearsAtTheService("prepared");
  f.t.Query("PREPARE prepared_rows AS SELECT id FROM ath.sales.prepared");
  CheckEq(f.Fetches(), "3", "PREPARE read it once, and the SET between the statements read nothing");
  CheckEq(f.t.Scalar("EXECUTE prepared_rows"), "9", "the prepared statement executes");
  CheckEq(f.t.Scalar("EXECUTE prepared_rows"), "9", "twice");
  CheckEq(f.t.Described("ath.sales.explained"), "id|BIGINT", "and the first new table describes");
  CheckEq(f.Reads(), "3 fetches, 1 loads", "none of which read anything again");
}

FED_TEST(TableVisibilityStatementsPreparedBeforeTheAdmissionStillAnswer) {
  LoadedCatalog f;
  f.t.Query("PREPARE orders_count AS SELECT count(*) FROM ath.sales.orders");
  CheckEq(f.t.Scalar("EXECUTE orders_count"), "3", "a prepared statement answers before the admission");
  f.TableAppearsAtTheService();
  CheckEq(f.t.Scalar(RETURNS), "9", "a miss admits the new table");
  CheckEq(f.t.Scalar("EXECUTE orders_count"), "3", "and the statement prepared before it still answers");
  CheckEq(f.t.Scalar(ORDERS), "3", "as does a fresh read of the table listed before");
  CheckEq(f.t.Described("ath.sales.orders"), "id|BIGINT;name|VARCHAR;amount|DECIMAL(10,2);day|DATE",
          "which still describes");
  CheckEq(f.Reads(), "1 fetches, 1 loads", "all from the listing it had");
}

FED_TEST(TableVisibilityListingsShowTheAdmittedTable) {
  LoadedCatalog f;
  f.Load();
  CheckEq(Joined(f.t.Rows(SALES_TABLES)), "orders", "a listing shows the tables loaded at first reference");
  f.TableAppearsAtTheService();
  CheckEq(Joined(f.t.Rows(SALES_TABLES)), "orders", "a listing alone reads nothing for a loaded namespace");
  CheckEq(f.Fetches(), "0", "and admits nothing");
  CheckEq(f.t.Scalar(RETURNS), "9", "a lookup miss does");
  CheckEq(Joined(f.t.Rows(SALES_TABLES)), "orders;returns", "and the listing then shows the admitted table");
  CheckEq(f.t.Scalar("SELECT count(*) FROM duckdb_columns() WHERE database_name = 'ath' AND table_name = 'returns'"),
          "1", "with its column");
  CheckEq(f.Reads(), "1 fetches, 1 loads", "without listing the namespace again");
}

FED_TEST(TableVisibilityAMetadataErrorWithoutTheNotFoundCodeIsTheServiceError) {
  LoadedCatalog f;
  f.Load();
  f.athena.override_op["GetTableMetadata"] = FakeResponse::Error(400, "MetadataException", "Entity Not Found");
  const auto error = f.t.QueryError(NOPE);
  Check(Contains(error, "MetadataException") && !Contains(error, "does not exist"),
        "a MetadataException without the service's EntityNotFoundException code fails the statement instead of reading "
        "as a miss: " +
            error);
  CheckEq(f.Fetches(), "1", "after one read");
  f.athena.override_op.erase("GetTableMetadata");
  Check(Contains(f.t.QueryError(NOPE), "does not exist"), "the service's full answer reads as a miss");
}

FED_TEST(TableVisibilityATableRecreatedWithOtherColumnsNamesTheRemedy) {
  LoadedCatalog f;
  f.Load();
  f.athena.DropTable("sales", "orders");
  f.athena.AddTable("sales", Table("orders", {{"id", "bigint"}}), "SELECT 7::BIGINT AS id");
  const auto error = f.t.QueryError("SELECT * FROM ath.sales.orders");
  Check(Contains(error, "athena_clear_cache"),
        "a read of a table re-created behind the catalog names the clear as its remedy: " + error);
}

FED_TEST(TableVisibilityATableNamedLikeAnAdmittedViewsBackingReadsItsOwnRows) {
  LoadedCatalog f;
  f.Load();
  auto view = Table("v", {{"id", "int"}});
  view.table_type = "VIRTUAL_VIEW";
  f.athena.AddView("sales", view, "SELECT 5 AS id");
  f.athena.AddTable("sales", Table("__fed_view_v", {{"id", "bigint"}}), "SELECT 99::BIGINT AS id");
  CheckEq(f.t.Scalar("SELECT id FROM ath.sales.v"), "5",
          "a view created after the listing is admitted on its first reference");
  NoPushdown(f.t);
  CheckEq(f.t.Scalar("SELECT id FROM ath.sales.__fed_view_v"), "99",
          "a scan of a table whose name begins like the view's hidden backing entry reads its own rows");
}

FED_TEST(TableVisibilityAMetadataErrorWhoseCodeOnlyBeginsWithTheNotFoundCodeIsTheServiceError) {
  LoadedCatalog f;
  f.Load();
  f.athena.override_op["GetTableMetadata"] =
      FakeResponse::Error(400, "MetadataException",
                          "Entity Not Found (Service: AmazonDataCatalog; Status Code: 400; Error Code: "
                          "EntityNotFoundExceptionLike; Request ID: mock; Proxy: null)");
  const auto error = f.t.QueryError(NOPE);
  Check(Contains(error, "MetadataException") && !Contains(error, "does not exist"),
        "a code that only begins with EntityNotFoundException fails the statement instead of reading as a miss: " +
            error);
  CheckEq(f.Fetches(), "1", "after one read");
}

FED_TEST(TableVisibilityADroppedTableStaysListedUntilTheListingIsReadAgain) {
  LoadedCatalog f;
  f.Load();
  f.athena.DropTable("sales", "orders");
  f.TableAppearsAtTheService();
  CheckEq(f.t.Scalar(RETURNS), "9", "a miss admits a new table");
  CheckEq(Joined(f.t.Rows(SALES_TABLES)), "orders;returns",
          "and leaves the table dropped behind the catalog listed, since only a listing can drop it");
  CheckEq(f.t.Scalar(ORDERS), "3", "which still reads from the entry it had");
  ClearAthenaCache(f.t);
  CheckEq(Joined(f.t.Rows(SALES_TABLES)), "returns", "the listing read after the clear no longer has it");
  Check(Contains(f.t.QueryError(ORDERS), "does not exist"), "and it is missing");
}

FED_TEST(TableVisibilityUnderUseABareNameFetchesOncePerTransaction) {
  LoadedCatalog f;
  f.Load();
  f.t.Query("USE ath.sales");
  f.TableAppearsAtTheService();
  CheckEq(f.t.Scalar("SELECT id FROM returns"), "9", "a bare name of a table created after the listing reads");
  CheckEq(f.Fetches(), "1", "with one read of its metadata");
  Check(Contains(f.t.QueryError("SELECT * FROM nope"), "does not exist"), "a bare missing name is reported");
  CheckEq(f.Fetches(), "2", "after one read of its own");
  CheckEq(f.t.Scalar("SELECT count(*) FROM orders"), "3", "a bare listed name reads");
  CheckEq(f.Reads(), "2 fetches, 1 loads", "without any read");
}

FED_TEST(TableVisibilityUnderUseABareNameOfAnotherCatalogIsAMiss) {
  LoadedCatalog f;
  f.Load();
  f.t.Query("CREATE TABLE memory.main.local_rows AS SELECT 1 AS id");
  f.t.Query("USE ath.sales");
  Check(Contains(f.t.QueryError("SELECT * FROM local_rows"), "does not exist"),
        "a bare name of another catalog is not on the search path under USE of an Athena namespace");
  CheckEq(f.Fetches(), "1", "and its miss read the name once");
  CheckEq(f.t.Scalar("SELECT count(*) FROM memory.main.local_rows"), "1", "the full name reads");
  CheckEq(f.Fetches(), "1", "without a read");
  RefuseFetches(f.athena);
  const auto error = f.t.QueryError("SELECT * FROM local_rows");
  Check(Contains(error, LOOKUP_REFUSED),
        "while the name cannot be read, the miss fails the statement with the service's answer: " + error);
  AllowFetches(f.athena);
  CheckEq(f.t.Scalar("SELECT count(*) FROM orders"), "3", "a bare name of the namespace still reads");
  CheckEq(f.Loads(), "1", "and the namespace's tables were never listed again");
}

FED_TEST(TableVisibilityClearCacheAfterAnAdmissionReadsEverythingAgain) {
  LoadedCatalog f;
  f.Load();
  f.TableAppearsAtTheService();
  CheckEq(f.t.Scalar(RETURNS), "9", "a miss admits the new table");
  ClearAthenaCache(f.t);
  CheckEq(f.t.Scalar(RETURNS), "9", "the statement after the clear reads the table");
  CheckEq(ListingReads(f.athena), "2 listings, 2 schema loads",
          "from a fresh database listing and a fresh namespace listing that includes it");
  CheckEq(f.Fetches(), "1", "without reading the name on its own again");
  CheckEq(f.t.Scalar(ORDERS), "3", "and the table listed at first reference reads too");
  CheckEq(f.Loads(), "2", "from that listing");
}

FED_TEST(TableVisibilityAnAdmittedNameSpelledInAnotherCaseIsFound) {
  LoadedCatalog f;
  f.Load();
  f.TableAppearsAtTheService();
  CheckEq(f.t.Scalar("SELECT id FROM ath.sales.RETURNS"), "9", "a new table spelled in another case reads");
  CheckEq(f.Fetches(), "1", "after one read of the spelled name");
  CheckEq(Joined(f.t.Rows(SALES_TABLES)), "orders;returns", "registered under the name the service returns");
  CheckEq(f.t.Scalar(RETURNS), "9", "and its own spelling reads");
  CheckEq(f.Fetches(), "1", "without another read");
}

FED_TEST(TableVisibilityAViewCreatedAfterTheListingIsAdmittedAsAView) {
  LoadedCatalog f;
  f.Load();
  auto view = Table("recent", {{"id", "bigint"}});
  view.table_type = "VIRTUAL_VIEW";
  f.athena.AddView("sales", view, "SELECT 5::BIGINT AS id");
  CheckEq(f.t.Scalar("SELECT id FROM ath.sales.recent"), "5", "a view created after the listing reads");
  CheckEq(f.Fetches(), "1", "after one read of its metadata");
  CheckEq(f.t.Scalar("SELECT count(*) FROM duckdb_views() WHERE database_name = 'ath' AND view_name = 'recent'"), "1",
          "and it is listed as a view");
  CheckEq(f.t.Scalar("SELECT id FROM ath.sales.recent"), "5", "which reads again");
  CheckEq(f.Fetches(), "1", "without another read");
}

FED_TEST(TableVisibilityATableFetchedWithARepeatedColumnIsRefused) {
  LoadedCatalog f;
  f.Load();
  f.athena.AddTable("sales", Table("twice", {{"id", "bigint"}, {"ID", "bigint"}}), "SELECT 1::BIGINT AS id");
  const auto first = f.t.QueryError("SELECT * FROM ath.sales.twice");
  Check(Contains(first, "more than once"), "the statement that reads the table reports why it is refused: " + first);
  CheckEq(f.Fetches(), "1", "after one read, which registered the refusal");
  const auto second = f.t.QueryError("SELECT * FROM ath.sales.twice");
  Check(Contains(second, "more than once"), "the next statement reports it again: " + second);
  CheckEq(f.Fetches(), "1", "without reading the table again");
  CheckEq(f.t.Scalar(ORDERS), "3", "and the listed table reads");
}

FED_TEST(TableVisibilityATimeTravelLookupOfANewTableFetches) {
  LoadedCatalog f;
  f.Load();
  f.athena.store_query_rewrite = [](const string &sql) {
    return duckdb::StringUtil::Replace(sql, " AT (VERSION => 1)", "");
  };
  f.TableAppearsAtTheService();
  CheckEq(f.t.Scalar("SELECT id FROM ath.sales.returns AT (VERSION => 1)"), "9",
          "a time-travel read of a table created after the listing admits it and reads its snapshot");
  CheckEq(f.Fetches(), "1", "after one read of its metadata");
  CheckEq(f.t.Scalar(RETURNS), "9", "the current read answers too");
  CheckEq(f.Fetches(), "1", "without another");
  f.athena.store_query_rewrite = nullptr;
}

FED_TEST(TableVisibilityTwoScansOfANewTableInOneStatementFetchOnce) {
  LoadedCatalog f;
  f.Load();
  f.TableAppearsAtTheService();
  f.athena.AddTable("sales", Table("refunds", {{"id", "bigint"}}), "SELECT 9::BIGINT AS id");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.returns a JOIN ath.sales.returns b ON a.id = b.id"), "1",
          "a self join of a table created after the listing reads");
  CheckEq(f.Fetches(), "1", "after one read of its metadata for both scans");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.returns a JOIN ath.sales.refunds b ON a.id = b.id"), "1",
          "a join of the admitted table with a second new table reads");
  CheckEq(f.Fetches(), "2", "after one read of the second table's metadata");
}

FED_TEST(TableVisibilityAnAdmissionPublishesNoGeneration) {
  LoadedCatalog f;
  f.Load();
  duckdb::Connection holder(f.t.db);
  holder.BeginTransaction();
  CheckEq(Answer(holder, ORDERS), "3", "an open transaction on another connection pins the current generation");
  f.TableAppearsAtTheService();
  CheckEq(f.t.Scalar(RETURNS), "9", "a miss admits the new table");
  CheckEq(f.Retired(), "0", "into the generation every connection shares, so none was retired");
  CheckEq(Answer(holder, RETURNS), "9", "and the open transaction reads it");
  holder.Commit();
}

FED_TEST(TableVisibilityAMissNeverListsAnUnreferencedDatabaseForAHint) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  athena.AddTable("other", Table("orders_archive", {{"id", "bigint"}}), "SELECT 1::BIGINT AS id");
  FastPolling(t);
  AttachAthena(t);
  CheckEq(t.Scalar("SELECT current_setting('catalog_error_max_schemas') > 0"), "true",
          "the engine's hint walk visits other schemas");
  CheckEq(t.Scalar(ORDERS), "3", "a read lists sales");
  const auto sales_pages_before = TablePagesOf(athena, "sales");
  auto error = t.QueryError("SELECT * FROM ath.sales.order");
  Check(Contains(error, "does not exist") && Contains(error, "orders\""),
        "the typo is refused with a hint from the listed database: " + error);
  CheckEq(std::to_string(TablePagesOf(athena, "sales") - sales_pages_before), "0",
          "the miss lists sales no further; the name is read on its own");
  CheckEq(Fetches(athena), "1", "with one GetTableMetadata");
  CheckEq(std::to_string(TablePagesOf(athena, "other")), "0",
          "and reads no table page of a database the statement did not name");
}
