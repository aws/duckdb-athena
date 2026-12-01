// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "engine/catalog.hpp"
#include "mock_athena.hpp"

using namespace fedtest;
using std::string;

namespace {

struct ClearCacheFixture {
  ClearCacheFixture() : athena(t) {
    AddOrders(athena);
    athena.AddTable("sales", Table("shelf", {{"v", "int"}}), "SELECT 7::INTEGER AS v");
    athena.AddDatabase("scratch");
    FastPolling(t);
    t.Query("SET catalog_error_max_schemas = 0");
    AttachAthena(t);
  }

  void RetypeShelf() {
    athena.DropTable("sales", "shelf");
    athena.AddTable("sales", Table("shelf", {{"v", "string"}}), "SELECT '7' AS v");
  }

  FedTestDB t;
  MockAthena athena;
};

const char SCHEMAS[] =
    "SELECT string_agg(schema_name, ',' ORDER BY schema_name) FROM duckdb_schemas() WHERE database_name = 'ath'";
const char SHELF[] = "SELECT v FROM ath.sales.shelf";
const char DESCRIBED_SHELF[] = "SELECT column_type FROM (DESCRIBE SELECT v FROM ath.sales.shelf)";
const char ORDERS[] = "SELECT count(*) FROM ath.sales.orders";
const char DESCRIBED_ORDERS[] = "SELECT * FROM (SELECT count(*) FROM ath.sales.orders) counted";

}

FED_TEST(ClearCacheAnswersNoRowsAndNeedsNoAthenaCatalog) {
  FedTestDB t;
  MockAthena athena(t);
  t.Query("ATTACH ':memory:' AS plain");
  auto result = t.Query("CALL athena_clear_cache()");
  Check(!result->HasError() && result->RowCount() == 0,
        "the call answers no rows with no Athena catalog attached: " + result->GetError());
  CheckEq(Joined(t.Rows("SELECT column_name || '|' || column_type FROM (DESCRIBE SELECT * FROM athena_clear_cache())")),
          "Success|BOOLEAN", "the function declares one BOOLEAN column named Success");
}

FED_TEST(ClearCacheAdmitsATableAddedAfterAttachOnTheNextStatement) {
  ClearCacheFixture f;
  CheckEq(f.t.Scalar(ORDERS), "3", "the sales listing is loaded");
  f.athena.AddTable("sales", Table("returns", {{"id", "bigint"}}), "SELECT 9::BIGINT AS id");
  CheckEq(f.t.Scalar("SELECT id FROM ath.sales.returns"), "9",
          "a table added after ATTACH is found by one read of its own metadata");
  CheckEq(ListingReads(f.athena), "1 listings, 1 schema loads", "ATTACH listed once and sales was loaded once");
  Check(f.athena.Count("GetTableMetadata") == 1, "the table was read on its own once");
  f.t.Query("DESCRIBE SELECT * FROM athena_clear_cache()");
  CheckEq(f.t.Scalar(ORDERS), "3", "a DESCRIBE of the call binds only");
  CheckEq(ListingReads(f.athena), "1 listings, 1 schema loads", "and clears nothing");
  const auto submissions = f.athena.Submissions().size();
  ClearAthenaCache(f.t);
  CheckEq(ListingReads(f.athena), "1 listings, 1 schema loads", "the call itself reads nothing");
  Check(f.athena.Submissions().size() == submissions, "and submits nothing");
  CheckEq(f.t.Scalar("SELECT id FROM ath.sales.returns"), "9", "the next statement sees the table");
  CheckEq(ListingReads(f.athena), "2 listings, 2 schema loads", "at the cost of one listing and one schema load");
  Check(f.athena.Count("GetTableMetadata") == 1, "and no read of its own, since the fresh listing has it");
  CheckEq(f.t.Scalar(ORDERS), "3", "the tables listed before still read");
  CheckEq(ListingReads(f.athena), "2 listings, 2 schema loads", "without another read");
}

FED_TEST(ClearCacheForgetsADatabaseDroppedAfterAttach) {
  ClearCacheFixture f;
  CheckEq(f.t.Scalar(SCHEMAS), "main,sales,scratch", "every database is a schema after ATTACH");
  f.athena.databases["AwsDataCatalog"].erase("scratch");
  CheckEq(f.t.Scalar(SCHEMAS), "main,sales,scratch", "a database dropped behind the catalog stays listed");
  ClearAthenaCache(f.t);
  CheckEq(f.t.Scalar(SCHEMAS), "main,sales", "and is gone from the listing after the call");
  CheckEq(ListingReads(f.athena), "2 listings, 0 schema loads",
          "the listing was read again and no schema was loaded for it");
}

FED_TEST(ClearCacheRePlansAColumnWhoseTypeChangedAfterAttach) {
  ClearCacheFixture f;
  f.t.Query(string("PREPARE shelf AS ") + SHELF);
  CheckEq(f.t.Scalar(DESCRIBED_SHELF), "INTEGER", "the column is planned with the type listed at ATTACH");
  CheckEq(f.t.Scalar(SHELF), "7", "and read under it");
  CheckEq(f.t.Scalar("EXECUTE shelf"), "7", "as the prepared statement is");
  f.RetypeShelf();
  CheckEq(f.t.Scalar(DESCRIBED_SHELF), "INTEGER",
          "after the service retypes the column, the same statement is still planned with the old type");
  auto error = f.t.QueryError(SHELF);
  Check(Contains(error, "CALL athena_clear_cache()"),
        "the read refuses the arriving type and names the call: " + error);
  error = f.t.QueryError("EXECUTE shelf");
  Check(Contains(error, "CALL athena_clear_cache()"), "EXECUTE of the prepared statement does the same: " + error);
  CheckEq(DeclaredColumns(f.t, "shelf"), "v:INTEGER", "the catalog still lists the old type");
  ClearAthenaCache(f.t);
  CheckEq(LocalTypes(f.t, "EXECUTE shelf"), "VARCHAR",
          "EXECUTE as the first statement after the call is bound again with the new type");
  CheckEq(f.t.Scalar("EXECUTE shelf"), "7", "and answers");
  CheckEq(f.t.Scalar(DESCRIBED_SHELF), "VARCHAR", "the statement is planned with the new type");
  CheckEq(LocalTypes(f.t, SHELF), "VARCHAR", "reads under it");
  CheckEq(f.t.Scalar(SHELF), "7", "and answers too");
  CheckEq(DeclaredColumns(f.t, "shelf"), "v:VARCHAR", "the catalog lists the new type");
}

FED_TEST(ClearCacheEmptiesTheFragmentSchemaCacheOfTheConnection) {
  ClearCacheFixture f;
  CheckEq(f.t.Scalar(DESCRIBED_ORDERS), "3", "a pushed fragment the engine describes reads");
  CheckEq(f.t.Scalar(DESCRIBED_ORDERS), "3", "and reads again");
  Check(f.athena.MetadataQueryCount() == 1, "costing its metadata query once, since the schema is cached");
  ClearAthenaCache(f.t);
  CheckEq(f.t.Scalar(DESCRIBED_ORDERS), "3", "after the call the fragment reads");
  Check(f.athena.MetadataQueryCount() == 2, "through a new metadata query, since the cache was emptied");
  CheckEq(f.t.Scalar(DESCRIBED_ORDERS), "3", "and reads again");
  Check(f.athena.MetadataQueryCount() == 2, "from the cache");
}

FED_TEST(ClearCacheReachesASecondConnectionOnItsNextStatement) {
  ClearCacheFixture f;
  duckdb::Connection other(f.t.db);
  CheckEq(Answer(other, DESCRIBED_ORDERS), "3", "the second connection reads a pushed fragment the engine describes");
  CheckEq(Answer(other, DESCRIBED_ORDERS), "3", "and reads it again");
  Check(f.athena.MetadataQueryCount() == 1, "from its cached schema");
  f.athena.AddTable("sales", Table("returns", {{"id", "bigint"}}), "SELECT 9::BIGINT AS id");
  CheckEq(Answer(other, "SELECT id FROM ath.sales.returns"), "9",
          "the table added after ATTACH is found by a read of its own metadata");
  Check(f.athena.MetadataQueryCount() == 1, "which leaves the cached schema alone");
  ClearAthenaCache(f.t);
  CheckEq(Answer(other, DESCRIBED_ORDERS), "3",
          "after the call on the first connection, the second reads the fragment");
  Check(f.athena.MetadataQueryCount() == 2, "through a new metadata query: its cached schema no longer answers");
  CheckEq(Answer(other, "SELECT id FROM ath.sales.returns"), "9",
          "and still sees the added table, since the listing is shared");
}

FED_TEST(ClearCacheInsideAStatementThatReadsTheCatalogAnswers) {
  ClearCacheFixture f;
  CheckEq(Joined(f.t.Rows("SELECT (SELECT count(*) FROM athena_clear_cache()) AS cleared, count(*) AS orders FROM "
                          "ath.sales.orders")),
          "0|3", "the call next to a read of the catalog in one statement answers both");
  CheckEq(f.t.Scalar(ORDERS), "3", "and the statement after it reads again");
}

FED_TEST(ClearCacheInsideAStatementLeavesTheStreamItBoundToItsScan) {
  ClearCacheFixture f;
  CheckEq(Joined(f.t.Rows("WITH cleared AS MATERIALIZED (SELECT count(*) AS n FROM athena_clear_cache()) "
                          "SELECT cleared.n, count(*) AS described FROM athena_query('ath', 'DESCRIBE SELECT 7 AS v'), "
                          "cleared GROUP BY cleared.n")),
          "0|1",
          "a statement Athena cannot describe with a metadata query is opened at bind, and the call that runs before "
          "its scan answers");
  CheckEq(std::to_string(f.athena.Submissions().size()), "1",
          "in one submission: the scan read the stream opened at bind, which the call left alone");
  Check(f.athena.Stopped().empty(), "and no execution was stopped");
}

FED_TEST(ClearCacheReReadsFromAnotherCatalogsMissingTableSearch) {
  ClearCacheFixture f;
  f.t.Query("RESET catalog_error_max_schemas");
  f.t.Query("ATTACH ':memory:' AS plain");
  CheckEq(f.t.Scalar(ORDERS), "3", "the sales listing is loaded");
  Check(Contains(f.t.QueryError("SELECT * FROM plain.nope"), "does not exist"),
        "a missing table in another catalog is reported before the call");
  CheckEq(ListingReads(f.athena), "1 listings, 1 schema loads", "its search leaves scratch unlisted");
  ClearAthenaCache(f.t);
  Check(Contains(f.t.QueryError("SELECT * FROM plain.nope"), "does not exist"),
        "the same statement after the call is reported the same way");
  CheckEq(ListingReads(f.athena), "2 listings, 1 schema loads",
          "and its search over every catalog re-read the database listing the call emptied, loading no schema");
  ClearAthenaCache(f.t);
  f.athena.override_op["ListDatabases"] = FakeResponse::Error(400, "InvalidRequestException", "listing refused");
  Check(Contains(f.t.QueryError("SELECT * FROM plain.nope"), "could not read the databases"),
        "while the listing cannot be read, that search fails with Athena's error instead");
  f.athena.override_op.erase("ListDatabases");
  Check(Contains(f.t.QueryError("SELECT * FROM plain.nope"), "does not exist"), "and recovers with the listing");
}

FED_TEST(ClearCacheFailsTheNextStatementWhenTheListingCannotBeReadAndRetriesAfter) {
  ClearCacheFixture f;
  CheckEq(f.t.Scalar(ORDERS), "3", "a read before the call");
  ClearAthenaCache(f.t);
  f.athena.override_op["ListDatabases"] = FakeResponse::Error(400, "InvalidRequestException", "listing refused");
  const auto error = f.t.QueryError(ORDERS);
  Check(Contains(error, "could not read the databases") && Contains(error, "listing refused"),
        "a statement after the call fails when the listing cannot be read, instead of answering from the forgotten "
        "listing: " +
            error);
  f.athena.override_op.erase("ListDatabases");
  CheckEq(f.t.Scalar(ORDERS), "3", "the next statement reads the listing and answers");
  CheckEq(ListingReads(f.athena), "3 listings, 2 schema loads",
          "one failed and one successful re-read, then the schema loaded again");
}

FED_TEST(ClearCacheListsOnceForAMissingDatabaseLookedUpAfterTheCall) {
  ClearCacheFixture f;
  CheckEq(f.t.Scalar(ORDERS), "3", "the sales listing is loaded");
  Check(Contains(f.t.QueryError("SELECT * FROM ath.nope.t"), "nope"), "a database Athena does not have is reported");
  CheckEq(ListingReads(f.athena), "2 listings, 1 schema loads", "after one re-read of the listing for it");
  ClearAthenaCache(f.t);
  Check(Contains(f.t.QueryError("SELECT * FROM ath.nope.t"), "nope"), "and reported again after the call");
  CheckEq(ListingReads(f.athena), "3 listings, 1 schema loads",
          "the statement after the call lists once: the re-read for the call also answers the missing database");
}

FED_TEST(ClearCacheMovesTheFragmentSchemaGenerationOnce) {
  ClearCacheFixture f;
  const auto endpoint = EndpointOf(f.t);
  CheckEq(f.t.Scalar(ORDERS), "3", "a pushed fragment reads");
  const auto before = SchemaCacheGeneration(endpoint);
  ClearAthenaCache(f.t);
  CheckEq(std::to_string(SchemaCacheGeneration(endpoint) - before), "1",
          "the call moves the endpoint's schema cache generation once");
  CheckEq(f.t.Scalar(ORDERS), "3", "the next statement reads the listing again");
  CheckEq(std::to_string(SchemaCacheGeneration(endpoint) - before), "1", "without moving the generation again");
}

FED_TEST(ClearCacheKeepsAFragmentDescribedAfterTheCallThroughTheReRead) {
  ClearCacheFixture f;
  duckdb::Connection other(f.t.db);
  const char *sent = "SELECT v FROM athena_query('ath', 'SELECT 7 AS v')";
  ClearAthenaCache(f.t);
  CheckEq(Answer(other, sent), "7", "a query sent past the catalog after the call answers");
  Check(f.athena.Submissions().size() == 1 && f.athena.LastQuery() == "SELECT 7 AS v", "running its statement once");
  CheckEq(Answer(other, DESCRIBED_ORDERS), "3", "the next statement on that connection reads the listing again");
  CheckEq(Answer(other, sent), "7", "and the statement run after the call answers again");
  Check(f.athena.MetadataQueryCount() == 1 && f.athena.LastQuery() == "SELECT 7 AS v",
        "from the cache: only the listed table's fragment was described since, and the statement ran once more");
}

FED_TEST(ClearCacheLeavesADdlReReadItsFragmentCacheInvalidation) {
  ClearCacheFixture f;
  const auto endpoint = EndpointOf(f.t);
  CheckEq(f.t.Scalar(ORDERS), "3", "a pushed fragment reads");
  const auto before = SchemaCacheGeneration(endpoint);
  ClearAthenaCache(f.t);
  f.t.InTransaction([&](duckdb::ClientContext &context) { AthenaCatalogOf(context).Rediscover(context); });
  CheckEq(std::to_string(SchemaCacheGeneration(endpoint) - before), "2",
          "the re-read after a DDL still moves the generation when it also answers the call, since the DDL changed "
          "a table");
}

FED_TEST(ClearCacheInsideATransactionForgetsANameReadAsMissingBeforeALocalSchemaAnswered) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  t.Query("SET catalog_error_max_schemas = 0");
  t.Query("SET GLOBAL athena_single_table_lookup = true");
  AttachAthena(t);
  CheckEq(t.Scalar(ORDERS), "3", "the database is admitted in the shipped settings");
  t.Query("CREATE TABLE memory.main.shelf2 AS SELECT 1::INTEGER AS v");
  t.Query("SET search_path = 'ath.sales,memory.main'");
  t.Query("BEGIN");
  CheckEq(t.Scalar("SELECT v FROM shelf2"), "1",
          "the local table answers once the namespace in use was read as lacking the name");
  athena.AddTable("sales", Table("shelf2", {{"v", "int"}}), "SELECT 7::INTEGER AS v");
  ClearAthenaCache(t);
  CheckEq(t.Scalar("SELECT v FROM shelf2"), "7",
          "after the call the same transaction reads the table created since, the miss forgotten with the cache");
  t.Query("COMMIT");
  t.Query("RESET search_path");
}

FED_TEST(ClearCacheReReadLeavesLaterStatementsOfTheTransactionTheirRelist) {
  ClearCacheFixture f;
  f.t.Query("BEGIN");
  ClearAthenaCache(f.t);
  CheckEq(f.t.Scalar(ORDERS), "3", "a statement of an open transaction reads the listing again after the call");
  CheckEq(ListingReads(f.athena), "2 listings, 1 schema loads", "at the cost of one listing");
  f.athena.AddTable("late", Table("t", {{"v", "int"}}), "SELECT 1::INTEGER AS v");
  CheckEq(f.t.Scalar("SELECT v FROM ath.late.t"), "1",
          "a database created after that re-read is found by a later statement of the same transaction");
  CheckEq(ListingReads(f.athena), "3 listings, 2 schema loads", "through its own listing");
  f.t.Query("COMMIT");
}

FED_TEST(ClearCacheReReadByALookupOutsideAQueryLeavesTheTransactionItsRelist) {
  ClearCacheFixture f;
  f.t.con.BeginTransaction();
  ClearAthenaCache(f.t);
  Check(f.t.con.TableInfo("ath", "sales", "orders") != nullptr,
        "a lookup made outside a query reads the listing again after the call");
  f.athena.AddTable("late", Table("t", {{"v", "int"}}), "SELECT 1::INTEGER AS v");
  Check(f.t.con.TableInfo("ath", "late", "t") != nullptr,
        "a database created after that re-read is found by a later lookup of the same transaction");
  f.t.con.Commit();
}
