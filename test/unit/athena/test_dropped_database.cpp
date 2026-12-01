// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "mock_athena.hpp"

using namespace fedtest;
using std::string;

namespace {

constexpr const char *ATH_TABLES = "SELECT count(*) FROM duckdb_tables() WHERE database_name = 'ath'";
constexpr const char *ATH_COLUMNS = "SELECT count(*) FROM duckdb_columns() WHERE database_name = 'ath'";
constexpr const char *TMP_SCHEMA =
    "SELECT count(*) FROM duckdb_schemas() WHERE database_name = 'ath' AND schema_name = 'tmp'";
constexpr const char *READ_TMP = "SELECT id FROM ath.tmp.t";
constexpr const char *DROPPED_LOG = "Athena ATTACH: database 'tmp' is no longer listed";
constexpr const char *MISSING_SCHEMA = "schema \"tmp\" does not exist";

struct DroppedDatabase {
  explicit DroppedDatabase(const string &options = "", const std::function<void(MockAthena &)> &prepare = {})
      : athena(t) {
    AddOrders(athena);
    AddTmp(7);
    if (prepare) {
      prepare(athena);
    }
    FastPolling(t);
    t.Query("CALL enable_logging('athena')");
    AttachAthena(t, options);
  }

  void AddTmp(int id) {
    athena.AddTable("tmp", Table("t", {{"id", "bigint"}}), "SELECT " + std::to_string(id) + "::BIGINT AS id");
  }

  void DropAtTheService() { athena.databases[duckdb::FEDERATION_ATHENA_DEFAULT_CATALOG].erase("tmp"); }

  string Listings() { return std::to_string(athena.Count("ListDatabases")); }
  string TableListings() { return std::to_string(athena.Count("ListTableMetadata")); }

  FedTestDB t;
  MockAthena athena;
};

}

FED_TEST(DroppedDatabaseWholeCatalogListingsSkipItAndLogIt) {
  DroppedDatabase f;
  CheckEq(f.t.Scalar(TMP_SCHEMA), "1", "the database is listed at ATTACH");
  f.DropAtTheService();
  CheckEq(f.t.Scalar(TMP_SCHEMA), "1", "a schema listing alone loads no tables, so the slot still shows");
  CheckEq(f.t.Scalar(ATH_TABLES), "1", "duckdb_tables() lists the surviving database's table");
  CheckEq(f.t.Scalar(ATH_COLUMNS), "4", "duckdb_columns() lists its columns");
  CheckEq(f.t.Scalar("SELECT count(*) FROM information_schema.tables WHERE table_catalog = 'ath'"), "1",
          "information_schema.tables lists it");
  CheckEq(f.t.Scalar(TMP_SCHEMA), "0",
          "the dropped database leaves the schema listing once its tables could not be listed");
  const auto logged = LogLines(f.t, DROPPED_LOG);
  Check(logged.size() == 1 && Contains(logged[0], "IO error") && !Contains(logged[0], "MetadataException"),
        "logged once, with the error category instead of the service's answer: " + Joined(logged));
  CheckEq(f.TableListings(), "2", "one table listing per database, and the dropped one is not asked again");
  CheckEq(f.Listings(), "2", "the drop was confirmed by one re-read of the database listing");
}

FED_TEST(DroppedDatabaseReadByNameIsAMissingNamespace) {
  DroppedDatabase f;
  f.DropAtTheService();
  const auto first = f.t.QueryError(READ_TMP);
  Check(Contains(first, MISSING_SCHEMA), "the read that finds the database gone fails as a missing schema: " + first);
  CheckEq(f.Listings(), "3", "with one re-read that confirmed the drop and one that did not bring it back");
  const auto second = f.t.QueryError(READ_TMP);
  Check(Contains(second, MISSING_SCHEMA), "a later read fails like any unlisted namespace: " + second);
  CheckEq(f.Listings(), "4", "after one more re-read");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the listed database still reads");
  CheckEq(f.TableListings(), "2", "the dropped database was asked once, the listed one once");
}

FED_TEST(DroppedDatabaseCreatedAgainAtTheServiceReadsAgain) {
  DroppedDatabase f;
  f.DropAtTheService();
  CheckEq(f.t.Scalar(ATH_TABLES), "1", "listed without it");
  f.AddTmp(8);
  CheckEq(f.t.Scalar(READ_TMP), "8", "a database created again under the same name is admitted on first reference");
  CheckEq(f.Listings(), "3", "by one listing re-read");
  CheckEq(f.t.Scalar(ATH_TABLES), "2", "and listed again");
}

FED_TEST(DroppedDatabaseClearCacheAndReattachForgetIt) {
  DroppedDatabase f;
  f.DropAtTheService();
  CheckEq(f.t.Scalar(ATH_TABLES), "1", "listed without it");
  f.t.Query("CALL athena_clear_cache()");
  CheckEq(f.t.Scalar(TMP_SCHEMA), "0", "the re-read after a cache clear lists the catalog without it");
  CheckEq(f.Listings(), "3", "the clear re-read the listing once");
  Check(LogLines(f.t, "Athena: the listing of").size() == 1, "and logged the re-read");
  CheckEq(f.t.Scalar(ATH_TABLES), "1", "and tables list");
  Check(Contains(f.t.QueryError(READ_TMP), MISSING_SCHEMA), "and a read by name is a missing namespace");
  Check(LogLines(f.t, DROPPED_LOG).size() == 1, "nothing is logged again for it");
  f.t.Query("DETACH ath");
  AttachAthena(f.t);
  CheckEq(f.t.Scalar(TMP_SCHEMA), "0", "a fresh ATTACH never lists it");
  CheckEq(f.t.Scalar(ATH_TABLES), "1", "and tables list");
}

FED_TEST(DroppedDatabaseASecondConnectionSharesTheOutcome) {
  DroppedDatabase f;
  f.DropAtTheService();
  duckdb::Connection other(f.t.db);
  auto listed = other.Query(ATH_TABLES);
  Check(!listed->HasError() && ValueAt(*listed, 0, 0).ToString() == "1",
        "a second connection lists without the dropped database: " + (listed->HasError() ? listed->GetError() : ""));
  CheckEq(f.t.Scalar(ATH_TABLES), "1", "the first connection lists the same");
  CheckEq(f.TableListings(), "2", "the catalog is shared, so the dropped database was asked once");
  auto read = other.Query(READ_TMP);
  Check(read->HasError() && Contains(read->GetError(), MISSING_SCHEMA),
        "the second connection's read by name is a missing namespace: " + read->GetError());
}

FED_TEST(DroppedDatabaseAListedDatabaseThatFailsToListStillFailsTheListing) {
  DroppedDatabase f;
  int listings = 1;
  for (const auto &answer :
       {std::make_tuple(400, "MetadataException", 1), std::make_tuple(400, "ThrottlingException", 0),
        std::make_tuple(500, "InternalServerException", 0)}) {
    f.athena.override_op["ListTableMetadata"] =
        FakeResponse::Error(std::get<0>(answer), std::get<1>(answer), "not authorized to perform: glue:GetTables");
    const auto error = f.t.QueryError(ATH_TABLES);
    Check(Contains(error, std::get<1>(answer)),
          "a table listing that fails for a database the service still lists fails the statement: " + error);
    listings += std::get<2>(answer);
    CheckEq(f.Listings(), std::to_string(listings), "only a metadata answer is checked against a fresh listing");
    f.athena.override_op.erase("ListTableMetadata");
    CheckEq(f.t.Scalar(ATH_TABLES), "2", "and nothing was dropped: the next listing reads both databases");
    Rediscover(f.t);
    listings++;
  }
  Check(LogLines(f.t, "Athena ATTACH: database").empty(), "without a dropped-database log line");
}

FED_TEST(DroppedDatabaseOnlyANotFoundAnswerCountsAsADrop) {
  DroppedDatabase f;
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the listed database is loaded first");
  f.DropAtTheService();
  for (const auto &answer :
       {std::make_pair(FakeResponse::Error(403, "AccessDeniedException", "not now"), "AccessDenied"),
        std::make_pair(FakeResponse::Error(400, "ThrottlingException", "not now"), "Throttling"),
        std::make_pair(FakeResponse::Error(500, "InternalServerException", "not now"), "InternalServer"),
        std::make_pair(FakeResponse::TransportError("connection reset"), "connection reset")}) {
    f.athena.override_op["ListTableMetadata"] = answer.first;
    const auto error = f.t.QueryError(ATH_TABLES);
    Check(
        Contains(error, answer.second),
        "a database absent from the listing whose tables fail for another reason still fails the statement: " + error);
    CheckEq(f.Listings(), "1", "without a confirming re-read");
    CheckEq(f.t.Scalar(TMP_SCHEMA), "1", "and without marking it");
    const auto asked = f.athena.http->RequestsFor("ListTableMetadata");
    Check(!asked.empty() && Contains(asked.back().body, "\"DatabaseName\":\"tmp\""),
          "the failing table listing was the absent database's");
  }
  f.athena.override_op.erase("ListTableMetadata");
  CheckEq(f.t.Scalar(ATH_TABLES), "1", "the not-found answer then confirms the drop");
  CheckEq(f.Listings(), "2", "with one re-read");
  Check(LogLines(f.t, DROPPED_LOG).size() == 1, "logged once");
}

FED_TEST(DroppedDatabaseAFailedReReadKeepsTheListingError) {
  DroppedDatabase f;
  f.DropAtTheService();
  f.athena.override_op["ListDatabases"] = FakeResponse::Error(400, "ThrottlingException", "Rate exceeded");
  const auto error = f.t.QueryError(ATH_TABLES);
  Check(Contains(error, "ListTableMetadata") && Contains(error, "MetadataException"),
        "when the database listing cannot be re-read the table listing's own error stands: " + error);
  Check(LogLines(f.t, "Athena ATTACH: database 'tmp' could not be listed and the databases of").size() == 1,
        "and the failed re-read is logged");
  f.athena.override_op.erase("ListDatabases");
  CheckEq(f.t.Scalar(ATH_TABLES), "1", "the next listing confirms the drop and skips it");
  Check(LogLines(f.t, DROPPED_LOG).size() == 1, "logged once, after the re-read confirmed it");
}

FED_TEST(DroppedDatabaseTablesListedBeforeTheDropStayUntilTheListingIsReadAgain) {
  DroppedDatabase f;
  CheckEq(f.t.Scalar(READ_TMP), "7", "the database is loaded before it is dropped");
  f.DropAtTheService();
  CheckEq(f.t.Scalar(ATH_TABLES), "2", "its tables stay listed from the loaded slot");
  CheckEq(f.TableListings(), "2", "without asking the service again");
  Rediscover(f.t);
  CheckEq(f.t.Scalar(ATH_TABLES), "1", "until the listing is read again");
}

FED_TEST(DroppedDatabaseALongTableMissInTheLoadedDatabaseIsAMissingTableToo) {
  DroppedDatabase f;
  f.t.Query("SET catalog_error_max_schemas = 0");
  CheckEq(f.t.Scalar(READ_TMP), "7", "the database is loaded before it is dropped");
  f.DropAtTheService();
  const string name(130, 'z');
  const auto missed = f.t.QueryError("SELECT * FROM ath.tmp." + name);
  Check(Contains(missed, "does not exist"),
        "a long table miss in a dropped database is a missing table, not the listing's refusal: " + missed);
  Check(f.athena.Count("GetTableMetadata") == 0, "without a read of the name, which the service cannot take");
  CheckEq(f.t.Scalar(TMP_SCHEMA), "0", "and the listing that answered confirms the drop");
}

FED_TEST(DroppedDatabaseATableMissInTheLoadedDatabaseConfirmsTheDrop) {
  DroppedDatabase f;
  f.t.Query("SET catalog_error_max_schemas = 0");
  CheckEq(f.t.Scalar(READ_TMP), "7", "the database is loaded before it is dropped");
  f.DropAtTheService();
  const auto missed = f.t.QueryError("SELECT * FROM ath.tmp.nope");
  Check(Contains(missed, "does not exist"),
        "a table miss in the loaded database reads the name on its own, which the service does not know: " + missed);
  Check(f.athena.Count("GetTableMetadata") == 1 && f.athena.Count("GetDatabase") == 1 &&
            f.athena.Count("ListTableMetadata") == 1,
        "through one read of the name, one check of its database and no second listing of the database's tables");
  CheckEq(f.t.Scalar(TMP_SCHEMA), "0", "the confirmed drop leaves the schema listing at once");
  Check(Contains(f.t.QueryError(READ_TMP), MISSING_SCHEMA), "and a table it listed before is a missing namespace");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the listed database still reads");
}

FED_TEST(DroppedDatabaseUseOfTheCatalogLandsOnMainOnceItsDatabaseIsGone) {
  DroppedDatabase f("Database 'tmp'");
  f.DropAtTheService();
  CheckEq(f.t.Scalar(ATH_TABLES), "1", "listed without the ATTACH database");
  f.t.Query("USE ath");
  CheckEq(f.t.Scalar("SELECT current_schema()"), "main", "USE of the catalog lands on main once its database is gone");
  const auto bare = f.t.QueryError("CREATE TABLE fresh (id INTEGER)");
  Check(Contains(bare, "Name the database"), "a bare DDL is not qualified with the dropped database: " + bare);
  Check(Contains(f.t.QueryError("SELECT id FROM t"), "does not exist"), "nor does a bare read reach it");
}

FED_TEST(DroppedDatabaseS3TablesNamespaceIsLeftOutToo) {
  DroppedDatabase f("S3Tables '*'", AddS3TablesGoodsBucket);
  const char *TOUR_TABLES =
      "SELECT count(*) FROM duckdb_tables() WHERE database_name = 'ath' AND schema_name = "
      "'s3tablescatalog/goods.tour'";
  CheckEq(f.t.Scalar(TOUR_TABLES), "1", "the table bucket's namespace lists its table");
  f.athena.databases["s3tablescatalog/goods"].erase("tour");
  Rediscover(f.t);
  CheckEq(f.t.Scalar(TOUR_TABLES), "0", "a rediscovery without the namespace lists nothing for it");
  f.athena.AddTable("tour", Table("late", {{"id", "bigint"}}), "SELECT 1::BIGINT AS id", "s3tablescatalog/goods",
                    "s3tablescatalog/goods");
  Rediscover(f.t);
  f.athena.databases["s3tablescatalog/goods"].erase("tour");
  CheckEq(f.t.Scalar(ATH_TABLES), "2", "a namespace dropped behind the catalog is left out of the whole listing");
  Check(LogLines(f.t, "Athena ATTACH: database 'tour' is no longer listed by s3tablescatalog/goods").size() == 1,
        "and logged with its data catalog");
}

FED_TEST(DroppedDatabaseADeletedTableBucketStillFailsTheListing) {
  DroppedDatabase f("S3Tables '*'", AddS3TablesGoodsBucket);
  f.athena.databases.erase("s3tablescatalog/goods");
  const auto error = f.t.QueryError(ATH_TABLES);
  Check(Contains(error, "Catalog s3tablescatalog/goods not found"),
        "a table bucket deleted behind the catalog still fails the whole listing, since its databases cannot be "
        "re-read either: " +
            error);
  Check(LogLines(f.t, "Athena ATTACH: database 'tour' could not be listed").size() == 1,
        "and the failed re-read is logged");
}

FED_TEST(DroppedDatabaseASearchPathNamingItBeforeTheDrop) {
  DroppedDatabase f;
  f.t.Query("CREATE TABLE memory.main.local_rows AS SELECT 1 AS id");
  f.t.Query("SET search_path = 'ath.tmp,memory.main'");
  f.DropAtTheService();
  CheckEq(f.t.Scalar("SELECT id FROM local_rows"), "1",
          "the statement that finds the drop resolves the name later in the search path");
  CheckEq(f.Listings(), "2", "at one confirming re-read");
  CheckEq(f.t.Scalar("SELECT id FROM local_rows"), "1", "and so does the next statement");
  CheckEq(f.Listings(), "3", "at one listing re-read for the vanished entry it probed");
  f.t.Query("DROP TABLE IF EXISTS local_rows");
  CheckEq(f.t.Scalar("SELECT count(*) FROM duckdb_tables() WHERE table_name = 'local_rows'"), "0",
          "an IF EXISTS probe walks past the vanished schema too");
  CheckEq(f.t.Scalar("SELECT current_schema()"), "tmp", "the search path still names it");
  Check(Contains(f.t.QueryError("CREATE TABLE fresh (id INTEGER)"), "Name the database"),
        "a bare DDL is not qualified with the dropped database");
  Check(Contains(f.t.QueryError("SELECT id FROM t"), "does not exist"), "nor does a bare read reach it");
}

FED_TEST(DroppedDatabaseARemoteMainDatabaseComesBackByName) {
  DroppedDatabase f("", [](MockAthena &athena) {
    athena.AddTable("main", Table("rowed", {{"id", "bigint"}}), "SELECT 5::BIGINT AS id");
  });
  f.athena.databases[duckdb::FEDERATION_ATHENA_DEFAULT_CATALOG].erase("main");
  CheckEq(f.t.Scalar(ATH_TABLES), "2", "the listing skips the dropped remote main");
  CheckEq(f.Listings(), "2", "after one confirming re-read");
  f.athena.AddTable("main", Table("rowed", {{"id", "bigint"}}), "SELECT 5::BIGINT AS id");
  CheckEq(f.t.Scalar("SELECT id FROM ath.main.rowed"), "5",
          "a remote main created again is admitted on first reference like any other database");
  CheckEq(f.Listings(), "3", "by one more re-read");
  CheckEq(f.t.Scalar(ATH_TABLES), "3", "and listed again");
}

FED_TEST(DroppedDatabaseUseOfTheCatalogLandsOnMainWhenRemoteMainVanished) {
  DroppedDatabase f("", [](MockAthena &athena) {
    athena.AddTable("main", Table("rowed", {{"id", "bigint"}}), "SELECT 5::BIGINT AS id");
  });
  f.athena.databases[duckdb::FEDERATION_ATHENA_DEFAULT_CATALOG].erase("main");
  CheckEq(f.t.Scalar(ATH_TABLES), "2", "the listing skips the dropped remote main");
  f.t.Query("USE ath");
  CheckEq(f.t.Scalar("SELECT current_schema()"), "main", "USE of the catalog lands on its local main");
  CheckEq(f.t.Scalar(ATH_TABLES), "2", "and tables still list");
}

FED_TEST(DroppedDatabaseStatementLifecycleAfterTheDrop) {
  DroppedDatabase f;
  f.t.Query("PREPARE tables AS " + string(ATH_TABLES));
  f.DropAtTheService();
  CheckEq(f.t.Scalar("EXECUTE tables"), "1", "a listing prepared before the drop executes without it");
  CheckEq(f.t.Scalar("EXECUTE tables"), "1", "twice");
  f.t.Query("SET athena_poll_ms = 2");
  CheckEq(f.t.Scalar("EXECUTE tables"), "1", "and after a SET");
  CheckEq(f.t.Scalar("SELECT (" + string(ATH_TABLES) + ") + (" + string(ATH_COLUMNS) + ")"), "5",
          "two listings in one statement");
  f.t.Query("BEGIN");
  CheckEq(f.t.Scalar("EXECUTE tables"), "1", "inside an explicit transaction");
  CheckEq(f.t.Scalar(ATH_COLUMNS), "4", "with a second listing in it");
  f.t.Query("COMMIT");
  for (const char *statement :
       {"EXPLAIN SELECT id FROM ath.tmp.t", "DESCRIBE ath.tmp.t", "PREPARE read_tmp AS SELECT id FROM ath.tmp.t"}) {
    Check(Contains(f.t.QueryError(statement), MISSING_SCHEMA), string("a missing namespace for: ") + statement);
  }
  f.t.Query("BEGIN");
  Check(Contains(f.t.QueryError(READ_TMP), MISSING_SCHEMA), "and inside an explicit transaction");
  f.t.Query("ROLLBACK");
  CheckEq(f.TableListings(), "2", "the dropped database was asked once in all of this");
  CheckEq(f.Listings(), "6", "one re-read confirmed the drop, then each statement naming it re-read the listing once");
}
