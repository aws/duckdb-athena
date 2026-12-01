// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <atomic>
#include <chrono>
#include <filesystem>
#include <random>
#include <set>
#include <thread>

#include "engine/catalog.hpp"
#include "mock_athena.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

struct LargeCatalog {
  FedTestDB t;
  MockAthena athena;

  static FixtureOptions Options() {
    FixtureOptions options;
    options.large_catalog_settings = true;
    return options;
  }

  LargeCatalog(idx_t databases, idx_t tables, const string &settings = "") : t(Options()), athena(t) {
    WorkGroupOn(athena, ATHENA_ENGINE_DUCKDB, true);
    for (idx_t d = 0; d < databases; d++) {
      const auto database = "db" + std::to_string(d);
      athena.AddDatabase(database);
      for (idx_t i = 0; i < tables; i++) {
        athena.AddTable(database, Table("t" + std::to_string(i), {{"id", "bigint"}, {"name", "string"}}),
                        "SELECT 1::BIGINT AS id, 'x' AS name");
      }
    }
    athena.page_size = 3;
    if (!settings.empty()) {
      t.Query(settings);
    }
    AttachAthena(t);
  }

  idx_t Count(const string &op) { return athena.Count(op); }
  void ListedOnly(const std::set<std::string> &databases, const string &why) {
    for (const auto &body : athena.Bodies("ListTableMetadata")) {
      Check(databases.count(MockAthena::Field(body, "DatabaseName")) > 0, why + ": " + body);
    }
  }
  string Summary() {
    string out;
    for (auto op : {"ListDatabases", "GetDatabase", "GetTableMetadata", "ListTableMetadata"}) {
      out += string(op) + "=" + std::to_string(Count(op)) + " ";
    }
    return out;
  }
  idx_t Calls() {
    return Count("GetDatabase") + Count("GetTableMetadata") + Count("ListTableMetadata") + Count("ListDatabases");
  }
};

const char COLUMNS[] = "id|BIGINT;name|VARCHAR";

struct ListingsInFlight {
  explicit ListingsInFlight(MockAthena &athena, int hold_until = 0) : athena(athena) {
    athena.on_rpc = [this, hold_until](const string &op, const RecordedRequest &) {
      if (op != "ListTableMetadata") {
        return;
      }
      const auto now = ++in_flight;
      int seen = most.load();
      while (now > seen && !most.compare_exchange_weak(seen, now)) {
      }
      for (int waited = 0; most.load() < hold_until && waited < 2000; waited += 10) {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(30));
      --in_flight;
    };
  }
  ~ListingsInFlight() { athena.on_rpc = nullptr; }
  MockAthena &athena;
  std::atomic<int> in_flight{0};
  std::atomic<int> most{0};
};

const char ALL_TABLES[] = "SELECT count(*) FROM (SHOW ALL TABLES) WHERE database = 'ath'";

}

FED_TEST(LargeCatalogAttachListsNoDatabase) {
  LargeCatalog c(5, 2);
  Check(c.Count("GetWorkGroup") == 1, "ATTACH reads the workgroup");
  Check(c.Count("ListDatabases") == 0, "ATTACH lists no database");
  Check(c.Count("GetTableMetadata") + c.Count("ListTableMetadata") == 0, "ATTACH reads no table");
}

FED_TEST(LargeCatalogNamedTableIsOneCall) {
  LargeCatalog c(5, 7);
  CheckEq(c.t.Described("ath.db3.t5"), COLUMNS, "the named table has its columns");
  Check(c.Count("GetTableMetadata") == 1, "one GetTableMetadata reads the named table");
  Check(c.Count("GetDatabase") == 0, "the table proves its database exists, so there is no GetDatabase");
  Check(c.Count("ListDatabases") == 0 && c.Count("ListTableMetadata") == 0, "nothing is listed");
}

FED_TEST(LargeCatalogSecondTableReadsOnePage) {
  LargeCatalog c(2, 2);
  c.t.Query("BEGIN");
  CheckEq(c.t.Described("ath.db1.t0"), COLUMNS, "the first table");
  CheckEq(c.t.Described("ath.db1.t1"), COLUMNS, "the second table");
  c.t.Query("COMMIT");
  Check(c.Count("GetTableMetadata") == 1, "only the first table is read on its own");
  Check(c.Count("ListTableMetadata") == 1, "the second is served from one listing page");
}

FED_TEST(LargeCatalogPartialPageKeepsDirectLookups) {
  LargeCatalog c(1, 8);
  c.t.Query("BEGIN");
  CheckEq(c.t.Described("ath.db0.t0"), COLUMNS, "the first table");
  CheckEq(c.t.Described("ath.db0.t7"), COLUMNS, "a table past the first page");
  Check(c.Count("ListTableMetadata") == 1, "one page is read");
  Check(c.Count("GetTableMetadata") == 2, "a table the page did not hold is read on its own");
  CheckEq(c.t.Described("ath.db0.t1"), COLUMNS, "a table the page held");
  c.t.Query("COMMIT");
  Check(c.Count("GetTableMetadata") == 2 && c.Count("ListTableMetadata") == 1, "is served from the page");
}

FED_TEST(LargeCatalogMissesAreRememberedForTheTransaction) {
  LargeCatalog c(2, 2);
  CheckEq(c.t.Described("ath.db0.t0"), COLUMNS, "a table of the database");
  c.t.Query("BEGIN");
  auto first = c.t.QueryError("SELECT * FROM ath.db0.nope");
  Check(Contains(first, "nope"), "an unknown table is refused: " + first);
  const auto after_first = c.Calls();
  auto second = c.t.QueryError("SELECT * FROM ath.db0.nope");
  Check(Contains(second, "nope"), "and is refused again: " + second);
  Check(c.Calls() == after_first, "within the transaction the miss is not asked again: " + c.Summary());
  c.t.Query("ROLLBACK");
  c.t.QueryError("SELECT * FROM ath.db0.nope");
  Check(c.Calls() > after_first, "a later transaction asks again");
}

FED_TEST(LargeCatalogEachTransactionRereadsANamedTable) {
  LargeCatalog c(1, 2);
  CheckEq(c.t.Described("ath.db0.t1"), COLUMNS, "the table as first read");
  for (auto &table : c.athena.databases["AwsDataCatalog"]["db0"]) {
    if (table.name == "t1") {
      table.columns.push_back({"added", "string"});
    }
  }
  CheckEq(c.t.Described("ath.db0.t1"), "id|BIGINT;name|VARCHAR;added|VARCHAR",
          "the next statement sees a column another client added");
  Check(c.Count("GetTableMetadata") == 2, "each transaction reads the table once");
  c.athena.DropTable("db0", "t1");
  auto gone = c.t.QueryError("SELECT * FROM ath.db0.t1");
  Check(Contains(gone, "t1"), "a table another client dropped is refused: " + gone);
}

FED_TEST(LargeCatalogConnectionScopeKeepsDefinitions) {
  LargeCatalog c(1, 2, "SET athena_metadata_cache_scope = 'connection'");
  CheckEq(c.t.Described("ath.db0.t1"), COLUMNS, "the table");
  CheckEq(c.t.Described("ath.db0.t1"), COLUMNS, "again");
  Check(c.Count("GetTableMetadata") == 1, "the connection reuses the definition");
  c.t.Query("CALL athena_clear_cache()");
  CheckEq(c.t.Described("ath.db0.t1"), COLUMNS, "after athena_clear_cache()");
  Check(c.Count("GetTableMetadata") == 2, "the definition is read again");
}

FED_TEST(LargeCatalogEachTransactionRelistsTables) {
  LargeCatalog c(2, 2);
  const char *show = "SELECT string_agg(name, ',' ORDER BY name) FROM (SHOW TABLES FROM ath.db1)";
  CheckEq(c.t.Scalar(show), "t0,t1", "the tables");
  const auto listings = c.Count("ListTableMetadata");
  c.athena.AddTable("db1", Table("t9", {{"id", "bigint"}}), "SELECT 1::BIGINT AS id");
  c.athena.DropTable("db1", "t0");
  CheckEq(c.t.Scalar(show), "t1,t9", "the next statement sees tables another client added and dropped");
  Check(c.Count("ListTableMetadata") > listings, "each transaction lists once");
  c.t.Query("BEGIN");
  const auto in_transaction = c.Count("ListTableMetadata");
  CheckEq(c.t.Scalar(show), "t1,t9", "inside a transaction");
  CheckEq(c.t.Scalar(show), "t1,t9", "twice");
  c.t.Query("COMMIT");
  Check(c.Count("ListTableMetadata") - in_transaction == 1,
        "the one database the statement names is listed once for the whole transaction: " + c.Summary());
}

FED_TEST(LargeCatalogEachTransactionRelistsDatabases) {
  LargeCatalog c(3, 1);
  const char *schemas =
      "SELECT string_agg(schema_name, ',' ORDER BY schema_name) FROM duckdb_schemas() "
      "WHERE database_name = 'ath' AND schema_name LIKE 'db%'";
  CheckEq(c.t.Scalar(schemas), "db0,db1,db2", "the databases");
  c.athena.AddDatabase("db7");
  c.athena.databases["AwsDataCatalog"].erase("db1");
  CheckEq(c.t.Scalar(schemas), "db0,db2,db7", "the next statement sees databases another client created and dropped");
  c.t.Query("BEGIN");
  const auto listings = c.Count("ListDatabases");
  CheckEq(c.t.Scalar(schemas), "db0,db2,db7", "inside a transaction");
  CheckEq(c.t.Scalar(schemas), "db0,db2,db7", "twice");
  c.t.Query("COMMIT");
  Check(c.Count("ListDatabases") - listings <= 1, "one database listing for the whole transaction");
}

FED_TEST(LargeCatalogTypoListsNothing) {
  LargeCatalog c(2, 9);
  CheckEq(c.t.Described("ath.db0.t0"), COLUMNS, "a table of the database");
  const auto listings = c.Count("ListTableMetadata");
  const auto databases_listed = c.Count("ListDatabases");
  auto error = c.t.QueryError("SELECT * FROM ath.db0.t");
  Check(Contains(error, "t"), "a typo is refused: " + error);
  Check(c.Count("ListTableMetadata") <= listings + 1, "the hint lists no table: " + c.Summary());
  CheckEq(std::to_string(c.Count("ListDatabases") - databases_listed), "1",
          "the engine's did-you-mean walk reads the database listing once");
  c.ListedOnly({"db0"}, "no other database's tables are read");
}

FED_TEST(LargeCatalogUnknownDatabaseIsRefused) {
  LargeCatalog c(2, 2);
  auto error = c.t.QueryError("SELECT * FROM ath.nodb.t0");
  Check(Contains(error, "nodb"), "an unknown database is refused: " + error);
  Check(c.Count("GetDatabase") == 1, "GetDatabase tells the database is missing: " + c.Summary());
}

FED_TEST(LargeCatalogShowAllTablesListsEverything) {
  LargeCatalog c(4, 5);
  CheckEq(c.t.Scalar("SELECT count(*) FROM (SHOW ALL TABLES) WHERE database = 'ath'"), "20",
          "SHOW ALL TABLES lists every table of every database");
  Check(c.Count("ListDatabases") >= 1, "it reads the database listing");
  CheckEq(c.t.Described("ath.db2.t4"), COLUMNS, "a listed table still describes with its columns");
}

FED_TEST(LargeCatalogShowAllTablesListsDatabasesAtOnce) {
  LargeCatalog c(8, 2);
  ListingsInFlight listings(c.athena, 2);
  CheckEq(c.t.Scalar(ALL_TABLES), "16", "SHOW ALL TABLES lists every table of every database");
  Check(listings.most.load() >= 2, "several databases are listed at once: " + std::to_string(listings.most.load()));
  Check(listings.most.load() <= 2,
        "never more than athena_metadata_concurrency (2) at once: " + std::to_string(listings.most.load()));
  CheckEq(std::to_string(c.Count("ListTableMetadata")), "8", "each database is listed once");
}

FED_TEST(LargeCatalogDuplicateListingsDoNotOccupyAnotherListingSlot) {
  for (const auto single_table_lookup : {true, false}) {
    LargeCatalog c(2, 1, single_table_lookup ? "" : "SET athena_single_table_lookup = false");
    c.t.InTransaction([&](ClientContext &context) {
      auto &first_schema = Catalog::GetSchema(context, "ath", "db0").Cast<FederationSchema>();
      auto &other_schema = Catalog::GetSchema(context, "ath", "db1").Cast<FederationSchema>();
      Gate first_entered, duplicate_waiting, other_entered, release_first;
      c.athena.on_rpc = [&](const string &op, const RecordedRequest &request) {
        if (op != "ListTableMetadata") {
          return;
        }
        if (MockAthena::Field(request.body, "DatabaseName") == "db0") {
          first_entered.Release();
          Check(release_first.WaitFor(HELD_AT_MOST), "the held listing is released");
        } else {
          other_entered.Release();
        }
      };
      const auto list = [&](FederationSchema &schema) {
        CheckNoThrow([&] { schema.ListForScan(context, nullptr); }, "a schema listing completes");
      };
      c.t.clock->on_lock = [&](std::timed_mutex &lock) {
        duplicate_waiting.Release();
        return LockWithinAMinute(lock);
      };
      std::thread first([&] { list(first_schema); });
      JoinOnExit join_first{first};
      Check(first_entered.WaitFor(), "the first schema listing is held in flight");
      std::thread duplicate([&] { list(first_schema); });
      JoinOnExit join_duplicate{duplicate};
      Check(duplicate_waiting.WaitFor(), "the duplicate waits for the first schema listing");
      std::thread other([&] { list(other_schema); });
      JoinOnExit join_other{other};
      const auto overlapped = other_entered.WaitFor(std::chrono::seconds(2));
      release_first.Release();
      first.join();
      duplicate.join();
      other.join();
      c.t.clock->on_lock = nullptr;
      c.athena.on_rpc = nullptr;
      Check(overlapped, "a different database lists while the first database and its duplicate are waiting");
      CheckEq(std::to_string(c.Count("ListTableMetadata")), "2", "each database is listed once");
    });
  }
}

FED_TEST(LargeCatalogConcurrencyOneListsOneDatabaseAtATime) {
  LargeCatalog c(6, 2, "SET athena_metadata_concurrency = 1");
  ListingsInFlight listings(c.athena);
  CheckEq(c.t.Scalar(ALL_TABLES), "12", "SHOW ALL TABLES lists every table");
  CheckEq(std::to_string(listings.most.load()), "1", "one listing at a time");
  CheckEq(std::to_string(c.Count("ListTableMetadata")), "6", "each database once");
}

FED_TEST(LargeCatalogListingsReadAheadAreUsedByTheScan) {
  LargeCatalog c(5, 2);
  c.t.Query("BEGIN");
  CheckEq(c.t.Scalar(ALL_TABLES), "10", "the first listing");
  const auto listed = c.Count("ListTableMetadata");
  CheckEq(c.t.Scalar(ALL_TABLES), "10", "the same listing again in the transaction");
  c.t.Query("COMMIT");
  Check(c.Count("ListTableMetadata") == listed, "reads nothing again: " + c.Summary());
  CheckEq(c.t.Described("ath.db3.t1"), COLUMNS, "a table listed ahead describes with its columns");
}

FED_TEST(LargeCatalogShowTablesFromReadsOneDatabase) {
  LargeCatalog c(6, 5);
  CheckEq(c.t.Scalar("SELECT count(*) FROM (SHOW TABLES FROM ath.db4)"), "5", "SHOW TABLES FROM lists its tables");
  Check(c.Count("ListDatabases") == 0, "without listing the databases: " + c.Summary());
  Check(c.Count("GetDatabase") == 1, "one GetDatabase resolves the named database");
  c.ListedOnly({"db4"}, "only db4's tables are listed");
}

FED_TEST(LargeCatalogColumnsOfOneTableReadOneTable) {
  LargeCatalog c(6, 5);
  const auto full_listings = [&]() {
    idx_t n = 0;
    for (const auto &body : c.athena.Bodies("ListTableMetadata")) {
      n += body.find("NextToken") != string::npos ? 1 : 0;
    }
    return n;
  };
  CheckEq(c.t.Scalar("SELECT string_agg(column_name, ',' ORDER BY column_index) FROM duckdb_columns() "
                     "WHERE database_name = 'ath' AND schema_name = 'db2' AND table_name = 't3'"),
          "id,name", "duckdb_columns() filtered on one table");
  Check(c.Count("ListDatabases") == 0 && c.Count("ListTableMetadata") == 0, "lists nothing: " + c.Summary());
  Check(c.Count("GetTableMetadata") == 1, "and reads that one table: " + c.Summary());
  CheckEq(c.t.Scalar("SELECT count(*) FROM duckdb_tables() WHERE database_name = 'ath' AND schema_name = 'db2' AND "
                     "table_name = 't3'"),
          "1", "duckdb_tables() filtered on one table lists it");
  CheckEq(c.t.Scalar("SELECT count(*) FROM information_schema.columns WHERE table_catalog = 'ath' AND table_schema = "
                     "'db2' AND table_name = 't4'"),
          "2", "information_schema.columns filtered on one table lists its columns");
  CheckEq(c.t.Scalar("SELECT count(*) FROM duckdb_tables() WHERE database_name = 'ath' AND schema_name = 'db2' AND "
                     "lower(table_name) = 't0'"),
          "1", "a lower() comparison on the table name reads that one table too");
  CheckEq(c.t.Scalar("SELECT count(*) FROM duckdb_tables() WHERE database_name = 'ath' AND schema_name = 'db2' AND "
                     "table_name = 'nope'"),
          "0", "a table that does not exist lists nothing");
  Check(c.Count("ListDatabases") == 0 && full_listings() == 0,
        "none of them listed the database in full (the second lookup of a transaction reads one page): " + c.Summary());
  Check(c.Count("GetTableMetadata") <= 5, "at most one GetTableMetadata per statement: " + c.Summary());
  CheckEq(c.t.Scalar("SELECT count(*) FROM duckdb_columns() WHERE database_name = 'ath' AND table_name = 't3'"), "12",
          "a table filter without a database filter lists every database");
  Check(full_listings() > 0, "by listing, since the table name alone narrows nothing: " + c.Summary());
}

FED_TEST(LargeCatalogAViewFilteredOnItsNameReadsThatView) {
  LargeCatalog c(2, 2);
  MockTable view = Table("v", {{"id", "bigint"}});
  view.table_type = "VIRTUAL_VIEW";
  c.athena.AddView("db0", view, "SELECT id FROM db0.t0");
  CheckEq(c.t.Scalar("SELECT count(*) FROM duckdb_views() WHERE database_name = 'ath' AND schema_name = 'db0' AND "
                     "view_name = 'v'"),
          "1", "duckdb_views() filtered on one view lists it");
  CheckEq(c.t.Scalar("SELECT count(*) FROM duckdb_tables() WHERE database_name = 'ath' AND schema_name = 'db0' AND "
                     "table_name = 'v'"),
          "0", "and duckdb_tables() filtered on that name lists no table");
  Check(c.Count("ListTableMetadata") == 0 && c.Count("GetTableMetadata") == 2, "one read each: " + c.Summary());
}

FED_TEST(LargeCatalogAViewFilteredOnItsNameListsItsColumns) {
  LargeCatalog c(2, 2);
  MockTable view = Table("v", {{"id", "bigint"}});
  view.table_type = "VIRTUAL_VIEW";
  c.athena.AddView("db0", view, "SELECT id FROM db0.t0");
  CheckEq(c.t.Scalar("SELECT string_agg(column_name, ',') FROM duckdb_columns() WHERE database_name = 'ath' AND "
                     "schema_name = 'db0' AND table_name = 'v'"),
          "id", "duckdb_columns() filtered on a view lists the view's columns, as the unfiltered scan does");
  CheckEq(c.t.Scalar("SELECT count(*) FROM information_schema.columns WHERE table_catalog = 'ath' AND table_schema = "
                     "'db0' AND table_name = 'v'"),
          "1", "and so does information_schema.columns");
  Check(c.Count("ListTableMetadata") == 0 && c.Count("GetTableMetadata") >= 1,
        "through the view's own read, not a listing: " + c.Summary());
}

FED_TEST(LargeCatalogATransactionKeepsTheDefinitionItRead) {
  LargeCatalog c(1, 2);
  c.t.Query("BEGIN");
  CheckEq(c.t.Described("ath.db0.t0"), COLUMNS, "a table is read in the transaction");
  c.athena.DropTable("db0", "t0");
  c.athena.AddTable("db0", Table("t0", {{"id", "string"}, {"name", "string"}}), "SELECT '1' AS id, 'x' AS name");
  CheckEq(c.t.Described("ath.db0.t1"), COLUMNS, "another table of the database is read");
  Check(c.Count("ListTableMetadata") >= 1, "which reads a listing page that carries the changed table: " + c.Summary());
  CheckEq(c.t.Described("ath.db0.t0"), COLUMNS, "and the first table keeps the definition this transaction read");
  c.t.Query("COMMIT");
  CheckEq(c.t.Described("ath.db0.t0"), "id|VARCHAR;name|VARCHAR", "the next transaction reads the changed definition");
}

FED_TEST(LargeCatalogANameOfUpTo128CharactersIsLookedUp) {
  LargeCatalog c(1, 1);
  string name;
  for (int i = 0; i < 65; i++) {
    name += "\303\274";
  }
  c.athena.AddTable(name, Table("posten", {{"id", "bigint"}}), "SELECT 1::BIGINT AS id");
  CheckEq(RowsOf(c.t.con,
                 "SELECT table_name FROM duckdb_tables() WHERE database_name = 'ath' AND schema_name = '" + name + "'"),
          "posten", "a 65-character name of 130 bytes is looked up, as the service counts characters");
  Check(c.Count("GetDatabase") == 1 && c.Count("ListDatabases") == 0, "through one GetDatabase: " + c.Summary());
}

FED_TEST(LargeCatalogADatabaseCalledMainIsFoundByAnExactFilter) {
  LargeCatalog c(1, 1);
  c.athena.AddTable("main", Table("haupt", {{"id", "bigint"}}), "SELECT 1::BIGINT AS id");
  CheckEq(
      RowsOf(c.t.con, "SELECT table_name FROM duckdb_tables() WHERE database_name = 'ath' AND schema_name = 'main'"),
      "haupt", "a database called main is found by an exact filter as direct access finds it");
  Check(c.Count("ListDatabases") == 0, "without the database listing: " + c.Summary());
}

FED_TEST(LargeCatalogADeniedTableIsLeftOutOfAFilteredListing) {
  LargeCatalog c(1, 2);
  c.t.Query("CALL enable_logging('athena')");
  c.athena.override_op["GetTableMetadata"] =
      FakeResponse::Error(403, "AccessDeniedException", "not authorized to read t1");
  CheckEq(c.t.Scalar("SELECT count(*) FROM duckdb_columns() WHERE database_name = 'ath' AND schema_name = 'db0' AND "
                     "table_name = 't1'"),
          "0", "a filtered listing of a table the role may not read lists nothing");
  CheckEq(c.t.Scalar("SELECT count(*) FROM duckdb_logs WHERE type = 'athena' AND message LIKE '%not listing table%'"),
          "1", "and says so once in the log");
  Check(Contains(c.t.QueryError("SELECT * FROM ath.db0.t1"), "not authorized to read t1"),
        "while a read of it fails with the service's answer");
}

FED_TEST(LargeCatalogSchemasFilteredOnOneName) {
  LargeCatalog c(6, 1);
  CheckEq(c.t.Scalar("SELECT string_agg(schema_name, ',') FROM duckdb_schemas() "
                     "WHERE database_name = 'ath' AND schema_name = 'db4'"),
          "db4", "duckdb_schemas() filtered on one database");
#if defined(FEDERATION_DUCKDB_SCHEMAS_PUSHDOWN)
  Check(c.Count("ListDatabases") == 0, "without listing the databases: " + c.Summary());
  Check(c.Count("GetDatabase") == 1, "one GetDatabase resolves the name: " + c.Summary());
#else
  Check(c.Count("ListDatabases") >= 1, "the engine lists the databases: " + c.Summary());
#endif
  Check(c.Count("ListTableMetadata") + c.Count("GetTableMetadata") == 0, "no table is read: " + c.Summary());
  CheckEq(c.t.Scalar("SELECT count(*) FROM duckdb_schemas() WHERE database_name = 'ath' AND schema_name = 'nodb'"), "0",
          "an unknown database is not listed");
}

FED_TEST(LargeCatalogSettingsOffKeepTheListingPath) {
  LargeCatalog c(3, 2, "SET GLOBAL athena_lazy_schema_listing = false; SET GLOBAL athena_single_table_lookup = false");
  Check(c.Count("ListDatabases") >= 1, "ATTACH lists the databases");
  CheckEq(c.t.Described("ath.db1.t1"), COLUMNS, "the table describes");
  Check(c.Count("ListTableMetadata") >= 1 && c.Count("GetTableMetadata") == 0, "tables are read by listing");
}

FED_TEST(LargeCatalogRequestMetricsAreProfiled) {
  LargeCatalog c(2, 2);
  CheckEq(Joined(c.t.Rows("SELECT metric_name || '|' || metric_type FROM duckdb_available_metrics() "
                          "WHERE metric_name LIKE 'athena.%' ORDER BY 1")),
          "athena.request_time|double;athena.requests|uint64;athena.retries|uint64",
          "the request metrics are registered");
  const auto profile = (std::filesystem::temp_directory_path() /
                        ("fedtest-athena-metrics-" + std::to_string(std::random_device{}()) + ".json"))
                           .string();
  c.t.Query("SET enable_profiling = 'json'");
  c.t.Query("SET profiling_output = '" + profile + "'");
  c.t.Query("SELECT count(*) FROM ath.db1.t1");
  c.t.Query("SET enable_profiling = 'no_output'");
  const auto requests = c.t.Scalar(
      "SELECT coalesce(json_extract_string(j, '$.athena.requests'), json_extract_string(j, '$.\"athena.requests\"')) "
      "FROM read_json_objects('" +
      profile + "') t(j)");
  std::error_code ignored;
  std::filesystem::remove(profile, ignored);
  Check(!requests.empty() && requests != "NULL" && requests != "0",
        "the profile counts the query's requests: " + requests);
}

FED_TEST(LargeCatalogSingleTableLookupOffListsTheNamedDatabase) {
  LargeCatalog c(3, 3, "SET GLOBAL athena_single_table_lookup = false");
  Check(c.Count("ListDatabases") == 0, "ATTACH still lists no database");
  CheckEq(c.t.Described("ath.db1.t1"), COLUMNS, "the table describes");
  Check(c.Count("GetDatabase") == 1, "the named database is looked up on its own: " + c.Summary());
  Check(c.Count("GetTableMetadata") == 0 && c.Count("ListTableMetadata") >= 1,
        "and its tables are read by listing it: " + c.Summary());
  c.ListedOnly({"db1"}, "only the named database is listed");
}

FED_TEST(LargeCatalogSettingsAreReadWhenTheCatalogAttaches) {
  LargeCatalog c(3, 3);
  c.t.Query("SET GLOBAL athena_lazy_schema_listing = false");
  c.t.Query("SET GLOBAL athena_single_table_lookup = false");
  CheckEq(c.t.Described("ath.db1.t1"), COLUMNS, "a table of the catalog attached before the SET");
  Check(c.Count("GetTableMetadata") == 1 && c.Count("ListTableMetadata") == 0 && c.Count("ListDatabases") == 0,
        "keeps the lookups it attached with: " + c.Summary());
  c.athena.workgroups["second"] = c.athena.workgroups["primary"];
  c.t.Query("ATTACH 'athena://us-east-1/second' AS later (TYPE athena)");
  Check(c.Count("ListDatabases") >= 1, "a catalog attached after the SET lists its databases at ATTACH");
  CheckEq(c.t.Described("later.db1.t1"), COLUMNS, "and reads a table");
  Check(c.Count("GetTableMetadata") == 1 && c.Count("ListTableMetadata") >= 1,
        "by listing its database: " + c.Summary());
}

FED_TEST(LargeCatalogCacheScopeRefusesOtherValues) {
  LargeCatalog c(1, 1);
  const auto refused = c.t.QueryError("SET athena_metadata_cache_scope = 'session'");
  Check(Contains(refused, "must be 'transaction' or 'connection'") && Contains(refused, "session"),
        "a value that is neither scope is refused: " + refused);
  Check(!c.t.Query("SET athena_metadata_cache_scope = 'CONNECTION'")->HasError(), "the scopes are read in any case");
  CheckEq(c.t.Scalar("SELECT current_setting('athena_metadata_cache_scope')"), "CONNECTION", "and kept as written");
  Check(!c.t.Query("SET athena_metadata_cache_scope = 'transaction'")->HasError(), "back to the default");
}

FED_TEST(LargeCatalogConnectionScopeIsDroppedByRollbackAndWrites) {
  LargeCatalog c(1, 2, "SET athena_metadata_cache_scope = 'connection'");
  CheckEq(c.t.Described("ath.db0.t1"), COLUMNS, "the table");
  c.t.Query("BEGIN");
  CheckEq(c.t.Described("ath.db0.t1"), COLUMNS, "inside a transaction");
  Check(c.Count("GetTableMetadata") == 1, "the connection reuses the definition inside the transaction");
  c.t.Query("ROLLBACK");
  CheckEq(c.t.Described("ath.db0.t1"), COLUMNS, "after a rollback");
  Check(c.Count("GetTableMetadata") == 2, "the rollback dropped the connection's definitions: " + c.Summary());
  c.athena.accept_writes = true;
  Check(!c.t.Query("CREATE TABLE ath.db0.fresh (id INTEGER)")->HasError(), "a write goes through the connection");
  CheckEq(c.t.Described("ath.db0.t1"), COLUMNS, "after the write");
  Check(c.Count("GetTableMetadata") == 3, "the write dropped the connection's definitions: " + c.Summary());
}

FED_TEST(LargeCatalogEachConnectionKeepsItsOwnCache) {
  LargeCatalog c(1, 2, "SET GLOBAL athena_metadata_cache_scope = 'connection'");
  CheckEq(c.t.Described("ath.db0.t1"), COLUMNS, "the first connection reads the table");
  duckdb::Connection other(c.t.db);
  CheckEq(RowsOf(other, "SELECT count(*) FROM ath.db0.t1"), "1", "a second connection reads it too");
  Check(c.Count("GetTableMetadata") == 2, "each connection read the table once: " + c.Summary());
  CheckEq(c.t.Described("ath.db0.t1"), COLUMNS, "the first connection again");
  CheckEq(RowsOf(other, "SELECT count(*) FROM ath.db0.t1"), "1", "the second again");
  Check(c.Count("GetTableMetadata") == 2, "both reuse their own definition: " + c.Summary());
}

namespace {

void CheckCachedListingIsolation(bool connection_scope) {
  LargeCatalog c(1, 2, connection_scope ? "SET GLOBAL athena_metadata_cache_scope = 'connection'" : "");
  duckdb::Connection other(c.t.db);
  const char *columns =
      "SELECT column_name FROM duckdb_columns() WHERE database_name = 'ath' AND schema_name = 'db0' "
      "AND length(table_name) = 2 AND right(table_name, 1) = '0' ORDER BY column_index";
  const char *tables =
      "SELECT table_name FROM duckdb_tables() WHERE database_name = 'ath' AND schema_name = 'db0' ORDER BY table_name";
  if (!connection_scope) {
    c.t.Query("BEGIN");
    Check(!other.Query("BEGIN")->HasError(), "the second connection begins its transaction");
  }
  CheckEq(RowsOf(c.t.con, columns), "id;name", "the first connection reads the original columns");
  CheckEq(RowsOf(c.t.con, tables), "t0;t1", "and the original table names");
  c.athena.ChangeTable("db0", "t0", [](MockTable &table) {
    table.columns = Table("t0", {{"id", "bigint"}, {"name", "string"}, {"flag", "boolean"}}).columns;
  });
  c.athena.DropTable("db0", "t1");
  c.athena.AddTable("db0", Table("t2", {{"id", "bigint"}}), "SELECT 2::BIGINT AS id");
  if (connection_scope) {
    Check(!other.Query("CALL athena_clear_cache()")->HasError(), "the other connection clears the catalog");
  }
  CheckEq(RowsOf(other, columns), "id;name;flag", "the second connection reads the changed columns");
  CheckEq(RowsOf(other, tables), "t0;t2", "and the changed table names");
  const auto calls = c.Calls();
  CheckEq(RowsOf(c.t.con, columns), "id;name", "the first connection keeps its listed columns");
  CheckEq(RowsOf(c.t.con, tables), "t0;t1", "and its listing keeps a dropped table and excludes a new one");
  CheckEq(c.t.Described("ath.db0.t0"), COLUMNS, "the first connection's direct lookup agrees with its listing");
  CheckEq(RowsOf(other, columns), "id;name;flag", "the second connection keeps its columns after the direct lookup");
  CheckEq(RowsOf(other, tables), "t0;t2", "and keeps its table names");
  Check(c.Calls() == calls, "both connections reused their metadata without service calls: " + c.Summary());
  if (connection_scope) {
    c.t.Query("CALL athena_clear_cache()");
  } else {
    c.t.Query("COMMIT");
    Check(!other.Query("COMMIT")->HasError(), "the second connection commits");
  }
  CheckEq(RowsOf(c.t.con, columns), "id;name;flag", "after invalidation the first connection reads the new columns");
  CheckEq(RowsOf(c.t.con, tables), "t0;t2", "and reads the new table names");
}

}

FED_TEST(LargeCatalogCachedListingsStayWithTheirTransaction) { CheckCachedListingIsolation(false); }

FED_TEST(LargeCatalogCachedListingsSurviveAnotherConnectionsClear) { CheckCachedListingIsolation(true); }

FED_TEST(LargeCatalogPreparedExplainedAndResetStatementsReadOnce) {
  LargeCatalog c(3, 3);
  c.t.Query("CALL enable_logging('athena')");
  Check(!c.t.Query("PREPARE p AS SELECT count(*) FROM ath.db1.t1")->HasError(), "PREPARE binds the table");
  Check(c.Count("GetTableMetadata") == 1 && c.Count("ListTableMetadata") == 0, "with one read: " + c.Summary());
  CheckEq(c.t.Scalar("EXECUTE p"), "1", "EXECUTE answers");
  const auto after_first = c.Count("GetTableMetadata");
  CheckEq(c.t.Scalar("EXECUTE p"), "1", "and again");
  Check(c.Count("GetTableMetadata") - after_first <= 1, "an EXECUTE reads the table at most once: " + c.Summary());
  Check(!c.t.Rows("EXPLAIN SELECT count(*) FROM ath.db1.t2").empty(), "EXPLAIN plans a statement on another table");
  Check(c.Count("ListTableMetadata") <= 1,
        "the second table of the database read at most one listing page: " + c.Summary());
  const auto pages = c.Count("ListTableMetadata");
  c.t.Query("SET athena_metadata_concurrency = 1");
  c.t.Query("SET athena_metadata_cache_scope = 'connection'");
  CheckEq(c.t.Scalar(ALL_TABLES), "9", "SHOW ALL TABLES after SET lists every table one database at a time");
  CheckEq(c.t.Scalar(ALL_TABLES), "9", "and the connection keeps the listings");
  Check(c.Count("ListTableMetadata") - pages == 3, "each database was listed once for the connection: " + c.Summary());
  CheckEq(c.t.Scalar("EXECUTE p"), "1", "the prepared statement still answers");
}

FED_TEST(LargeCatalogReadAheadDoesNotStartForAFilteredScan) {
  LargeCatalog c(8, 2);
  CheckEq(c.t.Scalar("SELECT count(*) FROM duckdb_tables() WHERE database_name = 'ath' AND schema_name IN ('db1', "
                     "'db2')"),
          "4", "a scan filtered to two databases lists their tables");
  Check(c.Count("ListTableMetadata") == 2, "and lists only those two, nothing ahead: " + c.Summary());
  c.ListedOnly({"db1", "db2"}, "no other database is listed");
}

FED_TEST(LargeCatalogAFailedPooledListingIsRaisedOnceAndNotListedAgain) {
  LargeCatalog c(6, 2);
  const char *tables = "SELECT count(*) FROM duckdb_tables() WHERE database_name = 'ath'";
  c.athena.override_listing_of["db3"] = FakeResponse::Error(400, "InvalidRequestException", "listing refused");
  const auto error = c.t.QueryError(tables);
  Check(Contains(error, "listing refused"), "the refused database fails the catalog-wide scan: " + error);
  idx_t db3 = 0;
  std::set<std::string> listed;
  for (const auto &body : c.athena.Bodies("ListTableMetadata")) {
    const auto database = MockAthena::Field(body, "DatabaseName");
    db3 += database == "db3";
    Check(listed.insert(database).second, "no database is listed twice: " + body);
  }
  CheckEq(std::to_string(db3), "1", "the refused database was asked once");
  c.athena.override_listing_of.erase("db3");
  CheckEq(c.t.Scalar(tables), "12", "the next statement lists everything");
}

FED_TEST(LargeCatalogADeniedDatabaseKeepsTheCatalogWideListing) {
  LargeCatalog c(4, 2);
  c.t.Query("CALL enable_logging('athena')");
  c.athena.override_listing_of["db2"] =
      FakeResponse::Error(400, "InvalidRequestException", "Insufficient Lake Formation permission(s) on db2");
  CheckEq(c.t.Scalar(ALL_TABLES), "6", "SHOW ALL TABLES lists the databases the caller may read");
  CheckEq(c.t.Scalar("SELECT count(*) FROM duckdb_logs WHERE type = 'athena' AND message LIKE "
                     "'%could not list the tables of db2%'"),
          "1", "and asks the denied one once for the transaction: " + c.Summary());
  CheckEq(c.t.Scalar(ALL_TABLES), "6", "the next statement asks again");
  CheckEq(c.t.Scalar("SELECT count(*) FROM duckdb_logs WHERE type = 'athena' AND message LIKE "
                     "'%could not list the tables of db2%'"),
          "2", "once more");
}

FED_TEST(LargeCatalogAnInterruptStopsTheReadAhead) {
  LargeCatalog c(12, 1);
  std::atomic<int> listings{0};
  c.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
    if (op == "ListTableMetadata") {
      ++listings;
      std::this_thread::sleep_for(std::chrono::milliseconds(150));
    }
  };
  std::thread interrupter([&] {
    while (listings.load() < 2) {
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    c.t.con.Interrupt();
  });
  const auto error = c.t.QueryError(ALL_TABLES);
  interrupter.join();
  c.athena.on_rpc = nullptr;
  Check(Contains(error, "INTERRUPT"), "the statement is cancelled: " + error);
  Check(c.Count("ListTableMetadata") < 12, "before every database was listed: " + c.Summary());
  CheckEq(c.t.Scalar(ALL_TABLES), "12", "the next statement lists the rest");
}

FED_TEST(LargeCatalogAThrottleStopsTheReadAhead) {
  LargeCatalog c(8, 1);
  c.t.Query("CALL enable_logging('athena')");
  auto calls = std::make_shared<std::atomic<int>>(0);
  c.t.http->SetHandler([&c, calls](const RecordedRequest &request) {
    if (request.Operation() == "ListTableMetadata" && ++*calls == 3) {
      return FakeResponse::Error(400, "ThrottlingException", "Rate exceeded");
    }
    return c.athena.Answer(request);
  });
  CheckEq(c.t.Scalar(ALL_TABLES), "8", "SHOW ALL TABLES lists every table after the throttled call is retried");
  CheckEq(c.t.Scalar("SELECT count(*) FROM duckdb_logs WHERE type = 'athena' AND message LIKE "
                     "'%was throttled, so the databases still due are listed one at a time%'"),
          "1", "the read-ahead stopped at the throttle");
  Check(c.Count("ListTableMetadata") >= 9, "the throttled call was sent again: " + c.Summary());
}

FED_TEST(LargeCatalogTheListingCapHoldsAcrossConnections) {
  LargeCatalog c(8, 1);
  ListingsInFlight listings(c.athena);
  duckdb::Connection other(c.t.db);
  std::string other_count;
  std::thread second([&] { other_count = RowsOf(other, ALL_TABLES); });
  CheckEq(c.t.Scalar(ALL_TABLES), "8", "the first connection lists every table");
  second.join();
  CheckEq(other_count, "8", "so does the second");
  Check(listings.most.load() <= 2,
        "never more than athena_metadata_concurrency (2) listings in flight for the "
        "catalog across both connections: " +
            std::to_string(listings.most.load()));
}

FED_TEST(LargeCatalogAScanAndAChangingTableOnTwoConnectionsStayConsistent) {
  LargeCatalog c(1, 3);
  duckdb::Connection other(c.t.db);
  std::atomic<bool> stop{false};
  std::atomic<int> bad_counts{0};
  std::thread scanning([&] {
    while (!stop.load()) {
      if (RowsOf(other, "SELECT count(*) FROM (SHOW TABLES FROM ath.db0)") != "3") {
        ++bad_counts;
      }
    }
  });
  for (int round = 0; round < 40; round++) {
    c.athena.ChangeTable("db0", "t1", [&](MockTable &table) {
      table.columns = round % 2 == 0 ? Table("t1", {{"id", "bigint"}, {"name", "string"}, {"flag", "boolean"}}).columns
                                     : Table("t1", {{"id", "bigint"}, {"name", "string"}}).columns;
    });
    const auto described = c.t.Described("ath.db0.t1");
    Check(described == COLUMNS || described == "id|BIGINT;name|VARCHAR;flag|BOOLEAN",
          "the changing table describes as one of its two shapes: " + described);
  }
  stop.store(true);
  scanning.join();
  CheckEq(std::to_string(bad_counts.load()), "0", "every scan on the other connection saw all three tables");
}

FED_TEST(LargeCatalogAViewReadOnItsOwnKeepsItsBackingTable) {
  LargeCatalog c(2, 2);
  MockTable view = Table("v", {{"id", "bigint"}});
  view.table_type = "VIRTUAL_VIEW";
  c.athena.AddView("db0", view, "SELECT id FROM db0.t0");
  CheckEq(c.t.Described("ath.db0.v"), "id|BIGINT", "a view in a database read one table at a time describes");
  CheckEq(c.t.Scalar("SELECT count(*) FROM ath.db0.v"), "1", "and reads");
  for (const auto &body : c.athena.Bodies("GetTableMetadata")) {
    Check(MockAthena::Field(body, "TableName").rfind(duckdb::FederationSchema::ViewBackingName(""), 0) != 0,
          "the view's backing table is never asked of the service: " + body);
  }
}

FED_TEST(LargeCatalogADatabaseCalledMainIsFoundBehindTheDefaultSchema) {
  LargeCatalog c(2, 1);
  c.athena.AddTable("main", Table("orders", {{"id", "bigint"}}), "SELECT 91::BIGINT AS id");
  CheckEq(c.t.Scalar("SELECT id FROM ath.orders"), "91", "a two-part name reads the service's database called main");
  Check(c.Count("GetDatabase") == 1, "after one GetDatabase for it: " + c.Summary());
  CheckEq(c.t.Scalar("SELECT id FROM ath.orders"), "91", "and again");
  Check(c.Count("GetDatabase") == 1, "without asking again: " + c.Summary());
  CheckEq(RowsOf(c.t.con, "SHOW TABLES FROM ath.main"), "orders", "and a filtered listing of that database lists it");
  Check(c.Count("GetDatabase") == 1 && c.Count("ListDatabases") == 0, "without another call: " + c.Summary());
}

FED_TEST(LargeCatalogADeniedMainIsNotMappedToTheDefaultDatabase) {
  FedTestDB t(LargeCatalog::Options());
  MockAthena athena(t);
  WorkGroupOn(athena, ATHENA_ENGINE_DUCKDB, true);
  athena.AddTable("sales", Table("orders", {{"id", "bigint"}, {"name", "string"}}),
                  "SELECT 1::BIGINT AS id, 'x' AS name");
  athena.AddTable("main", Table("orders", {{"id", "bigint"}}), "SELECT 91::BIGINT AS id");
  AttachAthena(t, "Database 'sales'");
  athena.override_op["GetDatabase"] = FakeResponse::Error(403, "AccessDeniedException", "not authorized to read main");
  const auto error = t.QueryError("DESCRIBE ath.main.orders");
  Check(Contains(error, "not authorized to read main"),
        "an explicit main whose GetDatabase is denied fails with the service's answer, not the default database's "
        "columns: " +
            error);
}

FED_TEST(LargeCatalogAWriteKeepsTheDatabasesAdmittedSoFar) {
  LargeCatalog c(3, 2);
  c.athena.accept_writes = true;
  c.t.Query("USE ath.db1");
  CheckEq(c.t.Described("ath.db1.t1"), COLUMNS, "a database is admitted by USE and a lookup");
  c.athena.statement_type = "";
  c.athena.substatement_type = "";
  c.athena.result_extension = ".csv";
  c.athena.query_results_body = MockAthena::QueryResultsJson(0, {{"Count", "bigint", 19, 0}}, {{"Count"}});
  c.athena.csv_body = "\"Count\"\n";
  c.athena.rewrite_stream = [&c](const string &, const string &) {
    return c.athena.StoreIpc("SELECT 0::BIGINT AS Count WHERE false");
  };
  Check(!c.t.Query("DROP TABLE ath.db2.t0")->HasError(), "a DDL on another database goes through and rediscovers");
  auto ddl = c.t.Query("CREATE TABLE fresh (id INTEGER)");
  Check(!ddl->HasError(), "a bare DDL after it still lands in the database USE named: " + ddl->GetError());
  Check(Contains(c.athena.LastQuery(), "db1.fresh"), "qualified with that database: " + c.athena.LastQuery());
}

FED_TEST(LargeCatalogADroppedDatabaseIsAMissingNamespaceUntilItIsBack) {
  LargeCatalog c(2, 2);
  CheckEq(c.t.Described("ath.db1.t0"), COLUMNS, "a table of the database");
  c.athena.databases[FEDERATION_ATHENA_DEFAULT_CATALOG].erase("db1");
  const auto gone = c.t.QueryError("SELECT * FROM ath.db1.t0");
  Check(Contains(gone, "schema \"db1\" does not exist"),
        "a database dropped at the service is a missing namespace: " + gone);
  Check(c.Count("GetDatabase") == 1, "confirmed by one GetDatabase: " + c.Summary());
  c.athena.AddTable("db1", Table("t0", {{"id", "bigint"}, {"name", "string"}}), "SELECT 2::BIGINT AS id, 'y' AS name");
  CheckEq(c.t.Described("ath.db1.t0"), COLUMNS, "created again under the same name, it reads on the next statement");
  Check(c.Count("GetDatabase") == 1 && c.Count("GetTableMetadata") == 3,
        "the table read proves the database is back, so no GetDatabase is needed: " + c.Summary());
}

FED_TEST(LargeCatalogAFailingListingPageLeavesTheLookupsDirect) {
  LargeCatalog c(1, 4);
  c.t.Query("CALL enable_logging('athena')");
  c.athena.override_listing_of["db0"] = FakeResponse::Error(400, "InvalidRequestException", "page refused");
  c.t.Query("BEGIN");
  CheckEq(c.t.Described("ath.db0.t0"), COLUMNS, "the first table");
  CheckEq(c.t.Described("ath.db0.t1"), COLUMNS, "the second table still describes when its page cannot be read");
  c.t.Query("COMMIT");
  Check(c.Count("GetTableMetadata") == 2 && c.Count("ListTableMetadata") == 1,
        "the refused page was asked once and both tables were read on their own: " + c.Summary());
  CheckEq(c.t.Scalar("SELECT count(*) FROM duckdb_logs WHERE type = 'athena' AND message LIKE "
                     "'%could not read a listing page of db0%'"),
          "1", "and logged");
}

FED_TEST(LargeCatalogAnAthenaExecuteDdlDropsTheConnectionCache) {
  LargeCatalog c(1, 2, "SET athena_metadata_cache_scope = 'connection'");
  FastPolling(c.t);
  c.athena.accept_writes = true;
  CheckEq(c.t.Described("ath.db0.t1"), COLUMNS, "the table is read once");
  const auto reads = c.Count("GetTableMetadata");
  CheckEq(c.t.Described("ath.db0.t1"), COLUMNS, "and described again");
  CheckEq(std::to_string(c.Count("GetTableMetadata") - reads), "0", "from the connection cache");
  Check(!c.t.Query("CALL athena_execute('ath', 'ALTER TABLE db0.t1 ADD COLUMNS (flag boolean)')")->HasError(),
        "the DDL runs on Athena");
  c.athena.ChangeTable("db0", "t1", [](MockTable &table) {
    table.columns = Table("t1", {{"id", "bigint"}, {"name", "string"}, {"flag", "boolean"}}).columns;
  });
  CheckEq(c.t.Described("ath.db0.t1"), "id|BIGINT;name|VARCHAR;flag|BOOLEAN",
          "the next statement reads the table as the DDL left it");
  CheckEq(std::to_string(c.Count("GetTableMetadata") - reads), "1", "with one call, the cached definition dropped");
}

FED_TEST(LargeCatalogADeniedOrThrottledTableReadFailsWithTheServicesAnswer) {
  LargeCatalog c(1, 2);
  c.athena.override_op["GetTableMetadata"] =
      FakeResponse::Error(403, "AccessDeniedException", "not authorized to read t0");
  auto error = c.t.QueryError("SELECT * FROM ath.db0.t0");
  Check(Contains(error, "not authorized to read t0") && Contains(error, "GetTableMetadata"),
        "a denied table read fails with the service's answer: " + error);
  CheckEq(std::to_string(c.Count("GetTableMetadata")), "1", "after one call, since a refusal is not retried");
  c.athena.override_op["GetTableMetadata"] = FakeResponse::Error(400, "ThrottlingException", "Rate exceeded");
  error = c.t.QueryError("SELECT * FROM ath.db0.t1");
  Check(Contains(error, "attempts") && Contains(error, "ThrottlingException: Rate exceeded"),
        "a throttle on every attempt fails naming the attempts and the last answer: " + error);
  Check(c.Count("GetTableMetadata") > 2, "after retrying: " + c.Summary());
  c.athena.override_op.erase("GetTableMetadata");
  CheckEq(c.t.Described("ath.db0.t1"), COLUMNS, "the next statement reads the table once the service answers");
}

FED_TEST(LargeCatalogAMixedCaseTableNameReadsTheTable) {
  LargeCatalog c(1, 2);
  CheckEq(c.t.Described("ath.db0.T1"), COLUMNS, "a table named in another case is read as the service folds it");
  CheckEq(c.t.Scalar("SELECT count(*) FROM ath.DB0.T1"), "1", "and reads");
  CheckEq(std::to_string(c.Count("GetTableMetadata")), "2", "one call per statement");
}

FED_TEST(LargeCatalogARowCountChangeKeepsTheEntryAndUpdatesTheEstimate) {
  LargeCatalog c(1, 2);
  c.athena.ChangeTable("db0", "t1", [](MockTable &table) { table.parameters_json = "{\"recordCount\":\"5\"}"; });
  CheckEq(c.t.Described("ath.db0.t1"), COLUMNS, "the table reads");
  const auto endpoint = EndpointOf(c.t);
  const auto generation = SchemaCacheGeneration(endpoint);
  const auto estimate = [&]() {
    string out;
    c.t.InTransaction([&](duckdb::ClientContext &context) {
      auto &catalog = duckdb::Catalog::GetCatalog(context, "ath").Cast<duckdb::FederationCatalog>();
      const auto rows = catalog.DeclaredRowCount("db0", "t1");
      out = rows.IsValid() ? std::to_string(rows.GetIndex()) : "none";
    });
    return out;
  };
  CheckEq(estimate(), "5", "the estimate is the listed count");
  c.athena.ChangeTable("db0", "t1", [](MockTable &table) { table.parameters_json = "{\"recordCount\":\"50\"}"; });
  CheckEq(c.t.Described("ath.db0.t1"), COLUMNS, "the next transaction re-reads the table");
  CheckEq(estimate(), "50", "and takes the new count");
  CheckEq(std::to_string(SchemaCacheGeneration(endpoint) - generation), "0",
          "without retiring the entry or forgetting the described source");
  c.athena.ChangeTable("db0", "t1", [](MockTable &table) {
    table.columns = Table("t1", {{"id", "bigint"}, {"name", "string"}, {"flag", "boolean"}}).columns;
  });
  CheckEq(c.t.Described("ath.db0.t1"), "id|BIGINT;name|VARCHAR;flag|BOOLEAN",
          "a changed declaration re-registers the table");
  CheckEq(std::to_string(SchemaCacheGeneration(endpoint) - generation), "1", "and forgets the described source once");
}

FED_TEST(LargeCatalogLogHttpHandsTheEngineLoggerToTheRequests) {
  LargeCatalog c(1, 1);
  CheckEq(c.t.Described("ath.db0.t0"), COLUMNS, "a table reads");
  for (const auto &request : c.t.http->Requests()) {
    Check(!request.has_logger, "no request carries the engine's HTTP logger while the setting is off");
  }
  c.t.Query("SET athena_log_http = true");
  const auto before = c.t.http->Requests().size();
  CheckEq(c.t.Described("ath.db0.t0"), COLUMNS, "the next transaction reads the table again");
  const auto &requests = c.t.http->Requests();
  Check(requests.size() > before, "and sent a request");
  for (size_t i = before; i < requests.size(); i++) {
    Check(requests[i].has_logger, "every request sent after SET carries the logger");
  }
}

FED_TEST(LargeCatalogAGetDatabaseFailureThatIsNotAMissFailsTheStatement) {
  LargeCatalog c(2, 1);
  c.athena.AddTable("late", Table("u", {{"id", "bigint"}}), "SELECT 8::BIGINT AS id");
  const char *late = "SELECT table_name FROM duckdb_tables() WHERE database_name = 'ath' AND schema_name = 'late'";
  c.athena.override_op["GetDatabase"] = FakeResponse::Error(403, "AccessDeniedException", "not authorized");
  auto refused = c.t.QueryError(late);
  Check(Contains(refused, "not authorized"),
        "a policy without athena:GetDatabase fails the lookup of a namespace with the service's answer: " + refused);
  c.athena.override_op["GetDatabase"] =
      FakeResponse::Error(400, "InvalidRequestException", "WorkGroup primary is disabled");
  refused = c.t.QueryError(late);
  Check(Contains(refused, "WorkGroup primary is disabled"),
        "a GetDatabase failure that is not a database miss fails the statement with the service's answer: " + refused);
  CheckEq(std::to_string(c.Count("GetDatabase")), "2", "one call each");
  Check(c.Count("ListDatabases") == 0, "and no listing re-read: " + c.Summary());
  c.athena.override_op.erase("GetDatabase");
  CheckEq(RowsOf(c.t.con, late), "u", "once the service answers, the same statement lists the namespace");
  CheckEq(std::to_string(c.Count("GetDatabase")), "3", "through one more GetDatabase call");
}

FED_TEST(LargeCatalogS3TablesNamespacesOfOneNameKeepTheirOwnTables) {
  FedTestDB t(LargeCatalog::Options());
  MockAthena athena(t);
  WorkGroupOn(athena, ATHENA_ENGINE_DUCKDB, true);
  athena.catalogs = {"AwsDataCatalog"};
  athena.glue_catalogs["s3tablescatalog"] = {"goods", "widgets"};
  athena.AddTable("tour", Table("region_targets", {{"id", "bigint"}, {"label", "string"}}),
                  "SELECT 1::BIGINT AS id, 'north' AS label", "s3tablescatalog/goods", "s3tablescatalog/goods");
  athena.AddTable("tour", Table("region_targets", {{"sku", "string"}, {"qty", "int"}}),
                  "SELECT 'a' AS sku, 2::INTEGER AS qty", "s3tablescatalog/widgets", "s3tablescatalog/widgets");
  FastPolling(t);
  t.Query("SET athena_metadata_cache_scope = 'connection'");
  AttachAthena(t, "S3Tables '*'");
  CheckEq(t.Described("ath.\"s3tablescatalog/goods.tour\".region_targets"), "id|BIGINT;label|VARCHAR",
          "the first bucket's table reads its own columns");
  CheckEq(t.Described("ath.\"s3tablescatalog/widgets.tour\".region_targets"), "sku|VARCHAR;qty|INTEGER",
          "and the second bucket's table of the same namespace and name reads its own, not the cached first");
  CheckEq(t.Scalar("SELECT qty FROM ath.\"s3tablescatalog/widgets.tour\".region_targets"), "2", "and scans them");
}

FED_TEST(LargeCatalogANonAsciiNamespaceListsThroughShowTablesFrom) {
  LargeCatalog c(1, 1);
  c.athena.AddTable("\303\274bersicht", Table("posten", {{"id", "bigint"}}), "SELECT 1::BIGINT AS id");
  CheckEq(RowsOf(c.t.con, "SHOW TABLES FROM ath.\"\303\274bersicht\""), "posten",
          "SHOW TABLES FROM a non-ASCII namespace lists it through the database listing");
#if defined(FEDERATION_DUCKDB_SCHEMAS_FOR_SCAN)
  Check(c.Count("ListDatabases") == 0 && c.Count("GetDatabase") == 1,
        "since the engine binds SHOW TABLES FROM to the schema's oid, resolved by one GetDatabase: " + c.Summary());
#else
  Check(c.Count("ListDatabases") > 0,
        "since a lower() comparison with a non-ASCII constant is not pinned: " + c.Summary());
#endif
  CheckEq(RowsOf(c.t.con, "SELECT table_name FROM duckdb_tables() WHERE schema_name = '\303\274bersicht'"), "posten",
          "an exact filter resolves the name as the service spells it");
}

FED_TEST(LargeCatalogAWrongCatalogOptionIsReportedByTheFirstStatement) {
  FedTestDB t(LargeCatalog::Options());
  MockAthena athena(t);
  WorkGroupOn(athena, ATHENA_ENGINE_DUCKDB, true);
  athena.AddDatabase("db0");
  athena.AddTable("db0", Table("t0", {{"id", "bigint"}}), "SELECT 1::BIGINT AS id");
  AttachAthena(t, "Catalog 'nope'");
  Check(athena.Count("ListDatabases") == 0 && athena.Count("GetDatabase") == 0,
        "ATTACH with lazy listing reads no catalog metadata, so a wrong Catalog option passes it");
  const auto error = t.QueryError("SELECT * FROM ath.db0.t0");
  Check(Contains(error, "Cannot find catalog nope"), "the first statement reports the service's answer: " + error);
  CheckEq(std::to_string(athena.Count("GetTableMetadata")), "1", "after one call");
}

FED_TEST(LargeCatalogAFilteredScanAfterACompleteListingReadsOneDatabase) {
  LargeCatalog c(3, 2);
  CheckEq(c.t.Scalar("SELECT count(*) FROM (SHOW ALL TABLES) WHERE database = 'ath'"), "6", "a catalog-wide listing");
  const auto databases = c.Count("ListDatabases");
  const auto listings = c.Count("ListTableMetadata");
  CheckEq(RowsOf(c.t.con, "SHOW TABLES FROM ath.db1"), "t0;t1", "SHOW TABLES FROM one database still answers");
  CheckEq(std::to_string(c.Count("ListDatabases") - databases), "0",
          "without re-reading the database listing, though it is complete");
  CheckEq(std::to_string(c.Count("ListTableMetadata") - listings), "1",
          "listing that one database for the transaction");
}

FED_TEST(LargeCatalogADatabaseCreatedAfterACompleteListingIsLookedUp) {
  LargeCatalog c(2, 1);
  CheckEq(c.t.Scalar(ALL_TABLES), "2", "a catalog-wide listing completes the enumeration");
  const auto databases = c.Count("ListDatabases");
  c.athena.AddTable("late", Table("u", {{"id", "bigint"}}), "SELECT 8::BIGINT AS id");
  CheckEq(
      RowsOf(c.t.con, "SELECT table_name FROM duckdb_tables() WHERE database_name = 'ath' AND schema_name = 'late'"),
      "u", "an exact filter finds a database created after the enumeration");
  CheckEq(RowsOf(c.t.con, "SHOW TABLES FROM ath.late"), "u", "as does SHOW TABLES FROM");
  Check(c.Count("GetDatabase") >= 1 && c.Count("ListDatabases") == databases,
        "through GetDatabase, not another database listing: " + c.Summary());
}

FED_TEST(LargeCatalogAnImpossibleNameListsNoDatabase) {
  LargeCatalog c(2, 1);
  for (const char *name : {"'pg_catalog'", "'information_schema'", "''", "repeat('x', 129)"}) {
    CheckEq(RowsOf(c.t.con, string("SELECT table_name FROM duckdb_tables() WHERE schema_name = ") + name), "",
            string("a name no Athena namespace can carry lists nothing: ") + name);
  }
  CheckEq(RowsOf(c.t.con, "SELECT table_name FROM duckdb_tables() WHERE schema_oid = -1"), "",
          "nor does an oid no schema can have");
  Check(c.Calls() == 0, "and asks the service for nothing: " + c.Summary());
}

FED_TEST(LargeCatalogAMissInAnUnreferencedDatabaseCostsOneGetDatabase) {
  LargeCatalog c(2, 1);
  Check(Contains(c.t.QueryError("SELECT * FROM ath.db1.nope"), "nope"), "the miss is reported");
  CheckEq(std::to_string(c.Count("GetDatabase")), "1", "the database is asked for once: " + c.Summary());
  CheckEq(std::to_string(c.Count("GetTableMetadata")), "1", "and the table once");
}

FED_TEST(LargeCatalogFilteredListingShapesReadOneDatabase) {
  LargeCatalog c(3, 2);
  const char *shapes[] = {
      "SELECT count(*) FROM (SHOW TABLES FROM ath.db1)",
      "SELECT count(*) FROM duckdb_tables() WHERE database_name = 'ath' AND schema_name = 'db1'",
      "SELECT count(*) FROM duckdb_columns() WHERE database_name = 'ath' AND schema_name = 'db1'",
      "SELECT count(*) FROM information_schema.table_constraints WHERE table_catalog = 'ath' AND table_schema = "
      "'db1'",
  };
  const char *answers[] = {"2", "2", "4", "0"};
  idx_t listings = 0;
  for (idx_t i = 0; i < 4; i++) {
    CheckEq(c.t.Scalar(shapes[i]), answers[i], string("the shape answers: ") + shapes[i]);
    CheckEq(std::to_string(c.Count("GetDatabase")), "1", "one GetDatabase admitted the database, for every shape");
    Check(c.Count("ListDatabases") == 0, "and no database listing page was read: " + c.Summary());
    CheckEq(std::to_string(c.Count("ListTableMetadata") - listings), "1",
            "and the database's own page is read once per statement");
    listings = c.Count("ListTableMetadata");
  }
  c.t.Query("PREPARE by_name AS SELECT count(*) FROM duckdb_tables() WHERE database_name = 'ath' AND schema_name = $1");
  CheckEq(c.t.Scalar("EXECUTE by_name('db2')"), "2", "a schema name bound as a parameter answers");
  CheckEq(std::to_string(c.Count("GetDatabase")), "2", "through one GetDatabase for the newly named database");
  Check(c.Count("ListDatabases") == 0, "still without a database listing page: " + c.Summary());
  CheckEq(std::to_string(c.Count("ListTableMetadata") - listings), "1", "and that database's own page");
}

FED_TEST(LargeCatalogShowTablesUnderUseReadsTheSearchPathDatabaseAlone) {
  LargeCatalog c(3, 2);
  c.t.Query("USE ath.db1");
  const auto admitted = c.Count("GetDatabase");
  CheckEq(RowsOf(c.t.con, "SHOW TABLES"), "t0;t1", "SHOW TABLES under USE lists the database in the search path");
#if defined(FEDERATION_DUCKDB_SCHEMAS_FOR_SCAN)
  Check(c.Count("ListDatabases") >= 1 && c.Count("GetDatabase") <= admitted + 2,
        "through the database listing, since the engine binds SHOW TABLES as an OR of schema oids it does not push "
        "down: " +
            c.Summary());
#else
  Check(c.Count("ListDatabases") == 0, "without reading the database listing: " + c.Summary());
  Check(c.Count("GetDatabase") <= admitted + 2,
        "and at most the miss of the engine's function names and the one-time check for a database called main: " +
            c.Summary());
  c.ListedOnly({"db1"}, "only the search path's database is listed");
#endif
}

FED_TEST(LargeCatalogTheFirstFullListingDropsAnAdmittedDatabaseTheServiceLost) {
  LargeCatalog c(3, 1);
  CheckEq(c.t.Described("ath.db1.t0"), COLUMNS, "a table admits its database");
  c.athena.databases[duckdb::FEDERATION_ATHENA_DEFAULT_CATALOG].erase("db1");
  CheckEq(RowsOf(c.t.con,
                 "SELECT schema_name FROM duckdb_schemas() WHERE database_name = 'ath' AND schema_name "
                 "LIKE 'db%' ORDER BY 1"),
          "db0;db2", "the first catalog-wide listing leaves out the database the service no longer lists");
}
