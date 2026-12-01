// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <functional>
#include <thread>

#include "duckdb/catalog/catalog.hpp"
#include "engine/catalog.hpp"
#include "mock_athena.hpp"

using namespace fedtest;
using duckdb::ClientContext;
using duckdb::Identifier;
using std::string;

namespace {

using Parks = std::function<bool(const string &, const RecordedRequest &)>;

Parks TablesOf(const string &database) {
  return [database](const string &op, const RecordedRequest &request) {
    return op == "ListTableMetadata" && MockAthena::Field(request.body, "DatabaseName") == database;
  };
}

Parks TableOf(const string &database, const string &table) {
  return [database, table](const string &op, const RecordedRequest &request) {
    return op == "GetTableMetadata" && MockAthena::Field(request.body, "DatabaseName") == database &&
           MockAthena::Field(request.body, "TableName") == table;
  };
}

struct TwoDatabases {
  TwoDatabases() : athena(t) {
    AddOrders(athena);
    athena.AddTable("other", Table("items", {{"id", "bigint"}}), "SELECT 5::BIGINT AS id");
    FastPolling(t);
    t.Query("SET GLOBAL catalog_error_max_schemas = 0");
    t.Query("CALL enable_logging('athena')");
    AttachAthena(t);
    CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the sales tables are listed");
    CheckEq(t.Scalar("SELECT id FROM ath.other.items"), "5", "the other database's tables are listed");
  }

  string Fetches(const string &database) {
    const auto requests = athena.http->RequestsFor("GetTableMetadata");
    return std::to_string(std::count_if(requests.begin(), requests.end(), [&](const RecordedRequest &request) {
      return MockAthena::Field(request.body, "DatabaseName") == database;
    }));
  }

  void Appears(const string &database, const string &table) {
    athena.AddTable(database, Table(table, {{"id", "bigint"}}), "SELECT 6::BIGINT AS id");
  }

  std::uintptr_t Published(const string &schema) {
    std::uintptr_t address = 0;
    t.InTransaction([&](ClientContext &context) {
      address = reinterpret_cast<std::uintptr_t>(&AthenaCatalogOf(context).GetSchema(context, Identifier(schema)));
    });
    return address;
  }

  FedTestDB t;
  MockAthena athena;
};

Parks DatabaseListing() {
  return [](const string &op, const RecordedRequest &) { return op == "ListDatabases"; };
}

class Parked {
 public:
  Parked(TwoDatabases &f, const string &sql, Parks parks) : f_(f), con_(f.t.db) {
    con_.Query("SET athena_poll_ms = 1");
    f.athena.on_rpc = [this, parks](const string &op, const RecordedRequest &request) {
      if (parks(op, request) && !parked_.exchange(true)) {
        reading_.Release();
        hold_.WaitFor(HELD_AT_MOST);
        resumed_ = true;
      }
    };
    OnLock([this](std::timed_mutex &lock) {
      hold_.Release();
      return LockWithinAMinute(lock);
    });
    thread_ = std::thread([this, sql] { answer_ = Answer(con_, sql); });
    if (!reading_.WaitFor()) {
      hold_.Release();
      Check(false, "the first connection reached the request it is held at");
    }
  }

  ~Parked() {
    hold_.Release();
    if (thread_.joinable()) {
      thread_.join();
    }
    f_.athena.on_rpc = nullptr;
    f_.t.clock->on_lock = nullptr;
  }

  void OnLock(std::function<bool(std::timed_mutex &)> then) {
    f_.t.clock->on_lock = [this, then](std::timed_mutex &lock) {
      waited_ = true;
      return then(lock);
    };
  }

  bool Waited() const { return waited_ || resumed_; }

  bool Contended() const { return waited_; }

  string Finish() {
    hold_.Release();
    thread_.join();
    return answer_;
  }

  string Then(const string &sql) { return Answer(con_, sql); }

 private:
  TwoDatabases &f_;
  duckdb::Connection con_;
  Gate reading_;
  Gate hold_;
  std::atomic<bool> parked_{false};
  std::atomic<bool> waited_{false};
  std::atomic<bool> resumed_{false};
  std::thread thread_;
  string answer_;
};

const char SALES_MISS[] = "SELECT * FROM ath.sales.nope";
const char SECOND_SALES_MISS[] = "SELECT * FROM ath.sales.missing";
const char OTHER_MISS[] = "SELECT * FROM ath.other.nope";
const char DDL[] = "CREATE TABLE ath.other.made (id BIGINT)";

}

FED_TEST(ConcurrentReadsAMissInAnotherDatabaseDoesNotWaitForTheReadInFlight) {
  TwoDatabases f;
  Parked first(f, SALES_MISS, TableOf("sales", "nope"));
  Check(Contains(f.t.QueryError(OTHER_MISS), "does not exist"),
        "a miss in the other database answers while the first connection reads a table of sales on its own");
  Check(!first.Waited(), "without waiting on the lock the held read holds");
  CheckEq(f.Fetches("other"), "1", "after one read of its own");
  Check(Contains(first.Finish(), "does not exist"), "the held read then answers its own miss");
  CheckEq(f.Fetches("sales"), "1", "with its one read");
}

FED_TEST(ConcurrentReadsAMissWithTheDidYouMeanScanDoesNotWaitForTheReadInFlight) {
  TwoDatabases f;
  f.t.Query("SET catalog_error_max_schemas = 100");
  Parked first(f, SALES_MISS, TableOf("sales", "nope"));
  Check(Contains(f.t.QueryError(OTHER_MISS), "does not exist"),
        "with the engine's did-you-mean scan on, a miss in the other database answers while a sales table is read");
  Check(!first.Waited(), "without waiting on the lock the held read holds");
  CheckEq(f.Fetches("other"), "1", "after one read of its own, the scan finding both databases loaded");
  Check(Contains(first.Finish(), "does not exist"), "the held read then answers");
}

FED_TEST(ConcurrentReadsASchemaMissDoesNotWaitForATableRead) {
  TwoDatabases f;
  f.Appears("sales", "returns");
  Parked first(f, "SELECT id FROM ath.sales.returns", TableOf("sales", "returns"));
  f.Appears("fresh", "t");
  CheckEq(f.t.Described("ath.fresh.t"), "id|BIGINT",
          "DESCRIBE admits a database created at the service while another connection reads a sales table");
  Check(!first.Waited(), "without waiting for that read");
  CheckEq(ListingReads(f.athena), "2 listings, 3 schema loads", "through one listing and one load of its own");
  CheckEq(first.Finish(), "6", "the held read then answers with the table it found");
  CheckEq(f.t.Scalar("SELECT id FROM ath.sales.returns"), "6", "so that table answers");
  CheckEq(f.t.Described("ath.fresh.t"), "id|BIGINT", "and the database admitted meanwhile survives");
  CheckEq(ListingReads(f.athena), "2 listings, 3 schema loads", "without a listing or a load more");
}

FED_TEST(ConcurrentReadsAClearedListingIsReadAgainWithoutWaitingForATableRead) {
  TwoDatabases f;
  Parked first(f, SALES_MISS, TableOf("sales", "nope"));
  ClearAthenaCache(f.t);
  Check(!f.t.Rows("EXPLAIN SELECT id FROM ath.other.items").empty(),
        "EXPLAIN after athena_clear_cache reads the listing again while another connection reads a sales table");
  Check(!first.Waited(), "without waiting for that read");
  CheckEq(ListingReads(f.athena), "2 listings, 3 schema loads", "through one listing and one load of its own");
  Check(Contains(first.Finish(), "does not exist"), "the held read then answers");
}

FED_TEST(ConcurrentReadsADdlRediscoveryDoesNotWaitForATableRead) {
  TwoDatabases f;
  Parked first(f, SALES_MISS, TableOf("sales", "nope"));
  f.athena.accept_writes = true;
  AnswerDdl(f.athena);
  const auto listed = f.Published("other");
  CheckEq(Joined(f.t.Rows(DDL)), "", "a DDL on the catalog runs while another connection reads a sales table");
  Check(f.Published("other") != listed, "and its rediscovery publishes the DDL's namespace again");
  Check(!first.Waited(), "without waiting for that read");
  Check(Contains(first.Finish(), "does not exist"), "the held read then answers");
}

FED_TEST(ConcurrentReadsASecondMissInTheSameDatabaseWaitsForTheReadInFlight) {
  TwoDatabases f;
  Parked first(f, SALES_MISS, TableOf("sales", "nope"));
  Check(Contains(f.t.QueryError(SECOND_SALES_MISS), "does not exist"),
        "a second connection missing another name in sales answers");
  Check(first.Contended(), "after waiting for the read in flight instead of reading beside it");
  Check(Contains(first.Finish(), "does not exist"), "the held read answers");
  CheckEq(f.Fetches("sales"), "2", "and the waiter then read its own name");
}

FED_TEST(ConcurrentReadsAWaiterForTheSameDatabaseAnswersAnInterrupt) {
  TwoDatabases f;
  Parked first(f, SALES_MISS, TableOf("sales", "nope"));
  first.OnLock([&](std::timed_mutex &) {
    f.t.con.Interrupt();
    return false;
  });
  const auto error = f.t.QueryError(SECOND_SALES_MISS);
  Check(first.Contended(), "the second connection waited for the read in flight");
  Check(Contains(error, "INTERRUPT"), "and answered its interrupt while waiting: " + error);
  Check(Contains(first.Finish(), "does not exist"), "the held read answers");
  CheckEq(f.Fetches("sales"), "1", "and the interrupted connection did not read itself");
}

FED_TEST(ConcurrentReadsALookupWaitingForAFirstLoadDoesNotWaitForAReadThatFollowsIt) {
  TwoDatabases f;
  ClearAthenaCache(f.t);
  Parked load(f, "SELECT count(*) FROM ath.sales.orders", TablesOf("sales"));
  Gate reading, read;
  duckdb::Connection missing(f.t.db);
  string miss_answer;
  std::thread miss;
  JoinOnExit join_miss{miss};
  std::atomic<int> waits{0};
  const auto hold_read = [&](const string &op, const RecordedRequest &request) {
    if (TableOf("sales", "nope")(op, request)) {
      reading.Release();
      read.WaitFor(HELD_AT_MOST);
    }
  };
  const auto lookup = std::this_thread::get_id();
  load.OnLock([&](std::timed_mutex &lock) {
    if (std::this_thread::get_id() != lookup) {
      return LockWithinAMinute(lock);
    }
    if (++waits > 1) {
      read.Release();
      return LockWithinAMinute(lock);
    }
    load.Finish();
    f.athena.on_rpc = hold_read;
    miss = std::thread([&] { miss_answer = Answer(missing, SALES_MISS); });
    Check(reading.WaitFor(), "a miss reads its table once the first load finished");
    return false;
  });
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "a lookup that waited for the first load answers");
  CheckEq(std::to_string(waits), "1", "once that load finished, without waiting for the read that followed it");
  read.Release();
  if (miss.joinable()) {
    miss.join();
  }
  Check(Contains(miss_answer, "does not exist"), "the read then answers its miss: " + miss_answer);
}

FED_TEST(ConcurrentReadsBindOnlyStatementsDoNotWaitForAReadInFlight) {
  TwoDatabases f;
  Parked first(f, SALES_MISS, TableOf("sales", "nope"));
  f.Appears("other", "explained");
  Check(!f.t.Rows("EXPLAIN SELECT id FROM ath.other.explained").empty(), "EXPLAIN binds a new table");
  f.Appears("other", "described");
  CheckEq(f.t.Described("ath.other.described"), "id|BIGINT", "DESCRIBE sees the next new table");
  f.Appears("other", "prepared");
  f.t.Query("PREPARE prepared_rows AS SELECT id FROM ath.other.prepared");
  Check(!first.Waited(), "none of them waited for the read of sales in flight");
  CheckEq(f.Fetches("other"), "3", "each read its table once");
  CheckEq(f.t.Scalar("EXECUTE prepared_rows"), "6", "the prepared statement executes");
  Check(Contains(first.Finish(), "does not exist"), "the held read then answers");
}
