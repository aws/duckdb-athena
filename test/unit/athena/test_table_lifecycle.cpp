// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <chrono>
#include <filesystem>
#include <fstream>
#include <thread>

#include "aws/athena_client.hpp"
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

struct LoadedSales {
  LoadedSales() : athena(t) {
    AddOrders(athena);
    FastPolling(t);
    t.Query("SET catalog_error_max_schemas = 0");
    t.Query("CALL enable_logging('athena')");
    AttachAthena(t);
    CheckEq(t.Scalar(ORDERS), "3", "the sales listing is loaded by a read");
  }
  void Appears(const string &name, const string &fill = "SELECT 9::BIGINT AS id") {
    athena.AddTable("sales", Table(name, {{"id", "bigint"}}), fill);
  }
  string Loads() { return std::to_string(athena.Count("ListTableMetadata")); }
  FedTestDB t;
  MockAthena athena;
};

}

FED_TEST(TableLifecycleARedirectedLookupKeepsTheTransactionsReRead) {
  LoadedSales f;
  f.t.InTransaction([&](ClientContext &context) {
    auto &catalog = Catalog::GetCatalog(context, Identifier("ath")).Cast<FederationCatalog>();
    const EntryLookupInfo lookup(CatalogType::TABLE_ENTRY,
                                 QualifiedName(Identifier("ath"), Identifier("sales"), Identifier("returns")));
    auto transaction = catalog.GetCatalogTransaction(context);
    auto stale = catalog.LookupSchema(transaction, EntryLookupInfo::SchemaLookup(lookup, {Identifier("sales")}),
                                      OnEntryNotFound::RETURN_NULL);
    Check(stale != nullptr, "the lookup holds the generation published before the miss");
    duckdb::Connection other(f.t.db);
    f.Appears("other_new", "SELECT 1::BIGINT AS id");
    CheckEq(Answer(other, "SELECT id FROM ath.sales.other_new"), "1",
            "another connection's miss publishes a new generation before the table exists");
    CheckEq(f.Loads(), "2", "with one re-read");
    f.Appears("returns");
    auto entry = stale->LookupEntry(transaction, lookup);
    Check(entry && entry->name.GetIdentifierName() == "returns",
          "the lookup redirected to that generation misses there and takes this transaction's own re-read, which "
          "finds the table");
    CheckEq(f.Loads(), "3", "one re-read of its own");
    Check(stale->LookupEntry(transaction, lookup) != nullptr, "and the table reads again in the transaction");
    CheckEq(f.Loads(), "3", "without another");
  });
}

FED_TEST(TableLifecycleASecondMissAfterARedirectDoesNotReReadAgain) {
  LoadedSales f;
  f.t.InTransaction([&](ClientContext &context) {
    auto &catalog = Catalog::GetCatalog(context, Identifier("ath")).Cast<FederationCatalog>();
    const EntryLookupInfo lookup(CatalogType::TABLE_ENTRY,
                                 QualifiedName(Identifier("ath"), Identifier("sales"), Identifier("nope")));
    auto transaction = catalog.GetCatalogTransaction(context);
    auto stale = catalog.LookupSchema(transaction, EntryLookupInfo::SchemaLookup(lookup, {Identifier("sales")}),
                                      OnEntryNotFound::RETURN_NULL);
    duckdb::Connection other(f.t.db);
    f.Appears("other_new", "SELECT 1::BIGINT AS id");
    CheckEq(Answer(other, "SELECT id FROM ath.sales.other_new"), "1",
            "another connection's miss publishes a new generation");
    CheckEq(f.Loads(), "2", "with one re-read");
    Check(!stale->LookupEntry(transaction, lookup), "a redirected lookup of a name the service lacks re-reads once");
    CheckEq(f.Loads(), "3", "for this transaction");
    Check(!stale->LookupEntry(transaction, lookup), "and the same name misses again");
    CheckEq(f.Loads(), "3", "without a further re-read, the memo holds");
  });
}

FED_TEST(TableLifecycleAnUnchangedReReadKeepsTheGeneration) {
  LoadedSales f;
  const auto before = f.t.Scalar("SELECT count(*) FROM duckdb_tables() WHERE database_name = 'ath'");
  duckdb::Connection holder(f.t.db);
  holder.BeginTransaction();
  CheckEq(Answer(holder, ORDERS), "3", "an open transaction on another connection pins the current generation");
  Check(Contains(f.t.QueryError("SELECT * FROM ath.sales.nope"), "does not exist"), "a miss re-reads the namespace");
  CheckEq(f.Loads(), "2", "once");
  f.t.InTransaction([&](ClientContext &context) {
    CheckEq(std::to_string(AthenaCatalogOf(context).RetiredStateCount()), "0",
            "the listing came back unchanged, so no generation was published and none retired");
  });
  holder.Commit();
  CheckEq(f.t.Scalar("SELECT count(*) FROM duckdb_tables() WHERE database_name = 'ath'"), before,
          "the catalog lists the same tables");
  CheckEq(f.t.Scalar(ORDERS), "3", "and reads them");
  CheckEq(f.Loads(), "2", "without another re-read");
}

FED_TEST(TableLifecycleAReplacementScanUnderUseCostsOneReReadPerStatement) {
  LoadedSales f;
  const auto probe =
      std::filesystem::temp_directory_path() /
      ("fedtest-lifecycle-" + std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()) + ".csv");
  std::ofstream(probe) << "a,b\n1,2\n";
  struct Remove {
    std::filesystem::path path;
    ~Remove() {
      std::error_code ignored;
      std::filesystem::remove(path, ignored);
    }
  } remove{probe};
  const string file = "'" + probe.string() + "'";
  CheckEq(f.t.Scalar("SELECT count(*) FROM " + file), "1", "a file reads without USE");
  CheckEq(f.Loads(), "1", "without touching the catalog");
  f.t.Query("USE ath.sales");
  CheckEq(f.t.Scalar("SELECT count(*) FROM " + file), "1", "the file reads under USE");
  CheckEq(f.Loads(), "2", "after one re-read of the namespace, since the bare name is looked up there first");
  CheckEq(f.t.Scalar("SELECT count(*) FROM " + file), "1", "and again");
  CheckEq(f.Loads(), "3", "at one re-read per statement in autocommit");
  CheckEq(f.t.Scalar("SELECT count(*) FROM read_csv(" + file + ")"), "1", "a table function reads");
  CheckEq(f.Loads(), "3", "without a re-read, since a function name is not a relation lookup");
  f.t.Scalar("SELECT count(*) FROM duckdb_logs");
  CheckEq(f.Loads(), "4", "a bare table-function name probed the namespace once more");
  f.t.Scalar("SELECT count(*) FROM duckdb_logs()");
  CheckEq(f.Loads(), "4", "its call did not");
}

FED_TEST(TableLifecycleASearchPathOverTwoNamespacesReReadsTheFirstPerStatement) {
  LoadedSales f;
  f.athena.AddTable("archive", Table("old_orders", {{"id", "bigint"}}), "SELECT 1::BIGINT AS id");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.archive.old_orders"), "1", "the second namespace is loaded");
  CheckEq(f.Loads(), "2", "by its own listing");
  f.t.Query("SET search_path = 'ath.sales,ath.archive'");
  CheckEq(f.t.Scalar("SELECT count(*) FROM old_orders"), "1", "a bare name of the second namespace reads");
  CheckEq(f.Loads(), "3", "after one re-read of the first namespace, which was probed first");
  CheckEq(f.t.Scalar("SELECT count(*) FROM old_orders"), "1", "and reads again");
  CheckEq(f.Loads(), "4", "at one re-read of the first namespace per statement");
  CheckEq(f.t.Scalar("SELECT count(*) FROM orders"), "3", "a bare name of the first namespace reads");
  CheckEq(f.Loads(), "4", "without any re-read");
  f.t.Query("RESET search_path");
}

FED_TEST(TableLifecyclePrepareOverATableNotYetCreatedThenExecute) {
  LoadedSales f;
  const auto error = f.t.QueryError("PREPARE later AS " + string(RETURNS));
  Check(Contains(error, "does not exist"),
        "PREPARE over a table the service does not list yet fails to bind: " + error);
  CheckEq(f.Loads(), "2", "after one re-read");
  f.Appears("returns");
  f.t.Query("PREPARE later AS " + string(RETURNS));
  CheckEq(f.Loads(), "3", "PREPARE after the table appears re-reads once and binds");
  CheckEq(f.t.Scalar("EXECUTE later"), "9", "EXECUTE reads it");
  CheckEq(f.Loads(), "3", "without another re-read");
  CheckEq(f.t.Scalar("EXECUTE later"), "9", "and again");
  CheckEq(f.Loads(), "3", "the rebind finds the table in the published generation");
}

FED_TEST(TableLifecycleADroppedTableCostsOneReReadPerLaterStatement) {
  LoadedSales f;
  f.athena.DropTable("sales", "orders");
  CheckEq(f.t.Scalar(ORDERS), "3", "a table dropped at the service still reads from the loaded listing");
  CheckEq(f.Loads(), "1", "without a re-read");
  Check(Contains(f.t.QueryError("SELECT * FROM ath.sales.nope"), "does not exist"), "a miss re-reads the namespace");
  CheckEq(f.Loads(), "2", "once");
  for (int i = 0; i < 2; i++) {
    Check(Contains(f.t.QueryError(ORDERS), "does not exist"),
          "the dropped table is gone from the fresh generation and its lookup now misses");
  }
  CheckEq(f.Loads(), "4", "at one re-read per statement that names it, in autocommit");
}

FED_TEST(TableLifecycleTwoConnectionsMissingOnTwoNewTablesShareOneReRead) {
  LoadedSales f;
  f.Appears("returns");
  f.Appears("refunds", "SELECT 7::BIGINT AS id");
  Gate listing;
  std::atomic<int> listings{0};
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
    if (op == "ListTableMetadata" && listings.fetch_add(1) == 0) {
      listing.Release();
    }
  };
  duckdb::Connection other(f.t.db);
  string second_answer;
  std::thread second([&] {
    listing.Wait();
    second_answer = Answer(other, "SELECT id FROM ath.sales.refunds");
  });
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
  CheckEq(f.t.Scalar(RETURNS), "9", "the first connection's miss re-reads and finds its table");
  second.join();
  CheckEq(second_answer, "7", "the second connection, missing on another new table during that re-read, finds its own");
  Check(f.athena.Count("ListTableMetadata") == 2, "sharing the first connection's re-read, which it waited for: " +
                                                      std::to_string(f.athena.Count("ListTableMetadata")));
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.refunds"), "1", "both tables read on the first connection");
}

FED_TEST(TableLifecycleAServiceFailureOnTheReReadIsReportedOnce) {
  LoadedSales f;
  for (const auto &answer :
       {std::make_pair(FakeResponse::Error(400, "ThrottlingException", "slow down"), "slow down"),
        std::make_pair(FakeResponse::Error(500, "InternalServerException", "service hiccup"), "service hiccup")}) {
    f.athena.override_op["ListTableMetadata"] = answer.first;
    const auto before = f.athena.Count("ListTableMetadata");
    const auto error = f.t.QueryError("SELECT * FROM ath.sales.nope");
    Check(Contains(error, answer.second) &&
              Contains(error, "after " + std::to_string(duckdb::FEDERATION_ATHENA_ATTEMPTS) + " attempts"),
          "the miss fails once with the service's answer after the policy's attempts: " + error);
    Check(f.athena.Count("ListTableMetadata") == before + duckdb::FEDERATION_ATHENA_ATTEMPTS,
          "the policy's attempts at the listing: " + std::to_string(f.athena.Count("ListTableMetadata") - before));
    f.athena.override_op.erase("ListTableMetadata");
    CheckEq(f.t.Scalar(ORDERS), "3", "the loaded listing still reads");
  }
  f.Appears("returns");
  CheckEq(f.t.Scalar(RETURNS), "9", "and the next miss re-reads and finds the new table");
}

FED_TEST(TableLifecycleATimeTravelLookupOfANewTableReReads) {
  LoadedSales f;
  f.athena.store_query_rewrite = [](const string &sql) {
    return duckdb::StringUtil::Replace(sql, " AT (VERSION => 1)", "");
  };
  f.Appears("returns");
  CheckEq(f.t.Scalar("SELECT id FROM ath.sales.returns AT (VERSION => 1)"), "9",
          "a time-travel read of a table created after the listing re-reads and reads its snapshot");
  CheckEq(f.Loads(), "2", "after one re-read");
  CheckEq(f.t.Scalar(RETURNS), "9", "the current read answers too");
  CheckEq(f.Loads(), "2", "without another");
  f.athena.store_query_rewrite = nullptr;
}

FED_TEST(TableLifecycleATableRecreatedAsAViewAndBack) {
  LoadedSales f;
  f.athena.DropTable("sales", "orders");
  f.athena.Gen("DROP TABLE sales.orders");
  auto view = Table("orders", {{"id", "bigint"}});
  view.table_type = "VIRTUAL_VIEW";
  f.athena.AddView("sales", view, "SELECT 5::BIGINT AS id");
  Check(Contains(f.t.QueryError("SELECT * FROM ath.sales.nope"), "does not exist"), "a miss re-reads the namespace");
  CheckEq(f.t.Scalar("SELECT id FROM ath.sales.orders"), "5", "the name now reads as the view");
  CheckEq(f.t.Scalar("SELECT count(*) FROM duckdb_views() WHERE database_name = 'ath' AND view_name = 'orders'"), "1",
          "and is listed as a view");
  f.athena.databases[duckdb::FEDERATION_ATHENA_DEFAULT_CATALOG]["sales"].clear();
  f.athena.Gen("DROP VIEW sales.orders");
  f.athena.AddTable("sales", Table("orders", {{"id", "bigint"}}), "SELECT 6::BIGINT AS id");
  Check(Contains(f.t.QueryError("SELECT * FROM ath.sales.nope"), "does not exist"), "another miss re-reads again");
  CheckEq(f.t.Scalar("SELECT id FROM ath.sales.orders"), "6", "the name reads as the table again");
  CheckEq(f.t.Scalar("SELECT count(*) FROM duckdb_views() WHERE database_name = 'ath' AND view_name = 'orders'"), "0",
          "and is no longer listed as a view");
}

FED_TEST(TableLifecycleAMultiPageReReadFollowsEveryPage) {
  LoadedSales f;
  for (int i = 0; i < 4; i++) {
    f.Appears("t" + std::to_string(i), "SELECT " + std::to_string(i) + "::BIGINT AS id");
  }
  f.athena.page_size = 2;
  CheckEq(f.t.Scalar("SELECT id FROM ath.sales.t3"), "3", "a miss re-reads a namespace the service pages");
  CheckEq(f.Loads(), "4", "following three pages of two tables for the five it now holds");
  CheckEq(f.t.Scalar("SELECT count(*) FROM duckdb_tables() WHERE database_name = 'ath' AND schema_name = 'sales'"), "5",
          "all of them are listed");
  CheckEq(f.t.Scalar("SELECT id FROM ath.sales.t0"), "0", "and read");
  CheckEq(f.Loads(), "4", "without another re-read");
}

FED_TEST(TableLifecycleACompoundS3TablesNamespaceReReadsThroughItsOwnCatalog) {
  FedTestDB t;
  MockAthena athena(t);
  AddS3TablesGoodsBucket(athena);
  AddOrders(athena);
  FastPolling(t);
  t.Query("SET catalog_error_max_schemas = 0");
  AttachAthena(t, "S3Tables '*'");
  const string schema =
      t.Scalar("SELECT schema_name FROM duckdb_schemas() WHERE database_name = 'ath' AND schema_name LIKE '%goods%'");
  Check(!schema.empty(), "the table bucket's namespace is a compound schema");
  CheckEq(t.Scalar("SELECT count(*) FROM ath.\"" + schema + "\".region_targets"), "3", "its table reads");
  const auto loads = athena.Count("ListTableMetadata");
  athena.AddTable("tour", Table("late", {{"id", "bigint"}}), "SELECT 4::BIGINT AS id", "s3tablescatalog/goods",
                  "s3tablescatalog/goods");
  CheckEq(t.Scalar("SELECT id FROM ath.\"" + schema + "\".late"), "4",
          "a table created after the listing in the compound namespace is found by its re-read");
  Check(athena.Count("ListTableMetadata") == loads + 1, "one listing of that namespace through its own catalog");
}

FED_TEST(TableLifecycleATableRefusedAfterTheListingReportsItsRefusal) {
  LoadedSales f;
  f.athena.AddTable("sales", Table("twice", {{"id", "bigint"}, {"ID", "bigint"}}), "SELECT 1::BIGINT AS id");
  const auto first = f.t.QueryError("SELECT * FROM ath.sales.twice");
  Check(Contains(first, "does not exist") || Contains(first, "more than once"),
        "the statement that re-reads reports the name missing or refused: " + first);
  CheckEq(f.Loads(), "2", "after one re-read, which registered the refusal");
  const auto second = f.t.QueryError("SELECT * FROM ath.sales.twice");
  Check(Contains(second, "more than once"), "the next statement reports why the table is refused: " + second);
  f.athena.DropTable("sales", "twice");
  Check(Contains(f.t.QueryError("SELECT * FROM ath.sales.nope"), "does not exist"), "a miss re-reads the namespace");
  const auto gone = f.t.QueryError("SELECT * FROM ath.sales.twice");
  Check(Contains(gone, "does not exist") && !Contains(gone, "more than once"),
        "once the refused table is gone at the service, its refusal goes with the re-read: " + gone);
}
