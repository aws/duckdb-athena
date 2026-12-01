// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <chrono>
#include <filesystem>
#include <fstream>

#include "mock_athena.hpp"
#include "source/profile.hpp"

using namespace fedtest;
using std::string;

namespace {

struct Route {
  bool managed;
  const char *label;
};

const Route ROUTES[] = {{false, "Athena DuckDB, customer bucket"}, {true, "Athena DuckDB, managed results"}};

struct Write {
  const char *type;
  const char *sql;
};

const Write WRITES[] = {
    {"INSERT", "INSERT INTO ath.sales.orders VALUES (9, 'z', 1.00, DATE '2026-01-04')"},
    {"INSERT", "INSERT INTO ath.sales.orders SELECT * FROM ath.sales.orders"},
    {"INSERT", "INSERT INTO ath.sales.orders SELECT id, name, 1.00, DATE '2026-01-04' FROM loc"},
    {"UPDATE", "UPDATE ath.sales.orders SET name = 'q' WHERE id = 1"},
    {"UPDATE", "UPDATE ath.sales.orders SET name = (SELECT max(name) FROM loc)"},
    {"DELETE", "DELETE FROM ath.sales.orders WHERE id = 1"},
    {"DELETE", "DELETE FROM ath.sales.orders"},
    {"DELETE", "TRUNCATE ath.sales.orders"},
    {"MERGE_INTO",
     "MERGE INTO ath.sales.orders USING ath.sales.orders AS src ON ath.sales.orders.id = src.id WHEN MATCHED THEN "
     "DELETE"},
    {"MERGE_INTO",
     "MERGE INTO ath.sales.orders USING loc AS src ON ath.sales.orders.id = src.id WHEN MATCHED THEN UPDATE SET name = "
     "src.name"},
    {"CREATE", "CREATE TABLE ath.sales.t2 (a INTEGER)"},
    {"CREATE", "CREATE TABLE ath.sales.t3 AS SELECT * FROM ath.sales.orders"},
    {"CREATE", "CREATE TABLE ath.sales.t4 AS SELECT * FROM loc"},
    {"CREATE", "CREATE SCHEMA ath.s2"},
    {"CREATE", "CREATE VIEW ath.sales.v AS SELECT 1 AS one"},
    {"DROP", "DROP TABLE ath.sales.orders"},
    {"DROP", "DROP SCHEMA ath.sales"},
    {"ALTER", "ALTER TABLE ath.sales.orders ADD COLUMN z INTEGER"},
};

const Write UNQUALIFIED_DDL[] = {
    {"CREATE", "CREATE TABLE t2 (a INTEGER)"},
    {"CREATE", "CREATE TABLE t3 AS SELECT * FROM orders"},
    {"CREATE", "CREATE TABLE t4 AS SELECT * FROM memory.main.loc"},
    {"CREATE", "CREATE VIEW v AS SELECT 1 AS one"},
    {"CREATE", "CREATE SEQUENCE seq"},
    {"CREATE", "CREATE TYPE mood AS ENUM ('ok')"},
    {"CREATE", "CREATE MACRO twice(x) AS x * 2"},
    {"CREATE", "CREATE SCHEMA s2"},
    {"DROP", "DROP TABLE orders"},
    {"ALTER", "ALTER TABLE orders ADD COLUMN z INTEGER"},
};

string CoreRefusal(const string &type) {
  return "Cannot execute statement of type \"" + type + "\" on database \"ath\" which is attached in read-only mode!";
}

struct TemporaryCopyInput {
  TemporaryCopyInput() {
    const auto stamp = std::chrono::steady_clock::now().time_since_epoch().count();
    path =
        std::filesystem::temp_directory_path() / ("fedtest-read-only-" + std::to_string(stamp) + "-copy's input.csv");
    std::ofstream file(path, std::ios::binary);
    if (!file) {
      throw duckdb::IOException("Cannot create temporary COPY input %s", path.string());
    }
  }

  ~TemporaryCopyInput() {
    std::error_code ignored;
    std::filesystem::remove(path, ignored);
  }

  TemporaryCopyInput(const TemporaryCopyInput &) = delete;
  TemporaryCopyInput &operator=(const TemporaryCopyInput &) = delete;

  std::filesystem::path path;
};

struct ReadOnlyFixture : AttachedWorkGroup {
  explicit ReadOnlyFixture(const Route &route, const string &options = "READ_ONLY")
      : AttachedWorkGroup(route.managed, {"CREATE TABLE loc (id INTEGER, name VARCHAR)"}, "athena://us-east-1",
                          options),
        label(route.label),
        binds_by_reading(route.managed) {}

  void Refused(const string &sql, const string &type) {
    const auto error = t.QueryError(sql);
    Check(Contains(error, CoreRefusal(type)), label + ": " + sql + " -> " + error);
  }

  void RefusedCopy(const string &table = "ath.sales.orders") {
    TemporaryCopyInput input;
    const auto path = duckdb::StringUtil::Replace(input.path.generic_string(), "'", "''");
    Refused("COPY " + table + " FROM '" + path + "' (FORMAT CSV, AUTO_DETECT false)", "INSERT");
  }

  void NoWriteReachedAthena(const string &what) {
    const auto submissions = athena.Submissions();
    for (const auto &submission : submissions) {
      Check(duckdb::StringUtil::StartsWith(submission.query, "SELECT"),
            label + ": only a read may be submitted while " + what + ": " + submission.query);
    }
    if (!binds_by_reading) {
      Check(submissions.empty() && athena.S3Gets().empty() && athena.StreamGets().empty(),
            label + ": no request left for " + what);
      return;
    }
    Check(submissions.size() <= 1, label + ": at most the one target scan is read while " + what + ", got " +
                                       std::to_string(submissions.size()));
  }

  string label;
  bool binds_by_reading;
};

}

FED_TEST(ReadOnlyEveryWriteKindCarriesTheCoreWordingOnEveryRoute) {
  for (const auto &route : ROUTES) {
    ReadOnlyFixture f(route);
    for (const auto &write : WRITES) {
      f.Refused(write.sql, write.type);
    }
    f.RefusedCopy();
    f.NoWriteReachedAthena("any refusal");
    CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", f.label + ": reads still answer");
  }
}

FED_TEST(ReadOnlyTwoPartNamesUnderADefaultDatabaseCarryTheCoreWording) {
  for (const auto &route : ROUTES) {
    ReadOnlyFixture f(route, "Database 'sales', READ_ONLY");
    for (const auto &write : WRITES) {
      f.Refused(duckdb::StringUtil::Replace(write.sql, "ath.sales.", "ath."), write.type);
    }
    f.RefusedCopy("ath.orders");
    f.NoWriteReachedAthena("any two-part refusal");
  }
}

FED_TEST(ReadOnlyUnqualifiedDdlCarriesTheCoreWordingOffOneOrTwoRemoteCatalogs) {
  for (const auto &route : ROUTES) {
    ReadOnlyFixture f(route);
    f.t.Query("ATTACH 'athena://us-east-1' AS ath2 (TYPE athena)");
    for (const char *search_path : {"ath.sales", "ath.sales,ath2.sales"}) {
      f.t.Query(string("SET search_path = '") + search_path + "'");
      for (const auto &ddl : UNQUALIFIED_DDL) {
        f.Refused(ddl.sql, ddl.type);
      }
    }
    f.NoWriteReachedAthena("any unqualified refusal");
  }
}

FED_TEST(ReadOnlyGateRunsPerStatementAcrossTheStatementLifecycle) {
  const string insert = "INSERT INTO ath.sales.orders VALUES (9, 'z', 1.00, DATE '2026-01-04')";
  for (const auto &route : ROUTES) {
    ReadOnlyFixture f(route);
    auto prepared = f.t.con.Prepare(insert);
    Check(prepared->HasError() && Contains(prepared->GetError(), CoreRefusal("INSERT")),
          f.label + ": PREPARE of a write is refused: " + (prepared->HasError() ? prepared->GetError() : "<none>"));
    f.Refused("PREPARE ro_insert AS " + insert, "INSERT");
    f.Refused("EXPLAIN " + insert, "INSERT");
    CheckEq(f.t.Scalar("SELECT count(*) FROM (DESCRIBE ath.sales.orders)"), "4",
            f.label + ": DESCRIBE of the table is a read and answers");
    for (int repeat = 0; repeat < 2; repeat++) {
      f.Refused(insert, "INSERT");
    }
    NoPushdown(f.t);
    for (const auto &write : WRITES) {
      f.Refused(write.sql, write.type);
    }
    f.RefusedCopy();
    Pushdown(f.t);
    f.Refused(insert, "INSERT");
    f.t.Query(string("SET athena_engine_version = '") + duckdb::ATHENA_ENGINE_VERSION_3 + "'");
    f.Refused(insert, "INSERT");
    f.t.Query("RESET athena_engine_version");
    f.NoWriteReachedAthena("the statement lifecycle");
  }
}

FED_TEST(ReadOnlyWordingIsTheEngineOwn) {
  ReadOnlyFixture f(ROUTES[1]);
  const auto stamp = std::chrono::steady_clock::now().time_since_epoch().count();
  const auto path = (std::filesystem::temp_directory_path() /
                     ("fedtest-read-only-" + std::to_string(stamp) + "-engine's reference.duckdb"))
                        .string();
  const auto sql_path = duckdb::StringUtil::Replace(path, "'", "''");
  f.t.Query("ATTACH '" + sql_path + "' AS plain");
  f.t.Query("CREATE TABLE plain.orders (id BIGINT, name VARCHAR, amount DECIMAL(10,2), day DATE)");
  f.t.Query("DETACH plain");
  f.t.Query("ATTACH '" + sql_path + "' AS plain (READ_ONLY)");
  for (const auto &write :
       {"INSERT INTO %s.orders VALUES (9, 'z', 1.00, DATE '2026-01-04')", "DELETE FROM %s.orders"}) {
    const auto own = f.t.QueryError(duckdb::StringUtil::Format(write, "plain"));
    const auto ours = f.t.QueryError(duckdb::StringUtil::Format(write, "ath.sales"));
    CheckEq(ours, duckdb::StringUtil::Replace(own, "\"plain\"", "\"ath\""),
            string("the catalog's refusal is the engine's own sentence for ") + write);
  }
  f.t.Query("DETACH plain");
  std::error_code ignored;
  std::filesystem::remove(path, ignored);
  std::filesystem::remove(path + ".wal", ignored);
}
