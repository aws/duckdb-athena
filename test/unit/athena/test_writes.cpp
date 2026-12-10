// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "duckdb/catalog/catalog.hpp"
#include "engine/catalog.hpp"
#include "mock_athena.hpp"
#include "settings/attach_options.hpp"
#include "source/profile.hpp"

using namespace fedtest;
using duckdb::ATHENA_ENGINE_DUCKDB;
using duckdb::FEDERATION_ATHENA_DEFAULT_CATALOG;
using duckdb::idx_t;
using std::string;

namespace {

const char *kRoutes[] = {"arrow", "duckdb_csv"};

struct WireCase {
  const char *label;
  const char *sql;
  const char *wire;
};

struct WriteFixture : WritableWorkGroup {
  explicit WriteFixture(const string &route_p, const string &options = "",
                        const std::function<void(MockAthena &)> &prepare = nullptr)
      : WritableWorkGroup(route_p, options, prepare) {
    Answers(4);
  }

  void Answers(int64_t count) { AnswerWriteCount(athena, count); }

  void DdlAfterWorkgroupSwitchedToEngineVersion3() {
    athena.workgroups["primary"].effective_engine = duckdb::ATHENA_ENGINE_VERSION_3;
    athena.effective_engine_override = ATHENA_ENGINE_DUCKDB;
    Ddl();
    t.Rows("CREATE TABLE ath.sales.later (id BIGINT)");
  }

  void Ddl() {
    ExpectUpdateCountStatement(athena, "", "", ".csv", DUCKDB_COUNT_HEADER_ONLY_RESULTS);
    athena.csv_body = "\"Count\"\n";
    athena.rewrite_stream = [this](const string &, const string &) {
      return athena.StoreIpc("SELECT 0::BIGINT AS Count WHERE false");
    };
  }

  string DdlRows() const { return ""; }

  void RefusedUnsent(const WireCase &c, const string &wording) {
    const auto before = Submitted();
    const auto error = t.QueryError(c.sql);
    Check(Contains(error, wording), What(string(c.label) + " is refused: " + error));
    Check(Submitted() == before, What(string(c.label) + " submits nothing"));
  }

  void RunsOnce(const WireCase &c, const string &rows) {
    const auto before = Submitted();
    CheckEq(Joined(t.Rows(c.sql)), rows, What(string(c.label) + " answers its Count row"));
    CheckEq(athena.LastQuery(), c.wire, What(string(c.label) + " reaches Athena as the rendered statement"));
    string sent;
    for (const auto &submission : athena.Submissions()) {
      sent += submission.query + "; ";
    }
    Check(Submitted() == before + 1, What(string(c.label) + " submits exactly one statement: " + sent));
  }
};

const char *kInsert = "INSERT INTO ath.sales.orders VALUES (4, 'dee', 1.00, DATE '2026-01-04')";
const char *kInsertWire = "INSERT INTO sales.orders (VALUES (4, 'dee', 1.00, CAST('2026-01-04' AS DATE)))";

const char *kDropRecent = "DROP TABLE ath.sales.recent";
const char *kDropRecentWire = "DROP TABLE sales.recent;";

const WireCase kDmlCases[] = {
    {"INSERT VALUES", kInsert, kInsertWire},
    {"UPDATE", "UPDATE ath.sales.orders SET name = 'x' WHERE id = 1",
     "UPDATE sales.orders SET \"name\" = 'x' WHERE (id = 1)"},
    {"DELETE", "DELETE FROM ath.sales.orders WHERE id = 2", "DELETE FROM sales.orders WHERE (id = 2)"},
    {"MERGE", "MERGE INTO ath.sales.orders AS o USING (SELECT 1 AS id) AS s ON o.id = s.id WHEN MATCHED THEN DELETE",
     "MERGE INTO sales.orders AS o USING (SELECT 1 AS id) AS s ON (o.id = s.id) WHEN MATCHED THEN DELETE"},
};
const WireCase kReadingWrites[] = {
    {"INSERT SELECT", "INSERT INTO ath.sales.orders SELECT id + 10, name, amount, day FROM ath.sales.orders",
     "INSERT INTO sales.orders SELECT (id + 10), \"name\", amount, \"day\" FROM sales.orders"},
    {"CTAS", "CREATE TABLE ath.sales.recent AS SELECT id, name FROM ath.sales.orders WHERE id > 1",
     "CREATE TABLE sales.recent AS SELECT id, \"name\" FROM sales.orders WHERE (id > 1)"},
};
const WireCase kDdlCases[] = {
    {"DROP TABLE", kDropRecent, kDropRecentWire},
    {"ALTER TABLE", "ALTER TABLE ath.sales.orders ADD COLUMN z INTEGER",
     "ALTER TABLE sales.orders ADD COLUMN z INTEGER;"},
    {"COMMENT ON", "COMMENT ON TABLE ath.sales.orders IS 'orders'", "COMMENT ON TABLE sales.orders IS 'orders';"},
    {"COMMENT ON COLUMN", "COMMENT ON COLUMN ath.sales.orders.name IS 'x'",
     "COMMENT ON COLUMN sales.orders.\"name\" IS 'x';"},
    {"DROP VIEW", "DROP VIEW ath.sales.recent_v", "DROP VIEW sales.recent_v;"},
    {"CREATE SCHEMA", "CREATE SCHEMA ath.fresh", "CREATE SCHEMA fresh;"},
    {"DROP SCHEMA", "DROP SCHEMA ath.fresh", "DROP SCHEMA fresh;"},
};
const WireCase kView = {"CREATE VIEW", "CREATE VIEW ath.sales.recent_v AS SELECT id FROM ath.sales.orders WHERE id > 1",
                        "CREATE VIEW sales.recent_v AS SELECT id FROM sales.orders WHERE (id > 1);"};

void CatalogQualifiedColumnNeedsAnAlias(WriteFixture &f) {
  f.RefusedUnsent(
      {"catalog-qualified UPDATE", "UPDATE ath.sales.orders SET name = 'y' WHERE ath.sales.orders.id = 1", ""},
      "UPDATE cannot run on catalog");
  f.RunsOnce({"aliased UPDATE", "UPDATE ath.sales.orders AS o SET name = 'y' WHERE o.id = 1",
              "UPDATE sales.orders AS o SET \"name\" = 'y' WHERE (o.id = 1)"},
             "4");
}

void StructFieldReferenceKeepsTheWriteLocal(WriteFixture &f) {
  f.t.QueryError("UPDATE ath.sales.orders SET name = 'x' WHERE ath.sales.orders.payload.a.b = 1");
  const auto declined = Joined(LogLines(f.t, "Athena query: pushdown declined on ath"));
  string shipped;
  for (const auto &s : f.athena.Submissions()) {
    shipped += Contains(s.query, "UPDATE") && Contains(s.query, "payload") ? s.query : string();
  }
  Check(shipped.empty() && Contains(declined, "pushdown declined on ath"),
        f.What("a column qualified down to the catalog and into a struct field keeps the write local: " + declined +
               " " + shipped + " " + f.athena.LastQuery()));
}

void CreateTableWithKeepsItsClause(WriteFixture &f) {
  f.Ddl();
  const auto before = f.Submitted();
  CheckEq(Joined(f.t.Rows("CREATE TABLE ath.sales.ice (id INTEGER, name VARCHAR) WITH (table_type = 'ICEBERG', "
                          "location = 's3://bucket/prefix/')")),
          f.DdlRows(), f.What("CREATE TABLE WITH answers the DDL shape"));
  const auto wire = f.athena.LastQuery();
  Check(Contains(wire, "CREATE TABLE sales.ice(id INTEGER, \"name\" VARCHAR) WITH (") &&
            Contains(wire, "'table_type'='ICEBERG'") && Contains(wire, "'location'='s3://bucket/prefix/'"),
        f.What("CREATE TABLE keeps its WITH clause on the wire: " + wire));
  Check(f.Submitted() == before + 1, f.What("CREATE TABLE submits once"));
}

}

FED_TEST(CatalogWritesShipEachKindAndAnswerTheCount) {
  for (const string route : kRoutes) {
    WriteFixture f(route);
    for (const auto &c : kDmlCases) {
      f.RunsOnce(c, "4");
    }
    CatalogQualifiedColumnNeedsAnAlias(f);
    for (const auto &c : kReadingWrites) {
      f.RunsOnce(c, "4");
    }
    StructFieldReferenceKeepsTheWriteLocal(f);
    f.RefusedUnsent(
        {"CREATE VIEW over a table function", "CREATE VIEW ath.sales.tf AS SELECT * FROM read_csv('ids.csv')", ""},
        "body is not pushed down: a table function");
    f.RefusedUnsent({"CREATE VIEW over SHOW", "CREATE VIEW ath.sales.sh AS SELECT * FROM (SHOW TABLES)", ""},
                    "body is not pushed down: a SHOW, DESCRIBE or SUMMARIZE");
    f.RefusedUnsent({"CREATE VIEW over range()", "CREATE VIEW ath.sales.gen AS SELECT * FROM range(3)", ""},
                    "body is not pushed down: a table function");
    f.Answers(0);
    f.RunsOnce({"DROP TABLE with an unused remote Count row", kDropRecent, kDropRecentWire}, "");
    CreateTableWithKeepsItsClause(f);
    for (const auto &c : kDdlCases) {
      f.RunsOnce(c, f.DdlRows());
    }
    f.RunsOnce(kView, f.DdlRows());
    CheckEq(LastExecutionCatalog(f.athena), FEDERATION_ATHENA_DEFAULT_CATALOG,
            f.What("every write carries the default catalog as its execution context"));
  }
}

FED_TEST(CatalogWritesRefuseImplicitMainTargetsBeforeSubmission) {
  for (const string route : kRoutes) {
    WriteFixture f(route, "Database 'sales'", [](MockAthena &athena) {
      auto table = Table("only_main", {{"id", "bigint"}});
      table.parameters_json = "{\"table_type\":\"ICEBERG\"}";
      athena.AddTable("main", table, "SELECT 7::BIGINT AS id");
    });
    f.t.Query("USE ath.sales");
    for (const auto *sql : {
             "DELETE FROM ath.only_main",
             "DELETE FROM only_main",
             "UPDATE ath.only_main SET id = 9",
             "UPDATE only_main SET id = 9",
             "INSERT INTO ath.only_main VALUES (9)",
             "INSERT INTO only_main VALUES (9)",
             "MERGE INTO ath.only_main AS dst USING ath.sales.orders AS src ON dst.id = src.id WHEN MATCHED THEN "
             "DELETE",
             "MERGE INTO only_main AS dst USING ath.sales.orders AS src ON dst.id = src.id WHEN MATCHED THEN DELETE",
         }) {
      f.RefusedUnsent({sql, sql, ""}, "Table with name only_main does not exist");
    }
    const auto before_prepare = f.Submitted();
    f.t.Query("PREPARE remove_main AS DELETE FROM ath.only_main WHERE id = $1");
    Check(f.Submitted() == before_prepare, f.What("preparing a parameterized write submits nothing"));
    for (const auto *sql : {"EXECUTE remove_main(7)", "EXECUTE remove_main(9)"}) {
      f.RefusedUnsent({sql, sql, ""}, "Table with name only_main does not exist");
    }
    f.Answers(1);
    f.RunsOnce({"explicit main target", "DELETE FROM ath.main.only_main WHERE id = 7",
                "DELETE FROM main.only_main WHERE (id = 7)"},
               "1");
  }
}

FED_TEST(CatalogWriteWhoseCountStreamBreaksNamesTheExecutionOnce) {
  WriteFixture f("arrow");
  const auto count_stream = f.athena.rewrite_stream;
  f.athena.rewrite_stream = [count_stream](const string &query, const string &bytes) {
    const auto whole = count_stream(query, bytes);
    return whole.substr(0, whole.size() - 100);
  };
  const auto error = f.t.QueryError("INSERT INTO ath.sales.orders VALUES (9, 'zed', 9.00, DATE '2026-01-09')");
  Check(Contains(error, "Athena result: the stream of execution ") &&
            Contains(error, " failed while its Count row was read: ") && Contains(error, "but only") &&
            FedPrefixCount(error) == 1,
        "a broken Count stream names the execution and the inner failure under one lead: " + error);
}

FED_TEST(CatalogDdlWithoutADatabaseOrOnMainIsRefused) {
  WriteFixture bare("arrow");
  for (const char *sql : {"CREATE TABLE ath.fresh (id INTEGER)", "ALTER TABLE ath.orders ADD COLUMN z INTEGER"}) {
    const auto error = bare.t.QueryError(sql);
    Check(Contains(error, "Name the database") && Contains(error, "ath.<database>."),
          string(sql) + " is refused rather than shipped unqualified: " + error);
  }
  for (const char *sql : {"DROP TABLE ath.main.orders", "CREATE VIEW ath.main.v AS SELECT 1"}) {
    const auto error = bare.t.QueryError(sql);
    Check(Contains(error, "in database main") && Contains(error, "a DDL statement names its database itself") &&
              Contains(error, "Name the database"),
          string(sql) + " names the database main and is told to name the database: " + error);
  }
  for (const char *sql : {"CREATE SCHEMA ath.main", "DROP SCHEMA ath.main", "CREATE SCHEMA ath.main.sub"}) {
    const auto error = bare.t.QueryError(sql);
    Check((Contains(error, "in database main") || Contains(error, "does not support nested schemas")) &&
              !Contains(error, "Name the database"),
          string(sql) + " names the database main and is refused for that: " + error);
  }
  Check(bare.athena.Submissions().empty(), "nothing reached Athena");
}

FED_TEST(CatalogDdlThroughTheDefaultSchemaIsQualified) {
  WriteFixture named("arrow", "Database 'sales'", [](MockAthena &athena) { athena.AddDatabase("marketing"); });
  named.RunsOnce({"INSERT through the ATTACH default",
                  "INSERT INTO ath.orders VALUES (4, 'dee', 1.00, DATE '2026-01-04')", kInsertWire},
                 "4");
  named.Ddl();
  named.RunsOnce({"CREATE TABLE through the ATTACH default", "CREATE TABLE ath.fresh (id INTEGER)",
                  "CREATE TABLE sales.fresh(id INTEGER);"},
                 named.DdlRows());
  named.RunsOnce({"DROP TABLE through the ATTACH default", "DROP TABLE ath.fresh", "DROP TABLE sales.fresh;"},
                 named.DdlRows());
  named.t.Query("USE ath.marketing");
  named.RunsOnce(
      {"CREATE TABLE through USE", "CREATE TABLE fresh (id INTEGER)", "CREATE TABLE marketing.fresh(id INTEGER);"},
      named.DdlRows());
  named.RunsOnce({"DROP TABLE through USE", "DROP TABLE fresh", "DROP TABLE marketing.fresh;"}, named.DdlRows());
  named.RunsOnce({"an explicit catalog under USE", "CREATE TABLE ath.fresh2 (id INTEGER)",
                  "CREATE TABLE marketing.fresh2(id INTEGER);"},
                 named.DdlRows());
  named.t.Query("USE ath");
  named.RunsOnce({"USE of the catalog alone falls back to the ATTACH default", "CREATE TABLE fresh3 (id INTEGER)",
                  "CREATE TABLE sales.fresh3(id INTEGER);"},
                 named.DdlRows());
  named.t.Query("SET search_path = 'memory.main,ath.marketing'");
  named.RunsOnce({"a search path naming this catalog behind another", "CREATE TABLE ath.fresh4 (id INTEGER)",
                  "CREATE TABLE marketing.fresh4(id INTEGER);"},
                 named.DdlRows());
  named.RunsOnce({"DROP TABLE through that search path", "DROP TABLE ath.fresh4", "DROP TABLE marketing.fresh4;"},
                 named.DdlRows());
}

FED_TEST(CatalogDdlFindsExistingObjectsAlongTheSearchPath) {
  for (const string route : kRoutes) {
    WriteFixture f(route, "", [](MockAthena &athena) {
      athena.AddDatabase("marketing");
      MockTable view;
      view.name = "recent_v";
      view.columns = {{"id", "bigint"}};
      view.table_type = "VIRTUAL_VIEW";
      athena.AddView("sales", view, "SELECT 1::BIGINT AS id");
    });
    f.Ddl();
    f.t.Query("SET search_path = 'ath.marketing,ath.sales'");
    const WireCase cases[] = {
        {"DROP TABLE", "DROP TABLE orders", "DROP TABLE sales.orders;"},
        {"DROP TABLE IF EXISTS", "DROP TABLE IF EXISTS orders", "DROP TABLE IF EXISTS sales.orders;"},
        {"catalog-qualified DROP TABLE", "DROP TABLE ath.orders", "DROP TABLE sales.orders;"},
        {"ALTER TABLE", "ALTER TABLE orders ADD COLUMN z INTEGER", "ALTER TABLE sales.orders ADD COLUMN z INTEGER;"},
        {"COMMENT ON TABLE", "COMMENT ON TABLE orders IS 'x'", "COMMENT ON TABLE sales.orders IS 'x';"},
        {"COMMENT ON COLUMN", "COMMENT ON COLUMN orders.id IS 'x'", "COMMENT ON COLUMN sales.orders.id IS 'x';"},
        {"DROP VIEW", "DROP VIEW recent_v", "DROP VIEW sales.recent_v;"},
        {"ALTER VIEW", "ALTER VIEW recent_v RENAME TO renamed_v", "ALTER VIEW sales.recent_v RENAME TO renamed_v;"},
        {"COMMENT ON VIEW", "COMMENT ON VIEW recent_v IS 'x'", "COMMENT ON VIEW sales.recent_v IS 'x';"},
        {"COMMENT ON VIEW COLUMN", "COMMENT ON COLUMN recent_v.id IS 'x'",
         "COMMENT ON COLUMN sales.recent_v.id IS 'x';"},
    };
    for (const auto &c : cases) {
      const auto before = f.Submitted();
      auto prepared = f.t.con.Prepare(c.sql);
      Check(!prepared->HasError(), f.What(string(c.label) + " prepares"));
      if (!duckdb::StringUtil::StartsWith(c.sql, "COMMENT")) {
        f.t.Query(string("EXPLAIN ") + c.sql);
      }
      Check(f.Submitted() == before, f.What("resolving a DDL target submits no statement"));
      f.RunsOnce(c, "");
    }
    f.RunsOnce({"missing optional table", "DROP TABLE IF EXISTS missing", "DROP TABLE IF EXISTS marketing.missing;"},
               "");
    f.RunsOnce(
        {"explicit schema", "DROP TABLE IF EXISTS ath.marketing.orders", "DROP TABLE IF EXISTS marketing.orders;"}, "");
    f.RunsOnce({"CREATE TABLE uses the default schema", "CREATE TABLE orders (id INTEGER)",
                "CREATE TABLE marketing.orders(id INTEGER);"},
               "");
  }
}

FED_TEST(CatalogDdlSearchPathKeepsTheFirstMatchAndTheNamedCatalog) {
  WriteFixture f("arrow", "", [](MockAthena &athena) {
    MockTable orders;
    orders.name = "orders";
    orders.columns = {{"id", "bigint"}};
    athena.AddTable("marketing", orders, "SELECT 1::BIGINT AS id");
  });
  f.Ddl();
  f.t.Query("SET search_path = 'ath.marketing,ath.sales'");
  f.RunsOnce({"first matching schema", "DROP TABLE orders", "DROP TABLE marketing.orders;"}, "");
  f.t.Query("CREATE TABLE memory.main.orders (id INTEGER)");
  f.t.Query("SET search_path = 'memory.main,ath.sales,ath.marketing'");
  f.RunsOnce({"explicit catalog ignores the local table", "DROP TABLE ath.orders", "DROP TABLE sales.orders;"}, "");
  CheckEq(f.t.Scalar("SELECT count(*) FROM duckdb_tables() WHERE database_name = 'memory' AND table_name = 'orders'"),
          "1", "the local table remains");
}

FED_TEST(CatalogDdlSearchPathSplitsTheResolvedCompoundSchema) {
  WriteFixture f("arrow", "S3Tables '*'", [](MockAthena &athena) {
    AddS3TablesGoodsBucket(athena);
    athena.AddDatabase("marketing");
  });
  f.Ddl();
  f.t.Query("SET search_path = 'ath.marketing,ath.\"s3tablescatalog/goods.tour\"'");
  f.RunsOnce({"resolved compound schema", "DROP TABLE region_targets",
              "DROP TABLE \"s3tablescatalog/goods\".tour.region_targets;"},
             "");
}

FED_TEST(CatalogDropOfTheAttachDatabaseStillRediscovers) {
  WriteFixture f("arrow", "Database 'sales'", [](MockAthena &athena) { athena.AddDatabase("marketing"); });
  f.athena.databases[FEDERATION_ATHENA_DEFAULT_CATALOG].erase("sales");
  f.t.Query("USE ath.sales");
  f.Ddl();
  CheckEq(Joined(f.t.Rows("DROP SCHEMA ath.sales")), f.DdlRows(), "DROP SCHEMA of the ATTACH Database answers");
  const auto used = f.t.QueryError("CREATE TABLE fresh (id INTEGER)");
  Check(Contains(used, "Name the database"),
        "a bare DDL under a USE of the dropped database is refused rather than shipped there: " + used);
  const auto queries = Joined(LogLines(f.t, "Athena query: execution"));
  Check(!Contains(queries, "could not be rediscovered"),
        "the rediscovery after it does not fail on the ATTACH's Database check: " + queries);
  CheckEq(Joined(f.t.Rows("SELECT schema_name FROM duckdb_schemas() WHERE database_name = 'ath' ORDER BY 1")),
          "main;marketing", "the dropped database is gone from the catalog without re-ATTACH");
  const auto bare = f.t.QueryError("CREATE TABLE ath.fresh (id INTEGER)");
  Check(Contains(bare, "Name the database"),
        "a bare DDL no longer falls back to the dropped database, it is refused: " + bare);
  f.t.Query("USE ath");
  CheckEq(f.t.Scalar("SELECT current_schema()"), "main", "USE of the catalog lands on main once its Database is gone");
}

FED_TEST(CatalogRetiredStatesAreHeldOnlyByTheTransactionsThatBoundThem) {
  WriteFixture f("arrow");
  f.t.Query("BEGIN");
  auto &catalog =
      duckdb::Catalog::GetCatalog(f.t.Context(), duckdb::Identifier("ath")).Cast<duckdb::FederationCatalog>();
  f.t.Query("COMMIT");
  duckdb::Connection other(f.t.db);
  other.Query("BEGIN");
  other.Query("DESCRIBE ath.sales.orders");
  f.Ddl();
  f.t.Rows("CREATE TABLE ath.sales.h1 (id INTEGER)");
  f.t.Rows("CREATE TABLE ath.sales.h2 (id INTEGER)");
  CheckEq(std::to_string(catalog.RetiredStateCount()), "1",
          "two DDLs behind an open transaction keep only the state that transaction bound against");
  other.Query("DESCRIBE ath.sales.orders");
  CheckEq(std::to_string(catalog.RetiredStateCount()), "1",
          "a later lookup in that transaction keeps the state it bound against too, so entries it holds stay valid");
  f.t.Rows("CREATE TABLE ath.sales.h3 (id INTEGER)");
  CheckEq(std::to_string(catalog.RetiredStateCount()), "2", "the next DDL retires the state it now holds as well");
  other.Query("COMMIT");
  CheckEq(std::to_string(catalog.RetiredStateCount()), "0", "and that state goes when the transaction ends");
}

FED_TEST(CatalogRetiredStatesFollowAScanningTransactionToo) {
  WriteFixture f("arrow");
  f.t.Query("BEGIN");
  auto &catalog =
      duckdb::Catalog::GetCatalog(f.t.Context(), duckdb::Identifier("ath")).Cast<duckdb::FederationCatalog>();
  f.t.Query("COMMIT");
  duckdb::Connection other(f.t.db);
  other.Query("BEGIN");
  other.Query("SELECT table_name FROM duckdb_tables() WHERE database_name = 'ath'");
  f.Ddl();
  f.t.Rows("CREATE TABLE ath.sales.s1 (id INTEGER)");
  f.t.Rows("CREATE TABLE ath.sales.s2 (id INTEGER)");
  CheckEq(std::to_string(catalog.RetiredStateCount()), "1",
          "a transaction that scanned the catalog holds the one state it scanned across two DDLs");
  other.Query("COMMIT");
  CheckEq(std::to_string(catalog.RetiredStateCount()), "0", "and releases it when it ends");
}

FED_TEST(CatalogDdlReleasesRetiredStatesOnceNoTransactionHoldsThem) {
  WriteFixture f("arrow");
  f.t.Query("BEGIN");
  auto &catalog =
      duckdb::Catalog::GetCatalog(f.t.Context(), duckdb::Identifier("ath")).Cast<duckdb::FederationCatalog>();
  f.t.Query("COMMIT");
  f.Ddl();
  for (int i = 0; i < 3; i++) {
    f.t.Rows("CREATE TABLE ath.sales.r" + std::to_string(i) + " (id INTEGER)");
  }
  CheckEq(std::to_string(catalog.RetiredStateCount()), "0",
          "a shipped DDL's retired state is released once its statement's transaction ends");
  duckdb::Connection other(f.t.db);
  other.Query("BEGIN");
  other.Query("DESCRIBE ath.sales.orders");
  f.t.Rows("CREATE TABLE ath.sales.r9 (id INTEGER)");
  CheckEq(std::to_string(catalog.RetiredStateCount()), "1",
          "a retired state stays while another transaction on the catalog is open");
  other.Query("COMMIT");
  CheckEq(std::to_string(catalog.RetiredStateCount()), "0", "and is released when that transaction ends");
}

FED_TEST(CatalogDdlReListsWhenItsExecutionIsStoppedAtTheTimeout) {
  WriteFixture f("arrow");
  f.t.Rows("SELECT count(*) FROM ath.sales.orders");
  CheckEq(ListingReads(f.athena), "1 listings, 1 schema loads", "the sales listing is loaded");
  f.t.Query("SET athena_timeout_seconds = 1");
  f.athena.never_finish = true;
  const auto error = f.t.QueryError("CREATE TABLE ath.sales.returns (id BIGINT)");
  Check(Contains(error, "has been stopped") && f.athena.Stopped().size() == 1,
        "the DDL written in DuckDB SQL is stopped at the timeout: " + error);
  f.athena.never_finish = false;
  f.athena.AddTable("sales", Table("returns", {{"id", "bigint"}}), "SELECT 9::BIGINT AS id");
  Check(Contains(Tables(f.t, "sales"), "returns"),
        "the next statement sees the table the stopped DDL may have created");
  CheckEq(ListingReads(f.athena), "2 listings, 2 schema loads", "since the listing was read again");
}

FED_TEST(CatalogDdlInOneConnectionReachesAnotherConnectionsReads) {
  for (const string route : {"arrow", "duckdb_csv"}) {
    WriteFixture f(route);
    const auto as_read = [&]() {
      ExpectUpdateCountStatement(f.athena, "DML", "SELECT", ".csv", "");
      f.athena.rewrite_stream = nullptr;
      f.athena.csv_body.clear();
    };
    as_read();
    duckdb::Connection other(f.t.db);
    const char *read = "SELECT * FROM ath.sales.orders ORDER BY id";
    const char *before = "1|ann|10.50|2026-01-01;2|bob|20.00|2026-01-02;3|cy|30.25|2026-01-03";
    const char *after = "1|ann|10.50|2026-01-01|NULL;2|bob|20.00|2026-01-02|NULL;3|cy|30.25|2026-01-03|NULL";
    CheckEq(RowsOf(other, read), before, f.What("connection B reads the table before the DDL"));
    f.athena.databases[FEDERATION_ATHENA_DEFAULT_CATALOG]["sales"][0].columns.push_back({"z", "int"});
    f.athena.Gen("ALTER TABLE sales.orders ADD COLUMN z INTEGER");
    f.Ddl();
    f.t.Rows("ALTER TABLE ath.sales.orders ADD COLUMN z INTEGER");
    as_read();
    const auto first = RowsOf(other, read);
    const auto again = RowsOf(other, read);
    CheckEq(first, after, f.What("connection B's first read after the DDL already carries the new column"));
    CheckEq(again, after, f.What("and so does the next one"));
  }
}

FED_TEST(CatalogDdlDoesNotReadTheWorkgroupAgain) {
  WriteFixture f("arrow");
  f.Ddl();
  WorkGroupOn(f.athena, ATHENA_ENGINE_DUCKDB, false);
  f.t.Rows("CREATE TABLE ath.sales.later (id BIGINT)");
  Check(f.athena.Count("GetWorkGroup") == 1 && LogLines(f.t, "Athena query: workgroup 'primary' now reports").empty(),
        "a DDL after the workgroup moved to a result bucket reads the workgroup once, at ATTACH, and logs no change");
  const auto error = f.t.QueryError("SELECT name FROM ath.sales.orders WHERE id = 2");
  Check(Contains(error, "stored results at ATTACH"),
        "a read keeps the result route chosen at ATTACH and names the re-ATTACH remedy: " + error);
}

FED_TEST(CatalogCreateSchemaSplitsOnARemoteCatalogWithoutDatabases) {
  WriteFixture f("arrow", "S3Tables '*'", [](MockAthena &athena) {
    AddS3TablesGoodsBucket(athena);
    athena.glue_catalogs["s3tablescatalog"] = {"goods", "empty"};
    athena.databases["s3tablescatalog/empty"];
  });
  f.Ddl();
  f.RunsOnce({"CREATE SCHEMA", "CREATE SCHEMA ath.\"s3tablescatalog/empty.ns1\"",
              "CREATE SCHEMA \"s3tablescatalog/empty\".ns1;"},
             f.DdlRows());
}

FED_TEST(CatalogPlainSchemaNamedLikeACompoundOneStaysWhole) {
  WriteFixture f("arrow", "S3Tables '*'", [](MockAthena &athena) {
    AddS3TablesGoodsBucket(athena);
    AddRegionTargets(athena, FEDERATION_ATHENA_DEFAULT_CATALOG, "", "s3tablescatalog/goods.other");
  });
  f.RunsOnce({"DELETE in a Glue database named like a compound schema",
              "DELETE FROM ath.\"s3tablescatalog/goods.other\".region_targets WHERE id = 1",
              "DELETE FROM \"s3tablescatalog/goods.other\".region_targets WHERE (id = 1)"},
             "4");
  f.Ddl();
  f.RunsOnce({"DROP TABLE in that database", "DROP TABLE ath.\"s3tablescatalog/goods.other\".region_targets",
              "DROP TABLE \"s3tablescatalog/goods.other\".region_targets;"},
             f.DdlRows());
}

namespace {

const char *kCompound = "\"s3tablescatalog/goods.tour\"";
const WireCase kCompoundDml[] = {
    {"INSERT", "INSERT INTO ath.\"s3tablescatalog/goods.tour\".region_targets VALUES (4, 'west')",
     "INSERT INTO \"s3tablescatalog/goods\".tour.region_targets (VALUES (4, 'west'))"},
    {"UPDATE", "UPDATE ath.\"s3tablescatalog/goods.tour\".region_targets SET label = 'w' WHERE id = 1",
     "UPDATE \"s3tablescatalog/goods\".tour.region_targets SET \"label\" = 'w' WHERE (id = 1)"},
    {"DELETE", "DELETE FROM ath.\"s3tablescatalog/goods.tour\".region_targets WHERE id = 1",
     "DELETE FROM \"s3tablescatalog/goods\".tour.region_targets WHERE (id = 1)"},
    {"MERGE",
     "MERGE INTO ath.\"s3tablescatalog/goods.tour\".region_targets AS r USING "
     "ath.\"s3tablescatalog/goods.tour\".region_targets AS s ON r.id = s.id WHEN MATCHED THEN UPDATE SET label = "
     "s.label",
     "MERGE INTO \"s3tablescatalog/goods\".tour.region_targets AS r USING "
     "\"s3tablescatalog/goods\".tour.region_targets AS s ON (r.id = s.id) WHEN MATCHED THEN UPDATE SET \"label\" = "
     "s.\"label\""},
    {"plain INSERT beside it", kInsert, kInsertWire},
};
const WireCase kCompoundQualified = {"UPDATE with a column qualified by the compound schema",
                                     "UPDATE ath.\"s3tablescatalog/goods.tour\".region_targets SET label = 'w' WHERE "
                                     "\"s3tablescatalog/goods.tour\".region_targets.id = 1",
                                     ""};
const WireCase kCompoundAliased = {
    "UPDATE with the table aliased and the column qualified by the alias",
    "UPDATE ath.\"s3tablescatalog/goods.tour\".region_targets AS r SET label = 'w' WHERE r.id = 1",
    "UPDATE \"s3tablescatalog/goods\".tour.region_targets AS r SET \"label\" = 'w' WHERE (r.id = 1)"};
const WireCase kCompoundCtas = {"CTAS",
                                "CREATE TABLE ath.\"s3tablescatalog/goods.tour\".copied AS SELECT * FROM "
                                "ath.\"s3tablescatalog/goods.tour\".region_targets",
                                "CREATE TABLE \"s3tablescatalog/goods\".tour.copied AS SELECT * FROM "
                                "\"s3tablescatalog/goods\".tour.region_targets"};
const WireCase kCompoundDdl[] = {
    {"CREATE TABLE", "CREATE TABLE ath.\"s3tablescatalog/goods.tour\".fresh (id INTEGER)",
     "CREATE TABLE \"s3tablescatalog/goods\".tour.fresh(id INTEGER);"},
    {"ALTER TABLE", "ALTER TABLE ath.\"s3tablescatalog/goods.tour\".region_targets ADD COLUMN z INTEGER",
     "ALTER TABLE \"s3tablescatalog/goods\".tour.region_targets ADD COLUMN z INTEGER;"},
    {"DROP TABLE", "DROP TABLE ath.\"s3tablescatalog/goods.tour\".fresh",
     "DROP TABLE \"s3tablescatalog/goods\".tour.fresh;"},
    {"CREATE SCHEMA", "CREATE SCHEMA ath.\"s3tablescatalog/goods.newns\"",
     "CREATE SCHEMA \"s3tablescatalog/goods\".newns;"},
    {"CREATE TABLE in a namespace the catalog has not listed",
     "CREATE TABLE ath.\"s3tablescatalog/goods.newns\".fresh (id INTEGER)",
     "CREATE TABLE \"s3tablescatalog/goods\".newns.fresh(id INTEGER);"},
    {"DROP SCHEMA", "DROP SCHEMA ath.\"s3tablescatalog/goods.tour\"", "DROP SCHEMA \"s3tablescatalog/goods\".tour;"},
};
const WireCase kCompoundInferredView = {
    "CREATE VIEW over a table in a namespace the catalog has not listed",
    "CREATE VIEW ath.\"s3tablescatalog/goods.newns\".v AS SELECT f.id FROM "
    "ath.\"s3tablescatalog/goods.newns\".fresh AS f",
    "CREATE VIEW \"s3tablescatalog/goods\".newns.v AS SELECT f.id FROM \"s3tablescatalog/goods\".newns.fresh AS f;"};
const WireCase kCompoundAliasedLikeASchemaView = {
    "CREATE VIEW whose derived table is aliased like an undiscovered compound schema",
    "CREATE VIEW ath.sales.v AS SELECT \"s3tablescatalog/goods.newns\".payload.x AS value FROM (SELECT struct_pack(x "
    ":= 7) AS payload) AS \"s3tablescatalog/goods.newns\" CROSS JOIN (SELECT 99 AS x) AS payload",
    ""};
const WireCase kCompoundBareView = {
    "CREATE VIEW over a bare name its compound database holds",
    "CREATE VIEW ath.\"s3tablescatalog/goods.tour\".g1 AS SELECT * FROM region_targets",
    "CREATE VIEW \"s3tablescatalog/goods\".tour.g1 AS SELECT * FROM \"s3tablescatalog/goods\".tour.region_targets;"};
const WireCase kCompoundQualifiedView = {
    "CREATE VIEW naming a column through the compound schema",
    "CREATE VIEW ath.\"s3tablescatalog/goods.newns\".v AS SELECT \"s3tablescatalog/goods.newns\".fresh.id FROM "
    "ath.\"s3tablescatalog/goods.newns\".fresh",
    ""};

void CompoundQualifiedColumnNeedsAnAlias(WriteFixture &f) {
  f.RefusedUnsent(kCompoundQualified, "Give the table an alias");
  const WireCase catalog_qualified = {
      "UPDATE with a column qualified down to the catalog and the compound schema",
      "UPDATE ath.\"s3tablescatalog/goods.tour\".region_targets SET label = 'w' WHERE "
      "ath.\"s3tablescatalog/goods.tour\".region_targets.id = 1",
      "UPDATE \"s3tablescatalog/goods\".tour.region_targets SET \"label\" = 'w' WHERE (region_targets.id = 1)"};
  f.RefusedUnsent(catalog_qualified, "UPDATE cannot run on catalog");
  f.RunsOnce(kCompoundAliased, "4");
}

}

FED_TEST(CatalogWritesSplitCompoundSchemaNamesOnTheWire) {
  for (const string route : kRoutes) {
    WriteFixture f(route, "S3Tables '*'", AddS3TablesGoodsBucket);
    for (const auto &c : kCompoundDml) {
      f.RunsOnce(c, "4");
      Check(!Contains(f.athena.LastQuery(), kCompound), f.What("the compound schema name is gone from the wire"));
    }
    CompoundQualifiedColumnNeedsAnAlias(f);
    f.RunsOnce(kCompoundCtas, "4");
    f.Ddl();
    for (const auto &c : kCompoundDdl) {
      f.RunsOnce(c, f.DdlRows());
      Check(!Contains(f.athena.LastQuery(), kCompound), f.What("the compound schema name is gone from the DDL"));
    }
    f.RunsOnce(kCompoundInferredView, f.DdlRows());
    f.RefusedUnsent(kCompoundQualifiedView, "Give the table an alias");
    f.RefusedUnsent(kCompoundAliasedLikeASchemaView, "Give the table an alias");
    CheckEq(LastExecutionCatalog(f.athena), FEDERATION_ATHENA_DEFAULT_CATALOG,
            f.What("a three-part write still carries the default catalog as its execution context"));
    f.RunsOnce(kCompoundBareView, f.DdlRows());
  }
}

FED_TEST(CatalogRenameTargetIsSentBare) {
  for (const string route : kRoutes) {
    WriteFixture f(route);
    f.Ddl();
    f.RunsOnce({"ALTER TABLE RENAME", "ALTER TABLE ath.sales.orders RENAME TO orders_old",
                "ALTER TABLE sales.orders RENAME TO orders_old;"},
               f.DdlRows());
    f.RunsOnce({"ALTER VIEW RENAME", "ALTER VIEW ath.sales.recent_v RENAME TO recent_v2",
                "ALTER VIEW sales.recent_v RENAME TO recent_v2;"},
               f.DdlRows());
    f.RunsOnce({"ALTER TABLE IF EXISTS RENAME", "ALTER TABLE IF EXISTS ath.sales.orders RENAME TO orders_old",
                "ALTER TABLE IF EXISTS sales.orders RENAME TO orders_old;"},
               f.DdlRows());
    CheckEq(LastExecutionCatalog(f.athena), FEDERATION_ATHENA_DEFAULT_CATALOG,
            f.What("a rename carries the default catalog as its execution context"));
  }
  for (const string route : kRoutes) {
    WriteFixture named(route, "Database 'sales'");
    named.Ddl();
    named.RunsOnce({"ALTER TABLE RENAME of a bare table through the ATTACH default database",
                    "ALTER TABLE ath.orders RENAME TO orders_old", "ALTER TABLE sales.orders RENAME TO orders_old;"},
                   named.DdlRows());
  }
  for (const string route : kRoutes) {
    WriteFixture f(route, "S3Tables '*'", AddS3TablesGoodsBucket);
    f.Ddl();
    f.RunsOnce({"ALTER TABLE RENAME on a compound schema",
                "ALTER TABLE ath.\"s3tablescatalog/goods.tour\".region_targets RENAME TO renamed",
                "ALTER TABLE \"s3tablescatalog/goods\".tour.region_targets RENAME TO renamed;"},
               f.DdlRows());
    CheckEq(LastExecutionCatalog(f.athena), FEDERATION_ATHENA_DEFAULT_CATALOG,
            f.What("a three-part rename carries the default catalog as its execution context"));
  }
}

FED_TEST(CatalogDdlKeepsDuckDbIdentifierQuoting) {
  const WireCase ddl[] = {
      {"DROP TABLE in default", "DROP TABLE ath.default.old", "DROP TABLE \"default\".\"old\";"},
      {"RENAME in default", "ALTER TABLE ath.default.old RENAME TO \"select\"",
       "ALTER TABLE \"default\".\"old\" RENAME TO \"select\";"},
      {"CREATE with a quoted column", "CREATE TABLE ath.default.fresh (\"select\" INTEGER)",
       "CREATE TABLE \"default\".fresh(\"select\" INTEGER);"},
      {"CREATE SCHEMA", "CREATE SCHEMA ath.\"order\"", "CREATE SCHEMA \"order\";"},
      {"DROP SCHEMA", "DROP SCHEMA ath.\"order\"", "DROP SCHEMA \"order\";"},
      {"CREATE VIEW", "CREATE VIEW ath.default.v AS SELECT 1 AS \"select\"",
       "CREATE VIEW \"default\".v AS SELECT 1 AS \"select\";"},
      {"DROP VIEW", "DROP VIEW ath.default.v", "DROP VIEW \"default\".v;"},
  };
  for (const string route : kRoutes) {
    WriteFixture f(route, "", [](MockAthena &athena) { athena.AddDatabase("default"); });
    f.Ddl();
    for (const auto &entry : ddl) {
      f.RunsOnce(entry, "");
    }
    f.Answers(4);
    f.RunsOnce({"CTAS", "CREATE TABLE ath.default.fresh AS SELECT 1 AS \"select\"",
                "CREATE TABLE \"default\".fresh AS SELECT 1 AS \"select\""},
               "4");
  }
}

FED_TEST(CatalogRenameToADottedNameIsRefusedUnsent) {
  for (const string route : kRoutes) {
    WriteFixture f(route);
    f.Ddl();
    f.RefusedUnsent({"RENAME TO a dotted name", "ALTER TABLE ath.sales.orders RENAME TO \"marketing.orders\"", ""},
                    "has a dot in it");
    f.RefusedUnsent({"RENAME VIEW TO a dotted name", "ALTER VIEW ath.sales.recent_v RENAME TO \"marketing.v\"", ""},
                    "has a dot in it");
  }
}

FED_TEST(CatalogDdlRefreshesItsOwnDatabase) {
  for (const string route : kRoutes) {
    WriteFixture f(route);
    const string listing = "SELECT table_name FROM duckdb_tables() WHERE database_name = 'ath' ORDER BY 1";
    CheckEq(Joined(f.t.Rows(listing)), "orders", f.What("the schema is loaded before the DDL"));
    MockTable created;
    created.name = "recent";
    created.columns = {{"id", "bigint"}};
    f.athena.databases[FEDERATION_ATHENA_DEFAULT_CATALOG]["sales"].push_back(created);
    const auto list_databases_calls = f.athena.Count("ListDatabases");
    const auto loads = f.athena.Count("ListTableMetadata");
    f.Ddl();
    CheckEq(Joined(f.t.Rows("CREATE TABLE ath.sales.recent (id BIGINT)")), f.DdlRows(), f.What("CREATE TABLE answers"));
    Check(f.athena.Count("ListDatabases") == list_databases_calls,
          f.What("a shipped table DDL does not read the listing again"));
    CheckEq(Joined(f.t.Rows(listing)), "orders;recent", f.What("the created table is visible without re-ATTACH"));
    Check(f.athena.Count("ListTableMetadata") == loads + 1, f.What("the schema reloaded once"));
    f.Answers(4);
    CheckEq(Joined(f.t.Rows("DELETE FROM ath.sales.recent WHERE id = 1")), "4", f.What("a DML on the new table"));
    Check(f.athena.Count("ListTableMetadata") == loads + 1, f.What("a DML does not reload the schema"));
    f.athena.override_op["ListDatabases"] =
        FakeResponse::Error(400, "AccessDeniedException", "not authorized to perform: athena:ListDatabases");
    f.Ddl();
    CheckEq(Joined(f.t.Rows("CREATE SCHEMA ath.fresh")), f.DdlRows(),
            f.What("a schema DDL whose listing re-read fails still answers, because the statement ran"));
    const auto lines = f.t.Rows(
        "SELECT message FROM duckdb_logs WHERE type = 'athena' AND message LIKE '%could not be rediscovered%'");
    Check(lines.size() == 1 && !Contains(lines[0], "AccessDeniedException") &&
              Contains(lines[0], "Invalid Input error") && Contains(lines[0], "\"ath\""),
          f.What("one log line names the catalog and error category without service text: " +
                 (lines.empty() ? string("<none>") : lines[0])));
    f.athena.override_op.erase("ListDatabases");
    f.DdlAfterWorkgroupSwitchedToEngineVersion3();
    f.Answers(4);
    CheckEq(Joined(f.t.Rows("INSERT INTO ath.sales.orders SELECT * FROM ath.sales.orders")), "4",
            f.What("a DDL keeps the engine the catalog attached with"));
    Check(f.athena.Count("GetWorkGroup") == 1, f.What("and does not read the workgroup again"));
  }
}

FED_TEST(CatalogWriteInsideAnExplicitTransactionIsRefused) {
  for (const string route : kRoutes) {
    WriteFixture f(route);
    f.t.Query("BEGIN");
    auto error = f.t.QueryError(kInsert);
    Check(Contains(error, "explicit transaction") && Contains(error, "ROLLBACK"),
          f.What("an INSERT inside BEGIN is refused before submission: " + error));
    f.t.Query("ROLLBACK");
    f.t.Query("BEGIN");
    error = f.t.QueryError("CREATE TABLE ath.sales.fresh (id INTEGER)");
    Check(Contains(error, "explicit transaction"), f.What("DDL inside BEGIN is refused too: " + error));
    f.t.Query("ROLLBACK");
    Check(f.athena.Submissions().empty(), f.What("nothing reached Athena"));
    Check(LogLines(f.t, "Athena write: statement rendered for ").empty() &&
              LogLines(f.t, "Athena write: DDL rendered for ").empty(),
          f.What("the log records no statement as rendered for the endpoint when the refusal fired first"));
    CheckEq(Joined(f.t.Rows(kInsert)), "4", f.What("the same INSERT runs under autocommit"));
  }
}

FED_TEST(CatalogWritesOnAReadOnlyAttachStayRefused) {
  for (const string route : kRoutes) {
    WriteFixture f(route, "READ_ONLY");
    for (const char *sql :
         {kInsert, "UPDATE ath.sales.orders SET name = 'x'", "DELETE FROM ath.sales.orders",
          "MERGE INTO ath.sales.orders AS o USING (SELECT 1 AS id) AS s ON o.id = s.id WHEN MATCHED THEN DELETE",
          "CREATE TABLE ath.sales.fresh (id INTEGER)", "DROP TABLE ath.sales.orders",
          "CREATE TABLE ath.sales.copy AS SELECT * FROM ath.sales.orders"}) {
      const auto error = f.t.QueryError(sql);
      Check(Contains(error, "read-only mode"), f.What(string(sql) + " is refused in core's wording: " + error));
    }
    Check(f.athena.Submissions().empty(), f.What("nothing reached Athena"));
  }
}

FED_TEST(CatalogWriteOnATableTheCatalogDoesNotHoldIsRefused) {
  WriteFixture f("arrow");
  for (const char *sql : {"INSERT INTO ath.sales.missing VALUES (1)", "UPDATE ath.sales.missing SET id = 1",
                          "DELETE FROM ath.sales.missing", "INSERT INTO ath.nodb.orders VALUES (1)"}) {
    const auto error = f.t.QueryError(sql);
    Check(Contains(error, "does not exist") || Contains(error, "has no namespace"),
          string(sql) + " fails at the binder: " + error);
  }
  Check(f.athena.Submissions().empty(), "nothing reached Athena");
  f.athena.force_state = "FAILED";
  f.athena.force_reason = "Table sales.missing not found";
  const auto error = f.t.QueryError("DROP TABLE ath.sales.missing");
  Check(Contains(error, "Table sales.missing not found"), "a DROP Athena refuses fails with Athena's words: " + error);
  Check(f.Submitted() == 1, "the DROP was submitted once");
}

FED_TEST(CatalogWriteReadingALocalTableStaysRefused) {
  WriteFixture f("arrow");
  f.t.Query("CREATE TABLE loc (id BIGINT, name VARCHAR, amount DECIMAL(10,2), day DATE)");
  auto error = f.t.QueryError("INSERT INTO ath.sales.orders SELECT * FROM loc");
  Check(Contains(error, "INSERT cannot run on catalog \"ath\""), "a mixed INSERT stays refused: " + error);
  error = f.t.QueryError("CREATE TABLE ath.sales.copy AS SELECT * FROM loc");
  Check(Contains(error, "CREATE TABLE AS cannot run"), "a mixed CTAS stays refused: " + error);
  Check(f.athena.Submissions().empty(), "nothing reached Athena");
}

FED_TEST(CatalogWriteReadingAPassthroughQueryUsesTheTargetSentence) {
  WriteFixture f("arrow");
  const auto error =
      f.t.QueryError("INSERT INTO ath.sales.orders (id) SELECT * FROM athena_query('ath', 'SELECT 9 AS id')");
  Check(Contains(error, "INSERT cannot run on catalog \"ath\"") &&
            Contains(error, "The table it writes is ath.sales.orders") && !Contains(error, "This statement reads"),
        "a passthrough source scans through the catalog's own function, so the target sentence is used: " + error);
}

FED_TEST(CatalogWriteTargetsByNameForm) {
  struct Form {
    const char *label;
    const char *target;
    bool under_use;
    bool refused;
  };
  const Form forms[] = {
      {"three-part", "ath.sales.orders", false, false},
      {"two-part", "ath.orders", false, false},
      {"bare under USE", "orders", true, false},
      {"main-qualified", "ath.main.orders", false, true},
      {"main-qualified without the catalog under USE", "main.orders", true, true},
  };
  const WireCase statements[] = {
      {"INSERT", "INSERT INTO {T} VALUES (4, 'dee', 1.00, DATE '2026-01-04')", kInsertWire},
      {"UPDATE", "UPDATE {T} SET amount = 2.00 WHERE id = 1", "UPDATE sales.orders SET amount = 2.00 WHERE (id = 1)"},
      {"DELETE", "DELETE FROM {T} WHERE id = 2", "DELETE FROM sales.orders WHERE (id = 2)"},
      {"MERGE", "MERGE INTO {T} AS o USING (SELECT 1 AS id) AS s ON o.id = s.id WHEN MATCHED THEN DELETE",
       "MERGE INTO sales.orders AS o USING (SELECT 1 AS id) AS s ON (o.id = s.id) WHEN MATCHED THEN DELETE"},
  };
  for (const string route : kRoutes) {
    WriteFixture named(route, "Database 'sales'", [](MockAthena &athena) {
      athena.AddTable("sales", Table("regions", {{"id", "bigint"}, {"name", "string"}}),
                      "SELECT * FROM (VALUES (1::BIGINT, 'west')) v(id, name)");
      MockTable view;
      view.name = "recent_v";
      view.columns = {{"id", "bigint"}};
      view.table_type = "VIRTUAL_VIEW";
      athena.AddView("sales", view, "SELECT 1::BIGINT AS id");
    });
    for (const auto &form : forms) {
      if (form.under_use) {
        named.t.Query("USE ath.sales");
      }
      for (const auto &statement : statements) {
        const auto sql = duckdb::StringUtil::Replace(statement.sql, "{T}", form.target);
        const auto label = string(form.label) + " " + statement.label;
        if (form.refused) {
          const auto before = named.Submitted();
          const auto error = named.t.QueryError(sql);
          Check(Contains(error, "names DuckDB's default schema") && Contains(error, "Name the table with its database"),
                named.What(label + " is refused rather than written into the default database: " + error));
          Check(named.Submitted() == before, named.What(label + " submits nothing"));
          continue;
        }
        named.RunsOnce({label.c_str(), sql.c_str(), statement.wire}, "4");
      }
      if (form.under_use) {
        named.t.Query("USE memory");
      }
    }
    named.t.Query("USE ath.sales");
    named.RunsOnce({"a write body reading a main-qualified table",
                    "INSERT INTO ath.sales.regions SELECT sales.orders.id, sales.orders.name FROM main.orders",
                    "INSERT INTO sales.regions SELECT sales.orders.id, sales.orders.\"name\" FROM sales.orders"},
                   "4");
    named.t.Query("USE memory");
    const auto before_view = named.Submitted();
    const auto view_error = named.t.QueryError("INSERT INTO ath.main.recent_v VALUES (1)");
    Check(Contains(view_error, "a view takes no writes") && !Contains(view_error, "default schema main") &&
              named.Submitted() == before_view,
          named.What("a main-qualified write into a view gets the view refusal and submits nothing: " + view_error));
    const auto before = named.Submitted();
    CheckEq(
        Joined(named.t.Rows("WITH orders AS (SELECT 9::BIGINT AS id) INSERT INTO ath.orders SELECT id, 'dee', 1.00, "
                            "DATE '2026-01-04' FROM orders")),
        "4", named.What("a CTE named like a two-part INSERT target still ships, since a target is never a CTE"));
    Check(named.Submitted() == before + 1 && Contains(named.athena.LastQuery(), "INSERT INTO sales.orders") &&
              Contains(named.athena.LastQuery(), "FROM orders"),
          named.What("and the target is named with its database while the CTE keeps its name: " +
                     named.athena.LastQuery()));
    const auto error = named.t.QueryError(
        "WITH orders AS (SELECT 9::BIGINT AS id) UPDATE ath.orders SET amount = 1.00 "
        "WHERE id IN (SELECT id FROM orders)");
    Check(Contains(error, "UPDATE cannot run on catalog \"ath\"") && named.Submitted() == before + 1 &&
              Contains(error, "ath.orders names a table") && Contains(error, "also defines a CTE named orders") &&
              Contains(error, "Name the database, as ath.<database>.orders or rename the CTE"),
          named.What("a CTE named like a two-part UPDATE target is refused with the reason in the error: " + error));
  }
}

FED_TEST(CatalogWritesOnACustomerBucketAnswerCountZero) {
  WriteFixture f("duckdb_csv");
  f.athena.override_op["GetQueryResults"] = FakeResponse::Json(
      "{\"__type\":\"InvalidRequestException\",\"AthenaErrorCode\":\"RESULT_NOT_FOUND\",\"ErrorCode\":"
      "\"RESULT_NOT_FOUND\",\"Message\":\"Could not find results\"}",
      400);
  f.athena.s3_status = 404;
  const auto gets = f.athena.S3Gets().size();
  CheckEq(Joined(f.t.Rows(kInsert)), "0",
          "a DML Athena DuckDB ran but left no result for answers Count 0 through the catalog instead of failing after "
          "the write");
  Check(f.Submitted() == 1 && f.athena.S3Gets().size() == gets,
        "the write was submitted once, not retried, and no result object was read");
  Check(Contains(Joined(LogLines(f.t, "Athena query: execution")), "the write answers Count 0"),
        "and the log says the service reported no result");
  f.Ddl();
  CheckEq(Joined(f.t.Rows("CREATE TABLE ath.sales.recent (id INTEGER)")), "", "a DDL on that route has no result rows");
  Check(f.Submitted() == 2, "and ran once");
  f.athena.statement_type = "DML";
  CheckEq(Joined(f.t.Rows(kInsert)), "0", "the answer does not depend on the service leaving the statement type empty");
  f.athena.statement_type.clear();
  f.athena.override_op["GetQueryResults"] = FakeResponse::Error(500, "InternalServerException", "boom");
  const auto error = f.t.QueryError(kInsert);
  Check(Contains(error, "reports no statement type") && Contains(error, "GetObject answered HTTP 404"),
        "any other GetQueryResults failure with a missing object still reports that the write ran: " + error);
}

FED_TEST(CatalogWriteStatementLifecycle) {
  for (const string route : kRoutes) {
    WriteFixture f(route);
    auto prepared = f.t.con.Prepare(kInsert);
    Check(!prepared->HasError(), f.What("PREPARE binds the INSERT"));
    Check(f.Submitted() == 0, f.What("PREPARE submits nothing"));
    f.t.Query(string("EXPLAIN ") + kInsert);
    Check(f.Submitted() == 0, f.What("EXPLAIN submits nothing"));
    for (idx_t run = 1; run <= 2 && !prepared->HasError(); run++) {
      auto result = prepared->Execute();
      Check(!result->HasError(), f.What("EXECUTE succeeds"));
      auto chunk = result->HasError() ? nullptr : result->Fetch();
      Check(chunk && chunk->size() == 1 && chunk->GetValue(0, 0).ToString() == "4",
            f.What("EXECUTE answers the count"));
      Check(f.Submitted() == run, f.What("each EXECUTE submits the write once"));
    }
    CheckEq(Joined(f.t.Rows(kInsert)), "4", f.What("the same INSERT run again"));
    CheckEq(Joined(f.t.Rows(kInsert)), "4", f.What("and once more"));
    Check(f.Submitted() == 4, f.What("a repeated INSERT runs every time"));
    f.t.Query("SET athena_poll_ms = 2");
    CheckEq(Joined(f.t.Rows("DELETE FROM ath.sales.orders WHERE id = 1")), "4", f.What("a write after SET"));
    Check(f.Submitted() == 5, f.What("SET between two writes changes nothing about them"));
    f.t.Query("BEGIN");
    auto inside = prepared->Execute();
    Check(inside->HasError() && Contains(inside->GetError(), "explicit transaction") && f.Submitted() == 5,
          f.What("a statement prepared under autocommit is refused when executed inside BEGIN"));
    f.t.Query("ROLLBACK");
    f.t.Query(string("SET athena_engine_version = '") + duckdb::ATHENA_ENGINE_VERSION_3 + "'");
    const auto error = f.t.QueryError(kInsert);
    Check(Contains(error, "the catalog attached on") && f.Submitted() == 5,
          f.What("a write rendered for Athena DuckDB is not submitted to engine version 3: " + error));
    f.t.Query("RESET athena_engine_version");
  }
}

FED_TEST(CatalogWriteUnderExplainAnalyzeRunsOnce) {
  for (const string route : kRoutes) {
    WriteFixture f(route);
    Check(Contains(Joined(f.t.Rows(string("EXPLAIN ANALYZE ") + kInsert)), "analyzed_plan"),
          f.What("EXPLAIN ANALYZE answers the executed plan"));
    Check(f.Submitted() == 1 && f.athena.LastQuery() == kInsertWire,
          f.What("and submitted the write once, as DuckDB runs a local write under EXPLAIN ANALYZE"));
  }
}

FED_TEST(CatalogWriteInsideACteIsRefusedBeforeSubmission) {
  for (const string route : kRoutes) {
    WriteFixture f(route);
    const string cte = string("WITH w AS (") + kInsert + ") SELECT * FROM w";
    const string in_lhs = string("SELECT * FROM ath.sales.orders WHERE (WITH w AS (") + kInsert +
                          ") SELECT count(*) FROM w) IN (SELECT 1)";
    const string union_limit =
        string("SELECT id FROM ath.sales.orders UNION ALL SELECT id FROM ath.sales.orders LIMIT (WITH w AS (") +
        kInsert + ") SELECT count(*) FROM w)";
    const string summarized = string("SELECT * FROM (SUMMARIZE (WITH w AS (") + kInsert + ") SELECT count(*) FROM w))";
    const string copied =
        string("WITH cp AS (COPY (WITH w AS (") + kInsert + ") SELECT count(*) FROM w) TO 'o.csv') SELECT * FROM cp";
    const string keyed =
        string("WITH RECURSIVE r USING KEY ((WITH w AS (") + kInsert +
        ") SELECT count(*) FROM w)) AS (SELECT 1 AS a UNION ALL SELECT a + 1 FROM r WHERE a < 3) SELECT * FROM r";
    const string versioned =
        string("SELECT * FROM ath.sales.orders AT (VERSION => (WITH w AS (") + kInsert + ") SELECT count(*) FROM w))";
    const string keyed_flat = string("WITH r USING KEY ((WITH w AS (") + kInsert +
                              ") SELECT count(*) FROM w)) AS (SELECT 1 AS a) SELECT * FROM r";
    const string defaulted =
        string("CREATE TABLE ath.sales.y (i INTEGER DEFAULT (WITH w AS (") + kInsert + ") SELECT count(*) FROM w))";
    const string set_default = string("ALTER TABLE ath.sales.orders ALTER COLUMN name SET DEFAULT (WITH w AS (") +
                               kInsert + ") SELECT 'q' FROM w)";
    const string local_root = string("WITH w AS (") + kInsert + ") INSERT INTO loc SELECT 1 FROM w";
    const string optioned = string("CREATE TABLE ath.sales.y (i INTEGER) WITH (type = (WITH w AS (") + kInsert +
                            ") SELECT 'ICEBERG' FROM w))";
    const string cte_over_scalar =
        string("WITH w AS (SELECT (WITH x AS (") + kInsert + ") SELECT count(*) FROM x) AS n) SELECT * FROM w";
    const string typed = string("CREATE TYPE e AS ENUM (WITH w AS (") + kInsert + ") SELECT 'a' FROM w)";
    const string pivoted = string("SELECT * FROM (PIVOT ath.sales.orders ON name IN (WITH w AS (") + kInsert +
                           ") SELECT 'a' FROM w) USING sum(id))";
    const string copied_scalar = string("WITH cp AS (COPY (SELECT (WITH x AS (") + kInsert +
                                 ") SELECT count(*) FROM x) AS n) TO 'o.csv') SELECT * FROM cp";
    const string tf_arg = string("SELECT * FROM range((WITH w AS (") + kInsert + ") SELECT count(*) FROM w))";
    f.t.Query("CREATE TABLE loc (id INTEGER)");
    for (const auto &sql : {cte,
                            "EXPLAIN " + cte,
                            in_lhs,
                            "CREATE VIEW ath.sales.v9 AS " + cte,
                            "CREATE VIEW ath.sales.v9 AS SELECT * FROM (" + cte + ") AS sub",
                            "CREATE VIEW ath.sales.v9 AS " + in_lhs,
                            "CREATE VIEW ath.sales.v9 AS " + union_limit,
                            "CREATE VIEW ath.sales.v9 AS " + summarized,
                            "CREATE VIEW ath.sales.v9 AS " + copied,
                            "CREATE VIEW ath.sales.v9 AS " + keyed,
                            "CREATE VIEW ath.sales.v9 AS " + versioned,
                            keyed_flat,
                            "CREATE VIEW ath.sales.v9 AS " + keyed_flat,
                            set_default,
                            local_root,
                            optioned,
                            cte_over_scalar,
                            "CREATE VIEW ath.sales.v9 AS " + cte_over_scalar,
                            typed,
                            pivoted,
                            "CREATE VIEW ath.sales.v9 AS " + copied_scalar,
                            tf_arg,
                            "CREATE VIEW ath.sales.v9 AS " + tf_arg,
                            defaulted}) {
      const auto error = f.t.QueryError(sql);
      Check(Contains(error, "cannot run on catalog \"ath\": a CTE of it writes"),
            f.What("a write nested in a CTE is refused: " + sql + " -> " + error));
    }
    Check(f.Submitted() == 0, f.What("and nothing was submitted"));
  }
}

FED_TEST(CatalogParameterizedWritesBindWithoutSubmitting) {
  for (const string route : {"arrow", "duckdb_csv"}) {
    for (const char *sql :
         {"INSERT INTO ath.sales.orders VALUES (?, 'dee', 1.00, DATE '2026-01-04')",
          "UPDATE ath.sales.orders SET name = 'changed' WHERE id = ?", "DELETE FROM ath.sales.orders WHERE id = ?",
          "MERGE INTO ath.sales.orders o USING (SELECT ? AS id) s ON o.id = s.id WHEN MATCHED THEN DELETE",
          "CREATE TABLE ath.sales.copy AS SELECT ? AS id"}) {
      WriteFixture f(route);
      auto prepared = f.t.con.Prepare(sql);
      Check(!prepared->HasError(),
            f.What(string("parameterized statement prepares: ") + (prepared->HasError() ? prepared->GetError() : sql)));
      Check(f.Submitted() == 0, f.What("PREPARE submits neither a write nor a table read"));
      for (int32_t value : {4, 5}) {
        auto result = prepared->Execute(value);
        Check(!result->HasError(),
              f.What("parameterized execution succeeds: " + (result->HasError() ? result->GetError() : string())));
        auto chunk = result->HasError() ? nullptr : result->Fetch();
        Check(chunk && chunk->size() == 1 && chunk->GetValue(0, 0).ToString() == "4",
              f.What("execution returns Count"));
        Check(f.Submitted() == idx_t(value - 3), f.What("each execution submits exactly once"));
        Check(Contains(f.athena.LastQuery(), std::to_string(value)) && !Contains(f.athena.LastQuery(), "$") &&
                  !Contains(f.athena.LastQuery(), "?"),
              f.What("the current value replaces the parameter on the wire: " + f.athena.LastQuery()));
      }
      auto direct = f.t.con.Query(sql, 6);
      auto chunk = direct->HasError() ? nullptr : direct->Fetch();
      Check(!direct->HasError() && chunk && f.Submitted() == 3 && Contains(f.athena.LastQuery(), "6"),
            f.What("prepare-and-execute binds and submits the new value once: " +
                   (direct->HasError() ? direct->GetError() : f.athena.LastQuery()) +
                   "; submissions=" + std::to_string(f.Submitted())));
      auto explain = f.t.con.Prepare(string("EXPLAIN ") + sql);
      Check(!explain->HasError(), f.What("parameterized EXPLAIN prepares"));
      auto explained = explain->Execute(7);
      Check(!explained->HasError() && f.Submitted() == 3, f.What("EXPLAIN submits no write"));
    }
  }
}

FED_TEST(CatalogWriteParametersPreserveTypesAndQuoting) {
  for (const string route : {"arrow", "duckdb_csv"}) {
    WriteFixture f(route);
    auto prepared = f.t.con.Prepare("INSERT INTO ath.sales.orders VALUES (?, ?, ?, ?)");
    Check(!prepared->HasError() && f.Submitted() == 0, f.What("typed INSERT prepares locally"));
    const string text = "O'Brien'); DELETE FROM sales.orders; --";
    auto result =
        prepared->Execute(duckdb::Value::INTEGER(4), duckdb::Value(text), duckdb::Value::DECIMAL(int64_t(1234), 10, 2),
                          duckdb::Value::DATE(duckdb::Date::FromDate(2026, 1, 4)));
    Check(!result->HasError() && f.Submitted() == 1, f.What("typed values execute once"));
    Check(Contains(f.athena.LastQuery(), "'O''Brien''); DELETE FROM sales.orders; --'") &&
              Contains(f.athena.LastQuery(), "12.34") && Contains(f.athena.LastQuery(), "2026-01-04"),
          f.What("values retain their SQL escaping, decimal scale and date: " + f.athena.LastQuery()));
    result = prepared->Execute(duckdb::Value::INTEGER(5), duckdb::Value(duckdb::LogicalType::VARCHAR),
                               duckdb::Value::DECIMAL(int64_t(0), 10, 2), duckdb::Value(duckdb::LogicalType::DATE));
    Check(!result->HasError() && f.Submitted() == 2 && Contains(f.athena.LastQuery(), "NULL") &&
              !Contains(f.athena.LastQuery(), "O''Brien"),
          f.What("a later execution binds typed NULLs without retaining earlier values"));
    f.t.Query("PREPARE named_write AS UPDATE ath.sales.orders SET id = $value WHERE id = $value");
    Check(f.Submitted() == 2, f.What("SQL PREPARE with a repeated named parameter submits nothing"));
    CheckEq(Joined(f.t.Rows("EXECUTE named_write(value := 7)")), "4", f.What("SQL EXECUTE returns Count"));
    Check(f.Submitted() == 3 && !Contains(f.athena.LastQuery(), "$value"),
          f.What("every occurrence of the named parameter is bound"));
    f.t.Query("BEGIN");
    result = prepared->Execute(4, text, 1, duckdb::Value(duckdb::LogicalType::DATE));
    Check(result->HasError() && Contains(result->GetError(), "explicit transaction") && f.Submitted() == 3,
          f.What("binding values retains the explicit-transaction refusal"));
    f.t.Query("ROLLBACK");
  }
}

FED_TEST(CatalogParameterCountsStayWithinTheirStatementAndConnection) {
  WriteFixture f("arrow");
  duckdb::Connection second(f.t.db);
  const string sql = "DELETE FROM ath.sales.orders WHERE id = ?";
  for (duckdb::Connection *connection : {&f.t.con, &second}) {
    auto result = connection->Query(sql, 4);
    auto chunk = result->HasError() ? nullptr : result->Fetch();
    Check(!result->HasError() && chunk, "a connection binds its own direct-query parameter");
    result = connection->Query("SELECT 42");
    chunk = result->HasError() ? nullptr : result->Fetch();
    Check(chunk && chunk->GetValue(0, 0).ToString() == "42", "a later statement inherits no remote parameters");
    result = connection->Query("SELECT ?", 8);
    chunk = result->HasError() ? nullptr : result->Fetch();
    Check(chunk && chunk->GetValue(0, 0).ToString() == "8", "local statement parameters keep their count");
    result = connection->Query(sql, 4, 5);
    Check(result->HasError(), "excess parameter values remain rejected");
  }
  Check(f.Submitted() == 2, "only the two valid writes were submitted");
}

FED_TEST(CatalogDdlResultShapesMatchTheHostEngine) {
  std::vector<WireCase> cases(std::begin(kDdlCases), std::end(kDdlCases));
  cases.push_back({"CREATE TABLE", "CREATE TABLE ath.sales.fresh (id INTEGER)", ""});
  cases.push_back({"CREATE VIEW", "CREATE VIEW ath.sales.fresh_v AS SELECT 1 AS id", ""});
  cases.push_back({"ALTER TABLE RENAME", "ALTER TABLE ath.sales.orders RENAME TO orders_old", ""});
  cases.push_back({"ALTER VIEW RENAME", "ALTER VIEW ath.sales.recent_v RENAME TO recent_v2", ""});
  for (const string route : kRoutes) {
    WriteFixture f(route);
    f.Ddl();
    for (const auto &c : cases) {
      duckdb::DuckDB db(nullptr);
      duckdb::Connection native(db);
      auto setup = native.Query(
          "CREATE SCHEMA sales; CREATE TABLE sales.orders (id INTEGER, name VARCHAR); "
          "CREATE TABLE sales.recent (id INTEGER); CREATE VIEW sales.recent_v AS SELECT id FROM sales.orders");
      Check(!setup->HasError(), f.What("native setup succeeds"));
      if (string(c.sql) == "DROP SCHEMA ath.fresh") {
        setup = native.Query("CREATE SCHEMA fresh");
        Check(!setup->HasError(), f.What("native schema setup succeeds"));
      }
      const auto sql = duckdb::StringUtil::Replace(c.sql, "ath.", "");
      auto expected = native.Query(sql);
      Check(!expected->HasError(), f.What(string(c.label) + " native statement succeeds"));
      const auto before = f.Submitted();
      auto actual = f.t.Query(c.sql);
      Check(actual->GetNames() == expected->GetNames() && actual->GetTypes() == expected->GetTypes(),
            f.What(string(c.label) + " has the native result columns"));
      Check(actual->RowCount() == expected->RowCount(), f.What(string(c.label) + " has the native result row count"));
      Check(f.Submitted() == before + 1, f.What(string(c.label) + " executes once despite returning no rows"));
    }
    Check(f.athena.Count("GetQueryResults") == 0 && f.athena.StreamGets().empty() && f.athena.S3Gets().empty(),
          f.What("DDL completion needs no result retrieval"));
  }
}

FED_TEST(CatalogDdlPreparedExecutionKeepsItsShapeAndRunsOnce) {
  for (const string route : kRoutes) {
    for (const char *sql :
         {"CREATE TABLE IF NOT EXISTS ath.sales.fresh (id INTEGER)", "DROP TABLE IF EXISTS ath.sales.fresh"}) {
      WriteFixture f(route);
      f.Ddl();
      auto prepared = f.t.con.Prepare(sql);
      Check(!prepared->HasError(), f.What("DDL prepares"));
      f.t.Query(string("EXPLAIN ") + sql);
      Check(f.Submitted() == 0, f.What("preparing and explaining DDL submit nothing"));
      const bool create = duckdb::StringUtil::StartsWith(sql, "CREATE");
      for (idx_t run = 1; run <= 2 && !prepared->HasError(); run++) {
        auto result = prepared->Execute();
        Check(!result->HasError(), f.What("prepared DDL executes"));
        Check(result->GetNames().size() == 1 && result->GetNames()[0] == (create ? "Count" : "Success") &&
                  result->GetTypes()[0] == (create ? duckdb::LogicalType::BIGINT : duckdb::LogicalType::BOOLEAN),
              f.What("prepared DDL retains its native columns"));
        auto chunk = result->Fetch();
        Check(!chunk || chunk->size() == 0, f.What("prepared DDL has no result rows"));
        Check(f.Submitted() == run, f.What("each prepared DDL execution submits once"));
      }
    }
  }
}

FED_TEST(CatalogDdlFailureDoesNotReturnAnEmptySuccess) {
  for (const string route : kRoutes) {
    WriteFixture f(route);
    f.Ddl();
    f.athena.force_state = "FAILED";
    f.athena.force_reason = "synthetic DDL failure";
    const auto discoveries = f.athena.Count("ListDatabases");
    const auto error = f.t.QueryError("DROP TABLE ath.sales.recent");
    Check(Contains(error, "synthetic DDL failure"), f.What("the service failure reaches the caller"));
    Check(f.Submitted() == 1, f.What("a failed DDL is submitted once"));
    Check(f.athena.Count("ListDatabases") == discoveries, f.What("failed DDL does not rediscover the catalog"));
    Check(f.athena.Count("GetQueryResults") == 0 && f.athena.StreamGets().empty() && f.athena.S3Gets().empty(),
          f.What("failed DDL does not fetch results"));
  }
}

FED_TEST(CatalogDdlShapeDoesNotChangeTheQueryFunctionContract) {
  for (const string route : kRoutes) {
    WriteFixture f(route);
    f.Answers(7);
    auto ddl = f.t.Query(kDropRecent);
    Check(ddl->RowCount() == 0 && ddl->GetNames()[0] == "Success" && ddl->GetTypes()[0] == duckdb::LogicalType::BOOLEAN,
          f.What("catalog DDL has an empty Success result"));
    auto query = f.t.Query(AthenaQueryOf(kDropRecentWire));
    Check(query->GetNames()[0] == "Count" && query->GetTypes()[0] == duckdb::LogicalType::BIGINT,
          f.What("the query function retains its Count column"));
    CheckEq(Joined(RenderRows(*query)), "7", f.What("the query function retains the remote count"));
    Check(f.Submitted() == 2, f.What("both statements execute once"));
  }
}
