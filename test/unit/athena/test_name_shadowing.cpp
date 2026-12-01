// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "duckdb/function/replacement_scan.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "engine/catalog.hpp"
#include "engine/engine_compat.hpp"
#include "engine/remote_names.hpp"
#include "mock_athena.hpp"

using namespace fedtest;
using std::string;

namespace {

const char *kRoutes[] = {"arrow", "duckdb_csv"};

const char *kMainOrders = "SELECT * FROM (VALUES (90::BIGINT, 'main-a'), (91::BIGINT, 'main-b')) v(id, name)";
const char *kMarketingOrders = "SELECT * FROM (VALUES (70::BIGINT, 'mkt')) v(id, name)";

void AddShadowTables(MockAthena &athena) {
  auto main_orders = Table("orders", {{"id", "bigint"}, {"name", "string"}});
  main_orders.parameters_json = "{\"table_type\":\"ICEBERG\"}";
  athena.AddTable("main", main_orders, kMainOrders);
  athena.AddTable("marketing", Table("orders", {{"id", "bigint"}, {"name", "string"}}), kMarketingOrders);
}

struct ShadowFixture : WritableWorkGroup {
  explicit ShadowFixture(const string &route_p, const string &options = "",
                         const std::function<void(MockAthena &)> &extra = nullptr)
      : WritableWorkGroup(route_p, options, [&](MockAthena &athena) {
          AddShadowTables(athena);
          if (extra) {
            extra(athena);
          }
        }) {}

  string Wire() { return athena.LastQuery(); }

  string Native(const duckdb::vector<string> &setup, const string &sql) {
    duckdb::DuckDB db(nullptr);
    duckdb::Connection con(db);
    for (const char *ddl :
         {"CREATE SCHEMA sales", "CREATE SCHEMA marketing",
          "CREATE TABLE sales.orders AS SELECT * FROM (VALUES (1::BIGINT, 'ann'), (2::BIGINT, 'bob'), "
          "(3::BIGINT, 'cy')) v(id, name)"}) {
      con.Query(ddl);
    }
    con.Query(string("CREATE TABLE main.orders AS ") + kMainOrders);
    con.Query(string("CREATE TABLE marketing.orders AS ") + kMarketingOrders);
    return NativeAnswer(con, setup, sql, "ath");
  }
};

void AddArchive(MockAthena &athena) {
  athena.AddTable("archive", Table("events", {{"id", "bigint"}}), "SELECT * FROM (VALUES (1::BIGINT)) v(id)");
  athena.AddTable("localdb", Table("events", {{"id", "bigint"}}), "SELECT * FROM (VALUES (2::BIGINT)) v(id)");
}

struct ReplacementState : duckdb::ReplacementScanData {
  bool active = false;
};

bool &ReplaceMainOrdersWhenActive(duckdb::DatabaseInstance &db) {
  auto state = duckdb::make_uniq<ReplacementState>();
  auto &active = state->active;
  duckdb::DBConfig::GetConfig(db).replacement_scans.emplace_back(
      [](duckdb::ClientContext &, duckdb::ReplacementScanInput &input,
         duckdb::optional_ptr<duckdb::ReplacementScanData> data) -> duckdb::unique_ptr<duckdb::TableRef> {
        if (!data->Cast<ReplacementState>().active || input.table_name != "orders" || input.schema_name != "main") {
          return nullptr;
        }
        return duckdb::make_uniq<duckdb::SubqueryRef>(duckdb::FederationParseSelect("SELECT 555 AS id"));
      },
      std::move(state));
  return active;
}

void ShadowParameterScan(ShadowFixture &f) {
  f.t.Query("CREATE MACRO memory.main.athena_parameter_scan(v) AS TABLE SELECT 777::BIGINT AS Count");
  CheckEq(RowsOf(f.t.con, "SELECT * FROM memory.main.athena_parameter_scan(1)"), "777",
          f.What("the session macro remains callable explicitly"));
}

string ExecuteOnce(ShadowFixture &f, duckdb::PreparedStatement &prepared, int value) {
  const auto before = f.Submitted();
  duckdb::vector<duckdb::Value> values{duckdb::Value::INTEGER(value)};
  auto result = prepared.Execute(values);
  Check(!result->HasError(), f.What("the prepared statement executes: " + result->GetError()));
  Check(f.Submitted() == before + 1, f.What("each execution submits exactly one query"));
  return result->HasError() ? result->GetError() : Joined(RenderRows(*result));
}

string ErrorOf(FedTestDB &t, const string &sql) {
  auto result = t.con.Query(sql);
  return result->HasError() ? result->GetError() : string();
}

}

FED_TEST(AthenaShadowViewBodyImplicitAndTimeTravelMacrosAreRechecked) {
  for (const string route : kRoutes) {
    ShadowFixture f(route, "", AddArchive);
    for (const char *body : {"SELECT current_date AS d", "SELECT * FROM ath.main.orders AT (VERSION => abs(-1))",
                             "WITH RECURSIVE r(k,v) USING KEY(k,max(abs(v)) AS v) AS "
                             "(VALUES(1,-10) UNION ALL SELECT k+1,v+1 FROM r WHERE k<3) SELECT * FROM r",
                             "WITH RECURSIVE r(k,v) USING KEY(k,max(current_date) AS v) AS "
                             "(VALUES(1,DATE '2001-01-01') UNION ALL SELECT k+1,v FROM r WHERE k<2) SELECT * FROM r"}) {
      const auto sql = string("CREATE OR REPLACE VIEW ath.archive.vbound AS ") + body;
      auto prepared = f.t.con.Prepare(sql);
      Check(!prepared->HasError(), f.What("the unshadowed view prepares: " + prepared->GetError()));
      f.t.Query("CREATE MACRO current_date() AS DATE '1999-01-01'");
      f.t.Query("CREATE MACRO abs(x) AS 555");
      const auto before = f.Submitted();
      for (int attempt = 0; attempt < 2; attempt++) {
        auto result = prepared->Execute();
        Check(result->HasError() && Contains(result->GetError(), "session") && Contains(result->GetError(), "macro"),
              f.What("every execution checks implicit and time travel macro bindings"));
      }
      Check(f.Submitted() == before, f.What("refusals submit no writes"));
      f.t.Query("DROP MACRO current_date");
      f.t.Query("DROP MACRO abs");
      auto result = prepared->Execute();
      Check(!result->HasError(),
            f.What("the same prepared view succeeds after removing the macro: " + result->GetError()));
      Check(f.Submitted() == before + 1, f.What("the valid view submits once"));
    }
  }
}

FED_TEST(AthenaShadowViewBodyCannotReadSessionTablesOrOtherAttachments) {
  for (const string route : kRoutes) {
    ShadowFixture f(route, "", AddArchive);
    f.t.Query("CREATE TABLE localonly AS SELECT 555 AS id");
    const auto before = f.Submitted();
    Check(Contains(ErrorOf(f.t,
                           "CREATE VIEW ath.archive.vat AS SELECT * FROM ath.main.orders "
                           "AT (VERSION => (SELECT max(id) FROM localonly))"),
                   "memory.main.localonly"),
          f.What("time travel subqueries cannot read session tables"));
    f.t.Query("ATTACH 'athena://us-east-1' AS ath2 (TYPE athena)");
    for (const char *name : {"ath2.orders", "ath2.main.orders"}) {
      Check(Contains(ErrorOf(f.t, string("CREATE VIEW ath.archive.vother AS SELECT * FROM ") + name),
                     "names a database attached here"),
            f.What("another attachment alias cannot be stored in a remote view"));
    }
    Check(f.Submitted() == before, f.What("relation refusals submit nothing on either route"));
  }
}

FED_TEST(AthenaShadowViewBodyRecurringCteAndNestedSchemaBinding) {
  for (const string route : kRoutes) {
    ShadowFixture f(route, "", AddArchive);
    f.t.Query("CREATE SCHEMA recurring");
    f.t.Query("CREATE TABLE recurring.cnt AS SELECT 555 AS i");
    const string recursive =
        "WITH RECURSIVE cnt(i) USING KEY(i) AS (SELECT 1 UNION SELECT max(i)+1 FROM recurring.cnt HAVING max(i)<2) "
        "SELECT * FROM cnt";
    CheckEq(RowsOf(f.t.con, recursive), "1;2", f.What("the native recursive CTE ignores the unrelated table"));
    const auto before = f.Submitted();
    f.t.Query("CREATE VIEW ath.archive.vrec AS " + recursive);
    Check(f.Submitted() == before + 1 && Contains(f.Wire(), "recurring.cnt"),
          f.What("the recursive view submits with its recurring reference intact"));
    Check(Contains(ErrorOf(f.t, "CREATE VIEW ath.archive.vbad AS SELECT * FROM recurring.cnt"), "memory.recurring.cnt"),
          f.What("the same name outside the recursive scope is still refused"));
    f.t.Query("CREATE SCHEMA localns");
    f.t.Query("CREATE SCHEMA localns.subns");
    f.t.Query("CREATE TABLE localns.subns.t AS SELECT 555 AS id");
    Check(Contains(ErrorOf(f.t, "CREATE VIEW ath.archive.vnested AS SELECT * FROM localns.subns.t"),
                   "memory.localns.subns.t"),
          f.What("a nested local schema is refused"));
    Check(f.Submitted() == before + 1, f.What("neither local reference submitted"));
    f.t.Query("DROP TABLE localns.subns.t");
    f.t.Query("CREATE VIEW ath.archive.vnested AS SELECT * FROM localns.subns.t");
    Check(f.Submitted() == before + 2 && Contains(f.Wire(), "FROM localns.subns.t"),
          f.What("an unbound remote catalog-qualified name is preserved"));
  }
}

FED_TEST(AthenaShadowViewBodyMacrosRecheckedAtEachExecute) {
  for (const string route : kRoutes) {
    ShadowFixture f(route, "", AddArchive);
    const auto before = f.Submitted();
    auto prepared = f.t.con.Prepare("CREATE OR REPLACE VIEW ath.archive.vmacro AS SELECT abs($1) AS id");
    Check(!prepared->HasError(), f.What("the built-in function prepares: " + prepared->GetError()));
    f.t.Query("CREATE TABLE localonly AS SELECT 555 AS id");
    f.t.Query("CREATE MACRO abs(x) AS (SELECT max(id) FROM localonly)");
    duckdb::vector<duckdb::Value> value{duckdb::Value::INTEGER(-1)};
    for (int attempt = 0; attempt < 2; attempt++) {
      auto result = prepared->Execute(value);
      Check(result->HasError() && Contains(result->GetError(), "session scalar macro memory.main.abs"),
            f.What("every execution checks the current macro binding"));
    }
    for (const char *body : {"SELECT main.abs(-1) AS id", "SELECT (SELECT abs(-1)) AS id"}) {
      Check(Contains(ErrorOf(f.t, string("CREATE VIEW ath.archive.vbad AS ") + body), "session scalar macro"),
            f.What("qualified and nested scalar calls are refused"));
    }
    Check(f.Submitted() == before, f.What("macro refusals submit nothing"));
    f.t.Query("DROP MACRO abs");
    auto result = prepared->Execute(value);
    Check(!result->HasError(),
          f.What("the built-in function executes after the macro is removed: " + result->GetError()));
    Check(f.Submitted() == before + 1, f.What("the valid prepared view submits once"));
    CheckEq(f.Wire(), "CREATE OR REPLACE VIEW archive.vmacro AS SELECT abs(-1) AS id;",
            f.What("the source receives the built-in call"));
  }
}

FED_TEST(AthenaShadowUseSelectsATableTheDefaultDatabaseAlsoHas) {
  for (const string route : kRoutes) {
    for (const char *options : {"", "Database 'sales'"}) {
      ShadowFixture f(route, options);
      const string sql = "SELECT id, name FROM orders ORDER BY id";
      CheckEq(f.Native({"USE ath.marketing"}, sql), "70|mkt", f.What("DuckDB alone reads marketing.orders"));
      f.t.Query("USE ath.marketing");
      CheckEq(RowsOf(f.t.con, sql), "70|mkt",
              f.What(string("the selected database's table answers with options '") + options + "'"));
      CheckEq(f.Wire(), "SELECT id, \"name\" FROM marketing.orders ORDER BY id",
              f.What("Athena receives the table named with the selected database"));
      CheckEq(RowsOf(f.t.con, "SELECT id FROM ath.orders ORDER BY id"), "70",
              f.What("the two-part name resolves through USE too"));
      CheckEq(f.Wire(), "SELECT id FROM marketing.orders ORDER BY id", f.What("and travels with that database"));
      f.t.Query("USE memory");
    }
  }
}

FED_TEST(AthenaShadowCteNamedLikeATableReadsTheTable) {
  for (const string route : kRoutes) {
    ShadowFixture f(route);
    const string sql =
        "WITH orders AS (SELECT 999::BIGINT AS id, 'cte' AS name) SELECT id, name FROM ath.orders ORDER BY id";
    CheckEq(f.Native({}, sql), "90|main-a;91|main-b", f.What("DuckDB alone reads the table ath.orders names"));
    CheckEq(RowsOf(f.t.con, sql), "90|main-a;91|main-b", f.What("the extension answers as DuckDB alone"));
    Check(Contains(f.Wire(), "FROM main.orders") && !Contains(f.Wire(), "WITH orders"),
          f.What("the table is scanned by its database and the CTE stays on this side: " + f.Wire()));
    Check(AnyContains(LogLines(f.t, "Athena query: pushdown declined"), "pushdown declined on ath"),
          f.What("the decline identifies the catalog"));
  }
}

FED_TEST(AthenaShadowCteNamedLikeATableInAWriteIsRefusedBeforeSubmission) {
  for (const string route : kRoutes) {
    ShadowFixture f(route);
    const auto before = f.Submitted();
    const auto error = f.t.QueryError(
        "WITH orders AS (SELECT 999::BIGINT AS id, 'cte' AS name) INSERT INTO ath.orders SELECT id, name FROM "
        "ath.orders");
    Check(Contains(error, "CTE named orders") && Contains(error, "Name the database, as ath.<database>.orders"),
          f.What("the INSERT is refused for the name both relations would share: " + error));
    Check(f.Submitted() == before, f.What("nothing was submitted: " + f.Wire()));
    CheckEq(RowsOf(f.t.con, "SELECT id FROM ath.orders ORDER BY id"), "90;91", f.What("the table is unchanged"));
  }
}

FED_TEST(AthenaShadowPreparedStatementsNameTheDatabase) {
  for (const string route : kRoutes) {
    ShadowFixture f(route);
    f.t.Query("PREPARE p AS SELECT id FROM ath.orders WHERE id > $1 ORDER BY id");
    CheckEq(RowsOf(f.t.con, "EXECUTE p(90)"), "91", f.What("a prepared read answers"));
    CheckEq(f.Wire(), "SELECT id FROM main.orders WHERE (id > 90) ORDER BY id",
            f.What("Athena receives the table named with its database"));
    CheckEq(RowsOf(f.t.con, "EXECUTE p(0)"), "90;91", f.What("and again with another value"));
    CheckEq(f.Wire(), "SELECT id FROM main.orders WHERE (id > 0) ORDER BY id", f.What("named with its database again"));
  }
}

FED_TEST(AthenaShadowViewBodyOverASessionRelationIsRefusedBeforeSubmission) {
  for (const string route : kRoutes) {
    ShadowFixture f(route, "", AddArchive);
    for (const char *sql : {"CREATE TABLE orders (id BIGINT, name VARCHAR)", "CREATE TABLE localonly (id BIGINT)",
                            "CREATE VIEW lvo AS SELECT 1 AS id", "ATTACH ':memory:' AS localdb",
                            "CREATE TABLE localdb.main.x AS SELECT 3 AS id", "CREATE TEMP TABLE tmpo (id BIGINT)"}) {
      f.t.Query(sql);
    }
    const auto before = f.Submitted();
    for (const auto &refused : duckdb::vector<std::pair<string, string>>{
             {"CREATE VIEW ath.archive.v1 AS SELECT * FROM orders",
              "reads orders or ath.orders, which binds to the table memory.main.orders here"},
             {"CREATE OR REPLACE VIEW ath.archive.v2 AS SELECT id FROM ath.orders WHERE id > 1",
              "reads orders or ath.orders, which binds to the table memory.main.orders here"},
             {"EXPLAIN CREATE VIEW ath.archive.v3 AS SELECT * FROM orders",
              "which binds to the table memory.main.orders"},
             {"CREATE VIEW ath.sales.v4 AS SELECT * FROM memory.main.orders",
              "reads memory.main.orders, and memory names a database attached here"},
             {"CREATE VIEW ath.archive.v5 AS SELECT * FROM main.localonly",
              "reads main.localonly or ath.main.localonly, which binds to the table memory.main.localonly here"},
             {"CREATE VIEW ath.archive.v6 AS SELECT * FROM lvo", "which binds to the view memory.main.lvo here"},
             {"CREATE VIEW ath.archive.v7 AS SELECT * FROM localdb.main.x",
              "reads localdb.main.x, and localdb names a database attached here"},
             {"CREATE VIEW ath.archive.v8 AS SELECT * FROM memory.orders",
              "reads memory.orders, and memory names a database attached here"},
             {"CREATE VIEW ath.archive.v9 AS SELECT * FROM temp.tmpo",
              "reads \"temp\".tmpo, and \"temp\" names a database attached here"},
             {"CREATE VIEW ath.archive.v10 AS SELECT * FROM ath.main.tmpo",
              "reads main.tmpo or ath.main.tmpo, which binds to the table \"temp\".main.tmpo here"},
             {"CREATE VIEW ath.sales.v11 AS SELECT id FROM orders",
              "reads orders or ath.orders, which binds to the table memory.main.orders here"}}) {
      const auto error = ErrorOf(f.t, refused.first);
      Check(Contains(error, refused.second) && Contains(error, "as ath.<database>."),
            f.What(refused.first + " is refused: " + (error.empty() ? "accepted, submitted: " + f.Wire() : error)));
    }
    Check(f.Submitted() == before, f.What("nothing was submitted: " + f.Wire()));
  }
}

FED_TEST(AthenaShadowViewBodyBindsTheViewsDatabaseFirst) {
  for (const string route : kRoutes) {
    ShadowFixture f(route, "", AddArchive);
    f.t.Query("ATTACH ':memory:' AS localdb");
    for (const auto &shipped : duckdb::vector<std::pair<string, string>>{
             {"CREATE VIEW ath.sales.vown AS SELECT id FROM orders",
              "CREATE VIEW sales.vown AS SELECT id FROM sales.orders;"},
             {"CREATE VIEW ath.marketing.vtwo AS SELECT id FROM ath.orders",
              "CREATE VIEW marketing.vtwo AS SELECT id FROM marketing.orders;"},
             {"CREATE VIEW ath.archive.vrem AS SELECT id FROM ath.sales.orders WHERE id > 1",
              "CREATE VIEW archive.vrem AS SELECT id FROM sales.orders WHERE (id > 1);"},
             {"CREATE VIEW ath.archive.vcol AS SELECT id FROM ath.localdb.events",
              "CREATE VIEW archive.vcol AS SELECT id FROM localdb.events;"}}) {
      f.t.Query(shipped.first);
      CheckEq(f.Wire(), shipped.second, f.What(shipped.first + " ships as DuckDB binds the view body"));
    }
    f.t.Query("CREATE TABLE ath.marketing.ctwo AS SELECT id FROM ath.orders");
    Check(Contains(f.Wire(), "FROM main.orders"),
          f.What("a CTAS of the same body reads the catalog's default database, as DuckDB binds a query: " + f.Wire()));
    f.t.Query("USE ath.marketing");
    f.t.Query("CREATE VIEW ath.archive.vuse AS SELECT id FROM orders");
    CheckEq(f.Wire(), "CREATE VIEW archive.vuse AS SELECT id FROM marketing.orders;",
            f.What("under USE the selected database's table binds behind the view's own database"));
    f.t.Query("USE memory");
  }
}

FED_TEST(AthenaShadowViewBodyOverATempTableIsRefusedBeforeSubmission) {
  for (const string route : kRoutes) {
    ShadowFixture f(route);
    f.t.Query("CREATE TEMP TABLE orders (id BIGINT)");
    const auto before = f.Submitted();
    const auto error = ErrorOf(f.t, "CREATE VIEW ath.marketing.vt AS SELECT id FROM orders");
    Check(Contains(error, "reads orders or ath.orders, which binds to the table \"temp\".main.orders here"),
          f.What("a temp table shadows the view's own database, as DuckDB binds a view body: " +
                 (error.empty() ? "accepted, submitted: " + f.Wire() : error)));
    f.t.Query("USE ath.marketing");
    const auto bare_target = ErrorOf(f.t, "CREATE VIEW vh AS SELECT id FROM orders");
    Check(Contains(bare_target, "which binds to the table \"temp\".main.orders here"),
          f.What("a bare view name under USE meets the same refusal: " + bare_target));
    f.t.Query("USE memory");
    Check(f.Submitted() == before, f.What("nothing was submitted: " + f.Wire()));
  }
}

FED_TEST(AthenaShadowViewBodyPreparedThroughTheApiIsCheckedAtEachExecute) {
  for (const string route : kRoutes) {
    for (const string name : {"orders", "main.orders"}) {
      ShadowFixture f(route, "", AddArchive);
      const auto before = f.Submitted();
      auto plain = f.t.con.Prepare("CREATE VIEW ath.archive.vprep AS SELECT id FROM " + name);
      auto bound = f.t.con.Prepare("CREATE VIEW ath.archive.vparam AS SELECT id FROM " + name + " WHERE id > $1");
      Check(!plain->HasError() && !bound->HasError(),
            f.What("both views prepare while no session table is named orders: " + plain->GetError() +
                   bound->GetError()));
      Check(f.Submitted() == before, f.What("preparing submits nothing: " + f.Wire()));
      f.t.Query("CREATE TABLE orders (id BIGINT)");
      duckdb::vector<duckdb::Value> one{duckdb::Value::INTEGER(1)};
      for (int run = 0; run < 2; run++) {
        auto first = plain->Execute();
        auto second = bound->Execute(one);
        Check(first->HasError() && Contains(first->GetError(), "which binds to the table memory.main.orders here") &&
                  second->HasError() &&
                  Contains(second->GetError(), "which binds to the table memory.main.orders here"),
              f.What("each execute rebinds after the catalog changes and is refused"));
      }
      Check(f.Submitted() == before, f.What("nothing was submitted: " + f.Wire()));
      f.t.Query("DROP TABLE orders");
      auto shipped = bound->Execute(one);
      Check(!shipped->HasError(), f.What("with the session table gone the view runs: " + shipped->GetError()));
      CheckEq(f.Wire(), "CREATE VIEW archive.vparam AS SELECT id FROM main.orders WHERE (id > 1);",
              f.What("and ships the catalog's table with the bound value"));
    }
  }
}

FED_TEST(AthenaShadowQualifiedSessionRelationsAreRefusedBeforeSubmission) {
  for (const string route : kRoutes) {
    ShadowFixture f(route, "", AddArchive);
    f.t.Query("CREATE TABLE orders AS SELECT 555 AS id");
    const auto before = f.Submitted();
    for (const char *sql :
         {"CREATE VIEW ath.archive.vqualified AS SELECT id FROM main.orders",
          "CREATE OR REPLACE VIEW ath.archive.vqualified AS SELECT id FROM ath.main.orders",
          "CREATE VIEW IF NOT EXISTS ath.archive.vqualified AS SELECT id FROM main.orders",
          "CREATE VIEW ath.archive.vqualified AS WITH w AS (SELECT id FROM main.orders) SELECT * FROM w",
          "EXPLAIN CREATE VIEW ath.archive.vqualified AS SELECT id FROM main.orders"}) {
      const auto error = ErrorOf(f.t, sql);
      Check(Contains(error, "which binds to the table memory.main.orders here") && Contains(error, "athena_query"),
            f.What(string(sql) + " refuses the schema-qualified session table: " + error));
    }
    Check(f.Submitted() == before, f.What("no ambiguous view was submitted"));
    f.t.Query("CREATE VIEW ath.archive.vremote AS SELECT id FROM ath.sales.orders");
    CheckEq(f.Wire(), "CREATE VIEW archive.vremote AS SELECT id FROM sales.orders;",
            f.What("an unambiguous catalog table still submits"));
  }
}

FED_TEST(AthenaShadowQualifiedReplacementIsRecheckedAtEachExecute) {
  for (const string route : kRoutes) {
    ShadowFixture f(route, "", AddArchive);
    auto &active = ReplaceMainOrdersWhenActive(f.t.Instance());
    auto plain = f.t.con.Prepare("CREATE OR REPLACE VIEW ath.archive.vreplacement AS SELECT id FROM main.orders");
    auto bound =
        f.t.con.Prepare("CREATE OR REPLACE VIEW ath.archive.vreplacement AS SELECT id FROM main.orders WHERE id > $1");
    Check(!plain->HasError() && !bound->HasError(), f.What("both qualified bodies prepare before the object exists"));
    duckdb::vector<duckdb::Value> one{duckdb::Value::INTEGER(1)};
    for (bool exists : {true, false, true}) {
      active = exists;
      const auto before = f.Submitted();
      auto first = plain->Execute();
      auto second = bound->Execute(one);
      Check(first->HasError() == exists && second->HasError() == exists,
            f.What("each execution observes the replacement object's current state"));
      if (exists) {
        Check(Contains(first->GetError(), "client-side object") && Contains(second->GetError(), "athena_query"),
              f.What("the refusal identifies the replacement and its remedy"));
        Check(f.Submitted() == before, f.What("a replacement-backed body submits nothing"));
      } else {
        Check(f.Submitted() == before + 2, f.What("both remote-only bodies submit"));
        CheckEq(f.Wire(), "CREATE OR REPLACE VIEW archive.vreplacement AS SELECT id FROM main.orders WHERE (id > 1);",
                f.What("the parameterized body names the remote database"));
      }
    }
  }
}

FED_TEST(AthenaShadowTableFreeViewIgnoresADetachedSearchPath) {
  for (const string route : kRoutes) {
    ShadowFixture f(route, "", AddArchive);
    f.t.Query("ATTACH ':memory:' AS detached");
    f.t.Query("SET search_path = 'memory.main,detached.main'");
    f.t.Query("DETACH detached");
    const auto before = f.Submitted();
    for (const char *sql : {"CREATE VIEW ath.archive.vconstant AS SELECT 1 AS id",
                            "CREATE OR REPLACE VIEW ath.archive.vconstant AS SELECT 2 AS id",
                            "CREATE VIEW IF NOT EXISTS ath.archive.vconstant AS SELECT 3 AS id",
                            "CREATE VIEW ath.archive.vcteconstant AS WITH w AS (SELECT 4 AS id) SELECT * FROM w"}) {
      f.t.Query(sql);
    }
    Check(f.Submitted() == before + 4, f.What("each table-free view submitted"));
    const auto error = ErrorOf(f.t, "CREATE VIEW ath.archive.vtable AS SELECT id FROM orders");
    Check(Contains(error, "the search path names detached, which is not attached here"),
          f.What("a body that resolves a table still reports the detached path: " + error));
    Check(f.Submitted() == before + 4, f.What("the invalid table lookup submitted nothing"));
    f.t.Query("RESET search_path");
  }
}

FED_TEST(AthenaShadowInternalWriteFunctionIgnoresASessionMacro) {
  for (const string route : kRoutes) {
    ShadowFixture f(route, "", AddArchive);
    f.t.Query("CREATE MACRO memory.main.athena_rows_scan(h) AS TABLE SELECT -1::BIGINT AS Count");
    CheckEq(RowsOf(f.t.con, "SELECT * FROM memory.main.athena_rows_scan(1)"), "-1",
            f.What("the session macro remains callable explicitly"));
    const auto before = f.Submitted();
    f.t.Query("CREATE VIEW ath.archive.vfunction AS SELECT 1 AS id");
    Check(f.Submitted() == before + 1, f.What("the internal execution function submits the view"));
    CheckEq(f.Wire(), "CREATE VIEW archive.vfunction AS SELECT 1 AS id;",
            f.What("the session macro does not replace the write"));
  }
}

FED_TEST(AthenaShadowInternalParameterFunctionIgnoresASessionMacro) {
  for (const string route : kRoutes) {
    for (bool shadow_before_prepare : {true, false}) {
      ShadowFixture f(route, "", AddArchive);
      if (shadow_before_prepare) {
        ShadowParameterScan(f);
      }
      const auto before_prepare = f.Submitted();
      auto select = f.t.con.Prepare("SELECT id FROM ath.sales.orders WHERE id > $1 ORDER BY id");
      auto insert = f.t.con.Prepare("INSERT INTO ath.sales.orders VALUES ($1, 'test')");
      auto view = f.t.con.Prepare("CREATE OR REPLACE VIEW ath.archive.vparameter AS SELECT $1 AS id");
      Check(!select->HasError() && !insert->HasError() && !view->HasError(),
            f.What("parameterized reads and writes prepare"));
      Check(f.Submitted() == before_prepare, f.What("preparing submits no query"));
      if (!shadow_before_prepare) {
        ShadowParameterScan(f);
      }
      for (int value : {1, 2}) {
        CheckEq(ExecuteOnce(f, *select, value), value == 1 ? "2;3" : "3",
                f.What("the prepared read returns remote rows with the current parameter"));
        ExecuteOnce(f, *insert, value + 3);
        CheckEq(f.Wire(), "INSERT INTO sales.orders (VALUES (" + std::to_string(value + 3) + ", 'test'))",
                f.What("the prepared insert reaches the source with the current parameter"));
        ExecuteOnce(f, *view, value);
        CheckEq(f.Wire(), "CREATE OR REPLACE VIEW archive.vparameter AS SELECT " + std::to_string(value) + " AS id;",
                f.What("the prepared view reaches the source with the current parameter"));
      }
    }
  }
}

FED_TEST(AthenaShadowViewBodyUnpivotRequiresSourceSql) {
  for (const string route : kRoutes) {
    ShadowFixture f(route, "", AddArchive);
    f.t.Query("CREATE TABLE localonly AS SELECT 555 AS id");
    f.t.Query("CREATE MACRO unpivot_list(x) AS [(SELECT max(id) FROM localonly)]");
    const string body = "UNPIVOT (SELECT 1 AS id) ON id INTO NAME col VALUE val";
    CheckEq(RowsOf(f.t.con, body), "id|555", f.What("unpivot binds an implicit session macro"));
    const auto resolve = [&](const string &sql) {
      string rendered;
      f.t.InTransaction([&](duckdb::ClientContext &context) {
        auto parser = duckdb::FederationBuiltinParser();
        parser.ParseQuery(sql);
        auto &catalog =
            duckdb::Catalog::GetCatalog(context, duckdb::Identifier("ath")).Cast<duckdb::FederationCatalog>();
        duckdb::SplitRemoteCatalogNames(catalog, *parser.statements[0], &context);
        rendered = parser.statements[0]->ToString();
      });
      return rendered;
    };
    const auto before = f.Submitted();
    for (int attempt = 0; attempt < 2; attempt++) {
      CheckThrows([&] { resolve("CREATE VIEW archive.vreshape AS " + body); }, "PIVOT and UNPIVOT expand expressions",
                  f.What("the shared resolver refuses unpivot without the dialect gate"));
      Check(Contains(ErrorOf(f.t, "CREATE VIEW ath.archive.vreshape AS " + body), "PIVOT"),
            f.What("the public write path also refuses unpivot"));
    }
    f.t.Query("DROP MACRO unpivot_list");
    CheckThrows([&] { resolve("CREATE VIEW archive.vreshape AS " + body); }, "PIVOT and UNPIVOT expand expressions",
                f.What("implicit binding always requires source SQL"));
    Check(f.Submitted() == before, f.What("refused view bodies submit no query"));
    CheckEq(resolve("CREATE VIEW archive.vreshape AS SELECT 1 AS id"),
            "CREATE VIEW archive.vreshape AS SELECT 1 AS id;", f.What("the direct resolver accepts an explicit body"));
    f.t.Query("CREATE VIEW ath.archive.vreshape AS SELECT 1 AS id");
    Check(f.Submitted() == before + 1, f.What("the supported view submits once"));
    CheckEq(f.Wire(), "CREATE VIEW archive.vreshape AS SELECT 1 AS id;",
            f.What("the supported body reaches the source unchanged"));
  }
}

FED_TEST(AthenaShadowViewBodyOrderingMacrosAreRecheckedAtEachExecute) {
  for (const string route : kRoutes) {
    ShadowFixture f(route, "", AddArchive);
    const string body = "SELECT i FROM (VALUES (1), (2)) t(i) ORDER BY i LIMIT 1";
    f.t.Query("SET debug_order_verification = 'create_sort_key'");
    auto prepared = f.t.con.Prepare("CREATE OR REPLACE VIEW ath.archive.vsort AS " + body);
    Check(!prepared->HasError(), f.What("ordering with the built-in sort key prepares"));
    f.t.Query("CREATE MACRO create_sort_key(x, y) AS -x");
    CheckEq(RowsOf(f.t.con, body), "2", f.What("the generated sort key binds the session macro"));
    const auto before = f.Submitted();
    for (int attempt = 0; attempt < 2; attempt++) {
      auto result = prepared->Execute();
      Check(result->HasError() && Contains(result->GetError(), "session scalar macro"),
            f.What("each prepared execution checks generated sort key binding"));
    }
    Check(f.Submitted() == before, f.What("the ordering macro submits no view"));
    f.t.Query("SET debug_order_verification = 'none'");
    auto ordinary = prepared->Execute();
    Check(!ordinary->HasError(), f.What("ordinary ordering ignores the macro: " + ordinary->GetError()));
    Check(f.Submitted() == before + 1, f.What("ordinary ordering submits once"));
    auto prepared_ordinary = f.t.con.Prepare("CREATE OR REPLACE VIEW ath.archive.vsort AS " + body);
    Check(!prepared_ordinary->HasError(), f.What("ordinary ordering prepares while the macro exists"));
    f.t.Query("SET debug_order_verification = 'create_sort_key'");
    auto changed_setting = prepared_ordinary->Execute();
    Check(changed_setting->HasError() && Contains(changed_setting->GetError(), "session scalar macro"),
          f.What("execution observes the ordering setting changed after preparation"));
    Check(f.Submitted() == before + 1, f.What("the changed ordering mode submits no view"));
    f.t.Query("DROP MACRO create_sort_key");
    auto restored = prepared->Execute();
    Check(!restored->HasError(), f.What("the restored built-in ordering executes: " + restored->GetError()));
    Check(f.Submitted() == before + 2, f.What("the restored built-in submits once"));
  }
}

FED_TEST(AthenaShadowViewBodyRowMacrosAreRecheckedAtEachExecute) {
  for (const string route : kRoutes) {
    ShadowFixture f(route, "", AddArchive);
    auto prepared =
        f.t.con.Prepare("CREATE OR REPLACE VIEW ath.archive.vrow AS SELECT x AS packed FROM (SELECT 1 AS id) x");
    Check(!prepared->HasError(), f.What("a built-in whole-row reference prepares"));
    f.t.Query("CREATE TABLE localonly AS SELECT 555 AS id");
    f.t.Query("CREATE MACRO struct_pack(id) AS (SELECT max(localonly.id) FROM localonly)");
    const auto before = f.Submitted();
    for (int attempt = 0; attempt < 2; attempt++) {
      auto result = prepared->Execute();
      Check(result->HasError() && Contains(result->GetError(), "session scalar macro memory.main.struct_pack"),
            f.What("each execution checks the implicit row-constructor binding"));
    }
    Check(f.Submitted() == before, f.What("the row macro submits no view"));
    f.t.Query("CREATE VIEW ath.archive.vcolumn AS SELECT x FROM (SELECT 1 AS x) x");
    Check(f.Submitted() == before + 1, f.What("ordinary column precedence still permits the view"));
    f.t.Query("DROP MACRO struct_pack");
    auto result = prepared->Execute();
    Check(!result->HasError(), f.What("the same prepared view uses the restored built-in: " + result->GetError()));
    Check(f.Submitted() == before + 2, f.What("the built-in whole-row view submits once"));
    f.t.Query("CREATE MACRO struct_pack(k,v) AS 555");
    const string key_body =
        "WITH RECURSIVE r(k,v) USING KEY(k,max(hash(r)) AS v) AS "
        "(VALUES(1,1::UBIGINT) UNION ALL SELECT k+1,v+1 FROM r WHERE k<2) SELECT count(*) AS n FROM r";
    Check(Contains(ErrorOf(f.t, "CREATE VIEW ath.archive.vkeyrow AS " + key_body), "recursive USING KEY expressions"),
          f.What("the recursive key cannot use a session row macro in its independent binding scope"));
    Check(f.Submitted() == before + 2, f.What("the recursive macro submitted no view"));
    f.t.Query("DROP MACRO struct_pack");
    f.t.Query("CREATE VIEW ath.archive.vkeyrow AS " + key_body);
    Check(f.Submitted() == before + 3, f.What("the built-in recursive key submits"));
  }
}

FED_TEST(AthenaShadowViewBodyFilteredStarsRefuseSessionMacros) {
  for (const string route : kRoutes) {
    ShadowFixture f(route, "", AddArchive);
    f.t.Query("CREATE MACRO list_filter(x,y) AS ['b']");
    const string body = "SELECT * LIKE 'a' FROM (SELECT 1 AS a, 2 AS b)";
    const auto before = f.Submitted();
    const auto error = ErrorOf(f.t, "CREATE VIEW ath.archive.vfilter AS " + body);
    Check(Contains(error, "session scalar macro memory.main.list_filter"),
          f.What("the generated star filter cannot bind a session macro: " + error));
    Check(f.Submitted() == before, f.What("the filtered star submitted nothing"));
    f.t.Query("CREATE VIEW ath.archive.vplain AS SELECT * FROM (SELECT 1 AS a, 2 AS b)");
    Check(f.Submitted() == before + 1, f.What("an ordinary star still submits"));
    f.t.Query("DROP MACRO list_filter");
    f.t.Query("CREATE VIEW ath.archive.vfilter AS " + body);
    Check(f.Submitted() == before + 2, f.What("the built-in star filter submits"));
  }
}
