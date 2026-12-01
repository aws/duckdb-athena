// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "duckdb/common/string_util.hpp"
#include "mock_athena.hpp"

using namespace fedtest;
using std::string;

namespace {

MockTable Row(const string &name, duckdb::vector<MockColumn> columns, const string &table_type) {
  MockTable row;
  row.name = name;
  row.columns = std::move(columns);
  row.table_type = table_type;
  return row;
}

MockTable ViewRow(const string &name, duckdb::vector<MockColumn> columns) {
  return Row(name, std::move(columns), "VIRTUAL_VIEW");
}

struct ViewFixture {
  explicit ViewFixture(bool bucket = false) : athena(t) {
    if (bucket) {
      WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, false);
    }
    AddOrders(athena);
    athena.AddView("sales", ViewRow("shipped", {{"id", "bigint"}, {"name", "string"}}),
                   "SELECT id, name FROM sales.orders WHERE id >= 2");
    athena.AddView("sales", ViewRow("priced", {{"amount", "decimal(10,2)"}, {"day", "date"}}),
                   "SELECT amount, day FROM sales.orders");
    FastPolling(t);
    AttachAthena(t);
  }
  FedTestDB t;
  MockAthena athena;
};

string Views(FedTestDB &t, const string &schema) {
  return Joined(t.Rows("SELECT view_name FROM duckdb_views() WHERE database_name = 'ath' AND schema_name = '" + schema +
                       "' ORDER BY 1"));
}

}

FED_TEST(ViewsListAsViewsNotTables) {
  ViewFixture f;
  CheckEq(Views(f.t, "sales"), "priced;shipped", "a VIRTUAL_VIEW row is a view");
  CheckEq(Tables(f.t, "sales"), "orders", "and not a table");
  CheckEq(Joined(f.t.Rows("SELECT table_name, table_type FROM information_schema.tables WHERE table_catalog = 'ath' "
                          "AND table_schema = 'sales' ORDER BY 1")),
          "orders|BASE TABLE;priced|VIEW;shipped|VIEW", "information_schema tells them apart");
  CheckEq(Joined(f.t.Rows("SELECT column_name, data_type FROM duckdb_columns() WHERE database_name = 'ath' AND "
                          "table_name = 'shipped' ORDER BY column_index")),
          "id|BIGINT;name|VARCHAR", "the view's columns come from ListTableMetadata");
  CheckEq(f.t.Described("ath.sales.shipped"), "id|BIGINT;name|VARCHAR", "DESCRIBE binds the declared columns");
  CheckEq(
      f.t.Scalar("SELECT count(*) FROM duckdb_views() WHERE database_name = 'ath' AND coalesce(sql, '<null>') = ''"),
      "2", "no definition text is exposed");
  Check(!AnyContains(f.t.Rows("SELECT name FROM (SHOW ALL TABLES) WHERE database = 'ath'"), "__fed_view_"),
        "the backing entry never lists");
  CheckEq(std::to_string(f.athena.Count("ListTableMetadata")), "1", "one listing served every catalog function");
}

FED_TEST(ViewReadPushesTheViewNameOnTheArrowRoute) {
  ViewFixture f;
  CheckEq(Joined(f.t.Rows("SELECT id, name FROM ath.sales.shipped ORDER BY id")), "2|bob;3|cy",
          "rows through the view");
  CheckEq(f.athena.LastQuery(), "SELECT id, \"name\" FROM sales.shipped ORDER BY id", "the fragment names the view");
  f.t.Rows("SELECT id, name FROM ath.sales.orders ORDER BY id");
  CheckEq(duckdb::StringUtil::Replace(f.athena.LastQuery(), "sales.orders", "sales.shipped"),
          "SELECT id, \"name\" FROM sales.shipped ORDER BY id",
          "the same text a table read sends, with the view's name");
  f.t.Query("PRAGMA disable_optimizer");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.shipped"), "2", "the whole-relation scan reads the view");
  CheckEq(f.athena.LastQuery(), "SELECT * FROM sales.shipped", "and names the view, never the backing entry");
  Check(f.athena.Count("GetQueryResults") == 0, "the Arrow route served every read");
}

FED_TEST(ViewReadNamesTheViewOnTheCsvRoute) {
  ViewFixture f(true);
  NoPushdown(f.t);
  CheckEq(Joined(f.t.Rows("SELECT id, name FROM ath.sales.shipped ORDER BY id")), "2|bob;3|cy",
          "rows through the view from the CSV result");
  CheckEq(f.athena.LastQuery(), "SELECT id, \"name\" FROM sales.shipped",
          "the whole-table scan reads the view by its name");
  Check(!f.athena.S3Gets().empty(), "the rows came from the result file");
  CheckEq(Joined(f.t.Rows("SELECT amount, day FROM ath.sales.priced ORDER BY amount")),
          "10.50|2026-01-01;20.00|2026-01-02;30.25|2026-01-03",
          "the catalog's declared types type the CSV rows through a view");
  CheckEq(Joined(f.t.Rows("SELECT typeof(amount), typeof(day) FROM ath.sales.priced LIMIT 1")), "DECIMAL(10,2)|DATE",
          "the scan carries the declared types, not text");
  CheckEq(f.athena.LastQuery(), "SELECT amount FROM sales.priced",
          "read by the view's name with the one column the plan keeps");
  CheckEq(Views(f.t, "sales"), "priced;shipped", "listed as views on this route too");
}

FED_TEST(ViewWritesAreRefusedAsViews) {
  for (const bool bucket : {false, true}) {
    ViewFixture f(bucket);
    for (auto sql :
         {"INSERT INTO ath.sales.shipped VALUES (9, 'z')", "UPDATE ath.sales.shipped SET name = 'q' WHERE id = 2",
          "DELETE FROM ath.sales.shipped WHERE id = 2",
          "MERGE INTO ath.sales.shipped AS target USING (SELECT 9 AS id, 'q' AS name) AS src ON target.id = src.id "
          "WHEN MATCHED THEN UPDATE SET name = src.name"}) {
      const auto error = f.t.QueryError(sql);
      Check(Contains(error, "\"shipped\" in catalog \"ath\"") && Contains(error, "view"),
            string("refused as a view: ") + error);
    }
    Check(f.athena.Submissions().empty(), "view writes submit nothing on either route");
    f.athena.accept_writes = true;
    ExpectUpdateCountStatement(f.athena, "", "", ".csv",
                               MockAthena::QueryResultsJson(0, {{"Count", "bigint", 19, 0}}, {{"Count"}, {"1"}}));
    AnswerCount(f.athena, 1);
    CheckEq(f.t.Scalar("INSERT INTO ath.sales.orders VALUES (9, 'z', 1.00, DATE '2026-01-04')"), "1",
            "a base table accepts a write on either route");
    Check(f.athena.Submissions().size() == 1, "only the base-table write is submitted");
  }
}

FED_TEST(ViewRegistersOnEveryPathIntoTheLazyLoad) {
  {
    ViewFixture f;
    CheckEq(Views(f.t, "sales"), "priced;shipped", "a listing loads the schema and registers the views");
  }
  {
    ViewFixture f;
    CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.shipped"), "2", "binding the view's name loads the schema");
    CheckEq(Views(f.t, "sales"), "priced;shipped", "and it is a view afterwards");
    CheckEq(std::to_string(f.athena.Count("ListTableMetadata")), "1", "from one listing");
  }
  {
    ViewFixture f;
    auto error = f.t.QueryError("SELECT count(*) FROM ath.sales.shippd");
    Check(Contains(error, "shipped"), "the similar-name walk loads the schema and suggests the view: " + error);
    CheckEq(Views(f.t, "sales"), "priced;shipped", "registered as a view by that path");
  }
  {
    ViewFixture f;
    auto error = f.t.QueryError("INSERT INTO ath.sales.shipped VALUES (9, 'z')");
    Check(Contains(error, "view"), "a write's lookup loads the schema and finds the view: " + error);
    CheckEq(std::to_string(f.athena.Count("ListTableMetadata")), "1", "from one listing");
  }
}

FED_TEST(ViewColumnsAreScreenedLikeATables) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  athena.AddView("sales", ViewRow("odd", {{"id", "bigint"}, {"blob", "no_such_hive_type"}}),
                 "SELECT id, name AS blob FROM sales.orders");
  athena.AddView("sales", ViewRow("bare", {}), "SELECT id FROM sales.orders");
  athena.AddView("sales", ViewRow("twice", {{"id", "bigint"}, {"ID", "bigint"}}), "SELECT id, name FROM sales.orders");
  FastPolling(t);
  AttachAthena(t);
  CheckEq(Views(t, "sales"), "bare;odd",
          "a view with a repeated column registers nowhere; one with no column and one with a column the registry "
          "cannot type list, like a table");
  CheckEq(Tables(t, "sales"), "orders", "and none of them as a table");
  CheckEq(DeclaredColumns(t, "odd"), "id:BIGINT;blob:VARCHAR", "the column is declared text, like a table's");
  CheckEq(t.Scalar("SELECT typeof(blob) || ':' || blob FROM ath.sales.odd WHERE id = 2"), "VARCHAR:bob",
          "and read as text");
  CheckEq(t.Described("ath.sales.bare"), "id|BIGINT", "the view without columns takes the engine's, like a table");
  auto error = t.QueryError("SELECT * FROM ath.sales.twice");
  Check(Contains(error, "view \"twice\" in database \"sales\"") &&
            Contains(error, "column \"id\" more than once (also spelled \"ID\")"),
        "the skipped view is refused as a view, naming both spellings: " + error);
}

FED_TEST(MixedSchemaKeepsTablesAndViewsApart) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  athena.AddTable("sales", Row("regions", {{"code", "string"}}, "EXTERNAL_TABLE"), "SELECT 'eu' AS code");
  athena.AddView("sales", ViewRow("shipped", {{"id", "bigint"}, {"name", "string"}}),
                 "SELECT id, name FROM sales.orders WHERE id >= 2");
  athena.AddView("sales", ViewRow("names", {{"name", "string"}}), "SELECT name FROM sales.orders");
  athena.AddView("sales", ViewRow("priced", {{"amount", "decimal(10,2)"}, {"day", "date"}}),
                 "SELECT amount, day FROM sales.orders");
  FastPolling(t);
  AttachAthena(t);
  CheckEq(Tables(t, "sales"), "orders;regions", "tables");
  CheckEq(Views(t, "sales"), "names;priced;shipped", "views");
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.names"), "3", "a view reads");
  CheckEq(Joined(t.Rows("SELECT amount, day FROM ath.sales.priced ORDER BY amount")),
          "10.50|2026-01-01;20.00|2026-01-02;30.25|2026-01-03", "decimal and date columns arrive typed through a view");
  CheckEq(t.Described("ath.sales.priced"), "amount|DECIMAL(10,2);day|DATE", "declared as the listing says");
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.regions"), "1", "a table reads");
}

FED_TEST(CaseCollidingViewAndTableKeepTheFirstSpelling) {
  FedTestDB t;
  MockAthena athena(t);
  athena.AddTable("dupdb", Row("Orders", {{"id", "int"}}, "EXTERNAL_TABLE"), "SELECT 1 AS id");
  athena.databases["AwsDataCatalog"]["dupdb"].push_back(ViewRow("orders", {{"id", "int"}}));
  athena.AddView("dupdb", ViewRow("Shipped", {{"id", "int"}}), "SELECT 2 AS id");
  athena.databases["AwsDataCatalog"]["dupdb"].push_back(Row("shipped", {{"id", "int"}}, "EXTERNAL_TABLE"));
  FastPolling(t);
  t.Query("CALL enable_logging('athena')");
  AttachAthena(t);
  CheckEq(Tables(t, "dupdb"), "Orders", "the table listed first keeps the name");
  CheckEq(Views(t, "dupdb"), "Shipped", "the view listed first keeps the name");
  CheckEq(t.Scalar("SELECT id FROM ath.dupdb.orders"), "1", "the other spelling answers from the surviving table");
  CheckEq(t.Scalar("SELECT id FROM ath.dupdb.shipped"), "2", "and from the surviving view");
  auto logs = LogLines(t, "Athena ATTACH: database 'dupdb' lists");
  Check(
      logs.size() == 2 && AnyContains(logs, "'orders' more than once") && AnyContains(logs, "'shipped' more than once"),
      "both repeats are logged: " + Joined(logs));
}

FED_TEST(ViewsInADatabaseNeedingQuotesAreRegistered) {
  FedTestDB t;
  MockAthena athena(t);
  athena.AddView("sales-eu", ViewRow("shipped", {{"id", "int"}}), "SELECT 1 AS id");
  FastPolling(t);
  AttachAthena(t);
  CheckEq(Views(t, "sales-eu"), "shipped", "the mock registers a view in a database whose name needs quoting");
  CheckEq(t.Scalar("SELECT id FROM ath.\"sales-eu\".shipped"), "1", "and the view answers through the catalog");
}

FED_TEST(OnlyVirtualViewSpellsAView) {
  FedTestDB t;
  MockAthena athena(t);
  athena.AddView("kinds", Row("lower", {{"id", "int"}}, "virtual_view"), "SELECT 1 AS id");
  athena.AddTable("kinds", Row("plain_view", {{"id", "int"}}, "VIEW"), "SELECT 2 AS id");
  athena.AddTable("kinds", Row("managed", {{"id", "int"}}, "MANAGED_TABLE"), "SELECT 3 AS id");
  athena.AddTable("kinds", Row("governed", {{"id", "int"}}, "GOVERNED"), "SELECT 4 AS id");
  athena.AddTable("kinds", Row("untyped", {{"id", "int"}}, ""), "SELECT 5 AS id");
  FastPolling(t);
  AttachAthena(t);
  CheckEq(Views(t, "kinds"), "lower", "VIRTUAL_VIEW in any case is a view");
  CheckEq(Tables(t, "kinds"), "governed;managed;plain_view;untyped",
          "every other TableType, a raw VIEW included, is a table");
}

FED_TEST(ViewBackingNamesDoNotShadowSourceRelations) {
  for (const bool managed : {false, true}) {
    for (bool reverse : {false, true}) {
      FedTestDB t;
      MockAthena athena(t);
      WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, managed);
      athena.AddView("sales", ViewRow("v", {{"id", "int"}}), "SELECT 1 AS id");
      athena.AddTable("sales", Row("__FED_VIEW_v", {{"id", "int"}}, "EXTERNAL_TABLE"), "SELECT 9 AS id");
      athena.AddView("sales", ViewRow("__fed_view_v_1", {{"id", "int"}}), "SELECT 2 AS id");
      athena.AddTable("sales", Row("__fed_view_v_2", {{"id", "int"}}, "EXTERNAL_TABLE"), "SELECT 3 AS id");
      if (reverse) {
        auto &rows = athena.databases["AwsDataCatalog"]["sales"];
        std::reverse(rows.begin(), rows.end());
      }
      FastPolling(t);
      AttachAthena(t);
      CheckEq(Views(t, "sales"), "__fed_view_v_1;v", "both source views remain visible in either listing order");
      CheckEq(Tables(t, "sales"), "__FED_VIEW_v;__fed_view_v_2", "backing names do not hide source tables");
      for (const auto &setting : {"PRAGMA enable_optimizer", "PRAGMA disable_optimizer"}) {
        t.Query(setting);
        CheckEq(t.Scalar("SELECT id FROM ath.sales.v"), "1", "the view reads its own rows");
        CheckEq(t.Scalar("SELECT id FROM ath.sales.__fed_view_v"), "9", "the colliding table reads its own rows");
        CheckEq(t.Scalar("SELECT id FROM ath.sales.__fed_view_v_1"), "2", "a source view can occupy a suffix");
        CheckEq(t.Scalar("SELECT id FROM ath.sales.__fed_view_v_2"), "3", "a source table can occupy another suffix");
      }
    }
  }
}

FED_TEST(SkippedRelationsDoNotResolveToViewBackings) {
  FedTestDB t;
  MockAthena athena(t);
  athena.AddView("sales", ViewRow("v", {{"id", "int"}}), "SELECT 1 AS id");
  athena.AddTable("sales", Row("__fed_view_v", {{"id", "int"}, {"ID", "int"}}, "EXTERNAL_TABLE"), "SELECT 9 AS id");
  FastPolling(t);
  AttachAthena(t);
  t.Query("PRAGMA disable_optimizer");
  CheckEq(t.Scalar("SELECT id FROM ath.sales.v"), "1", "the usable view still reads");
  const auto error = t.QueryError("SELECT id FROM ath.sales.__fed_view_v");
  Check(Contains(error, "column \"id\" more than once (also spelled \"ID\")"),
        "the skipped relation cannot return another relation's rows and its refusal names both spellings: " + error);
  CheckEq(Views(t, "sales"), "v", "only the usable source view is visible");
  CheckEq(Tables(t, "sales"), "", "no backing table is visible");
}

FED_TEST(ViewTimestampDeclarationsFollowTheEngine) {
  for (const bool managed : {false, true}) {
    CheckNoThrow(
        [&] {
          FedTestDB t;
          MockAthena athena(t);
          WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, managed);
          athena.AddView("times", ViewRow("events", {{"modstamp", "timestamp"}, {"created", "timestamp"}}),
                         "SELECT TIMESTAMPTZ '2024-01-02 03:04:05+00' AS modstamp, "
                         "TIMESTAMP '2024-01-02 03:04:05' AS created");
          FastPolling(t);
          AttachAthena(t);
          NoPushdown(t);
          CheckEq(Views(t, "times"), "events", "the timestamp view lists without a query");
          Check(athena.Submissions().empty(), "listing the view does not query it");
          CheckEq(t.Described("ath.times.events"), "modstamp|TIMESTAMP WITH TIME ZONE;created|TIMESTAMP",
                  "the view adopts the timestamp type reported by the engine");
          CheckEq(Joined(t.Rows("SELECT typeof(modstamp), epoch(modstamp), created FROM ath.times.events")),
                  "TIMESTAMP WITH TIME ZONE|1704164645.0|2024-01-02 03:04:05", "the view keeps the instant");
        },
        string(managed ? "Arrow" : "CSV"));
  }
}

namespace {

struct ColumnlessViewFixture : ViewFixture {
  ColumnlessViewFixture() {
    athena.AddView("sales", ViewRow("recent", {}), "SELECT id, name FROM sales.orders WHERE id >= 2");
  }
};

}

FED_TEST(ViewListedWithoutColumnsIsDeclaredFromTheEngine) {
  ColumnlessViewFixture f;
  NoPushdown(f.t);
  CheckEq(Views(f.t, "sales"), "priced;recent;shipped", "a view Glue lists without columns is listed");
  CheckEq(f.t.Described("ath.sales.recent"), "id|BIGINT;name|VARCHAR",
          "DESCRIBE declares the columns the engine reads");
  CheckEq(Joined(f.t.Rows("SELECT * FROM ath.sales.recent ORDER BY id")), "2|bob;3|cy", "and the view reads");
  Check(f.athena.MetadataQueryCount() == 1, "through one metadata query: " + SubmittedQueries(f.athena));
  Pushdown(f.t);
  CheckEq(Joined(f.t.Rows("SELECT name FROM ath.sales.recent ORDER BY id DESC")), "cy;bob",
          "a pushed statement reads it");
  Check(f.athena.Submissions().size() == 3 && f.athena.MetadataQueryCount() == 1,
        "planned from the declared columns, with no further metadata query: " + SubmittedQueries(f.athena));
}

FED_TEST(ViewListedWithoutColumnsIsDeclaredByItsFirstPushedStatement) {
  ColumnlessViewFixture f;
  CheckEq(Joined(f.t.Rows("SELECT name FROM ath.sales.recent ORDER BY id DESC")), "cy;bob",
          "a pushed statement over a view no statement has bound reads it");
  Check(f.athena.Submissions().size() == 2 && f.athena.MetadataQueryCount() == 1,
        "one metadata query declared the view's columns, then the statement itself was pushed: " +
            SubmittedQueries(f.athena));
  CheckEq(Joined(f.t.Rows("SELECT * FROM ath.sales.recent")), "2|bob;3|cy", "and a pushed SELECT * reads");
  Check(f.athena.Submissions().size() == 3 && f.athena.MetadataQueryCount() == 1,
        "planned from the declared columns: " + SubmittedQueries(f.athena));
  CheckEq(f.t.Described("ath.sales.recent"), "id|BIGINT;name|VARCHAR", "DESCRIBE answers the declared columns");
}

string ColumnCount(FedTestDB &t, const string &table) {
  return t.Scalar("SELECT count(*) FROM duckdb_columns() WHERE database_name = 'ath' AND table_name = '" + table + "'");
}

FED_TEST(ViewListedWithoutColumnsIsDeclaredByAColumnListing) {
  ColumnlessViewFixture f;
  CheckEq(ColumnCount(f.t, "recent"), "2",
          "listing the columns of a view binds it, so the listing shows the engine's columns");
  Check(f.athena.MetadataQueryCount() == 1, "through one metadata query: " + SubmittedQueries(f.athena));
  CheckEq(ColumnCount(f.t, "recent"), "2", "a second listing reuses the bound view");
  Check(f.athena.MetadataQueryCount() == 1, "with no further query: " + SubmittedQueries(f.athena));
  f.athena.AddView("sales", ViewRow("locked", {}), "SELECT id FROM sales.orders");
  f.t.Query("DETACH ath");
  AttachAthena(f.t);
  f.athena.force_state = "FAILED";
  f.athena.force_reason = "PERMISSION_ERROR: the caller may not read sales.locked";
  ColumnCount(f.t, "locked");
  ColumnCount(f.t, "locked");
  idx_t asked = 0;
  for (const auto &submission : f.athena.Submissions()) {
    asked += Contains(submission.query, "locked") ? 1 : 0;
  }
  CheckEq(std::to_string(asked), "2",
          "a view the engine cannot describe is asked again by every column listing: " + SubmittedQueries(f.athena));
  const auto error = f.t.QueryError("SELECT * FROM ath.sales.locked");
  Check(Contains(error, "view \"locked\"") && Contains(error, "listed no columns") &&
            Contains(error, "may not read sales.locked"),
        "a read of that view fails naming the view and quoting the engine: " + error);
}

FED_TEST(ViewEngineDeclaredFallbackKeepsTextSemanticsWithPushdown) {
  AttachedWorkGroup f(false);
  f.athena.AddTable("sales", Table("nested_base", {{"li", "array"}}), "SELECT [1,2]::INTEGER[] AS li");
  f.athena.AddTable("sales", Table("__fed_view_nested_view", {{"id", "int"}}), "SELECT 1 AS id");
  auto view = Table("nested_view", {});
  view.table_type = "VIRTUAL_VIEW";
  f.athena.AddView("sales", view, "SELECT li FROM sales.nested_base");
  NoPushdown(f.t);
  CheckEq(f.t.Described("ath.sales.nested_view"), "li|VARCHAR", "the unsupported view column is declared as text");
  CheckEq(f.t.Scalar("SELECT length(li) FROM ath.sales.nested_view"), "6", "a local expression reads its text value");
  Pushdown(f.t);
  CheckEq(f.t.Scalar("SELECT length(li) FROM ath.sales.nested_view"), "6",
          "a pushed view expression reads the same text");
  Check(Contains(f.athena.LastQuery(), "CAST(li AS VARCHAR)"),
        "the suffixed backing entry preserves the text projection");
  CheckEq(f.t.Scalar("SELECT typeof(li) FROM ath.sales.nested_view"), "VARCHAR",
          "the engine sees the declared text type");
}
