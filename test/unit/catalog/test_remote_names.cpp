// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <algorithm>
#include <utility>

#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/literal.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/query_node/merge_query_node.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/query_node/update_query_node.hpp"
#include "duckdb/parser/statement/delete_statement.hpp"
#include "duckdb/parser/statement/insert_statement.hpp"
#include "duckdb/parser/statement/merge_into_statement.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/statement/update_statement.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include "engine/catalog.hpp"
#include "engine/engine_compat.hpp"
#include "engine/remote_names.hpp"
#include "test_source.hpp"
#include "unit.hpp"

using namespace fedtest;
using duckdb::FederationCatalog;
using duckdb::FederationSchemaOrigin;
using std::string;
using std::vector;

namespace {

struct Origin {
  string schema;
  string remote_catalog;
  string remote_database;
};

void OriginsWorld(TestWorld &world, vector<Origin> origins) {
  world.discover = [origins](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                             duckdb::optional_ptr<duckdb::ClientContext>) {
    catalog.GetOrCreateSchema(state, DEFAULT_SCHEMA);
    for (const auto &origin : origins) {
      catalog.GetOrCreateSchema(state, origin.schema);
      state.schema_origins[origin.schema] = FederationSchemaOrigin{origin.remote_catalog, origin.remote_database};
      if (std::find(state.remote_catalogs.begin(), state.remote_catalogs.end(), origin.remote_catalog) ==
          state.remote_catalogs.end()) {
        state.remote_catalogs.push_back(origin.remote_catalog);
      }
    }
  };
}

string SplitWriteWithContext(FedTestDB &t, const string &sql) {
  string out;
  t.InTransaction([&](duckdb::ClientContext &context) {
    auto &catalog = GetFedCatalog(context, "c");
    auto parser = duckdb::FederationBuiltinParser();
    parser.ParseQuery(sql);
    auto &statement = *parser.statements[0];
    duckdb::QueryNode *node = nullptr;
    if (statement.type == duckdb::StatementType::DELETE_STATEMENT) {
      node = statement.Cast<duckdb::DeleteStatement>().node.get();
    } else {
      node = statement.Cast<duckdb::InsertStatement>().node.get();
    }
    duckdb::SplitRemoteCatalogNames(catalog, *node, &context);
    out = node->ToString();
  });
  return out;
}

string SplitAndRender(FedTestDB &t, const string &sql) {
  string out;
  t.InTransaction([&](duckdb::ClientContext &context) {
    auto &catalog = GetFedCatalog(context, "c");
    auto parser = duckdb::FederationBuiltinParser();
    parser.ParseQuery(sql);
    auto &statement = *parser.statements[0];
    switch (statement.type) {
      case duckdb::StatementType::SELECT_STATEMENT:
        duckdb::SplitRemoteCatalogNames(catalog, *statement.Cast<duckdb::SelectStatement>().node, nullptr, false);
        break;
      case duckdb::StatementType::INSERT_STATEMENT:
        duckdb::SplitRemoteCatalogNames(catalog, *statement.Cast<duckdb::InsertStatement>().node);
        break;
      case duckdb::StatementType::UPDATE_STATEMENT:
        duckdb::SplitRemoteCatalogNames(catalog, *statement.Cast<duckdb::UpdateStatement>().node);
        break;
      case duckdb::StatementType::DELETE_STATEMENT:
        duckdb::SplitRemoteCatalogNames(catalog, *statement.Cast<duckdb::DeleteStatement>().node);
        break;
      case duckdb::StatementType::MERGE_INTO_STATEMENT:
        duckdb::SplitRemoteCatalogNames(catalog, *statement.Cast<duckdb::MergeIntoStatement>().node);
        break;
      default:
        duckdb::SplitRemoteCatalogNames(catalog, statement);
        break;
    }
    out = statement.ToString();
  });
  return out;
}

const char *kTour = "s3tablescatalog/mybucket.tour";
const string kQuotedTour = "\"s3tablescatalog/mybucket.tour\"";

struct TourWorld {
  FedTestDB t;
  TestWorld world;

  TourWorld() {
    OriginsWorld(world, {{kTour, "s3tablescatalog/mybucket", "tour"}});
    AttachTest(t);
  }
};

const vector<std::pair<string, string>> kCompoundQualifiedColumns = {
    {"a table owned in the same scope", "SELECT " + kQuotedTour + ".orders.id FROM " + kQuotedTour + ".orders"},
    {"an UPDATE qualified by its own table",
     "UPDATE " + kQuotedTour + ".orders SET id = 1 WHERE " + kQuotedTour + ".orders.id = 2"},
    {"a CTAS body",
     "CREATE TABLE c.sales.copy AS SELECT " + kQuotedTour + ".orders.id FROM " + kQuotedTour + ".orders"},
    {"the same table owned in two scopes",
     "SELECT (SELECT " + kQuotedTour + ".orders.id FROM " + kQuotedTour + ".orders) FROM " + kQuotedTour + ".orders"},
    {"a correlated reference to a table owned by the outer scope", "SELECT (SELECT max(o.id) FROM " + kQuotedTour +
                                                                       ".orders o WHERE o.id = " + kQuotedTour +
                                                                       ".orders.id) FROM " + kQuotedTour + ".orders"},
    {"a table bound under an alias", "SELECT " + kQuotedTour + ".orders.id FROM " + kQuotedTour + ".orders AS o"},
    {"a table that is not in the statement", "SELECT " + kQuotedTour + ".other.id FROM " + kQuotedTour + ".orders"},
    {"a column the engine would read as a struct path",
     "SELECT " + kQuotedTour + ".nested_only.id FROM " + kQuotedTour + ".nested_only"},
    {"an owner that is only in an unrelated subquery",
     "SELECT " + kQuotedTour + ".orders.id FROM sales.people WHERE EXISTS (SELECT 1 FROM " + kQuotedTour + ".orders)"},
    {"an unaliased derived table, which the engine names unnamed_subquery",
     "SELECT (SELECT " + kQuotedTour + ".unnamed_subquery.id FROM (SELECT 22 AS id)) FROM " + kQuotedTour +
         ".unnamed_subquery"},
    {"a same-scope alias spelled like the schema", "SELECT " + kQuotedTour + ".orders.id FROM " + kQuotedTour +
                                                       ".orders CROSS JOIN (SELECT {'id': 22} AS orders) AS " +
                                                       kQuotedTour},
    {"an inner alias equal to the table name",
     "SELECT (SELECT " + kQuotedTour + ".orders.id FROM (SELECT 22 AS id) AS orders) FROM " + kQuotedTour + ".orders"},
    {"an outer alias spelled like the schema", "SELECT (SELECT " + kQuotedTour + ".orders.id FROM " + kQuotedTour +
                                                   ".orders) FROM (SELECT {'id': 22} AS orders) AS " + kQuotedTour},
    {"another table with the same bare name in an inner scope",
     "SELECT (SELECT 1 FROM sales.orders) FROM " + kQuotedTour + ".orders WHERE " + kQuotedTour + ".orders.id = 1"},
    {"a column alias equal to the table name",
     "SELECT (SELECT 22 AS orders) FROM " + kQuotedTour + ".orders WHERE " + kQuotedTour + ".orders.id = 1"},
    {"a set operation's own ORDER BY", "SELECT id FROM " + kQuotedTour + ".orders UNION ALL SELECT id FROM " +
                                           kQuotedTour + ".orders ORDER BY " + kQuotedTour + ".orders.id"},
    {"a view body", "CREATE VIEW c.sales.v AS SELECT " + kQuotedTour + ".orders.id FROM " + kQuotedTour + ".orders"},
    {"a DELETE qualified by its own table",
     "DELETE FROM " + kQuotedTour + ".orders WHERE " + kQuotedTour + ".orders.id = 2"},
    {"a MERGE condition qualified by the target's schema", "MERGE INTO " + kQuotedTour +
                                                               ".orders USING (SELECT 1 AS id) AS s ON " + kQuotedTour +
                                                               ".orders.id = s.id WHEN MATCHED THEN DELETE"},
};

}

FED_TEST(RemoteNamesBaseTableSplit) {
  FedTestDB t;
  TestWorld world;
  OriginsWorld(world, {{kTour, "s3tablescatalog/mybucket", "tour"}});
  AttachTest(t);
  auto out = SplitAndRender(t, "SELECT * FROM \"s3tablescatalog/mybucket.tour\".orders");
  Check(Contains(out, "\"s3tablescatalog/mybucket\".tour.orders"),
        "the compound schema becomes a three-part remote name: " + out);
  Check(!Contains(out, "\"s3tablescatalog/mybucket.tour\""), "the compound schema name is gone: " + out);
}

FED_TEST(RemoteNamesColumnRefQualifiedByACompoundSchemaIsRefused) {
  FedTestDB t;
  TestWorld world;
  OriginsWorld(world, {{kTour, "s3tablescatalog/mybucket", "tour"}});
  AttachTest(t);
  CheckThrows(
      [&] {
        SplitAndRender(
            t, "SELECT \"s3tablescatalog/mybucket.tour\".orders.id FROM \"s3tablescatalog/mybucket.tour\".orders");
      },
      "Give the table an alias",
      "a column qualified by the compound schema is refused before anything is shipped, the engine resolves no "
      "four-part column name there and a shorter name could bind elsewhere");
  auto out = SplitAndRender(t, "SELECT o.id FROM \"s3tablescatalog/mybucket.tour\".orders AS o");
  Check(Contains(out, "SELECT o.id FROM \"s3tablescatalog/mybucket\".tour.orders AS o"),
        "the alias form ships as written with the table split: " + out);
}

FED_TEST(RemoteNamesJoinSplitsBoth) {
  FedTestDB t;
  TestWorld world;
  OriginsWorld(world, {{"s3tablescatalog/a.d1", "s3tablescatalog/a", "d1"},
                       {"s3tablescatalog/b.d2", "s3tablescatalog/b", "d2"}});
  AttachTest(t);
  auto out = SplitAndRender(t,
                            "SELECT * FROM \"s3tablescatalog/a.d1\".orders o JOIN \"s3tablescatalog/b.d2\".customers c "
                            "ON o.id = c.id");
  Check(Contains(out, "\"s3tablescatalog/a\".d1.orders") && Contains(out, "\"s3tablescatalog/b\".d2.customers"),
        "a join between two non-default catalogs splits both names: " + out);
}

FED_TEST(RemoteNamesSubqueryAndScalarSubquery) {
  FedTestDB t;
  TestWorld world;
  OriginsWorld(world, {{kTour, "s3tablescatalog/mybucket", "tour"}});
  AttachTest(t);
  auto from_subquery = SplitAndRender(t, "SELECT * FROM (SELECT id FROM \"s3tablescatalog/mybucket.tour\".orders) s");
  Check(Contains(from_subquery, "\"s3tablescatalog/mybucket\".tour.orders"),
        "a FROM subquery splits: " + from_subquery);
  auto scalar = SplitAndRender(t, "SELECT 1 WHERE 1 IN (SELECT id FROM \"s3tablescatalog/mybucket.tour\".orders)");
  Check(Contains(scalar, "\"s3tablescatalog/mybucket\".tour.orders"), "a scalar subquery expression splits: " + scalar);
}

FED_TEST(RemoteNamesCteAndSetOperation) {
  FedTestDB t;
  TestWorld world;
  OriginsWorld(world, {{kTour, "s3tablescatalog/mybucket", "tour"}});
  AttachTest(t);
  auto cte = SplitAndRender(t, "WITH x AS (SELECT id FROM \"s3tablescatalog/mybucket.tour\".orders) SELECT * FROM x");
  Check(Contains(cte, "\"s3tablescatalog/mybucket\".tour.orders"), "a CTE body splits: " + cte);
  auto setop = SplitAndRender(t,
                              "SELECT id FROM \"s3tablescatalog/mybucket.tour\".orders UNION ALL "
                              "SELECT id FROM \"s3tablescatalog/mybucket.tour\".orders");
  Check(Contains(setop, "\"s3tablescatalog/mybucket\".tour.orders"), "both arms of a set operation split: " + setop);
}

FED_TEST(RemoteNamesSetOperationModifierSplit) {
  FedTestDB t;
  TestWorld world;
  OriginsWorld(world, {{kTour, "s3tablescatalog/mybucket", "tour"}});
  AttachTest(t);
  auto out = SplitAndRender(t,
                            "SELECT id FROM \"s3tablescatalog/mybucket.tour\".orders UNION ALL "
                            "SELECT id FROM \"s3tablescatalog/mybucket.tour\".orders ORDER BY id");
  Check(!Contains(out, "\"s3tablescatalog/mybucket.tour\"") && Contains(out, "ORDER BY id"),
        "both sides of the set operation split and the result-column ORDER BY stays: " + out);
}

FED_TEST(RemoteNamesSelectNodeClauses) {
  FedTestDB t;
  TestWorld world;
  OriginsWorld(world, {{kTour, "s3tablescatalog/mybucket", "tour"}});
  AttachTest(t);
  auto out = SplitAndRender(t,
                            "SELECT o.id FROM \"s3tablescatalog/mybucket.tour\".orders o "
                            "WHERE o.id > 0 GROUP BY o.id HAVING o.id > 0 "
                            "QUALIFY row_number() OVER (ORDER BY o.id) = 1 ORDER BY o.id");
  Check(Contains(out, "FROM \"s3tablescatalog/mybucket\".tour.orders AS o") && !Contains(out, "tour\".orders"),
        "the table splits and the alias-qualified columns in every clause stay as written: " + out);
  CheckThrows(
      [&] {
        SplitAndRender(t,
                       "SELECT id FROM \"s3tablescatalog/mybucket.tour\".orders WHERE "
                       "\"s3tablescatalog/mybucket.tour\".orders.id > 0");
      },
      "Give the table an alias", "a compound-qualified column in any clause is refused");
}

FED_TEST(RemoteNamesTableFunctionArgumentSplit) {
  FedTestDB t;
  TestWorld world;
  OriginsWorld(world, {{kTour, "s3tablescatalog/mybucket", "tour"}});
  AttachTest(t);
  auto out = SplitAndRender(t, "SELECT * FROM unnest((SELECT list(id) FROM \"s3tablescatalog/mybucket.tour\".orders))");
  Check(Contains(out, "\"s3tablescatalog/mybucket\".tour.orders"),
        "a table function's subquery argument splits: " + out);
}

FED_TEST(RemoteNamesNoOpWhenSingleCatalog) {
  FedTestDB t;
  TestWorld world;
  world.discover = [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                      duckdb::optional_ptr<duckdb::ClientContext>) {
    catalog.GetOrCreateSchema(state, DEFAULT_SCHEMA);
    catalog.GetOrCreateSchema(state, "sales");
  };
  AttachTest(t);
  const string sql = "SELECT * FROM sales.orders WHERE id > 0";
  auto out = SplitAndRender(t, sql);
  string baseline;
  {
    auto parser = duckdb::FederationBuiltinParser();
    parser.ParseQuery(sql);
    baseline = parser.statements[0]->Cast<duckdb::SelectStatement>().node->ToString();
  }
  CheckEq(out, baseline, "a catalog that reaches one remote catalog is left byte for byte unchanged");
}

FED_TEST(RemoteNamesPlainSchemaUntouchedAlongsideCompound) {
  FedTestDB t;
  TestWorld world;
  OriginsWorld(world, {{kTour, "s3tablescatalog/mybucket", "tour"}});
  AttachTest(t);
  auto out = SplitAndRender(t, "SELECT * FROM sales.orders");
  Check(Contains(out, "sales.orders") && !Contains(out, "\"s3tablescatalog"),
        "a schema with no origin stays the plain two-part name it always had: " + out);
}

FED_TEST(RemoteNamesPlainSchemaQualifiedWhenTheSourceAsks) {
  FedTestDB t;
  TestWorld world;
  world.discover = [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                      duckdb::optional_ptr<duckdb::ClientContext>) {
    catalog.GetOrCreateSchema(state, DEFAULT_SCHEMA);
    catalog.GetOrCreateSchema(state, "sales");
    catalog.GetOrCreateSchema(state, kTour);
    state.schema_origins[kTour] = FederationSchemaOrigin{"s3tablescatalog/mybucket", "tour"};
  };
  world.plain_schema_catalog = "AwsDataCatalog";
  AttachTest(t);
  auto out = SplitAndRender(t,
                            "SELECT sales.orders.id, alias.orders.id FROM sales.orders JOIN "
                            "\"s3tablescatalog/mybucket.tour\".orders alias ON alias.id = sales.orders.id");
  Check(Contains(out, "AwsDataCatalog.sales.orders INNER JOIN"),
        "a plain schema is qualified with the catalog the context no longer names: " + out);
  Check(Contains(out, "SELECT sales.orders.id") && !Contains(out, "AwsDataCatalog.sales.orders.id"),
        "a column reference down to that schema stays as written, the remote matches it to the qualified relation: " +
            out);
  Check(Contains(out, "\"s3tablescatalog/mybucket\".tour.orders") && Contains(out, "alias.orders.id"),
        "the compound schema still splits and an alias is not a schema: " + out);
  t.Query("ATTACH ':memory:' AS AwsDataCatalog");
  t.Query("CREATE SCHEMA AwsDataCatalog.sales");
  t.Query("CREATE TABLE AwsDataCatalog.sales.orders AS SELECT 7 AS id");
  t.Query("ATTACH ':memory:' AS \"s3tablescatalog/mybucket\"");
  t.Query("CREATE SCHEMA \"s3tablescatalog/mybucket\".tour");
  t.Query("CREATE TABLE \"s3tablescatalog/mybucket\".tour.orders AS SELECT 7 AS id, {'id': 7} AS orders");
  CheckEq(t.Scalar(out), "7",
          "a DuckDB engine binds the rendered fragment: the plain column reference matches the three-part relation");
}

FED_TEST(RemoteNamesPlainSchemaQualifiedWithoutAnyCompoundSchema) {
  FedTestDB t;
  TestWorld world;
  world.discover = [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                      duckdb::optional_ptr<duckdb::ClientContext>) {
    catalog.GetOrCreateSchema(state, DEFAULT_SCHEMA);
    catalog.GetOrCreateSchema(state, "sales");
  };
  world.plain_schema_catalog = "AwsDataCatalog";
  AttachTest(t);
  auto out = SplitAndRender(t, "SELECT * FROM sales.orders");
  Check(Contains(out, "AwsDataCatalog.sales.orders"),
        "the source's plain-schema catalog qualifies the name even with no compound schema registered: " + out);
}

FED_TEST(RemoteNamesAlreadyThreePartLeftAlone) {
  FedTestDB t;
  TestWorld world;
  OriginsWorld(world, {{kTour, "s3tablescatalog/mybucket", "tour"}});
  AttachTest(t);
  auto out = SplitAndRender(t, "SELECT * FROM other.\"s3tablescatalog/mybucket.tour\".orders");
  Check(Contains(out, "other.\"s3tablescatalog/mybucket.tour\".orders"),
        "an already-three-part name is untouched: " + out);
}

FED_TEST(RemoteNamesAreDataNotSql) {
  FedTestDB t;
  TestWorld world;

  OriginsWorld(world, {{"weird", "ca\"t`one", "d.b\"two"}});
  AttachTest(t);
  auto out = SplitAndRender(t, "SELECT * FROM weird.orders");
  Check(Contains(out, "\"ca\"\"t`one\""),
        "a quote/backtick catalog name is emitted as a doubled-quote identifier: " + out);
  Check(Contains(out, "\"d.b\"\"two\""), "a dotted/quoted database name is emitted as one quoted identifier: " + out);
  Check(!Contains(out, "ca\"t`one."), "the catalog name never appears unescaped before a dot: " + out);
}

FED_TEST(RemoteNamesColumnRefTooShortIgnored) {
  FedTestDB t;
  TestWorld world;
  OriginsWorld(world, {{kTour, "s3tablescatalog/mybucket", "tour"}});
  AttachTest(t);
  auto out = SplitAndRender(t, "SELECT orders.id, notours.orders.id FROM sales.orders");
  Check(Contains(out, "orders.id") && Contains(out, "notours.orders.id"),
        "short and non-matching column references are left as they were: " + out);
}

FED_TEST(RemoteNamesRecursiveCteSplit) {
  FedTestDB t;
  TestWorld world;
  OriginsWorld(world, {{kTour, "s3tablescatalog/mybucket", "tour"}});
  AttachTest(t);
  auto out = SplitAndRender(t,
                            "WITH RECURSIVE r(id) AS (SELECT id FROM \"s3tablescatalog/mybucket.tour\".orders "
                            "UNION ALL SELECT id + 1 FROM r WHERE id < 3) SELECT * FROM r");
  Check(Contains(out, "\"s3tablescatalog/mybucket\".tour.orders"), "the base term of a recursive CTE splits: " + out);
  Check(!Contains(out, "\"s3tablescatalog/mybucket.tour\""), "no compound schema name survives: " + out);
}

FED_TEST(RemoteNamesValuesScalarSubquerySplit) {
  FedTestDB t;
  TestWorld world;
  OriginsWorld(world, {{kTour, "s3tablescatalog/mybucket", "tour"}});
  AttachTest(t);
  auto out =
      SplitAndRender(t, "SELECT x FROM (VALUES ((SELECT id FROM \"s3tablescatalog/mybucket.tour\".orders))) v(x)");
  Check(Contains(out, "\"s3tablescatalog/mybucket\".tour.orders"),
        "a scalar subquery inside a VALUES row splits: " + out);
}

namespace {

const char *kThreePart = "\"s3tablescatalog/mybucket\".tour.";

void CheckSplit(const string &out, const vector<string> &remote_names, const string &what) {
  for (const auto &name : remote_names) {
    Check(Contains(out, kThreePart + name), what + " names " + name + " in three parts: " + out);
  }
  Check(!Contains(out, kTour), what + " carries no compound schema name: " + out);
}

}

FED_TEST(RemoteNamesInferredSchemaTablesSplitAndColumnsNeedAnAlias) {
  FedTestDB t;
  TestWorld world;
  OriginsWorld(world, {{kTour, "s3tablescatalog/mybucket", "tour"}});
  AttachTest(t);
  const string newns = "\"s3tablescatalog/mybucket.newns\".";
  const string three = "\"s3tablescatalog/mybucket\".newns.";
  CheckThrows([&] { SplitAndRender(t, "SELECT " + newns + "orders.id FROM " + newns + "orders"); },
              "Give the table an alias",
              "a read qualifying a column by a namespace the catalog has not listed is refused");
  CheckThrows([&] { SplitAndRender(t, "UPDATE " + newns + "orders SET id = 1 WHERE " + newns + "orders.id = 2"); },
              "Give the table an alias", "a write doing the same is refused");
  CheckThrows(
      [&] {
        SplitAndRender(t, "CREATE VIEW " + newns + "v AS SELECT " + newns + "orders.id FROM " + newns + "orders");
      },
      "Give the table an alias", "a view body doing the same is refused");
  auto out = SplitAndRender(t, "SELECT o.id FROM " + newns + "orders AS o");
  Check(Contains(out, "SELECT o.id FROM " + three + "orders AS o"),
        "a read over such a namespace splits the table and keeps the alias-qualified column: " + out);
  out = SplitAndRender(t, "UPDATE " + newns + "orders AS o SET id = 1 WHERE o.id = 2");
  Check(Contains(out, three + "orders AS o") && Contains(out, "WHERE (o.id = 2)"),
        "a write over such a namespace does the same through the alias: " + out);
  out = SplitAndRender(t, "CREATE VIEW " + newns + "v AS SELECT o.id FROM " + newns + "orders AS o");
  Check(Contains(out, "CREATE VIEW " + three + "v AS SELECT o.id FROM " + three + "orders AS o"),
        "a view body over such a namespace does the same through the alias: " + out);
  out = SplitAndRender(t, "SELECT \"s3tablescatalog/mybucket.a.b\".payload.x FROM \"" + string(kTour) +
                              "\".orders AS \"s3tablescatalog/mybucket.a.b\"");
  Check(Contains(out, "\"s3tablescatalog/mybucket.a.b\".payload.x"),
        "an alias spelled with a dotted remainder is left alone rather than refused: " + out);
}

FED_TEST(RemoteNamesRefuseACompoundQualifierNoTableOwns) {
  FedTestDB t;
  TestWorld world;
  OriginsWorld(world, {{kTour, "s3tablescatalog/mybucket", "tour"}});
  AttachTest(t);
  const vector<std::pair<string, string>> cases = {
      {"an alias spelled like an inferred schema",
       "SELECT \"s3tablescatalog/mybucket.newns\".payload.x FROM (SELECT {'x': 11} AS payload) AS "
       "\"s3tablescatalog/mybucket.newns\" CROSS JOIN (SELECT 22 AS x) AS payload"},
      {"an alias spelled like a registered schema",
       "SELECT \"s3tablescatalog/mybucket.tour\".payload.x FROM (SELECT {'x': 11} AS payload) AS "
       "\"s3tablescatalog/mybucket.tour\" CROSS JOIN (SELECT 22 AS x) AS payload"},
      {"a struct column spelled like a schema",
       "SELECT \"s3tablescatalog/mybucket.newns\".nested.x FROM (SELECT {'nested': {'x': 11}} AS "
       "\"s3tablescatalog/mybucket.newns\") AS a CROSS JOIN (SELECT 22 AS x) AS nested"},
  };
  for (const auto &c : cases) {
    CheckEq(t.Scalar(c.second), "11", c.first + " answers 11 natively");
    CheckThrows([&] { SplitAndRender(t, c.second); }, "Give the table an alias",
                c.first + " is refused rather than shortened into another name");
    CheckThrows([&] { SplitAndRender(t, "CREATE VIEW c.sales.v AS " + c.second); }, "Give the table an alias",
                c.first + " is refused inside a view body too");
  }
}

FED_TEST(RemoteNamesShipAliasQualifiedColumnsAsWritten) {
  TourWorld w;
  auto &t = w.t;
  auto out = SplitAndRender(t, "SELECT o.id, o.name FROM " + kQuotedTour + ".orders AS o WHERE o.id = 1");
  Check(Contains(out, "SELECT o.id, o.\"name\" FROM \"s3tablescatalog/mybucket\".tour.orders AS o WHERE (o.id = 1)"),
        "the supported spelling, an alias and alias-qualified columns, ships as written: " + out);
  out = SplitAndRender(t, "UPDATE " + kQuotedTour + ".orders AS o SET id = 1 WHERE o.id = 2");
  Check(Contains(out, "\"s3tablescatalog/mybucket\".tour.orders AS o") && Contains(out, "WHERE (o.id = 2)"),
        "an aliased UPDATE target ships with alias-qualified columns: " + out);
  out = SplitAndRender(t, "CREATE TABLE c.sales.copy AS SELECT o.id FROM " + kQuotedTour + ".orders AS o");
  Check(Contains(out, "SELECT o.id FROM \"s3tablescatalog/mybucket\".tour.orders AS o"),
        "a CTAS body with the alias form ships: " + out);
  out = SplitAndRender(t, "SELECT (SELECT max(i.id) FROM " + kQuotedTour + ".orders i WHERE i.id = o.id) FROM " +
                              kQuotedTour + ".orders o");
  Check(Contains(out, "max(i.id)") && Contains(out, "= o.id)"), "correlated alias-qualified references stay: " + out);
}

FED_TEST(RemoteNamesRefuseEveryCompoundQualifiedColumn) {
  TourWorld w;
  for (const auto &c : kCompoundQualifiedColumns) {
    CheckThrows([&] { SplitAndRender(w.t, c.second); }, "Give the table an alias",
                c.first + " is refused before anything is shipped");
  }
}

FED_TEST(RemoteNamesStarModifiersQualifiedByACompoundSchemaAreRefused) {
  FedTestDB t;
  TestWorld world;
  OriginsWorld(world, {{kTour, "s3tablescatalog/mybucket", "tour"}});
  AttachTest(t);
  const string tour = "\"s3tablescatalog/mybucket.tour\"";
  const string three = "\"s3tablescatalog/mybucket\".tour";
  for (const string &sql :
       {"SELECT * EXCLUDE (" + tour + ".orders.id) FROM " + tour + ".orders",
        "SELECT * RENAME (" + tour + ".orders.id AS renamed) FROM " + tour + ".orders",
        "SELECT * EXCLUDE (c." + tour + ".orders.id) FROM c." + tour + ".orders",
        "CREATE VIEW c.sales.v AS SELECT * RENAME (" + tour + ".orders.id AS renamed) FROM " + tour + ".orders"}) {
    CheckThrows([&] { SplitAndRender(t, sql); }, "Give the table an alias",
                "a STAR modifier naming a column through the compound schema is refused: " + sql);
  }
  auto out = SplitAndRender(t, "SELECT * EXCLUDE (o.id) FROM " + tour + ".orders AS o");
  Check(Contains(out, "EXCLUDE (o.id)") && Contains(out, three + ".orders AS o"),
        "an alias-qualified EXCLUDE stays and the table splits: " + out);
  out = SplitAndRender(t, "SELECT * RENAME (o.id AS renamed) FROM " + tour + ".orders AS o");
  Check(Contains(out, "RENAME (o.id AS renamed)") && Contains(out, three + ".orders AS o"),
        "an alias-qualified RENAME stays and the table splits: " + out);
  out = SplitAndRender(
      t, "SELECT * REPLACE ((SELECT max(id) FROM " + tour + ".staging) AS id) FROM " + tour + ".orders AS o");
  Check(Contains(out, three + ".staging") && Contains(out, three + ".orders AS o"),
        "a REPLACE value is still walked, so its table splits: " + out);
}

FED_TEST(RemoteNamesPivotSourceSplit) {
  FedTestDB t;
  TestWorld world;
  OriginsWorld(world, {{kTour, "s3tablescatalog/mybucket", "tour"}});
  AttachTest(t);
  auto out = SplitAndRender(
      t, "SELECT * FROM (PIVOT \"s3tablescatalog/mybucket.tour\".orders ON kind IN ('a') USING sum(amount))");
  Check(Contains(out, "\"s3tablescatalog/mybucket\".tour.orders"), "the source of a PIVOT splits: " + out);
  Check(!Contains(out, "\"s3tablescatalog/mybucket.tour\""), "no compound schema name survives: " + out);
}

FED_TEST(RemoteNamesTableFunctionSubquerySplit) {
  FedTestDB t;
  TestWorld world;
  OriginsWorld(world, {{kTour, "s3tablescatalog/mybucket", "tour"}});
  AttachTest(t);
  auto function = duckdb::make_uniq<duckdb::TableFunctionRef>();
  function->function = duckdb::make_uniq<duckdb::ConstantExpression>(duckdb::Literal::Integer(1));
  function->subquery = duckdb::FederationParseSelect("SELECT id FROM \"s3tablescatalog/mybucket.tour\".orders");
  duckdb::SelectNode node;
  node.from_table = std::move(function);
  t.InTransaction(
      [&](duckdb::ClientContext &context) { duckdb::SplitRemoteCatalogNames(GetFedCatalog(context, "c"), node); });
  auto out = node.from_table->Cast<duckdb::TableFunctionRef>().subquery->node->ToString();
  Check(Contains(out, "\"s3tablescatalog/mybucket\".tour.orders"), "a table function's subquery input splits: " + out);
}

FED_TEST(RemoteNamesPivotExpressionsQualifiedByACompoundSchemaAreRefused) {
  FedTestDB t;
  TestWorld world;
  OriginsWorld(world, {{kTour, "s3tablescatalog/mybucket", "tour"}});
  AttachTest(t);
  const string tour = "\"s3tablescatalog/mybucket.tour\"";
  for (const string &sql :
       {"CREATE TABLE c.sales.copy AS SELECT * FROM (PIVOT " + tour + ".orders ON kind IN ('a') USING sum(" + tour +
            ".orders.amount))",
        "SELECT * FROM (PIVOT " + tour + ".orders ON " + tour + ".orders.kind IN ('a') USING sum(amount))"}) {
    CheckThrows([&] { SplitAndRender(t, sql); }, "Give the table an alias",
                "a PIVOT aggregate or pivot expression naming a column through the compound schema is refused: " + sql);
  }
  CheckThrows(
      [&] {
        SplitAndRender(t, "CREATE TABLE c.sales.copy AS SELECT * FROM (UNPIVOT " + tour + ".orders ON (" + tour +
                              ".orders.amount) INTO NAME k VALUE v)");
      },
      "Give the table an alias", "an UNPIVOT ON entry naming a column through the compound schema is refused");
  auto out = SplitAndRender(
      t, "CREATE TABLE c.sales.copy AS SELECT * FROM (PIVOT " + tour + ".orders ON kind IN ('a') USING sum(amount))");
  Check(Contains(out, "\"s3tablescatalog/mybucket\".tour.orders") && Contains(out, "sum(amount)"),
        "a PIVOT with bare columns ships with its source split: " + out);
}

FED_TEST(RemoteNamesReadOverADottedDatabaseIsLeftAlone) {
  FedTestDB t;
  TestWorld world;
  OriginsWorld(world, {{kTour, "s3tablescatalog/mybucket", "tour"}});
  AttachTest(t);
  const auto out = SplitAndRender(t, "SELECT id FROM \"s3tablescatalog/mybucket.a.b\".orders");
  Check(Contains(out, "FROM \"s3tablescatalog/mybucket.a.b\".orders"),
        "a read over a namespace whose database half has a dot is left alone rather than refused: " + out);
  CheckThrows([&] { SplitAndRender(t, "UPDATE \"s3tablescatalog/mybucket.a.b\".orders SET id = 1"); },
              "with a dot cannot be split back", "a write over such a namespace is still refused rather than guessed");
  CheckThrows([&] { SplitAndRender(t, "CREATE VIEW \"s3tablescatalog/mybucket.a.b\".v AS SELECT 1 AS id"); },
              "with a dot cannot be split back", "a DDL over such a namespace is still refused rather than guessed");
}

FED_TEST(RemoteNamesCompoundCatalogHalfMatchesCaseInsensitively) {
  FedTestDB t;
  TestWorld world;
  OriginsWorld(world, {{kTour, "s3tablescatalog/mybucket", "tour"}});
  AttachTest(t);
  const auto out = SplitAndRender(t, "SELECT id FROM \"S3TABLESCATALOG/MYBUCKET.newns\".orders");
  Check(Contains(out, "FROM \"s3tablescatalog/mybucket\".newns.orders"),
        "a compound name spelled in another case still splits on the registered catalog: " + out);
}

FED_TEST(RemoteNamesWriteNodesSplit) {
  FedTestDB t;
  TestWorld world;
  OriginsWorld(world, {{kTour, "s3tablescatalog/mybucket", "tour"}});
  AttachTest(t);
  const string tour = "\"s3tablescatalog/mybucket.tour\".";
  CheckSplit(SplitAndRender(t, "INSERT INTO " + tour + "orders SELECT * FROM " + tour + "staging"),
             {"orders", "staging"}, "INSERT ... SELECT");
  CheckSplit(
      SplitAndRender(t, "INSERT INTO " + tour + "orders VALUES (1), ((SELECT max(id) FROM " + tour + "staging))"),
      {"orders", "staging"}, "INSERT ... VALUES with a scalar subquery");
  CheckSplit(SplitAndRender(t, "UPDATE " + tour + "orders AS o SET id = s.id FROM " + tour +
                                   "staging AS s WHERE o.id = (SELECT min(id) FROM " + tour + "other)"),
             {"orders", "staging", "other"}, "UPDATE ... FROM with a subquery in the WHERE");
  CheckSplit(SplitAndRender(t, "DELETE FROM " + tour + "orders AS o USING " + tour + "staging AS s WHERE o.id = s.id"),
             {"orders", "staging"}, "DELETE ... USING");
  CheckSplit(SplitAndRender(t, "INSERT INTO " + tour +
                                   "orders AS o VALUES (1) ON CONFLICT DO UPDATE SET id = (SELECT max(id) FROM " +
                                   tour + "staging) WHERE o.id > 0"),
             {"orders", "staging"}, "INSERT ... ON CONFLICT DO UPDATE with a subquery and an alias-qualified column");
  CheckSplit(
      SplitAndRender(t, "MERGE INTO " + tour + "orders AS o USING " + tour +
                            "staging AS s ON o.id = s.id WHEN MATCHED AND s.id IN (SELECT id FROM " + tour +
                            "other) THEN UPDATE SET id = (SELECT max(id) FROM " + tour +
                            "other) WHEN NOT MATCHED THEN INSERT VALUES ((SELECT count(*) FROM " + tour + "other))"),
      {"orders", "staging", "other"}, "MERGE with subqueries in its condition, SET and INSERT");
}

FED_TEST(RemoteNamesDdlStatementsSplit) {
  FedTestDB t;
  TestWorld world;
  OriginsWorld(world, {{kTour, "s3tablescatalog/mybucket", "tour"}});
  AttachTest(t);
  const string tour = "\"s3tablescatalog/mybucket.tour\".";
  CheckEq(SplitAndRender(t, "CREATE TABLE " + tour + "t (i INTEGER)"),
          "CREATE TABLE \"s3tablescatalog/mybucket\".tour.t(i INTEGER);", "CREATE TABLE");
  CheckSplit(SplitAndRender(t, "CREATE TABLE " + tour + "t2 AS SELECT * FROM " + tour + "orders"), {"t2", "orders"},
             "CREATE TABLE AS");
  CheckSplit(SplitAndRender(t, "CREATE VIEW " + tour + "v AS SELECT id FROM " + tour + "orders"), {"v", "orders"},
             "CREATE VIEW");
  CheckEq(SplitAndRender(t, "DROP TABLE " + tour + "t"), "DROP TABLE \"s3tablescatalog/mybucket\".tour.t;",
          "DROP TABLE");
  CheckEq(SplitAndRender(t, "ALTER TABLE " + tour + "t ADD COLUMN z INTEGER"),
          "ALTER TABLE \"s3tablescatalog/mybucket\".tour.t ADD COLUMN z INTEGER;", "ALTER TABLE");
  CheckEq(SplitAndRender(t, "DROP SCHEMA \"s3tablescatalog/mybucket.tour\""),
          "DROP SCHEMA \"s3tablescatalog/mybucket\".tour;", "DROP SCHEMA of a registered compound schema");
  CheckEq(SplitAndRender(t, "CREATE SCHEMA \"s3tablescatalog/mybucket.newns\""),
          "CREATE SCHEMA \"s3tablescatalog/mybucket\".newns;",
          "CREATE SCHEMA of a schema that does not exist yet splits on the registered catalog's name");
  CheckThrows([&] { SplitAndRender(t, "CREATE SCHEMA \"s3tablescatalog/mybucket.a.b\""); },
              "with a dot cannot be split back", "a database half with a dot is refused rather than guessed");
  CheckEq(SplitAndRender(t, "CREATE SCHEMA \"other.dotted\""), "CREATE SCHEMA \"other.dotted\";",
          "a dotted name under no registered catalog is a plain default-catalog schema and stays whole");
  CheckEq(SplitAndRender(t, "CREATE TABLE plain.t (i INTEGER)"), "CREATE TABLE plain.t(i INTEGER);",
          "a plain schema is untouched");
  CheckEq(SplitAndRender(t, "CREATE TABLE other.\"s3tablescatalog/mybucket.tour\".t (i INTEGER)"),
          "CREATE TABLE other.\"s3tablescatalog/mybucket.tour\".t(i INTEGER);",
          "an already catalog-qualified name is none of ours");
}

FED_TEST(RemoteNamesDdlNoOpWhenSingleCatalog) {
  FedTestDB t;
  TestWorld world;
  OriginsWorld(world, {});
  AttachTest(t);
  const char *sql = "CREATE TABLE \"s3tablescatalog/mybucket.tour\".t (i INTEGER)";
  CheckEq(SplitAndRender(t, sql), "CREATE TABLE \"s3tablescatalog/mybucket.tour\".t(i INTEGER);",
          "a catalog whose schemas are all in its default catalog leaves DDL as it came");
}

FED_TEST(RemoteNamesRecursiveCteAnchorReadsTheTable) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  StandardWorld(world);
  AttachTest(t);
  t.Query("USE c.sales");
  const auto rendered = SplitWriteWithContext(
      t,
      "WITH RECURSIVE orders AS (SELECT oid FROM orders UNION ALL SELECT oid + 1 FROM orders WHERE oid < 3) "
      "INSERT INTO orders SELECT oid FROM orders");
  Check(Contains(rendered, "(SELECT oid FROM sales.orders)"),
        "the anchor reads the table with its schema: " + rendered);
  Check(
      Contains(rendered, "FROM orders WHERE") && Contains(rendered, "INSERT INTO sales.orders SELECT oid FROM orders"),
      "the recursive part and the statement read the CTE, the target is the table: " + rendered);
  t.Query("USE memory");
}

FED_TEST(RemoteNamesWriteTargetNamedLikeACteStaysTheCte) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  StandardWorld(world);
  AttachTest(t);
  t.Query("USE c.sales");
  const auto rendered = SplitWriteWithContext(
      t, "WITH orders AS (SELECT 1 AS oid) DELETE FROM orders WHERE oid IN (SELECT oid FROM orders)");
  Check(Contains(rendered, "DELETE FROM orders WHERE") && !Contains(rendered, "sales.orders"),
        "the target keeps the CTE's name for the remote binder to refuse, as DuckDB's own does: " + rendered);
  Check(Contains(rendered, "(SELECT oid FROM orders)"), "the read in the condition is the CTE: " + rendered);
  t.Query("USE memory");
}
