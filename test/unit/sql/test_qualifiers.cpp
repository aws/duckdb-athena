// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

// DropRedundantQualifiers over a FederationCatalog attached through the fake Athena layer.
//
// The catalog is a real athena ATTACH whose metadata calls the fake answers, so FindTableInfo returns
// the columns declared below. Each test parses a fragment the way the pushdown pass hands it over
// (catalog prefix already stripped), runs the rewrite, and checks the SQL that would reach the source.

#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "engine/catalog.hpp"
#include "engine/engine_compat.hpp"
#include "engine/qualifiers.hpp"
#include "fixture.hpp"
#include "unit.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

const char* const TABLES_JSON = R"({"TableMetadataList":[
 {"Name":"orders","TableType":"EXTERNAL_TABLE","Columns":[
  {"Name":"id","Type":"int"},{"Name":"region","Type":"string"},{"Name":"order_id","Type":"int"},
  {"Name":"category","Type":"string"},{"Name":"name","Type":"string"},
  {"Name":"s","Type":"struct<category:string>"},{"Name":"current_date","Type":"date"}]},
 {"Name":"customers","TableType":"EXTERNAL_TABLE","Columns":[
  {"Name":"cid","Type":"int"},{"Name":"order_id","Type":"int"},{"Name":"name","Type":"string"},
  {"Name":"orders","Type":"string"}]},
 {"Name":"items","TableType":"EXTERNAL_TABLE","Columns":[
  {"Name":"item_id","Type":"int"},{"Name":"qty","Type":"int"}]}]})";

//! A database with `ath` attached over the fake: one Glue database `db` holding the three tables above.
struct QualifierDB {
  FedTestDB t;

  QualifierDB() {
    t.http->SetOperationHandler([](const string& op, const RecordedRequest&) {
      if (op == "GetWorkGroup") {
        return FakeResponse::Json(
            R"({"WorkGroup":{"Name":"primary","State":"ENABLED","Configuration":{"EngineVersion":)"
            R"({"EffectiveEngineVersion":"Athena engine version 3"},"ResultConfiguration":{"OutputLocation":"s3://b/"}}}})");
      }
      if (op == "ListDataCatalogs") {
        return FakeResponse::Json(
            R"({"DataCatalogsSummary":[{"CatalogName":"AwsDataCatalog","Type":"GLUE","Status":"CREATE_COMPLETE"}]})");
      }
      if (op == "ListDatabases") {
        return FakeResponse::Json(R"({"DatabaseList":[{"Name":"db"}]})");
      }
      if (op == "ListTableMetadata") {
        return FakeResponse::Json(TABLES_JSON);
      }
      return FakeResponse::Error(400, "UnknownOperationException", op);
    });
    t.Query("ATTACH 'athena://us-east-1/primary' AS ath (TYPE athena)");
    // Loads the schema, so FindTableInfo may read its slot.
    CheckEq(t.Scalar("SELECT count(*) FROM duckdb_tables() WHERE database_name = 'ath'"), "3",
            "fixture: the fake's three tables are discovered");
  }

  //! The fragment `sql` after DropRedundantQualifiers, rendered as the source would receive it.
  string Drop(const string& sql) {
    auto parser = FederationBuiltinParser();
    parser.ParseQuery(sql);
    auto node = std::move(parser.statements[0]->Cast<SelectStatement>().node);
    t.InTransaction([&](ClientContext& context) {
      auto& catalog = Catalog::GetCatalog(context, Identifier("ath")).Cast<FederationCatalog>();
      DropRedundantQualifiers(catalog, context, *node);
    });
    return node->ToString();
  }
};

}  // namespace

//! `sql` as this engine's parser renders it.
static string Rendered(const string& sql) { return FederationParseSelect(sql)->node->ToString(); }

//! Checks that `sql` comes out of the rewrite as `want`, spaced the way this engine renders it.
static void ExpectDrop(QualifierDB& q, const string& sql, const string& want, const string& what) {
  CheckEq(q.Drop(sql), Rendered(want), what);
}

//! Checks that the rewrite leaves `sql` exactly as the parser rendered it.
static void ExpectKept(QualifierDB& q, const string& sql, const string& what) {
  CheckEq(q.Drop(sql), Rendered(sql), what);
}

FED_TEST(QualifierDroppedWhereNameIsUnambiguous) {
  QualifierDB q;
  ExpectDrop(q, "SELECT orders.region FROM db.orders WHERE orders.region = 'EMEA'",
             "SELECT region FROM db.orders WHERE (region = 'EMEA')", "a single table's own name comes off");
  ExpectDrop(q, "SELECT db.orders.region, orders.s.category, s.category.x FROM db.orders",
             "SELECT region, s.category, s.category.x FROM db.orders",
             "schema.table.column and table.struct.field both lose the relation; a struct walk is kept");
  ExpectDrop(q, "SELECT orders.region FROM db.orders LEFT JOIN db.items ON orders.id = items.item_id",
             "SELECT region FROM (db.orders LEFT JOIN db.items ON ((id = item_id)))",
             "a join condition is rewritten in the enclosing scope");
  ExpectDrop(q,
             "SELECT orders.region FROM db.orders QUALIFY row_number() OVER (ORDER BY orders.id) = 1 LIMIT orders.id",
             "SELECT region FROM db.orders QUALIFY (row_number() OVER (ORDER BY id) = 1) LIMIT id",
             "QUALIFY, window ORDER BY and modifiers are all walked");
}

FED_TEST(QualifierKeptWhereNameIsDeclaredTwice) {
  QualifierDB q;
  ExpectDrop(q,
             "SELECT orders.order_id, customers.order_id, orders.region, customers.cid FROM db.orders JOIN "
             "db.customers ON orders.order_id = customers.order_id",
             "SELECT orders.order_id, customers.order_id, region, cid FROM (db.orders INNER JOIN db.customers ON "
             "((orders.order_id = customers.order_id)))",
             "order_id is declared by both sides and keeps its qualifier; unique names lose theirs");
}

FED_TEST(QualifierAliasIsLeftAlone) {
  QualifierDB q;
  ExpectKept(q, "SELECT o.region FROM db.orders AS o", "an alias the fragment wrote is kept");
  ExpectKept(q, "SELECT o.* FROM db.orders AS o", "an aliased star is kept");
  ExpectKept(q, "SELECT orders.region FROM db.orders AS o(a, b)", "a positional column alias list is not enumerable");
}

FED_TEST(QualifierSelectAliasesShadowColumns) {
  QualifierDB q;
  ExpectDrop(q,
             "SELECT upper(orders.name) AS category FROM db.orders GROUP BY orders.category HAVING orders.category = "
             "'x'",
             "SELECT upper(\"name\") AS category FROM db.orders GROUP BY orders.category HAVING (orders.category = "
             "'x')",
             "an alias naming something else shadows the column, so its qualifier stays");
  ExpectDrop(q, "SELECT orders.region AS category FROM db.orders ORDER BY orders.category",
             "SELECT region AS category FROM db.orders ORDER BY orders.category",
             "a column under another column's name shadows that name");
  ExpectDrop(q, "SELECT orders.category AS category FROM db.orders ORDER BY orders.category",
             "SELECT category AS category FROM db.orders ORDER BY category",
             "an alias naming the column itself shadows nothing");
  ExpectDrop(q, "SELECT category AS category FROM db.orders ORDER BY orders.category",
             "SELECT category AS category FROM db.orders ORDER BY category", "a bare column under its own name");
  ExpectDrop(q, "SELECT db.orders.category AS category, orders.id FROM db.orders",
             "SELECT category AS category, id FROM db.orders", "a schema-qualified column under its own name");
  ExpectDrop(q, "SELECT orders.s.category AS category FROM db.orders ORDER BY orders.category",
             "SELECT s.category AS category FROM db.orders ORDER BY orders.category",
             "a struct field under a column's name shadows the column");
  ExpectDrop(q, "SELECT orders.id + 1 AS id FROM db.orders", "SELECT (orders.id + 1) AS id FROM db.orders",
             "an expression aliased as a column shadows it");
  ExpectKept(q, "SELECT a.b.c.d AS d FROM db.orders", "a four-part reference is not the column itself");
}

FED_TEST(QualifierKeptWhereColumnNamesARelation) {
  QualifierDB q;
  ExpectKept(q, "SELECT customers.orders FROM db.orders, db.customers",
             "a column named like a relation in scope would read as the row");
}

FED_TEST(QualifierKeptWhereColumnsCannotBeListed) {
  QualifierDB q;
  ExpectKept(q, "SELECT orders.region FROM other.db.orders", "a three-part table name is another catalog's");
  ExpectKept(q, "SELECT orders.region FROM db.nosuch AS x, db.orders", "an undeclared table is not enumerable");
  ExpectKept(q, "SELECT orders.region FROM orders", "an unqualified name looks in main, which declares nothing");
  ExpectKept(q, "WITH orders AS (SELECT 1 AS region) SELECT orders.region FROM orders",
             "a CTE name hides the catalog table");
  ExpectKept(q, "SELECT orders.region FROM db.orders SEMI JOIN db.customers ON orders.order_id = customers.order_id",
             "a SEMI join is taken whole");
  ExpectKept(q, "SELECT orders.region FROM db.orders POSITIONAL JOIN (SELECT 1) AS sub",
             "a POSITIONAL join over a subquery is taken whole");
  ExpectKept(q, "SELECT orders.region FROM db.orders ASOF JOIN db.items ON orders.id >= items.item_id",
             "an ASOF join is taken whole");
  ExpectKept(q, "SELECT orders.region FROM db.orders, range(3)", "a table function is not enumerable");
  ExpectDrop(q, "SELECT orders.region FROM db.orders, (SELECT items.qty FROM db.items) AS sub",
             "SELECT orders.region FROM db.orders , (SELECT qty FROM db.items) AS sub",
             "a FROM subquery blocks the outer scope but gets its own pass");
  ExpectKept(q, "SELECT 1", "an empty FROM has nothing to drop");
}

FED_TEST(QualifierKeptWhereScopeIsAmbiguous) {
  QualifierDB q;
  ExpectKept(q, "SELECT orders.region FROM db.orders JOIN db.customers AS orders ON true",
             "two FROM items answering to one name");
  ExpectKept(q, "SELECT orders.region FROM db.orders, db.orders, db.items",
             "the same table twice, with a third item after the scope gave up");
  ExpectKept(q, "SELECT orders.region FROM db.orders NATURAL JOIN db.customers", "a NATURAL join coalesces");
  ExpectKept(q, "SELECT orders.region FROM db.orders JOIN db.customers USING (order_id)", "a USING join coalesces");
}

FED_TEST(QualifierCorrelatedReferencesComeOffWhenTheInnerScopeDoesNotDeclareThem) {
  QualifierDB q;
  ExpectDrop(q, "SELECT orders.region FROM db.orders WHERE EXISTS (SELECT 1 FROM db.items WHERE items.qty = orders.id)",
             "SELECT region FROM db.orders WHERE EXISTS(SELECT 1 FROM db.items WHERE (qty = id))",
             "an outer name the inner scope does not declare comes off");
  ExpectDrop(q,
             "SELECT orders.region FROM db.orders WHERE EXISTS (SELECT 1 FROM db.items WHERE EXISTS (SELECT 1 FROM "
             "db.customers WHERE orders.region = 'a'))",
             "SELECT region FROM db.orders WHERE EXISTS(SELECT 1 FROM db.items WHERE EXISTS(SELECT 1 FROM "
             "db.customers WHERE (region = 'a')))",
             "inheritance carries through two levels");
  ExpectDrop(q, "SELECT orders.region FROM db.orders WHERE orders.id IN (SELECT items.qty FROM db.items)",
             "SELECT region FROM db.orders WHERE (id = ANY(SELECT qty FROM db.items))", "an IN subquery");
}

FED_TEST(QualifierCorrelatedReferencesKeepTheirQualifierWhenAnInnerNameBlocksThem) {
  QualifierDB q;
  ExpectDrop(q,
             "SELECT orders.region FROM db.orders WHERE EXISTS (SELECT 1 FROM db.customers WHERE customers.cid = "
             "orders.id AND orders.name = 'a')",
             "SELECT region FROM db.orders WHERE EXISTS(SELECT 1 FROM db.customers WHERE ((cid = id) AND "
             "(orders.\"name\" = 'a')))",
             "an outer name the inner scope also declares keeps its qualifier");
  ExpectDrop(q,
             "SELECT orders.region FROM db.orders WHERE EXISTS (SELECT orders.region AS region FROM db.items WHERE "
             "orders.region = 'a')",
             "SELECT region FROM db.orders WHERE EXISTS(SELECT orders.region AS region FROM db.items WHERE "
             "(orders.region = 'a'))",
             "an inner select alias blocks the inherited name");
  ExpectDrop(q,
             "SELECT orders.region FROM db.orders WHERE EXISTS (SELECT 1 FROM db.items, (SELECT 1) AS sub WHERE "
             "orders.region = 'a')",
             "SELECT region FROM db.orders WHERE EXISTS(SELECT 1 FROM db.items , (SELECT 1) AS sub WHERE "
             "(orders.region = 'a'))",
             "an inner scope that cannot be enumerated inherits nothing");
  ExpectDrop(q,
             "SELECT orders.region FROM db.orders WHERE EXISTS (SELECT 1 FROM db.items AS orders WHERE orders.region "
             "= 'a')",
             "SELECT region FROM db.orders WHERE EXISTS(SELECT 1 FROM db.items AS orders WHERE (orders.region = "
             "'a'))",
             "an inner relation of the outer name means the reference is not outer");
  ExpectDrop(q,
             "SELECT orders.region FROM db.orders WHERE EXISTS (SELECT 1 FROM db.items AS region WHERE orders.region "
             "= 'a')",
             "SELECT region FROM db.orders WHERE EXISTS(SELECT 1 FROM db.items AS region WHERE (orders.region = "
             "'a'))",
             "an inner relation named like the column blocks it");
  ExpectDrop(q,
             "SELECT orders.current_date FROM db.orders WHERE EXISTS (SELECT 1 FROM db.items WHERE "
             "orders.current_date = items.qty)",
             "SELECT current_date FROM db.orders WHERE EXISTS(SELECT 1 FROM db.items WHERE (orders.current_date = "
             "qty))",
             "a SQL value function name resolves before an outer column inside a subquery");
}

FED_TEST(QualifierStars) {
  QualifierDB q;
  ExpectDrop(q, "SELECT orders.* FROM db.orders", "SELECT * FROM db.orders", "a one-relation star comes off");
  ExpectKept(q, "SELECT orders.* FROM db.orders, db.items", "a star over two relations is kept");
  ExpectKept(q, "SELECT orders.* EXCLUDE (region) FROM db.orders", "a star with an EXCLUDE list is kept");
  ExpectKept(q, "SELECT COLUMNS(orders.region) FROM db.orders", "COLUMNS(...) is kept");
  ExpectKept(q, "SELECT orders.* FROM orders", "a star over an unenumerable scope is kept");
}

FED_TEST(QualifierLambdaNotDescended) {
  QualifierDB q;
  ExpectKept(q, "SELECT list_transform([1], lambda x: x + orders.id) FROM db.orders", "a lambda body is not rewritten");
}

FED_TEST(QualifierSetOperationsAndCtes) {
  QualifierDB q;
  ExpectDrop(q, "SELECT orders.region FROM db.orders UNION ALL SELECT items.qty FROM db.items",
             "(SELECT region FROM db.orders) UNION ALL (SELECT qty FROM db.items)", "each set operation side");
  ExpectDrop(q, "WITH c AS (SELECT items.qty FROM db.items) SELECT orders.region FROM db.orders, c",
             "WITH c AS (SELECT qty FROM db.items)SELECT orders.region FROM db.orders , c",
             "a CTE body gets its own pass; a CTE reference blocks the outer scope");
  ExpectDrop(q, "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r) SELECT orders.region FROM db.orders",
             "WITH RECURSIVE r (n) AS ((SELECT 1) UNION  ALL (SELECT (n + 1) FROM r))SELECT region FROM db.orders",
             "a recursive CTE is left alone and the main node is still rewritten");
}
