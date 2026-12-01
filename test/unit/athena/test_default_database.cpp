// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "mock_athena.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

const char FRAGMENT[] = "Athena query: fragment streamed";
const char SCAN[] = "Athena query: table scan streamed";

const char JOIN[] =
    "SELECT r.region, sum(o.amount) AS amount FROM %s o JOIN %s r ON o.id = r.id GROUP BY r.region ORDER BY r.region";

struct DefaultDatabase {
  FedTestDB t;
  MockAthena athena;

  explicit DefaultDatabase(const string &options = "Database 'sales'") : athena(t) {
    WorkGroupOn(athena, ATHENA_ENGINE_DUCKDB, true);
    AddOrders(athena);
    athena.AddTable(
        "sales", Table("regions", {{"id", "bigint"}, {"region", "string"}}),
        "SELECT * FROM (VALUES (1::BIGINT, 'west'), (2::BIGINT, 'east'), (3::BIGINT, 'west')) v(id, region)");
    FastPolling(t);
    AttachAthena(t, options);
    t.Query("CALL enable_logging('athena')");
  }

  string Listings() { return std::to_string(athena.Count("ListDatabases")); }

  idx_t Scans() { return LogLines(t, SCAN).size(); }

  idx_t Fragments() { return LogLines(t, FRAGMENT).size(); }

  string Wire(const string &sql) {
    const auto scans = Scans();
    const auto fragments = Fragments();
    const auto result = t.Query(sql);
    Check(!result->HasError(), sql + " runs: " + (result->HasError() ? result->GetError() : string()));
    Check(Scans() == scans, sql + " reads no table through its own scan");
    Check(Fragments() > fragments, sql + " ships as a fragment");
    return athena.LastQuery();
  }
};

string Join(const string &orders, const string &regions) { return StringUtil::Format(JOIN, orders, regions); }

struct NameForm {
  const char *label;
  const char *orders;
  const char *regions;
  const char *orders_reference;
  const char *regions_reference;
  bool under_use;
  bool keeps_qualifiers;
};

const NameForm FORMS[] = {
    {"three-part", "ath.sales.orders", "ath.sales.regions", "sales.orders", "sales.regions", false, true},
    {"two-part", "ath.orders", "ath.regions", "orders", "regions", false, false},
    {"main-qualified", "ath.main.orders", "ath.main.regions", "sales.orders", "sales.regions", false, true},
    {"bare under USE", "orders", "regions", "orders", "regions", true, false},
    {"main-qualified without the catalog under USE", "main.orders", "main.regions", "sales.orders", "sales.regions",
     true, true},
};

const char *const POSITIONS[] = {
    "SELECT count(*) FROM {O}",
    "SELECT {OC}.id FROM {O} WHERE {OC}.id > 1 ORDER BY {OC}.id",
    "SELECT count(*) FROM {O} JOIN {R} ON {OC}.id = {RC}.id",
    "SELECT n FROM (SELECT count(*) AS n FROM {O}) s",
    "SELECT (SELECT count(*) FROM {R} WHERE {RC}.id = {OC}.id) FROM {O} ORDER BY 1",
};

string Spelled(const NameForm &form, const string &statement) {
  auto sql = StringUtil::Replace(StringUtil::Replace(statement, "{R}", form.regions), "{O}", form.orders);
  return StringUtil::Replace(StringUtil::Replace(sql, "{RC}", form.regions_reference), "{OC}", form.orders_reference);
}

}

FED_TEST(DefaultDatabaseNameFormsByPosition) {
  DefaultDatabase f;
  duckdb::vector<string> reference;
  duckdb::vector<string> rows;
  for (const char *position : POSITIONS) {
    const auto sql = Spelled(FORMS[0], position);
    rows.push_back(Joined(f.t.Rows(sql)));
    reference.push_back(f.Wire(sql));
  }
  for (const auto &form : FORMS) {
    if (form.under_use) {
      f.t.Query("USE ath.sales");
    }
    for (idx_t i = 0; i < 5; i++) {
      const auto sql = Spelled(form, POSITIONS[i]);
      const auto what = string(form.label) + ": " + sql;
      CheckEq(Joined(f.t.Rows(sql)), rows[i], what + " answers the three-part rows");
      const auto wire = f.Wire(sql);
      if (form.keeps_qualifiers) {
        CheckEq(wire, reference[i], what + " ships the three-part statement");
      } else {
        Check(Contains(wire, "sales.orders") && !Contains(wire, "main."),
              what + " ships with the table named in its database and no main qualifier: " + wire);
      }
    }
    if (form.under_use) {
      f.t.Query("USE memory");
    }
  }
}

FED_TEST(DefaultDatabaseNameFormsBesideACteNamedLikeTheTable) {
  DefaultDatabase f;
  for (const auto &form : FORMS) {
    if (form.under_use) {
      f.t.Query("USE ath.sales");
    }
    const auto scans = f.Scans();
    const auto fragments = f.Fragments();
    const auto shadowed = Spelled(form, "WITH orders AS (SELECT 99::BIGINT AS id) SELECT count(*) FROM {O}");
    const auto what = string(form.label) + ": " + shadowed;
    if (string(form.orders) == "orders") {
      CheckEq(f.t.Scalar(shadowed), "1", what + " reads the CTE");
      Check(f.Scans() == scans && f.Fragments() == fragments, what + " touches no Athena table");
    } else if (string(form.orders) == "ath.orders") {
      CheckEq(f.t.Scalar(shadowed), "3", what + " reads the table although a CTE carries its bare name");
      Check(f.Scans() == scans + 1 && f.Fragments() == fragments,
            what + " reads the table through its own scan rather than shipping under the CTE's name");
      Check(Contains(Joined(LogLines(f.t, "Athena query: pushdown declined")), "pushdown declined on ath"),
            what + " logs the decline");
    } else {
      CheckEq(f.t.Scalar(shadowed), "3", what + " reads the table");
      Check(f.Scans() == scans && f.Fragments() > fragments, what + " ships whole, since a CTE has no schema");
    }
    if (form.under_use) {
      f.t.Query("USE memory");
    }
  }
}

FED_TEST(DefaultDatabaseMainQualifiedNamesFollowTheDefaultDatabase) {
  DefaultDatabase f;
  f.t.Query("USE ath.sales");
  CheckEq(f.Wire("SELECT count(*) FROM main.orders"), f.Wire("SELECT count(*) FROM ath.sales.orders"),
          "under USE of this catalog, main.orders is the default database's table, as the binder resolves it");
  CheckEq(f.Wire("SELECT sales.orders.id FROM main.orders WHERE sales.orders.id > 1"),
          f.Wire("SELECT sales.orders.id FROM ath.sales.orders WHERE sales.orders.id > 1"),
          "column qualifiers name the table's actual database");
  CheckEq(f.Wire("SELECT o.id FROM main.orders o WHERE o.id > 1"),
          f.Wire("SELECT o.id FROM ath.sales.orders o WHERE o.id > 1"),
          "an alias qualifies columns independently of the table's spelling");
  Check(Contains(f.t.QueryError("SELECT main.orders.id FROM main.orders WHERE main.orders.id > 1"), "not found"),
        "a main-qualified column does not name a table resolved in sales");
  NoPushdown(f.t);
  CheckEq(f.t.Scalar("SELECT count(*) FROM main.orders"), "3", "and the binder alone agrees on the table");
  Check(Contains(f.t.QueryError("SELECT main.orders.id FROM main.orders WHERE main.orders.id > 1"), "not found"),
        "DuckDB's own binder rejects the same main-qualified column when the statement runs locally");
  Pushdown(f.t);
  f.t.Query("USE memory");
  Check(Contains(f.t.QueryError("SELECT count(*) FROM main.orders"), "does not exist"),
        "under USE of a local database, main.orders is that database's table and does not exist");
}

FED_TEST(DefaultDatabaseSearchPathWithTwoSchemasKeepsTheScan) {
  DefaultDatabase f;
  f.athena.AddDatabase("marketing");
  f.t.Query("DETACH ath");
  AttachAthena(f.t, "Database 'sales'");
  f.t.Query("SET search_path = 'ath.marketing,ath.sales'");
  const auto fragments = f.Fragments();
  const auto scans = f.Scans();
  CheckEq(f.t.Scalar("SELECT count(*) FROM regions WHERE region = 'west'"), "2",
          "a bare name found only in the second schema of a search path answers from that table");
  Check(f.Scans() == scans + 1 && f.Fragments() == fragments,
        "through its own scan, since the pushdown probe takes the first schema of the path only");
  f.t.Query("SET search_path = 'memory.main'");
}

FED_TEST(DefaultDatabaseTwoPartAndBareNamesShipTheStatementWhole) {
  DefaultDatabase f;
  const auto rows = Joined(f.t.Rows(Join("ath.sales.orders", "ath.sales.regions")));
  const auto wire = f.Wire(Join("ath.sales.orders", "ath.sales.regions"));
  Check(Contains(wire, "GROUP BY") && Contains(wire, "sales.orders") && Contains(wire, "sales.regions"),
        "the three-part statement ships whole, its tables named with their database: " + wire);
  CheckEq(f.Listings(), "1", "the three-part statement re-reads no listing");
  CheckEq(Joined(f.t.Rows(Join("ath.orders", "ath.regions"))), rows, "two-part names answer the same rows");
  CheckEq(f.Wire(Join("ath.orders", "ath.regions")), wire,
          "two-part names under the ATTACH Database ship the very statement the three-part names ship");
  f.t.Query("USE ath.sales");
  CheckEq(Joined(f.t.Rows(Join("orders", "regions"))), rows, "bare names under USE answer the same rows");
  CheckEq(f.Wire(Join("orders", "regions")), wire, "bare names under USE ship the very statement too");
  CheckEq(f.Wire("SELECT count(*) FROM orders a JOIN orders b ON a.id = b.id"),
          f.Wire("SELECT count(*) FROM ath.sales.orders a JOIN ath.sales.orders b ON a.id = b.id"),
          "two reads of one table in one statement ship as one statement");
  CheckEq(f.Listings(), "1", "no statement re-read the listing for DuckDB's default schema name");
  f.t.Query("USE memory");
  CheckEq(f.Wire("SELECT count(*) FROM ath.main.orders"), f.Wire("SELECT count(*) FROM ath.sales.orders"),
          "DuckDB's default schema name under this catalog means its default database");
  CheckEq(f.Wire("SELECT name FROM ath.orders WHERE id > 1 ORDER BY name"),
          f.Wire("SELECT name FROM ath.sales.orders WHERE id > 1 ORDER BY name"),
          "a two-part filtered projection ships like its three-part spelling");
}

FED_TEST(DefaultDatabaseBareNamesShipUnderUseWithoutAnAttachDatabase) {
  DefaultDatabase f("");
  f.t.Query("USE ath.sales");
  const auto wire = f.Wire(Join("orders", "regions"));
  CheckEq(wire, f.Wire(Join("ath.sales.orders", "ath.sales.regions")),
          "bare names under USE alone ship the statement the three-part names ship");
  CheckEq(f.Listings(), "1", "no listing was re-read");
  f.t.Query("USE memory");
  Check(Contains(f.t.QueryError("SELECT count(*) FROM orders"), "does not exist"),
        "leaving the catalog leaves the bare name unresolved, as before");
  Check(Contains(f.t.QueryError("SELECT count(*) FROM ath.orders"), "does not exist"),
        "a two-part name with no default database is unresolved, as before");
}

FED_TEST(DefaultDatabaseSearchPathOutranksTheAttachDatabase) {
  DefaultDatabase f;
  f.athena.AddTable("marketing", Table("orders", {{"id", "bigint"}, {"name", "string"}}),
                    "SELECT * FROM (VALUES (9::BIGINT, 'mia')) v(id, name)");
  f.t.Query("DETACH ath");
  AttachAthena(f.t, "Database 'sales'");
  const auto listings = f.Listings();
  f.t.Query("USE ath.marketing");
  CheckEq(f.t.Scalar("SELECT name FROM orders"), "mia",
          "a bare name means the selected schema, not the ATTACH Database");
  const auto wire = f.Wire("SELECT name FROM orders");
  CheckEq(wire, f.Wire("SELECT name FROM ath.marketing.orders"), "and ships named with the selected schema");
  CheckEq(f.Wire("SELECT name FROM ath.main.orders"), wire, "DuckDB's default schema name follows the selection too");
  CheckEq(f.Listings(), listings, "no listing was re-read");
  f.t.Query("USE memory");
  CheckEq(f.Wire("SELECT name FROM ath.orders"), f.Wire("SELECT name FROM ath.sales.orders"),
          "without a selection the two-part name means the ATTACH Database again");
  f.t.Query("USE ath.main");
  CheckEq(f.t.Scalar("SELECT current_schema()"), "main", "USE of DuckDB's default schema name is accepted as written");
  CheckEq(f.Wire("SELECT name FROM orders"), f.Wire("SELECT name FROM ath.sales.orders"),
          "and a bare name under it means the ATTACH Database");
  f.t.Query("USE memory");
}

FED_TEST(DefaultDatabaseNamesAcrossTheStatementLifecycle) {
  DefaultDatabase f;
  f.t.Query("PREPARE picked AS SELECT name FROM ath.orders WHERE id = 2");
  const auto fragments = f.Fragments();
  CheckEq(f.t.Scalar("EXECUTE picked"), "bob", "a prepared two-part read answers");
  CheckEq(f.t.Scalar("EXECUTE picked"), "bob", "and answers again");
  Check(f.Scans() == 0 && f.Fragments() == fragments + 2, "each EXECUTE ships the statement whole");
  f.t.Query("DESCRIBE SELECT name FROM ath.orders");
  f.t.Query("EXPLAIN SELECT name FROM ath.orders WHERE id = 2");
  Check(f.Scans() == 0, "DESCRIBE and EXPLAIN plan no table scan");
  f.t.Query("SET search_path = 'ath.sales'");
  CheckEq(f.Wire("SELECT count(*) FROM regions WHERE region = 'west'"),
          f.Wire("SELECT count(*) FROM ath.sales.regions WHERE region = 'west'"),
          "a bare name under SET search_path ships whole");
  f.t.Query("SET search_path = 'memory.main'");
  Check(Contains(f.t.QueryError("SELECT count(*) FROM regions"), "does not exist"),
        "the next SET takes the bare name out of the catalog again");
  CheckEq(f.Wire("SELECT count(*) FROM ath.regions"), f.Wire("SELECT count(*) FROM ath.sales.regions"),
          "the two-part name still ships through the ATTACH Database");
}

FED_TEST(DefaultDatabaseNamesKeepMixedStatementsLocal) {
  DefaultDatabase f;
  f.t.Query("ATTACH 'athena://us-east-1' AS other (TYPE athena, Database 'sales')");
  const auto fragments = f.Fragments();
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.orders o JOIN other.orders p ON o.id = p.id"), "3",
          "a join across two attached catalogs answers");
  Check(f.Scans() == 2 && f.Fragments() == fragments, "and reads each side through its own scan, shipping no join");
  f.t.Query("CREATE TABLE memory.main.picked AS SELECT 2::BIGINT AS id");
  f.t.Query("USE ath.sales");
  CheckEq(f.t.Scalar("SELECT count(*) FROM orders JOIN memory.main.picked USING (id)"), "1",
          "a bare name joined with a local table answers");
  Check(f.Scans() == 3 && f.Fragments() == fragments, "through one more scan and no shipped statement");
  f.t.Query("USE memory");
}

FED_TEST(DefaultDatabaseNamesYieldToADatabaseCalledMain) {
  DefaultDatabase f;
  f.athena.AddDatabase("main");
  f.t.Query("DETACH ath");
  AttachAthena(f.t, "Database 'sales'");
  const auto fragments = f.Fragments();
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.orders"), "3", "a two-part name still answers");
  Check(f.Scans() == 1 && f.Fragments() == fragments,
        "but through the catalog's own scan: the engine looks the table up in the database called main");
}

FED_TEST(DefaultDatabaseCatalogColumnQualifiersDecline) {
  DefaultDatabase f;
  for (const char *sql : {
           "SELECT ath.sales.orders.id FROM ath.sales.orders WHERE id > 1 ORDER BY id",
           "SELECT ath.orders.id FROM ath.orders WHERE id > 1 ORDER BY id",
           "SELECT ath.sales.orders.id FROM ath.main.orders WHERE id > 1 ORDER BY id",
       }) {
    const auto scans = f.Scans();
    const auto fragments = f.Fragments();
    CheckEq(Joined(f.t.Rows(sql)), "2;3", sql);
    Check(f.Scans() > scans && f.Fragments() == fragments, "a catalog-prefixed column stays local");
  }
  Check(Contains(Joined(LogLines(f.t, "Athena query: pushdown declined")), "pushdown declined on ath"),
        "the log identifies the declined catalog without statement content");
  f.Wire("SELECT o.id FROM ath.orders AS o WHERE o.id > 1 ORDER BY o.id");
}
