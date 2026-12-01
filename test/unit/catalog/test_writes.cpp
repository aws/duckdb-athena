// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <chrono>
#include <cstdio>

#include "duckdb/common/arrow/arrow_converter.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/transaction/transaction.hpp"
#include "source/row_scan.hpp"
#include "test_source.hpp"
#include "transport/arrow_ipc/arrow_result.hpp"
#include "transport/arrow_ipc/schema_cache_key.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

struct Standard {
  FedTestDB t;
  TestWorld world;
  explicit Standard(const string &extra = "", const std::function<void(TestWorld &)> &tweak = nullptr) {
    world.Install(t);
    StandardWorld(world);
    if (tweak) {
      tweak(world);
    }
    AttachTest(t, "c", "src", extra);
    t.Query("CREATE TABLE loc (id INTEGER, name VARCHAR)");
    t.Query("INSERT INTO loc VALUES (1, 'x')");
  }
  ShippedStatement LastShipped() {
    auto shipped = world.Shipped();
    return shipped.empty() ? ShippedStatement() : shipped.back();
  }
};

void OpenRemote(FedTestDB &t, const string &id) {
  auto &context = t.Context();
  auto &catalog = GetFedCatalog(context, "c");
  Transaction::Get(context, catalog.GetAttached()).Cast<FederationTransaction>().SetRemoteId(id);
}

string Endpoint(FedTestDB &t) { return GetFedCatalog(t.Context(), "c").GetEndpoint(); }

long long Generation(const string &endpoint) { return std::stoll(FederationSchemaCacheGeneration(endpoint)); }

FederationArrowResults &Results(FedTestDB &t) {
  return *t.Context().registered_state->GetOrCreate<FederationArrowResults>(FederationArrowResults::StateKey());
}

string ProbeKey(const string &endpoint) { return FederationSchemaCacheKey(endpoint, string(), string(), "probe"); }

void PublishProbe(FedTestDB &t, const string &endpoint) {
  ArrowSchema schema;
  auto properties = t.Context().GetClientProperties();
  ArrowConverter::ToArrowSchema(&schema, {LogicalType::INTEGER}, {"c"}, properties);
  Results(t).PublishSchema(ProbeKey(endpoint), schema, nullptr);
  schema.release(&schema);
}

bool ProbeCached(FedTestDB &t, const string &endpoint) {
  ArrowSchema out;
  const bool found = Results(t).TryGetSchema(ProbeKey(endpoint), out);
  if (found) {
    out.release(&out);
  }
  return found;
}

}

FED_TEST(WriteDmlIsShippedAsOneStatement) {
  Standard s;
  CheckEq(s.t.Scalar("INSERT INTO c.t VALUES (4, 'd')"), "1", "the source's row count comes back");
  auto shipped = s.LastShipped();
  CheckEq(shipped.sql, "INSERT INTO main.t (VALUES (4, 'd'))", "the INSERT names the table with its schema");
  Check(!shipped.is_ddl, "DML is not DDL");
  CheckEq(s.t.Scalar("UPDATE c.t SET name = 'z' WHERE id = 1"), "1", "UPDATE count");
  CheckEq(s.LastShipped().sql, "UPDATE main.t SET \"name\" = 'z' WHERE (id = 1)", "UPDATE shipped");
  CheckEq(s.t.Scalar("DELETE FROM c.t WHERE id = 2"), "1", "DELETE count");
  CheckEq(s.LastShipped().sql, "DELETE FROM main.t WHERE (id = 2)", "DELETE shipped");
  CheckEq(s.t.Scalar("INSERT INTO c.t SELECT id + 10, name FROM c.t"), "3", "INSERT ... SELECT from the catalog");
  s.t.Query("MERGE INTO c.t AS dst USING c.t AS src ON dst.id = src.id WHEN MATCHED THEN UPDATE SET name = src.name");
  Check(Contains(s.LastShipped().sql, "MERGE INTO main.t AS dst USING main.t"),
        "MERGE shipped: " + s.LastShipped().sql);
  CheckEq(s.t.Scalar("TRUNCATE c.t"), "6", "TRUNCATE goes as a DELETE");
  CheckEq(s.LastShipped().sql, "DELETE FROM main.t", "TRUNCATE spelled as DELETE");
}

FED_TEST(WriteUnderExplainIsPlannedAndNotShipped) {
  Standard s;
  const auto streams = s.world.StreamSql().size();
  const auto scan = StringUtil::Upper(AthenaRowScanFunctionName());
  for (const char *sql :
       {"INSERT INTO c.t SELECT 9, 'z'", "UPDATE c.t SET name = 'q' WHERE id = 1", "DELETE FROM c.t WHERE id = 2",
        "MERGE INTO c.t AS dst USING c.t AS src ON dst.id = src.id WHEN MATCHED THEN UPDATE SET name = src.name",
        "CREATE TABLE c.sales.y (i INTEGER)", "DROP TABLE c.sales.orders"}) {
    const auto plan = Joined(s.t.Rows(string("EXPLAIN ") + sql));
    Check(Contains(plan, "physical_plan") && Contains(plan, scan),
          string("EXPLAIN answers a plan whose scan is the deferred statement for ") + sql + ": " + plan);
    Check(s.world.Shipped().empty(), string("EXPLAIN ships nothing for ") + sql);
  }
  Check(s.world.Fragments().empty() && s.world.StreamSql().size() == streams,
        "no EXPLAIN planned a read fragment or opened a stream");
  CheckEq(s.world.RemoteRows("SELECT count(*) FROM t"), "3", "the rows are unchanged at the source");
  CheckEq(s.world.RemoteRows("SELECT count(*) FROM sales.orders"), "2", "the table EXPLAIN DROP named still exists");
  CheckEq(s.world.RemoteRows("SELECT count(*) FROM information_schema.tables WHERE table_name = 'y'"), "0",
          "the table EXPLAIN CREATE named was not created");
}

FED_TEST(WriteExplainAcrossTheStatementLifecycle) {
  Standard s;
  const string insert = "INSERT INTO c.t SELECT 9, 'z'";
  auto explained = s.t.con.Prepare("EXPLAIN " + insert);
  Check(!explained->HasError(),
        "EXPLAIN of the write prepares: " + (explained->HasError() ? explained->GetError() : string()));
  auto plan = explained->HasError() ? nullptr : explained->Execute();
  auto chunk = plan && !plan->HasError() ? plan->Fetch() : nullptr;
  Check(chunk && chunk->size() > 0, "executing the prepared EXPLAIN answers the plan" +
                                        (plan && plan->HasError() ? ": " + plan->GetError() : string()));
  Check(s.t.Rows("DESCRIBE c.t").size() == 2, "DESCRIBE of the target answers its two columns");
  s.t.Query("EXPLAIN " + insert);
  s.t.Query("PREPARE pending AS " + insert);
  s.t.Query("SET TimeZone = 'UTC'");
  s.t.Query("EXPLAIN " + insert);
  Check(s.world.Shipped().empty(),
        "a prepared EXPLAIN, DESCRIBE, EXPLAIN twice, PREPARE of the write and a SET between them ship nothing");
  CheckEq(s.world.RemoteRows("SELECT count(*) FROM t"), "3", "the source still holds its three rows");
  CheckEq(s.t.Scalar(insert), "1", "the write itself answers its count");
  CheckEq(s.t.Scalar("EXECUTE pending"), "1", "EXECUTE of the write prepared before the SET answers its count");
  CheckEq(s.t.Scalar("EXECUTE pending"), "1", "and again");
  Check(Contains(Joined(s.t.Rows("EXPLAIN ANALYZE " + insert)), "analyzed_plan"),
        "EXPLAIN ANALYZE answers the executed plan");
  Check(s.world.Shipped().size() == 4, "the write, two EXECUTEs and EXPLAIN ANALYZE each shipped once, got " +
                                           std::to_string(s.world.Shipped().size()));
  CheckEq(s.world.RemoteRows("SELECT count(*) FROM t"), "7", "four rows landed at the source, one per execution");
}

FED_TEST(WriteInsideACteIsRefusedBeforeAnythingRuns) {
  Standard s;
  const auto streams = s.world.StreamSql().size();
  for (const char *body :
       {"INSERT INTO c.t SELECT 9, 'z'", "UPDATE c.t SET name = 'q' WHERE id = 1", "DELETE FROM c.t WHERE id = 2"}) {
    const string cte = string("WITH w AS (") + body + ") SELECT * FROM w";
    const string nested = "WITH o AS ((" + cte + ") UNION ALL SELECT 9) SELECT * FROM o";
    const string derived = "SELECT * FROM (" + cte + ") AS sub";
    const string joined = "SELECT * FROM c.sales.orders JOIN (" + cte + ") AS sub ON true";
    const string scalar = "SELECT (WITH w AS (" + string(body) + ") SELECT count(*) FROM w) AS n";
    const string in_lhs =
        "SELECT * FROM c.sales.orders WHERE (WITH w AS (" + string(body) + ") SELECT count(*) FROM w) IN (SELECT 1)";
    const string union_limit =
        "SELECT oid FROM c.sales.orders UNION ALL SELECT oid FROM c.sales.orders LIMIT (WITH w AS (" + string(body) +
        ") SELECT count(*) FROM w)";
    const string summarized = "SELECT * FROM (SUMMARIZE (WITH w AS (" + string(body) + ") SELECT count(*) FROM w))";
    const string copied =
        "WITH cp AS (COPY (WITH w AS (" + string(body) + ") SELECT count(*) FROM w) TO 'o.csv') SELECT * FROM cp";
    const string keyed =
        "WITH RECURSIVE r USING KEY ((WITH w AS (" + string(body) +
        ") SELECT count(*) FROM w)) AS (SELECT 1 AS a UNION ALL SELECT a + 1 FROM r WHERE a < 3) SELECT * FROM r";
    const string versioned =
        "SELECT * FROM c.sales.orders AT (VERSION => (WITH w AS (" + string(body) + ") SELECT count(*) FROM w))";
    const string keyed_flat = "WITH r USING KEY ((WITH w AS (" + string(body) +
                              ") SELECT count(*) FROM w)) AS (SELECT 1 AS a) SELECT * FROM r";
    const string nearest =
        "SELECT a.oid FROM c.sales.orders a JOIN c.sales.orders b NEAREST BY DISTANCE ((WITH w AS (" + string(body) +
        ") SELECT count(*) FROM w) + a.oid - b.oid)";
    const string copy_target = "WITH cp AS (COPY (SELECT 1) TO (concat('o', (WITH w AS (" + string(body) +
                               ") SELECT count(*) FROM w), '.csv'))) SELECT * FROM cp";
    const string versioned_delete =
        "DELETE FROM c.t AS d USING c.sales.orders AS o AT (VERSION => (WITH w AS (INSERT INTO c.t SELECT 9, 'z') "
        "SELECT 1 "
        "FROM w)) WHERE d.id = o.oid";
    const string defaulted =
        "CREATE TABLE c.sales.y (i INTEGER DEFAULT (WITH w AS (" + string(body) + ") SELECT count(*) FROM w))";
    const string set_default = "ALTER TABLE c.sales.orders ALTER COLUMN amount SET DEFAULT (WITH w AS (" +
                               string(body) + ") SELECT 'q' FROM w)";
    const string retyped = "ALTER TABLE c.sales.orders ALTER COLUMN amount TYPE VARCHAR USING (WITH w AS (" +
                           string(body) + ") SELECT 'q' FROM w)";
    const string optioned =
        "CREATE TABLE c.sales.y (i INTEGER) WITH (type = (WITH w AS (" + string(body) + ") SELECT 'ICEBERG' FROM w))";
    const string partitioned =
        "CREATE TABLE c.sales.y (i INTEGER) PARTITIONED BY ((WITH w AS (" + string(body) + ") SELECT 1 FROM w))";
    const string added_if = "ALTER TABLE c.sales.orders ADD COLUMN IF NOT EXISTS z INTEGER DEFAULT (WITH w AS (" +
                            string(body) + ") SELECT count(*) FROM w)";
    const string set_partitioned =
        "ALTER TABLE c.sales.orders SET PARTITIONED BY ((WITH w AS (" + string(body) + ") SELECT 1 FROM w))";
    const string added_field = "ALTER TABLE c.sales.orders ADD COLUMN s.f INTEGER DEFAULT (WITH w AS (" + string(body) +
                               ") SELECT count(*) FROM w)";
    const string set_sorted =
        "ALTER TABLE c.sales.orders SET SORTED BY ((WITH w AS (" + string(body) + ") SELECT 1 FROM w))";
    const string set_options =
        "ALTER TABLE c.sales.orders SET (type = (WITH w AS (" + string(body) + ") SELECT 'ICEBERG' FROM w))";
    const string schema_with = "CREATE SCHEMA c.s2 WITH (k = (WITH w AS (" + string(body) + ") SELECT 'x' FROM w))";
    const string schema_set = "ALTER SCHEMA c.sales SET (k = (WITH w AS (" + string(body) + ") SELECT 'x' FROM w))";
    const string twice_derived = "SELECT * FROM (SELECT * FROM (" + cte + ") AS s1) AS s2";
    const string cte_over_derived = "WITH o AS (SELECT * FROM (" + cte + ") AS sub) SELECT * FROM o";
    const string cte_over_scalar =
        "WITH w AS (SELECT (WITH x AS (" + string(body) + ") SELECT count(*) FROM x) AS n) SELECT * FROM w";
    const string summarized_cte_over_scalar = "SELECT * FROM (SUMMARIZE (" + cte_over_scalar + "))";
    const string copied_scalar = "WITH cp AS (COPY (SELECT (WITH x AS (" + string(body) +
                                 ") SELECT count(*) FROM x) AS n) TO 'o.csv') SELECT * FROM cp";
    const string tf_arg = "SELECT * FROM range((WITH w AS (" + string(body) + ") SELECT count(*) FROM w))";
    for (const auto &sql : {cte,
                            "EXPLAIN " + cte,
                            cte + " UNION ALL SELECT 9",
                            nested,
                            derived,
                            joined,
                            scalar,
                            in_lhs,
                            "EXPLAIN " + in_lhs,
                            "CREATE VIEW c.sales.v9 AS " + cte,
                            "CREATE VIEW c.sales.v9 AS " + nested,
                            "CREATE VIEW c.sales.v9 AS " + derived,
                            "CREATE VIEW c.sales.v9 AS " + joined,
                            "CREATE VIEW c.sales.v9 AS " + in_lhs,
                            "CREATE VIEW c.sales.v9 AS " + union_limit,
                            "CREATE VIEW c.sales.v9 AS " + summarized,
                            "CREATE VIEW c.sales.v9 AS " + copied,
                            "CREATE VIEW c.sales.v9 AS " + keyed,
                            "CREATE VIEW c.sales.v9 AS " + versioned,
                            "CREATE TABLE c.sales.z AS " + versioned,
                            "CREATE VIEW c.sales.v9 AS " + nearest,
                            "CREATE VIEW c.sales.v9 AS " + copy_target,
                            versioned_delete,
                            keyed_flat,
                            "CREATE TABLE c.sales.z AS " + keyed_flat,
                            "CREATE VIEW c.sales.v9 AS " + keyed_flat,
                            "CREATE TABLE c.sales.z AS " + cte,
                            "CREATE TABLE c.sales.z AS " + in_lhs,
                            defaulted,
                            set_default,
                            retyped,
                            optioned,
                            partitioned,
                            added_if,
                            set_partitioned,
                            added_field,
                            set_sorted,
                            set_options,
                            schema_with,
                            twice_derived,
                            cte_over_derived,
                            "CREATE VIEW c.sales.v9 AS " + twice_derived,
                            "CREATE VIEW c.sales.v9 AS " + cte_over_derived,
                            cte_over_scalar,
                            "EXPLAIN " + cte_over_scalar,
                            "CREATE VIEW c.sales.v9 AS " + cte_over_scalar,
                            "CREATE TABLE c.sales.z AS " + cte_over_scalar,
                            "CREATE VIEW c.sales.v9 AS " + summarized_cte_over_scalar,
                            "CREATE VIEW c.sales.v9 AS " + copied_scalar,
                            tf_arg,
                            "EXPLAIN " + tf_arg,
                            "CREATE VIEW c.sales.v9 AS " + tf_arg}) {
      const auto error = s.t.QueryError(sql);
      Check(Contains(error, "cannot run on catalog \"c\": a CTE of it writes"),
            "a write nested in a CTE is refused: " + sql + " -> " + error);
    }
    const auto schema_error = s.t.QueryError(schema_set);
    Check(!schema_error.empty() && !Contains(schema_error, "fedtest source refused"),
          "ALTER SCHEMA SET never reaches the catalog, the engine refuses it unshipped: " + schema_error);
    const auto copy_error = s.t.QueryError(copied_scalar);
    Check(Contains(copy_error, "must be at the top level"),
          "a COPY CTE body the optimizer never visits is refused by the engine's own binder unshipped: " + copy_error);
  }
  Check(s.world.Shipped().empty() && s.world.Fragments().empty(),
        "nothing was shipped or planned as a read fragment: shipped " + std::to_string(s.world.Shipped().size()) +
            ", fragments " + std::to_string(s.world.Fragments().size()));
  const auto stream_sql = s.world.StreamSql();
  for (idx_t i = streams; i < stream_sql.size(); i++) {
    Check(StringUtil::StartsWith(stream_sql[i], "SELECT"),
          "binding the refused statement locally read at most the target's schema: " + stream_sql[i]);
  }
  CheckEq(s.world.RemoteRows("SELECT id, name FROM t ORDER BY id"), "1|a;2|b;3|c", "the source's rows are untouched");
  CheckEq(s.world.RemoteRows("SELECT count(*) FROM information_schema.tables WHERE table_name IN ('v9', 'z', 'y')"),
          "0", "no view or table was created at the source");
  CheckEq(s.world.RemoteRows("SELECT count(*) FROM information_schema.schemata WHERE schema_name = 's2'"), "0",
          "no schema was created at the source");
}

FED_TEST(WriteCteOfAStatementKeptLocalIsRefusedByName) {
  Standard s;
  const string cte = "WITH w AS (INSERT INTO c.t SELECT 9, 'z') ";
  for (const auto &sql :
       {cte + "INSERT INTO loc SELECT 9, 'z' FROM w", "EXPLAIN " + cte + "INSERT INTO loc SELECT 9, 'z' FROM w",
        cte + "SELECT * FROM w, loc", "COPY (" + cte + "SELECT * FROM w) TO 'o.csv'",
        "CREATE TABLE loc2 AS " + cte + "SELECT * FROM w, loc",
        "PREPARE p AS " + cte + "INSERT INTO loc SELECT 9, 'z' FROM w",
        "INSERT INTO loc SELECT * FROM (" + cte + "SELECT * FROM w) AS sub",
        "EXPLAIN INSERT INTO loc SELECT * FROM (" + cte + "SELECT * FROM w) AS sub",
        "INSERT INTO loc SELECT (" + cte + "SELECT count(*) FROM w), 'z'",
        "SELECT * FROM (" + cte + "SELECT * FROM w) AS sub, loc",
        "CREATE TYPE e AS ENUM (" + cte + "SELECT 'a' FROM w)",
        "SELECT * FROM (PIVOT c.t ON name IN (" + cte + "SELECT 'a' FROM w) USING sum(id))",
        cte + ", cp AS (COPY (SELECT count(*) FROM w) TO 'o.csv') SELECT * FROM cp"}) {
    const auto error = s.t.QueryError(sql);
    Check(Contains(error, "cannot run on catalog \"c\": a CTE of it writes"),
          "a write CTE of a statement DuckDB keeps local is refused by name: " + sql + " -> " + error);
  }
  const auto copied = s.t.QueryError("COPY (SELECT * FROM (" + cte + "SELECT * FROM w) AS sub) TO 'o.csv'");
  Check(Contains(copied, "must be at the top level"),
        "a COPY the optimizer never visits is refused by the engine's own binder before planning: " + copied);
  const auto mixed = s.t.QueryError("SELECT * FROM (" + cte + "SELECT * FROM w, loc) AS sub");
  Check(Contains(mixed, "must be at the top level"),
        "a derived table the optimizer cannot resolve to one catalog is refused by the engine's own binder: " + mixed);
  Check(s.world.Shipped().empty(), "nothing was shipped: " + std::to_string(s.world.Shipped().size()));
  CheckEq(s.world.RemoteRows("SELECT id, name FROM t ORDER BY id"), "1|a;2|b;3|c", "the source's rows are untouched");
  CheckEq(s.t.Scalar("SELECT count(*) FROM loc"), "1", "the local table is untouched");
  s.t.Query("CREATE TABLE t (id INTEGER, name VARCHAR)");
  for (const string sql : {"WITH w AS (INSERT INTO loc VALUES (7, 'q')) INSERT INTO c.t SELECT id, name FROM w",
                           "WITH w AS (INSERT INTO t SELECT 9, 'z') INSERT INTO c.t SELECT 9, 'z'"}) {
    const auto error = s.t.QueryError(sql);
    Check(!error.empty() && !Contains(error, "a CTE of it writes"),
          "a CTE writing a local table is not blamed for the refused remote root: " + sql + " -> " + error);
  }
  Check(s.world.Shipped().empty(), "nothing was shipped");
  const auto prepared =
      s.t.con.Query("PREPARE q AS WITH w AS (INSERT INTO c.t SELECT $1, 'z') INSERT INTO loc SELECT 9, 'z' FROM w");
  Check(!prepared->HasError(), "a parameterized PREPARE defers its planning: " + prepared->GetError());
  const auto executed = s.t.QueryError("EXECUTE q(9)");
  Check(Contains(executed, "a CTE of it writes"), "its EXECUTE is refused by name: " + executed);
  const auto explained = s.t.QueryError("EXPLAIN EXECUTE q(9)");
  Check(Contains(explained, "a CTE of it writes"), "and so is EXPLAIN of its EXECUTE: " + explained);
  Check(s.world.Shipped().empty(), "nothing was shipped");
  CheckEq(s.t.Scalar("SELECT count(*) FROM loc"), "1", "the local table is untouched");
}

FED_TEST(WriteCteIntoALocalTableRunsBesideACatalogRead) {
  Standard s;
  const string cte = "WITH w AS (INSERT INTO loc VALUES (7, 'q') RETURNING *) ";
  CheckEq(s.t.Scalar(cte + "SELECT count(*) FROM c.t, w"), "3",
          "a CTE writing a local table beside a read of the catalog runs, the read joined to the CTE's row");
  CheckEq(s.t.Scalar("WITH w AS (INSERT INTO loc VALUES (8, 'r') RETURNING *) SELECT count(*) FROM c.sales.orders, w"),
          "2", "so does one over a table of another database of the catalog");
  CheckEq(s.t.Scalar("WITH w AS (INSERT INTO loc VALUES (9, 's')) SELECT count(*) FROM c.sales.orders"), "2",
          "and so does the form whose CTE nothing reads, its write still executed");
  CheckEq(s.t.Scalar("SELECT count(*) FROM loc"), "4", "and all three local writes landed");
  const auto explained = s.t.con.Query("EXPLAIN " + cte + "SELECT count(*) FROM c.t, w");
  Check(!explained->HasError(), "EXPLAIN of it plans: " + explained->GetError());
  CheckEq(s.t.Scalar("WITH w AS (UPDATE loc SET name = 'u' WHERE id = 7 RETURNING *) SELECT count(*) FROM c.t, w"), "3",
          "an UPDATE CTE on the local table runs beside the read too");
  CheckEq(s.t.Scalar("WITH w AS (DELETE FROM loc WHERE id > 1 RETURNING *) SELECT count(*) FROM c.t, w"), "9",
          "and so does a DELETE CTE, the read joined to the three deleted rows");
  CheckEq(s.t.Scalar("SELECT count(*) FROM loc"), "1", "the local table saw the update and the delete");
  Check(s.world.Shipped().empty(), "nothing was shipped as a statement");
  CheckEq(s.world.RemoteRows("SELECT id, name FROM t ORDER BY id"), "1|a;2|b;3|c", "the source's rows are untouched");
}

FED_TEST(DeeplyNestedDerivedTablesPlanPromptly) {
  Standard s;
  string sql = "SELECT id FROM c.t";
  for (int depth = 0; depth < 24; depth++) {
    sql = "SELECT * FROM (" + sql + ") AS d" + std::to_string(depth);
  }
  const auto started = std::chrono::steady_clock::now();
  CheckEq(s.t.Scalar("SELECT count(*) FROM (" + sql + ") AS outermost"), "3", "the nested read answers");
  const auto seconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - started).count();
  Check(seconds < 10, "24 nested derived tables plan in linear time: " + std::to_string(seconds) + " s");
}

FED_TEST(AddColumnWithASubqueryDefaultIsRefusedBeforeAnythingShips) {
  Standard s;
  const auto error = s.t.QueryError(
      "ALTER TABLE c.sales.orders ADD COLUMN z INTEGER DEFAULT (WITH w AS (INSERT INTO c.t SELECT 9, 'z') SELECT "
      "count(*) FROM w)");
  Check(Contains(error, "cannot be served as one result"),
        "the engine refuses the expanded ALTER as a batch: " + error);
  Check(s.world.Shipped().empty(), "nothing was shipped: " + std::to_string(s.world.Shipped().size()));
  CheckEq(s.world.RemoteRows("SELECT id, name FROM t ORDER BY id"), "1|a;2|b;3|c", "the source's rows are untouched");
}

FED_TEST(WriteDdlAnswersTheProductResultShape) {
  Standard s;
  auto created = s.t.Query("CREATE TABLE c.sales.y (i INTEGER)");
  Check(created->GetNames().size() == 1 && created->GetNames()[0] == FEDERATION_WRITE_COUNT_COLUMN &&
            created->RowCount() == 0,
        "CREATE TABLE answers an empty Count column");
  CheckEq(s.t.Scalar("CREATE TABLE c.sales.z AS SELECT * FROM c.sales.orders"), "2",
          "CREATE TABLE AS answers the rows the source wrote");
  auto dropped = s.t.Query("DROP TABLE c.sales.z");
  Check(dropped->GetNames().size() == 1 && dropped->GetNames()[0] == FEDERATION_WRITE_SUCCESS_COLUMN &&
            dropped->RowCount() == 0,
        "DROP TABLE answers an empty Success column");
}

FED_TEST(WriteReturningIsRefused) {
  Standard s;
  auto error = s.t.QueryError("INSERT INTO c.t VALUES (5, 'e') RETURNING id");
  Check(Contains(error, "INSERT ... RETURNING is not supported on catalog \"c\""), "INSERT RETURNING: " + error);
  Check(Contains(error, "Athena answers a write with a row count, not rows") && !Contains(error, "POST /execute"),
        "the refusal speaks of the source, not a wire verb: " + error);
  error = s.t.QueryError("UPDATE c.t SET name = 'q' RETURNING id");
  Check(Contains(error, "UPDATE ... RETURNING"), "UPDATE RETURNING: " + error);
  error = s.t.QueryError("DELETE FROM c.t RETURNING id");
  Check(Contains(error, "DELETE ... RETURNING"), "DELETE RETURNING: " + error);
  error = s.t.QueryError(
      "MERGE INTO c.t USING c.t AS src ON c.t.id = src.id WHEN MATCHED THEN UPDATE SET name = src.name RETURNING *");
  Check(Contains(error, "MERGE INTO ... RETURNING"), "MERGE RETURNING: " + error);
  Check(s.world.Shipped().empty(), "nothing was shipped");
}

FED_TEST(WriteReadingALocalTableIsRefused) {
  Standard s;
  auto error = s.t.QueryError("INSERT INTO c.t SELECT * FROM loc");
  Check(Contains(error, "INSERT cannot run on catalog \"c\""), "PlanInsert refuses: " + error);
  Check(Contains(error, "move those rows into a table at the source first") && !Contains(error, ".md"),
        "the refusal says what to do instead of citing a document: " + error);
  Check(Contains(error, "reads a local table on this side") && !Contains(error, "Name the table as"),
        "the refusal names the local read, not the target's spelling: " + error);
  error = s.t.QueryError("CREATE TABLE c.x AS SELECT * FROM loc");
  Check(Contains(error, "CREATE TABLE AS cannot run") && Contains(error, "reads a local table on this side"),
        "PlanCreateTableAs refuses and names the local read: " + error);
  error = s.t.QueryError("UPDATE c.t SET name = (SELECT max(name) FROM loc)");
  Check(Contains(error, "UPDATE cannot run") && Contains(error, "reads a local table on this side"),
        "PlanUpdate refuses and names the local read: " + error);
  error = s.t.QueryError("DELETE FROM c.t WHERE id IN (SELECT id FROM loc)");
  Check(Contains(error, "DELETE cannot run") && Contains(error, "reads a local table on this side"),
        "PlanDelete refuses and names the local read: " + error);
  error =
      s.t.QueryError("MERGE INTO c.t USING loc AS src ON c.t.id = src.id WHEN MATCHED THEN UPDATE SET name = src.name");
  Check(Contains(error, "MERGE INTO cannot run") && Contains(error, "reads a local table on this side"),
        "PlanMergeInto refuses and names the local read: " + error);
  error = s.t.QueryError("MERGE INTO c.t USING loc AS src ON c.t.id = src.id WHEN MATCHED THEN DO NOTHING");
  Check(Contains(error, "MERGE INTO cannot run"), "a MERGE with no action to plan is refused too: " + error);
  Check(s.world.Shipped().empty(), "nothing was shipped");
}

FED_TEST(WriteCopyFromAFileNamesTheLocalRead) {
  Standard s;
  s.t.Query("COPY (SELECT 5 AS oid, 7 AS amount) TO 'fed_copy_probe.csv' (HEADER)");
  const auto error = s.t.QueryError("COPY c.sales.orders FROM 'fed_copy_probe.csv'");
  std::remove("fed_copy_probe.csv");
  Check(Contains(error, "cannot run on catalog \"c\"") &&
            Contains(error, "reads the table function read_csv on this side") &&
            Contains(error, "move those rows into a table at the source first") &&
            !Contains(error, "Name the table as"),
        "a COPY from a local file is refused for the file it reads: " + error);
  Check(s.world.Shipped().empty(), "nothing was shipped");
}

FED_TEST(WriteLocalReadBehindACteIsNamedOnlyWhenPlannedUnderTheWrite) {
  Standard s;
  auto error = s.t.QueryError("WITH rows AS (SELECT * FROM loc) INSERT INTO c.t SELECT * FROM rows");
  Check(Contains(error, "reads a local table on this side"), "an inlined CTE's local read is named: " + error);
  error = s.t.QueryError("WITH rows AS MATERIALIZED (SELECT * FROM loc) INSERT INTO c.t SELECT * FROM rows");
  Check(Contains(error, "The table it writes is c.main.t") && !Contains(error, "This statement reads"),
        "a materialized CTE plans beside the write, so its read is not seen and the target sentence is used: " + error);
  Check(s.world.Shipped().empty(), "nothing was shipped");
}

FED_TEST(WriteTargetShadowedByACteIsRefusedBeforeShipping) {
  Standard s("", [](TestWorld &world) { world.default_schema = "sales"; });
  const auto before = s.t.Scalar("SELECT count(*) FROM c.sales.orders");
  const auto shipped_before = s.world.Shipped().size();
  s.t.Query("USE c.sales");
  const auto error =
      s.t.QueryError("WITH orders AS (SELECT oid FROM c.sales.orders WHERE amount < 0) DELETE FROM orders");
  const auto unnamed = s.t.QueryError("WITH x AS (SELECT oid FROM c.sales.orders) DELETE FROM x");
  const auto updated = s.t.QueryError("WITH orders AS (SELECT oid FROM c.sales.orders) UPDATE orders SET amount = 1");
  s.t.Query("USE memory");
  const auto merged = s.t.QueryError(
      "WITH orders AS (SELECT oid FROM c.sales.orders) MERGE INTO orders USING c.sales.orders AS s ON orders.oid = "
      "s.oid "
      "WHEN MATCHED THEN DELETE");
  Check(Contains(error, "Can only delete from base table") && Contains(error, "rather than the CTE"),
        "a DELETE from a CTE named like the table is refused with DuckDB's own words and a hint: " + error);
  Check(Contains(merged, "Can only merge into base tables! Name it catalog.database.table"),
        "a MERGE into a CTE is refused the same way, with the hint: " + merged);
  Check(Contains(unnamed, "Can only delete from base table"),
        "a DELETE from a CTE with no table of that name is refused the same way: " + unnamed);
  Check(Contains(updated, "Can only update base table"), "an UPDATE of a CTE is refused the same way: " + updated);
  CheckEq(s.t.Scalar("SELECT count(*) FROM c.sales.orders"), before, "no row was deleted");
  Check(s.world.Shipped().size() == shipped_before, "nothing was shipped for a CTE target");
}

FED_TEST(WriteDdlIsShippedWhole) {
  Standard s;
  s.t.Query("CREATE TABLE c.sales.y (i INTEGER)");
  auto shipped = s.LastShipped();
  CheckEq(shipped.sql, "CREATE TABLE sales.y(i INTEGER);", "CREATE TABLE shipped without the catalog");
  Check(shipped.is_ddl, "DDL is flagged as DDL");
  s.t.Query("ALTER TABLE c.sales.y RENAME TO y2");
  CheckEq(s.LastShipped().sql, "ALTER TABLE sales.y RENAME TO y2;",
          "a source with no rendering of its own ships the rename target as DuckDB prints it");
  const auto dotted = s.t.QueryError("ALTER TABLE c.sales.y2 RENAME TO \"marketing.y\"");
  Check(Contains(dotted, "has a dot in it") && s.LastShipped().sql == "ALTER TABLE sales.y RENAME TO y2;",
        "a dotted new name is refused before anything is sent: " + dotted);
  s.t.Query("ALTER TABLE c.sales.y2 RENAME TO y");
  s.t.Query("ALTER TABLE c.sales.y ADD COLUMN z INTEGER");
  CheckEq(s.LastShipped().sql, "ALTER TABLE sales.y ADD COLUMN z INTEGER;", "ALTER shipped");
  s.t.Query("DROP TABLE c.sales.y");
  CheckEq(s.LastShipped().sql, "DROP TABLE sales.y;", "DROP shipped");
  for (const char *sql : {"CREATE TABLE c.y (i INTEGER)", "COMMENT ON TABLE c.t IS 'x'"}) {
    const auto error = s.t.QueryError(sql);
    Check(Contains(error, "Name the database") && s.LastShipped().sql == "DROP TABLE sales.y;",
          string(sql) + " would print its schema unqualified and is refused instead: " + error);
  }
  const auto main_error = s.t.QueryError("DROP TABLE c.main.t");
  Check(Contains(main_error, "in database main") && s.LastShipped().sql == "DROP TABLE sales.y;",
        "a DDL naming the database main is refused for that name: " + main_error);
  s.t.Query("CREATE SCHEMA c.s2");
  CheckEq(s.LastShipped().sql, "CREATE SCHEMA s2;", "CREATE SCHEMA shipped");
  auto error = s.t.QueryError("DROP SCHEMA c.sales");
  Check(Contains(error, "fedtest source refused") && Contains(error, "depend"),
        "the source's refusal is reported: " + error);
}

FED_TEST(WriteViewBodyIsCheckedByTheDialectAlone) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  world.Remote("CREATE SCHEMA sales");
  world.Remote("CREATE TABLE sales.tz (k INTEGER, ts TIMETZ, amt INTEGER)");
  world.Remote("INSERT INTO sales.tz VALUES (1, '10:00:00+02', 5), (2, '11:00:00-01', 7)");
  world.discover = [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                      optional_ptr<ClientContext>) {
    AddTable(catalog, state, TableSpec{"sales", "tz", "k INTEGER, ts TIMETZ, amt INTEGER", optional_idx(2)});
    FederationCatalog::SourceDeclarations declarations;
    declarations.dialect = FederationDialect::FOREIGN;
    declarations.dialect_name = "postgres";
    catalog.DeclareSource(declarations);
  };
  AttachTest(t);
  t.Query("CALL enable_logging('athena')");
  const char *body = "SELECT ts, sum(amt) FROM c.sales.tz GROUP BY ts";
  t.Rows(body);
  Check(AnyContains(LogLines(t, "Athena query: pushdown declined"), "pushdown declined on c"),
        "a read of that shape is declined for the text-form rewrite it would need");
  t.Query(string("CREATE VIEW c.sales.by_ts AS ") + body);
  auto shipped = world.Shipped();
  Check(!shipped.empty() && shipped.back().is_ddl &&
            shipped.back().sql == "CREATE VIEW sales.by_ts AS SELECT ts, sum(amt) FROM sales.tz GROUP BY ts;",
        "the same body ships as a view, which needs no text-form rewrite: " +
            (shipped.empty() ? string("<nothing shipped>") : shipped.back().sql));
}

FED_TEST(WriteCtasBodyOutsideTheDialectIsRefusedBeforeItShips) {
  Standard s("", [](TestWorld &world) {
    world.Remote("CREATE SCHEMA other");
    world.Remote("CREATE TABLE other.src (id INTEGER)");
    world.Remote("INSERT INTO other.src VALUES (1), (2)");
    ExtendDiscover(world, [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state) {
      AddTable(catalog, state, TableSpec{"other", "src", "id INTEGER", optional_idx(2)});
      FederationCatalog::SourceDeclarations declarations;
      declarations.dialect = FederationDialect::FOREIGN;
      declarations.dialect_name = "postgres";
      catalog.DeclareSource(declarations);
    });
  });
  s.t.Query("CALL enable_logging('athena')");
  const auto shipped = s.world.Shipped().size();
  const auto error =
      s.t.QueryError("CREATE TABLE c.other.n AS SELECT DISTINCT ON (id) id FROM c.other.src ORDER BY id");
  Check(Contains(error,
                 "Athena write: CREATE TABLE AS cannot run on catalog \"c\": a write is sent to Athena as one "
                 "statement, so every table it reads must be in that catalog and the query it reads must be "
                 "one the catalog pushes down"),
        "a CTAS whose body the dialect declines is refused by the write gate before it ships: " + error);
  Check(AnyContains(LogLines(s.t, "Athena query: pushdown declined"), "pushdown declined on c"),
        "the decline log identifies the catalog without statement content");
  Check(s.world.Shipped().size() == shipped, "nothing was shipped: " + s.LastShipped().sql);
  s.t.Query("CREATE TABLE c.other.m AS SELECT id FROM c.other.src WHERE id > 1");
  Check(Contains(s.LastShipped().sql, "CREATE TABLE other.m AS") && Contains(s.LastShipped().sql, "FROM other.src"),
        "a CTAS body inside the dialect still ships: " + s.LastShipped().sql);
}

FED_TEST(WriteDefaultShipStatementRefuses) {
  Standard s("", [](TestWorld &world) { world.use_base_ship = true; });
  auto error = s.t.QueryError("INSERT INTO c.t VALUES (9, 'z')");
  Check(Contains(error, "is a fedtest source and cannot run a statement"),
        "the default ShipStatement names the kind: " + error);
}

FED_TEST(WriteReadOnlyAttachRefusesInCoreWording) {
  Standard s(", READ_ONLY");
  CheckEq(s.t.Scalar("SELECT readonly FROM duckdb_databases() WHERE database_name = 'c'"), "true", "read-only");
  CheckEq(s.t.Scalar("SELECT count(*) FROM c.t"), "3", "reads still work");
  auto error = s.t.QueryError("INSERT INTO c.t VALUES (9, 'z')");
  Check(Contains(error,
                 "Cannot execute statement of type \"INSERT\" on database \"c\" which is attached in "
                 "read-only mode"),
        "INSERT on a read-only attach: " + error);
  error = s.t.QueryError("UPDATE c.t SET name = 'q'");
  Check(Contains(error, "read-only mode"), "UPDATE: " + error);
  error = s.t.QueryError("DELETE FROM c.t");
  Check(Contains(error, "read-only mode"), "DELETE: " + error);
  error = s.t.QueryError("MERGE INTO c.t USING c.t AS src ON c.t.id = src.id WHEN MATCHED THEN DELETE");
  Check(Contains(error, "read-only mode"), "MERGE: " + error);
  error = s.t.QueryError("CREATE TABLE c.y (i INTEGER)");
  Check(Contains(error, "read-only mode"), "CREATE on a read-only attach: " + error);
  Check(s.world.Shipped().empty(), "nothing was shipped");
}

FED_TEST(TransactionReadOnlyTransactionsSendNothing) {
  Standard s;
  s.t.Query("BEGIN");
  CheckEq(s.t.Scalar("SELECT count(*) FROM c.t"), "3", "a read in an explicit transaction");
  s.t.Query("COMMIT");
  s.t.Query("BEGIN");
  s.t.Query("SELECT count(*) FROM c.t");
  s.t.Query("ROLLBACK");
  Check(s.world.Statements().empty(), "no BEGIN, COMMIT or ROLLBACK reaches the source");
  auto fragments = s.world.Fragments();
  Check(!fragments.empty() && fragments.back().transaction_id.empty(), "and no transaction id on the reads");
}

FED_TEST(TransactionOpenRemoteIdTravelsAndCommits) {
  Standard s;
  s.t.Query("BEGIN");
  s.t.Query("SELECT 1 FROM c.t LIMIT 1");
  OpenRemote(s.t, "txn-commit");
  CheckEq(s.t.Scalar("SELECT count(*) FROM c.t"), "3", "a read inside the remote transaction");
  auto fragments = s.world.Fragments();
  Check(!fragments.empty() && fragments.back().transaction_id == "txn-commit", "the read carries the id");
  const auto endpoint = Endpoint(s.t);
  const auto generation = Generation(endpoint);
  PublishProbe(s.t, endpoint);
  Check(ProbeCached(s.t, endpoint), "a result schema cached for the endpoint before the commit");
  s.t.Query("COMMIT");
  CheckEq(std::to_string(Generation(endpoint) - generation), "1",
          "the commit moves the endpoint's schema cache generation once");
  Check(!ProbeCached(s.t, endpoint), "and forgets the connection's cached result schemas for the endpoint");
  auto statements = s.world.Statements();
  Check(statements.size() == 1, "one statement on commit");
  if (!statements.empty()) {
    CheckEq(statements[0].sql, FEDERATION_COMMIT_SQL, "COMMIT forwarded");
    CheckEq(statements[0].transaction_id, "txn-commit", "with the id");
    Check(statements[0].had_context, "a commit runs with the query's context");
  }
  s.t.Query("SELECT count(*) FROM c.t");
  Check(s.world.Fragments().back().transaction_id.empty(), "the id is gone after commit");
}

FED_TEST(TransactionCommitFailureFailsTheCommit) {
  Standard s("", [](TestWorld &world) { world.execute_error = "fedtest: conflict"; });
  s.t.Query("BEGIN");
  s.t.Query("SELECT 1 FROM c.t LIMIT 1");
  OpenRemote(s.t, "txn-fail");
  auto error = s.t.QueryError("COMMIT");
  Check(Contains(error, "commit on catalog \"c\" failed and the transaction was not committed: fedtest: conflict"),
        "a refused commit is a failed COMMIT: " + error);
  Check(Contains(error, "was not committed"), "and says so: " + error);
}

FED_TEST(TransactionDefaultExecuteStatementRefusesTheCommit) {
  Standard s("", [](TestWorld &world) { world.use_base_execute = true; });
  s.t.Query("BEGIN");
  s.t.Query("SELECT 1 FROM c.t LIMIT 1");
  OpenRemote(s.t, "txn-base");
  auto error = s.t.QueryError("COMMIT");
  Check(Contains(error, "a fedtest source has no verb for running a statement"),
        "the default ExecuteStatement answers an error: " + error);
}

FED_TEST(TransactionRollbackIsForwardedAndNeverThrows) {
  Standard s("", [](TestWorld &world) { world.execute_error = "fedtest: rollback refused"; });
  s.t.Query("CALL enable_logging('athena')");
  s.t.Query("BEGIN");
  s.t.Query("SELECT 1 FROM c.t LIMIT 1");
  OpenRemote(s.t, "txn-rb");
  const auto endpoint = Endpoint(s.t);
  const auto generation = Generation(endpoint);
  CheckNoThrow([&] { s.t.Query("ROLLBACK"); }, "a refused rollback does not fail ROLLBACK");
  CheckEq(std::to_string(Generation(endpoint) - generation), "1",
          "even a refused rollback moves the endpoint's schema cache generation once");
  auto statements = s.world.Statements();
  Check(statements.size() == 1 && statements[0].sql == FEDERATION_ROLLBACK_SQL &&
            statements[0].transaction_id == "txn-rb",
        "ROLLBACK forwarded with the id");
  auto lines = s.t.Rows(
      "SELECT message FROM duckdb_logs WHERE type = 'athena' AND message LIKE 'Athena write: rollback at the source%'");
  Check(lines.size() == 1 && Contains(lines[0], "catalog \"c\"") && !Contains(lines[0], "fedtest: rollback refused"),
        "one log line names the catalog without source refusal content: " +
            (lines.empty() ? string("<none>") : lines[0]));
}

FED_TEST(TransactionAbandonedWithTheConnectionRollsBack) {
  Standard s;
  {
    Connection other(s.t.db);
    other.Query("BEGIN");
    auto result = other.Query("SELECT 1 FROM c.t LIMIT 1");
    Check(!result->HasError(), "read on the second connection");
    auto &context = *other.context;
    auto &catalog = GetFedCatalog(context, "c");
    Transaction::Get(context, catalog.GetAttached()).Cast<FederationTransaction>().SetRemoteId("txn-gone");
  }
  auto statements = s.world.Statements();
  Check(statements.size() == 1 && statements[0].sql == FEDERATION_ROLLBACK_SQL &&
            statements[0].transaction_id == "txn-gone",
        "closing the connection rolls the remote transaction back");
}

FED_TEST(TransactionStateAccessors) {
  Standard s;
  s.t.Query("BEGIN");
  s.t.Query("SELECT 1 FROM c.t LIMIT 1");
  auto &context = s.t.Context();
  auto &catalog = GetFedCatalog(context, "c");
  auto &txn = Transaction::Get(context, catalog.GetAttached()).Cast<FederationTransaction>();
  Check(!txn.RemoteOpen() && txn.RemoteId().empty(), "nothing open before a write");
  CheckEq(catalog.OpenRemoteTransactionId(context), "", "no open id");
  txn.SetRemoteId("abc");
  Check(txn.RemoteOpen(), "open after SetRemoteId");
  CheckEq(catalog.OpenRemoteTransactionId(context), "abc", "the catalog reads it");
  txn.ClearRemoteId();
  Check(!txn.RemoteOpen(), "closed after ClearRemoteId");
  s.t.Query("COMMIT");
  Check(s.world.Statements().empty(), "a cleared id sends nothing");
}

FED_TEST(TransactionCheckpointIsANoOp) {
  Standard s;
  auto result = s.t.con.Query("CHECKPOINT c");
  Check(!result->HasError() || !Contains(result->GetError(), "INTERNAL"),
        "CHECKPOINT of a federation catalog does nothing harmful: " + (result->HasError() ? result->GetError() : ""));
  CheckEq(s.t.Scalar("SELECT count(*) FROM c.t"), "3", "the catalog still answers");
}

FED_TEST(WriteToAViewIsRefusedBeforeShipping) {
  Standard s;
  for (auto sql :
       {"INSERT INTO c.v VALUES (9)", "UPDATE c.v SET id = 1", "DELETE FROM c.v",
        "MERGE INTO c.v AS dst USING c.t AS src ON dst.id = src.id WHEN MATCHED THEN UPDATE SET id = src.id"}) {
    auto error = s.t.QueryError(sql);
    Check(Contains(error, "\"v\" in catalog \"c\"") && Contains(error, "view"), string("refused as a view: ") + error);
  }
  Check(s.world.Shipped().empty(), "no write reached the source");
  CheckEq(s.t.Scalar("INSERT INTO c.t VALUES (4, 'd')"), "1", "a table still takes the write");
}

FED_TEST(WriteTargetLookupUsesTheCatalogDefaultSchema) {
  Standard s("", [](TestWorld &world) {
    world.Remote("CREATE TABLE sales.v (id INTEGER)");
    world.Remote("SET schema = 'sales'");
    world.default_schema = "sales";
    auto discover = world.discover;
    world.discover = [discover](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                                optional_ptr<ClientContext> context) {
      discover(catalog, state, context);
      AddTable(catalog, state, TableSpec{"sales", "v", "id INTEGER", optional_idx(0)});
    };
  });
  CheckEq(s.t.Scalar("INSERT INTO c.v VALUES (9)"), "1", "a view in main cannot block the default schema's table");
  CheckEq(s.LastShipped().sql, "INSERT INTO sales.v (VALUES (9))", "the target ships with the database it resolved in");
  CheckEq(s.t.Scalar("UPDATE c.v SET id = 10"), "1", "UPDATE resolves the same target");
  CheckEq(s.LastShipped().sql, "UPDATE sales.v SET id = 10", "the UPDATE target is named with its database");
  CheckEq(s.t.Scalar("DELETE FROM c.v"), "1", "DELETE resolves the same target");
  CheckEq(s.LastShipped().sql, "DELETE FROM sales.v", "the DELETE target is named with its database");
  s.t.Query("USE c.sales");
  CheckEq(s.t.Scalar("INSERT INTO v VALUES (11)"), "1", "an unqualified write uses the selected schema");
  CheckEq(s.LastShipped().sql, "INSERT INTO sales.v (VALUES (11))", "the selected schema travels with the target");
  const auto error = s.t.QueryError("INSERT INTO c.main.v VALUES (12)");
  Check(Contains(error, "\"v\" in catalog \"c\"") && Contains(error, "view"), "an explicit view is still refused");
  s.t.Query("PREPARE p AS INSERT INTO c.v VALUES (13)");
  CheckEq(s.t.Scalar("EXECUTE p"), "1", "a prepared write resolves the same target");
  CheckEq(s.LastShipped().sql, "INSERT INTO sales.v (VALUES (13))", "the prepared write names the database");
  s.t.Query("BEGIN");
  CheckEq(s.t.Scalar("INSERT INTO c.v VALUES (14)"), "1",
          "a write inside an explicit transaction resolves the same target");
  s.t.Query("COMMIT");
  CheckEq(s.LastShipped().sql, "INSERT INTO sales.v (VALUES (14))", "the transactional write names the database");
  Check(s.world.Shipped().size() == 6, "only the table writes reached the source");
}

FED_TEST(WriteToDefaultSchemaViewIsRefusedBeforeShipping) {
  Standard s("", [](TestWorld &world) {
    world.Remote("CREATE VIEW sales.t AS SELECT * FROM main.t");
    world.Remote("SET schema = 'sales'");
    world.default_schema = "sales";
    auto discover = world.discover;
    world.discover = [discover](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                                optional_ptr<ClientContext> context) {
      discover(catalog, state, context);
      AddView(catalog, state, "sales", "t", "id INTEGER, name VARCHAR", "SELECT * FROM main.t");
    };
  });
  for (auto sql : {"INSERT INTO c.t VALUES (9, 'z')", "UPDATE c.t SET id = 9", "DELETE FROM c.t",
                   "MERGE INTO c.t AS dst USING c.sales.orders AS src ON dst.id = src.oid "
                   "WHEN MATCHED THEN UPDATE SET id = src.oid"}) {
    const auto error = s.t.QueryError(sql);
    Check(Contains(error, "\"t\" in catalog \"c\"") && Contains(error, "view"),
          string("the default schema's view is refused: ") + error);
  }
  Check(s.world.Shipped().empty(), "no view write reached the source despite the same-named table in main");
}

FED_TEST(WriteTwoPartTargetRefusalNamesTheDatabase) {
  Standard s("", [](TestWorld &world) { world.default_schema = "sales"; });
  for (auto sql : {"INSERT INTO c.orders VALUES (9, 1)", "INSERT INTO c.orders SELECT 9, 1"}) {
    const auto error = s.t.QueryError(sql);
    Check(Contains(error,
                   "and DuckDB kept this one on this side although its plan reads no table: usually its table "
                   "was not named with its database, or the catalog declined it, which a pushdown declined log "
                   "line reports after CALL enable_logging(") &&
              Contains(error,
                       "); an expression, macro, view or table DuckDB will not ship has the same effect. The "
                       "table it writes is c.sales.orders.") &&
              !Contains(error, "every table it reads"),
          string("a two-part target that reads no table is refused with the usual causes and its name: ") + error);
  }
  s.t.Query("CREATE MACRO new_id() AS CAST(random() * 1000000 AS INTEGER)");
  s.t.Query("CALL enable_logging('athena')");
  s.t.Rows("SELECT count(*) FROM c.sales.orders, range(2) r");
  Check(LogLines(s.t, "Athena query: pushdown declined").size() == 1, "the control decline is logged");
  const auto macro = s.t.QueryError("INSERT INTO c.sales.orders VALUES (new_id(), 1)");
  Check(Contains(macro, "although its plan reads no table") &&
            Contains(macro, "an expression, macro, view or table DuckDB will not ship") &&
            !Contains(macro, "so either"),
        "a local macro keeps a fully named insert on this side without the catalog being asked: " + macro);
  Check(LogLines(s.t, "Athena query: pushdown declined").size() == 1, "no decline was logged for the macro insert");
  const auto folded_join =
      s.t.QueryError("INSERT INTO c.sales.orders SELECT v.a, v.b FROM (VALUES (9, 1)) v(a, b) LEFT JOIN loc ON false");
  Check(Contains(folded_join, "although its plan reads no table") &&
            Contains(folded_join, "view or table DuckDB will not ship"),
        "a local table the optimizer removed from the plan falls under the same family: " + folded_join);
  const auto merged = s.t.QueryError(
      "MERGE INTO c.orders USING (VALUES (5, 50)) s(oid, amount) ON false WHEN NOT MATCHED THEN INSERT VALUES "
      "(s.oid, s.amount)");
  Check(Contains(merged, "although its plan reads no table") &&
            Contains(merged, "The table it writes is c.sales.orders."),
        "a MERGE whose target scan the optimizer removed still names its table: " + merged);
  for (auto sql :
       {"UPDATE c.orders SET amount = 1", "DELETE FROM c.orders",
        "MERGE INTO c.orders USING c.sales.orders AS src ON c.orders.oid = src.oid WHEN MATCHED THEN DELETE"}) {
    const auto error = s.t.QueryError(sql);
    Check(Contains(error, "The table it writes is c.sales.orders") &&
              Contains(error, "keep it and every table it reads in catalog \"c\" named with its database") &&
              !Contains(error, "Name the table as"),
          string("a two-part target that reads its table is refused with its three-part name: ") + error);
  }
  const auto prepared = s.t.QueryError("PREPARE p AS INSERT INTO c.orders VALUES (9, 1)");
  Check(Contains(prepared, "reads no table") && Contains(prepared, "The table it writes is c.sales.orders."),
        "a prepared two-part write is refused the same way: " + prepared);
  for (auto sql : {"DELETE FROM c.orders WHERE false", "UPDATE c.orders SET amount = 1 WHERE 1 = 0",
                   "INSERT INTO c.sales.orders SELECT id, id FROM loc WHERE false",
                   "INSERT INTO c.orders SELECT 1, 1 WHERE false"}) {
    const auto error = s.t.QueryError(sql);
    Check(Contains(error, "keep it and every table it reads") && !Contains(error, "reads no table"),
          string("a plan the optimizer emptied is not called no table: ") + error);
  }
  const auto pushed = s.t.QueryError("INSERT INTO c.orders SELECT * FROM c.sales.orders WHERE false");
  Check(Contains(pushed, "keep it and every table it reads") && !Contains(pushed, "reads no table"),
        "a SELECT the engine pushes alone comes back as the catalog's own scan: " + pushed);
  for (auto toggle : {"SET enable_optimizer = false", "SET disabled_optimizers = 'remote_pushdown'"}) {
    s.t.Query(toggle);
    for (auto sql : {"INSERT INTO c.orders VALUES (9, 1)", "UPDATE c.orders SET amount = 1",
                     "INSERT INTO c.sales.orders VALUES (9, 1)"}) {
      const auto error = s.t.QueryError(sql);
      Check(Contains(error, "remote pushdown optimizer is off, so no write is pushed down to Athena") &&
                Contains(error, "The table it writes is c.sales.orders") && !Contains(error, "reads no table") &&
                !Contains(error, "named with its database"),
            string(toggle) + ": with the pushdown optimizer off the message says so and claims no cause: " + error);
    }
    s.t.Query("RESET enable_optimizer");
    s.t.Query("RESET disabled_optimizers");
  }
  s.t.Query("BEGIN");
  Check(Contains(s.t.QueryError("UPDATE c.orders SET amount = 2"), "The table it writes is c.sales.orders"),
        "a two-part write inside an explicit transaction is refused the same way");
  s.t.Query("ROLLBACK");
  Check(s.world.Shipped().empty(), "nothing was shipped");
  CheckEq(s.t.Scalar("INSERT INTO c.sales.orders VALUES (9, 1)"), "1", "the three-part name ships");
  CheckEq(s.LastShipped().sql, "INSERT INTO sales.orders (VALUES (9, 1))", "named with its database on the wire");
}

FED_TEST(WriteSourcesUnderUseShipWithTheSelectedSchema) {
  Standard s("", [](TestWorld &world) {
    world.Remote("CREATE TABLE src (id INTEGER)");
    world.Remote("CREATE SCHEMA other");
    world.Remote("CREATE TABLE other.v (id INTEGER)");
    world.Remote("CREATE TABLE other.src (id INTEGER)");
    world.Remote("INSERT INTO other.src VALUES (1), (2)");
    world.Remote("SET schema = 'sales'");
    world.default_schema = "sales";
    ExtendDiscover(world, [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state) {
      AddTable(catalog, state, TableSpec{"", "src", "id INTEGER"});
      AddTable(catalog, state, TableSpec{"other", "v", "id INTEGER"});
      AddTable(catalog, state, TableSpec{"other", "src", "id INTEGER", optional_idx(2)});
    });
  });
  s.t.Query("USE c.other");
  CheckEq(s.t.Scalar("INSERT INTO v SELECT * FROM src"), "2", "the rows of the selected schema's source arrive");
  CheckEq(s.LastShipped().sql, "INSERT INTO other.v SELECT * FROM other.src",
          "target and source both carry the selected schema");
  s.t.Query("UPDATE v SET id = v.id + 10 FROM src WHERE v.id = src.id");
  Check(Contains(s.LastShipped().sql, "UPDATE other.v SET") && Contains(s.LastShipped().sql, "FROM other.src"),
        "UPDATE ... FROM names both tables: " + s.LastShipped().sql);
  s.t.Query("DELETE FROM v USING src WHERE v.id = src.id");
  Check(Contains(s.LastShipped().sql, "DELETE FROM other.v USING other.src"),
        "DELETE ... USING names both tables: " + s.LastShipped().sql);
  s.t.Query("MERGE INTO v USING src ON v.id = src.id WHEN MATCHED THEN DELETE");
  Check(Contains(s.LastShipped().sql, "MERGE INTO other.v USING other.src"),
        "MERGE ... USING names both tables: " + s.LastShipped().sql);
  CheckEq(s.t.Scalar("WITH src AS (SELECT 99 AS id) INSERT INTO v SELECT id FROM src"), "1",
          "a CTE named like a table is read as the CTE");
  Check(Contains(s.LastShipped().sql, "INSERT INTO other.v") && !Contains(s.LastShipped().sql, "other.src"),
        "the CTE keeps its bare name on the wire: " + s.LastShipped().sql);
  CheckEq(s.t.Scalar("WITH src AS (SELECT id FROM src WHERE id = 2) INSERT INTO v SELECT id FROM src"), "1",
          "inside its own body a CTE's name is the table");
  Check(Contains(s.LastShipped().sql, "FROM other.src WHERE (id = 2)") &&
            Contains(s.LastShipped().sql, "INSERT INTO other.v SELECT id FROM src"),
        "the body reads the table with its schema and the statement reads the CTE: " + s.LastShipped().sql);
  CheckEq(s.t.Scalar("INSERT INTO v SELECT id FROM t"), "3",
          "a source that exists only in main is found the way DuckDB's binder finds it");
  CheckEq(s.LastShipped().sql, "INSERT INTO other.v SELECT id FROM main.t",
          "and ships named with main instead of bare for the Database option to resolve");
  CheckEq(s.t.Scalar("INSERT INTO c.main.t VALUES (9, 'z')"), "1", "a target in main can be named with its database");
  CheckEq(s.LastShipped().sql, "INSERT INTO main.t (VALUES (9, 'z'))", "and ships named with main");
  CheckEq(s.t.Scalar("DELETE FROM c.main.t WHERE id = 9"), "1", "an explicit main target takes a DELETE too");
  CheckEq(s.LastShipped().sql, "DELETE FROM main.t WHERE (id = 9)", "and ships named with main");
  s.t.Query("CREATE VIEW vw AS SELECT * FROM src");
  CheckEq(s.LastShipped().sql, "CREATE VIEW other.vw AS SELECT * FROM other.src;",
          "a view body names its source with the selected schema");
  s.t.Query("CREATE TABLE copied AS SELECT * FROM src");
  Check(
      Contains(s.LastShipped().sql, "CREATE TABLE other.copied AS") && Contains(s.LastShipped().sql, "FROM other.src"),
      "a CTAS body names its source with the selected schema: " + s.LastShipped().sql);
  s.t.Query("USE memory");
  CheckEq(s.t.Scalar("SELECT count(*) FROM c.other.v"), "7", "the writes landed in the selected schema");
  for (const auto &shipped : s.world.Shipped()) {
    Check(!Contains(shipped.sql, "sales."), "nothing was sent to the Database option's schema: " + shipped.sql);
  }
}

FED_TEST(WriteTargetsDoNotFallBackToImplicitMain) {
  Standard s("", [](TestWorld &world) { world.default_schema = "sales"; });
  s.t.Query("USE c.sales");
  for (const auto *sql : {
           "DELETE FROM c.t",
           "DELETE FROM t",
           "UPDATE c.t SET id = 9",
           "UPDATE t SET id = 9",
           "INSERT INTO c.t VALUES (9, 'z')",
           "INSERT INTO t VALUES (9, 'z')",
           "MERGE INTO c.t AS dst USING c.sales.orders AS src ON dst.id = src.oid WHEN MATCHED THEN DELETE",
           "MERGE INTO t AS dst USING c.sales.orders AS src ON dst.id = src.oid WHEN MATCHED THEN DELETE",
           "TRUNCATE c.t",
           "TRUNCATE t",
       }) {
    const auto error = s.t.QueryError(sql);
    Check(Contains(error, "Table with name t does not exist"),
          string(sql) + " refuses the unresolved target: " + error);
    Check(s.world.Shipped().empty(), string(sql) + " ships no statement");
  }
  CheckEq(s.t.Scalar("SELECT count(*) FROM c.main.t"), "3", "the implicit main table keeps its rows");
  CheckEq(s.t.Scalar("UPDATE c.main.t SET id = 11 WHERE id = 1"), "1", "an explicit main target still takes an UPDATE");
  CheckEq(s.t.Scalar("DELETE FROM c.main.t WHERE id = 11"), "1", "an explicit main target still takes a DELETE");
  CheckEq(s.LastShipped().sql, "DELETE FROM main.t WHERE (id = 11)", "the explicit target ships with main");
}

FED_TEST(WriteCompoundSchemaNamesSplitOnTheWire) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  world.Remote("ATTACH ':memory:' AS \"s3tablescatalog/mybucket\"");
  world.Remote("CREATE SCHEMA \"s3tablescatalog/mybucket\".tour");
  world.Remote("CREATE TABLE \"s3tablescatalog/mybucket\".tour.orders (id INTEGER)");
  world.discover = [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                      optional_ptr<ClientContext>) {
    AddTable(catalog, state, TableSpec{"s3tablescatalog/mybucket.tour", "orders", "id INTEGER"});
    state.schema_origins["s3tablescatalog/mybucket.tour"] = FederationSchemaOrigin{"s3tablescatalog/mybucket", "tour"};
    state.remote_catalogs.push_back("s3tablescatalog/mybucket");
  };
  AttachTest(t);
  const string table = "c.\"s3tablescatalog/mybucket.tour\".orders";
  CheckEq(t.Scalar("INSERT INTO " + table + " VALUES (1)"), "1", "the write runs at the source under its remote name");
  CheckEq(world.Shipped().back().sql, "INSERT INTO \"s3tablescatalog/mybucket\".tour.orders (VALUES (1))",
          "an INSERT names the table in three parts on the wire");
  CheckEq(t.Scalar("UPDATE " + table + " SET id = 2 WHERE id = 1"), "1", "UPDATE count");
  CheckEq(world.Shipped().back().sql, "UPDATE \"s3tablescatalog/mybucket\".tour.orders SET id = 2 WHERE (id = 1)",
          "UPDATE split");
  CheckEq(t.Scalar("DELETE FROM " + table + " WHERE id = 2"), "1", "DELETE count");
  CheckEq(world.Shipped().back().sql, "DELETE FROM \"s3tablescatalog/mybucket\".tour.orders WHERE (id = 2)",
          "DELETE split");
  t.Query("CREATE TABLE c.\"s3tablescatalog/mybucket.tour\".t2 (i INTEGER)");
  CheckEq(world.Shipped().back().sql, "CREATE TABLE \"s3tablescatalog/mybucket\".tour.t2(i INTEGER);",
          "CREATE TABLE split");
  t.Query("DROP TABLE c.\"s3tablescatalog/mybucket.tour\".t2");
  CheckEq(world.Shipped().back().sql, "DROP TABLE \"s3tablescatalog/mybucket\".tour.t2;", "DROP TABLE split");
  for (const auto &shipped : world.Shipped()) {
    Check(!Contains(shipped.sql, "\"s3tablescatalog/mybucket.tour\""),
          "no statement carried the compound schema name: " + shipped.sql);
  }
}

FED_TEST(WriteDuckDbOnlyObjectKindsAreRefused) {
  Standard s;
  for (const char *sql :
       {"CREATE SEQUENCE c.seq", "CREATE TYPE c.mood2 AS ENUM ('a')", "CREATE MACRO c.add1(x) AS x + 1",
        "CREATE INDEX idx ON c.t (id)", "DROP SEQUENCE c.seq", "DROP TYPE c.mood", "COMMENT ON TYPE c.mood IS 'x'"}) {
    const auto error = s.t.QueryError(sql);
    Check(Contains(error, "cannot run on catalog \"c\"") && Contains(error, "no counterpart"),
          string(sql) + " is refused by object kind: " + error);
  }
  Check(s.world.Shipped().empty(), "nothing was shipped");
}
