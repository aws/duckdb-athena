// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <thread>

#include "mock_athena.hpp"

using namespace fedtest;
using std::string;

namespace {

const char READ[] = "SELECT id, v, typeof(v) FROM ath.hive.narrow ORDER BY id";
const char PLANNED_NARROW[] = "1|10|TINYINT;2|20|TINYINT;3|30|TINYINT";
const char ADOPTED_WIDE[] = "1|10|SMALLINT;2|20|SMALLINT;3|30|SMALLINT";
const char GLUE_DECLARED[] = "id:INTEGER;v:TINYINT;note:VARCHAR";
const char ADOPTED_DECLARED[] = "id:INTEGER;v:SMALLINT;note:VARCHAR";
const char ADOPTION_LOG[] =
    "Athena scan: column v of narrow is TINYINT in the catalog entry and SMALLINT at the engine";
const char ORDERS_ADOPTED[] = "id:INTEGER;name:VARCHAR;amount:DECIMAL(10,2);day:DATE";

struct WidthFixture {
  WidthFixture() : athena(t) {
    WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, true);
    AddOrders(athena);
    athena.AddTable("hive", Table("narrow", {{"id", "int"}, {"v", "tinyint"}, {"note", "string"}}),
                    "SELECT * FROM (VALUES (1, 10::TINYINT, 'a'), (2, 20::TINYINT, 'b'), (3, 30::TINYINT, 'c')) "
                    "t(id, v, note)");
    FastPolling(t);
    AttachAthena(t);
    NoPushdown(t);
  }
  void EngineNowServes(const string &column, const string &type) {
    athena.Gen("ALTER TABLE hive.narrow ALTER " + column + " TYPE " + type);
  }
  string Read() { return Joined(t.Rows(READ)); }
  string Declared() { return DeclaredColumns(t, "narrow"); }
  FedTestDB t;
  MockAthena athena;
};

string RowsAndTypes(FedTestDB &t, const string &sql) {
  auto result = t.Query(sql);
  return Joined(RenderRows(*result)) + "|" + Joined(LocalTypesOf(*result));
}

}

FED_TEST(WiderIntegerArrivalIsCastToThePlannedTypeAndAdopted) {
  WidthFixture f;
  f.t.Query("CALL enable_logging('athena')");
  CheckEq(f.Read(), PLANNED_NARROW, "the listing plans TINYINT and the stream agrees");
  f.EngineNowServes("v", "SMALLINT");
  CheckEq(f.Read(), PLANNED_NARROW,
          "a SMALLINT arrival for a column planned TINYINT is cast to the planned type and the rows return");
  CheckEq(f.Declared(), ADOPTED_DECLARED, "the catalog entry adopts the arrived type");
  Check(LogLines(f.t, ADOPTION_LOG).size() == 1,
        "and logs the adoption once: " + Joined(LogLines(f.t, "Athena scan: column")));
  CheckEq(f.Read(), ADOPTED_WIDE, "the next statement plans the adopted type");
  Check(LogLines(f.t, ADOPTION_LOG).size() == 1, "without adopting again");
  Check(f.athena.MetadataQueryCount() == 0 && f.athena.Submissions().size() == 3,
        "through the data queries alone: " + SubmittedQueries(f.athena));
}

FED_TEST(ArrivalOutsideThePlannedWidthIsACastErrorNamingTheColumn) {
  WidthFixture f;
  CheckEq(f.Read(), PLANNED_NARROW, "the first read plans TINYINT");
  f.EngineNowServes("v", "SMALLINT");
  f.athena.Gen("UPDATE hive.narrow SET v = 300 WHERE id = 3");
  const auto error = f.t.QueryError(READ);
  Check(Contains(error, "column 'v' arrives as SMALLINT but the scan was planned with TINYINT") &&
            Contains(error, "300") && Contains(error, "declares the column as SMALLINT; run the query again"),
        "a value outside the planned width is a cast error naming the column and both types: " + error);
  CheckEq(f.Declared(), ADOPTED_DECLARED, "the entry adopted the arrived type before the rows were read");
  CheckEq(f.Read(), "1|10|SMALLINT;2|20|SMALLINT;3|300|SMALLINT", "so the rerun reads the value under it");
}

FED_TEST(PushedFragmentCastsItsColumnsAndAdoptsThroughTheirOrigin) {
  WidthFixture f;
  Pushdown(f.t);
  const string pushed = "SELECT v, id FROM ath.hive.narrow WHERE id = 3";
  CheckEq(RowsAndTypes(f.t, pushed), "30|3|TINYINT;INTEGER", "a pushed fragment plans TINYINT from the listing");
  f.EngineNowServes("v", "SMALLINT");
  CheckEq(LocalTypes(f.t, pushed), "TINYINT;INTEGER", "its SMALLINT arrival is cast to the planned type");
  CheckEq(f.Declared(), ADOPTED_DECLARED, "and the column's table adopts the arrived type");
  CheckEq(LocalTypes(f.t, pushed), "SMALLINT;INTEGER", "so the next pushed statement plans it");
  CheckEq(LocalTypes(f.t, "SELECT * FROM ath.hive.narrow WHERE id = 3"), "INTEGER;SMALLINT;VARCHAR",
          "as does a pushed star");
  f.athena.Gen("UPDATE hive.narrow SET v = 300 WHERE id = 3");
  CheckEq(Joined(f.t.Rows(pushed)), "300|3", "and reads a value the listing's width could not hold");
}

FED_TEST(PushedFragmentOutsideThePlannedWidthAdoptsBeforeItsCastError) {
  WidthFixture f;
  Pushdown(f.t);
  const string pushed = "SELECT v FROM ath.hive.narrow WHERE id = 3";
  CheckEq(f.t.Scalar(pushed), "30", "a pushed fragment plans TINYINT from the listing");
  f.EngineNowServes("v", "SMALLINT");
  f.athena.Gen("UPDATE hive.narrow SET v = 300 WHERE id = 3");
  const auto error = f.t.QueryError(pushed);
  Check(Contains(error, "column 'v' arrives as SMALLINT but the scan was planned with TINYINT") &&
            Contains(error, "300") && Contains(error, "declares the column as SMALLINT; run the query again"),
        "the cast error names the column, both types and the rerun: " + error);
  CheckEq(f.Declared(), ADOPTED_DECLARED, "the fragment adopted through the column's origin before the rows");
  CheckEq(f.t.Scalar(pushed), "300", "so the rerun plans the adopted width and reads the value");
}

FED_TEST(ArrivalOverManyChunksIsCastChunkByChunk) {
  WidthFixture f;
  f.athena.AddTable("hive", Table("many", {{"id", "int"}, {"v", "tinyint"}}),
                    "SELECT range::INTEGER AS id, (range % 100)::TINYINT AS v FROM range(5000)");
  f.t.Query("DETACH ath");
  AttachAthena(f.t);
  NoPushdown(f.t);
  const string read = "SELECT count(*), sum(v), typeof(max(v)) FROM ath.hive.many";
  CheckEq(Joined(f.t.Rows(read)), "5000|247500|TINYINT", "five thousand rows arrive over several chunks");
  f.athena.Gen("ALTER TABLE hive.many ALTER v TYPE SMALLINT");
  CheckEq(Joined(f.t.Rows(read)), "5000|247500|TINYINT", "every chunk of a SMALLINT arrival is cast to the plan");
  CheckEq(Joined(f.t.Rows(read)), "5000|247500|SMALLINT", "and the next statement plans the adopted type");
}

FED_TEST(NarrowedReadWhoseWirePositionsShiftCastsTheRightColumn) {
  WidthFixture f;
  const string read = "SELECT v, note FROM ath.hive.narrow ORDER BY v";
  CheckEq(RowsAndTypes(f.t, read), "10|a;20|b;30|c|TINYINT;VARCHAR",
          "a read of the second and third columns plans TINYINT");
  CheckEq(f.athena.LastQuery(), "SELECT v, note FROM hive.narrow", "and asks the engine for those two");
  f.EngineNowServes("v", "SMALLINT");
  CheckEq(RowsAndTypes(f.t, read), "10|a;20|b;30|c|TINYINT;VARCHAR",
          "the first wire column is cast and the second passes through");
  CheckEq(LocalTypes(f.t, read), "SMALLINT;VARCHAR", "and the next statement plans the adopted type");
}

FED_TEST(UnsignedPlannedColumnCastsAndRefusesAValueBelowZero) {
  WidthFixture f;
  f.athena.AddTable("hive", Table("counts", {{"id", "int"}, {"u", "utinyint"}}),
                    "SELECT * FROM (VALUES (1, 200::UTINYINT), (2, 7::UTINYINT)) t(id, u)");
  f.t.Query("DETACH ath");
  AttachAthena(f.t);
  NoPushdown(f.t);
  const string read = "SELECT id, u, typeof(u) FROM ath.hive.counts ORDER BY id";
  CheckEq(Joined(f.t.Rows(read)), "1|200|UTINYINT;2|7|UTINYINT", "an unsigned Glue type plans unsigned");
  f.athena.Gen("ALTER TABLE hive.counts ALTER u TYPE SMALLINT");
  f.athena.Gen("UPDATE hive.counts SET u = -1 WHERE id = 2");
  const auto error = f.t.QueryError(read);
  Check(
      Contains(error, "column 'u' arrives as SMALLINT but the scan was planned with UTINYINT") && Contains(error, "-1"),
      "a signed arrival below zero does not fit the unsigned plan: " + error);
  CheckEq(Joined(f.t.Rows(read)), "1|200|SMALLINT;2|-1|SMALLINT", "the rerun plans the adopted signed type");
}

FED_TEST(WireBoundReadIsPlannedFromTheEntryOnceTheWireTypedTheTable) {
  WidthFixture f;
  f.athena.AddTable("hive", Table("clocked", {{"id", "int"}, {"ts", "timestamp"}, {"v", "tinyint"}}),
                    "SELECT 1 AS id, TIMESTAMP '2026-05-01 10:00:00' AS ts, 10::TINYINT AS v");
  f.t.Query("DETACH ath");
  AttachAthena(f.t);
  NoPushdown(f.t);
  const string read = "SELECT v, typeof(v) FROM ath.hive.clocked";
  CheckEq(Joined(f.t.Rows(read)), "10|TINYINT", "a table with a plain timestamp column binds from the wire");
  Check(f.athena.MetadataQueryCount() == 1, "through a metadata query: " + SubmittedQueries(f.athena));
  f.athena.Gen("ALTER TABLE hive.clocked ALTER v TYPE SMALLINT");
  CheckEq(Joined(f.t.Rows(read)), "10|TINYINT",
          "the next read is planned from the entry, since the wire typed the table once, and casts its arrival");
  Check(f.athena.MetadataQueryCount() == 1, "without another metadata query: " + SubmittedQueries(f.athena));
  CheckEq(DeclaredColumns(f.t, "clocked"), "id:INTEGER;ts:TIMESTAMP;v:SMALLINT", "and adopts onto the catalog entry");
  CheckEq(Joined(f.t.Rows(read)), "10|SMALLINT", "so the statement after plans the adopted width");
}

FED_TEST(WidthAdoptionFollowsAZonedAdoptionOnTheSameEntry) {
  WidthFixture f;
  f.athena.AddTable("hive", Table("zoned", {{"id", "int"}, {"ts", "timestamp"}, {"v", "tinyint"}}),
                    "SELECT 1 AS id, TIMESTAMPTZ '2026-05-01 10:00:00+00' AS ts, 10::TINYINT AS v");
  f.t.Query("DETACH ath");
  AttachAthena(f.t);
  NoPushdown(f.t);
  const string read = "SELECT v, typeof(v) FROM ath.hive.zoned";
  CheckEq(Joined(f.t.Rows(read)), "10|TINYINT", "the first read binds from the wire");
  CheckEq(DeclaredColumns(f.t, "zoned"), "id:INTEGER;ts:TIMESTAMP WITH TIME ZONE;v:TINYINT",
          "and adopts the zoned timestamp at bind");
  f.athena.Gen("ALTER TABLE hive.zoned ALTER v TYPE SMALLINT");
  CheckEq(Joined(f.t.Rows(read)), "10|TINYINT", "the next read is planned from the entry and casts its arrival");
  CheckEq(DeclaredColumns(f.t, "zoned"), "id:INTEGER;ts:TIMESTAMP WITH TIME ZONE;v:SMALLINT",
          "the width adoption lands beside the zoned one");
  CheckEq(Joined(f.t.Rows(read)), "10|SMALLINT", "and the statement after plans both");
}

FED_TEST(IcebergStringTableAdoptsAWidthAndItsSnapshotAdoptsAtBind) {
  WidthFixture f;
  MockTable ice;
  ice.name = "lake";
  ice.columns = {{"id", "int"}, {"v", "tinyint"}, {"s", "string"}};
  ice.parameters_json = "{\"table_type\":\"ICEBERG\"}";
  f.athena.AddTable("ice", ice, "SELECT 1 AS id, 10::TINYINT AS v, 'plain' AS s");
  f.athena.store_query_rewrite = [](const string &query) {
    return duckdb::StringUtil::Replace(query, " AT (VERSION => 1)", "");
  };
  f.t.Query("DETACH ath");
  AttachAthena(f.t);
  NoPushdown(f.t);
  const string read = "SELECT v, typeof(v) FROM ath.ice.lake";
  CheckEq(Joined(f.t.Rows(read)), "10|TINYINT", "an Iceberg table with a string column binds from the wire");
  f.athena.Gen("ALTER TABLE ice.lake ALTER v TYPE SMALLINT");
  CheckEq(Joined(f.t.Rows(read)), "10|TINYINT",
          "the next read is planned from the entry, since the wire typed the table once, and casts its arrival");
  CheckEq(DeclaredColumns(f.t, "lake"), "id:INTEGER;v:SMALLINT;s:VARCHAR", "adopting the wider integer onto the entry");
  CheckEq(Joined(f.t.Rows(read)), "10|SMALLINT", "so the statement after plans it");
  CheckEq(Joined(f.t.Rows("SELECT v, typeof(v) FROM ath.ice.lake AT (VERSION => 1)")), "10|SMALLINT",
          "and a snapshot read adopts it for its own snapshot entry");
}

FED_TEST(PushedFragmentOverAViewAdoptsOntoTheBackingTable) {
  WidthFixture f;
  MockTable view = Table("narrow_view", {{"id", "int"}, {"v", "tinyint"}, {"note", "string"}});
  view.table_type = "VIRTUAL_VIEW";
  f.athena.AddView("hive", view, "SELECT * FROM hive.narrow");
  f.t.Query("DETACH ath");
  AttachAthena(f.t);
  Pushdown(f.t);
  f.t.Query("CALL enable_logging('athena')");
  const string pushed = "SELECT v FROM ath.hive.narrow_view WHERE id = 3";
  CheckEq(RowsAndTypes(f.t, pushed), "30|TINYINT", "a pushed read of a view plans TINYINT");
  Check(!LogLines(f.t, "Athena query: fragment").empty(), "as a fragment: " + f.athena.LastQuery());
  f.EngineNowServes("v", "SMALLINT");
  CheckEq(LocalTypes(f.t, pushed), "TINYINT", "its SMALLINT arrival is cast to the plan");
  CheckEq(LocalTypes(f.t, pushed), "SMALLINT", "and the next statement plans the width the view's table adopted");
}

FED_TEST(PushedFragmentOverAViewWithASuffixedBackingTableAdopts) {
  WidthFixture f;
  f.athena.AddTable("hive", Table("__fed_view_second_view", {{"id", "int"}}), "SELECT 1 AS id");
  MockTable view = Table("second_view", {{"id", "int"}, {"v", "tinyint"}, {"note", "string"}});
  view.table_type = "VIRTUAL_VIEW";
  f.athena.AddView("hive", view, "SELECT * FROM hive.narrow");
  f.t.Query("DETACH ath");
  AttachAthena(f.t);
  Pushdown(f.t);
  f.t.Query("CALL enable_logging('athena')");
  const string pushed = "SELECT v FROM ath.hive.second_view WHERE id = 3";
  CheckEq(RowsAndTypes(f.t, pushed), "30|TINYINT",
          "a view whose backing name was taken by a listed table still plans TINYINT");
  Check(!LogLines(f.t, "Athena query: fragment").empty(), "as a fragment: " + f.athena.LastQuery());
  f.EngineNowServes("v", "SMALLINT");
  CheckEq(LocalTypes(f.t, pushed), "TINYINT", "its SMALLINT arrival is cast to the plan");
  CheckEq(LocalTypes(f.t, pushed), "SMALLINT", "and the next statement plans the width its backing table adopted");
  CheckEq(DeclaredColumns(f.t, "__fed_view_second_view"), "id:INTEGER", "the table that took the name is untouched");
}

FED_TEST(NarrowerIntegerArrivalIsCastToThePlannedType) {
  WidthFixture f;
  const string read = "SELECT id, typeof(id) FROM ath.sales.orders ORDER BY id";
  CheckEq(Joined(f.t.Rows(read)), "1|BIGINT;2|BIGINT;3|BIGINT", "the listing plans BIGINT");
  f.athena.Gen("ALTER TABLE sales.orders ALTER id TYPE INTEGER");
  CheckEq(Joined(f.t.Rows(read)), "1|BIGINT;2|BIGINT;3|BIGINT",
          "an INTEGER arrival for a column planned BIGINT is cast to the planned type");
  CheckEq(DeclaredColumns(f.t, "orders"), ORDERS_ADOPTED, "and the entry adopts INTEGER");
  CheckEq(Joined(f.t.Rows(read)), "1|INTEGER;2|INTEGER;3|INTEGER", "which the next statement plans");
}

FED_TEST(ArrivalOutsideTheIntegerFamilyStaysRefused) {
  for (const string type : {"VARCHAR", "DECIMAL(5,0)", "DOUBLE"}) {
    WidthFixture f;
    CheckEq(f.Read(), PLANNED_NARROW, type + ": the first read plans TINYINT");
    f.EngineNowServes("v", type);
    const auto error = f.t.QueryError(READ);
    Check(Contains(error, "schema column 1 is 'v' " + type + ", but the scan was planned with 'v' TINYINT") &&
              Contains(error, "CALL athena_clear_cache()"),
          type + ": an arrival outside the integer family is refused as before: " + error);
    CheckEq(f.Declared(), GLUE_DECLARED, type + ": and nothing is adopted");
  }
  WidthFixture f;
  CheckEq(f.Read(), PLANNED_NARROW, "mixed: the first read plans TINYINT");
  f.EngineNowServes("v", "SMALLINT");
  f.EngineNowServes("id", "VARCHAR");
  const auto error = f.t.QueryError(READ);
  Check(Contains(error, "schema column 0 is 'id' VARCHAR, but the scan was planned with 'id' INTEGER"),
        "mixed: one refused column refuses the whole arrival: " + error);
  CheckEq(f.Declared(), GLUE_DECLARED, "mixed: and the integer column beside it is not adopted");
}

FED_TEST(WidthAdoptedByOneConnectionIsPlannedByAnother) {
  WidthFixture f;
  CheckEq(f.Read(), PLANNED_NARROW, "the first connection plans TINYINT");
  f.EngineNowServes("v", "SMALLINT");
  CheckEq(f.Read(), PLANNED_NARROW, "and adopts on its cast read");
  duckdb::Connection second(f.t.db);
  NoPushdownOn(second);
  auto described = second.Query("SELECT column_name || '|' || column_type FROM (DESCRIBE ath.hive.narrow)");
  Check(!described->HasError() && Joined(RenderRows(*described)) == "id|INTEGER;v|SMALLINT;note|VARCHAR",
        "a second connection describes the adopted type: " + described->GetError());
  auto rows = second.Query(READ);
  Check(!rows->HasError() && Joined(RenderRows(*rows)) == ADOPTED_WIDE, "and plans it: " + rows->GetError());
}

FED_TEST(SecondConnectionAdoptsOnItsOwnColdRead) {
  WidthFixture f;
  CheckEq(f.Read(), PLANNED_NARROW, "the first connection plans TINYINT");
  f.EngineNowServes("v", "SMALLINT");
  duckdb::Connection second(f.t.db);
  NoPushdownOn(second);
  auto rows = second.Query(READ);
  Check(!rows->HasError() && Joined(RenderRows(*rows)) == PLANNED_NARROW,
        "a second connection casts the arrival to the type it planned: " + rows->GetError());
  CheckEq(f.Declared(), ADOPTED_DECLARED, "and the entry adopts for every connection");
  CheckEq(f.Read(), ADOPTED_WIDE, "so the first connection plans the adopted type");
}

FED_TEST(TwoConnectionsReadingAtOnceBothCastAndTheEntryAdoptsOnce) {
  WidthFixture f;
  f.t.Query("CALL enable_logging('athena')");
  CheckEq(f.Read(), PLANNED_NARROW, "the first read plans TINYINT");
  f.EngineNowServes("v", "SMALLINT");
  duckdb::Connection a(f.t.db);
  duckdb::Connection b(f.t.db);
  NoPushdownOn(a);
  NoPushdownOn(b);
  string rows_a, rows_b, error_a, error_b;
  auto read = [](duckdb::Connection &con, string &rows, string &error) {
    auto result = con.Query(READ);
    if (result->HasError()) {
      error = result->GetError();
    } else {
      rows = Joined(RenderRows(*result));
    }
  };
  std::thread first([&] { read(a, rows_a, error_a); });
  std::thread second([&] { read(b, rows_b, error_b); });
  first.join();
  second.join();
  Check(error_a.empty() && error_b.empty(), "both concurrent reads succeed: " + error_a + error_b);
  Check((rows_a == PLANNED_NARROW || rows_a == ADOPTED_WIDE) && (rows_b == PLANNED_NARROW || rows_b == ADOPTED_WIDE),
        "each read is planned either before or after the other's adoption: " + rows_a + " / " + rows_b);
  CheckEq(f.Declared(), ADOPTED_DECLARED, "and the entry ends adopted");
  Check(LogLines(f.t, ADOPTION_LOG).size() == 1, "once: " + Joined(LogLines(f.t, "Athena scan: column")));
}

FED_TEST(JoinOfTwoTablesCastsAndAdoptsBoth) {
  WidthFixture f;
  f.athena.AddTable("hive", Table("other", {{"id", "int"}, {"w", "tinyint"}}),
                    "SELECT * FROM (VALUES (1, 1::TINYINT), (2, 2::TINYINT), (3, 3::TINYINT)) t(id, w)");
  f.t.Query("DETACH ath");
  AttachAthena(f.t);
  Pushdown(f.t);
  f.t.Query("CALL enable_logging('athena')");
  const string joined =
      "SELECT a.v AS first, b.w AS second FROM ath.hive.narrow a JOIN ath.hive.other b USING (id) WHERE a.id = 3";
  CheckEq(RowsAndTypes(f.t, joined), "30|3|TINYINT;TINYINT", "a pushed join of two tables plans both columns TINYINT");
  Check(!LogLines(f.t, "Athena query: fragment").empty() && Contains(f.athena.LastQuery(), "JOIN"),
        "as one fragment: " + f.athena.LastQuery());
  f.EngineNowServes("v", "SMALLINT");
  f.athena.Gen("ALTER TABLE hive.other ALTER w TYPE INTEGER");
  CheckEq(RowsAndTypes(f.t, joined), "30|3|TINYINT;TINYINT", "both arrivals are cast to their planned types");
  CheckEq(f.Declared(), ADOPTED_DECLARED, "the first table adopts");
  CheckEq(DeclaredColumns(f.t, "other"), "id:INTEGER;w:INTEGER", "and so does the second");
  CheckEq(LocalTypes(f.t, joined), "SMALLINT;INTEGER", "so the next statement plans both adopted types");
}

FED_TEST(PushedFragmentNamingOneColumnTwiceAdoptsItOnce) {
  WidthFixture f;
  f.t.Query("CALL enable_logging('athena')");
  Pushdown(f.t);
  const string twice = "SELECT v, v AS again FROM ath.hive.narrow WHERE id = 3";
  CheckEq(Joined(f.t.Rows(twice)), "30|30", "a pushed fragment names one column twice");
  f.EngineNowServes("v", "SMALLINT");
  CheckEq(RowsAndTypes(f.t, twice), "30|30|TINYINT;TINYINT", "both arrivals are cast to the plan");
  CheckEq(f.Declared(), ADOPTED_DECLARED, "the column adopts");
  Check(LogLines(f.t, ADOPTION_LOG).size() == 1, "once: " + Joined(LogLines(f.t, "Athena scan: column")));
}

FED_TEST(ResultFileRouteDiscoveryAdoptsAnIntegerType) {
  FedTestDB t;
  MockAthena athena(t);
  WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, false);
  AddOrders(athena);
  athena.AddTable("hive", Table("clocked", {{"id", "int"}, {"ts", "timestamp"}, {"v", "tinyint"}}),
                  "SELECT 1 AS id, TIMESTAMP '2026-05-01 10:00:00' AS ts, 10::SMALLINT AS v");
  FastPolling(t);
  AttachAthena(t);
  NoPushdown(t);
  CheckEq(Joined(t.Rows("SELECT v, typeof(v) FROM ath.hive.clocked")), "10|SMALLINT",
          "on the result-file route the type query discovers the wider integer and the read plans it");
  CheckEq(DeclaredColumns(t, "clocked"), "id:INTEGER;ts:TIMESTAMP;v:SMALLINT", "onto the catalog entry");
  Check(athena.Submissions().size() == 2 && Contains(athena.Submissions()[0].query, "WHERE 1 = 0"),
        "through one type query before the read: " + SubmittedQueries(athena));
}

FED_TEST(BindOnlyStatementsKeepThePlannedTypeUntilARead) {
  WidthFixture f;
  CheckEq(f.Read(), PLANNED_NARROW, "the first read plans TINYINT");
  f.EngineNowServes("v", "SMALLINT");
  CheckEq(f.t.Described("ath.hive.narrow"), "id|INTEGER;v|TINYINT;note|VARCHAR", "DESCRIBE answers from the listing");
  Check(!f.t.Rows("EXPLAIN " + string(READ)).empty(), "EXPLAIN binds the read");
  f.t.Query("PREPARE p AS " + string(READ));
  Check(f.athena.Submissions().size() == 1, "none of them submits a query: " + SubmittedQueries(f.athena));
  CheckEq(f.Declared(), GLUE_DECLARED, "and none adopts without an arrival");
  CheckEq(Joined(f.t.Rows("EXECUTE p")), PLANNED_NARROW, "EXECUTE casts the arrival to the type it prepared");
  CheckEq(f.Declared(), ADOPTED_DECLARED, "and adopts");
  CheckEq(Joined(f.t.Rows("EXECUTE p")), ADOPTED_WIDE, "the next EXECUTE plans the adopted type");
  CheckEq(f.t.Described("ath.hive.narrow"), "id|INTEGER;v|SMALLINT;note|VARCHAR", "as DESCRIBE now does");
}

FED_TEST(TwoScansOfOneReadCastTogetherAndTheAdoptionOutlivesASet) {
  WidthFixture f;
  f.t.Query("CALL enable_logging('athena')");
  CheckEq(f.Read(), PLANNED_NARROW, "the first read plans TINYINT");
  f.EngineNowServes("v", "SMALLINT");
  CheckEq(Joined(f.t.Rows("WITH r AS NOT MATERIALIZED (SELECT v FROM ath.hive.narrow) SELECT (SELECT count(*) FROM "
                          "r), (SELECT max(v) FROM r), (SELECT typeof(max(v)) FROM r)")),
          "3|30|TINYINT", "two scans of one read in one statement both cast to the planned type");
  Check(LogLines(f.t, ADOPTION_LOG).size() == 1, "and the entry adopts once");
  f.t.Query("SET athena_poll_ms = 2");
  CheckEq(f.Read(), ADOPTED_WIDE, "after a SET between statements the next read plans the adopted type");
  CheckEq(f.Read(), ADOPTED_WIDE, "and so does a repeat");
  Pushdown(f.t);
  CheckEq(Joined(f.t.Rows("SELECT v, typeof(v) FROM ath.hive.narrow WHERE id = 2")), "20|SMALLINT",
          "a pushed statement binds from the wire");
}

FED_TEST(NarrowedReadCastsItsArrivalToThePlannedType) {
  WidthFixture f;
  const string mixed =
      "SELECT o.v, typeof(o.v) FROM (VALUES (2), (3)) x(id) JOIN ath.hive.narrow o USING (id) ORDER BY 1";
  CheckEq(Joined(f.t.Rows(mixed)), "20|TINYINT;30|TINYINT", "a read narrowed to two of three columns plans TINYINT");
  CheckEq(f.athena.LastQuery(), "SELECT id, v FROM hive.narrow", "and asks the engine for those two");
  f.EngineNowServes("v", "SMALLINT");
  CheckEq(Joined(f.t.Rows(mixed)), "20|TINYINT;30|TINYINT",
          "the SMALLINT arrival on the narrowed wire is cast to the planned type");
  CheckEq(f.Declared(), ADOPTED_DECLARED, "and adopted");
  CheckEq(Joined(f.t.Rows(mixed)), "20|SMALLINT;30|SMALLINT", "which the next bind plans");
}

FED_TEST(PushedStarOverOneTableAdoptsThroughItsOrigins) {
  WidthFixture f;
  f.t.Query("CALL enable_logging('athena')");
  Pushdown(f.t);
  const string star = "SELECT * FROM ath.hive.narrow WHERE id = 3";
  CheckEq(RowsAndTypes(f.t, star), "3|30|c|INTEGER;TINYINT;VARCHAR", "a pushed star plans the listing's types");
  Check(!LogLines(f.t, "Athena query: fragment").empty(), "and goes out as one fragment, not a table scan");
  f.EngineNowServes("v", "SMALLINT");
  CheckEq(LocalTypes(f.t, star), "INTEGER;TINYINT;VARCHAR", "its SMALLINT arrival is cast to the planned type");
  Check(LogLines(f.t, "Athena query: fragment").size() == 2, "on the fragment path again");
  CheckEq(f.Declared(), ADOPTED_DECLARED, "and the table adopts the arrived type through the star's origins");
}

FED_TEST(PushedStarShapesOutsideTheOriginBranchPlanNoOrigins) {
  const std::pair<const char *, const char *> shapes[] = {
      {"SELECT narrow.* FROM ath.hive.narrow WHERE id = 3", "a relation name on the star"},
      {"SELECT * REPLACE (v AS v) FROM ath.hive.narrow WHERE id = 3", "a modifier on the star"},
      {"SELECT id, * FROM ath.hive.narrow WHERE id = 3", "an expression beside the star"},
      {"SELECT * FROM ath.hive.narrow JOIN ath.sales.orders USING (id) WHERE id = 3",
       "two tables under the star, which the output count check also refuses"}};
  for (const auto &shape : shapes) {
    WidthFixture f;
    f.t.Query("CALL enable_logging('athena')");
    Pushdown(f.t);
    f.EngineNowServes("v", "SMALLINT");
    Check(Contains(LocalTypes(f.t, shape.first), "TINYINT"),
          string(shape.second) + ": the arrival is cast to the listing's type");
    Check(LogLines(f.t, "Athena query: fragment").size() == 1,
          string(shape.second) + ": pushed as one fragment: " + Joined(LogLines(f.t, "Athena query: fragment")));
    CheckEq(f.Declared(), GLUE_DECLARED, string(shape.second) + " plans no origins today, so nothing adopts");
  }
}
