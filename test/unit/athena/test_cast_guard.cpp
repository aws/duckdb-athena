// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <tuple>

#include "aws/athena_client.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "mock_athena.hpp"
#include "sidecar_bytes.hpp"
#include "source/profile.hpp"
#include "source/row_scan.hpp"

using namespace fedtest;
using std::string;

namespace {

const char OFFSET_ZONED_TEXT[] = "2026-01-01 12:00:00 +05:30";
const char UTC_ZONED_TEXT[] = "2026-01-01 12:00:00 UTC";
const char UTC_ZONED_VALUE[] = "2026-01-01 12:00:00+00";
const char ZONED_COLUMN_INFO_TYPE[] = "timestamp with time zone";
const char REFUSAL[] = "could not be read as TIMESTAMP WITH TIME ZONE";

MockColumnInfo Zoned(const string &name) { return {name, ZONED_COLUMN_INFO_TYPE, 3, 0}; }

string OneColumnCsv(const string &name, const std::vector<string> &cells) {
  string body = "\"" + name + "\"\n";
  for (const auto &cell : cells) {
    body += "\"" + cell + "\"\n";
  }
  return body;
}

const char NESTED_HEADER[] = "\"i\",\"l\",\"s\",\"m\",\"k\",\"d\"\n";

string NestedCsv(const string &zoned) {
  return string(NESTED_HEADER) + "\"1\",\"[NULL, " + zoned + "]\",\"{'z': " + zoned + "}\",\"{k=" + zoned + "}\",\"{" +
         zoned + "=1}\",\"{'l': [" + zoned + "]}\"\n\"2\",,,,,\n";
}

struct BucketFixture {
  BucketFixture() : athena(t) {
    WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, false);
    MockTable zoned;
    zoned.name = "zoned";
    zoned.columns = {{"i", "int"}, {"z", ZONED_COLUMN_INFO_TYPE}};
    const string value = "TIMESTAMPTZ '" + string(UTC_ZONED_VALUE) + "'";
    athena.AddTable("zdb", zoned, "SELECT 1 AS i, " + value + " AS z");
    MockTable nested;
    nested.name = "nested";
    nested.columns = {{"i", "int"},
                      {"l", "array<timestamp with time zone>"},
                      {"s", "struct<z:timestamp with time zone>"},
                      {"m", "map<string,timestamp with time zone>"},
                      {"k", "map<timestamp with time zone,int>"},
                      {"d", "struct<l:array<timestamp with time zone>>"}};
    athena.AddTable("zdb", nested,
                    "SELECT 1 AS i, [" + value + "] AS l, {'z': " + value + "} AS s, MAP {'k': " + value +
                        "} AS m, MAP {" + value + ": 1} AS k, {'l': [" + value + "]} AS d");
    MockTable deeper;
    deeper.name = "deeper";
    deeper.columns = {{"i", "int"},
                      {"ls", "array<struct<z:timestamp with time zone>>"},
                      {"lm", "array<map<timestamp with time zone,int>>"}};
    athena.AddTable("zdb", deeper, "SELECT 1 AS i, [{'z': " + value + "}] AS ls, [MAP {" + value + ": 1}] AS lm");
    FastPolling(t);
    AttachAthena(t);
  }
  FedTestDB t;
  MockAthena athena;
};

}

FED_TEST(CsvOffsetZonedTimestampFromColumnInfoIsRefusedOnAthenaQuery) {
  BucketFixture f;
  f.athena.override_metadata = true;
  f.athena.metadata = {Zoned("tstz")};
  f.athena.csv_body = OneColumnCsv("tstz", {OFFSET_ZONED_TEXT});
  const auto error =
      f.t.QueryError("SELECT * FROM athena_query('ath', 'SELECT ''" + string(OFFSET_ZONED_TEXT) + "'' AS tstz')");
  Check(Contains(error, REFUSAL) && Contains(error, "tstz"),
        "a pass-through read typed by ColumnInfo refuses the offset text, naming the column and its type: " + error);
}

FED_TEST(CsvNullCastIsRefusedWhenTheSidecarTypesTheResult) {
  BucketFixture f;
  f.athena.override_op["GetQueryResults"] =
      FakeResponse::Error(500, "InternalServerException", "An internal server error occurred");
  const string next_id = "qid-" + std::to_string(f.athena.Submissions().size() + 1);
  f.athena.s3_objects["/results-bucket/prefix/" + next_id + ".csv.metadata"] =
      Sidecar(next_id, "", {SidecarColumn("z", ZONED_COLUMN_INFO_TYPE, 3, 0)});
  f.athena.csv_body = OneColumnCsv("z", {OFFSET_ZONED_TEXT});
  const auto error = f.t.QueryError("SELECT * FROM athena_query('ath', 'SELECT z FROM zdb.zoned')");
  Check(Contains(error, REFUSAL), "a column the sidecar types as zoned refuses the offset text: " + error);
  Check(f.athena.Count("GetQueryResults") == duckdb::FEDERATION_ATHENA_ATTEMPTS &&
            Contains(Joined(f.athena.S3Gets()), ".csv.metadata"),
        "the sidecar typed the rows after the GetQueryResults describe call exhausted its attempts");
}

FED_TEST(CsvNullCastIsRefusedOnAPushedFragmentTypedByTheCatalog) {
  BucketFixture f;
  CheckEq(f.t.Scalar("SELECT data_type FROM duckdb_columns() WHERE database_name = 'ath' AND table_name = 'zoned' "
                     "AND column_name = 'z'"),
          "TIMESTAMP WITH TIME ZONE", "the catalog declares the zoned column");
  f.athena.csv_body = OneColumnCsv("z", {OFFSET_ZONED_TEXT});
  const auto error = f.t.QueryError("SELECT z FROM ath.zdb.zoned WHERE i = 1");
  Check(Contains(error, REFUSAL),
        "a pushed fragment bound to the declared zoned type refuses the offset text: " + error);
  Check(Contains(f.athena.LastQuery(), "WHERE") && f.athena.Count("GetQueryResults") == 1,
        "the statement ran as one pushed fragment: " + f.athena.LastQuery());
}

FED_TEST(CsvDescribedTypeDriftingFromThePlanIsRefused) {
  BucketFixture f;
  f.athena.override_metadata = true;
  f.athena.metadata = {{"i", "double", 0, 0}};
  f.athena.csv_body = OneColumnCsv("i", {"1.5"});
  const auto error = f.t.QueryError("SELECT i FROM ath.zdb.zoned WHERE i = 1");
  Check(Contains(error, "describes column 1 'i' as DOUBLE, but the plan types it as INTEGER") &&
            f.athena.Count("GetQueryResults") == 1,
        "a described type that differs from the plan's is refused before a row is parsed: " + error);
}

FED_TEST(FileFragmentRecognizedTextTypeDriftIsRefused) {
  for (const string fetcher : {"S3", "GetQueryResults"}) {
    BucketFixture f;
    f.t.Query("SET athena_result_fetcher = '" + fetcher + "'");
    CheckEq(f.t.Scalar("SELECT count(*) AS c FROM ath.zdb.zoned"), "1",
            fetcher + ": an aggregate whose described type agrees with the plan answers");
    f.athena.store_query_rewrite = [](const string &) { return "SELECT '2.6'::VARCHAR AS c"; };
    auto error = f.t.QueryError("SELECT count(*) AS c FROM ath.zdb.zoned");
    Check(Contains(error, "describes column 1 'c' as VARCHAR, but the plan types it as BIGINT") &&
              Contains(error, SCHEMA_CHANGED_REMEDY),
          fetcher + ": recognized text is refused instead of rounded to the planned integer, naming the cache clear: " +
              error);
    f.athena.store_query_rewrite = nullptr;
    CheckEq(f.t.Scalar("SELECT min(i)::VARCHAR AS c FROM ath.zdb.zoned"), "1",
            fetcher + ": a matching text result still answers after the refusals");
  }
}

FED_TEST(FileFragmentUnrecognizedTextTypeIsRecoveredFromThePlan) {
  for (const string fetcher : {"S3", "GetQueryResults"}) {
    BucketFixture f;
    f.t.Query("SET athena_result_fetcher = '" + fetcher + "'");
    f.athena.override_metadata = true;
    f.athena.metadata = {{"c", "unmapped_type", 0, 0}};
    auto result = f.t.Query("SELECT sum(i) AS c FROM ath.zdb.zoned");
    Check(result->GetTypes()[0] == duckdb::LogicalType::HUGEINT && ValueAt(*result, 0, 0).ToString() == "1",
          fetcher + ": a result without a recognized metadata type takes its aggregate's planned type");
  }
}

FED_TEST(CsvDescribedIntegerOfAnotherWidthThanThePlanIsReadAsDescribed) {
  BucketFixture f;
  f.athena.override_metadata = true;
  f.athena.metadata = {{"i", "bigint", 0, 0}};
  f.athena.csv_body = OneColumnCsv("i", {"3000000000"});
  const string sql = "SELECT i FROM ath.zdb.zoned WHERE i = 1";
  CheckEq(f.t.Scalar(sql) + "|" + LocalTypes(f.t, sql), "3000000000|BIGINT",
          "a described integer of another width than the plan's INTEGER is read as described, not cast to the plan");
}

FED_TEST(CsvNullCastIsRefusedOnAPushedFragmentUnderColumnAliases) {
  BucketFixture f;
  f.athena.override_metadata = true;
  f.athena.metadata = {Zoned("a")};
  f.athena.csv_body = OneColumnCsv("a", {OFFSET_ZONED_TEXT});
  const auto error = f.t.QueryError("SELECT a FROM ath.zdb.zoned AS x(a, b)");
  Check(Contains(error, "describes column 1 'a' as TIMESTAMP WITH TIME ZONE, but the plan types it as INTEGER") &&
            f.athena.Count("GetQueryResults") == 1,
        "under column aliases the plan still types the fragment, so the zoned description of the catalog's INTEGER "
        "column is refused before a row is parsed: " +
            error);
}

FED_TEST(CsvNullCastIsRefusedOnAWholeTableScan) {
  BucketFixture f;
  NoPushdown(f.t);
  f.athena.csv_body = string("\"i\",\"z\"\n\"1\",\"") + OFFSET_ZONED_TEXT + "\"\n";
  const auto error = f.t.QueryError("SELECT * FROM ath.zdb.zoned");
  Check(Contains(error, REFUSAL), "a whole-table scan refuses the offset text in its declared zoned column: " + error);
  Check(f.athena.Count("GetQueryResults") == 0 && f.athena.Submissions().size() == 1 &&
            !Contains(f.athena.LastQuery(), "WHERE"),
        "the table was read whole, typed by the catalog alone: " + f.athena.LastQuery());
}

FED_TEST(CsvNullCellsStayNullAndCastsThatSucceedAreUnchanged) {
  BucketFixture f;
  SessionZone(f.t, "UTC");
  f.athena.override_metadata = true;
  f.athena.metadata = {{"n", "integer", 10, 0}, Zoned("z")};
  f.athena.csv_body = string("\"n\",\"z\"\n\"1\",\"") + UTC_ZONED_TEXT + "\"\n,\n\"2\",\n";
  CheckEq(Joined(f.t.Rows("SELECT n, z FROM athena_query('ath', 'SELECT i AS n, z FROM zdb.zoned')")),
          string("1|") + UTC_ZONED_VALUE + ";NULL|NULL;2|NULL",
          "NULL cells stay NULL and a zoned text the engine casts arrives as its value, with no refusal");
  f.athena.csv_body = OneColumnCsv("n", {});
  f.athena.metadata = {{"n", "integer", 10, 0}};
  Check(f.t.Rows("SELECT n FROM athena_query('ath', 'SELECT i AS n FROM zdb.zoned')").empty(),
        "a result with a header row and no data row is empty, not refused");
}

FED_TEST(CsvNullCastRefusalNamesColumnTypeAndCell) {
  BucketFixture f;
  f.athena.override_metadata = true;
  f.athena.metadata = {Zoned("z")};
  f.athena.csv_body = OneColumnCsv("z", {UTC_ZONED_TEXT}) + "\n" + "\"" + OFFSET_ZONED_TEXT + "\"\n";
  const auto error = f.t.QueryError("SELECT * FROM athena_query('ath', 'SELECT z FROM zdb.zoned')");
  Check(Contains(error, "Conversion Error"), "the refusal is a conversion error, as a strict cast's is: " + error);
  Check(Contains(error, "column \"z\"") && Contains(error, "TIMESTAMP WITH TIME ZONE"),
        "it names the column and its declared type: " + error);
  Check(Contains(error, string(", value \"") + OFFSET_ZONED_TEXT + "\""),
        "and the cell that has no value of that type, past the rows that cast: " + error);
}

FED_TEST(CsvNullCastRefusalPreviewsALongCellWithoutSplittingACharacter) {
  BucketFixture f;
  f.athena.override_metadata = true;
  f.athena.metadata = {Zoned("z")};
  const string head(duckdb::ATHENA_TEXT_PREVIEW_BYTES - 1, 'x');
  f.athena.csv_body = OneColumnCsv("z", {head + "\xC3\xA9" + string(60, 'y')});
  const string sql = "SELECT * FROM athena_query('ath', 'SELECT z FROM zdb.zoned')";
  Check(Contains(f.t.QueryError(sql), ", value \"" + head + "...\""),
        "the preview stops before the two-byte character that straddles the 200th byte and marks the cut");
  const string whole(duckdb::ATHENA_TEXT_PREVIEW_BYTES, 'x');
  f.athena.csv_body = OneColumnCsv("z", {whole});
  Check(Contains(f.t.QueryError(sql), ", value \"" + whole + "\""), "a cell of exactly 200 bytes is shown whole");
  f.athena.csv_body = OneColumnCsv("z", {whole + "y"});
  Check(Contains(f.t.QueryError(sql), ", value \"" + whole + "...\""), "one byte more is cut at 200 and marked");
}

FED_TEST(CsvNullCastRefusalLeavesTheConnectionCleanAndRePlansEveryExecute) {
  BucketFixture f;
  SessionZone(f.t, "UTC");
  f.athena.override_metadata = true;
  f.athena.metadata = {Zoned("z")};
  f.athena.csv_body = OneColumnCsv("z", {OFFSET_ZONED_TEXT});
  const string sql = "SELECT * FROM athena_query('ath', 'SELECT z FROM zdb.zoned')";
  const auto first = f.t.QueryError(sql);
  Check(
      Contains(f.t.QueryError("SELECT * FROM athena_rows_scan(1::UBIGINT)"), "released when the query that planned it"),
      "the refused scan's handle did not outlive its statement");
  CheckEq(f.t.QueryError(sql), first, "the same statement refuses identically when run again");
  Check(f.athena.Submissions().size() == 2 && f.athena.S3Gets().size() == 2 && f.athena.Stopped().empty(),
        "each run executes once and reads its result once, and no finished execution was stopped");
  f.t.Query("PREPARE p AS " + sql);
  Check(Contains(f.t.QueryError("EXECUTE p"), REFUSAL) && Contains(f.t.QueryError("EXECUTE p"), REFUSAL),
        "every EXECUTE re-plans the fragment and refuses the cell again");
  f.athena.csv_body = OneColumnCsv("z", {UTC_ZONED_TEXT});
  CheckEq(Joined(f.t.Rows("EXECUTE p")), UTC_ZONED_VALUE,
          "a body that casts answers through the same prepared statement");
}

FED_TEST(CsvNullCastIsRefusedInsideAListAStructAndAMap) {
  BucketFixture f;
  const string element = string(", value \"") + OFFSET_ZONED_TEXT + "\"";
  f.athena.csv_body = OneColumnCsv("d", {string("{'l': [") + OFFSET_ZONED_TEXT + "]}"});
  auto error = f.t.QueryError("SELECT d FROM ath.zdb.nested WHERE i = 1");
  Check(Contains(error, "column \"d\" could not be read as STRUCT(l TIMESTAMP WITH TIME ZONE[])") &&
            Contains(error, element) && !Contains(error, "gave no reason") && Contains(f.athena.LastQuery(), "WHERE") &&
            f.athena.Count("GetQueryResults") == 1,
        "a pushed fragment bound to the catalog's declared nested type refuses the element nulled two levels down: " +
            error);
  f.athena.csv_body = OneColumnCsv(
      "l", {string("[") + UTC_ZONED_TEXT + ", " + UTC_ZONED_TEXT + "]", string("[") + OFFSET_ZONED_TEXT + "]"});
  error = f.t.QueryError("SELECT l FROM ath.zdb.nested WHERE i = 1");
  Check(Contains(error, "could not be read as TIMESTAMP WITH TIME ZONE[]") && Contains(error, element),
        "a nulled element in the second row, after a row that casts, is still found and named: " + error);
  NoPushdown(f.t);
  const string zoned = OFFSET_ZONED_TEXT;
  const std::vector<std::tuple<string, string, string>> declared = {
      {"l", "TIMESTAMP WITH TIME ZONE[]", "[NULL, " + zoned + "]"},
      {"s", "STRUCT(z TIMESTAMP WITH TIME ZONE)", "{'z': " + zoned + "}"},
      {"m", "MAP(VARCHAR, TIMESTAMP WITH TIME ZONE)", "{k=" + zoned + "}"},
      {"k", "MAP(TIMESTAMP WITH TIME ZONE, INTEGER)", "{" + zoned + "=1}"},
      {"d", "STRUCT(l TIMESTAMP WITH TIME ZONE[])", "{'l': [" + zoned + "]}"},
  };
  for (const auto &column : declared) {
    const auto &name = std::get<0>(column);
    f.athena.csv_body = OneColumnCsv(name, {std::get<2>(column)});
    error = f.t.QueryError("SELECT " + name + " FROM ath.zdb.nested");
    Check(Contains(error, "column \"" + name + "\" could not be read as " + std::get<1>(column)) &&
              Contains(error, element),
          "a whole-table scan refuses the zoned text nulled inside " + name +
              " naming the column, its declared type and the element: " + error);
  }
  Check(f.athena.Count("GetQueryResults") == 2 && f.athena.Submissions().size() == declared.size() + 2,
        "the whole-table statements were typed by the catalog alone");
}

FED_TEST(CsvNestedRefusalNamesTheWholeCellWhenNoElementIsToBlame) {
  BucketFixture f;
  f.athena.csv_body = OneColumnCsv("m", {string("{k=") + UTC_ZONED_TEXT + ", k=" + UTC_ZONED_TEXT + "}"});
  auto error = f.t.QueryError("SELECT m FROM ath.zdb.nested WHERE i = 1");
  Check(Contains(error,
                 "column \"m\" could not be read as MAP(VARCHAR, TIMESTAMP WITH TIME ZONE): "
                 "Map keys must be unique."),
        "a map with a repeated key is refused with the engine's reason, whether the engine threw or nulled the row: " +
            error);
  f.athena.csv_body = OneColumnCsv("l", {"not a list", string("[") + UTC_ZONED_TEXT + "]"});
  error = f.t.QueryError("SELECT l FROM ath.zdb.nested WHERE i = 1");
  Check(Contains(error, "column \"l\" could not be read as TIMESTAMP WITH TIME ZONE[]") &&
            Contains(error, ", value \"not a list\""),
        "text that is not a list at all, in a chunk with a row that casts, is refused naming the whole cell, since no "
        "element can be blamed: " +
            error);
}

FED_TEST(CsvNullCastIsRefusedInsideAListTheSidecarTypes) {
  BucketFixture f;
  f.athena.override_op["GetQueryResults"] =
      FakeResponse::Error(500, "InternalServerException", "An internal server error occurred");
  for (size_t offset : {1, 2}) {
    const string next_id = "qid-" + std::to_string(f.athena.Submissions().size() + offset);
    f.athena.s3_objects["/results-bucket/prefix/" + next_id + ".csv.metadata"] =
        Sidecar(next_id, "", {SidecarColumn("l", "array<timestamp with time zone>", 3, 0)});
  }
  f.athena.csv_body = OneColumnCsv("l", {string("[") + OFFSET_ZONED_TEXT + "]"});
  const auto error = f.t.QueryError("SELECT * FROM athena_query('ath', 'SELECT l FROM zdb.nested')");
  Check(Contains(error, "column \"l\" could not be read as TIMESTAMP WITH TIME ZONE[]") &&
            Contains(error, string(", value \"") + OFFSET_ZONED_TEXT + "\""),
        "a nested type the sidecar spells with angle brackets types the scan, and its nulled element is refused: " +
            error);
}

FED_TEST(CsvNullCastIsRefusedTwoLevelsDownAndNamesTheElementWhereTheEngineLeavesIt) {
  BucketFixture f;
  f.athena.csv_body = OneColumnCsv("ls", {string("[{'z': ") + OFFSET_ZONED_TEXT + "}]"});
  auto error = f.t.QueryError("SELECT ls FROM ath.zdb.deeper WHERE i = 1");
  Check(Contains(error, "column \"ls\" could not be read as STRUCT(z TIMESTAMP WITH TIME ZONE)[]") &&
            Contains(error, string(", value \"") + OFFSET_ZONED_TEXT + "\""),
        "a struct field nulled inside a list entry is refused naming the element: " + error);
  f.athena.csv_body = OneColumnCsv("lm", {string("[{") + OFFSET_ZONED_TEXT + "=1}]"});
  error = f.t.QueryError("SELECT lm FROM ath.zdb.deeper WHERE i = 1");
  Check(
      Contains(error, "column \"lm\" could not be read as MAP(TIMESTAMP WITH TIME ZONE, INTEGER)[]: ") &&
          Contains(error, string(", value \"") + OFFSET_ZONED_TEXT + "\""),
      "a map key nulled inside a list entry is refused naming the element: on the pinned engine the map sizes its "
      "entries "
      "before its key check throws, so the walk reaches the key although the outer list stays unsized; on public 2.0.0 "
      "the key check nulls the map row instead and the outer list is sized: " +
          error);
}

FED_TEST(CsvNestedRefusalLeavesTheConnectionCleanInsideAndOutsideATransaction) {
  BucketFixture f;
  f.athena.csv_body = OneColumnCsv("d", {string("{'l': [") + OFFSET_ZONED_TEXT + "]}"});
  const string element = string(", value \"") + OFFSET_ZONED_TEXT + "\"";
  const string sql = "SELECT d FROM ath.zdb.nested WHERE i = 1";
  const auto first = f.t.QueryError(sql);
  Check(Contains(first, "could not be read as STRUCT(l TIMESTAMP WITH TIME ZONE[])") && Contains(first, element),
        "the nested refusal: " + first);
  Check(
      Contains(f.t.QueryError("SELECT * FROM athena_rows_scan(1::UBIGINT)"), "released when the query that planned it"),
      "the refused nested scan's handle did not outlive its statement");
  CheckEq(f.t.QueryError(sql), first, "the same statement refuses identically when run again");
  f.t.Query("PREPARE n AS " + sql);
  Check(Contains(f.t.QueryError("EXECUTE n"), element) && Contains(f.t.QueryError("EXECUTE n"), element),
        "every EXECUTE re-plans the fragment and refuses the element again");
  f.t.Query("BEGIN");
  Check(Contains(f.t.QueryError(sql), element), "inside a transaction the refusal is the same");
  Check(Contains(f.t.QueryError("SELECT 1"), "aborted"), "and it aborts the transaction like any runtime error");
  f.t.Query("ROLLBACK");
  CheckEq(f.t.Scalar("SELECT 1"), "1", "the connection answers again after ROLLBACK");
}

FED_TEST(CsvNullCastRefusalPastTheFirstChunk) {
  BucketFixture f;
  f.athena.override_metadata = true;
  f.athena.metadata = {Zoned("z")};
  std::vector<string> cells(STANDARD_VECTOR_SIZE, UTC_ZONED_TEXT);
  cells.push_back(OFFSET_ZONED_TEXT);
  f.athena.csv_body = OneColumnCsv("z", cells);
  Check(Contains(f.t.QueryError("SELECT * FROM athena_query('ath', 'SELECT z FROM zdb.zoned')"),
                 string(", value \"") + OFFSET_ZONED_TEXT + "\""),
        "a cell in the second chunk, after a full chunk that cast, is refused with its column named");
}

FED_TEST(HasNullInsideAsksForANullInsideAValidValue) {
  FedTestDB t;
  auto cast_of = [&](const duckdb::LogicalType &type, const std::vector<const char *> &cells) {
    duckdb::Vector text(duckdb::LogicalType::VARCHAR, cells.size());
    for (duckdb::idx_t row = 0; row < cells.size(); row++) {
      text.SetValue(row, cells[row] ? duckdb::Value(cells[row]) : duckdb::Value());
    }
    auto cast = duckdb::make_uniq<duckdb::Vector>(type, cells.size());
    string error;
    duckdb::VectorOperations::TryCast(*t.con.context, text, *cast, cells.size(), &error);
    return cast;
  };
  const auto list = duckdb::LogicalType::LIST(duckdb::LogicalType::INTEGER);
  Check(!duckdb::HasNullInside(*cast_of(list, {"[1, 2]", nullptr, "[3]"}), 3),
        "a NULL list cell is not a NULL inside a value, so no second parse");
  Check(duckdb::HasNullInside(*cast_of(list, {"[1, 2]", "[NULL, 3]"}), 2), "a NULL list element in the last row is");
  const auto record = duckdb::LogicalType::STRUCT({{"a", duckdb::LogicalType::INTEGER}, {"l", list}});
  Check(!duckdb::HasNullInside(*cast_of(record, {"{'a': 1, 'l': [1]}", nullptr}), 2),
        "a NULL struct cell is not, although its fields read NULL under it");
  Check(duckdb::HasNullInside(*cast_of(record, {"{'a': 1, 'l': [1]}", "{'a': NULL, 'l': []}"}), 2),
        "a NULL field under a valid struct is");
  Check(duckdb::HasNullInside(*cast_of(record, {"{'a': 1, 'l': [1]}", "{'a': 2, 'l': [NULL]}"}), 2),
        "and so is a NULL element of a list field");
}

FED_TEST(CsvNestedColumnIsParsedAgainOnlyWhenANullSitsInsideAValue) {
  BucketFixture f;
  f.t.Query("CALL enable_logging('athena')");
  SessionZone(f.t, "UTC");
  NoPushdown(f.t);
  auto reparses = [&] {
    return f.t.Scalar(
        "SELECT count(*) FROM duckdb_logs WHERE type = 'athena' AND message LIKE '%column \"l\" is parsed again%'");
  };
  const string utc = UTC_ZONED_TEXT;
  const string rest = ",\"{'z': " + utc + "}\",\"{k=" + utc + "}\",\"{" + utc + "=1}\",\"{'l': [" + utc + "]}\"\n";
  const duckdb::idx_t rows = STANDARD_VECTOR_SIZE + 452;
  const string next = std::to_string(rows);
  string body = NESTED_HEADER;
  for (duckdb::idx_t row = 0; row < rows; row++) {
    body += "\"" + std::to_string(row) + "\",\"[" + utc + "]\"" + rest;
  }
  const string sql = "SELECT i, l, s, m, k, d FROM ath.zdb.nested";
  f.athena.csv_body = body;
  CheckEq(std::to_string(f.t.Rows(sql).size()), next,
          next + " rows, a full chunk and a partial one, every nested value cast");
  CheckEq(reparses(), "0", "with no NULL anywhere no nested column is parsed again in either chunk");
  f.athena.csv_body = body + "\"" + next + "\",,,,,\n";
  f.t.Rows(sql);
  CheckEq(reparses(), "0", "a row of NULL cells does not make a column parse again");
  f.athena.csv_body = body + "\"" + next + "\",\"[NULL, " + utc + "]\"" + rest;
  f.t.Rows(sql);
  CheckEq(reparses(), "1",
          "a NULL element inside one value makes that column parse its own chunk again, and only that one");
  f.athena.csv_body = body + "\"" + next + "\",\"[" + OFFSET_ZONED_TEXT + "]\"" + rest;
  Check(Contains(f.t.QueryError(sql), "could not be read as TIMESTAMP WITH TIME ZONE[]"),
        "a nulled element is refused");
  CheckEq(reparses(), "2", "and naming it parsed that column's chunk again once");
}

FED_TEST(CsvNestedNullElementsStayNullAndNestedCastsThatSucceedAreUnchanged) {
  BucketFixture f;
  SessionZone(f.t, "UTC");
  NoPushdown(f.t);
  f.athena.csv_body = NestedCsv(OFFSET_ZONED_TEXT);
  Check(Contains(f.t.QueryError("SELECT i, l, s, m, k, d FROM ath.zdb.nested"),
                 string(", value \"") + OFFSET_ZONED_TEXT + "\""),
        "a nested refusal first");
  f.athena.csv_body = NestedCsv(UTC_ZONED_TEXT);
  const string value = string("'") + UTC_ZONED_VALUE + "'";
  CheckEq(Joined(f.t.Rows("SELECT i, l, s, m, k, d FROM ath.zdb.nested")),
          "1|[NULL, " + value + "]|{'z': " + value + "}|{k=" + value + "}|{" + value + "=1}|{'l': [" + value +
              "]};2|NULL|NULL|NULL|NULL|NULL",
          "after it the same connection reads nested values that cast, a NULL element stays NULL inside its list and "
          "a NULL cell stays NULL, with no refusal");
  f.athena.csv_body = string(NESTED_HEADER) + "\"1\",\"[]\",\"{'z': NULL}\",\"{k=NULL}\",\"{}\",\"{'l': []}\"\n";
  CheckEq(Joined(f.t.Rows("SELECT i, l, s, m, k, d FROM ath.zdb.nested")), "1|[]|{'z': NULL}|{k=NULL}|{}|{'l': []}",
          "empty lists and maps, a NULL field and a NULL map value are values, not refusals");
  f.athena.csv_body = NESTED_HEADER;
  Check(f.t.Rows("SELECT i, l, s, m, k, d FROM ath.zdb.nested").empty(), "a header-only nested result is empty");
}

FED_TEST(CsvHeaderRowAndLineRefusalsPreviewTheLineWithoutSplittingACharacter) {
  BucketFixture f;
  f.athena.override_metadata = true;
  f.athena.metadata = {{"n", "integer", 10, 0}};
  const string sql = "SELECT * FROM athena_query('ath', 'SELECT i AS n FROM zdb.zoned')";
  const string tail = "\xC3\xA9" + string(60, 'y');
  const string header = "\"" + string(duckdb::ATHENA_TEXT_PREVIEW_BYTES - 2, 'x');
  f.athena.csv_body = header + tail + "\",\"m\"\n";
  auto error = f.t.QueryError(sql);
  Check(Contains(error, "does not carry 1 quoted fields: " + header + "...") && !Contains(error, tail),
        "a header row with the wrong field count is previewed up to the character that straddles the 200th byte and "
        "the cut is marked: " +
            error);
  const string line = string(duckdb::ATHENA_TEXT_PREVIEW_BYTES - 1, 'x');
  f.athena.csv_body = "\"n\"\n" + line + tail + "\n";
  error = f.t.QueryError(sql);
  Check(Contains(error, "is not the CSV Athena writes: " + line + "...") && !Contains(error, tail),
        "a line that is not CSV is previewed the same way: " + error);
}
