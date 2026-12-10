// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <algorithm>
#include <vector>

#include "ipc_builder.hpp"
#include "mock_athena.hpp"
#include "source/profile.hpp"
#include "source/type_registry.hpp"
#include "zstd_ipc.hpp"

using namespace fedtest;
using duckdb::ATHENA_ENGINE_DUCKDB;
using std::string;

namespace {

struct Route {
  string label;
  string engine;
  bool managed;
};

const Route ARROW = {"Arrow route", ATHENA_ENGINE_DUCKDB, true};
const Route BUCKET = {"bucket workgroup", ATHENA_ENGINE_DUCKDB, false};
const std::vector<Route> ROUTES = {ARROW, BUCKET};

const char *const CSV_WHOLE_TABLE = "SELECT id, \"name\", amount, \"day\" FROM sales.orders";
const char *const JOIN_SQL = "SELECT o.id, o.name, l.tag FROM ath.sales.orders o JOIN loc l USING (id) ORDER BY o.id";
const char *const FILTERED_COUNT = "SELECT count(*) FROM ath.sales.orders WHERE id > 1";

void AddLedger(MockAthena &athena) {
  MockTable ledger;
  ledger.name = "ledger";
  ledger.columns = {{"id", "bigint"}, {"name", "string"}, {"amount", "decimal(10,2)"}, {"noise", "bigint"}};
  athena.AddTable(
      "sales", ledger,
      "SELECT range::BIGINT AS id, CASE WHEN range % 7 = 0 THEN NULL ELSE 'name-' || (range % 13) END AS name, "
      "(range % 100)::DECIMAL(10,2) AS amount, (hash(range) >> 1)::BIGINT AS noise FROM range(3000)");
}

struct StatementFixture {
  explicit StatementFixture(const Route &route = ARROW, bool ledger = false) : athena(t) {
    auto &wg = athena.workgroups["primary"];
    wg.effective_engine = route.engine;
    wg.selected_engine = route.engine;
    wg.managed_results = route.managed;
    wg.output_location = route.managed ? "" : "s3://results-bucket/prefix/";
    AddOrders(athena);
    if (ledger) {
      AddLedger(athena);
    }
    FastPolling(t);
    t.Query("CALL enable_logging('athena')");
    AttachAthena(t);
    t.Query("CREATE TABLE loc (id BIGINT, tag VARCHAR)");
    t.Query("INSERT INTO loc VALUES (1, 'x'), (3, 'z')");
  }
  FedTestDB t;
  MockAthena athena;
};

void CheckExecutions(MockAthena &athena, size_t want, const string &what) {
  CheckEq(std::to_string(athena.Submissions().size()), std::to_string(want), what);
}

string SortedStreamGets(MockAthena &athena) {
  auto gets = athena.StreamGets();
  std::sort(gets.begin(), gets.end());
  return Joined(gets);
}

void CheckOneResultRead(StatementFixture &f, const Route &route) {
  const auto streams = f.athena.StreamGets().size();
  const auto objects = f.athena.S3Gets().size();
  Check(route.managed ? streams == 1 && objects == 0 : streams == 0 && objects == 1,
        route.label + ": one data read, saw " + std::to_string(streams) + " stream GETs and " +
            std::to_string(objects) + " S3 GETs");
}

void AnswerEveryStatementWithTheRows(StatementFixture &f) {
  f.athena.force_state = "SUCCEEDED";
  f.athena.rewrite_stream = [&f](const string &, const string &) {
    return f.athena.StoreIpc("SELECT id, name FROM sales.orders ORDER BY id");
  };
  f.athena.override_metadata = true;
  f.athena.metadata = {{"id", "bigint", 19, 0}, {"name", "varchar", 0, 0}};
  f.athena.csv_body = "\"id\",\"name\"\n\"1\",\"ann\"\n\"2\",\"bob\"\n\"3\",\"cy\"\n";
}

std::vector<string> Members(int count) {
  std::vector<string> out;
  for (int i = 0; i < count; i++) {
    out.push_back("m" + std::to_string(i));
  }
  return out;
}

struct EnumArm {
  string label;
  string stream;
  string rows;
};

EnumArm VectorSpanningArm() {
  const int rows = 5000;
  string validity(static_cast<size_t>((rows + 7) / 8), '\xff');
  string indices;
  string expected;
  for (int i = 0; i < rows; i++) {
    const bool null = i == 3000 || i == 4999;
    if (null) {
      validity[static_cast<size_t>(i / 8)] = static_cast<char>(validity[static_cast<size_t>(i / 8)] & ~(1 << (i % 8)));
    }
    indices += static_cast<char>(i % 2);
    expected += string(i ? ";" : "") + (null ? "NULL" : (i % 2 ? "happy" : "sad")) + "|VARCHAR";
  }
  return {"5000 rows in one batch with NULLs past the first vector",
          SchemaMessageOf({EnumField()}) + Utf8DictionaryBatch(0, {"sad", "happy"}, BodyEncoding::ZSTD) +
              EncodedOneColumnRecordBatch(rows, 2, validity, indices, BodyEncoding::ZSTD) + Eos(),
          expected};
}

EnumArm ListArm() {
  const duckdb::vector<std::pair<string, string>> keys = {{"ATHENA:Type", "ENUM[]"},
                                                          {"ATHENA:TypeDetail", "ENUM[]"},
                                                          {"ATHENA:type", "ENUM[]"},
                                                          {duckdb::ATHENA_TYPE_DETAILS_KEY, "ENUM[]"}};
  const FieldSpec en{"en", NANOARROW_TYPE_LIST, false, {FieldSpec{"item", NANOARROW_TYPE_UINT8, true}}, keys};
  const string offsets = Bytes<int32_t>(0) + Bytes<int32_t>(2) + Bytes<int32_t>(3);
  return {"a list of members on each row",
          SchemaMessageOf({en}) + Utf8DictionaryBatch(0, {"sad", "happy"}, BodyEncoding::ZSTD) +
              EncodedRecordBatch(2, {{2, 0}, {3, 0}}, {string(), offsets, string(), string("\x01\x00\x01", 3)},
                                 BodyEncoding::ZSTD) +
              Eos(),
          "[happy, sad]|VARCHAR[];[happy]|VARCHAR[]"};
}

std::vector<EnumArm> EnumArms() {
  const string schema = SchemaMessageOf({EnumField()});
  const string members = Utf8DictionaryBatch(0, {"sad", "happy"}, BodyEncoding::ZSTD);
  const string one = string("\x01", 1);
  return {
      {"stored prefixes, one row", EnumDictionaryStream(BodyEncoding::ZSTD_STORED), "happy|VARCHAR"},
      {"zstd frames, one row", EnumDictionaryStream(BodyEncoding::ZSTD), "happy|VARCHAR"},
      {"three batches after one dictionary, with a NULL index",
       schema + members + EncodedOneColumnRecordBatch(2, 0, string(), string("\x01\x00", 2), BodyEncoding::ZSTD) +
           EncodedOneColumnRecordBatch(2, 1, string("\x02", 1), string("\x14\x01", 2), BodyEncoding::ZSTD_STORED) +
           EncodedOneColumnRecordBatch(1, 0, string(), one, BodyEncoding::ZSTD) + Eos(),
       "happy|VARCHAR;sad|VARCHAR;NULL|VARCHAR;happy|VARCHAR;happy|VARCHAR"},
      {"a dictionary replaced between two batches",
       schema + Utf8DictionaryBatch(0, {"x", "y"}, BodyEncoding::ZSTD_STORED) +
           EncodedOneColumnRecordBatch(1, 0, string(), one, BodyEncoding::ZSTD) +
           Utf8DictionaryBatch(0, {"p", "q"}, BodyEncoding::ZSTD) +
           EncodedOneColumnRecordBatch(1, 0, string(), one, BodyEncoding::ZSTD_STORED) + Eos(),
       "y|VARCHAR;q|VARCHAR"},
      {"a 300-member dictionary behind uint16 indices",
       SchemaMessageOf({EnumField(NANOARROW_TYPE_UINT16)}) + Utf8DictionaryBatch(0, Members(300), BodyEncoding::ZSTD) +
           EncodedOneColumnRecordBatch(1, 0, string(), Bytes<uint16_t>(299), BodyEncoding::ZSTD) + Eos(),
       "m299|VARCHAR"},
      {"65536 members behind uint32 indices",
       SchemaMessageOf({EnumField(NANOARROW_TYPE_UINT32)}) +
           Utf8DictionaryBatch(0, Members(65536), BodyEncoding::ZSTD) +
           EncodedOneColumnRecordBatch(1, 0, string(), Bytes<uint32_t>(65535), BodyEncoding::ZSTD) + Eos(),
       "m65535|VARCHAR"},
      {"a column whose only row is NULL",
       schema + members + EncodedOneColumnRecordBatch(1, 1, string("\x00", 1), one, BodyEncoding::ZSTD) + Eos(),
       "NULL|VARCHAR"},
      VectorSpanningArm(),
      ListArm()};
}

void CheckEnumArm(const EnumArm &arm, const string &sql) {
  StatementFixture f;
  f.athena.rewrite_stream = [&arm](const string &, const string &) { return arm.stream; };
  const string what = arm.label + ": ";
  CheckEq(Joined(f.t.Rows(sql)), arm.rows, what + "the streamed pipeline resolves every index through its dictionary");
  CheckEq(Joined(f.t.Rows(sql)), arm.rows, what + "and again from the warm schema cache");
  f.t.Query("EXPLAIN " + sql);
  f.t.Query("PREPARE en_streamed AS " + sql);
  CheckExecutions(f.athena, 2, what + "two reads, the first binding by running, and nothing for the warm schema cache");
  CheckEq(Joined(f.t.Rows("EXECUTE en_streamed")) + ";" + Joined(f.t.Rows("EXECUTE en_streamed")),
          arm.rows + ";" + arm.rows, what + "the prepared read executes twice on the streamed pipeline");
  CheckExecutions(f.athena, 4, what + "one execution per read, none for the PREPARE");
  CheckEq(std::to_string(LogLines(f.t, "Athena query: fragment streamed").size()), "4",
          what + "four reads on the streamed pipeline");
  CheckEq(Joined(f.athena.StreamGets()), "qid-1;qid-2;qid-3;qid-4", what + "each execution fetches its result once");
  CheckEq(std::to_string(f.athena.Count("GetQueryResults")), "0", what + "no route asks for metadata");
}

}  // namespace

FED_TEST(StatementSummarizeCostsOneExecution) {
  for (auto &route : ROUTES) {
    StatementFixture f(route);
    auto rows = f.t.Rows(
        "SELECT column_name || '|' || column_type || '|' || min || '|' || max || '|' || count || '|' || "
        "null_percentage "
        "FROM (SUMMARIZE ath.sales.orders)");
    CheckEq(Joined(rows),
            "id|BIGINT|1|3|3|0.00;name|VARCHAR|ann|cy|3|0.00;amount|DECIMAL(10,2)|10.50|30.25|3|0.00;"
            "day|DATE|2026-01-01|2026-01-03|3|0.00",
            route.label + ": the column statistics of the three rows");
    CheckExecutions(f.athena, 1, route.label + ": one data execution");
    CheckEq(f.athena.LastQuery(), route.managed ? "SELECT * FROM sales.orders" : CSV_WHOLE_TABLE,
            route.label + ": the table is read whole once and summarised locally");
    CheckOneResultRead(f, route);
  }
}

FED_TEST(StatementLocalCtasPushesOnlyTheSelect) {
  for (auto &route : ROUTES) {
    StatementFixture f(route);
    const string what = route.label + ": ";
    f.t.Query("CREATE TABLE local_t AS SELECT id, name FROM ath.sales.orders WHERE id >= 2");
    CheckExecutions(f.athena, 1, what + "one CTAS data execution");
    const bool pushed = route.engine == ATHENA_ENGINE_DUCKDB;
    CheckEq(f.athena.LastQuery(), pushed ? "SELECT id, \"name\" FROM sales.orders WHERE (id >= 2)" : CSV_WHOLE_TABLE,
            what + "only the SELECT travels, never the CREATE TABLE text");
    CheckEq(Joined(f.t.Rows("SELECT id, name FROM local_t ORDER BY id")), "2|bob;3|cy",
            what + "the local table holds the rows");
    CheckEq(f.t.Scalar("SELECT database_name FROM duckdb_tables() WHERE table_name = 'local_t'"), "memory",
            what + "and lives in the local database");
    CheckOneResultRead(f, route);
  }
}

FED_TEST(StatementJoinWithALocalTableReadsTheRemoteSideOnce) {
  for (auto &route : ROUTES) {
    StatementFixture f(route);
    const string what = route.label + ": ";
    CheckEq(Joined(f.t.Rows(JOIN_SQL)), "1|ann|x;3|cy|z", what + "the join answers");
    CheckExecutions(f.athena, 1, what + "one remote data execution");
    CheckEq(f.athena.LastQuery(), "SELECT id, \"name\" FROM sales.orders",
            what + "the remote side is read with the columns the join uses and the join stays local");
    CheckOneResultRead(f, route);
  }
  StatementFixture warm;
  warm.t.Rows(JOIN_SQL);
  warm.t.Rows(JOIN_SQL);
  CheckExecutions(warm.athena, 2, "two remote data reads");
  CheckEq(Joined(warm.athena.StreamGets()), "qid-1;qid-2", "each data read has a stream");
  StatementFixture cold;
  CheckEq(cold.t.Scalar("SELECT (SELECT count(*) FROM ath.sales.orders) + (SELECT count(*) FROM ath.sales.orders) + "
                        "(SELECT count(*) FROM loc)"),
          "8", "two reads of one remote table inside one local statement answer");
  CheckExecutions(cold.athena, 2, "one data execution per scan");
  CheckEq(SortedStreamGets(cold.athena), "qid-1;qid-2", "one stream per scan");
  CheckEq(cold.athena.LastQuery(), "SELECT id FROM sales.orders", "both are counting scans that ask for one column");
  CheckEq(Joined(cold.t.Rows(string(FILTERED_COUNT) + " UNION ALL " + FILTERED_COUNT)), "2;2",
          "a set operation over the remote table answers");
  CheckExecutions(cold.athena, 3, "one data execution for the pushed statement");
  Check(Contains(cold.athena.LastQuery(), "UNION ALL"), "carrying both arms: " + cold.athena.LastQuery());
  cold.t.Query(string("EXPLAIN ") + FILTERED_COUNT);
  CheckExecutions(cold.athena, 3, "EXPLAIN of a new fragment submits nothing");
  CheckEq(SortedStreamGets(cold.athena), "qid-1;qid-2;qid-3", "one stream per data execution");
}

FED_TEST(StatementAthenaQueryTimeTravelTextIsUnchanged) {
  const std::vector<string> clauses = {"AT (VERSION => 3)", "AT (TIMESTAMP => TIMESTAMP '2026-01-02 00:00:00')"};
  for (auto &route : ROUTES) {
    StatementFixture f(route);
    AnswerEveryStatementWithTheRows(f);
    f.t.Query("SET SESSION athena_engine_version = '" + route.engine + "'");
    const string what = route.label + ": ";
    for (auto &clause : clauses) {
      const string text = "SELECT id, name FROM sales.orders " + clause + " ORDER BY id";
      CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', $$" + text + "$$)")), "1|ann;2|bob;3|cy",
              what + "the rows come back");
      CheckEq(f.athena.LastQuery(), text, what + "the clause reaches Athena as written");
    }
    CheckExecutions(f.athena, 2, what + "one execution per statement");
    CheckEq(
        std::to_string(
            LogLines(f.t, route.managed ? "Athena query: fragment streamed" : "Athena query: fragment as csv").size()),
        "2", what + "both statements took the expected transport");
  }
}

FED_TEST(StatementDeclinedConstructKeepsTheStatementLocal) {
  StatementFixture f;
  const string declined = "SELECT count(*) FROM ath.sales.orders WHERE ath.sales.orders.id > 1";
  CheckEq(f.t.Scalar(declined), "2", "the statement answers locally");
  auto lines = LogLines(f.t, "Athena query: pushdown declined");
  CheckEq(Joined(lines),
          "Athena query: pushdown declined on ath: a column reference beginning with the catalog name; use a distinct "
          "table alias to preserve STRUCT field binding",
          "one decline line names the catalog and the construct");
  CheckExecutions(f.athena, 1, "one whole-table data execution per statement");
  Check(!Contains(f.athena.LastQuery(), "count"), "the aggregate is not shipped: " + f.athena.LastQuery());
  f.t.Query("PREPARE declined AS " + declined);
  CheckExecutions(f.athena, 1, "PREPARE binds from the catalog and submits nothing");
  CheckEq(f.t.Scalar("EXECUTE declined"), "2", "an EXECUTE of the declined statement answers locally");
  CheckEq(std::to_string(LogLines(f.t, "Athena query: pushdown declined").size()), "3",
          "PREPARE and EXECUTE each decline once");
  CheckExecutions(f.athena, 2, "and the EXECUTE submits its whole-table execution at scan");
  Check(!Contains(f.athena.LastQuery(), "count"), "nothing is shipped for it: " + f.athena.LastQuery());
  CheckEq(f.t.Scalar(FILTERED_COUNT), "2", "a pushable statement answers");
  CheckExecutions(f.athena, 3, "through one more data execution");
  Check(Contains(f.athena.LastQuery(), "count_star()"), "which ships the whole statement: " + f.athena.LastQuery());
}

FED_TEST(StatementZstdCompressedBatchesDecode) {
  ZstdIpc rewritten;
  StatementFixture f(ARROW, true);
  const string sql = "SELECT id, name, amount, noise FROM ath.sales.ledger ORDER BY id";
  const string want = Joined(f.t.Rows(sql));
  f.athena.rewrite_stream = [&](const string &, const string &bytes) {
    rewritten = ZstdCompressedIpc(bytes);
    return rewritten.bytes;
  };
  CheckEq(Joined(f.t.Rows(sql)), want, "the streamed pipeline inflates every buffer of both batches");
  CheckEq(std::to_string(rewritten.record_batches) + "|" + std::to_string(rewritten.compressed_buffers) + "|" +
              std::to_string(rewritten.stored_buffers),
          "2|16|2",
          "the rewriter compresses every buffer of both batches but the incompressible noise column, which it stores");
  CheckEq(Joined(f.athena.StreamGets()), "qid-1;qid-2", "the plain read and the compressed read");
  CheckEq(std::to_string(LogLines(f.t, "Athena query: fragment streamed").size()), "2",
          "both statements took the streamed path");
}

FED_TEST(StatementEnumDictionaryBatchesDecode) {
  const string sql = "SELECT en, typeof(en) FROM athena_query('ath', $$SELECT 1 AS en$$)";
  for (auto &arm : EnumArms()) {
    CheckNoThrow([&] { CheckEnumArm(arm, sql); }, arm.label + ": every step runs");
  }
}

FED_TEST(StatementEnumIndexPastItsDictionaryIsRefused) {
  const string sql = "SELECT en FROM athena_query('ath', $$SELECT 'happy' AS en$$)";
  const string stream = SchemaMessageOf({EnumField()}) + Utf8DictionaryBatch(0, {"sad", "happy"}, BodyEncoding::ZSTD) +
                        EncodedOneColumnRecordBatch(1, 0, string(), string("\x14", 1), BodyEncoding::ZSTD) + Eos();
  StatementFixture f;
  f.athena.rewrite_stream = [&stream](const string &, const string &) { return stream; };
  const string refusal = "Expected dictionary index >= 0 and < 2 but found value 20";
  CheckThrows([&] { f.t.Query(sql); }, refusal,
              "the streamed pipeline refuses an index past the dictionary in a valid slot");
}
