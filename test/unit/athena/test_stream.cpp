// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <atomic>
#include <chrono>
#include <thread>

#include "mock_athena.hpp"
#include "nanoarrow/nanoarrow.h"
#include "settings/attach_options.hpp"
#include "source/athena_stream.hpp"
#include "source/type_registry.hpp"
#include "transport/arrow_ipc/arrow_result.hpp"
#include "transport/arrow_ipc/fragment_stream.hpp"
#include "transport/arrow_ipc/ipc_pipeline.hpp"
#include "transport/arrow_ipc/schema_cache_key.hpp"

using namespace fedtest;
using std::string;

namespace {

class ExposedBoundSchemaGate : public duckdb::AthenaStreamResult {
 public:
  using duckdb::AthenaStreamResult::AthenaStreamResult;
  using duckdb::AthenaStreamResult::VerifyBoundSchemaAgainstArrival;
};

void MakeStructSchema(ArrowSchema &out, const std::vector<std::pair<const char *, const char *>> &columns) {
  ArrowSchemaInit(&out);
  ArrowSchemaSetTypeStruct(&out, static_cast<int64_t>(columns.size()));
  for (size_t i = 0; i < columns.size(); i++) {
    ArrowSchemaSetFormat(out.children[i], columns[i].second);
    ArrowSchemaSetName(out.children[i], columns[i].first);
  }
}

struct StreamFixture {
  StreamFixture() : athena(t) {
    AddOrders(athena);
    MockTable stamped;
    stamped.name = "stamped";
    stamped.columns = {{"id", "bigint"}, {"ts", "timestamp"}};
    athena.AddTable("sales", stamped, "SELECT * FROM (VALUES (1::BIGINT, TIMESTAMP '2026-05-01 10:00:00')) v(id, ts)");
    FastPolling(t);
    AttachAthena(t);
  }
  FedTestDB t;
  MockAthena athena;
};

void ServeStreamFor(StreamFixture &f, const string &verb, const string &sql) {
  f.athena.rewrite_stream = [&f, verb, sql](const string &query, const string &bytes) {
    return Contains(query, verb) ? f.athena.StoreIpc(sql) : bytes;
  };
}

}

FED_TEST(StreamKnownSchemaNeedsOneDataExecution) {
  StreamFixture f;
  f.t.Query("SELECT id, amount FROM ath.sales.orders WHERE id = 1");
  Check(f.athena.Submissions().size() == 1, "one data execution with no schema query");
  Check(f.athena.StreamGets().size() == 1, "one result-stream GET");
  Check(f.athena.Count("GetQueryResults") == 0, "GetQueryResults is never called on the fetch path");
}

FED_TEST(StreamTimestampReadsOffStream) {
  StreamFixture f;
  CheckEq(f.t.Scalar("SELECT ts FROM ath.sales.stamped"), "2026-05-01 10:00:00",
          "a timestamp column reads straight off the result stream");
  Check(f.athena.Count("GetQueryResults") == 0, "no metadata call for a type the stream describes");
  Check(f.athena.Submissions().size() == 2, "one schema query and one data execution");
  Check(f.athena.StreamGets().size() == 2, "separate schema and data streams");
}

FED_TEST(StreamDecimalAndDateOffStream) {
  StreamFixture f;
  auto rows = f.t.Rows("SELECT amount, day FROM ath.sales.orders ORDER BY amount");
  Check(rows.size() == 3 && rows[0] == "10.50|2026-01-01", "decimal and date read off the stream schema");
  Check(f.athena.Count("GetQueryResults") == 0, "and without a metadata call");
}

FED_TEST(StreamCancelDuringPollStops) {
  StreamFixture f;
  f.athena.running_polls = 5;
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
    if (op == "GetQueryExecution") {
      f.t.con.Interrupt();
    }
  };
  auto error = f.t.QueryError("SELECT * FROM ath.sales.orders");
  Check(Contains(error, "nterrupt"), "a cancel while polling travels: " + error);
  Check(!f.athena.Stopped().empty(), "the running execution is StopQueryExecution'd on cancel");
  Check(f.athena.StreamGets().empty(), "no result stream is read after the cancel");
}

FED_TEST(StreamCancelMidStream) {
  StreamFixture f;
  f.athena.rewrite_stream = [&](const string &query, const string &bytes) {
    f.t.con.Interrupt();
    return bytes;
  };
  auto error = f.t.QueryError("SELECT * FROM ath.sales.orders");
  Check(Contains(error, "nterrupt"), "a cancel during the result-stream read travels: " + error);
}

FED_TEST(StreamGetFailureFailsQueryStickily) {
  StreamFixture f;

  f.athena.stream_status = 500;
  f.athena.stream_error_body = "InternalServerException";
  auto first = f.t.QueryError("SELECT id FROM ath.sales.orders");
  Check(!first.empty(), "a failed result-stream GET fails the query: " + first);
  auto second = f.t.QueryError("SELECT id FROM ath.sales.orders");
  Check(!second.empty(), "and the failure is not swallowed on the next run: " + second);
  Check(f.athena.Submissions().size() == 2 && f.athena.StreamGets().size() == 2,
        "each run makes its own execution and result-stream GET rather than reusing a poisoned read");
}

FED_TEST(StreamOneRedactedTraceLinePerGet) {
  StreamFixture f;
  f.t.Query("SET enable_logging = true");
  f.t.Query("SET logging_level = 'debug'");
  f.t.Query("SELECT id FROM ath.sales.orders WHERE id = 1");
  f.t.Query("SET enable_logging = false");

  CheckEq(f.t.Scalar("SELECT count(*) FROM duckdb_logs WHERE type = 'HTTP'"), "0",
          "core's HTTP logger is detached on the signed GET");
  for (const auto &message : f.t.Rows("SELECT message FROM duckdb_logs")) {
    Check(!Contains(message, "AWS4-HMAC-SHA256"), "no raw Authorization value in any log row");
    Check(!Contains(message, "Signature="), "no SigV4 signature in any log row");
  }
  auto gets = f.t.Rows("SELECT message FROM duckdb_logs WHERE type = 'athena' AND message LIKE '%result-stream%'");
  Check(gets.size() == 1, "one redacted trace line for the data GET, got " + std::to_string(gets.size()));
  for (const auto &get : gets) {
    Check(Contains(get, "GET https://athena.us-east-1.amazonaws.com/query-executions/"), "method and URL logged");
    Check(Contains(get, "Authorization=<redacted>"), "Authorization redacted: " + get);
  }
}

FED_TEST(StreamKnownSchemaSubmitsAtScan) {
  StreamFixture f;
  const string sql = "SELECT name FROM ath.sales.orders WHERE id = 2";
  CheckEq(f.t.Scalar(sql), "bob", "first run");
  CheckEq(f.t.Scalar(sql), "bob", "second run");
  Check(f.athena.Count("GetQueryResults") == 0, "no metadata call on either run");
  Check(f.athena.Submissions().size() == 2, "one data execution per run");
  auto gets = f.athena.StreamGets();
  Check(gets.size() == 2 && gets[1] == "qid-2", "the second scan reads the execution it submitted");
}

FED_TEST(StreamDeclaredSchemaIntegerRetypeIsCastAndAdopted) {
  StreamFixture f;
  const string sql = "SELECT id FROM ath.sales.orders WHERE id = 3";
  CheckEq(f.t.Scalar(sql), "3", "first run binds from the catalog");

  ServeStreamFor(f, "id = 3", "SELECT 3::INTEGER AS id");
  CheckEq(LocalTypes(f.t, sql), "BIGINT",
          "an INTEGER arrival for a pushed fragment planned BIGINT is cast to the planned type");
  CheckEq(DeclaredColumns(f.t, "orders"), "id:INTEGER;name:VARCHAR;amount:DECIMAL(10,2);day:DATE",
          "and the column's table adopts the arrived type");
  CheckEq(LocalTypes(f.t, sql), "INTEGER", "so the next run plans the adopted type");

  ServeStreamFor(f, "id = 3", "SELECT '3' AS id");
  auto error = f.t.QueryError(sql);
  Check(Contains(error, "'id' VARCHAR") && Contains(error, "'id' INTEGER") &&
            Contains(error, "CALL athena_clear_cache()"),
        "a re-type outside the integer family is refused with the expected and actual logical types: " + error);
  Check(Contains(f.t.QueryError(sql), "CALL athena_clear_cache()"), "the incompatible type remains refused");
  f.athena.rewrite_stream = nullptr;
  CheckEq(LocalTypes(f.t, sql), "INTEGER", "the table's own BIGINT is cast to the adopted type on a later run");
}

FED_TEST(StreamCachedSchemaSpellingChangeRefused) {
  StreamFixture f;
  const string sql = "SELECT typeof(u) || ':' || u FROM athena_query('ath', 'SELECT ''seed'' AS u')";
  const string uuid = "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11";
  ServeStreamFor(f, "'seed'", "SELECT '" + uuid + "'::UUID AS u");
  CheckEq(f.t.Scalar(sql), "UUID:" + uuid, "the first statement caches the UUID spelling");

  ServeStreamFor(f, "'seed'", "SELECT 'not a uuid' AS u");
  auto error = f.t.QueryError(sql);
  Check(Contains(error, "result schema changed since it was cached") &&
            Contains(error, "arrived with type details 'VARCHAR' but 'UUID' were expected") &&
            Contains(error, "Run the query again"),
        "changed spelling behind the same text format is refused and evicted: " + error);
  CheckEq(f.t.Scalar(sql), "VARCHAR:not a uuid", "the next statement binds the new spelling");

  ServeStreamFor(f, "'seed'", "SELECT '" + uuid + "'::UUID AS u");
  error = f.t.QueryError(sql);
  Check(Contains(error, "arrived with type details 'UUID' but 'VARCHAR' were expected") &&
            Contains(error, "Run the query again"),
        "the reverse spelling change is also refused and evicted: " + error);
  CheckEq(f.t.Scalar(sql), "UUID:" + uuid, "the next statement binds UUID again");
}

FED_TEST(StreamReExecuteColumnCountChangeRefused) {
  StreamFixture f;
  const string sql = "SELECT id FROM ath.sales.orders WHERE id = 3";
  CheckEq(f.t.Scalar(sql), "3", "first run");
  ServeStreamFor(f, "id = 3", "SELECT 3::BIGINT AS id, 'x' AS extra");
  auto error = f.t.QueryError(sql);
  Check(Contains(error, "result has 2 columns") && Contains(error, "planned with 1"),
        "a differing column count on the re-execution is refused: " + error);
}

FED_TEST(StreamKeylessArrivalIsRefusedOnEveryRun) {
  StreamFixture f;
  const auto keyless = ArrowIpcFromQuery(f.t.con, "SELECT 7 AS one", FieldMetadata{{"one", {}}});
  f.athena.rewrite_stream = [&](const string &query, const string &bytes) {
    return Contains(query, "7 AS one") ? keyless : bytes;
  };
  const string sql = "SELECT typeof(one) || ':' || one FROM athena_query('ath', 'SELECT 7 AS one')";
  const string refusal = string("column 'one' arrived without the ") + duckdb::ATHENA_TYPE_DETAILS_KEY;
  auto error = f.t.QueryError(sql);
  Check(Contains(error, refusal), "first run: a key-less column is refused, and the error names it: " + error);
  error = f.t.QueryError(sql);
  Check(Contains(error, refusal), "second run: the cached schema does not rescue a key-less arrival: " + error);
  Check(f.athena.Count("GetQueryResults") == 0, "the single-stream path never asks GetQueryResults");
}

namespace {

const char *const KEYLESS_SQL = "SELECT typeof(one) || ':' || one FROM athena_query('ath', 'SELECT 7 AS one')";

string KeylessRefusal() { return string("column 'one' arrived without the ") + duckdb::ATHENA_TYPE_DETAILS_KEY; }

void ServeKeylessOne(StreamFixture &f) {
  const auto keyless = ArrowIpcFromQuery(f.t.con, "SELECT 7 AS one", FieldMetadata{{"one", {}}});
  f.athena.rewrite_stream = [keyless](const string &query, const string &bytes) {
    return Contains(query, "7 AS one") ? keyless : bytes;
  };
}

}

FED_TEST(StreamKeylessRefusalForgetsTheRejectedSchema) {
  StreamFixture f;
  ServeKeylessOne(f);
  Check(Contains(f.t.QueryError(KEYLESS_SQL), KeylessRefusal()), "the key-less first response is refused");
  f.athena.rewrite_stream = nullptr;
  CheckEq(f.t.Scalar(KEYLESS_SQL), "INTEGER:7",
          "a repaired response for the same text on the same connection is read, not refused from a cached rejection");
  Check(f.athena.Submissions().size() == 2, "the repaired statement executed again to see the repair");
}

FED_TEST(StreamWarmCacheRefusesAKeylessArrival) {
  StreamFixture f;
  CheckEq(f.t.Scalar(KEYLESS_SQL), "INTEGER:7", "the first response carries the key and is read");
  ServeKeylessOne(f);
  auto error = f.t.QueryError(KEYLESS_SQL);
  Check(Contains(error, KeylessRefusal()),
        "a key-less response behind a warm schema cache is refused, naming the column, as it is cold: " + error);
  f.athena.rewrite_stream = nullptr;
  CheckEq(f.t.Scalar(KEYLESS_SQL), "INTEGER:7", "the next keyed response is read again");
  Check(f.athena.Submissions().size() == 3, "one execution per statement, nothing answered from the cache alone");
}

FED_TEST(StreamKeylessRefusalOnBindOnlyPaths) {
  StreamFixture f;
  const string query = "SELECT one FROM athena_query('ath', 'SELECT 7 AS one')";
  const string describe = "SELECT column_type FROM (DESCRIBE " + query + ")";
  ServeKeylessOne(f);
  Check(Contains(f.t.QueryError(describe), KeylessRefusal()), "DESCRIBE binds cold and refuses the key-less column");
  f.athena.rewrite_stream = nullptr;
  CheckEq(f.t.Scalar(describe), "INTEGER", "after the repair DESCRIBE binds afresh: the rejected schema was not kept");
  CheckEq(f.t.Scalar(query), "7", "the statement reads and warms the cache");
  ServeKeylessOne(f);
  const auto executions = f.athena.Submissions().size();
  CheckEq(f.t.Scalar(describe), "INTEGER", "DESCRIBE binds from the cached schema and opens no stream");
  CheckNoThrow([&] { f.t.Rows("EXPLAIN " + query); }, "EXPLAIN binds from the cached schema too");
  auto prepared = f.t.con.Prepare(query);
  Check(!prepared->HasError(), "PREPARE binds from the cached schema: " + prepared->GetError());
  Check(f.athena.Submissions().size() == executions, "none of the three bind-only statements ran an execution");
  auto executed = prepared->Execute();
  Check(executed->HasError() && Contains(executed->GetError(), KeylessRefusal()),
        "EXECUTE reaches the key-less arrival and refuses it by name: " + executed->GetError());
  Check(Contains(f.t.QueryError(query), KeylessRefusal()), "and so does the statement itself");
}

FED_TEST(StreamKeylessRefusalIsPerConnection) {
  StreamFixture f;
  ServeKeylessOne(f);
  Check(Contains(f.t.QueryError(KEYLESS_SQL), KeylessRefusal()), "the first connection is refused");
  duckdb::Connection other(f.t.db);
  auto theirs = other.Query(KEYLESS_SQL);
  Check(theirs->HasError() && Contains(theirs->GetError(), KeylessRefusal()),
        "a second connection binds cold in its own cache and is refused the same way: " + theirs->GetError());
  f.athena.rewrite_stream = nullptr;
  theirs = other.Query(KEYLESS_SQL);
  Check(!theirs->HasError() && ValueAt(*theirs, 0, 0).ToString() == "INTEGER:7",
        "the second connection reads the repaired response: " + theirs->GetError());
  CheckEq(f.t.Scalar(KEYLESS_SQL), "INTEGER:7", "so does the first: neither connection kept the rejected schema");
}

FED_TEST(StreamSiblingFragmentsRefuseAKeylessSecondExecution) {
  StreamFixture f;
  const auto keyless = ArrowIpcFromQuery(f.t.con, "SELECT 7 AS one", FieldMetadata{{"one", {}}});
  auto gets = std::make_shared<int>(0);
  f.athena.rewrite_stream = [keyless, gets](const string &query, const string &bytes) {
    return Contains(query, "7 AS one") && ++*gets > 1 ? keyless : bytes;
  };
  const string fragment = "athena_query('ath', 'SELECT 7 AS one')";
  auto error = f.t.QueryError("SELECT count(*) FROM " + fragment + " a JOIN " + fragment + " b ON a.one = b.one");
  Check(Contains(error, KeylessRefusal()),
        "two scans of one fragment share its bind-time stream; the one that opens a second execution refuses a "
        "key-less arrival there: " +
            error);
  Check(*gets == 2, "two result-stream GETs: the shared bind-time stream and one fresh execution");
}

FED_TEST(StreamDeclaredNamesCheckedAtArrival) {
  StreamFixture f;
  const string sql = "SELECT id FROM ath.sales.orders WHERE id = 3";
  CheckEq(f.t.Scalar(sql), "3", "first run");
  f.athena.rewrite_stream = [&](const string &query, const string &bytes) {
    return Contains(query, "id = 3") ? f.athena.StoreIpc("SELECT 3::BIGINT AS renamed") : bytes;
  };
  auto error = f.t.QueryError(sql);
  Check(Contains(error, "'renamed' BIGINT") && Contains(error, "planned with 'id' BIGINT"),
        "a renamed column of the same type is refused against the catalog contract: " + error);
}

FED_TEST(StreamPreparedStatementReexecutes) {
  StreamFixture f;
  auto prepared = f.t.con.Prepare("SELECT count(*) FROM ath.sales.orders WHERE id > $1");
  Check(!prepared->HasError(), "prepare: " + prepared->GetError());
  auto first = prepared->Execute(duckdb::Value::BIGINT(0));
  Check(!first->HasError(), "first execute");
  auto second = prepared->Execute(duckdb::Value::BIGINT(1));
  Check(!second->HasError(), "second execute");
  auto chunk = second->Fetch();
  Check(chunk && chunk->GetValue(0, 0).ToString() == "2", "second execute's answer");
}

FED_TEST(StreamBoundSchemaArrivalGateRefusesDrift) {
  StreamFixture f;
  duckdb::FederationAthenaConfig config;
  const string endpoint = "athena://us-east-1";
  const string sql = "SELECT id FROM orders";
  const string transaction;
  const string fingerprint = "key-test";
  const duckdb::case_insensitive_map_t<duckdb::LogicalType> declared;
  f.t.InTransaction([&](duckdb::ClientContext &context) {
    auto &held = *context.registered_state->GetOrCreate<duckdb::FederationArrowResults>(
        duckdb::FederationArrowResults::StateKey());
    ArrowSchema bound;
    MakeStructSchema(bound, {{"id", "l"}});
    held.PublishSchema(duckdb::FederationSchemaCacheKey(endpoint, fingerprint, transaction, sql), bound, nullptr);
    bound.release(&bound);

    auto &catalog = duckdb::Catalog::GetCatalog(context, duckdb::Identifier("ath")).Cast<duckdb::FederationCatalog>();
    const duckdb::FedFragmentRequest request{context,     catalog, sql, declared, duckdb::optional_idx(),
                                             transaction, 1 << 20};
    ExposedBoundSchemaGate gate(request, endpoint, config, string(), fingerprint);

    ArrowSchema match;
    MakeStructSchema(match, {{"id", "l"}});
    CheckNoThrow([&] { gate.VerifyBoundSchemaAgainstArrival(match, {}); },
                 "an arrival matching the bound schema passes");
    match.release(&match);

    ArrowSchema retyped;
    MakeStructSchema(retyped, {{"id", "i"}});
    CheckThrows([&] { gate.VerifyBoundSchemaAgainstArrival(retyped, {}); },
                "column 0 'id' of the fragment arrived encoded as 'i' but was planned as 'l'",
                "a per-column format drift from the bound schema is refused");
    retyped.release(&retyped);

    ArrowSchema widened;
    MakeStructSchema(widened, {{"id", "l"}, {"extra", "u"}});
    CheckThrows([&] { gate.VerifyBoundSchemaAgainstArrival(widened, {}); },
                "planned with 1 columns but 2 arrived on its result stream",
                "a differing column count from the bound schema is refused");
    widened.release(&widened);
  });
}

FED_TEST(StreamRescanWaiterIsInterruptedWhileAnotherScanSubmits) {
  for (const bool interrupt : {true, false}) {
    StreamFixture f;
    std::atomic<bool> submitting{false};
    f.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
      if (op == "StartQueryExecution") {
        submitting = true;
        std::this_thread::sleep_for(std::chrono::milliseconds(interrupt ? 2000 : 600));
      }
    };
    f.t.InTransaction([&](duckdb::ClientContext &context) {
      const string endpoint = "athena://us-east-1";
      const string sql = "SELECT id FROM sales.orders";
      const string fingerprint = "waiter-test";
      const auto config = duckdb::FederationAthenaResolveConfig(&context, endpoint, nullptr);
      auto &held = *context.registered_state->GetOrCreate<duckdb::FederationArrowResults>(
          duckdb::FederationArrowResults::StateKey());
      ArrowSchema cached;
      MakeStructSchema(cached, {{"id", "l"}});
      held.PublishSchema(duckdb::FederationSchemaCacheKey(endpoint, fingerprint, string(), sql), cached, nullptr);
      cached.release(&cached);
      auto &catalog = duckdb::Catalog::GetCatalog(context, duckdb::Identifier("ath")).Cast<duckdb::FederationCatalog>();
      const duckdb::case_insensitive_map_t<duckdb::LogicalType> declared;
      const duckdb::FedFragmentRequest request{context,  catalog, sql, declared, duckdb::optional_idx(),
                                               string(), 1 << 20};
      auto result = duckdb::make_uniq<duckdb::AthenaStreamResult>(request, endpoint, config, string(), fingerprint);
      result->ReadExecutionAgainOnRescan();
      const auto handle = held.AddStream(std::move(result))->Handle();
      duckdb::ArrowStreamParameters parameters;
      parameters.filters = nullptr;
      auto scan = [&](string &error) {
        try {
          duckdb::FederationStreamResult::Produce(handle, parameters);
        } catch (std::exception &ex) {
          error = ex.what();
        }
      };
      string first_error, second_error;
      std::chrono::steady_clock::time_point second_done;
      std::thread first([&] { scan(first_error); });
      for (int waited = 0; !submitting && waited < 2000; waited++) {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
      }
      Check(submitting.load(), "the first scan reached its submission");
      std::thread second([&] {
        scan(second_error);
        second_done = std::chrono::steady_clock::now();
      });
      std::this_thread::sleep_for(std::chrono::milliseconds(300));
      const auto interrupted_at = std::chrono::steady_clock::now();
      if (interrupt) {
        f.t.con.Interrupt();
      }
      second.join();
      first.join();
      const auto after_ms = std::chrono::duration<double, std::milli>(second_done - interrupted_at).count();
      if (interrupt) {
        Check(Contains(second_error, "nterrupt") && after_ms < 700,
              "a scan waiting for another scan of the same call to finish submitting is interrupted within the wait "
              "slice, not after that submission returns: " +
                  std::to_string(static_cast<int>(after_ms)) + " ms after the interrupt, " + second_error);
        Check(Contains(first_error, "nterrupt"),
              "the submitting scan is interrupted at its next check: " + first_error);
        Check(f.athena.Submissions().size() == 1, "and the waiter never submitted: " + SubmittedQueries(f.athena));
      } else {
        const auto gets = f.athena.StreamGets();
        Check(first_error.empty() && second_error.empty() && f.athena.Submissions().size() == 1 && gets.size() == 2 &&
                  gets[0] == gets[1],
              "a waiter woken by the opener's publication reads that execution again instead of submitting: " +
                  first_error + second_error + " " + SubmittedQueries(f.athena) + " reads of " + Joined(gets));
      }
    });
    f.athena.on_rpc = nullptr;
  }
}

FED_TEST(StreamDdlResultAnswersCountWithoutOpeningTheStream) {
  StreamFixture f;
  f.athena.accept_writes = true;
  f.t.Query("CALL enable_logging('athena')");
  ExpectUpdateCountStatement(f.athena, "", "", "", DUCKDB_SUCCESS_RESULTS);
  ServeStreamFor(f, "DROP TABLE", "SELECT CAST(NULL AS TINYINT) AS Success WHERE false");
  const string drop = "SELECT * FROM athena_query('ath', 'DROP TABLE sales.copy')";
  auto result = f.t.Query(drop);
  Check(result->GetNames().size() == 1 && result->GetNames()[0].GetIdentifierName() == "Count" &&
            result->GetTypes()[0] == duckdb::LogicalType::BIGINT,
        "a DROP TABLE through athena_query answers one Count BIGINT column, the shape the CSV route answers");
  Check(result->RowCount() == 1 && ValueAt(*result, 0, 0).ToString() == "0",
        "one row carrying the UpdateCount the service reports, 0");
  Check(f.athena.StreamGets().empty(),
        "the result stream, whose Success column is not the described BOOLEAN, was never opened");
  Check(f.athena.Count("GetQueryResults") == 1 && f.athena.Submissions().size() == 1,
        "one execution and one GetQueryResults asking for one row");
  CheckEq(
      f.t.Scalar(
          "SELECT count(*) FROM duckdb_logs WHERE message LIKE 'Athena query: execution qid-1, % %, reports an update "
          "count of 0, so its result is not read'"),
      "1", "the extension logs the count and that the result was not read");
  ExpectUpdateCountStatement(f.athena, "DDL", "DROP_TABLE", "", DDL_RESULTS);
  CheckEq(Joined(f.t.Rows(drop)), "0",
          "once the service types the execution, the DDL arm of the shared classifier answers the same row");
  Check(f.athena.StreamGets().empty() && f.athena.Submissions().size() == 2, "again without opening the stream");
  CheckEq(Joined(f.t.Rows("SELECT column_name, column_type FROM (DESCRIBE " + drop + ")")), "Count|BIGINT",
          "DESCRIBE shows the Count BIGINT column");
  f.t.Query("EXPLAIN " + drop);
  Check(f.athena.Submissions().size() == 2, "DESCRIBE and EXPLAIN submit nothing: the drop runs at the first scan");
}

FED_TEST(StreamUpdateCountStatementAnswersUpdateCount) {
  StreamFixture f;
  f.athena.accept_writes = true;
  f.t.Query("CALL enable_logging('athena')");
  const string insert = AthenaQueryOf(INSERT_SQL);
  ExpectUpdateCountStatement(f.athena, "DML", "INSERT", "", UpdateCountResults(4));
  CheckEq(Joined(f.t.Rows(insert)), "4", "a typed INSERT answers UpdateCount, as the CSV route does");
  Check(f.athena.StreamGets().empty() && f.athena.Count("GetQueryResults") == 1,
        "without opening the stream: one GetQueryResults");
  ExpectUpdateCountStatement(f.athena, "", "", "", DUCKDB_COUNT_RESULTS);
  ServeStreamFor(f, "INSERT INTO", "SELECT 4::BIGINT AS Count");
  CheckEq(Joined(f.t.Rows(insert)), "4",
          "an untyped INSERT whose GetQueryResults describes the engine's Count column reads the row the engine wrote "
          "off the stream, not the UpdateCount 0 the service reports for it");
  Check(f.athena.StreamGets().size() == 1 && f.athena.StreamGets()[0] == "qid-2",
        "from the stream of its own execution");
  f.athena.query_results_body = DUCKDB_COUNT_HEADER_ONLY_RESULTS;
  ServeStreamFor(f, "CREATE TABLE", "SELECT 4::BIGINT AS Count WHERE false");
  const auto gets_before_create = f.athena.StreamGets().size();
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', 'CREATE TABLE sales.copy (id INTEGER)')")), "0",
          "an untyped CREATE TABLE whose Count result carries only its header answers the UpdateCount 0 the service "
          "reports, one Count 0 row, as the CSV route and a DROP answer");
  Check(f.athena.StreamGets().size() == gets_before_create, "without opening its stream");
  f.athena.query_results_body = DUCKDB_COUNT_RESULTS;
  ServeStreamFor(f, "INSERT INTO", "SELECT 4::BIGINT AS Count");
  f.athena.override_op["GetQueryResults"] =
      FakeResponse::Error(500, "InternalServerException", "An internal server error occurred");
  CheckEq(
      Joined(f.t.Rows(insert)), "4",
      "an untyped write whose GetQueryResults fails is still read through the declared Count column, off the stream");
  CheckEq(f.t.Scalar("SELECT count(*) FROM duckdb_logs WHERE message LIKE 'Athena result: execution qid-% "
                     "could not be described, so its result is read under the Count "
                     "shape the statement was bound with'"),
          "1", "and the failure is logged before the result is read");
  ExpectUpdateCountStatement(f.athena, "DML", "INSERT", "", DUCKDB_COUNT_RESULTS);
  const auto gets_before = f.athena.StreamGets().size();
  auto error = f.t.QueryError(insert);
  Check(Contains(error, "ran, but athena:GetQueryResults could not describe its result") &&
            Contains(error, "InternalServerException") && f.athena.StreamGets().size() == gets_before,
        "a typed write whose count cannot be read fails naming the execution, with no stream read: " + error);
  f.athena.override_op.erase("GetQueryResults");
  CheckEq(Joined(f.t.Rows(insert)), "4",
          "a typed INSERT reads the engine's Count row, 4, instead of the reported UpdateCount, 0");
  Check(f.athena.StreamGets().size() == gets_before + 1, "read off the stream");
}

FED_TEST(StreamDdlWithoutACountRowAnswersCountZero) {
  StreamFixture f;
  f.athena.accept_writes = true;
  f.t.Query("CALL enable_logging('athena')");
  ExpectUpdateCountStatement(f.athena, "", "", "", DUCKDB_COUNT_HEADER_ONLY_RESULTS);
  for (const char *ddl :
       {"CREATE SCHEMA scratch", "CREATE VIEW sales.recent AS SELECT * FROM sales.orders WHERE id > 1"}) {
    auto result = f.t.Query(AthenaQueryOf(ddl));
    Check(!result->HasError() && result->GetNames().size() == 1 &&
              result->GetNames()[0].GetIdentifierName() == "Count" &&
              result->GetTypes()[0] == duckdb::LogicalType::BIGINT && result->RowCount() == 1 &&
              ValueAt(*result, 0, 0).ToString() == "0",
          string("a DDL whose Count result carries only its header answers one Count 0 row: ") + ddl);
  }
  Check(f.athena.StreamGets().empty() && f.athena.Count("GetQueryResults") == 2,
        "from the UpdateCount each GetQueryResults reports, without opening either stream");
  CheckEq(
      f.t.Scalar(
          "SELECT count(*) FROM duckdb_logs WHERE message LIKE 'Athena query: execution qid-%, % %, reports an update "
          "count of 0, so its result is not read'"),
      "2", "each logged as the count the service reports");
  const string create = AthenaQueryOf("CREATE TABLE sales.copy (id INTEGER)");
  f.athena.query_results_body = MockAthena::QueryResultsJson(0, {{"Count", "bigint", 19, 0}}, {{"Count"}, {"0"}});
  ServeStreamFor(f, "CREATE", "SELECT 0::BIGINT AS Count");
  CheckEq(Joined(f.t.Rows(create)), "0", "a Count row the engine wrote as 0 is read off the stream, once");
  Check(f.athena.StreamGets().size() == 1, "that one opened its stream");
  string paged = DUCKDB_COUNT_HEADER_ONLY_RESULTS;
  paged.insert(1, "\"NextToken\":\"tok-1+/==\",");
  f.athena.query_results_body = paged;
  ServeStreamFor(f, "CREATE", "SELECT 7::BIGINT AS Count");
  CheckEq(Joined(f.t.Rows(create)), "7",
          "a header-only first page that hands out a NextToken is read as a result with rows: the Count row comes off "
          "the stream, not the UpdateCount");
  Check(f.athena.StreamGets().size() == 2, "so it opened its stream too");
  f.athena.query_results_body = DUCKDB_COUNT_HEADER_ONLY_RESULTS;
  const auto submissions = f.athena.Submissions().size();
  const auto gets = f.athena.StreamGets().size();
  auto prepared = f.t.con.Prepare(create);
  Check(!prepared->HasError() && f.athena.Submissions().size() == submissions,
        "PREPARE binds the DDL without running it");
  auto run = prepared->Execute();
  Check(!run->HasError() && run->Fetch()->GetValue(0, 0).ToString() == "0" &&
            f.athena.Submissions().size() == submissions + 1,
        "EXECUTE runs it once and answers Count 0");
  run = prepared->Execute();
  Check(!run->HasError() && run->Fetch()->GetValue(0, 0).ToString() == "0" &&
            f.athena.Submissions().size() == submissions + 2,
        "a second EXECUTE runs it once more");
  CheckEq(Joined(f.t.Rows("SELECT column_name, column_type FROM (DESCRIBE " + create + ")")), "Count|BIGINT",
          "DESCRIBE shows the Count BIGINT column");
  f.t.Query("EXPLAIN " + create);
  Check(f.athena.Submissions().size() == submissions + 2, "DESCRIBE and EXPLAIN submit nothing");
  CheckEq(Joined(f.t.Rows(create)) + ";" + Joined(f.t.Rows(create)), "0;0", "the same statement twice answers twice");
  Check(f.athena.Submissions().size() == submissions + 4 && f.athena.StreamGets().size() == gets,
        "each from an execution of its own, none opening a stream");
  f.athena.prepared_statements = {{"make_copy", "CREATE TABLE sales.copy (id INTEGER)"}};
  CheckEq(Joined(f.t.Rows(AthenaQueryOf("EXECUTE make_copy"))), "0",
          "an EXECUTE of an Athena-prepared DDL whose Count result carries only its header answers Count 0 too");
  ExpectUpdateCountStatement(f.athena, "DDL", "CREATE_TABLE", "", DUCKDB_COUNT_HEADER_ONLY_RESULTS);
  CheckEq(Joined(f.t.Rows(create)), "0",
          "a CREATE TABLE the service types as DDL answers the same Count 0 once a StatementType is reported again");
  Check(f.athena.StreamGets().size() == gets, "still without opening a stream");
}

FED_TEST(StreamWriteGateDecidesThePath) {
  StreamFixture f;
  f.athena.accept_writes = true;
  f.t.Query("CALL enable_logging('athena')");
  ExpectUpdateCountStatement(f.athena, "", "", "", "");
  auto error = f.t.QueryError(
      AthenaQueryOf("INSERT INTO sales.orders VALUES (9, ''nine'', 1.00, DATE ''2026-01-09'') RETURNING id"));
  Check(Contains(error, "RETURNING is not supported") && f.athena.Submissions().empty(),
        "a write with unknown returning columns is refused before execution");
  ExpectUpdateCountStatement(f.athena, "", "", "", DUCKDB_COUNT_RESULTS);
  const auto submissions = f.athena.Submissions().size();
  for (const char *write :
       {"INSERT INTO sales.orders SELECT 7 AS returning", "CREATE TABLE sales.copy AS SELECT 1 AS returning",
        "WITH v AS (SELECT 8 AS id) INSERT INTO sales.orders SELECT id FROM v"}) {
    auto prepared = f.t.con.Prepare(AthenaQueryOf(write));
    Check(!prepared->HasError() && f.athena.Submissions().size() == submissions,
          string("a statement the parser classifies as a write stays on the deferred path, the word returning as an "
                 "alias and a WITH prefix included: ") +
              write);
  }
  ServeStreamFor(f, "INSERT INTO", "SELECT 4::BIGINT AS Count");
  CheckEq(Joined(f.t.Rows(AthenaQueryOf(INSERT_SQL))), "4", "the write's count arrives through the rows scan");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders WHERE id > 1"), "2",
          "a pushed fragment, a SELECT the extension wrote, stays on the Arrow scan");
}

FED_TEST(StreamCountStorageSwitchNamesTheReattachWithoutResubmitting) {
  StreamFixture f;
  f.athena.accept_writes = true;
  ExpectUpdateCountStatement(f.athena, "DML", "INSERT", ".csv", DUCKDB_COUNT_RESULTS);
  WorkGroupOn(f.athena, "DuckDB", false);
  auto prepared = f.t.con.Prepare(AthenaQueryOf(INSERT_SQL));
  Check(!prepared->HasError() && f.athena.Submissions().empty(), "binding the write submits nothing");
  auto result = prepared->Execute();
  Check(result->HasError(), "reading the count from the stale stream route fails");
  const auto error = result->GetError();
  Check(Contains(error, "HTTP 400") && Contains(error, duckdb::ATHENA_NO_LOCATION_AT_ATTACH) &&
            Contains(error, duckdb::ATHENA_REATTACH_REMEDY),
        "the count cursor names the storage switch and re-attach remedy: " + error);
  Check(f.athena.Submissions().size() == 1 && f.athena.StreamGets().size() == 1 && f.athena.S3Gets().empty(),
        "the write ran once, and the failed read neither resubmitted it nor changed its result route");
}

FED_TEST(StreamCountRowRefusesAnotherShapeOrAnIncompleteStream) {
  StreamFixture f;
  f.athena.accept_writes = true;
  ExpectUpdateCountStatement(f.athena, "", "", "", DUCKDB_COUNT_RESULTS);
  const string insert = AthenaQueryOf(INSERT_SQL);
  ServeStreamFor(f, "INSERT INTO", "SELECT 4::INTEGER AS Count");
  auto error = f.t.QueryError(insert);
  Check(Contains(error, "was bound as one Count BIGINT column") && Contains(error, "column 'Count' encoded as 'i'"),
        "a Count column arriving in another encoding is refused, naming the column, rather than read under the wrong "
        "type: " +
            error);
  ServeStreamFor(f, "INSERT INTO", "SELECT 4::BIGINT AS rows");
  error = f.t.QueryError(insert);
  Check(
      Contains(error, "column 'rows' encoded as 'l'"),
      "an int64 column of another name is refused too, as the CSV route refuses a header that is not Count: " + error);
  ServeStreamFor(f, "INSERT INTO", "SELECT 4::BIGINT AS Count, 1 AS extra");
  error = f.t.QueryError(insert);
  Check(Contains(error, "carries 2 columns"), "a stream of another width is refused the same way: " + error);
  const duckdb::idx_t two_batches = STANDARD_VECTOR_SIZE + 1;
  ServeStreamFor(f, "INSERT INTO", "SELECT 4::BIGINT AS Count FROM range(" + std::to_string(two_batches) + ")");
  CheckEq(f.t.Scalar("SELECT count(*) || ':' || sum(Count) FROM athena_query('ath', '" + string(INSERT_SQL) + "')"),
          std::to_string(two_batches) + ":" + std::to_string(4 * two_batches),
          "a Count stream of two batches is read whole");
  ServeStreamFor(f, "INSERT INTO", "SELECT NULL::BIGINT AS Count");
  CheckEq(Joined(f.t.Rows(insert)), "NULL", "a NULL Count cell is a NULL");
  ServeStreamFor(f, "INSERT INTO", "SELECT 4::BIGINT AS Count");
  f.athena.content_length = "999";
  error = f.t.QueryError(insert);
  Check(Contains(error, "incomplete") && FedPrefixCount(error) == 1,
        "a stream that ends before the bytes it declared is refused under one lead, never read as a write that "
        "answered: " +
            error);
  f.athena.content_length.clear();
  f.athena.rewrite_stream = [&f](const string &query, const string &bytes) {
    if (!Contains(query, "INSERT INTO")) {
      return bytes;
    }
    auto ipc = f.athena.StoreIpc("SELECT 4::BIGINT AS Count");
    f.athena.stream_cuts = {ipc.size() / 2};
    return ipc;
  };
  CheckEq(Joined(f.t.Rows(insert)), "4", "a stream cut mid-body is resumed by the transport and the row arrives once");
  duckdb::idx_t reads = 0;
  for (const auto &read : f.athena.StreamReads()) {
    reads += read.id == f.athena.Submissions().back().id;
  }
  Check(reads == 2, "through one reopen of the same execution's stream");
  f.athena.stream_cuts.clear();
}

FED_TEST(StreamScanCutMidBodyReportsOneLeadThroughTheEngine) {
  StreamFixture f;
  f.athena.rewrite_stream = [&f](const string &, const string &) {
    const auto ipc = f.athena.StoreIpc("SELECT range AS i FROM range(5000)");
    return ipc.substr(0, ipc.size() - 100);
  };
  const auto error = f.t.QueryError("SELECT * FROM athena_query('ath', 'SELECT range AS i FROM range(5000)')");
  Check(Contains(error, "get_next failed(): Athena result: ") && FedPrefixCount(error) == 1,
        "a body cut after the first batch reaches the user through the engine's arrow_scan wrapper with one lead: " +
            error);
}

FED_TEST(StreamWriteAcrossTheStatementLifecycle) {
  StreamFixture f;
  f.athena.accept_writes = true;
  ExpectUpdateCountStatement(f.athena, "DML", "INSERT", "", UpdateCountResults(4));
  f.t.Query("CALL enable_logging('athena')");
  const string insert = AthenaQueryOf(INSERT_SQL);
  f.t.Query("ATTACH 'athena://us-east-1' AS ro (TYPE athena, READ_ONLY)");
  Check(Contains(f.t.QueryError("SELECT * FROM athena_query('ro', 'INSERT INTO sales.orders VALUES (9)')"),
                 "read-only") &&
            f.athena.Submissions().empty(),
        "on a read-only catalog athena_query refuses the INSERT before anything is submitted");
  auto prepared = f.t.con.Prepare(insert);
  Check(!prepared->HasError() && f.athena.Submissions().empty(), "PREPARE binds the statement without running it");
  auto run = prepared->Execute();
  Check(!run->HasError() && run->Fetch()->GetValue(0, 0).ToString() == "4" && f.athena.Submissions().size() == 1,
        "EXECUTE runs it once and answers the count");
  run = prepared->Execute();
  Check(!run->HasError() && run->Fetch()->GetValue(0, 0).ToString() == "4" && f.athena.Submissions().size() == 2,
        "a second EXECUTE runs it once more");
  CheckEq(Joined(f.t.Rows("SELECT column_name, column_type FROM (DESCRIBE " + insert + ")")), "Count|BIGINT",
          "DESCRIBE shows the Count BIGINT column");
  f.t.Query("EXPLAIN " + insert);
  f.t.Query("CREATE VIEW writes AS " + insert);
  Check(f.athena.Submissions().size() == 2, "DESCRIBE, EXPLAIN and CREATE VIEW submit nothing");
  CheckEq(Joined(f.t.Rows(insert)) + ";" + Joined(f.t.Rows(insert)), "4;4", "the same statement twice answers twice");
  const string sub = "(SELECT Count FROM athena_query('ath', '" + string(INSERT_SQL) + "'))";
  CheckEq(f.t.Scalar("SELECT " + sub + " + " + sub), "8", "two athena_query references in one statement both answer");
  Check(f.athena.Submissions().size() == 6, "each ran its own execution: six in all");
  CheckEq(Joined(f.t.Rows(insert + " WHERE false")), "", "a scan the plan prunes runs nothing");
  CheckEq(Joined(f.t.Rows("SELECT * FROM writes")), "4", "a read of the view runs it once");
  CheckEq(f.t.Scalar(
              "SELECT count(*) FROM duckdb_logs WHERE message LIKE 'Athena query: fragment streamed to % SQL bytes'"),
          "7", "every execution logged its fragment on the streamed route; the binds and the pruned scan logged none");
  f.t.Query("SET athena_engine_version = 'Athena engine version 3'");
  Check(Contains(f.t.QueryError(insert), "the catalog attached on DuckDB") && f.athena.Submissions().size() == 7,
        "routed for engine version 3 the write is refused before submission");
  f.t.Query("RESET athena_engine_version");
  CheckEq(Joined(f.t.Rows(insert)), "4", "and runs again after the reset");
  Check(f.athena.StreamGets().empty(), "no write of this test opened the result stream");
}

FED_TEST(StreamWriteCancelStopsOnlyARunningExecution) {
  StreamFixture f;
  f.athena.accept_writes = true;
  ExpectUpdateCountStatement(f.athena, "DML", "INSERT", "", UpdateCountResults(4));
  const string insert = AthenaQueryOf(INSERT_SQL);
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
    if (op == "GetQueryResults") {
      f.t.con.Interrupt();
    }
  };
  Check(Contains(f.t.QueryError(insert), "nterrupt") && f.athena.Stopped().empty(),
        "a cancel during the count's GetQueryResults ends the statement; the finished execution is not stopped");
  f.athena.running_polls = 2;
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
    if (op == "GetQueryExecution") {
      f.t.con.Interrupt();
    }
  };
  Check(Contains(f.t.QueryError(insert), "nterrupt") && f.athena.Stopped().size() == 1 &&
            f.athena.Stopped()[0] == f.athena.Submissions().back().id,
        "a cancel while the write is still running stops that execution");
  f.athena.on_rpc = nullptr;
  f.athena.running_polls = 0;
  Check(f.athena.StreamGets().empty(), "neither cancel opened the result stream");
}

FED_TEST(StreamExecuteOfAPreparedWriteIsDeferred) {
  StreamFixture f;
  f.athena.accept_writes = true;
  f.athena.prepared_statements = {{"drop_copy", "DROP TABLE sales.copy"}};
  ExpectUpdateCountStatement(f.athena, "", "", "", DUCKDB_SUCCESS_RESULTS);
  const string execute = AthenaQueryOf("EXECUTE drop_copy");
  auto prepared = f.t.con.Prepare(execute);
  Check(!prepared->HasError() && f.athena.Count("GetPreparedStatement") == 1 && f.athena.Submissions().empty(),
        "binding an EXECUTE of an Athena-side prepared write asks GetPreparedStatement for its text and submits "
        "nothing, as the CSV route does");
  CheckEq(Joined(f.t.Rows(execute)), "0", "the EXECUTE answers the Count row at its first scan");
  Check(f.athena.Submissions().size() == 1 && f.athena.StreamGets().empty(), "one execution, no stream opened");
  auto error = f.t.QueryError(AthenaQueryOf("EXECUTE unknown_name"));
  Check(
      Contains(error, "GetPreparedStatement") && Contains(error, "not submitted") && f.athena.Submissions().size() == 1,
      "an EXECUTE whose prepared statement is unknown is refused before submission: " + error);
}
