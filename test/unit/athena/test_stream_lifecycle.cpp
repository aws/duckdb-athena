// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <algorithm>
#include <atomic>
#include <future>

#include "aws/athena_client.hpp"
#include "ipc_builder.hpp"
#include "mock_athena.hpp"
#include "source/athena_stream.hpp"
#include "source/profile.hpp"
#include "source/result_source.hpp"
#include "source/type_registry.hpp"

#if __has_include("duckdb/main/stream_query_result.hpp")
#include "duckdb/main/stream_query_result.hpp"
#define FEDTEST_STREAM_QUERY_RESULT 1
#endif

using namespace fedtest;
using std::string;

namespace {

bool IsMetadataQuery(const string& sql) {
  return duckdb::StringUtil::StartsWith(sql, "SELECT * FROM (") && duckdb::StringUtil::EndsWith(sql, "\n) LIMIT 0");
}

size_t DataSubmissions(MockAthena& athena) {
  size_t count = 0;
  for (const auto& submitted : athena.Submissions()) {
    count += !IsMetadataQuery(submitted.query);
  }
  return count;
}

void CheckNoData(MockAthena& athena, const string& stage) {
  string submitted_sql;
  for (const auto& submitted : athena.Submissions()) {
    submitted_sql += "\n    " + submitted.query;
  }
  Check(DataSubmissions(athena) == 0, stage + " submits only metadata queries:" + submitted_sql);
}

class ObservedHttp final : public FakeHttpUtil {
 public:
  std::atomic<size_t> active{0};
  std::atomic<size_t> delivered{0};
  std::function<void(size_t)> after_chunk;
  std::mutex reads_lock;
  std::vector<size_t> delivered_per_read;

  size_t LargestRead() {
    std::lock_guard<std::mutex> guard(reads_lock);
    return delivered_per_read.empty() ? 0 : *std::max_element(delivered_per_read.begin(), delivered_per_read.end());
  }

  size_t Reads() {
    std::lock_guard<std::mutex> guard(reads_lock);
    return delivered_per_read.size();
  }

  duckdb::unique_ptr<duckdb::HTTPResponse> SendRequest(duckdb::BaseRequest& request,
                                                       duckdb::unique_ptr<duckdb::HTTPClient>& client) override {
    if (request.type != duckdb::RequestType::GET_REQUEST || !Contains(request.url, "/result-stream")) {
      return FakeHttpUtil::SendRequest(request, client);
    }
    auto& get = request.Cast<duckdb::GetRequestInfo>();
    auto original = get.content_handler;
    size_t mine = 0;
    struct Restore {
      decltype(get)& request;
      decltype(original)& handler;
      ObservedHttp& self;
      size_t& mine;
      ~Restore() {
        request.content_handler = handler;
        self.active--;
        std::lock_guard<std::mutex> guard(self.reads_lock);
        self.delivered_per_read.push_back(mine);
      }
    };
    active++;
    Restore restore{get, original, *this, mine};
    if (original) {
      get.content_handler = [&](duckdb::const_data_ptr_t bytes, duckdb::idx_t size) {
        const bool accepted = original(bytes, size);
        if (accepted) {
          mine += size;
          const auto total = delivered.fetch_add(size) + size;
          if (after_chunk) {
            after_chunk(total);
          }
        }
        return accepted;
      };
    }
    return FakeHttpUtil::SendRequest(request, client);
  }
};

struct LifecycleFixture {
  LifecycleFixture() : http(duckdb::make_shared_ptr<ObservedHttp>()), athena(InstallHttp()) {
    MockTable items;
    items.name = "items";
    items.columns = {{"id", "bigint"}, {"value", "string"}};
    athena.AddTable("sample", items, "SELECT 1::BIGINT AS id, 'one'::VARCHAR AS value");
    FastPolling(t);
    AttachAthena(t);
  }

  FedTestDB& InstallHttp() {
    t.http = http;
    duckdb::DBConfig::GetConfig(t.Instance()).SetHTTPUtil(http);
    return t;
  }

  FedTestDB t;
  duckdb::shared_ptr<ObservedHttp> http;
  MockAthena athena;
};

struct RacedSchemaRead {
  LifecycleFixture f;
  duckdb::Connection second{f.t.db};
  std::promise<void> entered;
  std::future<void> begun = entered.get_future();
  Gate held;
  std::future<duckdb::unique_ptr<duckdb::QueryResult>> first;
  bool started = false;

  void Start() {
    first = std::async(std::launch::async, [this] { return f.t.con.Query("SELECT max(seen) FROM ath.sample.stamps"); });
    started = begun.wait_for(std::chrono::seconds(5)) == std::future_status::ready;
  }

  void Finish() {
    held.Release();
    if (first.valid()) {
      first.wait();
    }
    f.athena.on_rpc = nullptr;
    f.athena.store_query_rewrite = nullptr;
  }
};

struct HeldSchemaRead : RacedSchemaRead {
  std::atomic<size_t> schema_calls{0};

  HeldSchemaRead() {
    f.athena.AddTable("sample", Table("stamps", {{"seen", "timestamp"}}),
                      "SELECT TIMESTAMP '2026-05-01 10:00:00' AS seen");
    f.athena.on_rpc = [this](const string& op, const RecordedRequest& request) {
      if (op == "StartQueryExecution" && IsMetadataQuery(MockAthena::Field(request.body, "QueryString"))) {
        if (schema_calls.fetch_add(1) == 0) {
          entered.set_value();
        }
        held.Wait();
      }
    };
    Start();
  }

  ~HeldSchemaRead() { Finish(); }
};

struct FailedSchemaReadHeld : RacedSchemaRead {
  std::atomic<bool> first_schema{true};
  std::atomic<bool> first_poll{true};

  FailedSchemaReadHeld() {
    f.athena.AddTable("sample", Table("stamps", {{"id", "bigint"}, {"seen", "timestamp"}}),
                      "SELECT 1::BIGINT AS id, TIMESTAMP '2026-05-01 10:00:00' AS seen");
    auto local = second.Query("CREATE TEMP TABLE ids AS SELECT 1::BIGINT AS id");
    Check(!local->HasError(), "a local join input is created on the scanning connection: " + local->GetError());
    f.athena.store_query_rewrite = [this](const string& sql) {
      return IsMetadataQuery(sql) && first_schema.exchange(false) ? string("SELECT * FROM denied") : sql;
    };
    f.athena.on_rpc = [this](const string& op, const RecordedRequest& request) {
      if (op == "GetQueryExecution" && MockAthena::Field(request.body, "QueryExecutionId") == "qid-1") {
        if (first_poll.exchange(false)) {
          entered.set_value();
        }
        held.Wait();
      }
    };
    Start();
  }

  ~FailedSchemaReadHeld() { Finish(); }
};

void CheckColdMetadata(const string& statement) {
  for (const bool fallback : {false, true}) {
    LifecycleFixture f;
    if (fallback) {
      NoPushdown(f.t);
    }
    f.t.Query(statement);
    CheckNoData(f.athena, statement + (fallback ? " with fallback" : " with pushdown"));
    Check(f.athena.Submissions().empty(), statement + " binds known columns without submitting a query");
  }
}

void WarmTableSchema(LifecycleFixture& f) {
  NoPushdown(f.t);
  CheckEq(f.t.Described("ath.sample.items"), "id|BIGINT;value|VARCHAR", "table schema");
}

}

FED_TEST(StreamLifecycleColdPrepare) { CheckColdMetadata("PREPARE p AS SELECT * FROM ath.sample.items"); }

FED_TEST(StreamLifecycleColdDescribe) { CheckColdMetadata("DESCRIBE SELECT * FROM ath.sample.items"); }

FED_TEST(StreamLifecycleColdExplain) { CheckColdMetadata("EXPLAIN SELECT * FROM ath.sample.items"); }

FED_TEST(StreamLifecycleKnownColumnsUseEachExecutionsEncoding) {
  for (const bool fallback : {false, true}) {
    LifecycleFixture f;
    MockTable labels;
    labels.name = "labels";
    labels.columns = {{"value", "string"}};
    f.athena.AddTable("sample", labels, "SELECT 'one'::VARCHAR AS value");
    if (fallback) {
      NoPushdown(f.t);
    }
    f.t.Query("PREPARE p AS SELECT value FROM ath.sample.labels");
    Check(f.athena.Submissions().empty(), "known string column is prepared without a query");
    const auto dictionary =
        SchemaMessageOf(
            {FieldSpec{"value", NANOARROW_TYPE_INT32, true, {}, {{duckdb::ATHENA_TYPE_DETAILS_KEY, "VARCHAR"}}}}) +
        Utf8DictionaryBatch(0, {"one", "two"}) +
        EncodedOneColumnRecordBatch(3, 1, string(1, '\x03'),
                                    Bytes<int32_t>(0) + Bytes<int32_t>(1) + Bytes<int32_t>(0)) +
        Eos();
    f.athena.rewrite_stream = [&](const string&, const string&) { return dictionary; };
    CheckEq(Joined(f.t.Rows("EXECUTE p")), "one;two;NULL", "execution decodes dictionary indices and NULL");
    f.athena.Gen("SET arrow_large_buffer_size = true");
    const auto large = f.athena.StoreIpc("SELECT 'long string'::VARCHAR AS value");
    f.athena.rewrite_stream = [&](const string&, const string&) { return large; };
    CheckEq(Joined(f.t.Rows("EXECUTE p")), "long string", "the next execution uses large UTF-8 offsets");
    f.athena.Gen("SET arrow_large_buffer_size = false");
    f.athena.rewrite_stream = nullptr;
    CheckEq(Joined(f.t.Rows("EXECUTE p")), "one", "the next execution uses ordinary UTF-8 offsets");
    Check(f.athena.Submissions().size() == 3 && DataSubmissions(f.athena) == 3,
          "each execution submits only its data query");
  }
}

FED_TEST(StreamLifecycleKnownColumnAliases) {
  LifecycleFixture f;
  f.t.Query("PREPARE p AS SELECT id AS repeated, value AS repeated FROM ath.sample.items");
  Check(f.athena.Submissions().empty(), "duplicate aliases bind locally");
  CheckEq(Joined(f.t.Rows("EXECUTE p")), "1|one", "duplicate aliases align by deduplicated name and position");
  CheckEq(Joined(f.t.Rows("SELECT ID, VALUE FROM ath.sample.items")), "1|one", "case-insensitive column references");
  CheckEq(f.t.Described("SELECT ID, VALUE FROM ath.sample.items"), "id|BIGINT;value|VARCHAR",
          "unaliased references retain the catalog column spelling");
}

FED_TEST(StreamLifecycleAliasSharingARecoverableColumnsNameBindsLocally) {
  LifecycleFixture f;
  MockTable clocks;
  clocks.name = "clocks";
  clocks.columns = {{"t", "timetz"}};
  f.athena.AddTable("sample", clocks, "SELECT '01:02:03+00'::TIMETZ AS t");
  f.t.Query("PREPARE p AS SELECT value AS t FROM ath.sample.items");
  Check(f.athena.Submissions().empty(),
        "an output aliased to another table's recoverable column name still binds locally");
  CheckEq(Joined(f.t.Rows("EXECUTE p")), "one", "execution keeps the planned VARCHAR type and returns the rows");
  CheckEq(f.t.Described("SELECT value AS t FROM ath.sample.items"), "t|VARCHAR",
          "the colliding alias keeps the planned type, not the unrelated column's recovery");
  CheckEq(Joined(f.t.Rows("SELECT id AS t FROM ath.sample.items")), "1",
          "a BIGINT output under the colliding name is not rewritten to text");
}

FED_TEST(StreamLifecycleCaseOnlyNameDriftIsAccepted) {
  LifecycleFixture f;
  MockTable caps;
  caps.name = "caps";
  caps.columns = {{"ID", "bigint"}};
  f.athena.AddTable("sample", caps, "SELECT 7::BIGINT AS \"ID\"");
  f.t.Query("PREPARE p AS SELECT * FROM ath.sample.caps");
  Check(f.athena.Submissions().empty(), "the uppercase catalog column binds locally");
  const auto lowered = f.athena.StoreIpc("SELECT 7::BIGINT AS id");
  f.athena.rewrite_stream = [&](const string& sql, const string& bytes) {
    return IsMetadataQuery(sql) ? bytes : lowered;
  };
  CheckEq(Joined(f.t.Rows("EXECUTE p")), "7", "an arrived name differing from the plan only in case is accepted");
}

FED_TEST(StreamLifecycleKnownColumnShapeDrift) {
  for (const string changed : {"SELECT 1::BIGINT AS id", "SELECT 1::BIGINT AS other, 'one' AS value",
                               "SELECT 'one' AS value, 1::BIGINT AS id"}) {
    LifecycleFixture f;
    f.t.Query("PREPARE p AS SELECT * FROM ath.sample.items");
    const auto payload = f.athena.StoreIpc(changed);
    f.athena.rewrite_stream = [&](const string&, const string&) { return payload; };
    Check(Contains(f.t.QueryError("EXECUTE p"), "planned"), "column arity, labels and order must match the plan");
    Check(f.http->active.load() == 0, "a mismatched schema releases the result reader");
  }
}

FED_TEST(StreamLifecycleExpressionBindsFromThePlan) {
  LifecycleFixture f;
  f.t.Query("PREPARE p AS SELECT sum(id) FROM ath.sample.items");
  Check(f.athena.Submissions().empty(), "an expression is typed by the plan without a query");
  CheckEq(f.t.Scalar("EXECUTE p"), "1", "the expression executes normally");
  Check(f.athena.Submissions().size() == 1 && DataSubmissions(f.athena) == 1,
        "through its data query alone: " + SubmittedQueries(f.athena));
}

FED_TEST(StreamLifecyclePushedShapesBindFromThePlan) {
  LifecycleFixture f;
  for (const string statement : {"WITH c AS (SELECT id FROM ath.sample.items) SELECT count(*) FROM c",
                                 "SELECT id FROM ath.sample.items UNION ALL SELECT 2::BIGINT",
                                 "SELECT (SELECT count(*) FROM ath.sample.items) + 1",
                                 "SELECT id, upper(value) AS shouted FROM ath.sample.items ORDER BY id"}) {
    const auto before = f.athena.Submissions().size();
    f.t.Query("EXPLAIN " + statement);
    Check(f.athena.Submissions().size() == before, statement + ": EXPLAIN submits nothing");
    Check(!f.t.Rows(statement).empty(), statement + ": answers");
    Check(f.athena.Submissions().size() == before + 1 && DataSubmissions(f.athena) == before + 1,
          statement + ": through its data query alone: " + f.athena.LastQuery());
  }
  duckdb::Connection second(f.t.db);
  const auto before = f.athena.Submissions().size();
  auto result = second.Query("SELECT count(*) FROM ath.sample.items WHERE id > 0");
  Check(!result->HasError() && f.athena.Submissions().size() == before + 1 && DataSubmissions(f.athena) == before + 1,
        "a second connection submits its data query alone: " + result->GetError());
}

FED_TEST(StreamLifecyclePlanDriftIsRefusedAtArrival) {
  LifecycleFixture f;
  const string count = "SELECT count(*) FROM ath.sample.items";
  f.athena.rewrite_stream = [&](const string&, const string&) {
    return f.athena.StoreIpc("SELECT 1.5::DOUBLE AS \"count_star()\"");
  };
  auto error = f.t.QueryError(count);
  Check(Contains(error,
                 "schema column 0 is 'count_star()' DOUBLE, but the scan was planned with 'count_star()' BIGINT") &&
            Contains(error,
                     "CALL athena_clear_cache(), then run the query again. Otherwise CAST the expression to the "
                     "planned type") &&
            Contains(error, "SET disabled_optimizers = 'remote_pushdown'"),
        "a result typed otherwise than the plan is refused, naming the cache call, a CAST and the optimizer switch: " +
            error);
  f.athena.rewrite_stream = [&](const string&, const string&) {
    return f.athena.StoreIpc("SELECT 1::BIGINT AS \"count_star()\", 2::BIGINT AS extra");
  };
  error = f.t.QueryError(count);
  Check(Contains(error, "result has 2 columns, but the scan was planned with 1"),
        "a result wider than the plan is refused: " + error);
  f.athena.rewrite_stream = [&](const string&, const string&) {
    return f.athena.StoreIpc("SELECT 1::BIGINT AS renamed_by_the_engine");
  };
  CheckEq(f.t.Scalar(count), "1", "an expression the engine names otherwise is read by position under the plan's type");
  f.athena.rewrite_stream = [&](const string&, const string&) {
    return f.athena.StoreIpc("SELECT 1::BIGINT AS renamed");
  };
  error = f.t.QueryError("SELECT id FROM ath.sample.items WHERE id = 1");
  Check(Contains(error, "'renamed' BIGINT") && Contains(error, "planned with 'id' BIGINT"),
        "a column the catalog names arriving under another name is still refused: " + error);
  CheckEq(f.t.Scalar("SELECT id FROM ath.sample.items UNION ALL SELECT 2::BIGINT AS id LIMIT 1"), "1",
          "a set operation's names are the engine's and are not compared");
  f.athena.rewrite_stream = [&](const string&, const string&) {
    return f.athena.StoreIpc("SELECT 1.5::DOUBLE AS renamed");
  };
  error = f.t.QueryError("SELECT id FROM ath.sample.items UNION ALL SELECT 2::BIGINT AS id LIMIT 1");
  Check(Contains(error, "DOUBLE, but the scan was planned with 'id' BIGINT"), "its types still are: " + error);
}

FED_TEST(StreamLifecycleTableScanDriftNamesTheCacheCallAlone) {
  LifecycleFixture f;
  NoPushdown(f.t);
  f.athena.rewrite_stream = [&](const string& sql, const string& bytes) {
    return IsMetadataQuery(sql) ? bytes : f.athena.StoreIpc("SELECT 1.5::DOUBLE AS id, 'one'::VARCHAR AS value");
  };
  const auto error = f.t.QueryError("SELECT * FROM ath.sample.items");
  Check(Contains(error,
                 "schema column 0 is 'id' DOUBLE, but the scan was planned with 'id' BIGINT. CALL "
                 "athena_clear_cache(), then run the query again.") &&
            !Contains(error, "CAST the expression"),
        "a table scan's drift names the cache call alone, since no expression of the statement is to blame: " + error);
}

FED_TEST(StreamLifecycleAStarOverASubqueryKeepsTheSchemaQuery) {
  LifecycleFixture f;
  f.athena.rewrite_stream = [&](const string& query, const string& bytes) {
    return Contains(query, "max(") ? f.athena.StoreIpc("SELECT 1::INTEGER AS \"max(id)\"") : bytes;
  };
  auto result = f.t.con.Query("SELECT * FROM (SELECT max(items.id) FROM ath.sample.items) s");
  Check(!result->HasError() && result->ColumnName(0).GetIdentifierName() == "max(id)" &&
            result->GetTypes()[0] == duckdb::LogicalType::INTEGER && ValueAt(*result, 0, 0).ToString() == "1",
        "a star over a subquery takes the engine's spelling and type of the inner expression: " + result->ToString());
  Check(f.athena.Submissions().size() == 2 && f.athena.MetadataQueryCount() == 1,
        "through the schema query, since the star's names cannot be checked at arrival: " + SubmittedQueries(f.athena));
}

FED_TEST(StreamLifecycleATableShadowedLocallyKeepsTheSchemaQuery) {
  LifecycleFixture f;
  f.t.Query("ATTACH ':memory:' AS sample");
  f.t.Query("CREATE TABLE sample.items (id INTEGER)");
  CheckEq(f.t.Scalar("SELECT max(id) FROM ath.sample.items"), "1", "the remote table is read, not the local one");
  Check(f.athena.Submissions().size() == 2 && f.athena.MetadataQueryCount() == 1,
        "through the schema query, since the local bind resolved the stripped name to the local table: " +
            SubmittedQueries(f.athena));
}

FED_TEST(StreamLifecycleNestedTimestampsKeepTheSchemaQuery) {
  LifecycleFixture f;
  MockTable nested;
  nested.name = "nested_stamps";
  nested.columns = {{"id", "bigint"}, {"seen", "array<timestamp>"}};
  f.athena.AddTable("sample", nested, "SELECT 1::BIGINT AS id, [TIMESTAMP '2026-05-01 10:00:00'] AS seen");
  CheckEq(f.t.Scalar("SELECT seen FROM ath.sample.nested_stamps"), "['2026-05-01 10:00:00']",
          "a nested timestamp reads");
  Check(f.athena.MetadataQueryCount() == 2 && f.athena.Submissions().size() == 3,
        "through the table's and the fragment's schema queries, since a nested timestamp is not declared: " +
            SubmittedQueries(f.athena));
}

FED_TEST(StreamLifecycleFragmentDuckDbCannotBindKeepsTheSchemaQuery) {
  LifecycleFixture f;
  f.t.Query("CALL enable_logging('athena')");
  f.athena.Gen("CREATE MACRO engine_only(x) AS x + 1");
  CheckEq(f.t.Scalar("SELECT engine_only(id) FROM ath.sample.items"), "2", "a function only the engine knows answers");
  Check(f.athena.Submissions().size() == 2 && f.athena.MetadataQueryCount() == 1,
        "through the schema query and the data query: " + f.athena.LastQuery());
  Check(!LogLines(f.t, "Athena query: the fragment's result types are read from Athena").empty(),
        "and the log names why: " + Joined(LogLines(f.t, "Athena query: the fragment")));
}

FED_TEST(StreamLifecyclePlainTimestampTableReadsItsSchemaOnce) {
  LifecycleFixture f;
  MockTable stamps;
  stamps.name = "stamps";
  stamps.columns = {{"id", "bigint"}, {"seen", "timestamp"}};
  f.athena.AddTable("sample", stamps, "SELECT 1::BIGINT AS id, TIMESTAMP '2026-05-01 10:00:00' AS seen");
  CheckEq(f.t.Scalar("SELECT max(seen) FROM ath.sample.stamps"), "2026-05-01 10:00:00", "an aggregate over the column");
  Check(f.athena.MetadataQueryCount() == 1 && f.athena.Submissions().size() == 2 &&
            IsMetadataQuery(f.athena.Submissions().front().query) &&
            Contains(f.athena.Submissions().front().query, "stamps"),
        "the table's schema is read once, then the data query runs: " + f.athena.Submissions().front().query);
  CheckEq(f.t.Scalar("SELECT min(seen) FROM ath.sample.stamps"), "2026-05-01 10:00:00", "another aggregate");
  Check(f.athena.MetadataQueryCount() == 1 && f.athena.Submissions().size() == 3, "with its data query alone");
  duckdb::Connection second(f.t.db);
  auto result = second.Query("SELECT max(seen) FROM ath.sample.stamps");
  Check(!result->HasError() && f.athena.MetadataQueryCount() == 1 && f.athena.Submissions().size() == 4,
        "a second connection knows the engine's type and submits its data query alone: " + result->GetError());
}

FED_TEST(StreamLifecycleAFailedSchemaReadStaysFailedAcrossAnAdmission) {
  LifecycleFixture f;
  MockTable stamps;
  stamps.name = "stamps";
  stamps.columns = {{"id", "bigint"}, {"seen", "timestamp"}};
  f.athena.AddTable("sample", stamps, "SELECT 1::BIGINT AS id, TIMESTAMP '2026-05-01 10:00:00' AS seen");
  f.athena.store_query_rewrite = [](const string& sql) {
    return IsMetadataQuery(sql) && !Contains(sql, "(seen)") ? string("SELECT * FROM denied") : sql;
  };
  CheckEq(f.t.Scalar("SELECT max(seen) FROM ath.sample.stamps"), "2026-05-01 10:00:00", "the aggregate answers");
  Check(f.athena.MetadataQueryCount() == 2 && f.athena.Submissions().size() == 3,
        "after the table's schema read ended FAILED: " + SubmittedQueries(f.athena));
  MockTable late;
  late.name = "late";
  late.columns = {{"id", "bigint"}};
  f.athena.AddTable("sample", late, "SELECT 1::BIGINT AS id");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sample.late"), "1",
          "a table created after the listing is admitted by a read of its own metadata");
  const auto metadata = f.athena.MetadataQueryCount();
  const auto submitted = f.athena.Submissions().size();
  CheckEq(f.t.Scalar("SELECT min(seen) FROM ath.sample.stamps"), "2026-05-01 10:00:00", "another aggregate answers");
  Check(f.athena.MetadataQueryCount() == metadata + 1 && f.athena.Submissions().size() == submitted + 2,
        "without reading the table's schema again, since the admission leaves the failed read in place: " +
            SubmittedQueries(f.athena));
}

FED_TEST(StreamLifecycleAFailedSchemaReadKeepsTheSchemaQueryForTheProcess) {
  LifecycleFixture f;
  f.t.Query("CALL enable_logging('athena')");
  MockTable stamps;
  stamps.name = "stamps";
  stamps.columns = {{"id", "bigint"}, {"seen", "timestamp"}};
  f.athena.AddTable("sample", stamps, "SELECT 1::BIGINT AS id, TIMESTAMP '2026-05-01 10:00:00' AS seen");
  f.athena.store_query_rewrite = [](const string& sql) {
    return IsMetadataQuery(sql) && !Contains(sql, "(seen)") ? string("SELECT * FROM denied") : sql;
  };
  CheckEq(f.t.Scalar("SELECT max(seen) FROM ath.sample.stamps"), "2026-05-01 10:00:00", "the aggregate answers");
  Check(
      f.athena.MetadataQueryCount() == 2 && f.athena.Submissions().size() == 3,
      "through the fragment's schema query after the table's schema read ended FAILED: " + SubmittedQueries(f.athena));
  CheckEq(f.t.Scalar("SELECT min(seen) FROM ath.sample.stamps"), "2026-05-01 10:00:00", "another aggregate answers");
  Check(f.athena.MetadataQueryCount() == 3 && f.athena.Submissions().size() == 5,
        "without reading the table's schema again in this process: " + SubmittedQueries(f.athena));
  const auto logged = LogLines(f.t, "Athena query: the fragment's result types are read from Athena");
  Check(logged.size() == 2 && Contains(logged[0], "IO error") && Contains(logged[1], "Binder error") &&
            !Contains(Joined(logged), "denied"),
        "the failed schema read and the latched bind log their categories without the query: " + Joined(logged));
  f.athena.store_query_rewrite = nullptr;
  f.t.Query("CREATE TEMP TABLE ids AS SELECT 1::BIGINT AS id");
  CheckEq(f.t.Scalar("SELECT max(seen) FROM ath.sample.stamps JOIN ids USING (id)"), "2026-05-01 10:00:00",
          "a statement that scans the table answers");
  Check(f.athena.MetadataQueryCount() == 4 && f.athena.Submissions().size() == 7,
        "reading its schema, which succeeds now, and its rows: " + SubmittedQueries(f.athena));
  CheckEq(f.t.Scalar("SELECT count(seen) FROM ath.sample.stamps"), "1", "a new aggregate over the column answers");
  Check(f.athena.MetadataQueryCount() == 4 && f.athena.Submissions().size() == 8,
        "from the plan, with its data query alone: " + SubmittedQueries(f.athena));
}

FED_TEST(StreamLifecycleConcurrentSchemaReadsShareTheDiscoveryAndWaitersCanCancel) {
  for (const bool cancel : {false, true}) {
    HeldSchemaRead h;
    std::atomic<bool> queued{false};
    h.f.t.clock->on_lock = [&](std::timed_mutex& lock) {
      queued = true;
      if (cancel) {
        h.second.Interrupt();
        return false;
      }
      h.held.Release();
      lock.lock();
      return true;
    };
    auto waiter =
        std::async(std::launch::async, [&] { return h.second.Query("SELECT min(seen) FROM ath.sample.stamps"); });
    const bool stopped = waiter.wait_for(std::chrono::seconds(10)) == std::future_status::ready;
    h.held.Release();
    auto one = h.first.get();
    auto two = waiter.get();
    Check(queued, "the second connection reached the held schema lock");
    h.f.athena.on_rpc = nullptr;
    Check(h.started && !one->HasError() && Joined(RenderRows(*one)) == "2026-05-01 10:00:00",
          "the first connection reads the schema and its aggregate: " + one->GetError());
    if (cancel) {
      Check(stopped && two->HasError() && Contains(two->GetError(), "nterrupt"),
            "a waiting connection stops before the schema RPC is released: " + two->GetError());
      CheckEq(h.f.t.Scalar("SELECT count(seen) FROM ath.sample.stamps"), "1",
              "cancelling the waiter leaves the first connection's discovered schema usable");
    } else {
      Check(!two->HasError() && Joined(RenderRows(*two)) == "2026-05-01 10:00:00",
            "the waiting connection uses the same schema for its aggregate: " + two->GetError());
    }
    Check(h.schema_calls == 1 && h.f.athena.MetadataQueryCount() == 1,
          "concurrent connections submit only one table schema query: " + SubmittedQueries(h.f.athena));
  }
}

FED_TEST(StreamLifecycleConcurrentFailedSchemaReadCannotUndoASuccessfulTableScan) {
  FailedSchemaReadHeld h;
  std::atomic<bool> queued{false};
  h.f.t.clock->on_lock = [&](std::timed_mutex& lock) {
    queued = true;
    h.held.Release();
    lock.lock();
    return true;
  };
  auto scan = std::async(std::launch::async,
                         [&] { return h.second.Query("SELECT max(seen) FROM ath.sample.stamps JOIN ids USING (id)"); });
  const bool scanned = scan.wait_for(std::chrono::seconds(10)) == std::future_status::ready;
  Check(scanned && queued, "the scan reached the contested schema lock before the failed read was released");
  h.held.Release();
  auto one = h.first.get();
  auto two = scan.get();
  h.f.athena.on_rpc = nullptr;
  h.f.athena.store_query_rewrite = nullptr;
  Check(h.started && !one->HasError() && Joined(RenderRows(*one)) == "2026-05-01 10:00:00",
        "the failed typing read falls back to the fragment's schema: " + one->GetError());
  Check(!two->HasError() && Joined(RenderRows(*two)) == "2026-05-01 10:00:00",
        "the concurrent ordinary scan discovers the table's schema and rows: " + two->GetError());
  const auto before = h.f.athena.MetadataQueryCount();
  CheckEq(h.f.t.Scalar("SELECT count(seen) FROM ath.sample.stamps"), "1",
          "a later pushed fragment uses the successful table declaration");
  Check(h.f.athena.MetadataQueryCount() == before,
        "the failed read cannot leave fallback latched after the successful scan: " + SubmittedQueries(h.f.athena));
}

FED_TEST(StreamLifecycleALatchedViewLogsFailureCategories) {
  LifecycleFixture f;
  f.athena.AddTable("sample", Table("stamps", {{"id", "bigint"}, {"seen", "timestamp"}}),
                    "SELECT 1::BIGINT AS id, TIMESTAMP '2026-05-01 10:00:00' AS seen");
  MockTable view = Table("stamped", {{"id", "bigint"}, {"seen", "timestamp"}});
  view.table_type = "VIRTUAL_VIEW";
  f.athena.AddView("sample", view, "SELECT * FROM sample.stamps");
  f.t.Query("DETACH ath");
  AttachAthena(f.t);
  f.t.Query("CALL enable_logging('athena')");
  f.athena.store_query_rewrite = [](const string& sql) {
    return IsMetadataQuery(sql) && !Contains(sql, "(seen)") ? string("SELECT * FROM denied") : sql;
  };
  CheckEq(f.t.Scalar("SELECT max(seen) FROM ath.sample.stamped"), "2026-05-01 10:00:00", "an aggregate over the view");
  const auto metadata_reads = f.athena.MetadataQueryCount();
  const auto submissions = f.athena.Submissions().size();
  CheckEq(f.t.Scalar("SELECT max(seen) FROM ath.sample.stamped"), "2026-05-01 10:00:00", "answers twice");
  const auto logged = LogLines(f.t, "Athena query: the fragment's result types are read from Athena");
  Check(logged.size() == 2 && Contains(logged[0], "IO error") && Contains(logged[1], "Binder error") &&
            !Contains(Joined(logged), "denied"),
        "the view's failed schema read and latched bind log categories without the query: " + Joined(logged));
  Check(f.athena.MetadataQueryCount() == metadata_reads && f.athena.Submissions().size() == submissions + 1 &&
            Contains(f.athena.LastQuery(), "stamped"),
        "the second aggregate keeps the view's name and does not retry its failed schema read: " +
            SubmittedQueries(f.athena));
}

FED_TEST(StreamLifecycleAFailedSchemaReadIsReadAgainAfterTheCacheIsCleared) {
  LifecycleFixture f;
  MockTable stamps;
  stamps.name = "stamps";
  stamps.columns = {{"id", "bigint"}, {"seen", "timestamp"}};
  f.athena.AddTable("sample", stamps, "SELECT 1::BIGINT AS id, TIMESTAMP '2026-05-01 10:00:00' AS seen");
  f.athena.store_query_rewrite = [](const string& sql) {
    return IsMetadataQuery(sql) && !Contains(sql, "(seen)") ? string("SELECT * FROM denied") : sql;
  };
  CheckEq(f.t.Scalar("SELECT max(seen) FROM ath.sample.stamps"), "2026-05-01 10:00:00", "the aggregate answers");
  Check(f.athena.MetadataQueryCount() == 2 && f.athena.Submissions().size() == 3,
        "through the fragment's schema query after the table's schema read ended FAILED");
  f.athena.store_query_rewrite = nullptr;
  ClearAthenaCache(f.t);
  CheckEq(f.t.Scalar("SELECT max(seen) FROM ath.sample.stamps"), "2026-05-01 10:00:00",
          "after CALL athena_clear_cache() the aggregate answers");
  const auto submissions = f.athena.Submissions();
  Check(f.athena.MetadataQueryCount() == 3 && submissions.size() == 5 && IsMetadataQuery(submissions[3].query) &&
            !Contains(submissions[3].query, "max("),
        "through the table's schema read, which the call allows again, then its data query: " +
            SubmittedQueries(f.athena));
  CheckEq(f.t.Scalar("SELECT min(seen) FROM ath.sample.stamps"), "2026-05-01 10:00:00", "another aggregate answers");
  Check(f.athena.MetadataQueryCount() == 3 && f.athena.Submissions().size() == 6,
        "from the plan, with its data query alone: " + SubmittedQueries(f.athena));
}

FED_TEST(StreamLifecycleAStarBelowAPlainSelectKeepsTheSchemaQuery) {
  LifecycleFixture f;
  CheckEq(Joined(f.t.Rows("SELECT * FROM (SELECT * FROM ath.sample.items) UNION ALL SELECT * FROM ath.sample.items")),
          "1|one;1|one", "a set operation over stars");
  Check(f.athena.MetadataQueryCount() == 1 && f.athena.Submissions().size() == 2,
        "keeps the schema query, since its result names are not checked at arrival: " + SubmittedQueries(f.athena));
  CheckEq(Joined(f.t.Rows("WITH c AS (SELECT * FROM ath.sample.items) SELECT * FROM c")), "1|one", "a star over a CTE");
  Check(f.athena.MetadataQueryCount() == 2 && f.athena.Submissions().size() == 4,
        "likewise: " + SubmittedQueries(f.athena));
  CheckEq(Joined(f.t.Rows("WITH c AS (SELECT * FROM ath.sample.items) SELECT id, value FROM c")), "1|one",
          "named outputs over the same CTE");
  Check(f.athena.MetadataQueryCount() == 2 && f.athena.Submissions().size() == 5,
        "bind from the plan: " + SubmittedQueries(f.athena));
}

FED_TEST(StreamLifecycleABareNameUnderTheAttachDatabaseBindsFromThePlan) {
  FedTestDB t;
  MockAthena athena(t);
  MockTable items;
  items.name = "items";
  items.columns = {{"id", "bigint"}, {"value", "string"}};
  athena.AddTable("db", items, "SELECT 1::BIGINT AS id, 'one'::VARCHAR AS value");
  FastPolling(t);
  AttachAthena(t, "Database 'db'");
  t.Query("USE ath");
  CheckEq(t.Scalar("SELECT max(id) FROM items"), "1", "a bare table name under the attach database");
  Check(athena.MetadataQueryCount() == 0 && athena.Submissions().size() == 1 && Contains(athena.LastQuery(), "items"),
        "binds from the plan and submits its data query alone: " + SubmittedQueries(athena));
}

FED_TEST(StreamLifecycleUnmappedGlueTypeDiscoversSchemaThenReads) {
  for (const bool fallback : {false, true}) {
    LifecycleFixture f;
    MockTable shapes;
    shapes.name = "shapes";
    shapes.columns = {{"id", "bigint"}, {"g", "geometry"}};
    f.athena.AddTable("sample", shapes, "SELECT 1::BIGINT AS id, 'POINT (1 2)'::VARCHAR AS g");
    if (fallback) {
      NoPushdown(f.t);
    }
    const string stage = fallback ? "with fallback" : "with pushdown";
    CheckEq(Joined(f.t.Rows("SELECT * FROM ath.sample.shapes")), "1|POINT (1 2)",
            "the unmapped Glue column reads as text " + stage);
    Check(!f.athena.Submissions().empty() && IsMetadataQuery(f.athena.Submissions().front().query) &&
              DataSubmissions(f.athena) == 1,
          "an unmapped Glue type binds through a metadata query before its one data query " + stage);
    const auto before = f.athena.Submissions().size();
    CheckEq(Joined(f.t.Rows("SELECT * FROM ath.sample.shapes")), "1|POINT (1 2)", "the repeat read answers " + stage);
    Check(f.athena.Submissions().size() == before + 1 && DataSubmissions(f.athena) == 2,
          "the cached schema needs no second metadata query " + stage);
  }
}

FED_TEST(StreamLifecycleAmbiguousJoinStillFailsAtBind) {
  LifecycleFixture f;
  const auto error = f.t.QueryError(
      "PREPARE p AS SELECT id FROM ath.sample.items a JOIN ath.sample.items b ON "
      "a.id = b.id");
  Check(Contains(error, "Ambiguous"), "ambiguous joined columns require remote binding");
}

FED_TEST(StreamLifecycleEliminatedScans) {
  for (const string statement :
       {"SELECT * FROM ath.sample.items LIMIT 0", "SELECT * FROM ath.sample.items WHERE false"}) {
    LifecycleFixture fallback;
    NoPushdown(fallback.t);
    fallback.t.Query(statement);
    CheckNoData(fallback.athena, statement + " with fallback, where the engine prunes the scan");
    LifecycleFixture pushed;
    pushed.t.Query(statement);
    const auto submitted = pushed.athena.Submissions();
    Check(submitted.size() == 1 && !IsMetadataQuery(submitted.back().query) &&
              Contains(submitted.back().query, Contains(statement, "LIMIT 0") ? "LIMIT 0" : "WHERE false"),
          statement +
              " with pushdown: the pushed fragment binds locally and runs once for its "
              "empty result: " +
              Joined(std::vector<string>{submitted.front().query, submitted.back().query}));
  }
}

FED_TEST(StreamLifecycleQueryFunctionDescribeRunsTheStatementOnce) {
  LifecycleFixture f;
  const string statement = "SELECT id, value FROM sample.items";
  const auto payload =
      f.athena.StoreIpc("SELECT i::BIGINT AS id, repeat('x', 128) AS value FROM range(1, 131073) t(i)");
  f.athena.chunk_bytes = 16384;
  f.athena.rewrite_stream = [&](const string& sql, const string& bytes) { return sql == statement ? payload : bytes; };
  f.http->delivered = 0;
  f.t.Query("DESCRIBE SELECT * FROM athena_query('ath', '" + statement + "')");
  Check(f.athena.Submissions().size() == 1 && f.athena.LastQuery() == statement,
        "DESCRIBE of athena_query runs the statement once, as written, and binds from its own result: " +
            SubmittedQueries(f.athena));
  Check(f.http->active.load() == 0 && f.http->delivered.load() < payload.size(),
        "the stream held for the bind, parked past its bind-time buffer, is released undrained when the DESCRIBE ends");
}

FED_TEST(StreamLifecycleRescanWhileTheFirstStreamIsStillOpen) {
  LifecycleFixture f;
  const string statement = "SELECT id, value FROM sample.items";
  const auto payload =
      f.athena.StoreIpc("SELECT i::BIGINT AS id, repeat('x', 128) AS value FROM range(1, 262145) t(i)");
  f.athena.chunk_bytes = 16384;
  f.athena.rewrite_stream = [&](const string& sql, const string& bytes) { return sql == statement ? payload : bytes; };
  f.http->delivered = 0;
  CheckEq(f.t.Scalar("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT r.n + 1 FROM r JOIN (SELECT id FROM "
                     "athena_query('ath', '" +
                     statement + "') LIMIT 1) q ON true WHERE r.n < 3) SELECT count(*) FROM r"),
          "3", "each iteration reads the first row of one call and leaves the rest of its stream unread");
  const auto gets = f.athena.StreamGets();
  Check(f.athena.Submissions().size() == 1 && gets.size() == 3 && gets[0] == gets[1] && gets[1] == gets[2],
        "a further scan reads the call's execution again while the earlier read is still parked: " + Joined(gets));
  Check(f.http->active.load() == 0 && f.http->Reads() == 3 && f.http->LargestRead() < payload.size(),
        "and every parked read is released undrained when the statement ends: the largest read took " +
            std::to_string(f.http->LargestRead()) + " of " + std::to_string(payload.size()) + " bytes");
}

FED_TEST(StreamLifecycleQueryTextAndColumnNames) {
  for (const auto& query : std::vector<std::pair<string, string>>{
           {"SELECT id, value FROM sample.items; -- trailing terminator ;", "1|one"},
           {"WITH t AS (SELECT * FROM sample.items) SELECT id, value FROM t ORDER BY id LIMIT 1 OFFSET 0", "1|one"},
           {"SELECT 1::BIGINT AS repeated, 'two' AS repeated", "1|two"},
           {"SELECT id FROM sample.items UNION ALL SELECT 2::BIGINT AS id LIMIT 1", "1"},
           {"VALUES (1::BIGINT, 'one')", "1|one"}}) {
    LifecycleFixture f;
    const string local = "SELECT * FROM athena_query('ath', $$" + query.first + "$$)";
    f.t.Query("PREPARE p AS " + local);
    Check(f.athena.Submissions().size() == 1 && f.athena.LastQuery() == query.first,
          "preparation of " + query.first + " runs the statement once, as written");
    for (int i = 0; i < 2; i++) {
      CheckEq(Joined(f.t.Rows("EXECUTE p")), query.second, "the original query returns its rows");
      CheckEq(f.athena.LastQuery(), query.first, "execution preserves the original query text");
      Check(f.athena.Submissions().size() == static_cast<size_t>(i + 2),
            "one submission per execution after the one that bound the PREPARE");
    }
  }
}

FED_TEST(StreamLifecycleReadsBindByRunningTheStatementAsWritten) {
  for (const string statement : {"SELECT id, value FROM sample.items ORDER BY id DESC LIMIT 5 OFFSET 2",
                                 "SELECT DISTINCT value FROM sample.items LIMIT 10%",
                                 "SELECT id FROM sample.items UNION ALL SELECT 2::BIGINT AS id LIMIT 1",
                                 "SELECT * FROM sample.items USING SAMPLE 10% ORDER BY id OFFSET 1",
                                 "SELECT id FROM sample.items; -- trailing ;", "SELECT id FROM sample.items LIMIT 0.0",
                                 "SELECT count(*) FROM sample.items WHERE value LIKE 'o%' /* kept */"}) {
    LifecycleFixture f;
    f.t.Query("PREPARE p AS SELECT * FROM athena_query('ath', $$" + statement + "$$)");
    const auto submitted = f.athena.Submissions();
    Check(submitted.size() == 1 && submitted.front().query == statement,
          statement +
              ": PREPARE of an athena_query read runs the statement once, as written, and binds from its own "
              "result: " +
              SubmittedQueries(f.athena));
  }
  LifecycleFixture f;
  f.t.Query("PREPARE p AS SELECT id, value FROM ath.sample.items ORDER BY id DESC LIMIT 5 OFFSET 2");
  const auto submitted = f.athena.Submissions();
  Check(submitted.empty(), "PREPARE of known catalog columns submits no query");
}

FED_TEST(StreamLifecycleStatementsWithoutAMetadataQueryBindByRunning) {
  LifecycleFixture f;
  const string describe = "DESCRIBE sample.items";
  Check(!f.t.Rows("SELECT * FROM athena_query('ath', '" + describe + "')").empty(), "DESCRIBE answers its rows");
  Check(f.athena.Submissions().size() == 1 && f.athena.LastQuery() == describe,
        "a statement DuckDB renders without its row bound is submitted as written and its bind's execution is "
        "the scan's: " +
            f.athena.LastQuery());
  Check(!f.t.Rows("SELECT * FROM athena_query('ath', '" + describe + "')").empty(), "and answers again");
  Check(f.athena.Submissions().size() == 2 && f.athena.LastQuery() == describe,
        "the repeat binds from the cached schema and submits the statement once more, unchanged");
  const string unparsed = "SHOW TABLES IN sample";
  f.t.QueryError("SELECT * FROM athena_query('ath', '" + unparsed + "')");
  Check(f.athena.Submissions().size() == 3 && f.athena.LastQuery() == unparsed,
        "text the local parser rejects goes out as written, with no metadata query: " + f.athena.LastQuery());
  for (const string labelled :
       {"SELECT id AS limit FROM sample.items LIMIT 1", "SELECT s.offset FROM (SELECT 1 AS offset) s LIMIT 1",
        "SELECT id AS fetch, value FROM sample.items ORDER BY id OFFSET 0"}) {
    const auto before = f.athena.Submissions().size();
    auto result = f.t.con.Query("SELECT * FROM athena_query('ath', '" + labelled + "')");
    Check(!result->HasError() && f.athena.Submissions().size() == before + 1 && f.athena.LastQuery() == labelled,
          "a reserved word used as a column label or attribute goes out as written and binds from its own result: " +
              labelled + " " + (result->HasError() ? result->GetError() : string()));
  }
  for (const string nested : {"WITH t AS (SHOW TABLES) SELECT * FROM t", "(SHOW TABLES) UNION ALL (SHOW TABLES)"}) {
    const auto before = f.athena.Submissions().size();
    const auto data_before = DataSubmissions(f.athena);
    auto result = f.t.con.Query("SELECT * FROM athena_query('ath', '" + nested + "')");
    Check(!result->HasError() && f.athena.LastQuery() == nested && DataSubmissions(f.athena) == data_before + 1 &&
              f.athena.Submissions().size() <= before + 2,
          "a SHOW nested in a CTE or set operation runs as written exactly once, with at most one metadata query "
          "before it: " +
              nested + " -> " + f.athena.LastQuery() + " " + (result->HasError() ? result->GetError() : string()));
  }
}

FED_TEST(StreamLifecycleSecondConnectionBindsLocally) {
  LifecycleFixture f;
  WarmTableSchema(f);
  const auto warmed = f.athena.Submissions().size();
  duckdb::Connection second(f.t.db);
  Check(!second.Query("EXPLAIN SELECT * FROM ath.sample.items")->HasError(), "the second connection binds");
  Check(f.athena.Submissions().size() == warmed && DataSubmissions(f.athena) == 0,
        "the second connection also binds known columns without a metadata query");
  auto rows = second.Query("SELECT * FROM ath.sample.items");
  Check(!rows->HasError() && rows->RowCount() == 1, "the second connection reads the row");
  Check(f.athena.Submissions().size() == warmed + 1 && DataSubmissions(f.athena) == 1,
        "its read submits the data query once");
}

FED_TEST(StreamLifecyclePrepareFailureCanRetry) {
  LifecycleFixture f;
  f.athena.stream_status = 500;
  f.athena.stream_error_body = "synthetic stream failure";
  const string prepare = "PREPARE p AS SELECT * FROM athena_query('ath', 'SELECT * FROM sample.items')";
  Check(!f.t.QueryError(prepare).empty(), "the stream failure reaches prepare");
  Check(f.athena.Submissions().size() == 1, "the failed preparation submitted the statement once");
  Check(f.http->active.load() == 0, "the failed schema reader is released");
  f.athena.stream_status = 200;
  f.t.Query(prepare);
  Check(f.athena.Submissions().size() == 2, "the retried preparation submits the statement again");
  CheckEq(Joined(f.t.Rows("EXECUTE p")), "1|one", "execution succeeds after the retry");
  Check(f.athena.Submissions().size() == 3, "submitting once more for its rows");
}

FED_TEST(StreamLifecycleColdNestedDriftIsRejected) {
  LifecycleFixture f;
  MockTable records;
  records.name = "records";
  records.columns = {{"payload", "struct<n:int>"}};
  f.athena.AddTable("sample", records, "SELECT {'n': 1::INTEGER} AS payload");
  const auto drifted = f.athena.StoreIpc("SELECT {'n': 'wrong type'::VARCHAR} AS payload");
  f.athena.rewrite_stream = [&](const string& sql, const string& bytes) {
    return IsMetadataQuery(sql) ? bytes : drifted;
  };
  const auto error = f.t.QueryError("SELECT * FROM ath.sample.records");
  Check(Contains(error, "schema") || Contains(error, "type"), "nested drift after cold metadata is refused: " + error);
  Check(f.http->active.load() == 0, "drift releases the reader");
}

FED_TEST(StreamLifecycleMetadataCache) {
  LifecycleFixture f;
  WarmTableSchema(f);
  CheckNoData(f.athena, "initial schema discovery");
  const auto before = f.athena.Submissions().size();
  f.t.Query("EXPLAIN SELECT * FROM ath.sample.items");
  f.t.Query("PREPARE p AS SELECT * FROM ath.sample.items");
  f.t.Described("ath.sample.items");
  Check(f.athena.Submissions().size() == before, "cached metadata needs no further submissions");
}

FED_TEST(StreamLifecyclePrepareAndRepeatedExecutionSeeFreshData) {
  LifecycleFixture f;
  NoPushdown(f.t);
  f.t.Query("PREPARE p AS SELECT count(*) FROM ath.sample.items");
  CheckNoData(f.athena, "PREPARE");
  f.athena.Gen("INSERT INTO sample.items VALUES (2, 'two')");
  auto before = DataSubmissions(f.athena);
  CheckEq(f.t.Scalar("EXECUTE p"), "2", "first execution sees rows added after preparation");
  Check(DataSubmissions(f.athena) == before + 1, "first execution submits the data query once");
  f.athena.Gen("INSERT INTO sample.items VALUES (3, 'three')");
  before = DataSubmissions(f.athena);
  CheckEq(f.t.Scalar("EXECUTE p"), "3", "second execution reads fresh rows");
  Check(DataSubmissions(f.athena) == before + 1, "second execution submits the data query once");
}

FED_TEST(StreamLifecycleParameterizedExecution) {
  LifecycleFixture f;
  auto prepared = f.t.con.Prepare("SELECT count(*) FROM ath.sample.items WHERE id > $1");
  Check(!prepared->HasError(), "parameterized preparation succeeds");
  if (prepared->HasError()) {
    return;
  }
  CheckNoData(f.athena, "parameterized PREPARE");
  f.athena.Gen("INSERT INTO sample.items VALUES (2, 'two')");
  auto before = DataSubmissions(f.athena);
  auto first = prepared->Execute(duckdb::Value::BIGINT(0));
  Check(!first->HasError(), "first parameterized execution succeeds");
  if (!first->HasError()) {
    auto chunk = first->Fetch();
    Check(chunk && chunk->GetValue(0, 0).ToString() == "2", "first parameter value is used");
  }
  Check(DataSubmissions(f.athena) == before + 1, "first parameterized execution submits once");
  before = DataSubmissions(f.athena);
  auto second = prepared->Execute(duckdb::Value::BIGINT(1));
  Check(!second->HasError(), "second parameterized execution succeeds");
  if (!second->HasError()) {
    auto chunk = second->Fetch();
    Check(chunk && chunk->GetValue(0, 0).ToString() == "1", "second parameter value is used");
  }
  Check(DataSubmissions(f.athena) == before + 1, "second parameterized execution submits once");
}

FED_TEST(StreamLifecycleLocalJoinExecutesOnce) {
  LifecycleFixture f;
  f.t.Query("CREATE TABLE selected_ids AS SELECT 1::BIGINT AS id");
  CheckEq(f.t.Scalar("SELECT value FROM ath.sample.items JOIN selected_ids USING (id)"), "one",
          "local join returns the matching remote row");
  Check(DataSubmissions(f.athena) == 1, "one remote input requires one data execution");
}

FED_TEST(StreamLifecycleDataFailureIsDeferred) {
  LifecycleFixture f;
  NoPushdown(f.t);
  f.athena.on_rpc = [&](const string& operation, const RecordedRequest& request) {
    if (operation == "StartQueryExecution") {
      if (IsMetadataQuery(MockAthena::Field(request.body, "QueryString"))) {
        f.athena.override_op.erase(operation);
      } else {
        f.athena.override_op[operation] =
            FakeResponse::Error(400, "InvalidRequestException", "synthetic data execution failure");
      }
    }
  };
  auto prepared = f.t.con.Prepare("SELECT * FROM ath.sample.items");
  Check(!prepared->HasError(), "data execution failure does not prevent metadata-only preparation");
  if (prepared->HasError()) {
    return;
  }
  auto result = prepared->Execute();
  Check(result->HasError() && Contains(result->GetError(), "synthetic data execution failure"),
        "the data execution failure reaches EXECUTE");
}

FED_TEST(StreamLifecycleTypeDriftIsRejectedAndRecoveryWorks) {
  LifecycleFixture f;
  WarmTableSchema(f);
  const auto drifted = f.athena.StoreIpc("SELECT 'wrong type'::VARCHAR AS id, 'one'::VARCHAR AS value");
  f.athena.rewrite_stream = [&](const string& sql, const string& bytes) {
    return IsMetadataQuery(sql) ? bytes : drifted;
  };
  const auto error = f.t.QueryError("SELECT * FROM ath.sample.items");
  Check(
      Contains(error, "'id' VARCHAR") && Contains(error, "'id' BIGINT") && Contains(error, "CALL athena_clear_cache()"),
      "type drift reports the arriving type, planned type, and catalog recovery action: " + error);
  f.athena.rewrite_stream = nullptr;
  CheckEq(Joined(f.t.Rows("SELECT * FROM ath.sample.items")), "1|one", "query recovers with the correct schema");
}

FED_TEST(StreamLifecycleNestedTypeDriftIsRejected) {
  LifecycleFixture f;
  MockTable records;
  records.name = "records";
  records.columns = {{"payload", "struct<n:int>"}};
  f.athena.AddTable("sample", records, "SELECT {'n': 1::INTEGER} AS payload");
  NoPushdown(f.t);
  f.t.Described("ath.sample.records");
  const auto drifted = f.athena.StoreIpc("SELECT {'n': 'wrong type'::VARCHAR} AS payload");
  f.athena.rewrite_stream = [&](const string& sql, const string& bytes) {
    return IsMetadataQuery(sql) ? bytes : drifted;
  };
  const auto error = f.t.QueryError("SELECT * FROM ath.sample.records");
  Check(Contains(error, "schema") || Contains(error, "type"), "nested type drift is rejected: " + error);
}

FED_TEST(StreamLifecyclePollingCancellationStopsExecution) {
  LifecycleFixture f;
  WarmTableSchema(f);
  const auto gets_before = f.athena.StreamGets().size();
  f.athena.never_finish = true;
  f.athena.on_rpc = [&](const string& operation, const RecordedRequest&) {
    if (operation == "GetQueryExecution") {
      f.t.con.Interrupt();
    }
  };
  const auto error = f.t.QueryError("SELECT * FROM ath.sample.items");
  Check(Contains(error, "nterrupt"), "polling cancellation is reported: " + error);
  const auto stopped = f.athena.Stopped();
  Check(stopped.size() == 1 && stopped.front() == f.athena.Submissions().back().id,
        "polling cancellation stops exactly the active execution");
  Check(f.athena.StreamGets().size() == gets_before, "cancelled polling does not fetch results");
  Check(f.http->active.load() == 0, "polling cancellation leaves no active result reads");
  f.athena.never_finish = false;
  f.athena.on_rpc = nullptr;
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sample.items"), "1", "connection works after cancellation");
}

FED_TEST(StreamLifecycleReadCancellationReleasesReader) {
  LifecycleFixture f;
  WarmTableSchema(f);
  const auto payload = f.athena.StoreIpc("SELECT i::BIGINT AS id, repeat('x', 128) AS value FROM range(1, 8193) t(i)");
  f.athena.rewrite_stream = [&](const string& sql, const string& bytes) {
    return IsMetadataQuery(sql) ? bytes : payload;
  };
  f.athena.chunk_bytes = 4096;
  f.http->delivered = 0;
  std::atomic<bool> interrupted{false};
  f.http->after_chunk = [&](size_t bytes) {
    if (bytes >= 8192 && !interrupted.exchange(true)) {
      f.t.con.Interrupt();
    }
  };
  const auto error = f.t.QueryError("SELECT * FROM ath.sample.items");
  Check(interrupted.load() && Contains(error, "nterrupt"), "mid-read cancellation is reported: " + error);
  Check(f.http->active.load() == 0, "mid-read cancellation joins the result reader");
  Check(f.athena.Stopped().empty(), "reading an already completed execution needs no remote cancellation");
  f.http->after_chunk = nullptr;
  CheckEq(f.t.Scalar("SELECT 1"), "1", "connection remains usable");
}

#ifdef FEDTEST_STREAM_QUERY_RESULT
FED_TEST(StreamLifecycleEarlyCloseReleasesReader) {
  LifecycleFixture f;
  f.t.Query("SET threads = 1");
  f.t.Query("SET streaming_buffer_size = '64KiB'");
  f.t.Query("SET athena_stream_buffer_bytes = 65536");
  WarmTableSchema(f);
  const auto payload =
      f.athena.StoreIpc("SELECT i::BIGINT AS id, repeat('x', 128) AS value FROM range(1, 131073) t(i)");
  f.athena.chunk_bytes = 16384;
  f.athena.rewrite_stream = [&](const string& sql, const string& bytes) {
    return IsMetadataQuery(sql) ? bytes : payload;
  };
  f.http->delivered = 0;
  auto result = f.t.con.SendQuery("SELECT * FROM ath.sample.items");
  Check(!result->HasError(), "streaming query opens");
  if (result->HasError()) {
    return;
  }
  auto first = result->Fetch();
  Check(first && first->size() > 0, "first batch arrives");
  Check(f.http->active.load() == 1, "result reader remains active before early close");
  Check(result->GetResultType() == duckdb::QueryResultType::STREAM_RESULT, "query exposes a streaming result");
  result->Cast<duckdb::StreamQueryResult>().Close();
  result.reset();
  Check(f.http->active.load() == 0, "closing a partial result joins the result reader");
  Check(f.http->delivered.load() < payload.size(), "early close does not drain the full result");
  Check(f.athena.Stopped().empty(), "early close does not cancel completed remote compute");
  CheckEq(f.t.Scalar("SELECT 1"), "1", "connection works after closing the partial result");
}
#endif
