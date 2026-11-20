// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <filesystem>
#include <fstream>
#include <iterator>
#include <random>

#include "arrow_helpers.hpp"
#include "duckdb/common/arrow/arrow_type_extension.hpp"
#include "duckdb/logging/log_manager.hpp"
#include "duckdb/logging/log_storage.hpp"
#include "duckdb/main/config.hpp"
#include "nanoarrow/nanoarrow.h"
#include "transport/arrow_ipc/fragment_stream.hpp"
#include "transport/arrow_ipc/ipc_pipeline.hpp"

using fedtest::ArrowIpcFromQuery;
using fedtest::BareStreamResult;
using fedtest::Check;
using fedtest::CheckEq;
using fedtest::CheckNoThrow;
using fedtest::CheckThrows;
using fedtest::Contains;
using fedtest::FedTestDB;
using fedtest::PublishSchemaFor;
using fedtest::SchemaOfQuery;

using namespace duckdb;

namespace {

void OneColumnSchema(ArrowSchema& out, const char* format) {
  ArrowSchemaInit(&out);
  ArrowSchemaSetTypeStruct(&out, 1);
  ArrowSchemaSetFormat(out.children[0], format);
  ArrowSchemaSetName(out.children[0], "c");
}

}

FED_TEST(ResultsCachePublishGetForgetClear) {
  FederationArrowResults held;
  ArrowSchema schema;
  OneColumnSchema(schema, "i");
  ArrowSchema out;
  Check(!held.TryGetSchema("ep\n\nsql", out), "nothing cached yet");
  held.PublishSchema("ep\n\nsql", schema, nullptr);
  Check(held.TryGetSchema("ep\n\nsql", out), "a published schema is found");
  CheckEq(out.children[0]->format, "i", "and comes back as a deep copy");
  out.release(&out);
  held.ForgetSchema("ep\n\nsql");
  Check(!held.TryGetSchema("ep\n\nsql", out), "forgotten");

  held.PublishSchema("ep1\n\na", schema, nullptr);
  held.PublishSchema("ep1\n\nb", schema, nullptr);
  held.PublishSchema("ep10\n\na", schema, nullptr);
  held.PublishSchema("ep2\n\nb", schema, nullptr);
  held.ClearSchemaCacheForEndpoint("ep1");
  Check(!held.TryGetSchema("ep1\n\na", out) && !held.TryGetSchema("ep1\n\nb", out), "the endpoint's entries go");
  Check(held.TryGetSchema("ep10\n\na", out), "an endpoint sharing a prefix keeps its entry");
  out.release(&out);
  Check(held.TryGetSchema("ep2\n\nb", out), "another endpoint keeps its entry");
  out.release(&out);
  held.ClearSchemaCache();
  Check(!held.TryGetSchema("ep2\n\nb", out) && !held.TryGetSchema("ep10\n\na", out), "everything cleared");
  schema.release(&schema);
}

FED_TEST(ResultsCacheRefreshReplacesTheSchemaInPlace) {
  FederationArrowResults held;
  ArrowSchema registry;
  OneColumnSchema(registry, "u");
  ArrowSchema arrival;
  OneColumnSchema(arrival, "l");
  ArrowSchema out;
  bool registry_spelled = false;
  held.PublishSchema("k", registry, nullptr, true);
  held.CheckArrivedNames("k", "q", {"c"});
  Check(held.TryGetSchema("k", out, &registry_spelled) && registry_spelled, "a metadata-built entry says so");
  out.release(&out);
  held.RefreshSchema("missing", arrival);
  Check(!held.TryGetSchema("missing", out), "a refresh without an entry inserts nothing");
  held.RefreshSchema("k", arrival);
  Check(held.TryGetSchema("k", out, &registry_spelled) && !registry_spelled, "the refreshed entry is the wire's");
  CheckEq(out.children[0]->format, "l", "and carries the arrival's schema");
  out.release(&out);
  CheckThrows([&] { held.CheckArrivedNames("k", "q", {"d"}); }, "columns Athena returns changed",
              "the entry keeps its arrival names across the refresh");
  held.SetSchemaCacheEntries(2);
  held.ClearSchemaCache();
  held.PublishSchema("a", registry, nullptr);
  held.PublishSchema("b", registry, nullptr);
  held.RefreshSchema("a", arrival);
  held.PublishSchema("c", registry, nullptr);
  Check(held.TryGetSchema("a", out) && !held.TryGetSchema("b", out),
        "a refresh counts as a use, so the eviction takes the older entry");
  out.release(&out);
  registry.release(&registry);
  arrival.release(&arrival);
}

FED_TEST(ResultsArrivedNamesBaselineAndRefusal) {
  FederationArrowResults held;
  CheckNoThrow([&] { held.CheckArrivedNames("none", "sql", {"a"}); }, "no entry, nothing to compare");
  ArrowSchema schema;
  OneColumnSchema(schema, "i");
  held.PublishSchema("k", schema, nullptr);
  schema.release(&schema);
  CheckNoThrow([&] { held.CheckArrivedNames("k", "q", {"a", "b"}); }, "the first arrival is the baseline");
  CheckNoThrow([&] { held.CheckArrivedNames("k", "q", {"a", "b"}); }, "the same names pass");
  CheckNoThrow([&] { held.CheckArrivedNames("k", "q2", {"x"}); }, "another request re-baselines");
  CheckThrows(
      [&] {
        held.CheckArrivedNames("k", "q2", {"x", "y"});
      },
      "now returns 2 columns where the last read of the same request returned 1", "a count change refuses");
  CheckNoThrow([&] { held.CheckArrivedNames("k", "q2", {"zz"}); }, "the refusal dropped the entry");
  ArrowSchema again;
  OneColumnSchema(again, "i");
  held.PublishSchema("k", again, nullptr);
  again.release(&again);
  CheckNoThrow([&] { held.CheckArrivedNames("k", "q3", {"a", "b"}); }, "a fresh entry takes a new baseline");
  CheckThrows(
      [&] {
        held.CheckArrivedNames("k", "q3", {"a", "c"});
      },
      "Column 1 now arrives as 'c' where the last read of the same request returned 'b'", "a renamed column refuses");
}

FED_TEST(ResultsBoundZeroAndOne) {
  FederationArrowResults held;
  held.SetSchemaCacheEntries(0);
  ArrowSchema schema;
  OneColumnSchema(schema, "i");
  held.PublishSchema("a", schema, nullptr);
  held.PublishSchema("b", schema, nullptr);
  ArrowSchema out;
  Check(held.TryGetSchema("a", out), "a bound of 0 keeps entries for the running statement");
  out.release(&out);
  held.QueryEnd();
  Check(!held.TryGetSchema("a", out), "and drops them at QueryEnd");

  held.SetSchemaCacheEntries(1);
  held.PublishSchema("a", schema, nullptr);
  held.PublishSchema("b", schema, nullptr);
  Check(!held.TryGetSchema("a", out), "a bound of 1 evicts the older entry");
  Check(held.TryGetSchema("b", out), "and keeps the newest");
  out.release(&out);
  schema.release(&schema);
}

FED_TEST(StreamCachedNestedSchemaRetypeRefused) {
  FedTestDB t;
  BareStreamResult result(t.Context(), "athena://test", "SELECT * FROM n", 1 << 20);
  PublishSchemaFor(t, result, "SELECT 1 AS id, [1, 2] AS l");
  ArrowSchema same;
  result.CopyArrivedSchema(same);
  CheckNoThrow([&] { result.VerifyCachedSchemaAgainstArrival(same, {}); }, "the cached schema matches its own arrival");
  same.release(&same);
  auto got = SchemaOfQuery(t, "SELECT 1 AS id, ['1', '2'] AS l");
  CheckThrows([&] { result.VerifyCachedSchemaAgainstArrival(got, {}); },
              "column 1 'l' a nested field at depth 1 arrived encoded as 'u' but 'i' was expected",
              "the cached-schema gate compares the whole field tree");
  got.release(&got);
}

FED_TEST(StreamCachedSchemaChildReorderRefused) {
  FedTestDB t;
  BareStreamResult result(t.Context(), "athena://test", "SELECT * FROM r", 1 << 20);
  PublishSchemaFor(t, result, "SELECT 1 AS id, {'a': 10, 'b': 20} AS s");
  auto got = SchemaOfQuery(t, "SELECT 1 AS id, {'b': 20, 'a': 10} AS s");
  CheckThrows([&] { result.VerifyCachedSchemaAgainstArrival(got, {}); },
              "column 1 's' a nested field at depth 1 arrived as child field 'b' where 'a' was expected",
              "same-typed struct children in a new order are refused on the cached path");
  ArrowSchema dropped;
  Check(!t.Context()
             .registered_state->GetOrCreate<FederationArrowResults>(FederationArrowResults::StateKey())
             ->TryGetSchema(result.CacheKey(), dropped),
        "the stale entry was dropped, so the next statement binds afresh");
  got.release(&got);
}

FED_TEST(StreamDecodeSettingsAreClamped) {
  FedTestDB t;
  BareStreamResult result(t.Context(), "http://127.0.0.1:1", "SELECT 1", 1 << 20);
  CheckEq(to_string(result.DecodeThreads()), to_string(FederationIpcPipeline::DEFAULT_DECODE_THREADS),
          "default decode threads");
  t.Query("SET athena_decode_threads = 0");
  CheckEq(to_string(result.DecodeThreads()), to_string(FederationIpcPipeline::DEFAULT_DECODE_THREADS),
          "0 means the default");
  t.Query("SET athena_decode_threads = 1000");
  CheckEq(to_string(result.DecodeThreads()), "64", "clamped to 64");
  t.Query("SET athena_decode_threads = 3");
  CheckEq(to_string(result.DecodeThreads()), "3", "an ordinary value is kept");

  CheckEq(to_string(result.DecodeBudgetBytes()), to_string(FederationIpcPipeline::DEFAULT_BUDGET_BYTES),
          "default budget");
  t.Query("SET athena_stream_buffer_bytes = 2097152");
  CheckEq(to_string(result.DecodeBudgetBytes()), "2097152", "a SET budget is read");
  t.Query("SET athena_stream_buffer_bytes = 10");
  CheckEq(to_string(result.DecodeBudgetBytes()), "65536", "a budget below one message is raised to 64 KiB");
}

FED_TEST(TextExtensionCastOfNoRows) {
  FedTestDB t;
  ArrowExtensionMetadata info(ArrowExtensionMetadata::ARROW_EXTENSION_NON_CANONICAL, FedNames().arrow_vendor,
                              FedNames().arrow_text_type, "u");
  auto extension = DBConfig::GetConfig(t.Instance()).GetArrowExtension(info);
  auto data = extension.GetTypeExtension();
  Check(data && data->arrow_to_duckdb, "registered with a cast callback");
  if (data && data->arrow_to_duckdb) {
    duckdb::Vector source(LogicalType::VARCHAR);
    duckdb::Vector result(LogicalType::UUID);
    CheckNoThrow([&] { data->arrow_to_duckdb(t.Context(), source, result, 0); }, "zero rows casts nothing");
  }
}

FED_TEST(StreamReleasedHandleIsRefused) {
  FedTestDB t;
  uintptr_t stale;
  {
    BareStreamResult gone(t.Context(), "http://127.0.0.1:1", "SELECT 1", 1 << 20);
    stale = static_cast<uintptr_t>(gone.Handle());
  }
  ArrowStreamParameters parameters;
  parameters.filters = nullptr;
  CheckThrows([&] { FederationStreamResult::Produce(stale, parameters); },
              "was released when the query that planned it ended", "a streamed handle whose result is gone is refused");
}

namespace {

void ParkTracedStream(FedTestDB& t, Connection& extra) {
  const auto bytes = ArrowIpcFromQuery(t.con, "SELECT range::INTEGER AS id FROM range(5)");
  t.http->SetHandler([bytes](const fedtest::RecordedRequest&) {
    fedtest::FakeResponse response;
    response.body = bytes;
    response.headers.emplace_back("Content-Length", std::to_string(bytes.size()));
    return response;
  });
  FederationSignedGetRequest request;
  request.url = "https://fedtest.invalid/stream";
  request.label = "the parked result stream";
  auto& context = *extra.context;
  request.params = fedtest::UnpinnedParams(context, request.url);
  auto stream = make_uniq<FederationFragmentStream>(context, std::move(request), 1 << 20, 2, 1 << 20, false);
  stream->Schema();
  context.registered_state->GetOrCreate<FederationArrowResults>(FederationArrowResults::StateKey())
      ->Retain(std::move(stream));
}

class RefusingLogStorage : public LogStorage {
 public:
  const string GetStorageName() override { return "fedtest_refusing"; }

  void WriteLogEntry(timestamp_t, LogLevel, const string&, const string& message,
                     const RegisteredLoggingContext&) override {
    if (!armed) {
      return;
    }
    if (message.find("[fedipc] closing") != string::npos) {
      refused_writes++;
      throw IOException("fedtest: the log storage refuses the write");
    }
    if (message.find("[fedstream] closing") != string::npos) {
      refuse_next_flush = true;
    }
  }

  void WriteLogEntries(DataChunk&, const RegisteredLoggingContext&) override {}

  void FlushAll() override {
    if (refuse_next_flush.exchange(false)) {
      writes_refused_before_flush = refused_writes.load();
      refused_flushes++;
      throw IOException("fedtest: the log storage refuses the flush");
    }
  }

  void Flush(LoggingTargetTable) override { FlushAll(); }

  bool IsEnabled(LoggingTargetTable) override { return true; }

  std::atomic<bool> armed{false};
  std::atomic<bool> refuse_next_flush{false};
  std::atomic<idx_t> refused_writes{0};
  std::atomic<idx_t> refused_flushes{0};
  std::atomic<idx_t> writes_refused_before_flush{0};
};

}

FED_TEST(StreamParkedAtConnectionCloseTracesItsClose) {
  FedTestDB t;
  TransportLogging(t);
  {
    Connection extra(t.db);
    ParkTracedStream(t, extra);
    Check(TransportLogLines(t, "[fedstream] closing: ").empty(),
          "the half-consumed stream is still parked while the connection lives");
  }
  t.Query("SET enable_logging = false");
  Check(TransportLogLines(t, "[fedstream] closing: ").size() == 1,
        "a stream parked past its statement traces its close when the connection goes");
  Check(TransportLogLines(t, "[fedipc] closing: ").size() == 1, "the pipeline it fed traces its close too");
}

FED_TEST(StreamParkedAtConnectionCloseFlushesFileLogStorage) {
  FedTestDB t;
  const auto dir =
      (std::filesystem::temp_directory_path() / ("fed_unit_log_" + std::to_string(std::random_device{}()))).string();
  t.Query("CALL enable_logging('athena.transport', level := 'debug', storage := 'file', storage_path := '" + dir +
          "')");
  {
    Connection extra(t.db);
    ParkTracedStream(t, extra);
  }
  std::ifstream entries(dir + "/duckdb_log_entries.csv");
  const string on_disk((std::istreambuf_iterator<char>(entries)), std::istreambuf_iterator<char>());
  t.Query("SET logging_storage = 'memory'");
  std::error_code ignored;
  std::filesystem::remove_all(dir, ignored);
  Check(on_disk.find("[fedstream] closing: ") != string::npos,
        "the closing entry reaches the log file before any further statement: " + on_disk);
  Check(on_disk.find("[fedipc] closing: ") != string::npos, "so does the pipeline's");
}

FED_TEST(StreamParkedAtConnectionCloseSurvivesARefusingLogStorage) {
  FedTestDB t;
  auto refusing = make_shared_ptr<RefusingLogStorage>();
  shared_ptr<LogStorage> registered = refusing;
  Check(t.Instance().GetLogManager().RegisterLogStorage("fedtest_refusing", registered), "the storage registers");
  TransportLogging(t);
  t.Query("SET logging_storage = 'fedtest_refusing'");
  {
    Connection extra(t.db);
    ParkTracedStream(t, extra);
    refusing->armed = true;
  }
  refusing->armed = false;
  CheckEq(to_string(refusing->refused_writes.load()), "1",
          "the pipeline's closing entry was refused at the write and the connection still closed");
  CheckEq(to_string(refusing->refused_flushes.load()), "1",
          "the stream's closing entry was refused at the flush and the connection still closed");
  CheckEq(to_string(refusing->writes_refused_before_flush.load()), "1",
          "the pipeline closed, and was refused, before its stream");
  t.Query("SET logging_storage = 'memory'");
  CheckEq(t.Scalar("SELECT 1"), "1", "the database answers after both refusals");
}

namespace {

class DeclaredBareStreamResult : public BareStreamResult {
 public:
  using BareStreamResult::BareStreamResult;

 protected:
  bool SupportsDeclaredSchema() const override { return true; }
};

}

FED_TEST(StreamTableReadRendersEachOpenFromItsOwnProjection) {
  FedTestDB t;
  DeclaredBareStreamResult result(t.Context(), "athena://test", "SELECT * FROM t", 1 << 20);
  const vector<string> names{"a", "b", "c"};
  Check(result.TrySetDeclaredSchema(names, {LogicalType::INTEGER, LogicalType::VARCHAR, LogicalType::INTEGER}),
        "the fixture declares three columns");
  FederationTableRead read;
  read.from = "t";
  result.SetTableRead(std::move(read));
  ArrowProjectedColumns whole;
  for (idx_t i = 0; i < names.size(); i++) {
    whole.columns.push_back(names[i]);
    whole.filter_to_col[i] = i;
  }
  const auto identity = result.RenderRead(whole, {"(a > 1)", "(b = 'x')"});
  CheckEq(identity.head, "SELECT * FROM t", "every column in table order is the whole read");
  CheckEq(identity.sql, "SELECT * FROM t WHERE (a > 1) AND (b = 'x')", "with the conjuncts in plan order");
  Check(identity.wire.empty(), "and compares the whole arrival");
  ArrowProjectedColumns two;
  two.columns = {"c", "a"};
  two.filter_to_col[0] = 2;
  two.filter_to_col[1] = 0;
  const auto narrowed = result.RenderRead(two, {});
  CheckEq(narrowed.sql, "SELECT c, a FROM t", "a reordered subset names its columns and carries no WHERE");
  Check(narrowed.wire.size() == 2 && narrowed.wire[0] == 2 && narrowed.wire[1] == 0,
        "and the arrival check follows the plan's column indexes");
  ArrowProjectedColumns after_rowid;
  after_rowid.columns = {"b"};
  after_rowid.filter_to_col[1] = 1;
  CheckEq(result.RenderRead(after_rowid, {"(b IS NULL)"}).sql, "SELECT b FROM t WHERE (b IS NULL)",
          "a projection whose first slot was a virtual column still renders the real one");
  CheckEq(result.RenderRead(whole, {}).sql, "SELECT * FROM t", "nothing carries over from one rendering to the next");
  CheckThrows([&] { result.RenderRead(ArrowProjectedColumns(), {}); }, "asks it for no column",
              "a projection with no column is refused");
}

namespace {

unique_ptr<FederationFragmentStream> OpenedAtBind(FedTestDB& t) {
  const auto bytes = ArrowIpcFromQuery(t.con, "SELECT range::INTEGER AS id FROM range(3)");
  t.http->SetHandler([bytes](const fedtest::RecordedRequest&) {
    fedtest::FakeResponse response;
    response.body = bytes;
    response.headers.emplace_back("Content-Length", std::to_string(bytes.size()));
    return response;
  });
  FederationSignedGetRequest request;
  request.url = "https://fedtest.invalid/bound";
  request.label = "the stream opened at bind";
  request.params = fedtest::UnpinnedParams(*t.con.context, request.url);
  return make_uniq<FederationFragmentStream>(*t.con.context, std::move(request), 1 << 20, 2, 1 << 20, true);
}

}

FED_TEST(ResultsCacheClearLeavesAnUnreadStreamToItsScanAndFreesTheSlotAtQueryEnd) {
  FedTestDB t;
  FederationArrowResults held;
  held.SetSchemaCacheEntries(2);
  ArrowSchema schema;
  OneColumnSchema(schema, "i");
  ArrowSchema out;
  held.PublishSchema("other\n\nkept", schema, nullptr);
  held.PublishSchema("ep\n\nbound", schema, OpenedAtBind(t));
  held.ClearSchemaCacheForEndpoint("ep");
  Check(!held.TryGetSchema("ep\n\nbound", out), "a cleared entry answers no schema even while its stream is unread");
  auto stream = held.TakeStream("ep\n\nbound");
  Check(stream != nullptr, "but the scan still takes the stream opened at bind");
  held.Retain(std::move(stream));
  held.QueryEnd();
  held.PublishSchema("ep\n\nnext", schema, nullptr);
  Check(held.TryGetSchema("other\n\nkept", out),
        "the cleared entry gave up its slot when the statement ended, so under a cap of two the other endpoint's "
        "entry keeps its place");
  out.release(&out);
  schema.release(&schema);
}
