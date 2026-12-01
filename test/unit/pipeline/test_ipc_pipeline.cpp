// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <thread>

#include "arrow_output.hpp"
#include "diagnostics/failure.hpp"
#include "duckdb/common/error_data.hpp"
#include "fixture.hpp"
#include "ipc_builder.hpp"
#include "nanoarrow/nanoarrow.hpp"
#include "served_get.hpp"
#include "transport/arrow_ipc/ipc_pipeline.hpp"
#include "unit.hpp"

using namespace duckdb;
using duckdb::idx_t;
using duckdb::vector;
using std::string;
using namespace fedtest;
using namespace pipetest;

namespace {

const char* RANGE_SQL = "SELECT range AS i FROM range(100000)";
constexpr idx_t RANGE_ROWS = 100000;

vector<int64_t> DrainValues(FederationIpcPipeline& pipeline, idx_t& batches) {
  OwnedSchema schema;
  pipeline.CopySchema(schema.schema);
  vector<int64_t> values;
  batches = 0;
  for (;;) {
    OwnedArray batch;
    pipeline.NextBatch(batch.array);
    if (!batch.array.release) {
      break;
    }
    batches++;
    auto column = IntColumn(schema.schema, batch.array);
    values.insert(values.end(), column.begin(), column.end());
  }
  return values;
}

bool IsSequence(const vector<int64_t>& values, idx_t n) {
  if (values.size() != n) {
    return false;
  }
  for (idx_t i = 0; i < n; i++) {
    if (values[i] != static_cast<int64_t>(i)) {
      return false;
    }
  }
  return true;
}

string ErrorOf(const std::function<void()>& body) {
  try {
    body();
  } catch (std::exception& ex) {
    return ex.what();
  }
  return string();
}

string DrainError(FederationIpcPipeline& pipeline) {
  return ErrorOf([&] {
    for (;;) {
      OwnedArray batch;
      pipeline.NextBatch(batch.array);
      if (!batch.array.release) {
        return;
      }
    }
  });
}

string Prefix(int32_t continuation, int32_t length) { return Bytes(continuation) + Bytes(length); }

void ServeFirstMessageThenFault(FedTestDB& t, const vector<string>& messages, std::shared_ptr<Gate> release,
                                std::function<void()> fault) {
  t.http->SetHandler([messages, release, fault](const RecordedRequest&) {
    FakeResponse response;
    response.body = Join(messages);
    response.headers.emplace_back("Content-Length", std::to_string(response.body.size()));
    response.chunk_bytes = messages[0].size();
    response.after_piece = [release, fault] {
      release->Wait();
      fault();
    };
    return response;
  });
}

struct GetPipeline {
  FedTestDB t;
  unique_ptr<FederationHttpStream> http;
  unique_ptr<FederationIpcPipeline> pipeline;

  GetPipeline(const string& body, idx_t threads, idx_t budget = FederationIpcPipeline::DEFAULT_BUDGET_BYTES,
              idx_t chunk = 0) {
    ServeGet(t, body, chunk);
    http = OpenGet(t);
    pipeline = make_uniq<FederationIpcPipeline>(*http, threads, budget);
  }
  ~GetPipeline() {
    pipeline.reset();
    http.reset();
  }
};

string RangeIpc() {
  FedTestDB t(FixtureOptions{false, false, false, false});
  return ArrowIpcFromQuery(t.con, RANGE_SQL);
}

const string& CachedRangeIpc() {
  static const string bytes = RangeIpc();
  return bytes;
}

const string& SmallIpc() {
  static const string bytes = [] {
    FedTestDB t(FixtureOptions{false, false, false, false});
    return ArrowIpcFromQuery(t.con, "SELECT range AS i FROM range(3000)");
  }();
  return bytes;
}

}

FED_TEST(PipelineSerialDecodesEveryBatchInOrder) {
  GetPipeline p(CachedRangeIpc(), 1, FederationIpcPipeline::DEFAULT_BUDGET_BYTES, 4096);
  Check(p.pipeline->DecodeThreads() == 1, "one decode thread asked for, one used");
  p.pipeline->ReadSchema();
  p.pipeline->ReadSchema();
  Check(p.pipeline->ArrivedSchema().n_children == 1, "arrived schema has the one column");
  CheckEq(p.pipeline->ArrivedSchema().children[0]->name, "i", "column name survives the wire");
  CheckEq(p.pipeline->ArrivedSchema().children[0]->format, "l", "BIGINT arrives as Arrow int64");
  idx_t batches = 0;
  auto values = DrainValues(*p.pipeline, batches);
  Check(IsSequence(values, RANGE_ROWS), "serial decode returns every row, in order");
  Check(batches > 1, "the stream had several batches: " + std::to_string(batches));
  Check(p.pipeline->BatchesEmitted() == batches, "BatchesEmitted counts what NextBatch handed out");
  Check(p.pipeline->PeakHeldBytes() == 0, "the serial path holds nothing between stages");
  CheckNoThrow([&] { p.http->VerifyComplete(); }, "the transport saw the whole response");

  OwnedArray after;
  p.pipeline->NextBatch(after.array);
  Check(after.array.release == nullptr, "NextBatch after the end keeps reporting the end");
}

FED_TEST(PipelineParallelPreservesStreamOrder) {
  GetPipeline p(CachedRangeIpc(), 4);
  Check(p.pipeline->DecodeThreads() == 4, "four decode threads");
  idx_t batches = 0;
  auto values = DrainValues(*p.pipeline, batches);
  Check(IsSequence(values, RANGE_ROWS), "parallel decode hands batches over in stream order");
  Check(p.pipeline->BatchesEmitted() == batches, "BatchesEmitted matches the batches drained");
  Check(p.pipeline->PeakHeldBytes() > 0, "the parallel path measured what it held");
  CheckNoThrow([&] { p.http->VerifyComplete(); }, "response complete");
  p.pipeline->StartWorkers();
  OwnedArray after;
  p.pipeline->NextBatch(after.array);
  Check(after.array.release == nullptr, "end of stream is sticky on the parallel path");
}

FED_TEST(PipelineTinyBudgetStillCompletesAndBoundsHeldBytes) {
  const auto messages = IpcMessages(CachedRangeIpc());
  size_t largest = 0;
  for (auto& m : messages) {
    largest = MaxValue<size_t>(largest, m.size());
  }
  GetPipeline p(CachedRangeIpc(), 3, 1);
  idx_t batches = 0;
  auto values = DrainValues(*p.pipeline, batches);
  Check(IsSequence(values, RANGE_ROWS), "a one-byte budget still lets every batch through, in order");

  Check(p.pipeline->PeakHeldBytes() <= 3 * 2 * largest,
        "held bytes stay near one message per worker: peak=" + std::to_string(p.pipeline->PeakHeldBytes()));
}

FED_TEST(PipelineZeroThreadsAndBudgetClampToOne) {
  GetPipeline p(SmallIpc(), 0, 0);
  Check(p.pipeline->DecodeThreads() == 1, "zero decode threads is clamped to one (serial)");
  idx_t batches = 0;
  auto values = DrainValues(*p.pipeline, batches);
  Check(IsSequence(values, 3000), "serial path still reads the stream");
}

FED_TEST(PipelineStreamEndingWithoutEosMarkerIsEnd) {
  auto messages = IpcMessages(SmallIpc());
  Check(messages.size() == 4, "schema + 2 batches + EOS");
  const string no_eos = Join(messages, 0, 3);
  for (idx_t threads : {idx_t(1), idx_t(2)}) {
    GetPipeline p(no_eos, threads);
    idx_t batches = 0;
    auto values = DrainValues(*p.pipeline, batches);
    Check(IsSequence(values, 3000),
          "a body ending at a message boundary reads as end of stream, threads=" + std::to_string(threads));
  }
}

FED_TEST(PipelineSchemaOnlyStreamHasNoBatches) {
  auto messages = IpcMessages(SmallIpc());
  const string schema_then_eos = messages[0] + Eos();
  for (idx_t threads : {idx_t(1), idx_t(4)}) {
    GetPipeline p(schema_then_eos, threads);
    OwnedArray batch;
    p.pipeline->NextBatch(batch.array);
    Check(!batch.array.release, "schema then EOS gives no batches, threads=" + std::to_string(threads));
    Check(p.pipeline->BatchesEmitted() == 0, "nothing emitted");
  }
}

FED_TEST(PipelineDestroyedWithUnconsumedBatches) {
  std::mutex lock;
  std::condition_variable cv;
  int published = 0;
  GetPipeline p(CachedRangeIpc(), 2);
  p.pipeline->SetReadyCallback([&] {
    {
      std::lock_guard<std::mutex> guard(lock);
      published++;
    }
    cv.notify_all();
  });
  p.pipeline->ReadSchema();
  p.pipeline->StartWorkers();
  {
    std::unique_lock<std::mutex> guard(lock);
    cv.wait_for(guard, std::chrono::seconds(10), [&] { return published >= 3; });
    Check(published >= 3, "workers published batches nobody asked for");
  }
  Check(p.pipeline->BatchesEmitted() == 0, "none of them was emitted");
  CheckNoThrow([&] { p.pipeline.reset(); }, "destroying a pipeline with decoded-but-unread batches");
}

FED_TEST(PipelineDebugLogsOnClose) {
  FedTestDB t;
  TransportLogging(t);
  ServeGet(t, SmallIpc());
  auto http = OpenGet(t);

  {
    FederationIpcPipeline pipeline(*http, 2, 1024 * 1024);
    idx_t batches = 0;
    auto values = DrainValues(pipeline, batches);
    Check(IsSequence(values, 3000), "decode with tracing on");
  }
  auto closing = TransportLogLines(t, "[fedipc] closing: threads=2 budget=1048576 ");
  Check(closing.size() == 1 && Contains(closing[0], " batches="),
        "the pipeline's closing figures land in duckdb_logs: " + (closing.empty() ? string() : closing[0]));
  http.reset();
  t.Query("SET enable_logging = false");
  Check(TransportLogLines(t, "[fedstream] closing: ").size() == 1, "the stream's closing figures follow");
}

namespace {

string DictionaryStream() {
  FedTestDB t(FixtureOptions{false, false, false, false});
  auto indices = IpcMessages(ArrowIpcFromQuery(t.con, "SELECT (range % 3)::INTEGER AS e FROM range(10)"));
  return DictionarySchemaMessage() + Utf8DictionaryBatch(0, {"red", "green", "blue"}) + indices[1] + Eos();
}

}

FED_TEST(PipelineDictionaryStreamFallsBackToSerial) {
  const string stream = DictionaryStream();
  for (idx_t threads : {idx_t(1), idx_t(4)}) {
    GetPipeline p(stream, threads);
    p.pipeline->ReadSchema();
    Check(p.pipeline->DecodeThreads() == 1,
          "a dictionary stream is decoded serially, asked threads=" + std::to_string(threads));
    Check(p.pipeline->ArrivedSchema().children[0]->dictionary != nullptr, "the arrived column is dictionary-encoded");
    OwnedSchema schema;
    p.pipeline->CopySchema(schema.schema);
    OwnedArray batch;
    p.pipeline->NextBatch(batch.array);
    Check(batch.array.release != nullptr, "the record batch after the dictionary batch arrives");
    if (!batch.array.release) {
      continue;
    }
    ArrowArrayView view;
    ArrowError error;
    Check(ArrowArrayViewInitFromSchema(&view, &schema.schema, &error) == NANOARROW_OK &&
              ArrowArrayViewSetArray(&view, &batch.array, &error) == NANOARROW_OK,
          "batch matches its schema");
    Check(view.length == 10, "ten rows");
    string decoded;
    for (int64_t i = 0; i < view.length; i++) {
      const auto index = ArrowArrayViewGetIntUnsafe(view.children[0], i);
      const auto value = ArrowArrayViewGetStringUnsafe(view.children[0]->dictionary, index);
      decoded += string(value.data, static_cast<size_t>(value.size_bytes)) + ",";
    }
    ArrowArrayViewReset(&view);
    CheckEq(decoded, "red,green,blue,red,green,blue,red,green,blue,red,", "indices resolve through the dictionary");
    OwnedArray end;
    p.pipeline->NextBatch(end.array);
    Check(!end.array.release, "then the end");
  }
}

FED_TEST(PipelineSerialRejectsCorruptDictionaryBatch) {
  auto messages = IpcMessages(SmallIpc());
  GetPipeline p(messages[0] + Utf8DictionaryBatch(0, {"x"}) + messages[1] + Eos(), 1);
  const auto read = [&] {
    OwnedArray batch;
    p.pipeline->NextBatch(batch.array);
  };
  CheckThrows(read, "decoding an Arrow IPC dictionary batch", "a dictionary nobody declared");
  CheckThrows(read, "decoding an Arrow IPC dictionary batch",
              "the record batch behind it is not read on the next call");
}

FED_TEST(PipelineRefusedSchemaStaysRefusedOnEveryRead) {
  auto messages = IpcMessages(SmallIpc());
  const string refused = SchemaDeclaringFeature(NANOARROW_IPC_FEATURE_DICTIONARY_REPLACEMENT);
  for (idx_t threads : {idx_t(1), idx_t(4)}) {
    for (const auto& rest : {string(), messages[1], Utf8DictionaryBatch(0, {"x"})}) {
      GetPipeline p(refused + rest + Eos(), threads);
      const string arm =
          " threads=" + std::to_string(threads) + " bytes after the schema=" + std::to_string(rest.size());
      CheckThrows([&] { p.pipeline->ReadSchema(); }, "DICTIONARY_REPLACEMENT", "the schema is refused" + arm);
      CheckThrows(
          [&] {
            OwnedArray batch;
            p.pipeline->NextBatch(batch.array);
          },
          "DICTIONARY_REPLACEMENT", "the next read repeats the refusal" + arm);
      OwnedSchema schema;
      CheckThrows([&] { p.pipeline->CopySchema(schema.schema); }, "DICTIONARY_REPLACEMENT",
                  "so does the schema copy" + arm);
    }
  }
}

FED_TEST(PipelineFailedPreparationStaysFailedOnTheNextRead) {
  auto messages = IpcMessages(SmallIpc());
  for (idx_t threads : {idx_t(1), idx_t(4)}) {
    for (const auto& rest : {messages[1], Utf8DictionaryBatch(0, {"x"})}) {
      GetPipeline p(SchemaWithAChildlessListField() + rest + Eos(), threads);
      const string arm =
          " threads=" + std::to_string(threads) + " bytes after the schema=" + std::to_string(rest.size());
      const auto read = [&] {
        OwnedArray batch;
        p.pipeline->NextBatch(batch.array);
      };
      CheckThrows(read, "preparing the Arrow IPC decoder", "the first read reports the failed preparation" + arm);
      CheckThrows(read, "preparing the Arrow IPC decoder", "the next read repeats it" + arm);
      CheckThrows([&] { p.pipeline->ReadSchema(); }, "preparing the Arrow IPC decoder",
                  "so does the schema read" + arm);
      OwnedSchema schema;
      CheckThrows([&] { p.pipeline->CopySchema(schema.schema); }, "preparing the Arrow IPC decoder",
                  "so does the schema copy" + arm);
    }
  }
}

FED_TEST(PipelineEmptyStreamHasNoSchema) {
  GetPipeline p("", 4);
  const auto error = ErrorOf([&] { p.pipeline->ReadSchema(); });
  Check(Contains(error, "Arrow IPC stream is empty"), "zero bytes: " + error);
  Check(Contains(error, "with no schema message") && !Contains(error, "/query_arrow_stream"),
        "the refusal names the result stream, not a route: " + error);
}

FED_TEST(PipelineFirstMessageMustBeSchema) {
  auto messages = IpcMessages(SmallIpc());
  GetPipeline p(Utf8DictionaryBatch(0, {"x"}) + messages[0] + Eos(), 1);
  const auto error = ErrorOf([&] { p.pipeline->ReadSchema(); });
  Check(Contains(error, "first message of the Arrow IPC stream is not a schema"), "a dictionary batch first: " + error);
  Check(Contains(error, "is not a schema") && !Contains(error, "/query_arrow_stream"),
        "the refusal names the result stream, not a route: " + error);
  CheckThrows(
      [&] {
        OwnedArray batch;
        p.pipeline->NextBatch(batch.array);
      },
      "is not a schema", "the next read does not take the later schema message as the first");
}

FED_TEST(PipelinePartialPrefix) {
  GetPipeline p(string("\xFF\xFF\xFF", 3), 1);
  CheckThrows([&] { p.pipeline->ReadSchema(); }, "ended after 3 of the 8 bytes", "three bytes of a prefix");
}

FED_TEST(PipelineLegacyFourBytePrefixRefused) {
  GetPipeline p(Prefix(16, 0) + string(16, '\0'), 1);
  CheckThrows([&] { p.pipeline->ReadSchema(); }, "pre-1.0 four-byte message prefix", "pre-1.0 framing");
}

FED_TEST(PipelineBadPrefixReportsNanoarrow) {
  GetPipeline p(Prefix(-1, INT32_MIN), 1);
  CheckThrows([&] { p.pipeline->ReadSchema(); }, "reading an Arrow IPC message prefix", "negative metadata length");
}

FED_TEST(PipelineAbsurdHeaderLengthRefused) {
  GetPipeline p(Prefix(-1, 0x7FFFFFF0), 1);
  CheckThrows([&] { p.pipeline->ReadSchema(); }, "header, which no real message has", "a 2 GiB flatbuffer");
}

FED_TEST(PipelineTruncatedHeader) {
  auto schema = IpcMessages(SmallIpc())[0];
  GetPipeline p(schema.substr(0, 20), 1);
  CheckThrows([&] { p.pipeline->ReadSchema(); }, "bytes arrived, so the result is incomplete", "header cut short");
}

FED_TEST(PipelineCorruptHeaderFailsVerification) {
  GetPipeline p(Prefix(-1, 16) + string(16, '\xAB'), 1);
  CheckThrows([&] { p.pipeline->ReadSchema(); }, "verifying an Arrow IPC message header", "garbage flatbuffer");
}

FED_TEST(PipelineSchemaFeatures) {
  {
    GetPipeline p(SchemaDeclaringFeature(NANOARROW_IPC_FEATURE_COMPRESSED_BODY) + Eos(), 1);
    CheckNoThrow([&] { p.pipeline->ReadSchema(); }, "buffer compression feature is supported");
  }
  {
    GetPipeline p(SchemaDeclaringFeature(NANOARROW_IPC_FEATURE_DICTIONARY_REPLACEMENT) + Eos(), 1);
    CheckThrows([&] { p.pipeline->ReadSchema(); }, "DICTIONARY_REPLACEMENT", "dictionary replacement");
  }
}

FED_TEST(PipelineNonBufferCompressionMethodRefused) {
  const auto schema = IpcMessages(SmallIpc())[0];
  Int64Pairs layout;
  const string body = EncodedBody({string(), string(24, '\x01')}, BodyEncoding::ZSTD_STORED, layout);
  const string batch = EncapsulatedMessage(
      HEADER_RECORD_BATCH, static_cast<int64_t>(body.size()),
      [&](FlatWriter& fb) {
        return WriteRecordBatch(fb, 3, {{3, 0}}, layout, BodyEncoding::ZSTD_STORED, 1);
      },
      body);
  GetPipeline p(schema + batch + Eos(), 1);
  p.pipeline->ReadSchema();
  const auto error = ErrorOf([&] {
    OwnedArray out;
    p.pipeline->NextBatch(out.array);
  });
  Check(Contains(error, "decoding an Arrow IPC message header") &&
            Contains(error, "Unsupported body compression method: 1"),
        "a record batch declaring a non-BUFFER body compression method is refused with the decoder's reason: " + error);
}

FED_TEST(PipelineCopySchemaReadsSchemaFirst) {
  GetPipeline p(SmallIpc(), 2);
  OwnedSchema copy;
  p.pipeline->CopySchema(copy.schema);
  Check(copy.schema.n_children == 1, "CopySchema without ReadSchema still reads it");
  CheckEq(copy.schema.children[0]->name, "i", "deep copy carries the field name");
  Check(copy.schema.children[0] != p.pipeline->ArrivedSchema().children[0], "a copy, not the pipeline's own");
}

namespace {

void CheckBothPaths(const string& stream, const string& needle_serial, const string& needle_parallel,
                    const string& what) {
  for (const auto& path : {std::make_pair(idx_t(1), needle_serial), std::make_pair(idx_t(3), needle_parallel)}) {
    GetPipeline p(stream, path.first);
    const string name = path.first == 1 ? "serial" : "parallel";
    const auto error = DrainError(*p.pipeline);
    Check(Contains(error, path.second), what + " (" + name + "): " + error);
    const auto again = ErrorOf([&] {
      OwnedArray batch;
      p.pipeline->NextBatch(batch.array);
    });
    Check(Contains(again, path.second), what + " (" + name + ", asked again): " + again);
    OwnedSchema schema;
    const auto copy = ErrorOf([&] { p.pipeline->CopySchema(schema.schema); });
    Check(Contains(copy, path.second), what + " (" + name + ", schema copy after the failure): " + copy);
  }
}

}

FED_TEST(PipelineTruncatedBody) {
  auto messages = IpcMessages(SmallIpc());
  const string cut = messages[0] + messages[1] + messages[2].substr(0, messages[2].size() - 100);
  CheckBothPaths(cut, "-byte body but only", "-byte body but only", "body cut short");
}

FED_TEST(PipelineFailureFromTheWorkerCarriesItsOperationAndDetail) {
  auto messages = IpcMessages(SmallIpc());
  GetPipeline p(messages[0] + messages[1] + messages[2].substr(0, messages[2].size() - 100), 2);
  idx_t batches = 0;
  string message;
  try {
    DrainValues(*p.pipeline, batches);
  } catch (std::exception& ex) {
    message = ErrorData(ex).RawMessage();
    Check(FederationNestedFailure(ex).operation == FederationOperation::RESULT,
          "the rethrown failure names its operation");
    CheckEq(FederationMessage(FederationOperation::RESULT, FederationNestedMessage(ex)), message,
            "and its detail is the message without the lead");
  }
  Check(Contains(message, "-byte body but only") && FedPrefixCount(message) == 1,
        "a worker-thread failure reaches the reader with one lead: " + message);
}

FED_TEST(PipelineAbsurdBodyLength) {
  auto schema = IpcMessages(SmallIpc())[0];
  CheckBothPaths(schema + OneColumnRecordBatch(0, 0, 5LL * 1024 * 1024 * 1024) + Eos(), "-byte body, which no",
                 "-byte body, which no", "a 5 GiB body");
  CheckBothPaths(schema + OneColumnRecordBatch(0, 0, -8) + Eos(), "-8-byte body", "-8-byte body", "a negative body");
}

FED_TEST(PipelineHugeDeclaredBodyWithNoData) {
  auto schema = IpcMessages(SmallIpc())[0];
  CheckBothPaths(schema + OneColumnRecordBatch(0, 0, 2LL * 1024 * 1024 * 1024) + Eos(), "-byte body but only",
                 "-byte body but only", "a 2 GiB declared body with no data");
}

FED_TEST(PipelineUndecodableRecordBatch) {
  auto schema = IpcMessages(SmallIpc())[0];
  CheckBothPaths(schema + OneColumnRecordBatch(5, 8, 8, string(8, '\0')) + Eos(), "decoding an Arrow IPC record batch",
                 "decoding an Arrow IPC record batch", "a five-row batch carrying one row of data");
}

FED_TEST(PipelineSecondSchemaIsUnexpected) {
  auto messages = IpcMessages(SmallIpc());
  CheckBothPaths(messages[0] + messages[1] + messages[0] + Eos(), "only record batches and dictionary batches",
                 "Arrow IPC message type 1 arrived after the schema", "a second schema message");
}

FED_TEST(PipelineFailureSticksOverLateBatch) {
  FedTestDB db(FixtureOptions{false, false, false, false});
  auto schema = IpcMessages(ArrowIpcFromQuery(db.con, "SELECT 'x' AS s"))[0];
  const int64_t rows = 8 * 1024 * 1024 - 1;
  const int64_t offsets_bytes = 4 * (rows + 1);
  const string slow_batch = EncapsulatedMessage(
      HEADER_RECORD_BATCH, offsets_bytes,
      [&](FlatWriter& fb) {
        return WriteRecordBatch(fb, rows, {{rows, 0}}, {{0, 0}, {0, offsets_bytes}, {offsets_bytes, 0}});
      },
      string(offsets_bytes, '\0'));
  std::mutex lock;
  std::condition_variable cv;
  int published = 0;
  GetPipeline p(schema + slow_batch + schema + Eos(), 2, 4 * slow_batch.size());
  p.pipeline->SetReadyCallback([&] {
    {
      std::lock_guard<std::mutex> guard(lock);
      published++;
    }
    cv.notify_all();
  });
  auto error = ErrorOf([&] {
    for (;;) {
      OwnedArray batch;
      p.pipeline->NextBatch(batch.array);
      if (!batch.array.release) {
        break;
      }
    }
  });
  Check(Contains(error, "Arrow IPC message type 1 arrived after the schema"), "a second schema fails: " + error);
  {
    std::unique_lock<std::mutex> guard(lock);
    cv.wait_for(guard, std::chrono::seconds(10), [&] { return published >= 2; });
    Check(published >= 2, "the worker published the batch it was decoding when the stream failed");
  }
  auto again = ErrorOf([&] {
    OwnedArray batch;
    p.pipeline->NextBatch(batch.array);
  });
  Check(Contains(again, "Arrow IPC message type 1 arrived after the schema"),
        "the first failure sticks over a batch decoded after it: " + again);
}

FED_TEST(PipelineParallelRejectsDictionaryBatch) {
  auto messages = IpcMessages(SmallIpc());
  GetPipeline p(messages[0] + Utf8DictionaryBatch(0, {"x"}) + Eos(), 2);
  CheckThrows(
      [&] {
        OwnedArray batch;
        p.pipeline->NextBatch(batch.array);
      },
      "Arrow IPC message type 2 arrived after the schema, where only record batches are expected on this stream",
      "the parallel path refuses a dictionary batch");
}

FED_TEST(PipelineTransportErrorReachesConsumer) {
  FedTestDB t;
  const auto bytes = SmallIpc();
  t.http->SetHandler([bytes](const RecordedRequest&) {
    FakeResponse response;
    response.body = bytes.substr(0, bytes.size() / 2);
    response.headers.emplace_back("Content-Length", std::to_string(bytes.size()));
    return response;
  });
  auto http = OpenGet(t);
  FederationIpcPipeline pipeline(*http, 2, 1024 * 1024);
  auto error = ErrorOf([&] {
    for (;;) {
      OwnedArray batch;
      pipeline.NextBatch(batch.array);
      if (!batch.array.release) {
        break;
      }
    }
  });
  Check(!error.empty(), "a broken transfer is reported as an error");
  Check(Contains(error, "fake-results") || Contains(error, "incomplete"), "the error names the problem: " + error);
  CheckEq(TypeOf([&] {
            OwnedArray batch;
            pipeline.NextBatch(batch.array);
          }),
          "IO", "and a plain failure under a worker stays an IO error");
}

FED_TEST(PipelineSchemaCutShortFailsEveryReadWithoutLeaking) {
  FedTestDB t;
  const auto bytes = SmallIpc();
  t.http->SetHandler([bytes](const RecordedRequest&) {
    FakeResponse response;
    response.body = bytes.substr(0, 8);
    response.headers.emplace_back("Content-Length", std::to_string(bytes.size()));
    return response;
  });
  auto http = OpenGet(t);
  FederationIpcPipeline pipeline(*http, 2, 1024 * 1024);
  for (int attempt = 1; attempt <= 2; attempt++) {
    const auto error = ErrorOf([&] {
      OwnedArray batch;
      pipeline.NextBatch(batch.array);
    });
    Check(Contains(error, "fake-results") || Contains(error, "incomplete"),
          "a schema cut short fails read " + std::to_string(attempt) + ": " + error);
  }
}

FED_TEST(PipelineEngineFaultUnderAWorkerKeepsItsClass) {
  FedTestDB t;
  auto release = std::make_shared<Gate>();
  ServeFirstMessageThenFault(t, IpcMessages(SmallIpc()), release,
                             [] { throw InternalException("fedtest: engine fault on the reader thread"); });
  auto http = OpenGet(t);
  FederationIpcPipeline pipeline(*http, 2, 1024 * 1024);
  OwnedSchema schema;
  pipeline.CopySchema(schema.schema);
  release->Release();
  string error;
  const auto type = TypeOf([&] {
    try {
      for (;;) {
        OwnedArray batch;
        pipeline.NextBatch(batch.array);
        if (!batch.array.release) {
          break;
        }
      }
    } catch (std::exception& ex) {
      error = ErrorData(ex).RawMessage();
      throw;
    }
  });
  CheckEq(type, "INTERNAL", "an engine fault captured under a decode worker reaches the consumer as itself");
  CheckEq(error, "fedtest: engine fault on the reader thread", "with its words");
}

FED_TEST(PipelineEngineFaultUnderAWorkerStaysPlainIoWhenPlain) {
  FedTestDB t;
  auto release = std::make_shared<Gate>();
  ServeFirstMessageThenFault(t, IpcMessages(SmallIpc()), release,
                             [] { throw IOException("fedtest: plain failure on the reader thread"); });
  auto http = OpenGet(t);
  FederationIpcPipeline pipeline(*http, 2, 1024 * 1024);
  OwnedSchema schema;
  pipeline.CopySchema(schema.schema);
  release->Release();
  string error;
  const auto type = TypeOf([&] {
    try {
      OwnedArray batch;
      pipeline.NextBatch(batch.array);
    } catch (std::exception& ex) {
      error = ErrorData(ex).RawMessage();
      throw;
    }
  });
  CheckEq(type, "IO", "a plain failure captured under a decode worker stays an IO error");
  CheckEq(error, "fedtest: plain failure on the reader thread", "with its words");
}

FED_TEST(PipelineCancelBeforeWorkersIsNotEndOfStream) {
  GetPipeline p(CachedRangeIpc(), 2);
  p.pipeline->ReadSchema();
  p.pipeline->Cancel();
  OwnedArray batch;
  CheckThrows([&] { p.pipeline->NextBatch(batch.array); }, "abandoned before the stream ended",
              "a cancelled pipeline does not pretend the stream ended");
  CheckThrows([&] { p.pipeline->NextBatch(batch.array); }, "abandoned before the stream ended",
              "and says so again on the next read");
  p.pipeline->Cancel();
}

FED_TEST(PipelineCancelFreesWorkersParkedOnAQuietSource) {
  auto messages = IpcMessages(CachedRangeIpc());
  HeldGet held(GetBody(Join(messages)), messages[0].size() + messages[1].size(), StreamRequest(),
               "SET athena_stream_stall_seconds = 5");
  const auto began = std::chrono::steady_clock::now();
  {
    FederationIpcPipeline pipeline(*held.stream, 3, 1 << 20);
    OwnedArray first;
    pipeline.NextBatch(first.array);
    Check(first.array.release != nullptr && first.array.length == 2048, "the batch before the silence arrives");
    pipeline.Cancel();
  }
  const auto waited =
      std::chrono::duration_cast<std::chrono::seconds>(std::chrono::steady_clock::now() - began).count();
  Check(waited < 5,
        "cancel freed the parked workers before the 5 s stall guard fired: " + std::to_string(waited) + " s");
}

FED_TEST(PipelineInterruptWhileWaitingForABatch) {
  for (const string& ipc : vector<string>{CachedRangeIpc(), EnumDictionaryStream(BodyEncoding::ZSTD)}) {
    auto messages = IpcMessages(ipc);
    HeldGet held(GetBody(Join(messages)), messages[0].size(), StreamRequest());
    FederationIpcPipeline pipeline(*held.stream, 2, 1 << 20);
    pipeline.ReadSchema();
    const string what = pipeline.ArrivedSchema().children[0]->dictionary ? "on the serial dictionary path: " : "";
    string error;
    std::thread consumer([&] {
      error = ErrorOf([&] {
        OwnedArray batch;
        pipeline.NextBatch(batch.array);
      });
    });
    held.t.Context().Interrupt();
    consumer.join();
    Check(Contains(error, "Interrupted"), what + "an interrupted query stops waiting for its batch: " + error);
    Check(held.stream->WasInterrupted(), what + "the transport recorded the interrupt");
    held.t.Context().ClearInterrupt();
    held.gate.Release();
    const auto again = ErrorOf([&] {
      OwnedArray batch;
      pipeline.NextBatch(batch.array);
    });
    Check(Contains(again, "Interrupted"),
          what + "the next read repeats the interrupt instead of taking the batch that arrived meanwhile: " + again);
  }
}

FED_TEST(PipelineAsArrayStreamReadsEverything) {
  GetPipeline p(CachedRangeIpc(), 4);
  ArrowArrayStream stream;
  FederationIpcPipelineAsArrayStream(*p.pipeline, stream);
  OwnedSchema schema;
  Check(stream.get_schema(&stream, &schema.schema) == NANOARROW_OK, "get_schema succeeds");
  Check(schema.schema.n_children == 1, "one column through the stream");
  idx_t rows = 0;
  for (;;) {
    OwnedArray batch;
    Check(stream.get_next(&stream, &batch.array) == NANOARROW_OK, "get_next succeeds");
    if (!batch.array.release) {
      break;
    }
    rows += static_cast<idx_t>(batch.array.length);
  }
  Check(rows == RANGE_ROWS, "every row through the C stream");
  CheckEq(stream.get_last_error(&stream), "", "no error recorded");
  stream.release(&stream);
  Check(stream.release == nullptr, "release clears the callback");
}

FED_TEST(PipelineAsArrayStreamReportsErrors) {
  {
    GetPipeline p("", 1);
    ArrowArrayStream stream;
    FederationIpcPipelineAsArrayStream(*p.pipeline, stream);
    ArrowSchema schema;
    Check(stream.get_schema(&stream, &schema) == EIO, "get_schema fails with EIO on an empty stream");
    Check(Contains(stream.get_last_error(&stream), "Arrow IPC stream is empty"),
          string("the reason is kept: ") + stream.get_last_error(&stream));
    stream.release(&stream);
  }
  auto messages = IpcMessages(SmallIpc());
  for (idx_t threads : {idx_t(1), idx_t(2)}) {
    GetPipeline p(messages[0] + messages[1].substr(0, 40), threads);
    ArrowArrayStream stream;
    FederationIpcPipelineAsArrayStream(*p.pipeline, stream);
    ArrowArray batch;
    const string arm = " threads=" + std::to_string(threads);
    Check(stream.get_next(&stream, &batch) == EIO, "get_next fails with EIO on a cut body" + arm);
    Check(stream.get_next(&stream, &batch) == EIO,
          "the next get_next fails the same way instead of ending the stream" + arm);
    Check(Contains(stream.get_last_error(&stream), "so the result is incomplete"),
          string("the reason is kept: ") + stream.get_last_error(&stream));
    OwnedSchema copy;
    Check(stream.get_schema(&stream, &copy.schema) == EIO,
          "get_schema fails the same way after the failed get_next" + arm);
    stream.release(&stream);
  }
}

FED_TEST(PipelineAsArrayStreamLetsAnEngineFaultThrough) {
  FedTestDB t;
  t.http->SetHandler([](const RecordedRequest&) -> FakeResponse {
    throw InternalException("fedtest: engine fault on the reader thread");
  });
  auto http = OpenGet(t);
  FederationIpcPipeline pipeline(*http, 1, 1024 * 1024);
  ArrowArrayStream stream;
  FederationIpcPipelineAsArrayStream(pipeline, stream);
  ArrowSchema schema;
  string error;
  const auto type = TypeOf([&] {
    try {
      stream.get_schema(&stream, &schema);
    } catch (std::exception& ex) {
      error = ErrorData(ex).RawMessage();
      throw;
    }
  });
  CheckEq(type, "INTERNAL", "an engine fault crosses the C stream boundary as itself instead of answering EIO");
  CheckEq(error, "fedtest: engine fault on the reader thread", "with its words");
  stream.release(&stream);
}

namespace {

string ResolvedValues(ArrowArrayView& values) {
  if (!values.dictionary) {
    return "(no dictionary)";
  }
  string out;
  for (int64_t i = 0; i < values.length; i++) {
    if (i) {
      out += ",";
    }
    if (ArrowArrayViewIsNull(&values, i)) {
      out += "NULL";
      continue;
    }
    const auto value = ArrowArrayViewGetStringUnsafe(values.dictionary, ArrowArrayViewGetIntUnsafe(&values, i));
    out += string(value.data, static_cast<size_t>(value.size_bytes));
  }
  return out;
}

struct ViewedBatch {
  OwnedSchema schema;
  OwnedArray batch;
  nanoarrow::UniqueArrayView view;
  bool ready = false;

  explicit ViewedBatch(FederationIpcPipeline& pipeline) {
    pipeline.CopySchema(schema.schema);
    pipeline.NextBatch(batch.array);
    ArrowError error;
    ready = batch.array.release && ArrowArrayViewInitFromSchema(view.get(), &schema.schema, &error) == NANOARROW_OK &&
            ArrowArrayViewSetArray(view.get(), &batch.array, &error) == NANOARROW_OK;
  }
};

void CheckResolves(FederationIpcPipeline& pipeline, const string& want, const string& what) {
  ViewedBatch got(pipeline);
  Check(got.ready, what + ": the batch decodes");
  if (got.ready) {
    CheckEq(ResolvedValues(*got.view->children[0]), want, what);
  }
}

string Uint8DictionarySchema() { return DictionarySchemaMessage(NANOARROW_TYPE_UINT8); }

string ZstdFrameOfEightZeroBytesWithoutContentSize() { return string("\x28\xb5\x2f\xfd\x00\x00\x43\x00\x00\x00", 10); }

string DictionaryBatchWithEncodedBuffers(const string& validity, const string& offsets, const string& data = string()) {
  Int64Pairs layout;
  const string body = EncodedBody({validity, offsets, data}, BodyEncoding::PLAIN, layout);
  return DictionaryBatchMessage(0, 1, layout, BodyEncoding::ZSTD, body);
}

string MapEntries(const ArrowArrayView& map) {
  const ArrowArrayView& keys = *map.children[0]->children[0];
  const ArrowArrayView& values = *map.children[0]->children[1];
  if (!keys.dictionary) {
    return "(no dictionary)";
  }
  string out;
  for (int64_t row = map.offset; row < map.offset + map.length; row++) {
    out += "{";
    for (int64_t i = ArrowArrayViewListChildOffset(&map, row); i < ArrowArrayViewListChildOffset(&map, row + 1); i++) {
      const auto key = ArrowArrayViewGetStringUnsafe(keys.dictionary, ArrowArrayViewGetIntUnsafe(&keys, i));
      const string value =
          ArrowArrayViewIsNull(&values, i) ? "NULL" : std::to_string(ArrowArrayViewGetIntUnsafe(&values, i));
      out += string(key.data, static_cast<size_t>(key.size_bytes)) + "=" + value + ";";
    }
    out += "}";
  }
  return out;
}

string TwoUint8ColumnsBatch(const string& a, const string& b) {
  const int64_t n = static_cast<int64_t>(a.size());
  return EncodedRecordBatch(n, {{n, 0}, {n, 0}}, {string(), a, string(), b}, BodyEncoding::PLAIN);
}

}

FED_TEST(PipelineDecodesAStoredUncompressedDictionaryBatch) {
  GetPipeline p(Uint8DictionarySchema() + Utf8DictionaryBatch(0, {"sad", "happy"}, BodyEncoding::ZSTD_STORED) +
                    EncodedOneColumnRecordBatch(1, 0, string(), string("\x01", 1), BodyEncoding::ZSTD_STORED) + Eos(),
                4);
  CheckResolves(*p.pipeline, "happy",
                "the batch after a dictionary batch stored behind -1 prefixes decodes, the index resolves through the "
                "dictionary");
}

FED_TEST(PipelineDecodesAZstdFrameDictionaryBatch) {
  GetPipeline p(Uint8DictionarySchema() +
                    Utf8DictionaryBatch(0, {"sad", "happy"}, BodyEncoding::ZSTD, false, string("\xff", 1)) +
                    EncodedOneColumnRecordBatch(1, 0, string(), string("\x01", 1), BodyEncoding::ZSTD_STORED) + Eos(),
                1);
  CheckResolves(*p.pipeline, "happy",
                "the batch after a dictionary batch of real ZSTD frames with a validity bitmap decodes, the index "
                "resolves through the inflated dictionary");
}

FED_TEST(PipelineDecodesAZstdFrameThatOmitsItsContentSize) {
  GetPipeline p(Uint8DictionarySchema() +
                    DictionaryBatchWithEncodedBuffers(
                        string(), Bytes<int64_t>(8) + ZstdFrameOfEightZeroBytesWithoutContentSize()) +
                    EncodedOneColumnRecordBatch(2, 0, string(), string("\x00\x00", 2)) + Eos(),
                1);
  CheckResolves(*p.pipeline, ",",
                "a streaming-written frame without a content size decodes on the declared length, its offsets resolve "
                "to the empty member on both rows");
}

FED_TEST(PipelineDecodesAnEmptyBufferCompressedToItsLengthPrefix) {
  GetPipeline p(Uint8DictionarySchema() +
                    DictionaryBatchWithEncodedBuffers(
                        string(), Bytes<int64_t>(-1) + Bytes<int32_t>(0) + Bytes<int32_t>(0), Bytes<int64_t>(0)) +
                    EncodedOneColumnRecordBatch(2, 0, string(), string("\x00\x00", 2)) + Eos(),
                1);
  CheckResolves(*p.pipeline, ",",
                "an empty data buffer written as only its zero length prefix decodes to the empty member twice");
}

FED_TEST(PipelineRefusesADeltaOntoANonEmptyDictionary) {
  GetPipeline p(Uint8DictionarySchema() + Utf8DictionaryBatch(0, {"sad"}, BodyEncoding::ZSTD_STORED) +
                    Utf8DictionaryBatch(0, {"happy"}, BodyEncoding::ZSTD, true) +
                    EncodedOneColumnRecordBatch(2, 0, string(), string("\x01\x00", 2)) + Eos(),
                1);
  CheckThrows(
      [&] {
        OwnedArray batch;
        p.pipeline->NextBatch(batch.array);
      },
      "Dictionary concatenation", "nanoarrow refuses the delta itself, not the compression");
}

FED_TEST(PipelineNullDictionaryIndexMayHoldAnyValue) {
  GetPipeline p(
      Uint8DictionarySchema() + Utf8DictionaryBatch(0, {"sad", "happy"}, BodyEncoding::ZSTD_STORED) +
          EncodedOneColumnRecordBatch(2, 1, string("\x02", 1), string("\x14\x01", 2), BodyEncoding::ZSTD_STORED) +
          Eos(),
      1);
  CheckResolves(*p.pipeline, "NULL,happy",
                "a batch with a null index decodes under full validation, the null slot's index is not resolved");
}

FED_TEST(PipelineDecodesCompressedDictionariesInsideListAndStruct) {
  FedTestDB t(FixtureOptions{false, false, false, false});
  auto rows = IpcMessages(ArrowIpcFromQuery(t.con, "SELECT [0, 1, 2]::UTINYINT[] AS le, {'e': 1::UTINYINT} AS st"));
  const FieldSpec list_of_members{"le", NANOARROW_TYPE_LIST, false, {FieldSpec{"item", NANOARROW_TYPE_UINT8, true}}};
  const FieldSpec struct_member{"st", NANOARROW_TYPE_STRUCT, false, {FieldSpec{"e", NANOARROW_TYPE_UINT8, true}}};
  GetPipeline p(SchemaMessageOf({list_of_members, struct_member}) +
                    Utf8DictionaryBatch(0, {"red", "green", "blue"}, BodyEncoding::ZSTD_STORED) +
                    Utf8DictionaryBatch(1, {"sad", "happy"}, BodyEncoding::ZSTD) + rows[1] + Eos(),
                4);
  ViewedBatch got(*p.pipeline);
  Check(got.ready, "a batch with uint8 dictionaries nested in a list and a struct decodes");
  if (got.ready) {
    CheckEq(ResolvedValues(*got.view->children[0]->children[0]), "red,green,blue", "list items resolve");
    CheckEq(ResolvedValues(*got.view->children[1]->children[0]), "happy", "the struct member resolves");
  }
}

FED_TEST(DictionaryKeyedMapDecodesThroughThePipeline) {
  FedTestDB t(FixtureOptions{false, false, false, false});
  auto rows = IpcMessages(ArrowIpcFromQuery(t.con,
                                            "SELECT m FROM (VALUES (MAP([0, 1]::UTINYINT[], [1, 2]::INTEGER[])), "
                                            "(MAP([1]::UTINYINT[], [3]::INTEGER[]))) v(m)"));
  const FieldSpec dictionary_key{"key", NANOARROW_TYPE_UINT8, true};
  const FieldSpec entries{
      "entries", NANOARROW_TYPE_STRUCT, false, {dictionary_key, FieldSpec{"value", NANOARROW_TYPE_INT32}}};
  const string stream = SchemaMessageOf({FieldSpec{"m", NANOARROW_TYPE_MAP, false, {entries}}}) +
                        Utf8DictionaryBatch(0, {"a", "bb"}) + rows.at(1) + Eos();
  for (idx_t threads : {idx_t(1), idx_t(4)}) {
    GetPipeline p(stream, threads);
    const string refused = ErrorOf([&] { p.pipeline->ReadSchema(); });
    Check(refused.empty(),
          "a dictionary-keyed map schema is accepted, threads=" + std::to_string(threads) + ": " + refused);
    if (!refused.empty()) {
      continue;
    }
    Check(p.pipeline->DecodeThreads() == 1,
          "a dictionary-keyed map is decoded serially, asked threads=" + std::to_string(threads));
    const ArrowSchema* key = p.pipeline->ArrivedSchema().children[0]->children[0]->children[0];
    Check(key->dictionary && !(key->flags & ARROW_FLAG_NULLABLE),
          "the arrived map key is dictionary-encoded and stays non-nullable");
    ViewedBatch got(*p.pipeline);
    Check(got.ready, "the record batch after the dictionary batch decodes");
    if (got.ready) {
      CheckEq(MapEntries(*got.view->children[0]), "{a=1;bb=2;}{bb=3;}",
              "keys resolve through the dictionary, threads=" + std::to_string(threads));
    }
    OwnedArray end;
    p.pipeline->NextBatch(end.array);
    Check(!end.array.release, "then the end");
  }
}

FED_TEST(PipelineReplacesACompressedDictionaryBetweenBatches) {
  GetPipeline p(Uint8DictionarySchema() + Utf8DictionaryBatch(0, {"x", "y"}, BodyEncoding::ZSTD_STORED) +
                    EncodedOneColumnRecordBatch(1, 0, string(), string("\x01", 1)) +
                    Utf8DictionaryBatch(0, {"p", "q"}, BodyEncoding::ZSTD) +
                    EncodedOneColumnRecordBatch(1, 0, string(), string("\x01", 1)) + Eos(),
                1);
  CheckResolves(*p.pipeline, "y",
                "the batch after the first dictionary decodes, resolved through the first dictionary");
  CheckResolves(*p.pipeline, "q", "the batch after the replacement decodes, resolved through the replacement");
}

FED_TEST(PipelineDecodesAUint8EnumDictionaryStream) {
  GetPipeline p(EnumDictionaryStream(BodyEncoding::ZSTD), 4);
  p.pipeline->ReadSchema();
  const auto* column = p.pipeline->ArrivedSchema().children[0];
  Check(column->dictionary && string(column->format) == "C" && string(column->dictionary->format) == "u",
        "the ENUM column arrives as dictionary<uint8, utf8>");
  CheckResolves(*p.pipeline, "happy",
                "the ENUM stream's dictionary batch decodes, SELECT 'happy'::ENUM('sad', 'happy') reads back");
  OwnedArray end;
  p.pipeline->NextBatch(end.array);
  Check(!end.array.release, "then the end");
}

FED_TEST(PipelineDecodesSeveralCompressedDictionariesAcrossBatches) {
  const string schema =
      SchemaMessageOf({FieldSpec{"a", NANOARROW_TYPE_UINT8, true, {}}, FieldSpec{"b", NANOARROW_TYPE_UINT8, true, {}}});
  GetPipeline p(schema + Utf8DictionaryBatch(0, {"x", "y"}, BodyEncoding::ZSTD_STORED) +
                    Utf8DictionaryBatch(1, {"p", "q", "r"}, BodyEncoding::ZSTD) +
                    TwoUint8ColumnsBatch(string("\x00\x01", 2), string("\x02\x00", 2)) +
                    TwoUint8ColumnsBatch(string("\x01", 1), string("\x01", 1)) + Eos(),
                1);
  for (const auto& want : {string("x,y;r,p"), string("y;q")}) {
    ViewedBatch got(*p.pipeline);
    Check(got.ready, "a batch behind two compressed dictionaries decodes");
    if (got.ready) {
      CheckEq(ResolvedValues(*got.view->children[0]) + ";" + ResolvedValues(*got.view->children[1]), want,
              "the batch resolves through both dictionaries");
    }
  }
  OwnedArray end;
  p.pipeline->NextBatch(end.array);
  Check(!end.array.release, "then the end");
}

FED_TEST(PipelineReportsATruncatedDictionaryStream) {
  const auto messages = IpcMessages(EnumDictionaryStream());
  const string& batch = messages.at(2);
  GetPipeline p(Join(messages, 0, 2) + batch.substr(0, batch.size() - 16), 1);
  CheckThrows(
      [&] {
        OwnedArray batch_array;
        p.pipeline->NextBatch(batch_array.array);
      },
      "-byte body but only", "a record batch cut short after its dictionary is refused, not read short");
}

FED_TEST(PipelineReportsACorruptDictionaryHeader) {
  string corrupt = Utf8DictionaryBatch(0, {"x"}, BodyEncoding::ZSTD_STORED);
  corrupt[MESSAGE_PREFIX_BYTES] = '\x7f';
  GetPipeline p(Uint8DictionarySchema() + corrupt + Eos(), 1);
  CheckThrows(
      [&] {
        OwnedArray batch;
        p.pipeline->NextBatch(batch.array);
      },
      "verifying an Arrow IPC message header", "a corrupt dictionary header fails verification");
}

FED_TEST(PipelineRefusesABrokenCompressedDictionaryBatch) {
  auto error_of = [](const string& dictionary) {
    GetPipeline p(Uint8DictionarySchema() + dictionary + Eos(), 1);
    return ErrorOf([&] {
      OwnedArray batch;
      p.pipeline->NextBatch(batch.array);
    });
  };
  Check(Contains(error_of(Utf8DictionaryBatch(0, {"x"}, BodyEncoding::LZ4)), "not supported by this build"),
        "an LZ4 frame names the codec this build cannot read");
  string negative = Utf8DictionaryBatch(0, {"x"}, BodyEncoding::ZSTD_STORED);
  negative[BodyOffset(negative)] = '\xfe';
  Check(Contains(error_of(negative), "must be -1 or >= 0 bytes but was -2"), "a length prefix below -1 is refused");
  string corrupt = Utf8DictionaryBatch(0, {"abcdefghij"}, BodyEncoding::ZSTD);
  corrupt[BodyOffset(corrupt) + 8] = '\x00';
  Check(Contains(error_of(corrupt), "ZSTD_decompress"), "a corrupt frame is refused by the decompressor");
  string stub = Utf8DictionaryBatch(0, {"x"}, BodyEncoding::ZSTD_STORED);
  const string offsets_entry = Bytes<int64_t>(0) + Bytes<int64_t>(16);
  const size_t entry_at = stub.find(offsets_entry);
  Check(
      entry_at != string::npos && entry_at < BodyOffset(stub) && stub.find(offsets_entry, entry_at + 1) == string::npos,
      "the fixture's offsets buffer entry is found once in the header");
  stub.replace(entry_at + 8, 8, Bytes<int64_t>(4));
  Check(Contains(error_of(stub), "Buffer size must be >= sizeof(int64_t)"), "a 4-byte compressed buffer is refused");
  Check(Contains(error_of(DictionaryBatchWithEncodedBuffers(
                     string(), Bytes<int64_t>(16) + ZstdFrameOfEightZeroBytesWithoutContentSize())),
                 "Expected decompressed size of 16 bytes but got 8 bytes"),
        "a frame that inflates to less than its declared size is refused");
  string outside = Utf8DictionaryBatch(0, {"x"}, BodyEncoding::ZSTD_STORED);
  outside.replace(entry_at, 8, Bytes<int64_t>(1000));
  Check(Contains(error_of(outside), "Buffer offset 1000 and length 16 exceed body size"),
        "a buffer entry pointing outside the body is refused");
  const string headless = EncapsulatedMessage(HEADER_DICTIONARY_BATCH, 0, [](FlatWriter& fb) {
    vector<size_t> pos;
    return fb.Table(3, {{0, Bytes<int64_t>(0), 8}}, pos);
  });
  Check(Contains(error_of(headless), "DictionaryBatch has no data"), "a dictionary batch without data is refused");
}
