// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <atomic>
#include <chrono>
#include <ctime>
#include <iomanip>
#include <locale>
#include <sstream>
#include <thread>

#include "duckdb/common/error_data.hpp"
#include "duckdb/logging/log_manager.hpp"
#include "duckdb/logging/log_storage.hpp"
#include "duckdb/main/config.hpp"
#include "fixture.hpp"
#include "stderr_capture.hpp"
#include "transport/chunk_queue.hpp"
#include "transport/http_stream.hpp"
#include "unit.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

constexpr const char* RESULT_URL = "https://athena.us-east-1.amazonaws.com/result-stream?id=1";
constexpr const char* LABEL = "athena result stream";
constexpr idx_t QUEUE_BYTES = 1 << 20;

string Pattern(idx_t len) {
  string out(len, '\0');
  for (idx_t i = 0; i < len; i++) {
    out[i] = static_cast<char>('A' + i % 23);
  }
  return out;
}

FederationSignedGetRequest MakeRequest() {
  FederationSignedGetRequest request;
  request.url = RESULT_URL;
  request.headers = {{"Authorization", "AWS4-HMAC-SHA256 test"}, {"X-Amz-Date", "20260101T000000Z"}};
  request.label = LABEL;
  return request;
}

FederationSignedGetRequest MakeRequest(FedTestDB& t) {
  auto request = MakeRequest();
  request.params = UnpinnedParams(t.Context(), request.url);
  return request;
}

string ReadAll(FederationHttpStream& stream, idx_t piece = 64) {
  string all;
  string buffer(piece, '\0');
  for (;;) {
    auto got = stream.Read(&buffer[0], piece);
    all.append(buffer.data(), got);
    if (got < piece) {
      return all;
    }
  }
}

string RunGet(FedTestDB& t, string* body = nullptr, idx_t queue_bytes = QUEUE_BYTES, ExceptionType* type = nullptr) {
  FederationHttpStream stream(t.Context(), MakeRequest(t), queue_bytes);
  stream.Start();
  try {
    auto got = ReadAll(stream);
    if (body) {
      *body = got;
    }
    stream.VerifyComplete();
  } catch (std::exception& ex) {
    ErrorData data(ex);
    if (type) {
      *type = data.Type();
    }
    return data.RawMessage();
  }
  return "(no error)";
}

struct CapturedGet {
  string body;
  string outcome;
  string on_stderr;
  bool capturing = false;
};

CapturedGet RunGetCapturingStderr(FedTestDB& t) {
  CapturedGet run;
  run.on_stderr = CaptureStderr([&] { run.outcome = RunGet(t, &run.body); }, run.capturing);
  return run;
}

FakeResponse Body(const string& body, duckdb::vector<std::pair<string, string>> headers, int status = 200,
                  idx_t chunk = 0) {
  FakeResponse response;
  response.status = status;
  response.body = body;
  response.headers = std::move(headers);
  response.chunk_bytes = chunk;
  return response;
}

struct Script {
  int status = 200;
  duckdb::vector<std::pair<string, string>> headers;
  string body;
  idx_t chunk = 0;

  idx_t deliver = NumericLimits<idx_t>::Maximum();

  string request_error;

  bool buffer_body = false;
  bool throw_std = false;
  bool throw_internal = false;
  bool throw_other = false;
  bool null_response = false;

  std::function<void()> after_piece;
  bool streams_error_body = false;
  bool no_handler = false;
  std::vector<Script> replays;
};

struct SeenRequest {
  string url;
  string range;
  string authorization;
  uint64_t timeout = 0;
  uint64_t retries = 0;
  bool keep_alive = true;
};

class ScriptedHttpUtil : public HTTPUtil {
 public:
  using Handler = std::function<Script(idx_t attempt, const SeenRequest& request)>;
  explicit ScriptedHttpUtil(Handler handler_p) : handler(std::move(handler_p)) {}

  string GetName() const override { return "HTTPFS-Curl"; }

  unique_ptr<HTTPResponse> SendRequest(BaseRequest& request, unique_ptr<HTTPClient>&) override {
    SeenRequest seen;
    seen.url = request.url;
    seen.range = request.headers.HasHeader("Range") ? request.headers.GetHeaderValue("Range") : "";
    seen.authorization =
        request.headers.HasHeader("Authorization") ? request.headers.GetHeaderValue("Authorization") : "";
    seen.timeout = request.params.timeout;
    seen.retries = request.params.retries;
    seen.keep_alive = request.params.keep_alive;
    idx_t attempt;
    {
      std::lock_guard<std::mutex> guard(lock);
      attempt = requests.size();
      requests.push_back(seen);
    }
    auto script = handler(attempt, seen);
    if (script.throw_std) {
      throw IOException("scripted failure with \"quotes\"");
    }
    if (script.throw_internal) {
      throw InternalException("scripted engine fault");
    }
    if (script.throw_other) {
      throw 42;
    }
    if (script.null_response) {
      return nullptr;
    }
    auto& get = request.Cast<GetRequestInfo>();
    for (auto& replay : script.replays) {
      if (auto refused =
              PlayReplay(get, request.url, replay.status, replay.headers, replay.body, replay.deliver, replay.chunk,
                         (replay.status < 400 || replay.streams_error_body) && !replay.buffer_body)) {
        return refused;
      }
    }
    if (script.status == 0) {
      return MakeTransportErrorResponse(request.url, "Connection reset by peer");
    }
    auto response = MakeFakeResponse(request.url, script.status, script.headers);
    if (get.response_handler && !script.no_handler && !get.response_handler(*response)) {
      response->request_error = "Canceled";
      return response;
    }
    if (script.buffer_body) {
      response->body = script.body;
    } else {
      StreamBodyTo(get, script.body, script.deliver, script.chunk, script.after_piece);
    }
    if (!script.request_error.empty()) {
      response->request_error = script.request_error;
      response->success = false;
    }
    return response;
  }

  duckdb::vector<SeenRequest> Requests() {
    std::lock_guard<std::mutex> guard(lock);
    return requests;
  }

 private:
  Handler handler;
  std::mutex lock;
  duckdb::vector<SeenRequest> requests;
};

shared_ptr<ScriptedHttpUtil> InstallScripted(FedTestDB& t, ScriptedHttpUtil::Handler handler) {
  auto util = make_shared_ptr<ScriptedHttpUtil>(std::move(handler));
  DBConfig::GetConfig(t.Instance()).SetHTTPUtil(util);
  return util;
}

idx_t RangeStart(const SeenRequest& request) { return RangeOffset(request.range); }

Script Truncated(const string& body, idx_t cut, idx_t chunk = 0) {
  Script s;
  s.headers = {{"Content-Length", std::to_string(body.size())}};
  s.body = body;
  s.deliver = cut;
  s.chunk = chunk;
  s.request_error = "Connection reset by peer";
  return s;
}

Script Throttled() {
  Script s;
  s.status = 429;
  s.body = "Rate exceeded";
  s.headers = {{"Content-Length", std::to_string(s.body.size())}};
  return s;
}

Script Whole(const string& body) {
  Script s;
  s.headers = {{"Content-Length", std::to_string(body.size())}};
  s.body = body;
  return s;
}

constexpr const char* INTERNAL_ERROR_SERVICE = "INTERNAL_ERROR_SERVICE";

string ServiceFaultBody(const string& code) {
  return "[ErrorCode: " + code + "] mock: the service failed while streaming the query";
}

Script ServiceFault(int status, const string& body) {
  Script s;
  s.status = status;
  s.body = body;
  s.headers = {{"Content-Length", std::to_string(body.size())}};
  return s;
}

string HttpDate(std::time_t when) {
  std::ostringstream out;
  out.imbue(std::locale::classic());
  out << std::put_time(std::gmtime(&when), "%a, %d %b %Y %H:%M:%S GMT");
  return out.str();
}

Script Oversized(int status) {
  Script s;
  s.status = status;
  s.body = "rate exceeded: " + string(9000, 'z');
  s.headers = {{"Content-Length", std::to_string(s.body.size())}};
  s.request_error = "Canceled";
  return s;
}

Script Partial(const string& body, idx_t offset, const string& content_range, idx_t chunk = 0) {
  Script s;
  s.status = 206;
  s.headers = {{"Content-Length", std::to_string(body.size() - offset)}, {"Content-Range", content_range}};
  s.body = body.substr(offset);
  s.chunk = chunk;
  return s;
}

class RefusingTransportLogStorage : public LogStorage {
 public:
  explicit RefusingTransportLogStorage(string prefix_p) : prefix(std::move(prefix_p)) {}

  const string GetStorageName() override { return "fedtest_refusing_transport"; }

  void WriteLogEntry(timestamp_t, LogLevel, const string& type, const string& message,
                     const RegisteredLoggingContext&) override {
    if (type == "athena.transport" && StringUtil::StartsWith(message, prefix)) {
      refused_writes++;
      throw IOException("fedtest: transport log storage refused the write");
    }
  }

  void WriteLogEntries(DataChunk&, const RegisteredLoggingContext&) override {}

  void FlushAll() override {}

  void Flush(LoggingTargetTable) override {}

  bool IsEnabled(LoggingTargetTable) override { return true; }

  std::atomic<idx_t> refused_writes{0};

 private:
  const string prefix;
};

shared_ptr<RefusingTransportLogStorage> RefuseTransportLogs(FedTestDB& t, const string& prefix,
                                                            const string& level = "debug") {
  auto refusing = make_shared_ptr<RefusingTransportLogStorage>(prefix);
  shared_ptr<LogStorage> registered = refusing;
  Check(t.Instance().GetLogManager().RegisterLogStorage("fedtest_refusing_transport", registered),
        "the refusing transport storage registers");
  TransportLogging(t, level);
  t.Query("SET logging_storage = 'fedtest_refusing_transport'");
  return refusing;
}

}

FED_TEST(GetStreamContentLengthComplete) {
  FedTestDB t;
  const auto body = Pattern(1000);
  t.http->SetHandler([&](const RecordedRequest&) { return Body(body, {{"Content-Length", "1000"}}, 200, 128); });
  FederationHttpStream stream(t.Context(), MakeRequest(t), QUEUE_BYTES);
  stream.Start();
  CheckEq(ReadAll(stream), body, "body delivered in pieces arrives intact");
  CheckNoThrow([&] { stream.VerifyComplete(); }, "Content-Length matched");
  Check(stream.BytesRead() == 1000, "bytes read");
  auto requests = t.http->Requests();
  Check(requests.size() == 1, "one GET");
  if (!requests.empty()) {
    Check(requests[0].type == RequestType::GET_REQUEST, "it is a GET");
    CheckEq(requests[0].url, RESULT_URL, "to the signed url");
    CheckEq(requests[0].Header("Authorization"), "AWS4-HMAC-SHA256 test", "signed headers passed through");
    CheckEq(requests[0].Header("Range"), "", "no Range on the first attempt");
  }
}

FED_TEST(GetStreamBodyShorterThanContentLength) {
  FedTestDB t;
  t.http->SetHandler([](const RecordedRequest&) { return Body(Pattern(10), {{"Content-Length", "100"}}); });
  auto error = RunGet(t);
  Check(Contains(error, "the source at athena result stream declared 100 bytes in its Content-Length but 10 arrived"),
        "short body refused: " + error);
}

FED_TEST(GetStreamShortBodyReportedAtVerify) {
  HeldGet held(Body(Pattern(10), {{"Content-Length", "100"}}), 10, MakeRequest());
  string buf(10, '\0');
  Check(held.stream->Read(&buf[0], 10) == 10, "every delivered byte is read while the source holds");
  held.gate.Release();
  CheckThrows([&] { held.stream->VerifyComplete(); }, "declared 100 bytes in its Content-Length but 10 arrived",
              "a reader that consumed every delivered byte still learns the body was short");
}

FED_TEST(GetStreamWithoutUsableContentLength) {
  FedTestDB t;
  struct Case {
    duckdb::vector<std::pair<string, string>> headers;
    bool chunked;
  };
  duckdb::vector<Case> cases = {
      {{}, false},
      {{{"Transfer-Encoding", "Chunked"}}, true},
      {{{"Content-Length", "many"}}, false},
      {{{"Content-Length", "10x"}}, false},
  };
  for (auto& c : cases) {
    t.http->SetHandler([&](const RecordedRequest&) { return Body(Pattern(10), c.headers); });
    auto error = RunGet(t);
    Check(Contains(error, "framed its response with no Content-Length this extension could read"),
          "no readable length refused: " + error);
    Check(Contains(error, "answering Transfer-Encoding chunked") == c.chunked,
          "chunked framing named only when chunked: " + error);
  }
}

FED_TEST(GetStreamNonSuccessQuotesBody) {
  FedTestDB t;
  t.http->SetHandler([](const RecordedRequest&) {
    return Body("query failed: AccessDenied: signature expired\n", {{"Content-Length", "46"}}, 403);
  });
  auto error = RunGet(t);
  CheckEq(error,
          "Athena request: the source at athena result stream answered HTTP 403: AccessDenied: signature expired",
          "error body quoted with the label and status");

  t.http->ClearRequests();
  t.http->SetHandler([](const RecordedRequest&) { return Body("", {}, 500); });
  error = RunGet(t);
  CheckEq(error,
          "Athena request: the source at athena result stream answered HTTP 500 with no diagnostic body. The read was "
          "replayed " +
              std::to_string(FederationHttpStream::SIGNED_GET_THROTTLE_REPLAYS) +
              " times and the source kept failing, so it was abandoned.",
          "empty error body reported as such, after the bounded replays a zero-byte 5xx gets");
  Check(t.http->Requests().size() == 1 + FederationHttpStream::SIGNED_GET_THROTTLE_REPLAYS,
        "a zero-byte 500 that persists is replayed exactly the bounded number of times, got " +
            std::to_string(t.http->Requests().size()));
}

FED_TEST(GetStreamNonSuccessDiagnosticIsSanitised) {
  FedTestDB t;
  t.http->SetHandler([](const RecordedRequest&) {
    return Body("\r\n\t query failed: Binder Error: col\x01x\x7f not found\nLINE 3: SELECT col FROM t\n           ^\n",
                {}, 500);
  });
  CheckEq(RunGet(t),
          "Athena request: the source at athena result stream answered HTTP 500: Binder Error: col?x? not found",
          "framing stripped, control characters neutralised, caret block dropped");

  t.http->SetHandler([](const RecordedRequest&) {
    return Body("error: constraint on PIPELINE 2: column LINE x: kept LINE 12", {}, 409);
  });
  Check(Contains(RunGet(t), "answered HTTP 409: constraint on PIPELINE 2: column LINE x: kept LINE 12"),
        "only a real `LINE <n>:` block is dropped");

  t.http->SetHandler(
      [](const RecordedRequest&) { return Body("query failed:Parser Error: syntax   LINE 1: SEL", {}, 400); });
  auto error = RunGet(t);
  Check(StringUtil::EndsWith(error, "answered HTTP 400: Parser Error: syntax"),
        "colon-only prefix stripped and the message ends at the position block: " + error);
  Check(!Contains(error, "SEL") && !Contains(error, "LINE 1"), "the excerpt after LINE 1: is dropped: " + error);
}

FED_TEST(GetStreamUserInterruptDuringRead) {
  HeldGet held(Body(Pattern(100), {{"Content-Length", "100"}}), 10, MakeRequest());
  auto& stream = *held.stream;
  string buf(10, '\0');
  Check(stream.Read(&buf[0], 10) == 10, "the bytes the source sent are read");
  CheckNoThrow([&] { stream.RethrowInterrupt(); }, "RethrowInterrupt is quiet before any interrupt");
  held.t.Context().Interrupt();
  CheckThrows([&] { stream.Read(&buf[0], 10); }, "Interrupted", "an interrupt ends a blocked read");
  Check(stream.WasInterrupted(), "the stream remembers it was interrupted");
  CheckThrows([&] { stream.RethrowInterrupt(); }, "Interrupted", "RethrowInterrupt rethrows the user interrupt");
  CheckThrows([&] { stream.ThrowIfInterrupted(); }, "Interrupted", "ThrowIfInterrupted sees it too");
  held.t.Context().ClearInterrupt();
  CheckNoThrow([&] { stream.ThrowIfInterrupted(); }, "cleared interrupt no longer throws");
}

FED_TEST(GetStreamDeadlineDuringVerify) {
  HeldGet held(Body(Pattern(20), {{"Content-Length", "20"}}), 10, MakeRequest());
  held.t.Context().query_deadline = optional_idx(0);
  CheckThrows([&] { held.stream->VerifyComplete(); }, "Query exceeded maximum execution time",
              "a passed deadline ends the completion wait");
  held.t.Context().query_deadline = optional_idx();
  CheckThrows([&] { held.stream->RethrowInterrupt(); }, "Query exceeded maximum execution time",
              "the deadline kind is remembered");
}

FED_TEST(GetStreamTransportErrorBeforeAnyByte) {
  FedTestDB t;
  t.http->SetHandler([](const RecordedRequest&) { return FakeResponse::TransportError("Couldn't connect"); });
  auto error = RunGet(t);
  Check(Contains(error, "stopped mid-stream after 0 bytes with Couldn't connect"),
        "transport error with nothing received is not resumed: " + error);
  Check(t.http->Requests().size() == 1, "no reopen when not a byte arrived");
}

FED_TEST(GetStreamAbortBeforeStart) {
  FedTestDB t;
  t.http->SetHandler([](const RecordedRequest&) { return Body("x", {{"Content-Length", "1"}}); });
  FederationHttpStream stream(t.Context(), MakeRequest(t), QUEUE_BYTES);
  stream.Abort();
  stream.Start();
  CheckEq(ReadAll(stream), "", "aborted stream reads nothing");
  CheckNoThrow([&] { stream.VerifyComplete(); }, "and completes quietly");
  Check(t.http->Requests().empty(), "no request was sent");
}

FED_TEST(GetStreamRequestParameters) {
  FedTestDB t;
  auto util = InstallScripted(t, [](idx_t, const SeenRequest&) {
    Script s;
    s.headers = {{"Content-Length", "3"}};
    s.body = "abc";
    return s;
  });
  t.Query("SET athena_stream_stall_seconds=5");
  string body;
  CheckEq(RunGet(t, &body), "(no error)", "stream succeeds");
  CheckEq(body, "abc", "body read");
  t.Query("SET athena_stream_stall_seconds=0");
  CheckEq(RunGet(t), "(no error)", "stream succeeds with the stall guard off");
  auto requests = util->Requests();
  Check(requests.size() == 2, "two requests");
  if (requests.size() == 2) {
    Check(requests[0].timeout == 5 + FederationHttpStream::SIGNED_GET_SOCKET_MARGIN_SECONDS,
          "socket timeout is the stall guard plus the margin");
    Check(requests[0].retries == 0,
          "core's retries stay 0 because a core re-send after queued bytes would append a second body to the stream; "
          "the transport "
          "replays status-only throttles itself");
    Check(!requests[0].keep_alive, "keep-alive disabled");
    Check(requests[1].timeout == FederationHttpStream::DEFAULT_SOCKET_READ_TIMEOUT_SECONDS,
          "default socket timeout when the guard is off");
  }
}

FED_TEST(GetStreamResumesWithRange) {
  FedTestDB t;
  const auto body = Pattern(100);
  auto util = InstallScripted(t, [&](idx_t attempt, const SeenRequest& request) {
    if (attempt == 0) {
      return Truncated(body, 40, 10);
    }
    return Partial(body, RangeStart(request), "bytes 40-99/100", 10);
  });
  TransportLogging(t);
  FederationHttpStream stream(t.Context(), MakeRequest(t), 40);

  stream.Start();
  CheckEq(ReadAll(stream, 30), body, "resumed body is the whole result, without duplicated bytes");
  CheckNoThrow([&] { stream.VerifyComplete(); }, "resumed stream verifies against the first Content-Length");
  t.Query("SET enable_logging = false");
  Check(TransportLogLines(t, "[fedstream] reopening at byte 40 of 100 (resume 1)").size() == 1,
        "the reopen is traced into duckdb_logs");
  auto requests = util->Requests();
  Check(requests.size() == 2, "one reopen");
  if (requests.size() == 2) {
    CheckEq(requests[0].range, "", "first attempt asks for everything");
    CheckEq(requests[1].range, "bytes=40-", "reopen asks from the byte it stopped at");
    CheckEq(requests[1].authorization, "AWS4-HMAC-SHA256 test", "reopen keeps the original signature");
  }
}

FED_TEST(GetStreamRecoversAgainAfterDeliveringMoreBytes) {
  FedTestDB t;
  const auto body = Pattern(100);
  auto util = InstallScripted(t, [&](idx_t attempt, const SeenRequest& request) {
    if (attempt == 0 || attempt == 2) {
      Script failure;
      failure.status = 403;
      failure.body = "ExpiredToken";
      failure.buffer_body = true;
      return failure;
    }
    if (attempt == 1) {
      return Truncated(body, 40);
    }
    return Partial(body, RangeStart(request), "bytes 40-99/100");
  });
  std::atomic<int> recoveries{0};
  auto request = MakeRequest(t);
  request.recover = [&](const FederationHttpResult&) {
    recoveries++;
    return true;
  };
  FederationHttpStream stream(t.Context(), std::move(request), 40);
  stream.Start();
  CheckEq(ReadAll(stream, 30), body, "a second recovery preserves every byte of the resumed result");
  CheckNoThrow([&] { stream.VerifyComplete(); }, "the twice-recovered stream is complete");
  Check(recoveries == 2, "byte progress permits another credential recovery");
  const auto requests = util->Requests();
  Check(requests.size() == 4, "two refusals and two body deliveries complete the stream");
  if (requests.size() == 4) {
    CheckEq(requests[0].range, "", "the initial refusal requests the full body");
    CheckEq(requests[1].range, "", "the first recovered request starts at byte zero");
    CheckEq(requests[2].range, "bytes=40-", "the next refusal occurs at the delivered offset");
    CheckEq(requests[3].range, "bytes=40-", "the second recovered request preserves that offset");
  }
}

FED_TEST(GetStreamDoesNotRecoverTwiceWithoutByteProgress) {
  FedTestDB t;
  auto util = InstallScripted(t, [](idx_t, const SeenRequest&) {
    Script failure;
    failure.status = 403;
    failure.body = "ExpiredToken";
    failure.buffer_body = true;
    return failure;
  });
  std::atomic<int> recoveries{0};
  auto request = MakeRequest(t);
  request.recover = [&](const FederationHttpResult&) {
    recoveries++;
    return true;
  };
  FederationHttpStream stream(t.Context(), std::move(request), QUEUE_BYTES);
  stream.Start();
  string error;
  try {
    ReadAll(stream);
    stream.VerifyComplete();
  } catch (std::exception& ex) {
    error = ErrorData(ex).RawMessage();
  }
  Check(Contains(error, "403"), "a repeated refusal without progress terminates the stream: " + error);
  Check(recoveries == 1, "recovery is attempted only once without byte progress");
  Check(util->Requests().size() == 2, "the original request has only one recovery attempt");
}

FED_TEST(GetStreamResumeContentRangeVariantsAccepted) {
  const auto body = Pattern(100);
  for (auto range : {"bytes 40-99/*", "bytes=40-99"}) {
    FedTestDB t;
    const string content_range = range;
    InstallScripted(t, [&](idx_t attempt, const SeenRequest& request) {
      if (attempt == 0) {
        return Truncated(body, 40);
      }
      return Partial(body, RangeStart(request), content_range);
    });
    string got;
    CheckEq(RunGet(t, &got), "(no error)", "Content-Range without a total accepted: " + content_range);
    CheckEq(got, body, "and the body is whole: " + content_range);
  }
}

FED_TEST(GetStreamResumeRefused) {
  const auto body = Pattern(100);
  struct Case {
    int status;
    string content_range;
    string want;
  };
  duckdb::vector<Case> cases = {
      {200, "", "answered with HTTP 200 and Content-Range 'absent'"},
      {206, "bytes 0-99/100", "answered with HTTP 206 and Content-Range '0'"},
      {206, "items 40-99/100", "answered with HTTP 206 and Content-Range 'absent'"},
      {206, "bytes x-99/100", "answered with HTTP 206 and Content-Range 'absent'"},
      {206, "bytes 99999999999999999999999-99/100", "answered with HTTP 206 and Content-Range 'absent'"},
  };
  for (auto& c : cases) {
    FedTestDB t;
    auto util = InstallScripted(t, [&](idx_t attempt, const SeenRequest&) {
      if (attempt == 0) {
        return Truncated(body, 40);
      }
      Script s;
      s.status = c.status;
      s.headers = {{"Content-Length", "100"}};
      if (!c.content_range.empty()) {
        s.headers.emplace_back("Content-Range", c.content_range);
      }
      s.body = body;
      return s;
    });
    string got;
    auto error = RunGet(t, &got);
    Check(Contains(error,
                   "stopped mid-stream after 40 of 100 bytes, and the request to carry on from byte 40 "
                   "was " +
                       c.want),
          "refused range reported for [" + c.content_range + "]: " + error);
    Check(util->Requests().size() == 2, "no further reopen after a refusal");
  }
}

FED_TEST(GetStreamBarrenResumesAbandoned) {
  FedTestDB t;
  const auto body = Pattern(100);
  auto util = InstallScripted(t, [&](idx_t attempt, const SeenRequest& request) {
    if (attempt == 0) {
      return Truncated(body, 40);
    }
    auto s = Partial(body, RangeStart(request), "bytes 40-99/100");
    s.deliver = 0;
    s.request_error = "Operation timed out";
    return s;
  });
  auto error = RunGet(t);
  Check(Contains(error, "stopped mid-stream after 40 bytes with Operation timed out"), "last break named: " + error);
  Check(Contains(error, "reopened from byte 40 4 times running and the source delivered nothing further"),
        "barren reopens abandoned: " + error);
  Check(Contains(error, "so the result is incomplete. The read was reopened from byte 40"),
        "the abandonment sentence follows a period: " + error);
  Check(util->Requests().size() == 1 + FederationHttpStream::MAX_BARREN_RESUMES + 1, "attempts bounded");
}

FED_TEST(GetStreamRedirectIsTerminal) {
  FedTestDB t;
  t.http->SetHandler([](const RecordedRequest& request) {
    if (Contains(request.url, "elsewhere.example")) {
      return Body("ok", {{"Content-Length", "2"}});
    }
    return Body("moved", {{"Location", "https://elsewhere.example/stolen"}}, 302);
  });
  string body;
  auto error = RunGet(t, &body);
  Check(Contains(error, "302"), "a 302 fails the stream: " + error);
  Check(body.empty(), "nothing from the Location reached the reader: " + body);
  auto requests = t.http->Requests();
  Check(requests.size() == 1, "one request, no second one to the Location: " + std::to_string(requests.size()));
  for (auto& request : requests) {
    Check(!Contains(request.url, "elsewhere.example"), "the Location is never requested: " + request.url);
  }
}

FED_TEST(GetStreamDetachesLogger) {
  FedTestDB t;
  t.http->SetHandler([](const RecordedRequest&) { return Body("ok", {{"Content-Length", "2"}}); });
  auto error = RunGet(t);
  Check(Contains(error, "no error"), "the signed GET completes: " + error);
  auto requests = t.http->Requests();
  Check(!requests.empty() && !requests[0].has_logger, "core's HTTP logger is detached on the signed-GET stream");
}

FED_TEST(GetStreamEmitsOneRedactedTrace) {
  FedTestDB t;
  const auto body = Pattern(256);
  t.http->SetHandler([&](const RecordedRequest&) {
    return Body(body, {{"Content-Length", "256"}, {"x-amzn-RequestId", "REQ-STREAM-1"}}, 200, 64);
  });
  t.Query("CALL enable_logging('athena', level := 'debug')");
  const auto run = RunGetCapturingStderr(t);
  t.Query("SET enable_logging = false");
  CheckEq(run.body, body, "streamed body arrives intact");
  CheckEq(run.outcome, "(no error)", "stream completes");
  if (!SkipWithoutStderr(run.capturing, "GetStreamEmitsOneRedactedTrace")) {
    Check(run.on_stderr.find("[fed") == string::npos, "no transport entry reaches stderr: " + run.on_stderr);
  }

  auto requests = t.http->Requests();
  Check(!requests.empty() && !requests[0].has_logger, "core's HTTP logger is detached on the streaming GET");
  Check(TransportLogLines(t, "[fedstream]").empty(), "the general log category does not enable transport statistics");
  auto traces = t.Rows("SELECT message FROM duckdb_logs WHERE type = 'athena'");
  Check(traces.size() == 1, "exactly one redacted trace line, got " + std::to_string(traces.size()));
  if (!traces.empty()) {
    Check(Contains(traces[0], "GET https://athena.us-east-1.amazonaws.com/result-stream?<redacted>"),
          "method and URL logged with the query stripped: " + traces[0]);
    Check(!Contains(traces[0], "id=1"), "the URL query string is not logged: " + traces[0]);
    Check(Contains(traces[0], "Authorization=<redacted>"), "the signed Authorization value is redacted: " + traces[0]);
    Check(!Contains(traces[0], "AWS4-HMAC-SHA256 test"), "the signature is absent from the trace: " + traces[0]);
    Check(Contains(traces[0], "request-id=REQ-STREAM-1"), "the x-amzn-RequestId is carried: " + traces[0]);
    Check(Contains(traces[0], "X-Amz-Date=20260101T000000Z"), "a non-secret header is kept: " + traces[0]);
  }
}

FED_TEST(GetStreamDebugTraceLandsInDuckdbLogs) {
  FedTestDB t;
  const auto body = Pattern(256);
  t.http->SetHandler([&](const RecordedRequest&) { return Body(body, {{"Content-Length", "256"}}, 200, 64); });
  TransportLogging(t, "trace");
  const auto run = RunGetCapturingStderr(t);
  CheckEq(run.body, body, "the body arrives intact with the trace on");
  CheckEq(run.outcome, "(no error)", "the traced stream completes");
  if (!SkipWithoutStderr(run.capturing, "GetStreamDebugTraceLandsInDuckdbLogs")) {
    Check(run.on_stderr.find("[fed") == string::npos, "no trace line reaches stderr: " + run.on_stderr);
  }
  t.Query("SET enable_logging = false");
  auto done = TransportLogLines(t, "[fedstream] signed GET done");
  Check(done.size() == 1, "one signed GET done entry, got " + std::to_string(done.size()));
  if (!done.empty()) {
    CheckEq(done[0],
            "[fedstream] signed GET done offset=0 res=1 status=200 content_length=256 range_start=-1 received=256",
            "the entry carries the request's figures");
  }
  Check(!TransportLogLines(t, "[fedstream] read req=").empty(), "every read leaves an entry");
  auto closing = TransportLogLines(t, "[fedstream] closing: ");
  Check(closing.size() == 1, "one closing entry, got " + std::to_string(closing.size()));
  if (!closing.empty()) {
    Check(Contains(closing[0], "bytes_read=256 ") && Contains(closing[0], " resumes=0"),
          "the closing entry carries the stream's figures: " + closing[0]);
  }
  CheckEq(
      t.Scalar(
          "SELECT count(*) FROM duckdb_logs WHERE type = 'athena.transport' AND log_level NOT IN ('DEBUG', 'TRACE')"),
      "0", "transport entries use only DEBUG and TRACE");
}

FED_TEST(GetStreamLogStorageFailuresPreserveDelivery) {
  const auto body = Pattern(100);
  for (const auto* prefix :
       {"[fedstream] signed GET done", "[fedstream] reopening", "[fedstream] replaying", "[fedstream] read req="}) {
    FedTestDB t;
    auto refusing = RefuseTransportLogs(t, prefix, Contains(prefix, "read req=") ? "trace" : "debug");
    auto util = InstallScripted(t, [&](idx_t attempt, const SeenRequest& request) {
      if (attempt == 0) {
        return Truncated(body, 40);
      }
      if (attempt == 1) {
        return Throttled();
      }
      return Partial(body, RangeStart(request), "bytes 40-99/100");
    });
    const auto run = RunGetCapturingStderr(t);
    t.Query("SET logging_storage = 'memory'");
    CheckEq(run.outcome, "(no error)", string(prefix) + ": refused logs do not fail the stream");
    CheckEq(run.body, body, string(prefix) + ": every byte arrives exactly once");
    Check(refusing->refused_writes > 0, string(prefix) + ": the active stream reached the refusing storage");
    Check(util->Requests().size() == 3, string(prefix) + ": resuming and throttle replay still complete");
    if (!SkipWithoutStderr(run.capturing, "GetStreamLogStorageFailuresPreserveDelivery")) {
      Check(run.on_stderr.empty(), string(prefix) + ": a storage failure has no stderr fallback");
    }
  }
}

FED_TEST(GetStreamLogStorageFailuresPreserveSourceErrors) {
  FedTestDB t;
  auto refusing = RefuseTransportLogs(t, "[fedstream]");
  t.http->SetHandler([](const RecordedRequest&) { return Body(Pattern(10), {{"Content-Length", "100"}}); });
  Check(Contains(RunGet(t), "declared 100 bytes in its Content-Length but 10 arrived"),
        "a refused completion log does not hide an incomplete result");
  t.http->SetHandler([](const RecordedRequest&) { return Body("source failure", {}, 500); });
  CheckEq(RunGet(t), "Athena request: the source at athena result stream answered HTTP 500: source failure",
          "a refused completion log does not replace the source's error");
  InstallScripted(t, [](idx_t, const SeenRequest&) {
    Script s;
    s.throw_internal = true;
    return s;
  });
  ExceptionType type = ExceptionType::INVALID;
  CheckEq(RunGet(t, nullptr, QUEUE_BYTES, &type), "scripted engine fault",
          "a provider exception still propagates with refusing log storage");
  Check(type == ExceptionType::INTERNAL, "a provider engine fault retains its class");
  Check(refusing->refused_writes >= 2, "the failure paths reached the refusing storage");
  t.Query("SET logging_storage = 'memory'");
}

FED_TEST(GetStreamDebugTraceNeedsDebugLogging) {
  FedTestDB t;
  const auto body = Pattern(64);
  t.http->SetHandler([&](const RecordedRequest&) { return Body(body, {{"Content-Length", "64"}}); });
  string logging_off;
  string rows_logging_off;
  string logging_info;
  string rows_logging_info;
  bool capturing = false;
  const auto on_stderr = CaptureStderr(
      [&] {
        logging_off = RunGet(t);
        rows_logging_off = t.Scalar("SELECT count(*) FROM duckdb_logs WHERE type = 'athena.transport'");
        t.Query("SET enable_logging = true");
        t.Query("SET logging_level = 'info'");
        logging_info = RunGet(t);
        t.Query("SET enable_logging = false");
        rows_logging_info = t.Scalar("SELECT count(*) FROM duckdb_logs WHERE type = 'athena.transport'");
      },
      capturing);
  CheckEq(logging_off, "(no error)", "the stream completes with logging off");
  CheckEq(rows_logging_off, "0", "logging off writes no transport entries");
  CheckEq(logging_info, "(no error)", "the stream completes with logging below debug");
  CheckEq(rows_logging_info, "0", "a log level above debug drops the transport trace");
  if (!SkipWithoutStderr(capturing, "GetStreamDebugTraceNeedsDebugLogging")) {
    Check(on_stderr.find("[fed") == string::npos,
          "logging off or below debug writes no transport entry to stderr: " + on_stderr);
  }
}

FED_TEST(GetStreamThrottleReplayIsTracedAtTrace) {
  FedTestDB t;
  const auto body = Pattern(100);
  InstallScripted(t, [&](idx_t attempt, const SeenRequest&) {
    if (attempt == 0) {
      return Throttled();
    }
    Script s;
    s.headers = {{"Content-Length", "100"}};
    s.body = body;
    return s;
  });
  TransportLogging(t, "trace");
  CheckEq(RunGet(t), "(no error)", "the replayed request completes with the trace on");
  t.Query("SET enable_logging = false");
  auto replays = TransportLogLines(t, "[fedstream] replaying a throttled read at byte 0 in ");
  Check(replays.size() == 1, "one replay entry, got " + std::to_string(replays.size()));
  Check(!replays.empty() &&
            Contains(replays[0], " ms (HTTP 429, replay 1 of " +
                                     std::to_string(FederationHttpStream::SIGNED_GET_THROTTLE_REPLAYS) + ")"),
        "the entry names the status and the replay count: " + (replays.empty() ? string() : replays[0]));
}

FED_TEST(GetStreamNativeLoggingSeparatesDebugAndTrace) {
  for (const string level : {"debug", "trace"}) {
    FedTestDB t;
    t.http->SetHandler([](const RecordedRequest&) { return Body("payload", {{"Content-Length", "7"}}); });
    TransportLogging(t, level);
    CheckEq(RunGet(t), "(no error)", "the stream succeeds with scoped transport logging");
    t.Query("SET enable_logging = false");
    Check(TransportLogLines(t, "[fedstream] closing: ").size() == 1, "DEBUG includes the closing summary");
    const auto reads = TransportLogLines(t, "[fedstream] read req=");
    Check(level == "trace" ? !reads.empty() : reads.empty(), "only TRACE includes per-read entries");
    CheckEq(t.Scalar("SELECT count(*) FROM duckdb_logs WHERE type <> 'athena.transport'"), "0",
            "transport logging does not enable the general, query or HTTP log types");
    CheckEq(t.Scalar("SELECT count(*) FROM duckdb_logs WHERE starts_with(message, '[fedstream] read req=') "
                     "AND log_level <> 'TRACE'"),
            "0", "every per-read entry is TRACE");
    CheckEq(t.Scalar("SELECT count(*) FROM duckdb_logs WHERE NOT starts_with(message, '[fedstream] read req=') "
                     "AND log_level <> 'DEBUG'"),
            "0", "request and closing summaries stay at DEBUG");
  }
}

FED_TEST(GetStreamTransportLogsExcludeRequestAndResponsePayloads) {
  for (const string level : {"debug", "trace"}) {
    for (const int status : {200, 400}) {
      FedTestDB t;
      const string private_data = "PRIVATE_RESULT_5279";
      t.http->SetHandler([&](const RecordedRequest&) {
        return Body(private_data,
                    {{"Content-Length", std::to_string(private_data.size())},
                     {"x-amzn-RequestId", "PRIVATE_REQUEST_ID_5279"},
                     {"Set-Cookie", "PRIVATE_COOKIE_5279"}},
                    status);
      });
      TransportLogging(t, level);
      string outcome;
      bool capturing = false;
      const auto stderr_text = CaptureStderr(
          [&] {
            auto request = MakeRequest(t);
            request.url =
                "https://PRIVATE_USER_5279:PRIVATE_PASSWORD_5279@athena.us-east-1.amazonaws.com/"
                "PRIVATE_OBJECT_5279?X-Amz-Signature=PRIVATE_SIGNATURE_5279&X-Amz-Security-Token=PRIVATE_TOKEN_5279";
            request.params = UnpinnedParams(t.Context(), request.url);
            request.label = "SELECT 'PRIVATE_SQL_LITERAL_5279'";
            request.headers.emplace_back("X-Amz-Security-Token", "PRIVATE_TOKEN_5279");
            request.headers.emplace_back("X-Custom", "PRIVATE_HEADER_5279");
            request.headers.emplace_back("Authorization", "PRIVATE_CREDENTIAL_5279");
            FederationHttpStream stream(t.Context(), std::move(request), QUEUE_BYTES);
            stream.Start();
            try {
              const auto received = ReadAll(stream);
              stream.VerifyComplete();
              outcome = received;
            } catch (std::exception& ex) {
              outcome = ex.what();
            }
          },
          capturing);
      t.Query("SET enable_logging = false");
      Check(status == 200 ? outcome == private_data : Contains(outcome, private_data),
            "the payload reaches its caller, including the service error, independently of diagnostics");
      const auto rows = t.Rows("SELECT type, message FROM duckdb_logs");
      Check(!rows.empty(), "the privacy check has transport log entries to inspect");
      for (const auto& row : rows) {
        Check(row.find("athena.transport|[fedstream] ") == 0, "only transport statistics were collected");
        Check(!Contains(row, "PRIVATE_") && !Contains(row, "https://") && !Contains(row, "SELECT") &&
                  !Contains(row, "Authorization") && !Contains(row, "headers:"),
              "no request, response, credential, URL, header or SQL payload in a transport entry");
      }
      if (!SkipWithoutStderr(capturing, "GetStreamTransportLogsExcludeRequestAndResponsePayloads")) {
        Check(stderr_text.empty(), "the transport emits no diagnostic payload on stderr");
      }
    }
  }
}

FED_TEST(GetStreamResumeCeiling) {
  FedTestDB t;
  const auto body = Pattern(1000);
  auto util = InstallScripted(t, [&](idx_t attempt, const SeenRequest& request) {
    if (attempt == 0) {
      return Truncated(body, 1);
    }
    const auto offset = RangeStart(request);
    auto s = Partial(body, offset, "bytes " + std::to_string(offset) + "-999/1000");
    s.deliver = 1;
    s.request_error = "Connection reset by peer";
    return s;
  });
  auto error = RunGet(t);
  Check(Contains(error, "had already been reopened " + std::to_string(FederationHttpStream::MAX_RESUMES) +
                            " times, the ceiling"),
        "resume ceiling: " + error);
  Check(util->Requests().size() == FederationHttpStream::MAX_RESUMES + 1, "attempts bounded by the ceiling");
}

FED_TEST(GetStreamReaderUsesTheDeadlineSnapshot) {
  FedTestDB t;
  const auto body = Pattern(100);
  auto util = InstallScripted(t, [&](idx_t attempt, const SeenRequest& request) {
    if (attempt == 0) {
      return Truncated(body, 40, 10);
    }
    return Partial(body, RangeStart(request), "bytes 40-99/100", 10);
  });
  t.Context().query_deadline = optional_idx(1);
  FederationHttpStream stream(t.Context(), MakeRequest(t), 40);
  t.Context().query_deadline = optional_idx();
  stream.Start();
  string error;
  try {
    ReadAll(stream);
  } catch (std::exception& ex) {
    error = ErrorData(ex).RawMessage();
  }
  Check(Contains(error, "Query exceeded maximum execution time"),
        "the deadline reaches the consumer with core's wording: " + error);
  Check(stream.WasInterrupted(), "the reader retained its construction-time deadline after the context cleared it");
  CheckThrows([&] { stream.RethrowInterrupt(); }, "Query exceeded maximum execution time",
              "recorded as a deadline interrupt");
  Check(util->Requests().size() == 1, "no reopen past the snapshot deadline");
}

FED_TEST(GetStreamAbortWhileWaitingToResume) {
  FedTestDB t;
  const auto body = Pattern(100);
  Gate waiting_to_resume, release;
  auto util = InstallScripted(t, [&](idx_t attempt, const SeenRequest& request) {
    if (attempt == 0) {
      auto s = Truncated(body, 40, 10);
      return s;
    }
    return Partial(body, RangeStart(request), "bytes 40-99/100");
  });
  FederationHttpStream stream(t.Context(), MakeRequest(t), 40);
  t.clock->on_wait = [&](TestClock::Duration) {
    waiting_to_resume.Release();
    Check(release.WaitFor(), "the parked reader was released");
  };
  stream.Start();

  Check(waiting_to_resume.WaitFor(), "the full queue parked the reader before its reopen");
  stream.Abort();
  release.Release();
  auto got = ReadAll(stream);
  Check(got.size() <= 40, "only first-attempt bytes are read after the abort");
  CheckNoThrow([&] { stream.VerifyComplete(); }, "an abort is not a truncated source");
  Check(util->Requests().size() == 1, "no reopen after the consumer gave up");
}

FED_TEST(GetStreamAbortDuringTransfer) {
  FedTestDB t;
  const auto body = Pattern(100);
  FederationHttpStream* target = nullptr;
  auto util = InstallScripted(t, [&](idx_t, const SeenRequest&) {
    auto s = Truncated(body, 100, 10);
    s.request_error = "Canceled";
    s.after_piece = [&] { target->Abort(); };
    return s;
  });
  FederationHttpStream stream(t.Context(), MakeRequest(t), QUEUE_BYTES);
  target = &stream;
  stream.Start();
  auto got = ReadAll(stream);
  Check(got.size() <= 10, "nothing past the abort is queued");
  CheckNoThrow([&] { stream.VerifyComplete(); }, "the consumer's own abort is not reported as truncation");
  Check(util->Requests().size() == 1, "no reopen after an abort");
}

FED_TEST(GetStreamVolumeBackstop) {
  FedTestDB t;
  t.Query("SET athena_max_fragment_bytes=20");
  auto util = InstallScripted(t, [](idx_t, const SeenRequest&) {
    auto s = Truncated(Pattern(40), 40, 10);
    s.request_error = "Canceled";
    return s;
  });
  auto error = RunGet(t);
  Check(Contains(error, "fragment exceeded 20 bytes from the source"), "backstop reported: " + error);
  Check(util->Requests().size() == 1, "backstop does not reopen");
}

FED_TEST(GetStreamBufferedErrorBody) {
  FedTestDB t;
  InstallScripted(t, [](idx_t, const SeenRequest&) {
    Script s;
    s.status = 403;
    s.body = "{\"Message\":\"Signature expired\"}";
    s.buffer_body = true;
    return s;
  });
  CheckEq(RunGet(t),
          "Athena request: the source at athena result stream answered HTTP 403: {\"Message\":\"Signature expired\"}",
          "buffered >=400 body quoted");

  FedTestDB big;
  InstallScripted(big, [](idx_t, const SeenRequest&) {
    Script s;
    s.status = 500;
    s.body = string(10000, 'z');
    s.buffer_body = true;
    return s;
  });
  auto error = RunGet(big);
  Check(Contains(error, "HTTP 500, body truncated at 8192 bytes"), "buffered body capped: " + error.substr(0, 120));
}

FED_TEST(GetStreamTraceOnMidStreamBreak) {
  FedTestDB t;
  const auto body = Pattern(100);
  InstallScripted(t, [&](idx_t attempt, const SeenRequest& request) {
    if (attempt == 0) {
      auto s = Truncated(body, 40, 10);
      s.headers.emplace_back("x-amzn-RequestId", "REQ-BREAK");
      return s;
    }
    return Partial(body, RangeStart(request), "bytes 40-99/100", 10);
  });
  DebugLogging(t);
  string got;
  CheckEq(RunGet(t, &got), "(no error)", "the stream resumes to completion");
  t.Query("SET enable_logging = false");

  auto traces = t.Rows("SELECT message FROM duckdb_logs WHERE type = 'athena'");
  Check(traces.size() == 1, "one trace line despite the resume, got " + std::to_string(traces.size()));
  if (!traces.empty()) {
    Check(Contains(traces[0], "200"), "the status is the 200 that arrived: " + traces[0]);
    Check(!Contains(traces[0], "no answer"), "a GET that was answered is not logged as no answer: " + traces[0]);
    Check(Contains(traces[0], "transfer ended"), "the mid-stream break is named: " + traces[0]);
    Check(Contains(traces[0], "request-id=REQ-BREAK"), "the request id survives a broken transfer: " + traces[0]);
  }
}

FED_TEST(GetStreamTraceOnReplayedThrottle) {
  FedTestDB t;
  const auto body = Pattern(100);
  InstallScripted(t, [&](idx_t attempt, const SeenRequest&) {
    if (attempt == 0) {
      auto s = Throttled();
      s.headers.emplace_back("x-amzn-RequestId", "REQ-THROTTLED");
      return s;
    }
    Script s;
    s.headers = {{"Content-Length", "100"}, {"x-amzn-RequestId", "REQ-REPLAYED"}};
    s.body = body;
    return s;
  });
  DebugLogging(t);
  CheckEq(RunGet(t), "(no error)", "the replayed first request completes");
  t.Query("SET enable_logging = false");

  auto traces = t.Rows("SELECT message FROM duckdb_logs WHERE type = 'athena' ORDER BY timestamp");
  Check(traces.size() == 2, "one redacted line per request sent, got " + std::to_string(traces.size()));
  if (traces.size() == 2) {
    Check(Contains(traces[0], "-> 429 Too Many Requests") && Contains(traces[0], "request-id=REQ-THROTTLED"),
          "the throttled request leaves its own line: " + traces[0]);
    Check(Contains(traces[1], "-> 200 OK") && Contains(traces[1], "request-id=REQ-REPLAYED"),
          "and the replay leaves the line that carries the outcome: " + traces[1]);
    for (auto& trace : traces) {
      Check(Contains(trace, "Authorization=<redacted>") && !Contains(trace, "AWS4-HMAC-SHA256 test"),
            "every line is redacted: " + trace);
    }
  }
}

FED_TEST(GetStreamTraceOnNoAnswer) {
  FedTestDB t;
  t.http->SetHandler([](const RecordedRequest&) { return FakeResponse::TransportError("Couldn't connect"); });
  DebugLogging(t);
  RunGet(t);
  t.Query("SET enable_logging = false");

  auto traces = t.Rows("SELECT message FROM duckdb_logs WHERE type = 'athena'");
  Check(traces.size() == 1, "one trace line on a no-answer GET, got " + std::to_string(traces.size()));
  if (!traces.empty()) {
    Check(Contains(traces[0], "no answer (Couldn't connect)"), "the transport error is named: " + traces[0]);
    Check(!Contains(traces[0], "request-id="), "no request id when nothing answered: " + traces[0]);
  }
}

FED_TEST(GetStreamThrottleReplayAtResumeRecovers) {
  FedTestDB t;
  const auto body = Pattern(100);
  auto util = InstallScripted(t, [&](idx_t attempt, const SeenRequest& request) {
    if (attempt == 0) {
      return Truncated(body, 40);
    }
    auto s = Partial(body, RangeStart(request), "bytes 40-99/100");
    s.replays.push_back(Throttled());
    return s;
  });
  string got;
  auto error = RunGet(t, &got);
  CheckEq(error, "(no error)", "a throttle replayed inside the resumed request recovers");
  CheckEq(got, body, "and the resumed body is whole, with no duplicated or dropped bytes");
  Check(util->Requests().size() == 2, "one reopen carried both the 429 and the 206");
}

FED_TEST(GetStreamPersistentThrottleAtResumeQuotesBody) {
  FedTestDB t;
  const auto body = Pattern(100);
  auto util = InstallScripted(t, [&](idx_t attempt, const SeenRequest&) {
    if (attempt == 0) {
      return Truncated(body, 40);
    }
    Script s;
    s.status = 429;
    s.body = "{\"Message\":\"Rate exceeded\"}";
    s.buffer_body = true;
    return s;
  });
  auto error = RunGet(t);
  Check(Contains(error, "HTTP 429") && Contains(error, "Rate exceeded"),
        "a persistent throttle at the resume offset quotes the service's own body: " + error);
  Check(!Contains(error, "rather than a 206"), "and is not reported as a refused range: " + error);
  Check(Contains(error, "replayed " + std::to_string(FederationHttpStream::SIGNED_GET_THROTTLE_REPLAYS) +
                            " times and the source kept throttling it"),
        "the error says the replays were spent: " + error);
  auto requests = util->Requests();
  Check(requests.size() == 2 + FederationHttpStream::SIGNED_GET_THROTTLE_REPLAYS,
        "the resume is replayed exactly the bounded number of times, got " + std::to_string(requests.size()));
  for (idx_t i = 1; i < requests.size(); i++) {
    CheckEq(requests[i].range, "bytes=40-", "every replay asks for the same byte again");
  }
}

FED_TEST(GetStreamStatusOnlyThrottleReplayed) {
  for (int status : {429, 503}) {
    FedTestDB t;
    const auto body = Pattern(100);
    auto util = InstallScripted(t, [&](idx_t attempt, const SeenRequest&) {
      if (attempt == 0) {
        auto s = Throttled();
        s.status = status;
        return s;
      }
      Script s;
      s.headers = {{"Content-Length", "100"}};
      s.body = body;
      return s;
    });
    string got;
    CheckEq(RunGet(t, &got), "(no error)",
            "a status-only HTTP " + std::to_string(status) + " on the first request is replayed by the transport");
    CheckEq(got, body, "and the replay delivers the whole body");
    auto requests = util->Requests();
    Check(requests.size() == 2, "one replay");
    if (requests.size() == 2) {
      CheckEq(requests[1].range, "", "the replay of the initial request carries no Range");
    }
  }
}

FED_TEST(GetStreamZeroByteServerErrorReplayed) {
  for (int status : {500, 502, 504}) {
    FedTestDB t;
    const auto body = Pattern(100);
    auto util = InstallScripted(t, [&](idx_t attempt, const SeenRequest&) {
      if (attempt == 0) {
        return ServiceFault(status, "");
      }
      return Whole(body);
    });
    string got;
    CheckEq(RunGet(t, &got), "(no error)",
            "a zero-byte HTTP " + std::to_string(status) + " on the first request is replayed by the transport");
    CheckEq(got, body, "and the replay delivers the whole body");
    auto requests = util->Requests();
    Check(requests.size() == 2, "one replay");
    if (requests.size() == 2) {
      CheckEq(requests[1].range, "", "the replay of the initial request carries no Range");
    }
  }
}

FED_TEST(GetStreamWhitespaceOnlyServerErrorReplayed) {
  FedTestDB t;
  const auto body = Pattern(100);
  auto util = InstallScripted(t, [&](idx_t attempt, const SeenRequest&) {
    if (attempt == 0) {
      return ServiceFault(500, "\r\n");
    }
    return Whole(body);
  });
  string got;
  CheckEq(RunGet(t, &got), "(no error)",
          "a 500 whose body is only whitespace counts as having no diagnostic body and is replayed");
  CheckEq(got, body, "and the replay delivers the whole body");
  Check(util->Requests().size() == 2, "one replay");
}

FED_TEST(GetStreamServiceFaultAtResumeReplayed) {
  FedTestDB t;
  const auto body = Pattern(100);
  auto util = InstallScripted(t, [&](idx_t attempt, const SeenRequest& request) {
    if (attempt == 0) {
      return Truncated(body, 40);
    }
    if (attempt == 1) {
      return ServiceFault(500, ServiceFaultBody(INTERNAL_ERROR_SERVICE));
    }
    return Partial(body, RangeStart(request), "bytes 40-99/100");
  });
  string got;
  CheckEq(RunGet(t, &got), "(no error)", "a 500 naming INTERNAL_ERROR_SERVICE at the resume offset is replayed");
  CheckEq(got, body, "and the stream completes whole");
  auto requests = util->Requests();
  Check(requests.size() == 3, "the cut, the 500 and its replay");
  if (requests.size() == 3) {
    CheckEq(requests[2].range, "bytes=40-", "the replay asks for the same byte again");
  }
}

FED_TEST(GetStreamInternalErrorServiceReplayed) {
  FedTestDB t;
  const auto body = Pattern(100);
  auto util = InstallScripted(t, [&](idx_t attempt, const SeenRequest&) {
    if (attempt == 0) {
      return ServiceFault(500, ServiceFaultBody(INTERNAL_ERROR_SERVICE));
    }
    return Whole(body);
  });
  string got;
  CheckEq(RunGet(t, &got), "(no error)", "a 500 whose body names INTERNAL_ERROR_SERVICE is replayed by the transport");
  CheckEq(got, body, "and the replay delivers the whole body");
  Check(util->Requests().size() == 2, "one replay");
}

FED_TEST(GetStreamOtherServerErrorBodyFailsAtOnce) {
  FedTestDB t;
  auto util = InstallScripted(
      t, [](idx_t, const SeenRequest&) { return ServiceFault(500, "query failed: Binder Error: col not found"); });
  CheckEq(RunGet(t),
          "Athena request: the source at athena result stream answered HTTP 500: Binder Error: col not found",
          "a 500 carrying any other diagnostic fails with it, as before");
  Check(util->Requests().size() == 1, "and is not replayed");
}

FED_TEST(GetStreamServiceFaultReplayIsTracedAtTrace) {
  FedTestDB t;
  const auto body = Pattern(100);
  InstallScripted(t, [&](idx_t attempt, const SeenRequest&) {
    if (attempt == 0) {
      return ServiceFault(500, "");
    }
    return Whole(body);
  });
  TransportLogging(t, "trace");
  CheckEq(RunGet(t), "(no error)", "the replayed request completes with the trace on");
  t.Query("SET enable_logging = false");
  auto replays = TransportLogLines(t, "[fedstream] replaying a failed read at byte 0 in ");
  Check(replays.size() == 1,
        "one replay entry naming a failed, not a throttled, read, got " + std::to_string(replays.size()));
  Check(!replays.empty() &&
            Contains(replays[0], " ms (HTTP 500, replay 1 of " +
                                     std::to_string(FederationHttpStream::SIGNED_GET_THROTTLE_REPLAYS) + ")"),
        "the entry names the status and the replay count: " + (replays.empty() ? string() : replays[0]));
}

FED_TEST(GetStreamZeroByteOtherStatusFailsAtOnce) {
  for (int status : {400, 404, 408, 501}) {
    FedTestDB t;
    auto util = InstallScripted(t, [&](idx_t, const SeenRequest&) { return ServiceFault(status, ""); });
    CheckEq(RunGet(t),
            "Athena request: the source at athena result stream answered HTTP " + std::to_string(status) +
                " with no diagnostic body",
            "a zero-byte answer outside the stream's own replay set fails at once, as before");
    Check(util->Requests().size() == 1, "and is not replayed");
  }
}

FED_TEST(GetStreamPersistentInternalErrorServiceBounded) {
  FedTestDB t;
  auto util = InstallScripted(
      t, [](idx_t, const SeenRequest&) { return ServiceFault(500, ServiceFaultBody(INTERNAL_ERROR_SERVICE)); });
  auto error = RunGet(t);
  Check(Contains(error, "HTTP 500") && Contains(error, INTERNAL_ERROR_SERVICE),
        "a 500 that keeps failing fails with its status and the service's own body: " + error);
  Check(Contains(error, "replayed " + std::to_string(FederationHttpStream::SIGNED_GET_THROTTLE_REPLAYS) +
                            " times and the source kept failing, so it was abandoned"),
        "the error says the replays were spent on a failing, not a throttling, source: " + error);
  Check(!Contains(error, "throttling"), "and does not call the failure a throttle: " + error);
  Check(util->Requests().size() == 1 + FederationHttpStream::SIGNED_GET_THROTTLE_REPLAYS,
        "the replays are bounded like a throttle's, got " + std::to_string(util->Requests().size()));
}

FED_TEST(GetStreamSpentReplaysThenOtherFailureSaysSo) {
  FedTestDB t;
  auto util = InstallScripted(t, [](idx_t attempt, const SeenRequest&) {
    if (attempt < FederationHttpStream::SIGNED_GET_THROTTLE_REPLAYS) {
      return ServiceFault(500, ServiceFaultBody(INTERNAL_ERROR_SERVICE));
    }
    return ServiceFault(500, "query failed: Binder Error: col not found");
  });
  auto error = RunGet(t);
  Check(Contains(error, "HTTP 500: Binder Error: col not found"),
        "the final answer's own diagnostic is quoted: " + error);
  Check(Contains(error, "replayed " + std::to_string(FederationHttpStream::SIGNED_GET_THROTTLE_REPLAYS) +
                            " times and the source kept failing, so it was abandoned"),
        "and the spent replays are told although the last answer was not replayable: " + error);
  Check(util->Requests().size() == 1 + FederationHttpStream::SIGNED_GET_THROTTLE_REPLAYS,
        "the bound holds, got " + std::to_string(util->Requests().size()));
}

FED_TEST(GetStreamAbortDuringServerErrorBackoff) {
  FedTestDB t;
  auto util = InstallScripted(t, [](idx_t, const SeenRequest&) {
    auto s = ServiceFault(500, "");
    s.headers.emplace_back("Retry-After", "5");
    return s;
  });
  FederationHttpStream stream(t.Context(), MakeRequest(t), QUEUE_BYTES);
  t.clock->on_sleep = [&](TestClock::Duration) { stream.Abort(); };
  stream.Start();
  CheckEq(ReadAll(stream), "", "nothing is read after the abort");
  CheckNoThrow([&] { stream.VerifyComplete(); }, "an abort during the backoff is not a truncated source");
  Check(t.clock->Sleeps().size() == 1, "the abort at the first nap cuts the five second backoff short, got " +
                                           std::to_string(t.clock->Sleeps().size()) + " naps");
  Check(util->Requests().size() == 1, "no replay after the consumer gave up");
}

FED_TEST(GetStreamThrottleRetryAfterFloorsTheBackoff) {
  FedTestDB t;
  const auto body = Pattern(100);
  auto util = InstallScripted(t, [&](idx_t attempt, const SeenRequest& request) {
    if (attempt == 0) {
      return Truncated(body, 40);
    }
    if (attempt == 1) {
      auto s = Throttled();
      s.headers.emplace_back("Retry-After", "1");
      return s;
    }
    return Partial(body, RangeStart(request), "bytes 40-99/100");
  });
  const auto started = t.clock->Now();
  string got;
  CheckEq(RunGet(t, &got), "(no error)", "a 429 with Retry-After at the resume offset recovers");
  const auto waited_ms = std::chrono::duration_cast<std::chrono::milliseconds>(t.clock->Now() - started).count();
  Check(waited_ms >= 1000,
        "Retry-After: 1 floors the replay's backoff at one second, waited " + std::to_string(waited_ms) + " ms");
  CheckEq(got, body, "the resumed body is whole");
  auto requests = util->Requests();
  Check(requests.size() == 3, "the cut, the 429 and its replay");
  if (requests.size() == 3) {
    CheckEq(requests[2].range, "bytes=40-", "the replay carries on from the queued byte");
  }
}

FED_TEST(GetStreamThrottleRetryAfterDateFloorsTheBackoff) {
  FedTestDB t;
  const auto body = Pattern(100);
  auto util = InstallScripted(t, [&](idx_t attempt, const SeenRequest&) {
    if (attempt == 0) {
      auto s = Throttled();
      s.headers.emplace_back("Retry-After", HttpDate(std::time(nullptr) + 2));
      return s;
    }
    Script s;
    s.headers = {{"Content-Length", "100"}};
    s.body = body;
    return s;
  });
  const auto started = t.clock->Now();
  string got;
  CheckEq(RunGet(t, &got), "(no error)", "a 429 with an HTTP-date Retry-After recovers");
  const auto waited_ms = std::chrono::duration_cast<std::chrono::milliseconds>(t.clock->Now() - started).count();
  Check(waited_ms >= 900, "an HTTP-date one to two whole seconds out floors the replay's backoff there, waited " +
                              std::to_string(waited_ms) + " ms");
  Check(waited_ms < NumericCast<int64_t>(FederationHttpStream::THROTTLE_BACKOFF_CAP_MS),
        "the date, not the cap, set the floor, waited " + std::to_string(waited_ms) + " ms");
  CheckEq(got, body, "and the replay completes the stream");
  Check(util->Requests().size() == 2, "one replay");
}

FED_TEST(GetStreamThrottleRetryAfterPastDateFloorsAtZero) {
  FedTestDB t;
  const auto body = Pattern(100);
  auto util = InstallScripted(t, [&](idx_t attempt, const SeenRequest&) {
    if (attempt == 0) {
      auto s = Throttled();
      s.headers.emplace_back("Retry-After", "Wed, 21 Oct 2015 07:28:00 GMT");
      return s;
    }
    Script s;
    s.headers = {{"Content-Length", "100"}};
    s.body = body;
    return s;
  });
  const auto started = t.clock->Now();
  CheckEq(RunGet(t), "(no error)", "a 429 with an HTTP-date Retry-After in the past recovers");
  const auto waited_ms = std::chrono::duration_cast<std::chrono::milliseconds>(t.clock->Now() - started).count();
  Check(waited_ms < 1000, "a date already passed floors nothing, waited " + std::to_string(waited_ms) + " ms");
  Check(util->Requests().size() == 2, "one replay");
}

FED_TEST(GetStreamThrottleRetryAfterUnreadableIsIgnored) {
  FedTestDB t;
  const auto body = Pattern(100);
  auto util = InstallScripted(t, [&](idx_t attempt, const SeenRequest&) {
    if (attempt == 0) {
      auto s = Throttled();
      s.headers.emplace_back("Retry-After", "in a minute");
      return s;
    }
    Script s;
    s.headers = {{"Content-Length", "100"}};
    s.body = body;
    return s;
  });
  const auto started = t.clock->Now();
  CheckEq(RunGet(t), "(no error)", "a Retry-After that is neither seconds nor an HTTP-date does not stop the replay");
  const auto waited_ms = std::chrono::duration_cast<std::chrono::milliseconds>(t.clock->Now() - started).count();
  Check(waited_ms < 1000, "and floors nothing, waited " + std::to_string(waited_ms) + " ms");
  Check(util->Requests().size() == 2, "one replay");
}

FED_TEST(GetStreamAbortDuringThrottleBackoff) {
  FedTestDB t;
  const auto body = Pattern(100);
  auto util = InstallScripted(t, [&](idx_t attempt, const SeenRequest&) {
    if (attempt == 0) {
      return Truncated(body, 40);
    }
    auto s = Throttled();
    s.headers.emplace_back("Retry-After", "5");
    return s;
  });
  FederationHttpStream stream(t.Context(), MakeRequest(t), QUEUE_BYTES);
  const auto started = t.clock->Now();
  t.clock->on_sleep = [&](TestClock::Duration) { stream.Abort(); };
  stream.Start();
  auto got = ReadAll(stream);
  CheckNoThrow([&] { stream.VerifyComplete(); }, "an abort during the backoff is not a truncated source");
  const auto waited_ms = std::chrono::duration_cast<std::chrono::milliseconds>(t.clock->Now() - started).count();
  Check(waited_ms == FEDERATION_RETRY_NAP_MS,
        "the abort cuts the five second backoff short, took " + std::to_string(waited_ms) + " ms");
  Check(got.size() <= 40, "only first-attempt bytes are read after the abort");
  Check(util->Requests().size() == 2, "no replay after the consumer gave up");
}

FED_TEST(GetStreamDeadlineDuringThrottleBackoff) {
  FedTestDB t;
  auto util = InstallScripted(t, [&](idx_t, const SeenRequest&) {
    auto s = Throttled();
    s.headers.emplace_back("Retry-After", "5");
    return s;
  });
  t.Context().query_deadline = optional_idx(1);
  FederationHttpStream stream(t.Context(), MakeRequest(t), QUEUE_BYTES);
  t.Context().query_deadline = optional_idx();
  const auto started = t.clock->Now();
  stream.Start();
  string error;
  try {
    ReadAll(stream);
    stream.VerifyComplete();
  } catch (std::exception& ex) {
    error = ErrorData(ex).RawMessage();
  }
  const auto waited_ms = std::chrono::duration_cast<std::chrono::milliseconds>(t.clock->Now() - started).count();
  Check(Contains(error, "Query exceeded maximum execution time"),
        "the deadline is checked while waiting out a throttle: " + error);
  Check(waited_ms < 4000, "and ends the backoff early, took " + std::to_string(waited_ms) + " ms");
  Check(util->Requests().size() == 1, "no replay past the deadline");
}

FED_TEST(GetStreamRefusedReplaysResumeUntilCeiling) {
  FedTestDB t;
  const auto body = Pattern(1000);
  auto util = InstallScripted(t, [&](idx_t, const SeenRequest& request) {
    const auto offset = RangeStart(request);
    Script s;
    s.headers = {{"Content-Length", "1000"}};
    s.body = body;
    Script early = offset == 0 ? s : Partial(body, offset, "bytes " + std::to_string(offset) + "-999/1000");
    early.deliver = 1;
    s.replays.push_back(early);
    return s;
  });
  auto error = RunGet(t);
  const auto ceiling = std::to_string(FederationHttpStream::MAX_RESUMES);
  Check(Contains(error, "answered the read at byte " + ceiling + " with a fresh HTTP 200 after " +
                            std::to_string(FederationHttpStream::MAX_RESUMES + 1) + " bytes had already been queued"),
        "a 2xx arriving after queued bytes is refused as a replay, naming the queued bytes: " + error);
  Check(Contains(error, "its body was not appended"), "the refusal is stated as such: " + error);
  Check(!Contains(error, "rather than a 206"), "the wrong-Range wording does not fire for a replay: " + error);
  Check(Contains(error, "had already been reopened " + ceiling + " times, the ceiling"),
        "refused replays resume until the resume ceiling: " + error);
  auto requests = util->Requests();
  Check(requests.size() == FederationHttpStream::MAX_RESUMES + 1, "attempts bounded by the ceiling");
  for (idx_t i = 1; i < requests.size(); i++) {
    CheckEq(requests[i].range, "bytes=" + std::to_string(i) + "-",
            "each reopen asks for exactly the byte after the last one queued");
  }
}

FED_TEST(GetStreamRefusedReplayResumesAtQueuedBytes) {
  FedTestDB t;
  const auto body = Pattern(100);
  auto util = InstallScripted(t, [&](idx_t attempt, const SeenRequest& request) {
    if (attempt == 0) {
      return Truncated(body, 40);
    }
    if (attempt == 1) {
      Script s;
      s.headers = {{"Content-Length", "100"}};
      s.body = body;
      Script honoured = Partial(body, RangeStart(request), "bytes 40-99/100");
      honoured.deliver = 20;
      s.replays = {Throttled(), honoured};
      return s;
    }
    return Partial(body, RangeStart(request), "bytes 60-99/100");
  });
  string got;
  CheckEq(RunGet(t, &got), "(no error)",
          "a 429, a replayed 206 that queued bytes and then a fresh 200 from byte 0: refused, then resumed");
  CheckEq(got, body, "every byte arrives exactly once");
  auto requests = util->Requests();
  Check(requests.size() == 3, "the cut, the refused replay and one more resume");
  if (requests.size() == 3) {
    CheckEq(requests[1].range, "bytes=40-", "the first resume asks for the byte after the cut");
    CheckEq(requests[2].range, "bytes=60-", "the next resume asks for exactly the byte after the replayed 206's");
  }
}

FED_TEST(GetStreamOversizedErrorBodyAtResumeKeepsStatus) {
  FedTestDB t;
  const auto body = Pattern(100);
  auto util = InstallScripted(t, [&](idx_t attempt, const SeenRequest&) {
    if (attempt == 0) {
      return Truncated(body, 40);
    }
    return Oversized(500);
  });
  auto error = RunGet(t);
  Check(Contains(error, "HTTP 500") && Contains(error, "body truncated at 8192 bytes"),
        "an error body past the cap still fails with the status, not as a broken transfer: " + error);
  Check(!Contains(error, "reopened"), "and the known failure status is not retried as a barren resume: " + error);
  Check(util->Requests().size() == 2, "no reopen after the status failure");
}

FED_TEST(GetStreamOversizedThrottleBodyAtResumePersistsWithStatus) {
  FedTestDB t;
  const auto body = Pattern(100);
  auto util = InstallScripted(t, [&](idx_t attempt, const SeenRequest&) {
    if (attempt == 0) {
      return Truncated(body, 40);
    }
    return Oversized(429);
  });
  auto error = RunGet(t);
  Check(Contains(error, "HTTP 429") && Contains(error, "body truncated at 8192 bytes") &&
            Contains(error, "replayed " + std::to_string(FederationHttpStream::SIGNED_GET_THROTTLE_REPLAYS) + " times"),
        "a throttle that keeps answering past the cap fails with the status, the truncation note and the spent "
        "replays: " +
            error);
  Check(util->Requests().size() == 2 + FederationHttpStream::SIGNED_GET_THROTTLE_REPLAYS, "bounded replays");
}

FED_TEST(GetStreamOversizedThrottleBodyAtResumeReplayed) {
  FedTestDB t;
  const auto body = Pattern(100);
  auto util = InstallScripted(t, [&](idx_t attempt, const SeenRequest& request) {
    if (attempt == 0) {
      return Truncated(body, 40);
    }
    if (attempt == 1) {
      auto s = Oversized(429);
      s.headers.emplace_back("Retry-After", "1");
      return s;
    }
    return Partial(body, RangeStart(request), "bytes 40-99/100");
  });
  const auto started = t.clock->Now();
  string got;
  CheckEq(RunGet(t, &got), "(no error)", "a 429 whose body broke at the cap is replayed like a status-only one");
  const auto waited_ms = std::chrono::duration_cast<std::chrono::milliseconds>(t.clock->Now() - started).count();
  Check(waited_ms >= 1000, "its Retry-After, read where the headers were, floors the backoff, waited " +
                               std::to_string(waited_ms) + " ms");
  CheckEq(got, body, "and the stream completes whole");
  Check(util->Requests().size() == 3, "one replay");
}

FED_TEST(GetStreamBrokenThrottleBodyAtResumePersistsWithStatus) {
  FedTestDB t;
  const auto body = Pattern(100);
  auto util = InstallScripted(t, [&](idx_t attempt, const SeenRequest&) {
    if (attempt == 0) {
      return Truncated(body, 40);
    }
    auto s = Throttled();
    s.request_error = "Connection reset by peer";
    return s;
  });
  auto error = RunGet(t);
  Check(Contains(error, "HTTP 429") &&
            Contains(error, "replayed " + std::to_string(FederationHttpStream::SIGNED_GET_THROTTLE_REPLAYS) + " times"),
        "a throttle whose body keeps breaking at the resume offset fails with its status and the spent replays: " +
            error);
  Check(!Contains(error, "reopened"), "and never falls through to barren reopens: " + error);
  auto requests = util->Requests();
  Check(requests.size() == 2 + FederationHttpStream::SIGNED_GET_THROTTLE_REPLAYS,
        "the bounded replays are the only retries, got " + std::to_string(requests.size()));
}

FED_TEST(GetStreamBrokenErrorBodyAtResumeKeepsStatus) {
  FedTestDB t;
  const auto body = Pattern(100);
  auto util = InstallScripted(t, [&](idx_t attempt, const SeenRequest&) {
    if (attempt == 0) {
      return Truncated(body, 40);
    }
    Script s;
    s.status = 500;
    s.body = "internal error";
    s.headers = {{"Content-Length", std::to_string(s.body.size())}};
    s.request_error = "Connection reset by peer";
    return s;
  });
  auto error = RunGet(t);
  Check(
      Contains(error, "HTTP 500") && Contains(error, "internal error"),
      "a non-throttle status whose body transfer broke at the resume offset fails with that status and body: " + error);
  Check(!Contains(error, "reopened") && !Contains(error, "replayed"),
        "and is neither reopened as a barren resume nor replayed as a throttle: " + error);
  Check(util->Requests().size() == 2, "no further request after the status failure");
}

FED_TEST(GetStreamBrokenThrottleBodyReplayed) {
  FedTestDB t;
  const auto body = Pattern(100);
  auto util = InstallScripted(t, [&](idx_t attempt, const SeenRequest&) {
    if (attempt == 0) {
      auto s = Throttled();
      s.request_error = "Connection reset by peer";
      return s;
    }
    Script s;
    s.headers = {{"Content-Length", "100"}};
    s.body = body;
    return s;
  });
  string got;
  CheckEq(RunGet(t, &got), "(no error)", "a 429 whose body transfer broke is replayed, not failed as a 0-byte break");
  CheckEq(got, body, "and the replay delivers the whole body");
  Check(util->Requests().size() == 2, "one replay");
}

FED_TEST(GetStreamReplayedErrorBodiesDoNotAccumulate) {
  FedTestDB t;
  const auto body = Pattern(100);
  auto util = InstallScripted(t, [&](idx_t attempt, const SeenRequest&) {
    if (attempt == 0) {
      return Truncated(body, 40);
    }
    Script s = Throttled();
    Script throttled = Throttled();
    throttled.streams_error_body = true;
    s.replays = {throttled, throttled};
    return s;
  });
  auto error = RunGet(t);
  Check(Contains(error, "HTTP 429") && Contains(error, "Rate exceeded"),
        "a persistent throttle whose replays stream their bodies still fails with the status and body: " + error);
  const idx_t quoted =
      (error.size() - StringUtil::Replace(error, "Rate exceeded", "").size()) / strlen("Rate exceeded");
  Check(quoted == 1, "the diagnostic quotes the final response's body once, not every replayed body too: " + error);
  Check(util->Requests().size() == 2, "the engine already replayed inside the request, so the transport does not");
}

FED_TEST(GetStreamThrottleWaitDoesNotTripTheStallGuard) {
  FedTestDB t;
  const auto body = Pattern(100);
  auto util = InstallScripted(t, [&](idx_t attempt, const SeenRequest&) {
    if (attempt == 0) {
      auto s = Throttled();
      s.headers.emplace_back("Retry-After", "2");
      return s;
    }
    Script s;
    s.headers = {{"Content-Length", "100"}};
    s.body = body;
    return s;
  });
  t.Query("SET athena_stream_stall_seconds=1");
  string got;
  const auto error = RunGet(t, &got);
  t.Query("SET athena_stream_stall_seconds=0");
  CheckEq(error, "(no error)",
          "a Retry-After wait longer than the stall guard is a deliberate wait, not a quiet source");
  CheckEq(got, body, "and the replay completes the stream");
  Check(util->Requests().size() == 2, "one replay");
}

FED_TEST(GetStreamThrottleReplaysCountTowardTheCeiling) {
  FedTestDB t;
  const auto body = Pattern(1000);
  auto util = InstallScripted(t, [&](idx_t attempt, const SeenRequest& request) {
    if (attempt == 0) {
      return Truncated(body, 1);
    }
    if (attempt % 2 == 0) {
      return Throttled();
    }
    const auto offset = RangeStart(request);
    auto s = Partial(body, offset, "bytes " + std::to_string(offset) + "-999/1000");
    s.deliver = 1;
    s.request_error = "Connection reset by peer";
    return s;
  });
  auto error = RunGet(t);
  Check(Contains(error, "HTTP 429") &&
            Contains(error, "had already been reopened " + std::to_string(FederationHttpStream::MAX_RESUMES) +
                                " times, the ceiling"),
        "a throttle met at the reopen ceiling names the ceiling and its count, not a replay count: " + error);
  Check(!Contains(error, "kept throttling"), "a throttle the ceiling refused is not reported as replayed: " + error);
  Check(util->Requests().size() == FederationHttpStream::MAX_RESUMES + 1,
        "replays and reopens together are bounded by MAX_RESUMES, got " + std::to_string(util->Requests().size()));
}

FED_TEST(GetStreamThrottleBudgetAndCeilingExhaustedTogether) {
  FedTestDB t;
  const auto body = Pattern(1000);
  auto util = InstallScripted(t, [&](idx_t attempt, const SeenRequest& request) {
    if (attempt == 0) {
      return Truncated(body, 1);
    }
    if (attempt >= FederationHttpStream::MAX_RESUMES - FederationHttpStream::SIGNED_GET_THROTTLE_REPLAYS) {
      return Throttled();
    }
    const auto offset = RangeStart(request);
    auto s = Partial(body, offset, "bytes " + std::to_string(offset) + "-999/1000");
    s.deliver = 1;
    s.request_error = "Connection reset by peer";
    return s;
  });
  auto error = RunGet(t);
  Check(Contains(error, "replayed " + std::to_string(FederationHttpStream::SIGNED_GET_THROTTLE_REPLAYS) +
                            " times and the source kept throttling it"),
        "when the replay budget and the reopen ceiling run out together the replay count is kept: " + error);
  Check(!Contains(error, "the ceiling"), "and the ceiling is not what refused the replay: " + error);
  Check(util->Requests().size() == FederationHttpStream::MAX_RESUMES + 1,
        "replays and reopens together are bounded by MAX_RESUMES, got " + std::to_string(util->Requests().size()));
}

FED_TEST(GetStreamBrokenThrottleBodyWithoutHandlerReplayed) {
  FedTestDB t;
  const auto body = Pattern(100);
  auto util = InstallScripted(t, [&](idx_t attempt, const SeenRequest& request) {
    if (attempt == 0) {
      return Truncated(body, 40);
    }
    if (attempt == 1) {
      auto s = Throttled();
      s.request_error = "Connection reset by peer";
      s.no_handler = true;
      return s;
    }
    return Partial(body, RangeStart(request), "bytes 40-99/100");
  });
  string got;
  CheckEq(RunGet(t, &got), "(no error)",
          "a 429 whose body broke before the client ran the response handler is still replayed as a throttle");
  CheckEq(got, body, "and the replay completes the stream");
  Check(util->Requests().size() == 3, "one replay, no barren reopen");
}

FED_TEST(GetStreamThrottleThenPreHeaderBreakReplayed) {
  FedTestDB t;
  const auto body = Pattern(100);
  auto util = InstallScripted(t, [&](idx_t attempt, const SeenRequest& request) {
    if (attempt == 0) {
      return Truncated(body, 40);
    }
    if (attempt == 1) {
      Script s;
      s.status = 0;
      s.replays.push_back(Throttled());
      return s;
    }
    return Partial(body, RangeStart(request), "bytes 40-99/100");
  });
  string got;
  auto error = RunGet(t, &got);
  CheckEq(error, "(no error)", "a throttle whose engine replay broke before headers is replayed as a throttle");
  CheckEq(got, body, "and the replay completes the stream");
  Check(util->Requests().size() == 3, "exactly one further request");
}

FED_TEST(GetStreamProviderFailures) {
  {
    FedTestDB t;
    InstallScripted(t, [](idx_t, const SeenRequest&) {
      Script s;
      s.throw_std = true;
      return s;
    });
    ExceptionType type = ExceptionType::INVALID;
    auto error = RunGet(t, nullptr, QUEUE_BYTES, &type);
    CheckEq(error, "scripted failure with \"quotes\"", "a provider exception is reported unwrapped");
    Check(type == ExceptionType::IO, "and stays an IO error: " + Exception::ExceptionTypeToString(type));
  }
  {
    FedTestDB t;
    InstallScripted(t, [](idx_t, const SeenRequest&) {
      Script s;
      s.throw_other = true;
      return s;
    });
    CheckEq(RunGet(t), "Athena result: the streaming reader stopped without a message",
            "a non-std throw is reported generically");
  }
  {
    FedTestDB t;
    InstallScripted(t, [](idx_t, const SeenRequest&) {
      Script s;
      s.null_response = true;
      return s;
    });
    auto error = RunGet(t);
    Check(Contains(error, "HTTP provider returned no response for HTTP GET"), "no response reported: " + error);
  }
}

FED_TEST(GetStreamProviderInternalFaultKeepsItsClass) {
  FedTestDB t;
  InstallScripted(t, [](idx_t, const SeenRequest&) {
    Script s;
    s.throw_internal = true;
    return s;
  });
  ExceptionType type = ExceptionType::INVALID;
  CheckEq(RunGet(t, nullptr, QUEUE_BYTES, &type), "scripted engine fault",
          "an engine fault on the reader thread keeps its words");
  Check(type == ExceptionType::INTERNAL, "and its class: " + Exception::ExceptionTypeToString(type));
}

FED_TEST(GetStreamRefusesStartWithoutPreparedParameters) {
  FedTestDB t;
  FederationHttpStream stream(t.Context(), MakeRequest(), QUEUE_BYTES);
  CheckThrows([&] { stream.Start(); }, "without prepared transport parameters",
              "a stream with no prepared parameters refuses to start");
  Check(t.http->Requests().empty(), "no GET is sent without prepared parameters");
}
