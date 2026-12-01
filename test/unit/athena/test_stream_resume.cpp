// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "aws/athena_client.hpp"
#include "mock_athena.hpp"
#include "transport/chunk_queue.hpp"
#include "transport/http_stream.hpp"

using namespace fedtest;
using duckdb::FederationHttpStream;
using duckdb::idx_t;
using std::string;

namespace {

constexpr idx_t BIG_ROWS = 4000;

const char* BIG_SQL =
    "SELECT count(*) AS nbig, CAST(sum(order_id) AS BIGINT) AS sbig "
    "FROM (SELECT order_id FROM ath.mockdb.big) b, lk";

struct ResumeFixture {
  ResumeFixture() : athena(t) {
    MockTable big;
    big.name = "big";
    big.columns = {{"order_id", "bigint"}};
    athena.AddTable("mockdb", big,
                    "SELECT CAST(range + 1 AS BIGINT) AS order_id FROM range(" + std::to_string(BIG_ROWS) + ")");
    FastPolling(t);
    AttachAthena(t);
    t.Query("CREATE TEMP TABLE lk AS SELECT 1 AS k");
    t.Query(string("EXPLAIN ") + BIG_SQL);
    t.http->ClearRequests();
  }
  FedTestDB t;
  MockAthena athena;
};

const char* BIG_ANSWER = "4000|8002000";

const char* SERVICE_FAULT_BODY =
    "[ErrorCode: INTERNAL_ERROR_SERVICE] mock: the service failed while streaming the query";

FakeResponse StreamAnswer(int status, const string& body) {
  FakeResponse response;
  response.status = status;
  response.body = body;
  response.headers = {{"Content-Type", "text/plain"}, {"Content-Length", std::to_string(body.size())}};
  return response;
}

duckdb::vector<MockStreamRead> ReadsFor(MockAthena& athena, const string& id) {
  duckdb::vector<MockStreamRead> out;
  for (auto& read : athena.StreamReads()) {
    if (read.id == id) {
      out.push_back(read);
    }
  }
  return out;
}

}

FED_TEST(StreamResumeDeterministicCuts) {
  ResumeFixture f;
  string bytes;
  f.athena.rewrite_stream = [&](const string&, const string& b) {
    bytes = b;
    return b;
  };
  auto baseline = f.t.Rows(BIG_SQL);
  Check(baseline.size() == 1 && baseline[0] == BIG_ANSWER, "uncut baseline answer");
  Check(bytes.size() > 1024, "the fragment's stream bytes were captured and carry the rows");
  Check(static_cast<unsigned char>(bytes[0]) == 0xff && static_cast<unsigned char>(bytes[1]) == 0xff &&
            static_cast<unsigned char>(bytes[2]) == 0xff && static_cast<unsigned char>(bytes[3]) == 0xff,
        "the stream starts with an Arrow IPC continuation marker");

  const idx_t whole = bytes.size();
  const idx_t schema_len = static_cast<idx_t>(static_cast<unsigned char>(bytes[4])) |
                           (static_cast<idx_t>(static_cast<unsigned char>(bytes[5])) << 8) |
                           (static_cast<idx_t>(static_cast<unsigned char>(bytes[6])) << 16) |
                           (static_cast<idx_t>(static_cast<unsigned char>(bytes[7])) << 24);
  const idx_t boundary = 8 + schema_len;
  const idx_t mid_header = boundary + 13;
  const idx_t mid_body = whole - 23;
  Check(boundary < mid_header && mid_header < mid_body && mid_body < whole, "the three cuts are ordered");

  f.athena.stream_cuts = {boundary, mid_header, mid_body};
  auto rows = f.t.Rows(BIG_SQL);
  Check(rows.size() == 1 && rows[0] == BIG_ANSWER, "every row arrives exactly once across the three broken transfers");
  auto gets = f.athena.StreamGets();
  auto reads = ReadsFor(f.athena, gets.back());
  Check(reads.size() == 4, "three cuts cost exactly three reopens, one per broken transfer");
  if (reads.size() == 4) {
    Check(reads[0].offset == 0 && reads[1].offset == boundary && reads[2].offset == mid_header &&
              reads[3].offset == mid_body,
          "each reopen asks for exactly the byte after the last one served, at a message boundary, "
          "mid-header and mid-body alike");
    Check(reads[0].served == boundary && reads[1].served == mid_header - boundary &&
              reads[2].served == mid_body - mid_header && reads[3].served == whole - mid_body,
          "and the four reads together serve every byte exactly once");
  }
}

FED_TEST(StreamResumeTransientThrottleRecovers) {
  ResumeFixture f;
  f.athena.resume_throttles = 1;
  f.athena.rewrite_stream = [&](const string&, const string& b) {
    f.athena.stream_cuts = {static_cast<idx_t>(b.size() / 2)};
    return b;
  };
  auto rows = f.t.Rows(BIG_SQL);
  Check(rows.size() == 1 && rows[0] == BIG_ANSWER,
        "one transient 429 at the resume offset recovers to a complete, correct answer");
  Check(f.athena.resume_throttles == 0, "the throttle was posed");
  auto reads = ReadsFor(f.athena, f.athena.StreamGets().back());
  Check(reads.size() == 2, "one reopen carried both the replayed 429 and the honoured 206");
  if (reads.size() == 2) {
    Check(reads[1].offset == reads[0].served, "the replay carried on from exactly the broken byte");
  }
}

FED_TEST(StreamResumeTransportReplaysThrottle) {
  ResumeFixture f;
  idx_t whole = 0;
  f.athena.resume_errors = 1;
  f.athena.rewrite_stream = [&](const string&, const string& b) {
    whole = b.size();
    f.athena.stream_cuts = {whole / 2};
    return b;
  };
  auto rows = f.t.Rows(BIG_SQL);
  Check(rows.size() == 1 && rows[0] == BIG_ANSWER,
        "a 429 the engine does not replay is replayed by the transport and the answer is complete and correct");
  auto reads = ReadsFor(f.athena, f.athena.StreamGets().back());
  Check(reads.size() == 3, "the cut, the refused resume and its replay are three reads");
  if (reads.size() == 3) {
    Check(reads[1].offset == reads[0].served && reads[1].served == 0, "the 429 answered the resume with nothing");
    Check(reads[2].offset == reads[0].served && reads[2].served == whole - reads[2].offset,
          "the replay asked for the same byte again and was served the rest");
  }
}

FED_TEST(StreamInternalErrorServiceReplayedOnTheSameExecution) {
  ResumeFixture f;
  f.athena.shape_stream = [](FakeResponse& response, idx_t nth) {
    if (nth == 1) {
      response = StreamAnswer(500, SERVICE_FAULT_BODY);
    }
  };
  auto rows = f.t.Rows(BIG_SQL);
  Check(rows.size() == 1 && rows[0] == BIG_ANSWER,
        "a 500 naming INTERNAL_ERROR_SERVICE on the first read is replayed and the answer is complete and correct");
  auto gets = f.athena.StreamGets();
  Check(gets.size() == 2 && gets[0] == gets[1],
        "the replay reads the same execution again, nothing is re-executed: " + std::to_string(gets.size()) + " GETs");
}

FED_TEST(StreamMixedThrottleAndFaultOnOneExecution) {
  ResumeFixture f;
  f.athena.shape_stream = [](FakeResponse& response, idx_t nth) {
    if (nth == 1) {
      response = StreamAnswer(429, "mock throttling the first read");
    } else if (nth == 2) {
      response = StreamAnswer(503, "");
    } else if (nth == 3) {
      response = StreamAnswer(500, SERVICE_FAULT_BODY);
    }
  };
  auto rows = f.t.Rows(BIG_SQL);
  Check(rows.size() == 1 && rows[0] == BIG_ANSWER,
        "a 429, a zero-byte 503 and an INTERNAL_ERROR_SERVICE 500 on one execution's reads are all replayed and the "
        "answer is complete and correct");
  auto gets = f.athena.StreamGets();
  Check(gets.size() == 4 && gets[0] == gets[1] && gets[1] == gets[2] && gets[2] == gets[3],
        "the three replays read the same execution, nothing is re-executed: " + std::to_string(gets.size()) + " GETs");
}

FED_TEST(StreamResumePersistentErrorCountsService) {
  ResumeFixture f;
  f.athena.resume_errors = FederationHttpStream::MAX_RESUMES + 1;
  f.athena.rewrite_stream = [&](const string&, const string& b) {
    f.athena.stream_cuts = {static_cast<idx_t>(b.size() / 2)};
    return b;
  };
  auto error = f.t.QueryError(BIG_SQL);
  Check(Contains(error, "HTTP 429") && Contains(error, "-byte answer that is not a service error document") &&
            !Contains(error, "mock refusing the resumed read on purpose"),
        "a persistent 429 at the resume offset fails counting the service's own body, not quoting it: " + error);
  Check(!Contains(error, "rather than a 206"), "and is not reported as a refused range: " + error);
  Check(!Contains(error, "Arrow IPC"), "the error body never reached the decoder: " + error);
  Check(Contains(error, " times " + OverTheBudget()), "the error says the budget was spent: " + error);
  auto reads = ReadsFor(f.athena, f.athena.StreamGets().back());
  CheckBudgetReplays(f.t, reads.size(), 2, "a persistent 429 at the resume offset");
  Check(!reads.empty() && reads.back().served == 0, "the refused resume served nothing");
}

FED_TEST(StreamOpenRefusedByTheCapThenAdmitted) {
  ResumeFixture f;
  const auto before = f.athena.StreamGets().size();
  f.athena.shape_stream = [before](FakeResponse& response, idx_t nth) {
    if (nth == before + 1) {
      response = StreamOpenRefusal();
    }
  };
  auto rows = f.t.Rows(BIG_SQL);
  Check(rows.size() == 1 && rows[0] == BIG_ANSWER,
        "an open the service refuses for too many streams is retried and the answer is complete and correct");
  auto gets = f.athena.StreamGets();
  Check(gets.size() == before + 2 && gets[before] == gets[before + 1],
        "the retry reads the same execution, nothing is re-executed: " + std::to_string(gets.size()) + " GETs");
}

FED_TEST(StreamOpenRefusedByTheCapUntilTheBudgetFailsTheStatement) {
  ResumeFixture f;
  f.athena.shape_stream = [](FakeResponse& response, idx_t) { response = StreamOpenRefusal(); };
  const auto error = f.t.QueryError(BIG_SQL);
  Check(Contains(error, "HTTP 400 TooManyRequestsException: mock: too many streams currently open"),
        "a refusal that persists is quoted with the code its header carried: " + error);
  Check(Contains(error, " times " + OverTheBudget() + " and the source kept throttling it"),
        "and the error says the budget was spent on a throttle: " + error);
  Check(!Contains(error, "Arrow IPC"), "the error body never reached the decoder: " + error);
  CheckBudgetReplays(f.t, ReadsFor(f.athena, f.athena.StreamGets().back()).size(), 1, "a refusal that persists");
}

FED_TEST(StreamOpenRefusalCarriesNoStorageAdvice) {
  ResumeFixture f;
  WorkGroupOn(f.athena, duckdb::ATHENA_ENGINE_DUCKDB, false);
  f.athena.shape_stream = [](FakeResponse& response, idx_t) { response = StreamOpenRefusal(); };
  const auto error = f.t.QueryError(BIG_SQL);
  Check(Contains(error, "HTTP 400 TooManyRequestsException") &&
            !Contains(error, duckdb::FederationAthenaResultStorageChangedAdvice("primary", false)),
        "a throttled open carries no storage-changed advice although the execution now reports a location: " + error);
}

FED_TEST(StreamOpenRefusedOnExecuteIsRetriedAndForgotten) {
  ResumeFixture f;
  f.t.Query(string("PREPARE p AS ") + BIG_SQL);
  const auto before = f.athena.StreamGets().size();
  f.athena.shape_stream = [before](FakeResponse& response, idx_t nth) {
    if (nth == before + 1) {
      response = StreamOpenRefusal();
    }
  };
  auto rows = f.t.Rows("EXECUTE p");
  Check(rows.size() == 1 && rows[0] == BIG_ANSWER, "the first EXECUTE's refused open is retried and answers whole");
  rows = f.t.Rows("EXECUTE p");
  Check(rows.size() == 1 && rows[0] == BIG_ANSWER, "the second EXECUTE answers whole without a refusal");
  Check(f.athena.StreamGets().size() == before + 3,
        "two executions and one retry, got " + std::to_string(f.athena.StreamGets().size() - before) + " GETs");
}

FED_TEST(StreamOpensRefusedOnTwoConnectionsAreEachRetried) {
  ResumeFixture f;
  const auto before = f.athena.StreamGets().size();
  std::mutex seen_lock;
  std::set<string> seen;
  f.athena.shape_stream = [&](FakeResponse& response, idx_t nth) {
    const auto id = f.athena.StreamGets()[nth - 1];
    std::lock_guard<std::mutex> guard(seen_lock);
    if (seen.insert(id).second) {
      response = StreamOpenRefusal();
    }
  };
  duckdb::Connection second(f.t.db);
  second.Query("CREATE TEMP TABLE lk AS SELECT 1 AS k");
  string second_answer;
  std::thread worker([&] { second_answer = RowsOf(second, BIG_SQL); });
  JoinOnExit join{worker};
  const auto first_answer = RowsOf(f.t.con, BIG_SQL);
  worker.join();
  CheckEq(first_answer, BIG_ANSWER, "the first connection's statement answers whole");
  CheckEq(second_answer, BIG_ANSWER, "the second connection's statement answers whole");
  const auto gets = f.athena.StreamGets();
  Check(
      gets.size() == before + 4 && seen.size() == 2 && std::count(gets.begin() + before, gets.end(), gets[before]) == 2,
      "each connection's execution was refused once and read once: " + std::to_string(gets.size() - before) +
          " GETs over " + std::to_string(seen.size()) + " executions");
}

FED_TEST(ControlCallThrottledByHeaderAloneIsRetried) {
  ResumeFixture f;
  f.t.Query("CALL enable_logging('athena')");
  FailOnce(f.athena, "GetQueryExecution", StreamOpenRefusal("ThrottlingException"));
  auto rows = f.t.Rows(BIG_SQL);
  Check(rows.size() == 1 && rows[0] == BIG_ANSWER,
        "a poll answered 400 with its code only in x-amzn-ErrorType is sent again and the statement completes");
  const auto retries = RetryLogLines(f.t);
  Check(retries.size() == 1 && Contains(retries[0], "returned HTTP status 400") &&
            !Contains(retries[0], "ThrottlingException"),
        "one retry, with the status but no service text: " + Joined(retries));
}

FED_TEST(StreamResumeRefusedReplayResumesAtQueuedBytes) {
  ResumeFixture f;
  idx_t shaped = 0;
  idx_t whole = 0;
  f.athena.rewrite_stream = [&](const string&, const string& b) {
    whole = b.size();
    f.athena.stream_cuts = {whole / 2};
    return b;
  };
  f.athena.shape_resume = [&](FakeResponse& response, idx_t, const string& bytes) {
    if (shaped++ > 0) {
      return;
    }
    FakeResponse honoured = response;
    honoured.deliver_bytes = 20;
    FakeResponse throttled;
    throttled.status = 429;
    throttled.body = "mock throttling the resumed read";
    response = FakeResponse();
    response.body = bytes;
    response.headers = {{"Content-Type", "application/vnd.apache.arrow.stream"},
                        {"Content-Length", std::to_string(bytes.size())}};
    response.replays = {throttled, honoured};
  };
  auto rows = f.t.Rows(BIG_SQL);
  Check(rows.size() == 1 && rows[0] == BIG_ANSWER,
        "a fresh 200 after a replayed 206 queued bytes is refused, then the stream resumes and the query succeeds");
  auto reads = ReadsFor(f.athena, f.athena.StreamGets().back());
  Check(reads.size() == 3, "the cut, the refused replay and one more resume are three reads");
  if (reads.size() == 3) {
    Check(reads[1].offset == reads[0].served, "the first resume asks for the byte after the cut");
    Check(reads[2].offset == reads[1].offset + 20, "the next resume asks for exactly the byte after the 20 queued");
    Check(reads[2].served == whole - reads[2].offset, "and is served the rest, so every byte arrives exactly once");
  }
}

FED_TEST(StreamResumeReSignsAStaleSignatureOnce) {
  ResumeFixture f;
  string bytes;
  f.athena.rewrite_stream = [&](const string&, const string& b) {
    bytes = b;
    return b;
  };
  auto baseline = f.t.Rows(BIG_SQL);
  Check(baseline.size() == 1 && baseline[0] == BIG_ANSWER, "uncut baseline answer");
  const idx_t cut = bytes.size() / 2;
  f.athena.stream_cuts = {cut};

  f.athena.shape_stream = [](FakeResponse& response, idx_t nth) {
    if (nth == 3) {
      response = FakeResponse::Error(403, "InvalidSignatureException",
                                     "Signature expired: 20260101T000000Z is now earlier than 20260101T001500Z "
                                     "(20260101T002000Z - 5 min.)");
      response.headers.emplace_back("Date", HttpDate(0));
    }
  };
  auto rows = f.t.Rows(BIG_SQL);
  Check(rows.size() == 1 && rows[0] == BIG_ANSWER, "a resume past the signing window is signed again and completes");
  auto reads = ReadsFor(f.athena, f.athena.StreamGets().back());
  Check(reads.size() == 3 && reads[1].offset == cut && reads[2].offset == cut && reads[2].served == bytes.size() - cut,
        "the refused resume was asked once more from the same byte with a fresh signature: " +
            std::to_string(reads.size()) + " reads");
}

FED_TEST(StreamResumePassesTheTransportGateAgain) {
  ResumeFixture f;
  auto& config = duckdb::DBConfig::GetConfig(f.t.Instance());
  config.AddExtensionOption("ca_cert_file", "fedtest", duckdb::LogicalType::VARCHAR, duckdb::Value(""));
  string bytes;
  f.athena.rewrite_stream = [&](const string&, const string& b) {
    bytes = b;
    return b;
  };
  auto baseline = f.t.Rows(BIG_SQL);
  Check(baseline.size() == 1 && baseline[0] == BIG_ANSWER, "uncut baseline answer");
  f.athena.stream_cuts = {bytes.size() / 2};
  f.athena.shape_stream = [&](FakeResponse&, idx_t nth) {
    if (nth == 2) {
      config.SetOptionByName("ca_cert_file", duckdb::Value("/nonexistent/fedtest/private-ca.pem"));
    }
  };
  const auto error = f.t.QueryError(BIG_SQL);
  Check(Contains(error, "cannot change ca_cert_file"),
        "a trust anchor set during the cut read refuses the resume before it is signed: " + error);
  idx_t gets = 0;
  for (auto& request : f.t.http->Requests()) {
    if (request.type == duckdb::RequestType::GET_REQUEST && Contains(request.url, "/result-stream")) {
      gets++;
    }
  }
  Check(gets == 2, "baseline and the cut read only; the resume never left: " + std::to_string(gets));
}

FED_TEST(StreamResumeSignsAgainBeforeEveryResume) {
  ResumeFixture f;
  string bytes;
  f.athena.rewrite_stream = [&](const string&, const string& b) {
    bytes = b;
    return b;
  };
  auto baseline = f.t.Rows(BIG_SQL);
  Check(baseline.size() == 1 && baseline[0] == BIG_ANSWER, "uncut baseline answer");
  f.athena.stream_cuts = {bytes.size() / 2};

  SigningClockReset clock;
  f.athena.shape_stream = [](FakeResponse&, idx_t nth) {
    if (nth == 2) {
      duckdb::FederationSetSigningClockOffset(700);
    }
  };
  auto rows = f.t.Rows(BIG_SQL);
  duckdb::FederationSetSigningClockOffset(0);
  Check(rows.size() == 1 && rows[0] == BIG_ANSWER, "the cut read completes through its resume");
  duckdb::vector<string> dates;
  for (auto& request : f.t.http->Requests()) {
    if (request.type == duckdb::RequestType::GET_REQUEST && Contains(request.url, "/result-stream")) {
      dates.push_back(request.Header("X-Amz-Date"));
    }
  }
  Check(dates.size() == 3, "baseline, cut read, resume: " + std::to_string(dates.size()) + " GETs");
  Check(HeaderSeconds(dates[2]) - HeaderSeconds(dates[1]) >= 600,
        "the resume carries a fresh signature, not the cut read's headers: " + dates[1] + " then " + dates[2]);
}
