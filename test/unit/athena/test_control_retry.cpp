// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <algorithm>
#include <iterator>
#include <map>
#include <set>
#include <vector>

#include "aws/athena_client.hpp"
#include "mock_athena.hpp"
#include "settings/settings.hpp"

using namespace fedtest;
using duckdb::idx_t;
using std::string;

namespace {

const string ENDPOINT = "https://athena.us-east-1.amazonaws.com";
const idx_t ATTEMPTS = duckdb::FEDERATION_ATHENA_ATTEMPTS;
const string ATTEMPTS_TEXT = std::to_string(ATTEMPTS);
const string READ_ORDERS = "SELECT count(*) FROM ath.sales.orders";
const string PAGED_IDS = "SELECT id FROM athena_query('ath', 'SELECT id FROM sales.orders ORDER BY id')";
const string THROTTLED_ANSWER = " answered HTTP 400 ThrottlingException: Rate exceeded";
const char *const FETCHER = duckdb::FederationSettingName::RESULT_FETCHER;

string Request(const string &op) { return "Athena request: athena:" + op + " to " + ENDPOINT; }

FakeResponse Throttled() { return FakeResponse::Error(400, "ThrottlingException", "Rate exceeded"); }

const string NO_ANSWER = " did not answer: connection reset";
const string TIMED_OUT_ANSWER = " answered HTTP 408 RequestTimeout: the request timed out";

FakeResponse Unanswered() { return FakeResponse::TransportError("connection reset"); }

FakeResponse TimedOut() { return FakeResponse::Error(408, "RequestTimeout", "the request timed out"); }

struct Lost {
  FakeResponse response;
  string text;
};

std::vector<Lost> LostAnswers() { return {{Unanswered(), NO_ANSWER}, {TimedOut(), TIMED_OUT_ANSWER}}; }

struct ControlFixture : AttachedWorkGroup {
  explicit ControlFixture(bool managed = true, const duckdb::vector<string> &before_attach = {})
      : AttachedWorkGroup(managed, before_attach) {
    t.Query("CALL enable_logging('athena')");
  }
};

struct PagedControlFixture : ControlFixture {
  PagedControlFixture() : ControlFixture(false, {string("SET ") + FETCHER + " = 'GetQueryResults'"}) {}
};

std::set<string> Tokens(MockAthena &athena) {
  std::set<string> tokens;
  for (const auto &body : athena.Bodies("StartQueryExecution")) {
    tokens.insert(MockAthena::Field(body, "ClientRequestToken"));
  }
  return tokens;
}

std::vector<string> PageTokens(MockAthena &athena) {
  std::vector<string> tokens;
  for (const auto &body : athena.Bodies("GetQueryResults")) {
    tokens.push_back(MockAthena::Field(body, "NextToken"));
  }
  return tokens;
}

int64_t Delay(const string &retry_line) {
  const auto at = retry_line.rfind("retrying in ");
  return at == string::npos ? -1 : std::stoll(retry_line.substr(at + 12));
}

int64_t Slept(FedTestDB &t) {
  int64_t total = 0;
  for (const auto ms : t.clock->Sleeps()) {
    total += ms;
  }
  return total;
}

void CheckNoTransportRetries(FedTestDB &t, const string &op) {
  for (const auto &request : t.http->RequestsFor(op)) {
    Check(request.transport_retries == 0, op + " asks DuckDB for zero transport retries: the policy owns them");
  }
}

void CheckOneRetryLine(FedTestDB &t, const string &op, const FakeResponse &failure) {
  const auto status = failure.request_error.empty() ? failure.status : -1;
  const auto detail =
      failure.request_error.empty() ? MockAthena::Field(failure.body, "Message") : failure.request_error;
  const auto lines = RetryLogLines(t);
  Check(
      lines.size() == 1 && Contains(lines[0], Request(op) + " returned HTTP status " + std::to_string(status)) &&
          Contains(lines[0], ", attempt 1 of " + ATTEMPTS_TEXT + ", retrying in ") &&
          (detail.empty() || !Contains(lines[0], detail)),
      op + " logged its one retry with the status, the ordinal and the delay, without service text: " + Joined(lines));
}

void CheckWholeSleep(int64_t slept, const string &what) {
  Check(slept >= static_cast<int64_t>(duckdb::FEDERATION_RETRY_BASE_MS / 2) &&
            slept <= static_cast<int64_t>(duckdb::FEDERATION_RETRY_BASE_MS),
        what + ": one whole wait from the upper half of the first ceiling, cut by no cancel check: " +
            std::to_string(slept) + " ms");
}

void CheckSubmitFailedOnceIsRetriedWithItsToken(bool managed, const FakeResponse &failure, const string &answer) {
  ControlFixture f(managed);
  FailOnce(f.athena, "StartQueryExecution", failure);
  CheckEq(f.t.Scalar(READ_ORDERS), "3", answer + ": one failed submit does not fail the statement");
  const auto tokens = Tokens(f.athena);
  Check(f.athena.Count("StartQueryExecution") == 2 && f.athena.Submissions().size() == 1 && tokens.size() == 1 &&
            !tokens.begin()->empty(),
        answer + ": the submit is sent twice with one ClientRequestToken, so the service runs one execution");
  Check(f.athena.Stopped().empty(), "nothing is stopped");
  CheckNoTransportRetries(f.t, "StartQueryExecution");
  CheckOneRetryLine(f.t, "StartQueryExecution", failure);
}

}

FED_TEST(ControlCallSubmitThrottledOnceIsRetriedWithItsToken) {
  for (const bool managed : {true, false}) {
    CheckSubmitFailedOnceIsRetriedWithItsToken(managed, Throttled(), THROTTLED_ANSWER);
  }
}

FED_TEST(ControlCallSubmitUnansweredOnceIsResentWithItsToken) {
  for (const auto &lost : LostAnswers()) {
    for (const bool managed : {true, false}) {
      CheckSubmitFailedOnceIsRetriedWithItsToken(managed, lost.response, lost.text);
    }
  }
}

FED_TEST(ControlCallSubmitThatRanBeforeItsAnswerWasLostIsNotRunTwice) {
  ControlFixture f;
  idx_t shaped = 0;
  f.athena.shape_start = [&](FakeResponse &answer, const MockSubmission &) {
    if (shaped++ == 0) {
      answer = Unanswered();
    }
  };
  CheckEq(f.t.Scalar(READ_ORDERS), "3", "the statement completes on the resend");
  Check(
      f.athena.Count("StartQueryExecution") == 2 && f.athena.Submissions().size() == 1 && Tokens(f.athena).size() == 1,
      "the resend carries the first send's ClientRequestToken, so the service answers it with the execution it "
      "already created instead of running the statement twice");
  Check(f.athena.Stopped().empty(), "nothing is stopped");
  CheckOneRetryLine(f.t, "StartQueryExecution", Unanswered());
}

FED_TEST(ControlCallSubmitUnansweredTwiceFailsWithoutAnExecution) {
  for (const auto &lost : LostAnswers()) {
    ControlFixture f;
    f.athena.override_op["StartQueryExecution"] = lost.response;
    const auto error = f.t.QueryError(READ_ORDERS);
    Check(Contains(error, Request("StartQueryExecution") + lost.text) && !Contains(error, "attempts"),
          lost.text + ": a submit unanswered on its send and its one resend fails with the answer it got: " + error);
    Check(f.athena.Count("StartQueryExecution") == 2 && Tokens(f.athena).size() == 1 &&
              f.athena.Submissions().empty() && f.athena.Stopped().empty(),
          lost.text + ": two sends with one token, no execution and nothing to stop: " +
              std::to_string(f.athena.Count("StartQueryExecution")));
    Check(RetryLogLines(f.t).size() == 1, lost.text + ": one retry line for the one resend");
  }
}

FED_TEST(ControlCallSubmitAnsweredServerErrorAfterRunningIsNotRunTwice) {
  ControlFixture f;
  idx_t shaped = 0;
  f.athena.shape_start = [&](FakeResponse &answer, const MockSubmission &) {
    if (shaped++ == 0) {
      answer = FakeResponse::Error(500, "InternalServerException", "the answer was lost");
    }
  };
  CheckEq(f.t.Scalar(READ_ORDERS), "3", "the statement completes on the retry");
  Check(
      f.athena.Count("StartQueryExecution") == 2 && f.athena.Submissions().size() == 1 && Tokens(f.athena).size() == 1,
      "the retry carries the first send's ClientRequestToken, so the service answers it with the execution it "
      "already created instead of running the statement twice");
  Check(f.athena.Stopped().empty(), "nothing is stopped");
  CheckOneRetryLine(f.t, "StartQueryExecution",
                    FakeResponse::Error(500, "InternalServerException", "the answer was lost"));
}

FED_TEST(ControlCallWriteSubmitThrottledOnceRunsOnce) {
  ControlFixture f;
  f.athena.accept_writes = true;
  FailOnce(f.athena, "StartQueryExecution", Throttled());
  CheckEq(Answer(f.t.con, "CALL athena_execute('ath', 'CREATE TABLE sales.returns (id BIGINT)')"), "0",
          "a write submits through the retry and answers its count");
  Check(
      f.athena.Count("StartQueryExecution") == 2 && f.athena.Submissions().size() == 1 && Tokens(f.athena).size() == 1,
      "the write is sent twice with one ClientRequestToken and runs once");
  CheckOneRetryLine(f.t, "StartQueryExecution", Throttled());
}

FED_TEST(ControlCallSubmitPersistentThrottleFailsNamingTheAttempts) {
  ControlFixture f;
  f.athena.override_op["StartQueryExecution"] = Throttled();
  const auto error = f.t.QueryError(READ_ORDERS);
  Check(Contains(error, Request("StartQueryExecution") + " after " + ATTEMPTS_TEXT + " attempts, last failure" +
                            THROTTLED_ANSWER),
        "a throttle on every attempt fails the statement naming the attempts and the last answer: " + error);
  Check(f.athena.Count("StartQueryExecution") == ATTEMPTS && Tokens(f.athena).size() == 1 &&
            f.athena.Submissions().empty() && f.athena.Stopped().empty(),
        "every attempt carries the one token, no execution exists and nothing is stopped");
  Check(RetryLogLines(f.t).size() == ATTEMPTS - 1, "one retry line per wait");
  f.athena.accept_writes = true;
  const auto listed = ListingReads(f.athena);
  Check(Contains(f.t.QueryError("CALL athena_execute('ath', 'CREATE TABLE sales.returns (id BIGINT)')"),
                 " after " + ATTEMPTS_TEXT + " attempts, last failure"),
        "a write submit throttled on every attempt fails naming the attempts");
  f.athena.ClearOverride("StartQueryExecution");
  CheckEq(f.t.Scalar(READ_ORDERS), "3", "the catalog still reads");
  CheckEq(ListingReads(f.athena), listed, "a submit that never ran leaves the listing intact: no re-list");
}

FED_TEST(ControlCallSubmitRefusalIsNotRetried) {
  ControlFixture f;
  f.athena.override_op["StartQueryExecution"] =
      FakeResponse::Error(400, "InvalidRequestException", "statement refused");
  const auto error = f.t.QueryError(READ_ORDERS);
  Check(Contains(error,
                 Request("StartQueryExecution") + " answered HTTP 400 InvalidRequestException: statement refused") &&
            !Contains(error, "attempts"),
        "a refusal fails at once with the text it had before: " + error);
  Check(f.athena.Count("StartQueryExecution") == 1 && RetryLogLines(f.t).empty(), "one send and no retry line");
}

namespace {

void CheckPollFailedOnceKeepsTheQueryAndAddsOneWait(const FakeResponse &failure, const string &answer,
                                                    int64_t hinted_ms = 0) {
  ControlFixture f;
  f.athena.running_polls = 2;
  FailOnce(f.athena, "GetQueryExecution", failure);
  CheckEq(f.t.Scalar(READ_ORDERS), "3", answer + ": one failed poll does not fail the statement");
  Check(f.athena.Stopped().empty() && f.athena.Count("GetQueryExecution") == 4,
        "the failed poll is sent again, then the two running polls and the final one: " +
            std::to_string(f.athena.Count("GetQueryExecution")));
  CheckNoTransportRetries(f.t, "GetQueryExecution");
  CheckOneRetryLine(f.t, "GetQueryExecution", failure);
  const auto lines = RetryLogLines(f.t);
  const auto delay = lines.empty() ? -1 : Delay(lines[0]);
  Check(delay > 0 && Slept(f.t) == delay + 2,
        "the waits are the one retry delay plus one poll interval after each running poll, not a poll interval per "
        "attempt: slept " +
            std::to_string(Slept(f.t)) + " ms for a delay of " + std::to_string(delay) + " ms");
  if (hinted_ms) {
    Check(delay == hinted_ms, "the poll's wait honours the service's Retry-After: " + std::to_string(delay) + " ms");
  }
}

}

FED_TEST(ControlCallPollThrottledOnceKeepsTheQueryAndAddsOneWait) {
  auto busy = FakeResponse::Error(503, "ServiceUnavailableException", "busy");
  busy.headers.emplace_back("Retry-After", "3");
  CheckPollFailedOnceKeepsTheQueryAndAddsOneWait(Throttled(), THROTTLED_ANSWER);
  CheckPollFailedOnceKeepsTheQueryAndAddsOneWait(busy, " answered HTTP 503 ServiceUnavailableException: busy", 3000);
}

FED_TEST(ControlCallPollUnansweredOnceKeepsTheQueryAndAddsOneWait) {
  for (const auto &lost : LostAnswers()) {
    CheckPollFailedOnceKeepsTheQueryAndAddsOneWait(lost.response, lost.text);
  }
}

FED_TEST(ControlCallPollUnansweredTwiceFailsTheStatementAndStopsTheQuery) {
  for (const auto &lost : LostAnswers()) {
    ControlFixture f;
    f.athena.override_op["GetQueryExecution"] = lost.response;
    const auto error = f.t.QueryError(READ_ORDERS);
    Check(Contains(error, Request("GetQueryExecution") + lost.text) && !Contains(error, "attempts"),
          lost.text + ": the second unanswered poll fails the statement with the answer it got: " + error);
    Check(f.athena.Count("GetQueryExecution") == 2 && RetryLogLines(f.t).size() == 1 && f.athena.Stopped().size() == 1,
          lost.text + ": two sends, one retry line, then exactly one StopQueryExecution for the abandoned execution: " +
              std::to_string(f.athena.Count("GetQueryExecution")) + " sent, " +
              std::to_string(f.athena.Stopped().size()) + " stopped");
  }
}

FED_TEST(ControlCallOneResendCoversATimeoutAndALostConnectionTogether) {
  ControlFixture f;
  idx_t polls = 0;
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
    if (op == "GetQueryExecution") {
      f.athena.SetOverride(op, ++polls == 1 ? TimedOut() : Unanswered());
    }
  };
  const auto error = f.t.QueryError(READ_ORDERS);
  Check(Contains(error, Request("GetQueryExecution") + NO_ANSWER) && polls == 2 && f.athena.Stopped().size() == 1,
        "a 408 then a lost connection share the one resend, then the statement fails and the query is stopped: " +
            std::to_string(polls) + " polls: " + error);
}

FED_TEST(ControlCallAThrottledAndAnUnansweredPollInEitherOrderBothRetry) {
  for (const bool throttled_first : {true, false}) {
    ControlFixture f;
    idx_t polls = 0;
    f.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
      if (op != "GetQueryExecution") {
        return;
      }
      switch (++polls) {
        case 1:
          f.athena.SetOverride(op, throttled_first ? Throttled() : Unanswered());
          break;
        case 2:
          f.athena.SetOverride(op, throttled_first ? Unanswered() : Throttled());
          break;
        default:
          f.athena.ClearOverride(op);
      }
    };
    const string order =
        throttled_first ? "a throttled poll, then an unanswered one" : "an unanswered poll, then a throttled one";
    CheckEq(f.t.Scalar(READ_ORDERS), "3", order + ", then the answer");
    Check(polls == 3 && f.athena.Stopped().empty() && RetryLogLines(f.t).size() == 2,
          order + ": three sends and two retry lines, nothing stopped: " + std::to_string(polls) + " polls, " +
              Joined(RetryLogLines(f.t)));
  }
}

FED_TEST(ControlCallPollHoldCountsPollRetriesNotSubmitRetries) {
  struct Case {
    string op;
    idx_t nth;
    string retry_after;
    idx_t running_polls;
    string gaps;
    string what;
  };
  const Case cases[] = {
      {"GetQueryExecution", 1, "3", 17, "3000,20,40,80,160,200*9,400,800,1600,2000",
       "a first poll's 3 s retry wait counts toward the 5 s hold, so the setting holds for nine waits, not 24"},
      {"GetQueryExecution", 1, "6", 7, "6000,200,400,800,1600,2000*3",
       "a first poll retried past the hold starts its waits at the setting, not at 20 ms"},
      {"GetQueryExecution", 3, "6", 7, "20,40,6000,200,400,800,1600,2000",
       "a third poll retried past the hold resumes at the setting, never below it"},
      {"StartQueryExecution", 1, "3", 17, "20,40,80,160,200*13",
       "a submit's 3 s retry wait does not count, so the hold starts when the submit answers"}};
  for (const auto &c : cases) {
    ControlFixture f;
    f.t.Query("SET athena_poll_ms = 200");
    auto throttled = Throttled();
    throttled.headers.emplace_back("Retry-After", c.retry_after);
    f.athena.running_polls = c.running_polls;
    idx_t calls = 0;
    f.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
      if (op != c.op) {
        return;
      }
      if (++calls == c.nth) {
        f.athena.SetOverride(op, throttled);
      } else {
        f.athena.ClearOverride(op);
      }
    };
    CheckEq(f.t.Scalar(READ_ORDERS), "3", c.op + " throttled once: the statement still answers");
    f.athena.on_rpc = nullptr;
    const auto id = f.athena.Submissions().back().id;
    CheckEq(RunsOf(f.athena.PollGapsMs(id)), c.gaps, c.what);
    Check(f.athena.Stopped().empty(), c.op + " throttled once stops nothing");
  }
}

FED_TEST(ControlCallPollRetryWaitEndsAtACancelAndStopsTheQuery) {
  ControlFixture f;
  auto throttled = Throttled();
  throttled.headers.emplace_back("Retry-After", "5");
  f.athena.override_op["GetQueryExecution"] = throttled;
  f.t.clock->on_sleep = [&](TestClock::Duration) { f.t.con.Interrupt(); };
  const auto error = f.t.QueryError(READ_ORDERS);
  Check(Contains(error, "nterrupt") && !Contains(error, "attempts"),
        "a cancel in the poll's retry wait ends the statement as an interrupt: " + error);
  Check(f.athena.Count("GetQueryExecution") == 1 && f.t.clock->Sleeps() == std::vector<int64_t>{50},
        "the cancel is checked after the first 50 ms slice, before another poll");
  Check(f.athena.Stopped().size() == 1, "the execution the cancel abandoned is stopped");
}

namespace {

void CheckStopFailedOnceInACancelIsSentAgainAndLands(const FakeResponse &failure, const string &answer) {
  ControlFixture f;
  f.athena.never_finish = true;
  f.athena.override_op["StopQueryExecution"] = failure;
  idx_t polls = 0;
  idx_t stops = 0;
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
    if (op == "GetQueryExecution" && ++polls == 2) {
      f.t.con.Interrupt();
    }
    if (op == "StopQueryExecution" && ++stops == 2) {
      f.athena.ClearOverride(op);
    }
  };
  const auto error = f.t.QueryError(READ_ORDERS);
  Check(Contains(error, "nterrupt"), answer + ": the cancel still ends the statement: " + error);
  Check(stops == 2 && f.athena.Stopped().size() == 1,
        answer + ": the failed stop is sent again on the interrupted connection and lands: " + std::to_string(stops) +
            " sent, " + std::to_string(f.athena.Stopped().size()) + " stopped");
  const auto sleeps = f.t.clock->Sleeps();
  CheckWholeSleep(sleeps.empty() ? -1 : sleeps.back(), "the stop's wait");
  CheckNoTransportRetries(f.t, "StopQueryExecution");
  CheckOneRetryLine(f.t, "StopQueryExecution", failure);
}

}

FED_TEST(ControlCallStopThrottledOnceInACancelIsSentAgainAndLands) {
  CheckStopFailedOnceInACancelIsSentAgainAndLands(Throttled(), THROTTLED_ANSWER);
}

FED_TEST(ControlCallStopUnansweredOnceInACancelIsSentAgainAndLands) {
  for (const auto &lost : LostAnswers()) {
    CheckStopFailedOnceInACancelIsSentAgainAndLands(lost.response, lost.text);
  }
}

namespace {

void CheckTimeoutReReadFailedOnceStillReadsTheFinalState(const FakeResponse &failure, const string &answer) {
  ControlFixture f;
  f.t.Query("SET athena_poll_ms = 100");
  f.t.Query("SET athena_timeout_seconds = 1");
  f.athena.never_finish = true;
  idx_t rereads = 0;
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
    if (op == "StopQueryExecution") {
      f.athena.never_finish = false;
      f.athena.SetOverride("GetQueryExecution", failure);
    } else if (op == "GetQueryExecution" && !f.athena.never_finish && ++rereads == 2) {
      f.athena.ClearOverride(op);
    }
  };
  CheckEq(f.t.Scalar(READ_ORDERS), "3",
          answer + ": a statement that ended before the stop took effect answers although the re-read failed once");
  Check(f.athena.Stopped().size() == 1 && rereads == 2, answer + ": one stop, then the failed re-read and its retry");
  Check(Contains(Joined(LogLines(f.t, "Athena query: execution")), "ended SUCCEEDED before the stop took effect"),
        "the late completion is logged");
  CheckOneRetryLine(f.t, "GetQueryExecution", failure);
}

}

FED_TEST(ControlCallTimeoutReReadThrottledOnceStillReadsTheFinalState) {
  CheckTimeoutReReadFailedOnceStillReadsTheFinalState(Throttled(), THROTTLED_ANSWER);
}

FED_TEST(ControlCallTimeoutReReadUnansweredOnceStillReadsTheFinalState) {
  for (const auto &lost : LostAnswers()) {
    CheckTimeoutReReadFailedOnceStillReadsTheFinalState(lost.response, lost.text);
  }
}

FED_TEST(ControlCallUnansweredSendAtTheLastAttemptIsNotResent) {
  ControlFixture f;
  idx_t polls = 0;
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
    if (op == "GetQueryExecution") {
      f.athena.SetOverride(op, ++polls < ATTEMPTS ? Throttled() : Unanswered());
    }
  };
  const auto error = f.t.QueryError(READ_ORDERS);
  Check(
      Contains(error, Request("GetQueryExecution") + " after " + ATTEMPTS_TEXT + " attempts, last failure" + NO_ANSWER),
      "four throttles and then a lost connection exhaust the budget without a sixth send: " + error);
  Check(polls == ATTEMPTS && f.athena.Stopped().size() == 1 && RetryLogLines(f.t).size() == ATTEMPTS - 1,
        "the attempts, one retry line per wait, then exactly one StopQueryExecution: " + std::to_string(polls) +
            " polls, " + std::to_string(RetryLogLines(f.t).size()) + " retry lines");
}

FED_TEST(ControlCallStopRetriesSurviveTheCancelledStatement) {
  for (const string cancellation : {"interrupt", "deadline", "none"}) {
    for (const bool persistent : {false, true}) {
      ControlFixture f;
      const auto config = duckdb::FederationAthenaResolveConfig(&f.t.Context(), "athena://us-east-1", nullptr);
      const string label = cancellation + (persistent ? ", every answer a 500" : ", one throttle");
      auto failure = persistent ? FakeResponse::Error(500, "InternalServerException", "busy") : Throttled();
      failure.headers.emplace_back("Retry-After", "20");
      if (persistent) {
        f.athena.override_op["StopQueryExecution"] = failure;
      } else {
        FailOnce(f.athena, "StopQueryExecution", failure);
      }
      f.t.InTransaction([&](duckdb::ClientContext &context) {
        if (cancellation == "interrupt") {
          context.Interrupt();
        } else if (cancellation == "deadline") {
          context.query_deadline = 1;
        }
        CheckNoThrow([&] { duckdb::FederationAthenaStop(context, config, "qid-7"); },
                     label + ": the stop's retries survive the cancelled statement and an exhausted stop is skipped");
        context.query_deadline = duckdb::optional_idx();
      });
      const auto sends = persistent ? ATTEMPTS : 2;
      Check(f.athena.Count("StopQueryExecution") == sends && f.athena.Stopped().size() == (persistent ? 0 : 1),
            label + ": the stop is sent " + std::to_string(sends) +
                " times: " + std::to_string(f.athena.Count("StopQueryExecution")));
      const auto sleeps = f.t.clock->Sleeps();
      Check(sleeps.size() == sends - 1,
            label + ": one wait per retry, each a whole sleep: " + std::to_string(sleeps.size()));
      CheckWholeSleep(sleeps.empty() ? -1 : sleeps[0],
                      label + ": the first wait comes from the ceiling, not from the Retry-After hint");
    }
  }
}

namespace {

void CheckDescribeCallFailedOnceIsRetried(const FakeResponse &failure, const string &answer) {
  PagedControlFixture f;
  FailOnce(f.athena, "GetQueryResults", failure);
  CheckEq(Joined(f.t.Rows(PAGED_IDS)), "1;2;3", answer + ": a failed describe call does not fail the paged read");
  CheckNoTransportRetries(f.t, "GetQueryResults");
  CheckOneRetryLine(f.t, "GetQueryResults", failure);
  const auto config = duckdb::FederationAthenaResolveConfig(&f.t.Context(), "athena://us-east-1", nullptr);
  FailOnce(f.athena, "GetQueryResults", failure);
  duckdb::FederationAthenaHttpError http_error{400, "stale"};
  f.t.InTransaction([&](duckdb::ClientContext &context) {
    duckdb::FederationAthenaQueryResults(context, config, f.athena.Submissions().back().id, 2, string(), &http_error);
  });
  Check(http_error.status == -1 && http_error.body.empty(),
        answer + ": a describe call that succeeds on its retry reports no failed answer to its caller: " +
            std::to_string(http_error.status) + " " + http_error.body);
}

}

FED_TEST(ControlCallDescribeCallThrottledOnceIsRetried) {
  CheckDescribeCallFailedOnceIsRetried(Throttled(), THROTTLED_ANSWER);
}

FED_TEST(ControlCallDescribeCallUnansweredOnceIsRetried) {
  for (const auto &lost : LostAnswers()) {
    CheckDescribeCallFailedOnceIsRetried(lost.response, lost.text);
  }
}

namespace {

void CheckFailedResultPageIsSentAgainWithItsToken(const FakeResponse &failure, const string &answer) {
  PagedControlFixture f;
  f.athena.query_results_page_rows = 1;
  CheckEq(Joined(f.t.Rows(PAGED_IDS)), "1;2;3", "the paged read without a failure");
  const auto untouched = PageTokens(f.athena);
  f.t.http->ClearRequests();
  bool failed = false;
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &request) {
    if (op == "GetQueryResults" && !failed && Contains(request.body, MockAthena::Token(1))) {
      failed = true;
      f.athena.SetOverride(op, failure);
    } else {
      f.athena.ClearOverride(op);
    }
  };
  CheckEq(Joined(f.t.Rows(PAGED_IDS)), "1;2;3",
          answer + ": every row arrives once through the failed page: none skipped, none duplicated");
  auto tokens = PageTokens(f.athena);
  const auto repeated = std::find(tokens.begin(), tokens.end(), MockAthena::Token(1));
  Check(failed && repeated != tokens.end() && std::next(repeated) != tokens.end() &&
            *std::next(repeated) == MockAthena::Token(1),
        answer + ": the failed page is sent again with its own token: " + Joined(tokens));
  if (repeated != tokens.end()) {
    tokens.erase(repeated);
  }
  Check(tokens == untouched,
        "and the page sequence is otherwise the untouched one: " + Joined(tokens) + " against " + Joined(untouched));
  CheckOneRetryLine(f.t, "GetQueryResults", failure);
}

}

FED_TEST(ControlCallThrottledResultPageIsSentAgainWithItsToken) {
  CheckFailedResultPageIsSentAgainWithItsToken(Throttled(), THROTTLED_ANSWER);
}

FED_TEST(ControlCallUnansweredResultPageIsSentAgainWithItsToken) {
  for (const auto &lost : LostAnswers()) {
    CheckFailedResultPageIsSentAgainWithItsToken(lost.response, lost.text);
  }
}

FED_TEST(ControlCallSecondCursorOfOneFragmentThrottledOnceIsRetried) {
  ControlFixture f(false, {string("SET ") + FETCHER + " = 'GetQueryResults'", "SET threads = 1"});
  const string twice =
      "WITH q AS NOT MATERIALIZED (SELECT id FROM athena_query('ath', 'SELECT id FROM sales.orders')) SELECT count(*) "
      "FROM q a, q b";
  CheckEq(f.t.Scalar(twice), "9", "one fragment read by two cursors without a throttle");
  const auto untouched = f.athena.Count("GetQueryResults");
  Check(f.athena.Submissions().size() == 1, "one execution shared by both cursors");
  f.t.http->ClearRequests();
  idx_t pages = 0;
  bool failed = false;
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &request) {
    if (op == "GetQueryResults" && Contains(request.body, "\"MaxResults\":1000") && ++pages == 2 && !failed) {
      failed = true;
      f.athena.SetOverride(op, Throttled());
    } else {
      f.athena.ClearOverride(op);
    }
  };
  CheckEq(f.t.Scalar(twice), "9", "the second cursor's throttled first page is sent again: no row lost or doubled");
  Check(failed && f.athena.Count("GetQueryResults") == untouched + 1 && f.athena.Submissions().size() == 2,
        "one call more than the untouched read and again one execution shared by both cursors: " +
            std::to_string(f.athena.Count("GetQueryResults")) + " against " + std::to_string(untouched));
  CheckOneRetryLine(f.t, "GetQueryResults", Throttled());
}

namespace {

void CheckPreparedStatementLookupFailedOnceIsRetried(const FakeResponse &failure, const string &answer) {
  ControlFixture f;
  f.athena.accept_writes = true;
  f.athena.prepared_statements["pi"] = "INSERT INTO sales.orders VALUES (4, 'Initech', 40.00, DATE '2026-01-04')";
  FailOnce(f.athena, "GetPreparedStatement", failure);
  auto handle = f.t.con.Prepare("SELECT * FROM athena_query('ath', 'EXECUTE pi')");
  Check(!handle->HasError() && f.athena.Count("GetPreparedStatement") == 2 && f.athena.Submissions().empty(),
        answer + ": binding an EXECUTE asks for the prepared statement's text again after one failure: " +
            handle->GetError());
  CheckOneRetryLine(f.t, "GetPreparedStatement", failure);
}

}

FED_TEST(ControlCallPreparedStatementLookupThrottledOnceIsRetried) {
  CheckPreparedStatementLookupFailedOnceIsRetried(Throttled(), THROTTLED_ANSWER);
}

FED_TEST(ControlCallPreparedStatementLookupUnansweredOnceIsRetried) {
  for (const auto &lost : LostAnswers()) {
    CheckPreparedStatementLookupFailedOnceIsRetried(lost.response, lost.text);
  }
}

namespace {

void CheckStatementLifecycleSurvivesOneFailurePerCall(const FakeResponse &failure) {
  ControlFixture f(true, {"SET threads = 1"});
  std::map<string, idx_t> seen;
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
    if ((op == "StartQueryExecution" || op == "GetQueryExecution") && seen[op]++ == 0) {
      f.athena.SetOverride(op, failure);
    } else {
      f.athena.ClearOverride(op);
    }
  };
  NoPushdown(f.t);
  struct Step {
    string sql;
    string scalar;
    idx_t rows;
  };
  const std::vector<Step> steps = {
      {"PREPARE counted AS " + READ_ORDERS, "", 0},
      {"EXECUTE counted", "3", 1},
      {"EXECUTE counted", "3", 1},
      {"DESCRIBE ath.sales.orders", "", 4},
      {"EXPLAIN SELECT * FROM ath.sales.orders", "", 1},
      {"SET athena_poll_ms = 2", "", 0},
      {"SELECT count(*) FROM (SELECT id FROM ath.sales.orders UNION ALL SELECT id FROM ath.sales.orders)", "6", 1}};
  idx_t submitted = 0;
  idx_t retry_lines = 0;
  for (const auto &step : steps) {
    seen.clear();
    if (step.scalar.empty()) {
      auto result = f.t.Query(step.sql);
      Check(!result->HasError() && result->RowCount() == step.rows,
            step.sql + ": " + std::to_string(result->RowCount()) + " row(s): " + result->GetError());
    } else {
      CheckEq(f.t.Scalar(step.sql), step.scalar, step.sql);
    }
    const auto submissions = f.athena.Submissions().size();
    const auto lines = RetryLogLines(f.t).size();
    Check(lines - retry_lines == (submissions > submitted ? 2 : 0),
          step.sql +
              ": a step that submits meets one failed submit and one failed poll, a step that submits "
              "nothing meets none: " +
              std::to_string(submissions - submitted) + " submission(s), " + std::to_string(lines - retry_lines) +
              " retry line(s)");
    submitted = submissions;
    retry_lines = lines;
  }
  Check(f.athena.Stopped().empty(), "no execution is stopped through the lifecycle");
}

}

FED_TEST(ControlCallStatementLifecycleSurvivesOneThrottlePerCall) {
  CheckStatementLifecycleSurvivesOneFailurePerCall(Throttled());
}

FED_TEST(ControlCallStatementLifecycleSurvivesOneUnansweredSendPerCall) {
  for (const auto &lost : LostAnswers()) {
    CheckStatementLifecycleSurvivesOneFailurePerCall(lost.response);
  }
}
