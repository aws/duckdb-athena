// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <future>
#include <set>

#include "mock_athena.hpp"

using namespace fedtest;
using duckdb::idx_t;
using std::string;

namespace duckdb {

struct HTTPTransportManagerTestHelper {
  static idx_t AdmissionWaiters(HTTPTransportManager &manager) {
    annotated_lock_guard<annotated_mutex> guard(manager.lock);
    return manager.clients.AdmissionWaiters();
  }
};

}

namespace {

constexpr auto POST = duckdb::RequestType::POST_REQUEST;
constexpr auto GET = duckdb::RequestType::GET_REQUEST;
const string READ_ORDERS = "SELECT count(*) FROM ath.sales.orders";
const string SELECT_ORDERS = "SELECT * FROM ath.sales.orders";

std::set<string> Distinct(const std::vector<string> &ids) { return {ids.begin(), ids.end()}; }

void CheckOneConnection(const std::vector<string> &first, const std::vector<string> &then, const string &what) {
  Check(!first.empty() && Distinct(first).size() == 1 && Distinct(then) == Distinct(first),
        what + ": " + Joined(first) + " then " + Joined(then));
}

void CheckFreshConnection(const std::vector<string> &first, const std::vector<string> &then, const string &what) {
  Check(Distinct(first).size() == 1 && Distinct(then).size() == 1 && Distinct(first) != Distinct(then),
        what + ": " + Joined(first) + " then " + Joined(then));
}

void CheckStepLeavesItsConnection(const string &step, const string &statement) {
  AttachedWorkGroup f(true);
  duckdb::Connection second(f.t.db);
  second.Query("SET athena_poll_ms = 1");
  const auto before_step = f.t.http->Requests().size();
  auto stepped = second.Query(step);
  Check(!stepped->HasError(), step + " runs: " + (stepped->HasError() ? stepped->GetError() : string()));
  const auto by_step = f.t.http->Connections(POST, before_step);
  const auto before_statement = f.t.http->Requests().size();
  auto ran = second.Query(statement);
  Check(!ran->HasError() && ValueAt(*ran, 0, 0).ToString() == "3", statement + " reads after " + step);
  CheckOneConnection(by_step, f.t.http->Connections(POST, before_statement),
                     step + " leaves its connection to the statement after it");
}

std::future<duckdb::FederationHttpResult> HoldOnePooledRequest(duckdb::DatabaseInstance &db) {
  const string url = "https://athena.us-east-1.amazonaws.com/";
  return std::async(std::launch::async, [&db, url] {
    return duckdb::FederationHttpPost(nullptr, url, "{\"WorkGroup\":\"primary\"}", "application/x-amz-json-1.1",
                                      {{"X-Amz-Target", "AmazonAthena.GetWorkGroup"}},
                                      duckdb::FederationTransportRetries::DUCKDB, UnpinnedSession(db, url));
  });
}

bool WaitForAPoolWaiter(duckdb::DatabaseInstance &db) {
  auto &manager = duckdb::DBConfig::GetConfig(db).GetHTTPTransportManager();
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (duckdb::HTTPTransportManagerTestHelper::AdmissionWaiters(manager) == 0) {
    if (std::chrono::steady_clock::now() > deadline) {
      return false;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  return true;
}

}

FED_TEST(AthenaAttachLeavesItsConnectionToTheStatementsAfterIt) {
  AttachedWorkGroup f(true);
  const auto by_attach = f.t.http->Connections(POST);
  const auto before = f.t.http->Requests().size();
  CheckEq(f.t.Scalar(READ_ORDERS), "3", "a first read");
  CheckEq(f.t.Scalar(READ_ORDERS), "3", "a second read");
  Check(by_attach.size() > 1, "ATTACH sends more than one request: " + Joined(by_attach));
  CheckOneConnection(by_attach, f.t.http->Connections(POST, before),
                     "ATTACH keeps one connection and both statements use it");
}

FED_TEST(AthenaDescribeLeavesItsConnectionToTheNextStatement) {
  CheckStepLeavesItsConnection("DESCRIBE ath.sales.orders", READ_ORDERS);
}

FED_TEST(AthenaExplainLeavesItsConnectionToTheNextStatement) {
  CheckStepLeavesItsConnection("EXPLAIN " + READ_ORDERS, READ_ORDERS);
}

FED_TEST(AthenaPrepareLeavesItsConnectionToItsExecute) {
  CheckStepLeavesItsConnection("PREPARE counted AS " + READ_ORDERS, "EXECUTE counted");
}

FED_TEST(AthenaSecondConnectionSharesTheDatabasesConnection) {
  AttachedWorkGroup f(true);
  CheckEq(f.t.Scalar(READ_ORDERS), "3", "the first connection reads");
  const auto first = f.t.http->Connections(POST);
  const auto seen = f.t.http->Requests().size();
  duckdb::Connection second(f.t.db);
  second.Query("SET athena_poll_ms = 1");
  auto result = second.Query(READ_ORDERS);
  Check(!result->HasError() && ValueAt(*result, 0, 0).ToString() == "3", "the second connection reads too");
  CheckOneConnection(first, f.t.http->Connections(POST, seen),
                     "a second connection takes the connection the first one left in the database's pool");
}

FED_TEST(AthenaStatementLifecycleSharesOneConnection) {
  AttachedWorkGroup f(true);
  f.t.Query("PREPARE counted AS " + READ_ORDERS);
  CheckEq(f.t.Scalar("EXECUTE counted"), "3", "a prepared statement runs");
  CheckEq(f.t.Scalar("EXECUTE counted"), "3", "and runs again");
  f.t.Query("DESCRIBE ath.sales.orders");
  f.t.Query("EXPLAIN " + SELECT_ORDERS);
  f.t.Query("SET athena_poll_ms = 2");
  NoPushdown(f.t);
  CheckEq(
      f.t.Scalar("SELECT count(*) FROM (SELECT id FROM ath.sales.orders UNION ALL SELECT id FROM ath.sales.orders)"),
      "6", "two scans of one table in one statement");
  const auto ids = f.t.http->Connections(POST);
  Check(Distinct(ids).size() == 1,
        "PREPARE, EXECUTE twice, DESCRIBE, EXPLAIN, a SET and two scans share one connection: " + Joined(ids));
}

FED_TEST(AthenaRefusedRequestLeavesTheKeptConnectionUsable) {
  AttachedWorkGroup f(true);
  CheckEq(f.t.Scalar(READ_ORDERS), "3", "a read before the SET");
  const auto before = f.t.http->Connections(POST);
  f.t.Query("SET http_proxy = 'proxy.fedtest.example:8080'");
  Check(Contains(f.t.QueryError(SELECT_ORDERS), "http_proxy redirects it to a client-chosen proxy"),
        "a client-chosen proxy refuses the request before it is sent");
  f.t.Query("RESET http_proxy");
  CheckEq(f.t.Scalar(READ_ORDERS), "3", "a read after the RESET");
  CheckOneConnection(before, f.t.http->Connections(POST), "the refused statement leaves the kept connection in use");
}

FED_TEST(AthenaStatementAfterALostConnectionOpensAFreshOne) {
  AttachedWorkGroup f(true);
  CheckEq(f.t.Scalar(READ_ORDERS), "3", "a read on the first connection");
  const auto first = f.t.http->Connections(POST);
  FailOnce(f.athena, "GetQueryExecution", FakeResponse::TransportError(CONNECTION_RESET));
  const auto seen = f.t.http->Requests().size();
  CheckEq(f.t.Scalar(READ_ORDERS), "3", "the poll that lost its connection is resent and the statement completes");
  auto posts = f.t.http->Connections(POST, seen);
  Check(posts.size() > 2 && Distinct({posts[0], posts[1]}) == Distinct(first),
        "the submission and the lost poll went over the kept connection");
  posts.erase(posts.begin(), posts.begin() + 2);
  CheckFreshConnection(first, posts, "the resend and every request after it use a fresh connection");
  const auto next = f.t.http->Requests().size();
  CheckEq(f.t.Scalar(READ_ORDERS), "3", "the next statement runs");
  CheckOneConnection(posts, f.t.http->Connections(POST, next), "and keeps the fresh connection");
}

FED_TEST(AthenaPollThatLosesItsConnectionTwiceFailsTheStatement) {
  AttachedWorkGroup f(true);
  idx_t polls = 0;
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
    if (op == "GetQueryExecution" && ++polls == 1) {
      f.athena.override_op[op] = FakeResponse::TransportError(CONNECTION_RESET);
    }
  };
  Check(Contains(f.t.QueryError(READ_ORDERS), CONNECTION_RESET),
        "the statement whose poll lost its connection twice fails with the transport error");
  Check(polls == 2 && f.athena.Stopped().size() == 1,
        "the lost poll is resent once, and the query is stopped: " + std::to_string(polls) + " polls, " +
            std::to_string(f.athena.Stopped().size()) + " stopped");
}

FED_TEST(AthenaSubmissionThatLostItsKeptConnectionFailsTheStatement) {
  AttachedWorkGroup f(true);
  const auto first = f.t.http->Connections(POST);
  const auto submits = f.athena.Count("StartQueryExecution");
  f.athena.override_op["StartQueryExecution"] = FakeResponse::TransportError(CONNECTION_RESET);
  Check(Contains(f.t.QueryError(SELECT_ORDERS), CONNECTION_RESET),
        "a submission lost on its send and its one resend fails");
  Check(f.athena.Count("StartQueryExecution") == submits + 2 && f.athena.Submissions().empty(),
        "the lost submission is sent twice and no execution exists: " +
            std::to_string(f.athena.Count("StartQueryExecution") - submits));
  f.athena.override_op.erase("StartQueryExecution");
  const auto seen = f.t.http->Requests().size();
  CheckEq(f.t.Scalar(READ_ORDERS), "3", "a later statement succeeds");
  CheckFreshConnection(first, f.t.http->Connections(POST, seen),
                       "the later statement opens a fresh connection in place of the lost one");
}

FED_TEST(AthenaRefusedSubmissionIsNotResentAndKeepsTheConnection) {
  AttachedWorkGroup f(true);
  CheckEq(f.t.Scalar(READ_ORDERS), "3", "a read on the kept connection");
  const auto submits = f.athena.Count("StartQueryExecution");
  f.athena.override_op["StartQueryExecution"] =
      FakeResponse::Error(400, "InvalidRequestException", "statement refused");
  Check(Contains(f.t.QueryError(READ_ORDERS), "statement refused"), "the refused submission fails the statement");
  Check(f.athena.Count("StartQueryExecution") == submits + 1,
        "a refused submission is sent once: " + std::to_string(f.athena.Count("StartQueryExecution") - submits));
  f.athena.override_op.erase("StartQueryExecution");
  CheckEq(f.t.Scalar(READ_ORDERS), "3", "the next statement runs");
  const auto ids = f.t.http->Connections(POST);
  Check(Distinct(ids).size() == 1, "the refusal leaves the kept connection in use: " + Joined(ids));
}

FED_TEST(AthenaStopThatLostItsConnectionIsResentOnce) {
  AttachedWorkGroup f(true);
  f.athena.never_finish = true;
  idx_t polls = 0;
  idx_t stops = 0;
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
    if (op == "GetQueryExecution" && ++polls == 2) {
      f.t.con.Interrupt();
    } else if (op == "StopQueryExecution" && ++stops == 1) {
      f.athena.override_op[op] = FakeResponse::TransportError(CONNECTION_RESET);
    }
  };
  Check(Contains(f.t.QueryError(SELECT_ORDERS), "INTERRUPT"), "the cancel still ends the statement");
  Check(stops == 2 && f.athena.Stopped().empty(),
        "the StopQueryExecution whose connection was lost is sent once more and no further: " + std::to_string(stops) +
            " sent, " + std::to_string(f.athena.Stopped().size()) + " stopped");
}

FED_TEST(AthenaKeepAliveOffOpensAConnectionPerRequest) {
  AttachedWorkGroup f(true);
  CheckEq(f.t.Scalar(READ_ORDERS), "3", "a read with keep-alive on");
  f.t.Query("SET http_keep_alive = false");
  const auto seen = f.t.http->Requests().size();
  CheckEq(f.t.Scalar(READ_ORDERS), "3", "a read with http_keep_alive off");
  const auto off = f.t.http->Connections(POST, seen);
  Check(off.size() > 1 && Distinct(off).size() == off.size(),
        "with http_keep_alive off every request opens its own connection: " + Joined(off));
}

FED_TEST(AthenaCancelledStatementSubmitsOnTheKeptConnectionAndStopsOnItsOwn) {
  AttachedWorkGroup f(true);
  CheckEq(f.t.Scalar(READ_ORDERS), "3", "a read before the cancel");
  f.athena.never_finish = true;
  idx_t polls = 0;
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
    if (op == "GetQueryExecution" && ++polls == 3) {
      f.t.con.Interrupt();
    }
  };
  const auto error = f.t.QueryError(SELECT_ORDERS);
  Check(Contains(error, "INTERRUPT") && f.athena.Stopped().size() == 1,
        "the cancel stops the execution once: " + error);
  f.athena.never_finish = false;
  f.athena.on_rpc = nullptr;
  CheckEq(f.t.Scalar(READ_ORDERS), "3", "the next statement runs");
  std::vector<string> kept;
  std::vector<string> stops;
  for (const auto &request : f.t.http->Requests()) {
    if (request.type == POST) {
      (request.Operation() == "StopQueryExecution" ? stops : kept).push_back(std::to_string(request.connection));
    }
  }
  Check(Distinct(kept).size() == 1 && stops.size() == 1 && Distinct(kept).count(stops[0]) == 0,
        "the submissions and polls share the kept connection and the stop uses its own: " + Joined(kept) + " and " +
            Joined(stops));
}

FED_TEST(AthenaCancelsStopDoesNotWaitForAFullPool) {
  using namespace std::chrono_literals;
  AttachedWorkGroup f(true);
  f.t.Query("SET http_client_pool_capacity = 1");
  f.athena.never_finish = true;
  std::promise<void> release_holder;
  auto holder_release = release_holder.get_future().share();
  std::future<duckdb::FederationHttpResult> holder;
  idx_t polls = 0;
  bool queued = false;
  f.athena.on_rpc = [&](const string &operation, const RecordedRequest &) {
    if (operation == "GetWorkGroup") {
      holder_release.wait_for(30s);
    } else if (operation == "GetQueryExecution" && ++polls == 2) {
      holder = HoldOnePooledRequest(f.t.Instance());
      queued = WaitForAPoolWaiter(f.t.Instance());
      f.t.con.Interrupt();
    }
  };
  auto query = std::async(std::launch::async, [&] { return f.t.con.Query(SELECT_ORDERS); });
  const bool returned = query.wait_for(10s) == std::future_status::ready;
  const auto stopped = f.athena.Stopped().size();
  release_holder.set_value();
  auto result = query.get();
  Check(holder.valid() && holder.get().status == 200,
        "the request that takes the only pool slot completes once released");
  Check(queued, "that request queues for the only slot while the poll holds it, so it holds the slot next");
  Check(returned && stopped == 1,
        "the cancel's stop is sent and the statement returns while that request holds the slot");
  Check(result->HasError() && Contains(result->GetError(), "INTERRUPT"), "the cancel ends the statement");
}

FED_TEST(AthenaCsvRouteKeepsOneConnectionPerHost) {
  AttachedWorkGroup f;
  CheckEq(f.t.Scalar(READ_ORDERS), "3", "a first read over the CSV route");
  CheckEq(f.t.Scalar(READ_ORDERS), "3", "a second read over the CSV route");
  const auto posts = f.t.http->Connections(POST);
  const auto gets = f.t.http->Connections(GET);
  Check(
      gets.size() > 1 && Distinct(gets).size() == 1 && Distinct(posts).size() == 1 && Distinct(gets) != Distinct(posts),
      "the S3 reads share one kept connection and the Athena requests another: " + Joined(gets) + " and " +
          Joined(posts));
}

FED_TEST(AthenaCsvReadAfterALostConnectionRetriesOnAFreshOne) {
  AttachedWorkGroup f;
  CheckEq(f.t.Scalar(READ_ORDERS), "3", "a first read keeps its S3 connection");
  f.athena.shape_s3 = [](FakeResponse &response, const RecordedRequest &, idx_t nth) {
    if (nth == 2) {
      response = FakeResponse::TransportError(CONNECTION_RESET);
    }
  };
  CheckEq(f.t.Scalar(READ_ORDERS), "3", "the second read retries the S3 request that lost the kept connection");
  const auto gets = f.t.http->Connections(GET);
  Check(gets.size() == 3 && gets[0] == gets[1] && gets[2] != gets[1],
        "the S3 request that lost its kept connection is retried on a fresh one: " + Joined(gets));
}

FED_TEST(AthenaCancelDuringAPoolWaitStillSubmitsThenStops) {
  using namespace std::chrono_literals;
  AttachedWorkGroup f(true);
  f.athena.accept_writes = true;
  f.t.Query("SET http_client_pool_capacity = 1");
  std::promise<void> holder_entered;
  auto holder_ready = holder_entered.get_future();
  std::promise<void> release_holder;
  auto holder_release = release_holder.get_future().share();
  f.athena.on_rpc = [&](const string &operation, const RecordedRequest &) {
    if (operation == "GetWorkGroup") {
      holder_entered.set_value();
      holder_release.wait_for(30s);
    }
  };
  auto holder = HoldOnePooledRequest(f.t.Instance());
  const bool occupied = holder_ready.wait_for(10s) == std::future_status::ready;
  const auto seen = f.t.http->Requests().size();
  const auto submissions = f.athena.Submissions().size();
  auto query = std::async(std::launch::async, [&] {
    return f.t.con.Query("CALL athena_execute('ath', 'CREATE TABLE sales.cancelled_write (id BIGINT)')");
  });
  const bool waiting = WaitForAPoolWaiter(f.t.Instance()) && f.t.http->Requests().size() == seen;
  f.t.con.Interrupt();
  release_holder.set_value();
  const bool finished = query.wait_for(10s) == std::future_status::ready;
  Check(holder.get().status == 200, "the held read completes");
  auto result = query.get();
  const auto requests = f.t.http->Requests();
  Check(
      occupied && waiting && requests.size() > seen && requests[seen].Operation() == "StartQueryExecution",
      "the submission waits for the only pool slot, held by another request, before anything of the statement is sent");
  Check(finished && result->HasError() && Contains(result->GetError(), "INTERRUPT"),
        "the cancel made during the wait ends the statement once the slot frees");
  Check(f.athena.Submissions().size() == submissions + 1 && Contains(f.athena.LastQuery(), "cancelled_write"),
        "a known gap: the cancel does not hold the waiting write back, which is submitted when the slot frees");
  Check(f.athena.Stopped().size() == 1,
        "a StopQueryExecution is sent for it once, though a write that finished first stays done");
}
