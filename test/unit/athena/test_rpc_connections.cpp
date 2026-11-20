// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <future>
#include <set>

#include "mock_athena.hpp"

using namespace fedtest;
using duckdb::idx_t;
using std::string;

namespace {

constexpr auto POST = duckdb::RequestType::POST_REQUEST;
constexpr auto GET = duckdb::RequestType::GET_REQUEST;
const string READ_ORDERS = "SELECT count(*) FROM ath.sales.orders";
const string SELECT_ORDERS = "SELECT * FROM ath.sales.orders";

std::set<string> Distinct(const std::vector<string> &ids) { return {ids.begin(), ids.end()}; }

std::vector<string> ReadConnections(const FakeHttpUtil &http, size_t from = 0) {
  std::vector<string> ids;
  const auto requests = http.Requests();
  for (size_t i = from; i < requests.size(); ++i) {
    const auto operation = requests[i].Operation();
    if (requests[i].type == POST && operation != "StartQueryExecution" && operation != "StopQueryExecution") {
      ids.push_back(std::to_string(requests[i].connection));
    }
  }
  return ids;
}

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
  const auto by_step = ReadConnections(*f.t.http, before_step);
  const auto before_statement = f.t.http->Requests().size();
  auto ran = second.Query(statement);
  Check(!ran->HasError() && ValueAt(*ran, 0, 0).ToString() == "3", statement + " reads after " + step);
  CheckOneConnection(by_step, ReadConnections(*f.t.http, before_statement),
                     step + " leaves its connection to the statement after it");
}

}

FED_TEST(AthenaAttachLeavesItsConnectionToTheStatementsAfterIt) {
  AttachedWorkGroup f(true);
  const auto by_attach = ReadConnections(*f.t.http);
  const auto before = f.t.http->Requests().size();
  CheckEq(f.t.Scalar(READ_ORDERS), "3", "a first read");
  CheckEq(f.t.Scalar(READ_ORDERS), "3", "a second read");
  Check(by_attach.size() > 1, "ATTACH sends more than one request: " + Joined(by_attach));
  CheckOneConnection(by_attach, ReadConnections(*f.t.http, before),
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
  const auto first = ReadConnections(*f.t.http);
  const auto seen = f.t.http->Requests().size();
  duckdb::Connection second(f.t.db);
  second.Query("SET athena_poll_ms = 1");
  auto result = second.Query(READ_ORDERS);
  Check(!result->HasError() && ValueAt(*result, 0, 0).ToString() == "3", "the second connection reads too");
  CheckOneConnection(first, ReadConnections(*f.t.http, seen),
                     "a second connection takes the connection the first one left in the database's pool");
}

FED_TEST(AthenaStatementLifecycleSharesOneReadConnection) {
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
  const auto ids = ReadConnections(*f.t.http);
  Check(Distinct(ids).size() == 1,
        "PREPARE, EXECUTE twice, DESCRIBE, EXPLAIN, a SET and two scans share one connection: " + Joined(ids));
}

FED_TEST(AthenaRefusedRequestLeavesTheKeptConnectionUsable) {
  AttachedWorkGroup f(true);
  CheckEq(f.t.Scalar(READ_ORDERS), "3", "a read before the SET");
  const auto before = ReadConnections(*f.t.http);
  f.t.Query("SET http_proxy = 'proxy.fedtest.example:8080'");
  Check(Contains(f.t.QueryError(SELECT_ORDERS), "http_proxy redirects it to a client-chosen proxy"),
        "a client-chosen proxy refuses the request before it is sent");
  f.t.Query("RESET http_proxy");
  CheckEq(f.t.Scalar(READ_ORDERS), "3", "a read after the RESET");
  CheckOneConnection(before, ReadConnections(*f.t.http), "the refused statement leaves the kept connection in use");
}

FED_TEST(AthenaStatementAfterALostConnectionOpensAFreshOne) {
  AttachedWorkGroup f(true);
  CheckEq(f.t.Scalar(READ_ORDERS), "3", "a read on the first connection");
  const auto first = ReadConnections(*f.t.http);
  f.athena.override_op["GetQueryExecution"] = FakeResponse::TransportError(CONNECTION_RESET);
  Check(Contains(f.t.QueryError(SELECT_ORDERS), CONNECTION_RESET),
        "a lost connection fails the statement with the transport error, as before");
  f.athena.override_op.erase("GetQueryExecution");
  const auto seen = f.t.http->Requests().size();
  CheckEq(f.t.Scalar(READ_ORDERS), "3", "the next statement runs");
  CheckFreshConnection(first, ReadConnections(*f.t.http, seen),
                       "the lost connection is not reused, the next statement keeps a fresh one");
}

FED_TEST(AthenaPollThatLostItsKeptConnectionFailsTheStatement) {
  AttachedWorkGroup f(true);
  idx_t polls = 0;
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
    if (op == "GetQueryExecution" && ++polls == 1) {
      f.athena.override_op[op] = FakeResponse::TransportError(CONNECTION_RESET);
    }
  };
  Check(Contains(f.t.QueryError(READ_ORDERS), CONNECTION_RESET),
        "the statement whose poll lost its kept connection fails with the transport error");
  Check(polls == 1 && f.athena.Stopped().size() == 1,
        "the lost poll is not resent, and the query is stopped: " + std::to_string(polls) + " polls, " +
            std::to_string(f.athena.Stopped().size()) + " stopped");
}

FED_TEST(AthenaLostSubmissionDoesNotInvalidateTheReadPool) {
  AttachedWorkGroup f(true);
  const auto reads = ReadConnections(*f.t.http);
  f.athena.override_op["StartQueryExecution"] = FakeResponse::TransportError(CONNECTION_RESET);
  Check(Contains(f.t.QueryError(SELECT_ORDERS), CONNECTION_RESET), "a lost submission fails without being resent");
  Check(f.athena.Count("StartQueryExecution") == 1, "the failed submission is attempted once");
  f.athena.override_op.erase("StartQueryExecution");
  CheckEq(f.t.Scalar(READ_ORDERS), "3", "a later statement succeeds");
  CheckOneConnection(reads, ReadConnections(*f.t.http), "the dedicated failure leaves the read pool usable");
}

FED_TEST(AthenaStopThatLostItsConnectionIsNotResent) {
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
  Check(stops == 1 && f.athena.Stopped().empty(),
        "the StopQueryExecution whose connection was lost is sent once and not resent: " + std::to_string(stops) +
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

FED_TEST(AthenaCancelledStatementLeavesTheConnectionReusable) {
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
  Check(Contains(error, "INTERRUPT"), "the cancel ends the statement: " + error);
  f.athena.never_finish = false;
  f.athena.on_rpc = nullptr;
  CheckEq(f.t.Scalar(READ_ORDERS), "3", "the next statement runs");
  const auto ids = ReadConnections(*f.t.http);
  Check(Distinct(ids).size() == 1,
        "the cancelled statement and the next one stay on the kept connection: " + Joined(ids));
  const auto reads = Distinct(ids);
  std::set<idx_t> dedicated;
  for (const auto &operation : {"StartQueryExecution", "StopQueryExecution"}) {
    for (const auto &request : f.t.http->RequestsFor(operation)) {
      Check(reads.count(std::to_string(request.connection)) == 0 && dedicated.insert(request.connection).second,
            string(operation) + " uses its own connection outside the read pool");
    }
  }
}

FED_TEST(AthenaCsvRouteKeepsOneConnectionPerHost) {
  AttachedWorkGroup f;
  CheckEq(f.t.Scalar(READ_ORDERS), "3", "a first read over the CSV route");
  CheckEq(f.t.Scalar(READ_ORDERS), "3", "a second read over the CSV route");
  const auto posts = ReadConnections(*f.t.http);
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

FED_TEST(AthenaSubmissionAndCancellationDoNotWaitForReadPoolCapacity) {
  using namespace std::chrono_literals;
  AttachedWorkGroup f(true);
  f.athena.accept_writes = true;
  f.t.Query("SET http_client_pool_capacity = 1");
  std::promise<void> holder_entered;
  auto holder_ready = holder_entered.get_future();
  std::promise<void> release_holder;
  auto holder_release = release_holder.get_future().share();
  std::promise<void> submission_entered;
  auto submission_ready = submission_entered.get_future();
  std::promise<void> release_submission;
  auto submission_release = release_submission.get_future().share();
  std::atomic<bool> interrupted{false};
  std::atomic<bool> submitted_after_interrupt{false};
  f.athena.on_rpc = [&](const string &operation, const RecordedRequest &) {
    if (operation == "GetWorkGroup") {
      holder_entered.set_value();
      holder_release.wait_for(10s);
    } else if (operation == "StartQueryExecution") {
      submitted_after_interrupt = interrupted.load();
      submission_entered.set_value();
      submission_release.wait_for(10s);
    }
  };
  const string url = "https://athena.us-east-1.amazonaws.com/";
  auto session = UnpinnedSession(f.t.Instance(), url);
  auto holder = std::async(std::launch::async, [&] {
    return duckdb::FederationHttpPost(nullptr, url, "{\"WorkGroup\":\"primary\"}", "application/x-amz-json-1.1",
                                      {{"X-Amz-Target", "AmazonAthena.GetWorkGroup"}},
                                      duckdb::FederationTransportRetries::DUCKDB, std::move(session));
  });
  const bool occupied = holder_ready.wait_for(2s) == std::future_status::ready;
  auto query = std::async(std::launch::async, [&] {
    return f.t.con.Query("CALL athena_execute('ath', 'CREATE TABLE sales.cancelled_write (id BIGINT)')");
  });
  const bool submitted = submission_ready.wait_for(2s) == std::future_status::ready;
  interrupted = true;
  f.t.con.Interrupt();
  release_submission.set_value();
  const bool cancelled = query.wait_for(2s) == std::future_status::ready;
  release_holder.set_value();
  Check(holder.get().status == 200, "the held read completes");
  auto result = query.get();
  Check(occupied, "the read occupies the only pool slot");
  Check(submitted, "submission reaches the provider while the read pool is full");
  Check(cancelled, "cancellation finishes before read-pool capacity is released");
  Check(!submitted_after_interrupt, "no submission is dispatched after the interrupt");
  Check(result->HasError() && Contains(result->GetError(), "INTERRUPT"), "the public write reports cancellation");
  Check(f.athena.Stopped().size() == 1, "the execution returned by the in-flight submission is stopped once");
}
