// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <algorithm>
#include <chrono>
#include <thread>
#include <utility>

#include "aws/athena_client.hpp"
#include "duckdb/common/random_engine.hpp"
#include "mock_athena.hpp"

using namespace fedtest;
using duckdb::idx_t;
using std::string;

namespace {

const string ENDPOINT = "https://athena.us-east-1.amazonaws.com";
const idx_t ATTEMPTS = duckdb::FEDERATION_ATHENA_ATTEMPTS;
const string ATTEMPTS_TEXT = std::to_string(ATTEMPTS);
const string ORDERS_COUNT = "SELECT count(*) FROM ath.sales.orders";
const char *const METADATA_CALLS[] = {"GetWorkGroup", "ListDatabases", "ListTableMetadata"};
const uint64_t JITTER_SEED = 20261118;

string Request(const string &op) { return "Athena request: athena:" + op + " to " + ENDPOINT; }

struct MetadataFixture {
  MetadataFixture() : athena(t) {
    AddOrders(athena);
    FastPolling(t);
    t.Query("CALL enable_logging('athena')");
  }
  FedTestDB t;
  MockAthena athena;
};

struct PausedRetry {
  explicit PausedRetry(FedTestDB &t) {
    t.clock->on_sleep = [this](TestClock::Duration) {
      if (first.exchange(false)) {
        entered.Release();
        if (!release.WaitFor()) {
          throw std::runtime_error("retry was not released");
        }
      }
    };
  }
  ~PausedRetry() { release.Release(); }
  void Wait() { Check(entered.WaitFor(), "the loader entered its retry wait"); }
  Gate entered, release;
  std::atomic<bool> first{true};
};

struct ThrottledFirstLoad {
  MetadataFixture f;
  duckdb::Connection loading{f.t.db};
  duckdb::unique_ptr<PausedRetry> retry;
  string loader_error;
  std::thread loader;
  JoinOnExit join_loader{loader};

  ThrottledFirstLoad() {
    f.athena.override_op["ListTableMetadata"] = FakeResponse::Error(400, "ThrottlingException", "Rate exceeded");
    AttachAthena(f.t);
    retry = duckdb::make_uniq<PausedRetry>(f.t);
    loader = std::thread([this] { loader_error = Answer(loading, ORDERS_COUNT); });
    retry->Wait();
  }
};

void CreateConnectionSecret(duckdb::Connection &con, const string &field, bool restricted) {
  const auto material = [&](const string &name) -> string {
    return restricted && field == name ? "restricted" : "allowed";
  };
  auto secret =
      con.Query("CREATE SECRET identity IN connection (TYPE aws, KEY_ID '" + material("KEY_ID") + "', SECRET '" +
                material("SECRET") + "', SESSION_TOKEN '" + material("SESSION_TOKEN") + "', REGION 'us-east-1')");
  Check(!secret->HasError(), field + ": each connection has its own credentials");
}

void ThrottleThenDenyThenAnswer(MockAthena &athena, std::atomic<int> &calls) {
  athena.on_rpc = [&athena, &calls](const string &op, const RecordedRequest &) {
    if (op != "ListTableMetadata") {
      return;
    }
    const auto call = ++calls;
    if (call == 1) {
      auto throttle = FakeResponse::Error(400, "ThrottlingException", "Rate exceeded");
      throttle.headers.emplace_back("Retry-After", "1");
      athena.SetOverride(op, std::move(throttle));
    } else if (call == 2) {
      athena.SetOverride(op, FakeResponse::Error(400, "AccessDeniedException", "not permitted"));
    } else {
      athena.ClearOverride(op);
    }
  };
}

void CheckRetriedOnce(const string &op, FakeResponse failure, const string &answer) {
  MetadataFixture f;
  const auto status = failure.request_error.empty() ? failure.status : -1;
  const auto detail =
      failure.request_error.empty() ? MockAthena::Field(failure.body, "Message") : failure.request_error;
  FailOnce(f.athena, op, std::move(failure));
  AttachAthena(f.t);
  CheckEq(f.t.Scalar(ORDERS_COUNT), "3", op + ": one failed answer does not fail the statement");
  Check(f.athena.Count(op) == 2, op + " was sent twice: " + std::to_string(f.athena.Count(op)));
  for (const auto &request : f.t.http->RequestsFor(op)) {
    Check(request.transport_retries == 0, op + " asks DuckDB for zero transport retries: the policy owns them");
  }
  const auto lines = RetryLogLines(f.t);
  Check(
      lines.size() == 1 && Contains(lines[0], Request(op) + " returned HTTP status " + std::to_string(status)) &&
          Contains(lines[0], ", attempt 1 of " + ATTEMPTS_TEXT + ", retrying in ") && !Contains(lines[0], answer) &&
          (detail.empty() || !Contains(lines[0], detail)),
      op + " logged its one retry with the status, the ordinal and the delay, without service text: " + Joined(lines));
}

}  // namespace

FED_TEST(MetadataCallThrottledOnceIsRetried) {
  for (const auto *op : METADATA_CALLS) {
    CheckRetriedOnce(op, FakeResponse::Error(400, "ThrottlingException", "Rate exceeded"),
                     " answered HTTP 400 ThrottlingException: Rate exceeded");
  }
  CheckRetriedOnce("ListTableMetadata", FakeResponse::Error(400, "TooManyRequestsException", "Rate exceeded"),
                   " answered HTTP 400 TooManyRequestsException: Rate exceeded");
  CheckRetriedOnce("ListTableMetadata", FakeResponse::Error(429, "ThrottlingException", "Rate exceeded"),
                   " answered HTTP 429 ThrottlingException: Rate exceeded");
  CheckRetriedOnce(
      "ListTableMetadata",
      FakeResponse::Error(400, "MetadataException",
                          "Rate exceeded (Service: AWSGlue; Status Code: 400; Error Code: ThrottlingException)"),
      " answered HTTP 400 MetadataException: Rate exceeded (Service: AWSGlue; Status Code: 400; Error Code: "
      "ThrottlingException)");
  CheckRetriedOnce("ListTableMetadata",
                   FakeResponse::Error(400, "MetadataException",
                                       "Rate exceeded (Service: AmazonDataCatalog; Status Code: 400; Error Code: "
                                       "TooManyRequestsException)"),
                   " answered HTTP 400 MetadataException: Rate exceeded (Service: AmazonDataCatalog; Status Code: 400; "
                   "Error Code: TooManyRequestsException)");
}

FED_TEST(MetadataCallServerFailureOnceIsRetried) {
  CheckRetriedOnce("ListTableMetadata", FakeResponse::Error(503, "ServiceUnavailableException", "busy"),
                   " answered HTTP 503 ServiceUnavailableException: busy");
  CheckRetriedOnce("GetWorkGroup", FakeResponse::Error(500, "InternalServerException", "busy"),
                   " answered HTTP 500 InternalServerException: busy");
}

FED_TEST(MetadataCallUnansweredOnceIsRetried) {
  for (const auto *op : METADATA_CALLS) {
    CheckRetriedOnce(op, FakeResponse::TransportError("connection refused"), " did not answer: connection refused");
    CheckRetriedOnce(op, FakeResponse::Error(408, "RequestTimeout", "the request timed out"),
                     " answered HTTP 408 RequestTimeout: the request timed out");
  }
}

FED_TEST(MetadataCallUnansweredTwiceFailsWithTheTransportsMessage) {
  MetadataFixture f;
  f.athena.override_op["GetWorkGroup"] = FakeResponse::TransportError("connection refused");
  const auto error = f.t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena)");
  Check(
      Contains(error, Request("GetWorkGroup") + " did not answer: connection refused") && !Contains(error, "attempts"),
      "a send unanswered twice fails with the transport's message: " + error);
  Check(f.athena.Count("GetWorkGroup") == 2 && RetryLogLines(f.t).size() == 1,
        "two sends and one retry line: " + std::to_string(f.athena.Count("GetWorkGroup")));
}

FED_TEST(MetadataCallDataCatalogListingIsRetriedToo) {
  for (const auto &failure : {FakeResponse::Error(400, "ThrottlingException", "Rate exceeded"),
                              FakeResponse::TransportError("connection refused"),
                              FakeResponse::Error(408, "RequestTimeout", "the request timed out")}) {
    MetadataFixture f;
    f.athena.catalogs = {"AwsDataCatalog", "lake"};
    FailOnce(f.athena, "ListDataCatalogs", failure);
    const auto error = f.t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, Catalog 'nope')");
    Check(Contains(error, "The data catalogs Athena lists are AwsDataCatalog, lake") &&
              f.athena.Count("ListDataCatalogs") == 2 && RetryLogLines(f.t).size() == 1,
          "the refusal still names the catalogs after one failed ListDataCatalogs: " + error);
  }
}

FED_TEST(MetadataCallRefusalIsNotRetried) {
  const std::pair<int, const char *> refusals[] = {{400, "InvalidRequestException"},
                                                   {403, "AccessDeniedException"},
                                                   {404, "ResourceNotFoundException"},
                                                   {400, "MetadataException"}};
  for (const auto &refusal : refusals) {
    MetadataFixture f;
    f.athena.override_op["ListTableMetadata"] = FakeResponse::Error(refusal.first, refusal.second, "listing refused");
    AttachAthena(f.t);
    const auto error = f.t.QueryError(ORDERS_COUNT);
    const string answer =
        " answered HTTP " + std::to_string(refusal.first) + " " + refusal.second + ": listing refused";
    Check(Contains(error, Request("ListTableMetadata") + answer) && !Contains(error, "attempts"),
          "a refusal fails at once with the text it had before: " + error);
    Check(f.athena.Count("ListTableMetadata") == 1 && RetryLogLines(f.t).empty(), "one call and no retry line");
  }
}

FED_TEST(MetadataCallPersistentThrottleFailsNamingTheAttempts) {
  MetadataFixture f;
  f.athena.override_op["ListTableMetadata"] = FakeResponse::Error(400, "ThrottlingException", "Rate exceeded");
  AttachAthena(f.t);
  duckdb::RandomEngine::Get(f.t.Context()).SetSeed(JITTER_SEED);
  duckdb::RandomEngine replica;
  replica.SetSeed(JITTER_SEED);
  const auto error = f.t.QueryError(ORDERS_COUNT);
  Check(Contains(error, Request("ListTableMetadata") + " after " + ATTEMPTS_TEXT +
                            " attempts, last failure answered HTTP 400 ThrottlingException: Rate exceeded"),
        "a throttle on every attempt fails the statement naming the attempts and the last answer: " + error);
  const auto lines = RetryLogLines(f.t);
  Check(f.athena.Count("ListTableMetadata") == ATTEMPTS && lines.size() == ATTEMPTS - 1,
        "the policy's attempts and one retry line per wait: " + std::to_string(f.athena.Count("ListTableMetadata")));
  for (idx_t i = 0; i < lines.size(); i++) {
    const idx_t ceiling = std::min<idx_t>(duckdb::FEDERATION_RETRY_BASE_MS << i, duckdb::FEDERATION_RETRY_CAP_MS);
    const idx_t floor = ceiling / 2;
    const auto expected = floor + replica.NextRandomInteger64() % (ceiling - floor + 1);
    Check(Contains(lines[i], "retrying in " + std::to_string(expected) + " ms"),
          "wait " + std::to_string(i + 1) + " is the seeded draw from the upper half of " + std::to_string(ceiling) +
              " ms: " + lines[i]);
  }
}

FED_TEST(MetadataCallRetryWaitEndsAtACancel) {
  MetadataFixture f;
  auto throttled = FakeResponse::Error(400, "ThrottlingException", "Rate exceeded");
  throttled.headers.emplace_back("Retry-After", "5");
  f.athena.override_op["ListTableMetadata"] = throttled;
  AttachAthena(f.t);
  f.t.clock->on_sleep = [&](TestClock::Duration) { f.t.con.Interrupt(); };
  const auto error = f.t.QueryError(ORDERS_COUNT);
  Check(Contains(error, "nterrupt") && !Contains(error, "attempts"),
        "a cancel in the retry wait ends the statement as an interrupt: " + error);
  Check(f.athena.Count("ListTableMetadata") == 1 && f.t.clock->Sleeps() == std::vector<int64_t>{50},
        "the cancel is checked after the first 50 ms slice, before another request");
}

FED_TEST(MetadataCallWaitingConnectionCancelEndsInsideThePeersRetryWait) {
  const string waiters[] = {ORDERS_COUNT, "SELECT count(*) FROM duckdb_tables() WHERE database_name = 'ath'",
                            "SELECT count(*) FROM ath.sales.ordrs"};
  for (const auto &waiter : waiters) {
    MetadataFixture f;
    f.athena.override_op["ListTableMetadata"] = FakeResponse::Error(400, "ThrottlingException", "Rate exceeded");
    AttachAthena(f.t);
    duckdb::Connection other(f.t.db);
    PausedRetry retry(f.t);
    string first;
    std::thread loader([&] { first = Answer(other, ORDERS_COUNT); });
    JoinOnExit join_loader{loader};
    retry.Wait();
    std::atomic<bool> queued{false};
    f.t.clock->on_lock = [&](std::timed_mutex &) {
      queued = true;
      f.t.con.Interrupt();
      return false;
    };
    const auto error = f.t.QueryError(waiter);
    Check(queued && Contains(error, "nterrupt"),
          waiter + ": the waiting connection is cancelled while the loader remains paused: " + error);
    other.Interrupt();
    retry.release.Release();
    join_loader.thread.join();
    Check(Contains(first, "nterrupt"), waiter + ": the loader ends with its own cancel: " + first);
    Check(f.athena.Count("ListTableMetadata") == 1, waiter + ": neither connection lists again");
  }
}

FED_TEST(MetadataCallWaitingConnectionReadsTheSchemaThePeerInstalls) {
  MetadataFixture f;
  FailOnce(f.athena, "ListTableMetadata", FakeResponse::Error(400, "ThrottlingException", "Rate exceeded"));
  AttachAthena(f.t);
  duckdb::Connection other(f.t.db);
  PausedRetry retry(f.t);
  string first;
  std::thread loader([&] { first = Answer(other, ORDERS_COUNT); });
  JoinOnExit join_loader{loader};
  retry.Wait();
  std::atomic<bool> queued{false};
  f.t.clock->on_lock = [&](std::timed_mutex &lock) {
    queued = true;
    retry.release.Release();
    lock.lock();
    return true;
  };
  const auto second = Answer(f.t.con, ORDERS_COUNT);
  join_loader.thread.join();
  Check(queued, "the second connection reached the held schema lock");
  CheckEq(second, "3", "the waiting connection reads the schema the loader installs");
  CheckEq(first, "3", "the loading connection reads it too");
  Check(f.athena.Count("ListTableMetadata") == 2, "only the loader sends the listing and its retry");
}

FED_TEST(MetadataCallWaitersInheritTheFailedLoad) {
  ThrottledFirstLoad h;
  std::atomic<int> queued{0};
  h.f.t.clock->on_lock = [&](std::timed_mutex &lock) {
    if (++queued == 3) {
      h.retry->release.Release();
    }
    lock.lock();
    return true;
  };
  const string waiters[] = {ORDERS_COUNT, "SELECT count(*) FROM duckdb_tables() WHERE database_name = 'ath'",
                            "SELECT count(*) FROM ath.sales.ordrs"};
  duckdb::Connection w0(h.f.t.db), w1(h.f.t.db), w2(h.f.t.db);
  duckdb::Connection *cons[] = {&w0, &w1, &w2};
  string errors[3];
  std::thread runners[3];
  JoinOnExit join_runners[] = {{runners[0]}, {runners[1]}, {runners[2]}};
  for (int i = 0; i < 3; ++i) {
    runners[i] = std::thread([&, i] { errors[i] = Answer(*cons[i], waiters[i]); });
  }
  for (auto &runner : runners) {
    runner.join();
  }
  h.loader.join();
  Check(queued == 3, "all three connections queued before the failed load finished");
  Check(Contains(h.loader_error, "after " + ATTEMPTS_TEXT + " attempts"), "the loader exhausted its attempts");
  for (int i = 0; i < 3; ++i) {
    CheckEq(errors[i], h.loader_error, waiters[i] + ": the queued connection inherits the failed load");
  }
  Check(h.f.athena.Count("ListTableMetadata") == ATTEMPTS, "only the loader's attempts were sent");
  h.f.athena.ClearOverride("ListTableMetadata");
  CheckEq(h.f.t.Scalar(ORDERS_COUNT), "3", "a fresh statement loads the schema anew");
  Check(h.f.athena.Count("ListTableMetadata") == ATTEMPTS + 1, "the fresh statement sends one listing");
}

FED_TEST(MetadataCallWaitersWithDifferentCredentialsLoadForThemselves) {
  for (const string field : {"KEY_ID", "SECRET", "SESSION_TOKEN"}) {
    MetadataFixture f;
    AttachAthena(f.t);
    duckdb::Connection loading(f.t.db), waiting(f.t.db);
    CreateConnectionSecret(loading, field, true);
    CreateConnectionSecret(waiting, field, false);
    std::atomic<int> calls{0};
    ThrottleThenDenyThenAnswer(f.athena, calls);
    PausedRetry retry(f.t);
    string loader_error;
    std::thread loader([&] {
      auto result = loading.Query("DESCRIBE ath.sales.orders");
      loader_error = result->HasError() ? result->GetError() : string("ok");
    });
    JoinOnExit join_loader{loader};
    retry.Wait();
    std::atomic<bool> queued{false};
    f.t.clock->on_lock = [&](std::timed_mutex &lock) {
      queued = true;
      retry.release.Release();
      lock.lock();
      return true;
    };
    auto result = waiting.Query("DESCRIBE ath.sales.orders");
    join_loader.thread.join();
    Check(Contains(loader_error, "AccessDeniedException"), field + ": the loader receives its own refusal");
    Check(!result->HasError() && result->RowCount() > 0, field + ": the waiting connection loads its schema: " +
                                                             (result->HasError() ? result->GetError() : string("ok")));
    Check(queued, field + ": the second connection queued before the refusal");
    Check(calls == 3, field + ": the waiter sends its own metadata request");
  }
}

FED_TEST(MetadataCallThrottledMiddlePageKeepsItsToken) {
  MetadataFixture f;
  for (const char *name : {"returns", "shipments"}) {
    MockTable table;
    table.name = name;
    table.columns = {{"id", "bigint"}};
    f.athena.AddTable("sales", table, "SELECT 1::BIGINT AS id");
  }
  f.athena.page_size = 1;
  bool failed = false;
  f.athena.on_rpc = [&](const string &seen, const RecordedRequest &request) {
    if (seen == "ListTableMetadata" && !failed && Contains(request.body, MockAthena::Token(1))) {
      failed = true;
      f.athena.override_op["ListTableMetadata"] = FakeResponse::Error(400, "ThrottlingException", "Rate exceeded");
    } else {
      f.athena.override_op.erase("ListTableMetadata");
    }
  };
  AttachAthena(f.t);
  CheckEq(f.t.Scalar("SELECT count(*) FROM duckdb_tables() WHERE database_name = 'ath'"), "3",
          "every page's tables are listed once");
  std::vector<string> tokens;
  for (const auto &request : f.t.http->RequestsFor("ListTableMetadata")) {
    tokens.push_back(MockAthena::Field(request.body, "NextToken"));
  }
  Check(
      tokens.size() == 4 && tokens[0].empty() && tokens[1] == MockAthena::Token(1) &&
          tokens[2] == MockAthena::Token(1) && tokens[3] == MockAthena::Token(2),
      "the throttled second page is sent again with its own token and the listing resumes after it: " + Joined(tokens));
  Check(RetryLogLines(f.t).size() == 1, "one retry line");
}

FED_TEST(MetadataCallTwoSchemasRetryInParallel) {
  MetadataFixture f;
  MockTable staff;
  staff.name = "staff";
  staff.columns = {{"id", "bigint"}};
  f.athena.AddTable("hr", staff, "SELECT * FROM (VALUES (1::BIGINT), (2::BIGINT)) v(id)");
  f.athena.override_op["ListTableMetadata"] = FakeResponse::Error(400, "ThrottlingException", "Rate exceeded");
  AttachAthena(f.t);
  duckdb::Connection sales_con(f.t.db), hr_con(f.t.db);
  Gate both_waiting, release;
  std::atomic<int> waits{0};
  f.t.clock->on_sleep = [&](TestClock::Duration) {
    const auto wait = ++waits;
    if (wait <= 2) {
      if (wait == 2) {
        both_waiting.Release();
      }
      if (!release.WaitFor()) {
        throw std::runtime_error("parallel retries were not released");
      }
    }
  };
  string sales, hr;
  std::thread first([&] { sales = Answer(sales_con, ORDERS_COUNT); });
  std::thread second([&] { hr = Answer(hr_con, "SELECT count(*) FROM ath.hr.staff"); });
  JoinOnExit join_first{first};
  JoinOnExit join_second{second};
  Check(both_waiting.WaitFor(), "both schemas reached backoff before either retry was released");
  Check(f.athena.Count("ListTableMetadata") == 2, "each schema sent its first listing independently");
  f.athena.ClearOverride("ListTableMetadata");
  release.Release();
  join_first.thread.join();
  join_second.thread.join();
  CheckEq(sales, "3", "the first schema loads after its retry");
  CheckEq(hr, "2", "the second schema loads after its retry");
  Check(f.athena.Count("ListTableMetadata") == 4, "each schema's listing was sent twice");
}

FED_TEST(MetadataCallLoaderCancelDoesNotFailTheQueuedConnections) {
  MetadataFixture f;
  FailOnce(f.athena, "ListTableMetadata", FakeResponse::Error(400, "ThrottlingException", "Rate exceeded"));
  AttachAthena(f.t);
  duckdb::Connection loading(f.t.db);
  PausedRetry retry(f.t);
  string loader_error;
  std::thread loader([&] { loader_error = Answer(loading, ORDERS_COUNT); });
  JoinOnExit join_loader{loader};
  retry.Wait();
  std::atomic<bool> queued{false};
  f.t.clock->on_lock = [&](std::timed_mutex &lock) {
    queued = true;
    loading.Interrupt();
    retry.release.Release();
    lock.lock();
    return true;
  };
  const auto answer = Answer(f.t.con, ORDERS_COUNT);
  join_loader.thread.join();
  Check(queued, "the second connection queued before the loader was cancelled");
  CheckEq(answer, "3", "the queued connection loads the schema after the loader is cancelled");
  Check(Contains(loader_error, "nterrupt"), "the loader ends with its own cancel: " + loader_error);
  Check(f.athena.Count("ListTableMetadata") == 2, "the loader's request and the queued connection's request");
}

FED_TEST(MetadataCallExhaustedWrappedThrottleIsNotTakenForADroppedDatabase) {
  MetadataFixture f;
  f.athena.override_op["ListTableMetadata"] = FakeResponse::Error(
      400, "MetadataException", "Rate exceeded (Service: AWSGlue; Status Code: 400; Error Code: ThrottlingException)");
  AttachAthena(f.t);
  const auto listings = f.athena.Count("ListDatabases");
  const auto error = f.t.QueryError(ORDERS_COUNT);
  Check(Contains(error, " after " + ATTEMPTS_TEXT + " attempts, last failure answered HTTP 400 MetadataException"),
        "a wrapped throttle on every attempt fails the statement naming the attempts: " + error);
  Check(f.athena.Count("ListTableMetadata") == ATTEMPTS, "the policy's attempts were sent");
  Check(f.athena.Count("ListDatabases") == listings,
        "an exhausted retry is not taken for a dropped database, so the databases are not listed again: " +
            std::to_string(f.athena.Count("ListDatabases") - listings) + " extra listing(s)");
}
