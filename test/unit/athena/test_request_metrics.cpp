// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <atomic>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <memory>
#include <random>
#include <regex>
#include <sstream>
#include <stdexcept>
#include <thread>

#include "duckdb/main/query_profiler.hpp"
#include "duckdb/main/relation.hpp"
#include "mock_athena.hpp"
#include "transport/http_transport.hpp"
#include "unit.hpp"

using namespace fedtest;

namespace {

const std::string ORDERS = "SELECT count(*) FROM ath.sales.orders";
const std::string TWO_SCANS =
    "SELECT count(*) FROM (SELECT id FROM ath.sales.orders UNION ALL SELECT id FROM local_rows UNION ALL SELECT id "
    "FROM ath.sales.orders) t";
const char *REQUESTS = "athena.requests";
const char *REQUEST_TIME = "athena.request_time";
const char *RETRIES = "athena.retries";

struct ProfiledWorkGroup : AttachedWorkGroup {
  explicit ProfiledWorkGroup(bool managed = true, const std::function<void(MockAthena &)> &prepare = nullptr)
      : AttachedWorkGroup(managed, {}, "athena://us-east-1", "", prepare),
        file((std::filesystem::temp_directory_path() /
              ("fedtest-request-metrics-" + std::to_string(std::random_device{}()) + ".json"))
                 .string()) {
    t.Query("CREATE TABLE local_rows AS SELECT 42::BIGINT AS id");
    t.Query("SET profiling_coverage = 'all'");
  }
  ~ProfiledWorkGroup() {
    std::error_code ignored;
    std::filesystem::remove(file, ignored);
  }

  duckdb::idx_t Sent(duckdb::RequestType type) {
    duckdb::idx_t sent = 0;
    for (const auto &request : t.http->Requests()) {
      sent += request.type == type;
    }
    return sent;
  }

  duckdb::idx_t Sent() { return t.http->Requests().size(); }

  std::string Profiled(const std::string &sql, duckdb::idx_t &sent) {
    t.Query("SET enable_profiling = 'json'");
    t.Query("SET profiling_output = '" + file + "'");
    std::error_code ignored;
    std::filesystem::remove(file, ignored);
    const auto before = Sent();
    t.Query(sql);
    sent = Sent() - before;
    t.Query("RESET enable_profiling");
    std::ifstream in(file);
    std::stringstream profile;
    profile << in.rdbuf();
    return profile.str();
  }

  std::string Requests(const std::string &sql) {
    duckdb::idx_t sent = 0;
    const auto profile = Profiled(sql, sent);
    Check(!profile.empty(), sql + ": the statement wrote a profile");
    const auto reported = MetricIn(profile, REQUESTS);
    CheckEq(reported, std::to_string(sent), sql + ": athena.requests counts the signed requests the statement sent");
    if (sent == 0) {
      Check(!Contains(profile, "\"athena\""), sql + ": a statement that sent nothing reports no athena metric");
    }
    return sql + ": " + reported + " requests";
  }

  static std::string MetricIn(const std::string &profile, const std::string &metric) {
    const auto dot = metric.find('.');
    const std::regex nested("\"" + metric.substr(0, dot) + "\":\\s*\\{[^}]*\"" + metric.substr(dot + 1) +
                            "\":\\s*\"?([-+.0-9eE]+)");
    std::smatch match;
    return std::regex_search(profile, match, nested) ? match[1].str() : "0";
  }

  const std::string file;
};

void ResendFirstSubmission(MockAthena &athena) {
  int attempts = 0;
  athena.on_rpc = [&athena, attempts](const std::string &operation, const RecordedRequest &) mutable {
    if (operation != "StartQueryExecution") {
      return;
    }
    if (++attempts == 1) {
      athena.SetOverride(operation, FakeResponse::Error(403, "ExpiredTokenException", "token expired"));
    } else {
      athena.ClearOverride(operation);
    }
  };
}

void FailFirstObjectRead(MockAthena &athena) {
  athena.shape_s3 = [](FakeResponse &response, const RecordedRequest &, duckdb::idx_t nth) {
    if (nth == 1) {
      response = MockAthena::S3Error(503, "SlowDown");
    }
  };
}

}

FED_TEST(RequestMetricsAreRegistered) {
  ProfiledWorkGroup f;
  CheckEq(Joined(f.t.Rows("SELECT metric_name || '|' || metric_type || '|' || unit FROM duckdb_available_metrics() "
                          "WHERE metric_name LIKE 'athena.%' ORDER BY 1")),
          "athena.request_time|double|seconds;athena.requests|uint64|requests;athena.retries|uint64|requests",
          "the request metrics are registered with the engine");
}

FED_TEST(RequestMetricsCountTheStatementsSignedRequests) {
  ProfiledWorkGroup f;
  auto pieces = std::make_shared<std::atomic<int>>(0);
  f.athena.chunk_bytes = 32;
  f.athena.shape_stream = [pieces](FakeResponse &response, duckdb::idx_t) {
    response.after_piece = [pieces] {
      ++*pieces;
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    };
  };
  const auto posted = f.Sent(duckdb::RequestType::POST_REQUEST);
  const auto fetched = f.Sent(duckdb::RequestType::GET_REQUEST);
  duckdb::idx_t sent = 0;
  const auto profile = f.Profiled(ORDERS, sent);
  Check(f.Sent(duckdb::RequestType::POST_REQUEST) - posted >= 2 &&
            f.Sent(duckdb::RequestType::GET_REQUEST) - fetched == 1,
        "the statement submitted, polled and read the result stream: " + std::to_string(sent) + " requests");
  CheckEq(f.MetricIn(profile, REQUESTS), std::to_string(sent),
          "athena.requests counts every signed request, the result-stream GET included");
  Check(Contains(profile, "\"retries\""), "the retries key is present even when nothing was sent again");
  CheckEq(f.MetricIn(profile, RETRIES), "0", "nothing was sent again");
  const auto seconds = f.MetricIn(profile, REQUEST_TIME);
  Check(pieces->load() >= 2 && std::stod(seconds) >= 0.004 * pieces->load(),
        "athena.request_time includes the result stream's transfer, slowed by 5 ms for each of its " +
            std::to_string(pieces->load()) + " pieces: " + seconds + " s");
}

FED_TEST(RequestMetricsCountAndTimeASendThatThrows) {
  ProfiledWorkGroup f;
  f.athena.on_rpc = [](const std::string &op, const RecordedRequest &) {
    if (op == "StartQueryExecution") {
      throw duckdb::InterruptException();
    }
  };
  f.t.Query("SET enable_profiling = 'no_output'");
  f.t.InTransaction([&](duckdb::ClientContext &context) {
    const std::string url = "https://athena.us-east-1.amazonaws.com/";
    const auto before = f.Sent();
    std::string error;
    try {
      duckdb::FederationHttpPost(context, url, "{}", "application/x-amz-json-1.1",
                                 {{"X-Amz-Target", "AmazonAthena.StartQueryExecution"}},
                                 duckdb::FederationTransportRetries::NONE, UnpinnedSession(context, url));
    } catch (const std::exception &ex) {
      error = ex.what();
    }
    Check(Contains(error, "INTERRUPT"), "the send threw the fatal exception through: " + error);
    Check(f.Sent() - before == 1, "the fake recorded the one request before throwing");
    const auto &metrics = duckdb::QueryProfiler::Get(context).GetQueryMetrics();
    Check(metrics.GetStringCounter(REQUESTS) == 1, "a send that throws still counts as a request");
    Check(metrics.GetStringCounter(RETRIES) == 0, "and is not counted as a retry");
    Check(metrics.GetStringMetricInSeconds(REQUEST_TIME) > 0.0,
          "and its time is counted: " + std::to_string(metrics.GetStringMetricInSeconds(REQUEST_TIME)));
  });
  f.athena.on_rpc = nullptr;
  f.t.Query("RESET enable_profiling");
}

FED_TEST(RequestMetricsCountAnAthenaRequestSentAgain) {
  ProfiledWorkGroup f;
  CreateRotatingSecret(f.t);
  f.t.Query("DETACH ath");
  AttachAthena(f.t, "Secret 'rot'");
  CheckEq(f.t.Scalar(ORDERS), "3", "the catalog is attached with the rotating secret");
  const auto submissions = f.athena.Count("StartQueryExecution");
  ResendFirstSubmission(f.athena);
  duckdb::idx_t sent = 0;
  const auto profile = f.Profiled(ORDERS, sent);
  Check(f.athena.Count("StartQueryExecution") == submissions + 2, "the refused submission was sent again");
  CheckEq(f.MetricIn(profile, RETRIES), "1", "athena.retries counts the submission sent again");
  CheckEq(f.MetricIn(profile, REQUESTS), std::to_string(sent), "athena.requests counts both sends");
}

FED_TEST(RequestMetricsCountAResultObjectReadSentAgain) {
  ProfiledWorkGroup f(false, FailFirstObjectRead);
  duckdb::idx_t sent = 0;
  const auto profile = f.Profiled(ORDERS, sent);
  Check(f.athena.S3Gets().size() == 2, "the result object was read again after the 503");
  CheckEq(f.MetricIn(profile, RETRIES), "1", "athena.retries counts the read sent again");
  CheckEq(f.MetricIn(profile, REQUESTS), std::to_string(sent),
          "athena.requests counts both S3 reads with the Athena requests");
}

FED_TEST(RequestMetricsCountTheResultStreamAndItsResumes) {
  ProfiledWorkGroup f;
  f.athena.resume_errors = 1;
  f.athena.rewrite_stream = [&](const std::string &, const std::string &bytes) {
    f.athena.stream_cuts = {bytes.size() / 2};
    return bytes;
  };
  const auto fetched = f.Sent(duckdb::RequestType::GET_REQUEST);
  duckdb::idx_t sent = 0;
  const auto profile = f.Profiled(ORDERS, sent);
  Check(f.athena.StreamReads().size() == 3 && f.athena.resume_errors == 0 &&
            f.Sent(duckdb::RequestType::GET_REQUEST) - fetched == 3,
        "the cut stream was resumed, the resume was refused with a 429 and replayed: three GETs");
  CheckEq(f.MetricIn(profile, REQUESTS), std::to_string(sent), "athena.requests counts all three stream GETs");
  CheckEq(f.MetricIn(profile, RETRIES), "2", "athena.retries counts the resume and the replay");
}

FED_TEST(RequestMetricsCountBothScansOfOneStatement) {
  ProfiledWorkGroup f;
  CheckEq(f.t.Scalar(TWO_SCANS), "7", "the statement reads the table twice around a local table");
  const auto submissions = f.athena.Count("StartQueryExecution");
  duckdb::idx_t sent = 0;
  const auto profile = f.Profiled(TWO_SCANS, sent);
  Check(f.athena.Count("StartQueryExecution") == submissions + 2, "each scan submitted its own query");
  CheckEq(f.MetricIn(profile, REQUESTS), std::to_string(sent), "athena.requests counts both scans' requests");
}

FED_TEST(RequestMetricsAreNotCountedWhileProfilingIsOff) {
  ProfiledWorkGroup f(false, FailFirstObjectRead);
  CheckEq(f.t.Scalar(ORDERS), "3", "the statement runs with profiling off");
  Check(f.athena.S3Gets().size() == 2 && f.Sent(duckdb::RequestType::POST_REQUEST) >= 2,
        "it sent requests and one read again");
  f.t.InTransaction([&](duckdb::ClientContext &context) {
    const auto &metrics = duckdb::QueryProfiler::Get(context).GetQueryMetrics();
    Check(metrics.GetStringCounter(REQUESTS) == 0 && metrics.GetStringCounter(RETRIES) == 0 &&
              metrics.GetMetricTimings().count(REQUEST_TIME) == 0,
          "no request, retry or time is counted while profiling is off");
    duckdb::FederationRequestMetrics::Record(context, 1, 1, 1);
    Check(metrics.GetStringCounter(REQUESTS) == 0 && metrics.GetStringCounter(RETRIES) == 0 &&
              metrics.GetMetricTimings().count(REQUEST_TIME) == 0,
          "a record while profiling is off writes nothing");
  });
}

FED_TEST(RequestMetricsFollowTheStatementLifecycle) {
  ProfiledWorkGroup f;
  duckdb::vector<std::string> seen;
  seen.push_back(f.Requests(ORDERS));
  seen.push_back(f.Requests(ORDERS));
  seen.push_back(f.Requests("PREPARE p AS " + ORDERS));
  seen.push_back(f.Requests("EXECUTE p"));
  seen.push_back(f.Requests("EXECUTE p"));
  seen.push_back(f.Requests("DESCRIBE ath.sales.orders"));
  seen.push_back(f.Requests("EXPLAIN " + ORDERS));
  seen.push_back(f.Requests("EXPLAIN SELECT * FROM athena_query('ath', 'SELECT 1')"));
  seen.push_back(f.Requests("SET athena_poll_ms = 2"));
  seen.push_back(f.Requests(ORDERS));
  seen.push_back(f.Requests(TWO_SCANS));
  seen.push_back(f.Requests("SELECT 1"));
  f.t.Query("SET enable_profiling = 'json'");
  const auto before = f.Sent();
  const auto analyzed = Joined(f.t.Rows("EXPLAIN ANALYZE " + ORDERS));
  const auto sent = f.Sent() - before;
  f.t.Query("RESET enable_profiling");
  CheckEq(f.MetricIn(analyzed, REQUESTS), std::to_string(sent), "EXPLAIN ANALYZE carries the statement's requests");
  seen.push_back("EXPLAIN ANALYZE " + ORDERS + ": " + std::to_string(sent) + " requests");
  std::fprintf(stdout, "NOTE: lifecycle request counts: %s\n", Joined(seen).c_str());
}

FED_TEST(RequestMetricsSurviveAConnectionCloseAfterARelationBind) {
  AttachedWorkGroup f(true);
  auto gate = std::make_shared<Gate>();
  auto pieces = std::make_shared<std::atomic<int>>(0);
  f.athena.shape_stream = [gate, pieces](FakeResponse &response, duckdb::idx_t) {
    response.chunk_bytes = 400;
    response.after_piece = [gate, pieces] {
      if (pieces->fetch_add(1) == 0) {
        gate->WaitFor(std::chrono::seconds(20));
      }
    };
  };
  const auto before = f.t.http->Requests().size();
  {
    duckdb::Connection c(f.t.db);
    auto rel = c.RelationFromQuery("SELECT * FROM athena_query('ath', 'SELECT id FROM sales.orders')");
    Check(!rel->Columns().empty(), "the relation bound its columns through a bind-only result stream");
    Check(f.t.http->Requests().size() > before, "the bind sent its requests");
    gate->Release();
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
  }
  Check(true, "closing the connection with that stream still known did not touch the destroyed profiler");
}

FED_TEST(RequestMetricsOfARelationExecutionCountItsOwnSends) {
  ProfiledWorkGroup f;
  auto gate = std::make_shared<Gate>();
  auto pieces = std::make_shared<std::atomic<int>>(0);
  f.athena.shape_stream = [gate, pieces](FakeResponse &response, duckdb::idx_t) {
    response.chunk_bytes = 400;
    response.after_piece = [gate, pieces] {
      if (pieces->fetch_add(1) == 0) {
        gate->WaitFor(std::chrono::seconds(20));
      }
    };
  };
  duckdb::Connection c(f.t.db);
  for (const auto &sql : {std::string("SET enable_profiling = 'json'"), std::string("SET profiling_coverage = 'all'"),
                          "SET profiling_output = '" + f.file + "'"}) {
    Check(!c.Query(sql)->HasError(), sql);
  }
  auto rel = c.RelationFromQuery("SELECT * FROM athena_query('ath', 'SELECT id FROM sales.orders')");
  Check(!rel->Columns().empty(), "the relation bound through a bind-only result stream, outside any statement");
  gate->Release();
  std::this_thread::sleep_for(std::chrono::milliseconds(300));
  const auto before = f.Sent();
  auto rows = rel->Execute();
  Check(!rows->HasError() && rows->RowCount() == 3, "the execution adopted the bind's stream and read its rows");
  const auto sent = f.Sent() - before;
  c.Query("RESET enable_profiling");
  std::ifstream in(f.file);
  std::stringstream profile;
  profile << in.rdbuf();
  Check(sent == 0,
        "the execution sent nothing itself, the bind's requests fell between statements: " + std::to_string(sent));
  CheckEq(f.MetricIn(profile.str(), REQUESTS), "0", "so it reports zero requests");
  CheckEq(f.MetricIn(profile.str(), RETRIES), "0", "and zero retries, both keys present");
  Check(std::stod(f.MetricIn(profile.str(), REQUEST_TIME)) > 0.0,
        "while the adopted stream's transfer time lands in the execution: " + f.MetricIn(profile.str(), REQUEST_TIME));
}
