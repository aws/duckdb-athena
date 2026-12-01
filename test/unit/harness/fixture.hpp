// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <atomic>
#include <condition_variable>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <regex>
#include <string>
#include <utility>
#include <vector>

#include "diagnostics/failure.hpp"
#include "duckdb.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/function/replacement_scan.hpp"
#include "duckdb/main/http/http_transport_manager.hpp"
#include "duckdb/main/http/http_util.hpp"
#include "scoped_env.hpp"
#include "test_clock.hpp"
#include "transport/http_stream.hpp"
#include "unit.hpp"

namespace fedtest {

struct RecordedRequest {
  duckdb::RequestType type;
  std::string url;
  std::string path;
  std::vector<std::pair<std::string, std::string>> headers;
  std::string body;
  bool has_logger = false;
  duckdb::idx_t transport_retries = 0;
  duckdb::idx_t connection = 0;

  std::string Header(const std::string& key) const;
  std::string Operation() const;
};

struct FakeResponse {
  int status = 200;
  std::string body;
  std::vector<std::pair<std::string, std::string>> headers;
  std::string request_error;
  std::string reason;
  duckdb::idx_t chunk_bytes = 0;
  duckdb::idx_t deliver_bytes = duckdb::NumericLimits<duckdb::idx_t>::Maximum();
  std::string request_error_after;
  std::vector<FakeResponse> replays;
  std::function<void()> after_piece;

  static FakeResponse Json(const std::string& body, int status = 200);
  static FakeResponse Error(int status, const std::string& type, const std::string& message);
  static FakeResponse TransportError(const std::string& error);

  void SetHeader(const std::string& name, const std::string& value);
  void RemoveHeader(const std::string& name);
};

inline const std::string CONNECTION_RESET = "connection reset by peer";

struct Gate {
  std::mutex lock;
  std::condition_variable cv;
  bool released = false;
  void Release() {
    {
      std::lock_guard<std::mutex> guard(lock);
      released = true;
    }
    cv.notify_all();
  }
  void Wait() {
    std::unique_lock<std::mutex> guard(lock);
    cv.wait(guard, [this] { return released; });
  }
  bool WaitFor(std::chrono::seconds timeout = std::chrono::seconds(10)) {
    std::unique_lock<std::mutex> guard(lock);
    return cv.wait_for(guard, timeout, [this] { return released; });
  }
};

void StreamBodyTo(duckdb::GetRequestInfo& get, const std::string& body, duckdb::idx_t deliver_bytes,
                  duckdb::idx_t chunk_bytes, const std::function<void()>& after_piece = {});

duckdb::unique_ptr<duckdb::HTTPResponse> MakeFakeResponse(
    const std::string& url, int status, const std::vector<std::pair<std::string, std::string>>& headers,
    const std::string& reason = "");

duckdb::unique_ptr<duckdb::HTTPResponse> MakeTransportErrorResponse(const std::string& url, const std::string& error);

duckdb::idx_t RangeOffset(const std::string& range_header);

duckdb::unique_ptr<duckdb::HTTPResponse> PlayReplay(duckdb::GetRequestInfo& get, const std::string& url, int status,
                                                    const std::vector<std::pair<std::string, std::string>>& headers,
                                                    const std::string& body, duckdb::idx_t deliver_bytes,
                                                    duckdb::idx_t chunk_bytes, bool stream_body);

struct FakeConnectionKnobs {
  std::atomic<bool> reusable{true};
  std::atomic<bool> initialize_throws{false};
  std::atomic<bool> cleanup_throws{false};
  std::atomic<bool> failures_are_fatal{false};
  std::atomic<duckdb::idx_t> initializations{0};
  std::atomic<duckdb::idx_t> cleanups{0};
  std::atomic<uint64_t> initialized_timeout{0};
};

class FakeHttpClient : public duckdb::HTTPClient {
 public:
  explicit FakeHttpClient(std::shared_ptr<FakeConnectionKnobs> knobs) : knobs(std::move(knobs)) {}

  void Initialize(duckdb::HTTPParams& params) override;
  bool CanReuse(const duckdb::HTTPParams&) const override { return knobs->reusable; }
  void Cleanup() override;
  duckdb::unique_ptr<duckdb::HTTPResponse> Get(duckdb::GetRequestInfo&) override { return Unused(); }
  duckdb::unique_ptr<duckdb::HTTPResponse> Put(duckdb::PutRequestInfo&) override { return Unused(); }
  duckdb::unique_ptr<duckdb::HTTPResponse> Head(duckdb::HeadRequestInfo&) override { return Unused(); }
  duckdb::unique_ptr<duckdb::HTTPResponse> Delete(duckdb::DeleteRequestInfo&) override { return Unused(); }
  duckdb::unique_ptr<duckdb::HTTPResponse> Post(duckdb::PostRequestInfo&) override { return Unused(); }
  duckdb::unique_ptr<duckdb::HTTPResponse> Options(duckdb::OptionsRequestInfo&) override { return Unused(); }

  duckdb::idx_t connection = 0;

 private:
  static duckdb::unique_ptr<duckdb::HTTPResponse> Unused();
  [[noreturn]] void Fail(const std::string& message) const;

  std::shared_ptr<FakeConnectionKnobs> knobs;
};

class FakeHttpUtil : public duckdb::HTTPUtil {
 public:
  using Handler = std::function<FakeResponse(const RecordedRequest& request)>;

  using duckdb::HTTPUtil::InitializeParameters;

  std::string GetName() const override { return name; }
  duckdb::HTTPTransportReusePolicy GetTransportReusePolicy() const override { return reuse_policy; }
  duckdb::unique_ptr<duckdb::HTTPParams> InitializeParameters(
      duckdb::optional_ptr<duckdb::FileOpener> opener, duckdb::optional_ptr<duckdb::FileOpenerInfo> info) override;
  duckdb::unique_ptr<duckdb::HTTPClient> InitializeClient(duckdb::HTTPParams& params,
                                                          const std::string& proto_host_port) override;
  duckdb::unique_ptr<duckdb::HTTPResponse> SendRequest(duckdb::BaseRequest& request,
                                                       duckdb::unique_ptr<duckdb::HTTPClient>& client) override;

  void SetHandler(Handler handler);
  void SetOperationHandler(std::function<FakeResponse(const std::string& operation, const RecordedRequest&)> handler);

  std::vector<RecordedRequest> Requests() const;
  std::vector<RecordedRequest> RequestsFor(const std::string& operation) const;
  void ClearRequests();
  std::vector<std::string> Connections(duckdb::RequestType type, size_t from = 0) const;

  std::string name = "HTTPFS-Curl";
  duckdb::HTTPTransportReusePolicy reuse_policy = duckdb::HTTPTransportReusePolicy::SHARED;
  std::shared_ptr<FakeConnectionKnobs> knobs = std::make_shared<FakeConnectionKnobs>();

  static constexpr duckdb::idx_t MAX_REDIRECTS = 10;

 private:
  duckdb::idx_t ConnectionFor(duckdb::unique_ptr<duckdb::HTTPClient>& client, bool keep_alive);

  mutable std::mutex lock;
  Handler handler;
  std::vector<RecordedRequest> requests;
  duckdb::idx_t connections_opened = 0;
};

struct FixtureOptions {
  bool register_extension = true;
  bool fake_http = true;
  bool secret_types = true;
  bool default_credentials = true;
  std::string region = "us-east-1";
  std::string custom_user_agent;

  bool isolate_ambient_credentials = true;

  bool external_access = true;

  std::string persistent_secret_dir;

  bool large_catalog_settings = false;
};

extern std::atomic<int> rotating_secret_failures;
extern std::atomic<int> rotating_secret_keyless;
extern std::atomic<int> rotating_secret_faults;

class FedTestDB {
 public:
  explicit FedTestDB(FixtureOptions options = FixtureOptions());

  std::unique_ptr<NoAmbientAwsCredentials> ambient_env;
  duckdb::DBConfig config;
  duckdb::DuckDB db;
  duckdb::Connection con;
  duckdb::shared_ptr<FakeHttpUtil> http;
  duckdb::shared_ptr<TestClock> clock;
  duckdb::ReplacementScanData* ref_scan_data = nullptr;

  duckdb::DatabaseInstance& Instance() { return *db.instance; }
  duckdb::ClientContext& Context() { return *con.context; }

  using QueryResultPtr = decltype(std::declval<duckdb::Connection&>().Query(std::string()));

  QueryResultPtr Query(const std::string& sql);
  std::string QueryError(const std::string& sql);
  std::string Scalar(const std::string& sql);
  std::vector<std::string> Rows(const std::string& sql);
  std::string Described(const std::string& table);

  void InTransaction(const std::function<void(duckdb::ClientContext&)>& body);
};

template <class RESULT>
std::vector<std::string> RenderRows(RESULT& result) {
  auto values = result.Collection().GetRows();
  std::vector<std::string> rows;
  for (duckdb::idx_t row = 0; row < result.RowCount(); row++) {
    std::string line;
    for (duckdb::idx_t col = 0; col < result.ColumnCount(); col++) {
      if (col > 0) {
        line += "|";
      }
      auto value = values.GetValue(col, row);
      line += value.IsNull() ? "NULL" : value.ToString();
    }
    rows.push_back(line);
  }
  return rows;
}

inline std::string RowsOf(duckdb::Connection& con, const std::string& sql) {
  auto result = con.Query(sql);
  return result->HasError() ? "ERROR " + result->GetError() : Joined(RenderRows(*result));
}

inline std::string NativeAnswer(duckdb::Connection& con, const std::vector<std::string>& setup, const std::string& sql,
                                const std::string& alias) {
  const std::regex catalog_dot("\\b" + alias + "\\.");
  const auto in_memory = [&catalog_dot](const std::string& text) {
    return std::regex_replace(text, catalog_dot, "memory.");
  };
  for (const auto& step : setup) {
    auto result = con.Query(in_memory(step));
    Check(!result->HasError(), "DuckDB alone runs " + step + ": " + result->GetError());
  }
  return RowsOf(con, in_memory(sql));
}

inline std::vector<std::string> LogLines(FedTestDB& t, const std::string& prefix) {
  return t.Rows("SELECT message FROM duckdb_logs WHERE type = 'athena' AND starts_with(message, '" +
                duckdb::StringUtil::Replace(prefix, "'", "''") + "') ORDER BY timestamp");
}

inline std::vector<std::string> WarningLogLines(FedTestDB& t) {
  return t.Rows("SELECT message FROM duckdb_logs WHERE type = 'athena' AND log_level = 'WARNING' ORDER BY timestamp");
}

inline const std::vector<std::string>& FedLeads() {
  static const std::vector<std::string> leads = [] {
    std::vector<std::string> out;
    for (uint8_t at = 0; at < static_cast<uint8_t>(duckdb::FederationOperation::COUNT); at++) {
      out.push_back(duckdb::FederationLead(static_cast<duckdb::FederationOperation>(at)));
    }
    return out;
  }();
  return leads;
}

inline size_t FedPrefixCount(const std::string& text) {
  size_t count = 0;
  for (const auto& prefix : FedLeads()) {
    for (size_t at = text.find(prefix); at != std::string::npos; at = text.find(prefix, at + 1)) {
      count++;
    }
  }
  return count;
}

inline std::vector<std::string> TransportLogLines(FedTestDB& t, const std::string& prefix) {
  return t.Rows("SELECT message FROM duckdb_logs WHERE type = 'athena.transport' AND starts_with(message, '" +
                duckdb::StringUtil::Replace(prefix, "'", "''") + "') ORDER BY timestamp");
}

inline std::vector<std::string> RetryLogLines(FedTestDB& t) {
  return t.Rows(
      "SELECT message FROM duckdb_logs WHERE type = 'athena' AND message LIKE '%retrying in%' ORDER BY timestamp");
}

inline void TransportLogging(FedTestDB& t, const std::string& level = "debug") {
  t.Query("CALL enable_logging('athena.transport')");
  t.Query("SET logging_level = '" + level + "'");
}

inline void DebugLogging(FedTestDB& t) {
  t.Query("SET enable_logging = true");
  t.Query("SET logging_level = 'debug'");
}

inline void TraceLogging(FedTestDB& t) {
  t.Query("SET enable_logging = true");
  t.Query("SET logging_level = 'trace'");
}

inline std::vector<std::string> TraceLogLines(FedTestDB& t) {
  return t.Rows("SELECT message FROM duckdb_logs WHERE log_level = 'TRACE' ORDER BY timestamp");
}

inline void ClearAthenaCache(FedTestDB& t) {
  auto result = t.con.Query("CALL athena_clear_cache()");
  Check(!result->HasError() && result->RowCount() == 0, "the call succeeds and answers no rows: " + result->GetError());
}

inline std::string Answer(duckdb::Connection& con, const std::string& sql) {
  try {
    auto result = con.Query(sql);
    if (result->HasError()) {
      return "error: " + result->GetError();
    }
    return result->RowCount() == 0 ? std::string() : ValueAt(*result, 0, 0).ToString();
  } catch (std::exception& ex) {
    return "error: " + std::string(ex.what());
  }
}

template <class RESULT>
std::vector<std::string> LocalTypesOf(RESULT& result) {
  std::vector<std::string> types;
  for (const auto& type : result.GetTypes()) {
    types.push_back(type.ToString());
  }
  return types;
}

inline std::string LocalTypes(FedTestDB& t, const std::string& sql) {
  auto result = t.Query(sql);
  std::string types;
  for (const auto& type : LocalTypesOf(*result)) {
    types += (types.empty() ? "" : ";") + type;
  }
  return types;
}

inline std::string OverTheBudget() {
  return duckdb::StringUtil::Format("over %.1f s", duckdb::FederationHttpStream::THROTTLE_REPLAY_BUDGET_MS / 1000.0);
}

inline int64_t SleptMs(FedTestDB& t) {
  int64_t total = 0;
  for (const auto nap : t.clock->Sleeps()) {
    total += nap;
  }
  return total;
}

inline void CheckBudgetReplays(FedTestDB& t, size_t requests, size_t opens, const std::string& what) {
  const auto budget = duckdb::NumericCast<int64_t>(duckdb::FederationHttpStream::THROTTLE_REPLAY_BUDGET_MS);
  const auto least = opens + duckdb::FederationHttpStream::THROTTLE_REPLAY_BUDGET_MS /
                                 duckdb::FederationHttpStream::THROTTLE_BACKOFF_CAP_MS;
  Check(requests >= least, what + ": the replays fill the budget at the capped pace or faster, got " +
                               std::to_string(requests) + " requests for " + std::to_string(opens) + " open(s)");
  Check(SleptMs(t) >= budget &&
            SleptMs(t) < budget + duckdb::NumericCast<int64_t>(duckdb::FederationHttpStream::THROTTLE_BACKOFF_BASE_MS),
        what + ": the replays waited out the whole budget and no more, slept " + std::to_string(SleptMs(t)) + " ms");
}

inline void NoPushdown(FedTestDB& t) { t.Query("SET disabled_optimizers = 'remote_pushdown'"); }
inline void NoPushdownOn(duckdb::Connection& con) { con.Query("SET disabled_optimizers = 'remote_pushdown'"); }
inline void Pushdown(FedTestDB& t) { t.Query("SET disabled_optimizers = ''"); }

inline bool SessionZone(FedTestDB& t, const std::string& zone) {
  return !t.con.Query("SET TimeZone = '" + zone + "'")->HasError();
}

inline duckdb::unique_ptr<duckdb::FederationHttpTransport> UnpinnedParams(duckdb::ClientContext& context,
                                                                          const std::string& url) {
  return duckdb::make_uniq<duckdb::FederationHttpTransport>(
      duckdb::HTTPUtil::Get(*context.db).InitializeParameters(context, url), url);
}

inline duckdb::unique_ptr<duckdb::FederationHttpTransport> UnpinnedParams(duckdb::DatabaseInstance& db,
                                                                          const std::string& url) {
  return duckdb::make_uniq<duckdb::FederationHttpTransport>(duckdb::HTTPUtil::Get(db).InitializeParameters(db, url),
                                                            url);
}

inline duckdb::FederationHttpTransport UnpinnedSession(duckdb::ClientContext& context, const std::string& url) {
  return duckdb::FederationHttpTransport(
      duckdb::DBConfig::GetConfig(context).GetHTTPTransportManager().CreateSession(context, url), url);
}

inline duckdb::FederationHttpTransport UnpinnedSession(duckdb::DatabaseInstance& db, const std::string& url) {
  return duckdb::FederationHttpTransport(
      duckdb::DBConfig::GetConfig(db).GetHTTPTransportManager().CreateSession(db, url), url);
}

struct HeldGet {
  Gate gate;
  FedTestDB t;
  duckdb::unique_ptr<duckdb::FederationHttpStream> stream;

  HeldGet(FakeResponse response, duckdb::idx_t hold_at, duckdb::FederationSignedGetRequest request,
          const std::string& setup_sql = std::string());
  ~HeldGet() { gate.Release(); }
};

inline std::string TypeOf(const std::function<void()>& body) {
  try {
    body();
  } catch (std::exception& ex) {
    return duckdb::Exception::ExceptionTypeToString(duckdb::ErrorData(ex).Type());
  }
  return std::string();
}

std::string ArrowIpcFromQuery(duckdb::Connection& con, const std::string& sql);

using FieldMetadata = std::map<std::string, std::vector<std::pair<std::string, std::string>>>;
std::string WriterSpelling(const duckdb::LogicalType& type);

std::string ArrowIpcFromQuery(duckdb::Connection& con, const std::string& sql, const FieldMetadata& field_metadata);

std::string JsonQuote(const std::string& value);

}
