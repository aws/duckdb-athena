// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <algorithm>
#include <chrono>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "aws/athena_client.hpp"
#include "aws/sigv4.hpp"
#include "duckdb.hpp"
#include "duckdb/function/scalar/strftime_format.hpp"
#include "engine/catalog.hpp"
#include "fixture.hpp"
#include "settings/attach_options.hpp"
#include "source/profile.hpp"
#include "transport/arrow_ipc/schema_cache_key.hpp"
#include "unit.hpp"
#include "yyjson.hpp"

namespace fedtest {

struct MockWorkGroup {
  std::string state = "ENABLED";
  std::string selected_engine = "AUTO";
  std::string effective_engine = "DuckDB";
  bool managed_results = true;
  bool enforce_configuration = false;
  std::string output_location;
  std::string encryption_option;
  std::string kms_key;
};

struct MockColumn {
  std::string name;
  std::string hive_type;
};

struct MockTable {
  std::string name;
  duckdb::vector<MockColumn> columns;
  duckdb::vector<MockColumn> partition_keys;
  std::string table_type = "EXTERNAL_TABLE";

  std::string parameters_json;
};

struct MockSubmission {
  std::string id;
  std::string query;
  std::string workgroup;
  std::string token;
  std::string engine_version;
  std::string output_location;

  bool has_result_configuration = false;
  duckdb::idx_t result_configuration_keys = 0;
  std::string encryption_option;
  std::string encryption_kms_key;
  duckdb::idx_t encryption_configuration_keys = 0;
  duckdb::vector<std::string> execution_parameters;
};

struct MockColumnInfo {
  std::string name;
  std::string type;
  int64_t precision = 0;
  int64_t scale = 0;
};

struct MockStreamRead {
  std::string id;
  duckdb::idx_t offset = 0;
  duckdb::idx_t served = 0;
};

class MockAthena {
 public:
  explicit MockAthena(FedTestDB &t);

  void AddTable(const std::string &database, MockTable table, const std::string &fill_sql,
                const std::string &catalog = "AwsDataCatalog", const std::string &store_catalog = "");
  void AddDatabase(const std::string &database, const std::string &catalog = "AwsDataCatalog");
  void DropTable(const std::string &database, const std::string &name, const std::string &catalog = "AwsDataCatalog");
  void AddView(const std::string &database, MockTable view, const std::string &select_sql,
               const std::string &catalog = "AwsDataCatalog");

  void Gen(const std::string &sql);

  std::string StoreQuery(const std::string &sql) const { return store_query_rewrite ? store_query_rewrite(sql) : sql; }

  std::string StoreIpc(const std::string &sql) { return ArrowIpcFromQuery(gen_con, StoreQuery(sql)); }

  std::map<std::string, MockWorkGroup> workgroups;
  duckdb::vector<std::string> catalogs;
  std::map<std::string, duckdb::vector<std::string>> glue_catalogs;

  std::map<std::string, std::map<std::string, duckdb::vector<MockTable>>> databases;

  duckdb::idx_t page_size = 0;

  duckdb::idx_t running_polls = 0;

  bool never_finish = false;

  std::string force_state;
  std::string force_reason;
  std::string force_athena_error;
  std::string query_execution_body;

  std::string start_body;

  std::function<void(FakeResponse &, const MockSubmission &)> shape_start;

  bool override_metadata = false;
  duckdb::vector<MockColumnInfo> metadata;

  std::string query_results_body;
  std::string query_results_error;

  std::map<std::string, FakeResponse> override_op;
  std::map<std::string, FakeResponse> override_listing_of;

  void SetOverride(const std::string &op, FakeResponse response) {
    std::lock_guard<std::mutex> guard(lock);
    override_op[op] = std::move(response);
  }

  void ClearOverride(const std::string &op) {
    std::lock_guard<std::mutex> guard(lock);
    override_op.erase(op);
  }

  void ChangeTable(const std::string &database, const std::string &name,
                   const std::function<void(MockTable &)> &change) {
    std::lock_guard<std::mutex> guard(lock);
    for (auto &table : databases[duckdb::FEDERATION_ATHENA_DEFAULT_CATALOG][database]) {
      if (table.name == name) {
        change(table);
      }
    }
  }

  std::map<std::string, std::string> prepared_statements;

  static std::string QueryResultsJson(int64_t update_count, const duckdb::vector<MockColumnInfo> &columns,
                                      const duckdb::vector<duckdb::vector<std::string>> &rows);
  static std::string QueryResultsPage(const duckdb::vector<std::string> &rows,
                                      const duckdb::vector<MockColumnInfo> &columns,
                                      const std::string &next_token = "");

  duckdb::idx_t query_results_page_rows = 0;
  duckdb::idx_t query_results_empty_pages = 0;

  std::function<void(const std::string &, const RecordedRequest &)> on_rpc;

  std::function<std::string(const std::string &query)> store_query_rewrite;

  std::string statement_type = "DML";
  std::string substatement_type = "SELECT";

  bool accept_writes = false;

  std::string result_extension = ".csv";

  std::map<std::string, std::string> s3_objects;

  int s3_status = 200;

  std::string s3_request_error;

  std::string csv_body;

  std::string effective_engine_override;
  bool duckdb_accepts_execution_parameters = false;
  duckdb::vector<std::string> S3Gets() {
    std::lock_guard<std::mutex> guard(lock);
    return s3_gets;
  }

  duckdb::vector<std::string> S3Ranges() {
    std::lock_guard<std::mutex> guard(lock);
    return s3_ranges;
  }
  static FakeResponse S3Error(int status, const std::string &code);

  std::function<void(const RecordedRequest &)> on_s3;

  std::function<void(FakeResponse &, const RecordedRequest &, duckdb::idx_t)> shape_s3;

  int stream_status = 200;
  std::string stream_error_body;
  bool stream_transport_error = false;

  std::string content_length;
  duckdb::idx_t chunk_bytes = 0;
  std::string content_type = "application/vnd.apache.arrow.stream";

  std::function<std::string(const std::string &query, const std::string &bytes)> rewrite_stream;
  duckdb::vector<duckdb::idx_t> stream_cuts;
  duckdb::idx_t resume_throttles = 0;
  duckdb::idx_t resume_errors = 0;
  std::function<void(FakeResponse &response, duckdb::idx_t offset, const std::string &bytes)> shape_resume;

  std::function<void(FakeResponse &, duckdb::idx_t)> shape_stream;

  duckdb::vector<MockSubmission> Submissions() {
    std::lock_guard<std::mutex> guard(lock);
    return submissions;
  }
  duckdb::idx_t MetadataQueryCount() {
    const auto sent = Submissions();
    return std::count_if(sent.begin(), sent.end(), [](const MockSubmission &submission) {
      return submission.query.rfind("SELECT * FROM (", 0) == 0 &&
             duckdb::StringUtil::EndsWith(submission.query, "\n) LIMIT 0");
    });
  }
  duckdb::vector<std::string> Stopped() {
    std::lock_guard<std::mutex> guard(lock);
    return stopped;
  }
  duckdb::vector<std::string> StreamGets() {
    std::lock_guard<std::mutex> guard(lock);
    return stream_gets;
  }
  duckdb::vector<MockStreamRead> StreamReads() {
    std::lock_guard<std::mutex> guard(lock);
    return stream_reads;
  }

  duckdb::vector<int64_t> PollGapsMs(const std::string &id);
  int64_t LastPollGapMs(const std::string &id);
  int64_t TotalPollGapMs(const std::string &id);
  duckdb::idx_t Count(const std::string &operation) { return http->RequestsFor(operation).size(); }
  std::string LastQuery() {
    auto all = Submissions();
    return all.empty() ? std::string() : all.back().query;
  }

  duckdb::vector<std::string> Bodies(const std::string &operation);

  static std::string Token(duckdb::idx_t end) { return "tok-" + std::to_string(end) + "+/=="; }
  static duckdb::idx_t TokenStart(const std::string &token) { return token.empty() ? 0 : std::stoull(token.substr(4)); }
  static std::string JsonRow(const duckdb::vector<std::string> &cells, const duckdb::vector<bool> &nulls = {},
                             bool camel_keys = true);

  static std::string Field(const std::string &json, const char *name);
  static duckdb::idx_t UIntField(const std::string &json, const char *name);

  static std::string NestedField(const std::string &json, const char *outer, const char *name);

  FakeResponse Answer(const RecordedRequest &request);

  duckdb::shared_ptr<FakeHttpUtil> http;

 private:
  struct Execution {
    std::string query;
    std::string database;
    std::string state;
    std::string reason;
    std::string athena_error;
    std::string engine_version;
    std::string context_catalog;
    duckdb::idx_t polls = 0;
    std::string bytes;
    std::string csv;
    duckdb::vector<std::string> result_rows;
    std::string output_location;
    std::string encryption_option;
    std::string kms_key;
    duckdb::vector<MockColumnInfo> columns;
  };

  static bool DuckDbEngine(const std::string &engine) { return engine == "DuckDB" || engine == "Athena DuckDB"; }

  static bool WritesCsv(const Execution &execution) {
    return !DuckDbEngine(execution.engine_version) || !execution.output_location.empty();
  }

  static std::string AthenaLabel(const duckdb::LogicalType &type, int64_t &precision, int64_t &scale);

  void RunInStore(Execution &execution);
  static void RenderRows(Execution &execution, FedTestDB::QueryResultPtr::element_type &result);
  static std::string ColumnInfoJson(const MockColumnInfo &column, bool camel_keys);

  template <class T, class F>
  std::string Page(const duckdb::vector<T> &items, const std::string &body, const char *list_name, F &&render) {
    const duckdb::idx_t start = TokenStart(Field(body, "NextToken"));
    duckdb::idx_t end = page_size == 0 ? items.size() : std::min<duckdb::idx_t>(items.size(), start + page_size);
    std::string out = "{\"" + std::string(list_name) + "\":[";
    for (duckdb::idx_t i = start; i < end; i++) {
      out += (i > start ? "," : "") + render(items[i]);
    }
    out += "]";
    if (end < items.size()) {
      out += ",\"NextToken\":" + JsonQuote(Token(end));
    }
    return out + "}";
  }

  static std::string ColumnsJson(const duckdb::vector<MockColumn> &columns);
  static std::string TableJson(const MockTable &table);

  FakeResponse AnswerGet(const RecordedRequest &request);
  FakeResponse AnswerGetTableMetadata(const std::string &body);

  FakeResponse AnswerStream(const RecordedRequest &request);

  FakeResponse AnswerStreamModel(const RecordedRequest &request, duckdb::idx_t &nth);
  FakeResponse AnswerS3(const RecordedRequest &request);

  Execution *ExecutionForObjectPath(const std::string &path);

  FakeResponse S3Object(const std::string &object, const std::string &range);
  static std::string ResultConfigurationJson(const Execution &execution);

  std::mutex lock;
  duckdb::shared_ptr<TestClock> clock;
  duckdb::DBConfig gen_config{{{"threads", duckdb::Value::BIGINT(4)}, {"async_threads", duckdb::Value::BIGINT(4)}},
                              false};
  duckdb::DuckDB gen_db{nullptr, &gen_config};
  duckdb::Connection gen_con;

  std::set<std::string> store_catalogs;
  duckdb::vector<MockSubmission> submissions;
  duckdb::vector<std::string> stopped;
  duckdb::vector<std::string> stream_gets;
  duckdb::vector<std::string> s3_gets;
  duckdb::vector<std::string> s3_ranges;
  duckdb::vector<MockStreamRead> stream_reads;
  duckdb::vector<std::pair<std::string, std::chrono::steady_clock::time_point>> poll_times;
  std::map<std::string, Execution> executions;
};

inline void AttachAthena(FedTestDB &t, const std::string &options = "",
                         const std::string &path = "athena://us-east-1") {
  t.Query("ATTACH '" + path + "' AS ath (TYPE athena" + (options.empty() ? "" : ", " + options) + ")");
}

void Rediscover(FedTestDB &t);

inline std::string CredentialOf(const RecordedRequest &request) {
  const auto auth = request.Header("Authorization");
  const auto start = auth.find("Credential=");
  if (start == std::string::npos) {
    return "(unsigned)";
  }
  const auto key_start = start + std::string("Credential=").size();
  const auto key_end = auth.find('/', key_start);
  return auth.substr(key_start, key_end - key_start);
}

inline std::string HttpDate(int64_t seconds_from_now) {
  const auto when = duckdb::Timestamp::GetEpochSeconds(duckdb::Timestamp::GetCurrentTimestamp()) + seconds_from_now;
  return duckdb::StrfTimeFormat::Format(duckdb::Timestamp::FromEpochSeconds(when), "%a, %d %b %Y %H:%M:%S GMT");
}

inline int64_t HeaderSeconds(const std::string &value) {
  duckdb::StrpTimeFormat format;
  const auto error = duckdb::StrTimeFormat::ParseFormatSpecifier(
      value.size() == 16 ? "%Y%m%dT%H%M%SZ" : "%a, %d %b %Y %H:%M:%S GMT", format);
  duckdb::timestamp_t parsed;
  Check(error.empty() && format.TryParseTimestamp(value.c_str(), value.size(), parsed), "a parsable date: " + value);
  return duckdb::Timestamp::GetEpochSeconds(parsed);
}

struct SigningClockReset {
  ~SigningClockReset() { duckdb::FederationSetSigningClockOffset(0); }
};

inline void CreateRotatingSecret(FedTestDB &t, const std::string &name = "rot", const std::string &type = "aws") {
  t.Query("CREATE SECRET " + name + " (TYPE " + type + ", PROVIDER fedtest_rotating, REGION 'us-east-1')");
}

inline std::string SecretKeyId(FedTestDB &t, const std::string &name = "rot") {
  return t.Scalar("SELECT regexp_extract(secret_string, 'key_id=([^;]+)', 1) FROM duckdb_secrets() WHERE name = '" +
                  name + "'");
}

struct JoinOnExit {
  std::thread &thread;
  ~JoinOnExit() {
    if (thread.joinable()) {
      thread.join();
    }
  }
};

inline constexpr std::chrono::seconds HELD_AT_MOST{60};

inline bool LockWithinAMinute(std::timed_mutex &lock) {
  if (lock.try_lock_for(HELD_AT_MOST)) {
    return true;
  }
  Check(false, "a lock held in a test was not released within a minute");
  throw std::runtime_error("a lock held in a test was not released within a minute");
}

inline std::string AmzDate(int64_t epoch_seconds) {
  return duckdb::StrfTimeFormat::Format(duckdb::Timestamp::FromEpochSeconds(epoch_seconds), "%Y%m%dT%H%M%SZ");
}

inline void FastPolling(FedTestDB &t) { t.Query("SET athena_poll_ms = 1"); }

inline std::string ListingReads(MockAthena &athena) {
  return std::to_string(athena.Count("ListDatabases")) + " listings, " +
         std::to_string(athena.Count("ListTableMetadata")) + " schema loads";
}

inline duckdb::idx_t TablePagesOf(MockAthena &athena, const std::string &database) {
  duckdb::idx_t pages = 0;
  for (const auto &body : athena.Bodies("ListTableMetadata")) {
    pages += MockAthena::Field(body, "DatabaseName") == database ? 1 : 0;
  }
  return pages;
}

inline std::string Fetches(MockAthena &athena) { return std::to_string(athena.Count("GetTableMetadata")); }

inline std::string ReadsOf(MockAthena &athena) {
  return Fetches(athena) + " fetches, " + std::to_string(athena.Count("ListTableMetadata")) + " loads";
}

constexpr const char LOOKUP_REFUSED[] = "lookup refused";

inline void RefuseFetches(MockAthena &athena) {
  athena.override_op["GetTableMetadata"] = FakeResponse::Error(400, "InvalidRequestException", LOOKUP_REFUSED);
}

inline void AllowFetches(MockAthena &athena) { athena.override_op.erase("GetTableMetadata"); }

inline duckdb::FederationCatalog &AthenaCatalogOf(duckdb::ClientContext &context, const std::string &alias = "ath") {
  return duckdb::Catalog::GetCatalog(context, duckdb::Identifier(alias)).Cast<duckdb::FederationCatalog>();
}

inline std::string EndpointOf(FedTestDB &t) {
  std::string endpoint;
  t.InTransaction([&](duckdb::ClientContext &context) { endpoint = AthenaCatalogOf(context).GetEndpoint(); });
  return endpoint;
}

inline long long SchemaCacheGeneration(const std::string &endpoint) {
  return std::stoll(duckdb::FederationSchemaCacheGeneration(endpoint));
}

inline duckdb::vector<int64_t> PollSchedule(duckdb::idx_t poll_ms, duckdb::idx_t waits) {
  duckdb::vector<int64_t> schedule;
  for (duckdb::idx_t wait = 0, waited = 0; schedule.size() < waits; waited += wait) {
    wait = duckdb::FederationAthenaNextPollMs(wait, poll_ms, waited);
    schedule.push_back(static_cast<int64_t>(wait));
  }
  return schedule;
}

inline duckdb::idx_t PollsToReachCeiling(duckdb::idx_t ceiling_ms) {
  duckdb::idx_t polls = 1;
  while (PollSchedule(ceiling_ms, polls).back() != static_cast<int64_t>(ceiling_ms)) {
    polls++;
  }
  return polls;
}

inline std::string RunsOf(const duckdb::vector<int64_t> &values) {
  duckdb::vector<std::string> runs;
  for (size_t at = 0; at < values.size();) {
    auto end = at;
    while (end < values.size() && values[end] == values[at]) {
      end++;
    }
    runs.push_back(std::to_string(values[at]) + (end - at > 1 ? "*" + std::to_string(end - at) : ""));
    at = end;
  }
  return duckdb::StringUtil::Join(runs, ",");
}

inline std::string SubmittedQueries(MockAthena &athena) {
  duckdb::vector<std::string> queries;
  for (const auto &submission : athena.Submissions()) {
    queries.push_back(submission.query);
  }
  return duckdb::StringUtil::Join(queries, " | ");
}

inline MockTable Table(const std::string &name, duckdb::vector<MockColumn> columns) {
  MockTable table;
  table.name = name;
  table.columns = std::move(columns);
  return table;
}

inline std::string Tables(FedTestDB &t, const std::string &schema, const std::string &database = "ath") {
  return Joined(t.Rows("SELECT table_name FROM duckdb_tables() WHERE database_name = '" + database +
                       "' AND schema_name = '" + schema + "' ORDER BY 1"));
}

inline std::string DeclaredColumns(FedTestDB &t, const std::string &table, const std::string &database = "ath") {
  return Joined(t.Rows("SELECT column_name || ':' || data_type FROM duckdb_columns() WHERE database_name = '" +
                       database + "' AND table_name = '" + table + "' ORDER BY column_index"));
}

inline std::string PacedAt(MockAthena &athena, const std::string &id) {
  duckdb::vector<std::string> gaps;
  for (auto gap : athena.PollGapsMs(id)) {
    gaps.push_back(std::to_string(gap));
  }
  return id + (gaps.empty() ? " polled at most once"
                            : " polled with gaps of " + duckdb::StringUtil::Join(gaps, ", ") + " ms");
}

inline void WorkGroupOn(MockAthena &athena, const std::string &engine, bool managed) {
  auto &wg = athena.workgroups["primary"];
  wg.effective_engine = engine;
  wg.selected_engine = engine;
  wg.managed_results = managed;
  wg.output_location = managed ? "" : "s3://results-bucket/prefix/";
}

void AddOrders(MockAthena &athena);

void AddRegionTargets(MockAthena &athena, const std::string &catalog, const std::string &store_catalog,
                      const std::string &database = "tour");

extern const char kRegionRows[];

void AddS3TablesGoodsBucket(MockAthena &athena);
void AnswerCount(MockAthena &athena, int64_t count);
std::string LastExecutionCatalog(MockAthena &athena);

std::string UpdateCountResults(int64_t update_count);

extern const std::string DUCKDB_COUNT_RESULTS;

extern const std::string DUCKDB_COUNT_HEADER_ONLY_RESULTS;

extern const std::string DUCKDB_SUCCESS_RESULTS;

extern const char DDL_RESULTS[];

extern const char INSERT_SQL[];

std::string AthenaQueryOf(const std::string &sql);

void ExpectUpdateCountStatement(MockAthena &athena, const std::string &statement_type,
                                const std::string &substatement_type, const std::string &extension,
                                const std::string &results_body);

inline void AnswerWriteCount(MockAthena &athena, int64_t count) {
  const auto text = std::to_string(count);
  ExpectUpdateCountStatement(athena, "", "", ".csv",
                             MockAthena::QueryResultsJson(0, {{"Count", "bigint", 19, 0}}, {{"Count"}, {text}}));
  AnswerCount(athena, count);
}

inline void AnswerDdl(MockAthena &athena) {
  ExpectUpdateCountStatement(athena, "", "", ".csv", DUCKDB_COUNT_HEADER_ONLY_RESULTS);
  athena.csv_body = "\"Count\"\n";
  athena.rewrite_stream = [&athena](const std::string &, const std::string &) {
    return athena.StoreIpc("SELECT 0::BIGINT AS Count WHERE false");
  };
}

inline std::string BehindNestedComments(const std::string &statement) {
  return "/* /* */ " + statement + " -- */ SELECT 1";
}

inline std::string EngineOption(const std::string &engine, const std::string &options = "") {
  const std::string option = std::string(duckdb::FederationAthenaOptionName::ENGINE_VERSION) + " '" + engine + "'";
  return options.empty() ? option : options + ", " + option;
}

constexpr const char *TEST_KMS_KEY = "arn:aws:kms:us-east-1:111122223333:key/results-key";
constexpr const char *SCHEMA_CHANGED_REMEDY =
    "If the table's schema changed, CALL athena_clear_cache(), then run the query again.";
inline const std::string CIPHERTEXT = std::string("\x8e\x32\x8f\x2b\x01\xff\xfe", 7) + " not a header row\n";
inline const std::string COUNT_ORDERS = "SELECT count(*) FROM athena_query('ath', 'SELECT id FROM sales.orders')";
constexpr const char *ORDERS_BY_ID = "1|ann;2|bob;3|cy";

inline void EncryptResults(MockAthena &athena, const std::string &option, const std::string &kms_key = "") {
  athena.workgroups["primary"].encryption_option = option;
  athena.workgroups["primary"].kms_key = kms_key;
}

inline void CheckRowsCameThroughGetQueryResults(MockAthena &athena, size_t s3_gets, size_t result_calls,
                                                const std::string &path) {
  result_calls += athena.MetadataQueryCount();
  Check(athena.S3Gets().size() == s3_gets && athena.Count("GetQueryResults") == result_calls &&
            athena.StreamGets().empty() && athena.Stopped().empty(),
        path + ": expected " + std::to_string(s3_gets) + " S3 GET(s) and " + std::to_string(result_calls) +
            " GetQueryResults call(s), no Arrow stream and nothing stopped; got " +
            std::to_string(athena.S3Gets().size()) + " and " + std::to_string(athena.Count("GetQueryResults")));
}

struct AttachedWorkGroup {
  explicit AttachedWorkGroup(bool managed = false, const duckdb::vector<std::string> &before_attach = {},
                             const std::string &path = "athena://us-east-1", const std::string &options = "",
                             const std::function<void(MockAthena &)> &prepare = nullptr)
      : athena(t) {
    WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, managed);
    AddOrders(athena);
    if (prepare) {
      prepare(athena);
    }
    FastPolling(t);
    for (const auto &sql : before_attach) {
      t.Query(sql);
    }
    AttachAthena(t, options, path);
  }
  FedTestDB t;
  MockAthena athena;
};

struct WritableWorkGroup : AttachedWorkGroup {
  const std::string route;

  explicit WritableWorkGroup(const std::string &route_p, const std::string &options = "",
                             const std::function<void(MockAthena &)> &prepare = nullptr)
      : AttachedWorkGroup(route_p == "arrow", {}, "athena://us-east-1", options, prepare), route(route_p) {
    t.Query("CALL enable_logging('athena')");
    athena.accept_writes = true;
  }

  std::string What(const std::string &label) const { return route + ": " + label; }
  duckdb::idx_t Submitted() { return athena.Submissions().size(); }
};

inline FakeResponse StreamOpenRefusal(const std::string &code = "TooManyRequestsException") {
  auto response = FakeResponse::Json("{\"Message\":\"mock: too many streams currently open\"}", 400);
  response.headers.emplace_back("x-amzn-ErrorType", code + ":http://example.invalid/coral/");
  return response;
}

inline void FailOnce(MockAthena &athena, const std::string &op, FakeResponse failure) {
  athena.override_op[op] = std::move(failure);
  athena.on_rpc = [&athena, op, calls = std::make_shared<int>(0)](const std::string &seen, const RecordedRequest &) {
    if (seen == op && (*calls)++ == 1) {
      athena.ClearOverride(op);
    }
  };
}

struct TwoCatalogs {
  explicit TwoCatalogs(const std::function<void(MockAthena &)> &prepare = nullptr) : athena(t) {
    athena.workgroups["second"] = athena.workgroups["primary"];
    AddOrders(athena);
    if (prepare) {
      prepare(athena);
    }
    FastPolling(t);
    t.Query("CALL enable_logging('athena')");
    t.Query("ATTACH 'athena://us-east-1' AS a (TYPE athena)");
    t.Query("ATTACH 'athena://us-east-1/second' AS b (TYPE athena)");
  }

  void ScratchAppearsAtTheService() {
    athena.AddTable("scratch", Table("t", {{"id", "bigint"}}), "SELECT 7::BIGINT AS id");
  }

  std::string Listings() { return std::to_string(athena.Count("ListDatabases")); }

  std::string Loads() {
    return std::to_string(athena.Count("ListTableMetadata")) + " table listings, " +
           std::to_string(athena.MetadataQueryCount()) + " metadata queries";
  }

  std::string Admit(duckdb::Connection &connection, const std::string &sql) {
    auto result = connection.Query(sql);
    return result->HasError() ? result->GetError() : std::string();
  }

  FedTestDB t;
  MockAthena athena;
};

}
