// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "mock_athena.hpp"

#include <algorithm>
#include <cstdio>
#include <numeric>
#include <stdexcept>

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/parser/parser.hpp"
#include "engine/catalog.hpp"
#include "yyjson.hpp"

using duckdb::idx_t;
using std::string;

namespace fedtest {

MockAthena::MockAthena(FedTestDB &t) : http(t.http), clock(t.clock), gen_con(gen_db) {
  gen_con.Query("SET TimeZone = 'UTC'");
  workgroups["primary"] = MockWorkGroup();
  catalogs = {"AwsDataCatalog"};
  databases["AwsDataCatalog"];
  http->SetHandler([this](const RecordedRequest &request) { return Answer(request); });
}

void MockAthena::AddTable(const string &database, MockTable table, const string &fill_sql, const string &catalog,
                          const string &store_catalog) {
  const auto qdb = duckdb::SQLIdentifier::ToString(database);
  const auto qtable = duckdb::SQLIdentifier::ToString(table.name);
  if (store_catalog.empty()) {
    Gen("CREATE SCHEMA IF NOT EXISTS " + qdb);
    Gen("CREATE OR REPLACE TABLE " + qdb + "." + qtable + " AS " + fill_sql);
  } else {
    const auto qcat = duckdb::SQLIdentifier::ToString(store_catalog);
    Gen("ATTACH IF NOT EXISTS ':memory:' AS " + qcat);
    Gen("CREATE SCHEMA IF NOT EXISTS " + qcat + "." + qdb);
    Gen("CREATE OR REPLACE TABLE " + qcat + "." + qdb + "." + qtable + " AS " + fill_sql);
    store_catalogs.insert(store_catalog);
  }
  databases[catalog][database].push_back(std::move(table));
}

void MockAthena::AddView(const string &database, MockTable view, const string &select_sql, const string &catalog) {
  const string qdb = duckdb::SQLIdentifier::ToString(database);
  const string qview = duckdb::SQLIdentifier::ToString(view.name);
  Gen("CREATE SCHEMA IF NOT EXISTS " + qdb);
  Gen("CREATE OR REPLACE VIEW " + qdb + "." + qview + " AS " + select_sql);
  databases[catalog][database].push_back(std::move(view));
}

void MockAthena::AddDatabase(const string &database, const string &catalog) {
  databases[catalog][database];
  Gen("CREATE SCHEMA IF NOT EXISTS " + duckdb::SQLIdentifier::ToString(database));
}

void MockAthena::DropTable(const string &database, const string &name, const string &catalog) {
  auto &tables = databases[catalog][database];
  tables.erase(std::remove_if(tables.begin(), tables.end(), [&](const MockTable &table) { return table.name == name; }),
               tables.end());
}

void MockAthena::Gen(const string &sql) {
  auto result = gen_con.Query(sql);
  if (result->HasError()) {
    throw std::runtime_error("mock store: " + sql + "\n  " + result->GetError());
  }
}

duckdb::vector<string> MockAthena::Bodies(const string &operation) {
  duckdb::vector<string> out;
  for (auto &request : http->RequestsFor(operation)) {
    out.push_back(request.body);
  }
  return out;
}

duckdb::vector<int64_t> MockAthena::PollGapsMs(const string &id) {
  std::lock_guard<std::mutex> guard(lock);
  duckdb::vector<int64_t> gaps;
  const std::chrono::steady_clock::time_point *previous = nullptr;
  for (auto &poll : poll_times) {
    if (poll.first != id) {
      continue;
    }
    if (previous) {
      gaps.push_back(std::chrono::duration_cast<std::chrono::milliseconds>(poll.second - *previous).count());
    }
    previous = &poll.second;
  }
  return gaps;
}

int64_t MockAthena::LastPollGapMs(const string &id) {
  const auto gaps = PollGapsMs(id);
  return gaps.empty() ? -1 : gaps.back();
}

int64_t MockAthena::TotalPollGapMs(const string &id) {
  const auto gaps = PollGapsMs(id);
  return std::accumulate(gaps.begin(), gaps.end(), int64_t{0});
}

string MockAthena::Field(const string &json, const char *name) {
  auto *doc = duckdb_yyjson::yyjson_read(json.c_str(), json.size(), 0);
  if (!doc) {
    return string();
  }
  string out;
  auto *root = duckdb_yyjson::yyjson_doc_get_root(doc);
  auto *val = root ? duckdb_yyjson::yyjson_obj_get(root, name) : nullptr;
  if (val && duckdb_yyjson::yyjson_is_str(val)) {
    out = duckdb_yyjson::yyjson_get_str(val);
  }
  duckdb_yyjson::yyjson_doc_free(doc);
  return out;
}

string MockAthena::NestedField(const string &json, const char *outer, const char *name) {
  auto *doc = duckdb_yyjson::yyjson_read(json.c_str(), json.size(), 0);
  if (!doc) {
    return string();
  }
  string out;
  auto *root = duckdb_yyjson::yyjson_doc_get_root(doc);
  auto *obj = root ? duckdb_yyjson::yyjson_obj_get(root, outer) : nullptr;
  auto *val = obj ? duckdb_yyjson::yyjson_obj_get(obj, name) : nullptr;
  if (val && duckdb_yyjson::yyjson_is_str(val)) {
    out = duckdb_yyjson::yyjson_get_str(val);
  }
  duckdb_yyjson::yyjson_doc_free(doc);
  return out;
}

string MockAthena::AthenaLabel(const duckdb::LogicalType &type, int64_t &precision, int64_t &scale) {
  using duckdb::LogicalTypeId;
  precision = 0;
  scale = 0;
  switch (type.id()) {
    case LogicalTypeId::BOOLEAN:
      return "boolean";
    case LogicalTypeId::TINYINT:
      return "tinyint";
    case LogicalTypeId::SMALLINT:
      return "smallint";
    case LogicalTypeId::INTEGER:
      return "integer";
    case LogicalTypeId::BIGINT:
      return "bigint";
    case LogicalTypeId::FLOAT:
      return "real";
    case LogicalTypeId::DOUBLE:
      return "double";
    case LogicalTypeId::VARCHAR:
      return "varchar";
    case LogicalTypeId::BLOB:
      return "varbinary";
    case LogicalTypeId::DATE:
      return "date";
    case LogicalTypeId::DECIMAL: {
      uint8_t width, decimal_scale;
      type.GetDecimalProperties(width, decimal_scale);
      precision = width;
      scale = decimal_scale;
      return "decimal";
    }
    case LogicalTypeId::TIMESTAMP:
      return "timestamp";
    case LogicalTypeId::TIMESTAMP_TZ:
      return "timestamp with time zone";
    case LogicalTypeId::LIST:
      return "array";
    case LogicalTypeId::STRUCT:
      return "row";
    case LogicalTypeId::MAP:
      return "map";
    case LogicalTypeId::UINTEGER:
      return "uinteger";
    default:
      return duckdb::StringUtil::Lower(type.ToString());
  }
}

namespace {

bool ScannedForMarkers(duckdb::SimplifiedTokenType type) {
  return type != duckdb::SimplifiedTokenType::SIMPLIFIED_TOKEN_STRING_CONSTANT &&
         type != duckdb::SimplifiedTokenType::SIMPLIFIED_TOKEN_COMMENT &&
         type != duckdb::SimplifiedTokenType::SIMPLIFIED_TOKEN_IDENTIFIER;
}

string SubstituteParameters(const string &query, const duckdb::vector<string> &parameters, string &failure) {
  if (parameters.empty()) {
    return query;
  }
  duckdb::vector<duckdb::SimplifiedToken> tokens;
  try {
    tokens = duckdb::Parser::Tokenize(query);
  } catch (std::exception &) {
    return query;
  }
  string out = tokens.empty() ? query : query.substr(0, tokens[0].start);
  idx_t markers = 0;
  for (idx_t i = 0; i < tokens.size(); i++) {
    const idx_t end = i + 1 < tokens.size() ? tokens[i + 1].start : query.size();
    for (idx_t at = tokens[i].start; at < end; at++) {
      if (query[at] == '?' && ScannedForMarkers(tokens[i].type)) {
        out += markers < parameters.size() ? parameters[markers] : string("?");
        markers++;
      } else {
        out.push_back(query[at]);
      }
    }
  }
  if (markers != parameters.size()) {
    failure = "INVALID_PARAMETER_USAGE: line 1:1: Incorrect number of parameters: expected " + std::to_string(markers) +
              " but found " + std::to_string(parameters.size());
  }
  return out;
}

duckdb::vector<string> ExecutionParametersOf(duckdb_yyjson::yyjson_val *root) {
  duckdb::vector<string> parameters;
  auto *array = root ? duckdb_yyjson::yyjson_obj_get(root, "ExecutionParameters") : nullptr;
  if (!array || !duckdb_yyjson::yyjson_is_arr(array)) {
    return parameters;
  }
  for (size_t i = 0; i < duckdb_yyjson::yyjson_arr_size(array); i++) {
    auto *member = duckdb_yyjson::yyjson_arr_get(array, i);
    parameters.push_back(duckdb_yyjson::yyjson_is_str(member) ? duckdb_yyjson::yyjson_get_str(member) : "");
  }
  return parameters;
}

bool StoreReadOnly(duckdb::Connection &connection, const string &query, bool accept_writes) {
  duckdb::vector<duckdb::unique_ptr<duckdb::SQLStatement>> statements;
  bool read_only = true;
  try {
    statements = connection.ExtractStatements(query);
  } catch (std::exception &) {
    read_only = false;
  }
  for (auto &statement : statements) {
    if (statement->type != duckdb::StatementType::SELECT_STATEMENT) {
      if (!accept_writes) {
        throw std::runtime_error("MockAthena: only SELECTs can run in the store, got: " + query);
      }
      read_only = false;
    }
  }
  return read_only;
}

void ResetStoreCatalog(duckdb::Connection &connection, bool scoped) {
  if (scoped) {
    try {
      connection.Query("USE memory");
    } catch (std::exception &) {
    }
  }
}

string QuoteCsv(const string &text) {
  string out = "\"";
  for (char c : text) {
    if (c == '"') {
      out.push_back('"');
    }
    out.push_back(c);
  }
  return out + "\"";
}

string BlobCsv(const duckdb::Value &value, bool duckdb_engine) {
  const auto &blob = duckdb::StringValue::Get(value);
  string rendered;
  for (idx_t b = 0; b < blob.size(); b++) {
    const auto byte = static_cast<unsigned char>(blob[b]);
    char piece[6];
    if (duckdb_engine) {
      if (byte >= 0x20 && byte <= 0x7e && byte != '\\') {
        rendered.push_back(static_cast<char>(byte));
        continue;
      }
      std::snprintf(piece, sizeof(piece), "\\x%02X", byte);
    } else {
      std::snprintf(piece, sizeof(piece), "%s%02x", b ? " " : "", byte);
    }
    rendered += piece;
  }
  return rendered;
}

string AthenaIntervalText(const duckdb::interval_t &interval) {
  string text;
  const int64_t clock = interval.days * duckdb::Interval::MICROS_PER_DAY + interval.micros;
  if (interval.months != 0 || clock == 0) {
    const int64_t months = std::abs(static_cast<int64_t>(interval.months));
    text = string(interval.months < 0 ? "-" : "") + std::to_string(months / 12) + "-" + std::to_string(months % 12);
  }
  if (clock != 0) {
    const int64_t magnitude = std::abs(clock);
    const int64_t seconds = magnitude / duckdb::Interval::MICROS_PER_SEC;
    char buffer[64];
    snprintf(buffer, sizeof buffer, "%s%lld %02lld:%02lld:%02lld.%06lld", clock < 0 ? "-" : "",
             static_cast<long long>(seconds / 86400), static_cast<long long>(seconds / 3600 % 24),
             static_cast<long long>(seconds / 60 % 60), static_cast<long long>(seconds % 60),
             static_cast<long long>(magnitude % duckdb::Interval::MICROS_PER_SEC));
    text += (text.empty() ? "" : " ") + string(buffer);
  }
  return text;
}

string CsvCell(const duckdb::Value &value, const duckdb::LogicalType &type, bool duckdb_engine) {
  if (value.IsNull()) {
    return string();
  }
  if (type.id() == duckdb::LogicalTypeId::BLOB) {
    return QuoteCsv(BlobCsv(value, duckdb_engine));
  }
  if (type.id() == duckdb::LogicalTypeId::INTERVAL && !duckdb_engine) {
    return QuoteCsv(AthenaIntervalText(value.GetValue<duckdb::interval_t>()));
  }
  if (type.id() == duckdb::LogicalTypeId::TIMESTAMP_TZ && !duckdb_engine) {
    const auto text = duckdb::Timestamp::ToString(duckdb::timestamp_t(value.GetValue<duckdb::timestamp_tz_t>().value));
    return QuoteCsv(text + (text.find('.') == string::npos ? ".000000" : "") + " UTC");
  }
  return QuoteCsv(value.ToString());
}

template <class RESULT>
string ResultCsv(RESULT &result, bool duckdb_engine) {
  auto header = result.GetNames();
  if (duckdb_engine) {
    duckdb::QueryResult::DeduplicateColumns(header);
  }
  string csv;
  for (idx_t i = 0; i < header.size(); i++) {
    csv += (i ? "," : "") + QuoteCsv(header[i].GetIdentifierName());
  }
  csv += "\n";
  const auto &types = result.GetTypes();
  for (idx_t row = 0; row < result.RowCount(); row++) {
    for (idx_t col = 0; col < types.size(); col++) {
      csv += (col ? "," : "") + CsvCell(ValueAt(result, col, row), types[col], duckdb_engine);
    }
    csv += "\n";
  }
  return csv;
}

string CellText(const duckdb::Value &value, const duckdb::LogicalType &type, bool duckdb_engine) {
  if (type.id() == duckdb::LogicalTypeId::BLOB) {
    return BlobCsv(value, duckdb_engine);
  }
  if (type.id() == duckdb::LogicalTypeId::INTERVAL && !duckdb_engine) {
    return AthenaIntervalText(value.GetValue<duckdb::interval_t>());
  }
  if (type.id() == duckdb::LogicalTypeId::TIMESTAMP_TZ && !duckdb_engine) {
    const auto text = duckdb::Timestamp::ToString(duckdb::timestamp_t(value.GetValue<duckdb::timestamp_tz_t>().value));
    return text + (text.find('.') == string::npos ? ".000000" : "") + " UTC";
  }
  return value.ToString();
}

}

string MockAthena::JsonRow(const duckdb::vector<string> &cells, const duckdb::vector<bool> &nulls, bool camel_keys) {
  string out = camel_keys ? "{\"data\":[" : "{\"Data\":[";
  const string value_key = camel_keys ? "{\"varCharValue\":" : "{\"VarCharValue\":";
  for (idx_t i = 0; i < cells.size(); i++) {
    const bool null = !nulls.empty() && nulls[i];
    out += (i ? "," : "") + (null ? string("{}") : value_key + JsonQuote(cells[i]) + "}");
  }
  return out + "]}";
}

string MockAthena::QueryResultsPage(const duckdb::vector<string> &rows, const duckdb::vector<MockColumnInfo> &columns,
                                    const string &next_token) {
  string info;
  for (idx_t i = 0; i < columns.size(); i++) {
    info += (i ? "," : "") + ColumnInfoJson(columns[i], false);
  }
  string out = "{\"ResultSet\":{\"Rows\":[" + duckdb::StringUtil::Join(rows, ",") +
               "],\"ResultSetMetadata\":{\"ColumnInfo\":[" + info + "]}}";
  if (!next_token.empty()) {
    out += ",\"NextToken\":" + JsonQuote(next_token);
  }
  return out + ",\"UpdateCount\":0}";
}

idx_t MockAthena::UIntField(const string &json, const char *name) {
  auto *doc = duckdb_yyjson::yyjson_read(json.c_str(), json.size(), 0);
  if (!doc) {
    return 0;
  }
  idx_t out = 0;
  auto *root = duckdb_yyjson::yyjson_doc_get_root(doc);
  auto *val = root ? duckdb_yyjson::yyjson_obj_get(root, name) : nullptr;
  if (val && duckdb_yyjson::yyjson_is_uint(val)) {
    out = duckdb_yyjson::yyjson_get_uint(val);
  }
  duckdb_yyjson::yyjson_doc_free(doc);
  return out;
}

string MockAthena::ColumnInfoJson(const MockColumnInfo &column, bool camel_keys) {
  auto key = [&](string name) {
    if (camel_keys) {
      name[0] = static_cast<char>(std::tolower(static_cast<unsigned char>(name[0])));
    }
    return "\"" + name + "\":";
  };
  return "{" + key("CatalogName") + "\"hive\"," + key("Name") + JsonQuote(column.name) + "," + key("Label") +
         JsonQuote(column.name) + "," + key("Type") + JsonQuote(column.type) + "," + key("Precision") +
         std::to_string(column.precision) + "," + key("Scale") + std::to_string(column.scale) + "," + key("Nullable") +
         "\"UNKNOWN\"}";
}

void MockAthena::RenderRows(Execution &execution, FedTestDB::QueryResultPtr::element_type &result) {
  const auto &types = result.GetTypes();
  const bool duckdb_engine = DuckDbEngine(execution.engine_version);
  const bool engine_cells = duckdb_engine && !execution.output_location.empty();
  execution.csv = ResultCsv(result, engine_cells);
  auto header = result.GetNames();
  if (duckdb_engine) {
    duckdb::QueryResult::DeduplicateColumns(header);
  }
  duckdb::vector<string> cells;
  duckdb::vector<bool> nulls;
  for (auto &name : header) {
    cells.push_back(name.GetIdentifierName());
    nulls.push_back(false);
  }
  auto emit = [&]() { execution.result_rows.push_back(JsonRow(cells, nulls, false)); };
  emit();
  for (idx_t row = 0; row < result.RowCount(); row++) {
    for (idx_t col = 0; col < types.size(); col++) {
      auto value = ValueAt(result, col, row);
      nulls[col] = value.IsNull();
      const bool engine_text =
          types[col].id() == duckdb::LogicalTypeId::BLOB || types[col].id() == duckdb::LogicalTypeId::INTERVAL;
      cells[col] = nulls[col] ? string() : CellText(value, types[col], engine_text ? duckdb_engine : engine_cells);
    }
    emit();
  }
}

void MockAthena::RunInStore(Execution &execution) {
  const bool read_only = StoreReadOnly(gen_con, execution.query, accept_writes);
  if (accept_writes && !read_only) {
    execution.state = "SUCCEEDED";
    return;
  }
  const bool scoped_catalog = !execution.context_catalog.empty() && store_catalogs.count(execution.context_catalog) > 0;
  const bool scoped = scoped_catalog || !execution.database.empty();
  if (scoped) {
    string target = scoped_catalog ? duckdb::SQLIdentifier::ToString(execution.context_catalog) : "memory";
    if (!execution.database.empty()) {
      target += "." + duckdb::SQLIdentifier::ToString(execution.database);
    }
    Gen("USE " + target);
  }
  auto result = gen_con.Query(StoreQuery(execution.query));
  if (result->HasError()) {
    execution.state = "FAILED";
    execution.reason = result->GetError();
    execution.athena_error =
        "{\"ErrorCategory\":2,\"ErrorType\":1301,\"Retryable\":false,\"ErrorMessage\":" + JsonQuote(execution.reason) +
        "}";
    ResetStoreCatalog(gen_con, scoped);
    return;
  }
  auto &types = result->GetTypes();
  auto &names = result->GetNames();
  for (idx_t i = 0; i < types.size(); i++) {
    MockColumnInfo column;
    column.name = names[i].GetIdentifierName();
    column.type = AthenaLabel(types[i], column.precision, column.scale);
    execution.columns.push_back(column);
  }
  execution.bytes = StoreIpc(execution.query);
  RenderRows(execution, *result);
  execution.state = "SUCCEEDED";
  ResetStoreCatalog(gen_con, scoped);
}

MockAthena::Execution *MockAthena::ExecutionForObjectPath(const string &path) {
  for (auto &entry : executions) {
    const auto &location = entry.second.output_location;
    const string prefix = "s3://";
    if (location.rfind(prefix, 0) != 0) {
      continue;
    }
    if ("/" + location.substr(prefix.size()) == path) {
      return &entry.second;
    }
  }
  return nullptr;
}

string MockAthena::ResultConfigurationJson(const Execution &execution) {
  string members;
  if (!execution.output_location.empty()) {
    members = "\"OutputLocation\":" + JsonQuote(execution.output_location);
  }
  if (!execution.encryption_option.empty()) {
    members += string(members.empty() ? "" : ",") +
               "\"EncryptionConfiguration\":{\"EncryptionOption\":" + JsonQuote(execution.encryption_option) +
               (execution.kms_key.empty() ? "" : ",\"KmsKey\":" + JsonQuote(execution.kms_key)) + "}";
  }
  return members.empty() ? members : ",\"ResultConfiguration\":{" + members + "}";
}

static void DeclareLength(FakeResponse &response, const string &content_length) {
  if (content_length != "omit") {
    response.headers.emplace_back("Content-Length",
                                  content_length.empty() ? std::to_string(response.body.size()) : content_length);
  }
}

FakeResponse MockAthena::S3Error(int status, const string &code) {
  FakeResponse response;
  response.status = status;
  response.body = "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>" + code + "</Code><Message>mock: " + code +
                  "</Message><RequestId>mock-s3-request</RequestId></Error>";
  response.headers.emplace_back("Content-Type", "application/xml");
  response.headers.emplace_back("Content-Length", std::to_string(response.body.size()));
  return response;
}

FakeResponse MockAthena::S3Object(const string &object, const string &range) {
  FakeResponse response;
  if (range.empty()) {
    response.status = 200;
    response.body = object;
  } else {
    const idx_t start = RangeOffset(range);
    if (start >= object.size()) {
      return S3Error(416, "InvalidRange");
    }
    const idx_t end = std::min<idx_t>(std::stoull(range.substr(range.find('-') + 1)), object.size() - 1);
    response.status = 206;
    response.body = object.substr(start, end - start + 1);
    response.headers.emplace_back("Content-Range", "bytes " + std::to_string(start) + "-" + std::to_string(end) + "/" +
                                                       std::to_string(object.size()));
  }
  response.headers.emplace_back("Content-Type", "text/csv");
  DeclareLength(response, content_length);
  return response;
}

FakeResponse MockAthena::AnswerS3(const RecordedRequest &request) {
  if (on_s3) {
    on_s3(request);
  }
  std::lock_guard<std::mutex> guard(lock);
  s3_gets.push_back(request.url);
  s3_ranges.push_back(request.Header("Range"));
  auto answer = [&]() -> FakeResponse {
    if (!s3_request_error.empty()) {
      FakeResponse response;
      response.request_error = s3_request_error;
      return response;
    }
    if (s3_status != 200) {
      return S3Error(s3_status, s3_status == 403   ? "AccessDenied"
                                : s3_status == 301 ? "PermanentRedirect"
                                : s3_status == 503 ? "SlowDown"
                                : s3_status >= 500 ? "InternalError"
                                                   : "NoSuchKey");
    }
    auto canned = s3_objects.find(request.path);
    if (canned != s3_objects.end()) {
      return S3Object(canned->second, request.Header("Range"));
    }
    if (auto *execution = ExecutionForObjectPath(request.path)) {
      return S3Object(csv_body.empty() ? execution->csv : csv_body, request.Header("Range"));
    }
    return S3Error(404, "NoSuchKey");
  };
  auto response = answer();
  if (shape_s3) {
    shape_s3(response, request, s3_gets.size());
  }
  return response;
}

string MockAthena::TableJson(const MockTable &table) {
  string out = "{\"Name\":" + JsonQuote(table.name) + ",\"TableType\":" + JsonQuote(table.table_type) +
               ",\"Columns\":" + ColumnsJson(table.columns);
  if (!table.partition_keys.empty()) {
    out += ",\"PartitionKeys\":" + ColumnsJson(table.partition_keys);
  }
  if (!table.parameters_json.empty()) {
    out += ",\"Parameters\":" + table.parameters_json;
  }
  return out + "}";
}

string MockAthena::ColumnsJson(const duckdb::vector<MockColumn> &columns) {
  string out = "[";
  for (idx_t i = 0; i < columns.size(); i++) {
    out += (i ? "," : "") + string("{\"Name\":") + JsonQuote(columns[i].name) +
           ",\"Type\":" + JsonQuote(columns[i].hive_type) + "}";
  }
  return out + "]";
}

static FakeResponse UnknownCatalog(const string &catalog) {
  return FakeResponse::Json(
      "{\"__type\":\"InvalidRequestException\",\"AthenaErrorCode\":\"INVALID_INPUT\",\"Message\":" +
          JsonQuote("Cannot find catalog " + catalog + ".") + "}",
      400);
}

FakeResponse MockAthena::AnswerGet(const RecordedRequest &request) {
  if (request.url.rfind("https://s3.", 0) == 0 || request.url.rfind("https://s3-fips.", 0) == 0) {
    return AnswerS3(request);
  }
  return AnswerStream(request);
}

FakeResponse MockAthena::AnswerGetTableMetadata(const std::string &body) {
  auto catalog = Field(body, "CatalogName");
  auto database = Field(body, "DatabaseName");
  auto name = Field(body, "TableName");
  if (name.size() > 128) {
    return FakeResponse::Error(400, "InvalidRequestException",
                               "1 validation error detected: Value at 'tableName' failed to satisfy constraint: "
                               "Member must have length less than or equal to 128");
  }
  auto found = databases.find(catalog);
  if (found == databases.end()) {
    return UnknownCatalog(catalog);
  }
  const MockTable *hit = nullptr;
  for (const auto &by_db : found->second) {
    if (!duckdb::StringUtil::CIEquals(by_db.first, database)) {
      continue;
    }
    for (const auto &table : by_db.second) {
      if (duckdb::StringUtil::CIEquals(table.name, name)) {
        hit = &table;
        break;
      }
    }
  }
  if (!hit) {
    return FakeResponse::Error(400, "MetadataException",
                               "Entity Not Found (Service: AmazonDataCatalog; Status Code: 400; Error Code: "
                               "EntityNotFoundException; Request ID: mock; Proxy: null)");
  }
  return FakeResponse::Json("{\"TableMetadata\":" + TableJson(*hit) + "}");
}

FakeResponse MockAthena::Answer(const RecordedRequest &request) {
  if (request.type == duckdb::RequestType::GET_REQUEST) {
    return AnswerGet(request);
  }
  const auto op = request.Operation();
  if (on_rpc) {
    on_rpc(op, request);
  }
  std::lock_guard<std::mutex> guard(lock);
  if (op == "GetQueryExecution") {
    poll_times.emplace_back(Field(request.body, "QueryExecutionId"), clock->Now());
  }
  auto canned = override_op.find(op);
  if (canned != override_op.end()) {
    return canned->second;
  }
  const auto &body = request.body;
  if (op == "GetWorkGroup") {
    auto name = Field(body, "WorkGroup");
    auto entry = workgroups.find(name);
    if (entry == workgroups.end()) {
      return FakeResponse::Error(400, "InvalidRequestException", "WorkGroup is not found: " + name);
    }
    auto &wg = entry->second;
    string configuration = "{\"EngineVersion\":{\"SelectedEngineVersion\":" + JsonQuote(wg.selected_engine);
    if (!wg.effective_engine.empty()) {
      configuration += ",\"EffectiveEngineVersion\":" + JsonQuote(wg.effective_engine);
    }
    configuration += "}";
    if (wg.managed_results) {
      configuration += ",\"ManagedQueryResultsConfiguration\":{\"Enabled\":true}";
    } else {
      configuration += ",\"ResultConfiguration\":{\"OutputLocation\":" + JsonQuote(wg.output_location) + "}";
    }
    configuration += ",\"EnforceWorkGroupConfiguration\":";
    configuration += wg.enforce_configuration ? "true" : "false";
    configuration += "}";
    return FakeResponse::Json("{\"WorkGroup\":{\"Name\":" + JsonQuote(name) + ",\"State\":" + JsonQuote(wg.state) +
                              ",\"Configuration\":" + configuration + "}}");
  }
  if (op == "GetCatalogs") {
    auto parent = Field(body, "ParentCatalogId");
    return FakeResponse::Json(Page(glue_catalogs[parent], body, "CatalogList",
                                   [](const string &name) { return "{\"Name\":" + JsonQuote(name) + "}"; }));
  }
  if (op == "ListDataCatalogs") {
    return FakeResponse::Json(Page(catalogs, body, "DataCatalogsSummary", [](const string &name) {
      return "{\"CatalogName\":" + JsonQuote(name) + ",\"Type\":\"GLUE\",\"Status\":\"CREATE_COMPLETE\"}";
    }));
  }
  if (op == "ListDatabases") {
    auto catalog = Field(body, "CatalogName");
    auto found = databases.find(catalog);
    if (found == databases.end()) {
      return UnknownCatalog(catalog);
    }
    duckdb::vector<string> names;
    for (auto &entry : found->second) {
      names.push_back(entry.first);
    }
    return FakeResponse::Json(
        Page(names, body, "DatabaseList", [](const string &name) { return "{\"Name\":" + JsonQuote(name) + "}"; }));
  }
  if (op == "ListTableMetadata") {
    auto catalog = Field(body, "CatalogName");
    auto database = Field(body, "DatabaseName");
    auto found = databases.find(catalog);
    if (found == databases.end()) {
      return FakeResponse::Error(400, "MetadataException", "Catalog " + catalog + " not found");
    }
    auto &by_db = found->second;
    if (by_db.find(database) == by_db.end()) {
      return FakeResponse::Error(400, "MetadataException", "mock has no database " + database);
    }
    auto refused = override_listing_of.find(database);
    if (refused != override_listing_of.end()) {
      return refused->second;
    }
    return FakeResponse::Json(Page(by_db[database], body, "TableMetadataList", [](const MockTable &table) {
      string out = "{\"Name\":" + JsonQuote(table.name) + ",\"TableType\":" + JsonQuote(table.table_type) +
                   ",\"Columns\":" + ColumnsJson(table.columns);
      if (!table.partition_keys.empty()) {
        out += ",\"PartitionKeys\":" + ColumnsJson(table.partition_keys);
      }
      if (!table.parameters_json.empty()) {
        out += ",\"Parameters\":" + table.parameters_json;
      }
      return out + "}";
    }));
  }
  if (op == "GetDatabase" || op == "GetTableMetadata") {
    auto catalog = Field(body, "CatalogName");
    auto database = Field(body, "DatabaseName");
    auto found = databases.find(catalog);
    if (found == databases.end()) {
      return UnknownCatalog(catalog);
    }
    auto entry = found->second.end();
    for (auto it = found->second.begin(); it != found->second.end(); ++it) {
      if (duckdb::StringUtil::CIEquals(it->first, database)) {
        entry = it;
      }
    }
    const auto not_found = [&](const string &what) {
      return FakeResponse::Error(400, "MetadataException",
                                 what +
                                     " not found. (Service: AmazonDataCatalog; Status Code: 400; Error Code: "
                                     "EntityNotFoundException; Request ID: 00000000-0000-0000-0000-000000000000; "
                                     "Proxy: null)");
    };
    if (entry == found->second.end()) {
      return not_found("Database " + database);
    }
    if (op == "GetDatabase") {
      return FakeResponse::Json("{\"Database\":{\"Name\":" + JsonQuote(entry->first) + "}}");
    }
    auto name = Field(body, "TableName");
    for (auto &table : entry->second) {
      if (duckdb::StringUtil::CIEquals(table.name, name)) {
        string out = "{\"Name\":" + JsonQuote(table.name) + ",\"TableType\":" + JsonQuote(table.table_type) +
                     ",\"Columns\":" + ColumnsJson(table.columns);
        if (!table.partition_keys.empty()) {
          out += ",\"PartitionKeys\":" + ColumnsJson(table.partition_keys);
        }
        if (!table.parameters_json.empty()) {
          out += ",\"Parameters\":" + table.parameters_json;
        }
        return FakeResponse::Json("{\"TableMetadata\":" + out + "}}");
      }
    }
    return not_found("Table " + name);
  }
  if (op == "StartQueryExecution") {
    MockSubmission submission;
    submission.id = "qid-" + std::to_string(submissions.size() + 1);
    submission.query = Field(body, "QueryString");
    submission.workgroup = Field(body, "WorkGroup");
    submission.token = Field(body, "ClientRequestToken");
    for (const auto &earlier : submissions) {
      if (!submission.token.empty() && earlier.token == submission.token) {
        return FakeResponse::Json("{\"QueryExecutionId\":" + JsonQuote(earlier.id) + "}");
      }
    }
    submission.engine_version = Field(body, "EngineVersion");
    submission.output_location = NestedField(body, "ResultConfiguration", "OutputLocation");
    if (auto *doc = duckdb_yyjson::yyjson_read(body.c_str(), body.size(), 0)) {
      auto *root = duckdb_yyjson::yyjson_doc_get_root(doc);
      submission.execution_parameters = ExecutionParametersOf(root);
      auto *result_configuration = root ? duckdb_yyjson::yyjson_obj_get(root, "ResultConfiguration") : nullptr;
      submission.has_result_configuration = result_configuration != nullptr;
      if (result_configuration && duckdb_yyjson::yyjson_is_obj(result_configuration)) {
        submission.result_configuration_keys = duckdb_yyjson::yyjson_obj_size(result_configuration);
        auto *encryption = duckdb_yyjson::yyjson_obj_get(result_configuration, "EncryptionConfiguration");
        if (encryption && duckdb_yyjson::yyjson_is_obj(encryption)) {
          submission.encryption_configuration_keys = duckdb_yyjson::yyjson_obj_size(encryption);
          auto *option = duckdb_yyjson::yyjson_obj_get(encryption, "EncryptionOption");
          if (option && duckdb_yyjson::yyjson_is_str(option)) {
            submission.encryption_option = duckdb_yyjson::yyjson_get_str(option);
          }
          auto *key = duckdb_yyjson::yyjson_obj_get(encryption, "KmsKey");
          if (key && duckdb_yyjson::yyjson_is_str(key)) {
            submission.encryption_kms_key = duckdb_yyjson::yyjson_get_str(key);
          }
        }
      }
      duckdb_yyjson::yyjson_doc_free(doc);
    }
    submissions.push_back(submission);
    auto wg = workgroups.find(submission.workgroup);
    if (wg != workgroups.end() && wg->second.enforce_configuration && !submission.engine_version.empty() &&
        submission.engine_version != wg->second.effective_engine &&
        !(DuckDbEngine(submission.engine_version) && DuckDbEngine(wg->second.effective_engine))) {
      return FakeResponse::Error(400, "InvalidRequestException",
                                 "EngineVersion '" + submission.engine_version +
                                     "' is not supported for workgroups that enforce workgroup configuration.");
    }
    Execution execution;
    execution.engine_version = submission.engine_version;
    if (execution.engine_version.empty() && wg != workgroups.end()) {
      execution.engine_version =
          wg->second.effective_engine.empty() ? wg->second.selected_engine : wg->second.effective_engine;
    }
    if (!effective_engine_override.empty()) {
      execution.engine_version = effective_engine_override;
    }
    if (!submission.execution_parameters.empty() && DuckDbEngine(execution.engine_version) &&
        !duckdb_accepts_execution_parameters) {
      return FakeResponse::Error(400, "InvalidRequestException",
                                 "Execution parameters (prepared statements) are not supported on DuckDB.");
    }
    execution.query = SubstituteParameters(submission.query, submission.execution_parameters, execution.reason);
    if (wg != workgroups.end() && !wg->second.managed_results && !wg->second.output_location.empty()) {
      execution.output_location = wg->second.output_location + submission.id + result_extension;
    }
    if (wg != workgroups.end()) {
      const bool client_wins = !wg->second.enforce_configuration && !submission.encryption_option.empty();
      execution.encryption_option = client_wins ? submission.encryption_option : wg->second.encryption_option;
      execution.kms_key = client_wins ? submission.encryption_kms_key : wg->second.kms_key;
    }
    execution.context_catalog = NestedField(body, "QueryExecutionContext", "Catalog");
    execution.database = NestedField(body, "QueryExecutionContext", "Database");
    if (execution.reason.empty()) {
      try {
        RunInStore(execution);
      } catch (...) {
        submissions.pop_back();
        throw;
      }
    } else {
      execution.state = "FAILED";
    }
    if (!force_state.empty()) {
      execution.state = force_state;
      execution.reason = force_reason;
      execution.athena_error = force_athena_error;
    }
    executions[submission.id] = std::move(execution);
    auto answer =
        FakeResponse::Json(start_body.empty() ? "{\"QueryExecutionId\":" + JsonQuote(submission.id) + "}" : start_body);
    if (shape_start) {
      shape_start(answer, submission);
    }
    return answer;
  }
  if (op == "GetQueryExecution") {
    if (!query_execution_body.empty()) {
      return FakeResponse::Json(query_execution_body);
    }
    auto id = Field(body, "QueryExecutionId");
    auto entry = executions.find(id);
    if (entry == executions.end()) {
      return FakeResponse::Error(400, "InvalidRequestException", "QueryExecution " + id + " was not found");
    }
    auto &execution = entry->second;
    string state = execution.state;
    string reason = execution.reason;
    string athena_error = execution.athena_error;
    if (never_finish || execution.polls < running_polls) {
      state = execution.polls == 0 ? "QUEUED" : "RUNNING";
      reason.clear();
      athena_error.clear();
    }
    execution.polls++;
    string status = "{\"State\":" + JsonQuote(state);
    if (!reason.empty()) {
      status += ",\"StateChangeReason\":" + JsonQuote(reason);
    }
    if (!athena_error.empty()) {
      status += ",\"AthenaError\":" + athena_error;
    }
    status += "}";
    string reported = "{\"QueryExecutionId\":" + JsonQuote(id) + ",\"Status\":" + status +
                      ",\"StatementType\":" + JsonQuote(statement_type) +
                      ",\"SubstatementType\":" + JsonQuote(substatement_type);
    if (!execution.engine_version.empty()) {
      reported += ",\"EngineVersion\":{\"EffectiveEngineVersion\":" + JsonQuote(execution.engine_version) + "}";
    }
    reported += ResultConfigurationJson(execution);
    return FakeResponse::Json("{\"QueryExecution\":" + reported + "}}");
  }
  if (op == "StopQueryExecution") {
    stopped.push_back(Field(body, "QueryExecutionId"));
    return FakeResponse::Json("{}");
  }
  if (op == "GetPreparedStatement") {
    auto name = Field(body, "StatementName");
    auto found = prepared_statements.find(name);
    if (found == prepared_statements.end()) {
      return FakeResponse::Error(400, "ResourceNotFoundException", "Prepared statement " + name + " was not found");
    }
    return FakeResponse::Json("{\"PreparedStatement\":{\"StatementName\":" + JsonQuote(name) +
                              ",\"QueryStatement\":" + JsonQuote(found->second) +
                              ",\"WorkGroupName\":" + JsonQuote(Field(body, "WorkGroup")) + "}}");
  }
  if (op == "GetQueryResults") {
    if (!query_results_error.empty()) {
      return FakeResponse::Error(400, "InvalidRequestException", query_results_error);
    }
    if (!query_results_body.empty()) {
      return FakeResponse::Json(query_results_body);
    }
    auto id = Field(body, "QueryExecutionId");
    auto entry = executions.find(id);
    if (entry == executions.end()) {
      return FakeResponse::Error(400, "InvalidRequestException", "QueryExecution " + id + " was not found");
    }
    const auto &columns = override_metadata ? metadata : entry->second.columns;
    auto rows = entry->second.result_rows;
    if (rows.empty() && !columns.empty()) {
      duckdb::vector<string> names;
      for (const auto &column : columns) {
        names.push_back(column.name);
      }
      rows.push_back(JsonRow(names, {}, false));
    }
    const auto asked = Field(body, "NextToken");
    const bool emptying = asked.rfind("empty-", 0) == 0;
    const idx_t emptied = emptying ? std::stoull(asked.substr(6)) : 0;
    if (query_results_empty_pages > 0 && (asked.empty() || emptying) && emptied < query_results_empty_pages) {
      return FakeResponse::Json(QueryResultsPage({}, columns, "empty-" + std::to_string(emptied + 1)));
    }
    const idx_t start = emptying ? 0 : TokenStart(asked);
    idx_t page = UIntField(body, "MaxResults");
    page = page == 0 ? rows.size() : page;
    if (query_results_page_rows > 0) {
      page = std::min<idx_t>(page, query_results_page_rows);
    }
    const idx_t end = std::min<idx_t>(rows.size(), start + page);
    duckdb::vector<string> slice(rows.begin() + duckdb::NumericCast<int64_t>(start),
                                 rows.begin() + duckdb::NumericCast<int64_t>(end));
    return FakeResponse::Json(QueryResultsPage(slice, columns, end < rows.size() ? Token(end) : ""));
  }
  return FakeResponse::Error(400, "UnknownOperationException", "mock does not implement " + op);
}

std::string MockAthena::QueryResultsJson(int64_t update_count, const duckdb::vector<MockColumnInfo> &columns,
                                         const duckdb::vector<duckdb::vector<std::string>> &rows) {
  string info = "[";
  for (idx_t i = 0; i < columns.size(); i++) {
    info += (i ? "," : "") + ColumnInfoJson(columns[i], false);
  }
  string data = "[";
  for (idx_t r = 0; r < rows.size(); r++) {
    data += (r ? "," : "") + string("{\"Data\":[");
    for (idx_t c = 0; c < rows[r].size(); c++) {
      data += (c ? "," : "") + string("{\"VarCharValue\":") + JsonQuote(rows[r][c]) + "}";
    }
    data += "]}";
  }
  return "{\"UpdateCount\":" + std::to_string(update_count) + ",\"ResultSet\":{\"Rows\":" + data +
         "],\"ResultSetMetadata\":{\"ColumnInfo\":" + info + "]}}}";
}

static FakeResponse PlainText(int status, const std::string &body) {
  FakeResponse response;
  response.status = status;
  response.body = body;
  response.headers.emplace_back("Content-Type", "text/plain");
  response.headers.emplace_back("Content-Length", std::to_string(body.size()));
  return response;
}

FakeResponse MockAthena::AnswerStream(const RecordedRequest &request) {
  idx_t nth = 0;
  auto response = AnswerStreamModel(request, nth);
  if (shape_stream) {
    shape_stream(response, nth);
  }
  return response;
}

FakeResponse MockAthena::AnswerStreamModel(const RecordedRequest &request, idx_t &nth) {
  std::lock_guard<std::mutex> guard(lock);

  auto path = request.path;
  const string prefix = "/query-executions/";
  string id;
  auto begin = path.find(prefix);
  auto end = path.rfind("/result-stream");
  if (begin != string::npos && end != string::npos && end > begin + prefix.size()) {
    id = path.substr(begin + prefix.size(), end - begin - prefix.size());
  }
  stream_gets.push_back(id);
  nth = stream_gets.size();
  idx_t offset = RangeOffset(request.Header("Range"));
  auto record = [&](idx_t served) { stream_reads.push_back({id, offset, served}); };
  if (stream_transport_error) {
    record(0);
    return FakeResponse::TransportError("mock: connection reset");
  }
  FakeResponse response;
  if (stream_status != 200) {
    record(0);
    response.status = stream_status;
    response.body = stream_error_body;
    response.headers.emplace_back("x-amzn-RequestId", "mock-stream-request");
    response.headers.emplace_back("Content-Type", "application/json");
    response.headers.emplace_back("Content-Length", std::to_string(response.body.size()));
    return response;
  }
  if (offset > 0 && resume_errors > 0) {
    resume_errors--;
    record(0);
    return PlainText(429, "mock refusing the resumed read on purpose");
  }
  auto entry = executions.find(id);
  if (entry == executions.end()) {
    record(0);
    response.status = 404;
    response.body = "{\"Message\":\"no execution " + id + "\"}";
    response.headers.emplace_back("Content-Length", std::to_string(response.body.size()));
    return response;
  }
  if (WritesCsv(entry->second)) {
    record(0);
    response.status = 400;
    response.body =
        "{\"AthenaErrorCode\":\"INVALID_INPUT\","
        "\"Message\":\"mock: result streams are unavailable for bucket results\"}";
    response.headers.emplace_back("Content-Type", "application/json");
    response.headers.emplace_back("Content-Length", std::to_string(response.body.size()));
    return response;
  }
  auto bytes = entry->second.bytes;
  if (rewrite_stream) {
    bytes = rewrite_stream(entry->second.query, bytes);
  }
  const idx_t whole = bytes.size();
  offset = std::min<idx_t>(offset, whole);
  response.body = bytes.substr(offset);
  response.headers.emplace_back("Content-Type", content_type);
  if (offset > 0) {
    response.status = 206;
    response.headers.emplace_back("Content-Range", "bytes " + std::to_string(offset) + "-" + std::to_string(whole - 1) +
                                                       "/" + std::to_string(whole));
    response.headers.emplace_back("Content-Length", std::to_string(whole - offset));
  } else {
    DeclareLength(response, content_length);
  }
  idx_t cut_at = whole;
  for (auto cut : stream_cuts) {
    if (cut > offset && cut < cut_at) {
      cut_at = cut;
    }
  }
  if (cut_at < whole) {
    response.deliver_bytes = cut_at - offset;
    response.request_error_after = "mock: connection reset at a chosen byte";
  }
  if (offset > 0 && resume_throttles > 0) {
    resume_throttles--;
    response.replays.push_back(PlainText(429, "mock throttling the resumed read"));
  }
  if (offset > 0 && shape_resume) {
    shape_resume(response, offset, bytes);
  }
  response.chunk_bytes = chunk_bytes;
  record(std::min<idx_t>(response.deliver_bytes, response.body.size()));
  return response;
}

static string QueryParam(const string &path, const string &name) {
  const auto question = path.find('?');
  if (question == string::npos) {
    return string();
  }
  for (auto &part : duckdb::StringUtil::Split(path.substr(question + 1), '&')) {
    if (part.rfind(name + "=", 0) == 0) {
      return duckdb::StringUtil::URLDecode(part.substr(name.size() + 1));
    }
  }
  return string();
}

void Rediscover(FedTestDB &t) {
  t.InTransaction([&](duckdb::ClientContext &context) {
    duckdb::Catalog::GetCatalog(context, "ath").Cast<duckdb::FederationCatalog>().Rediscover(context);
  });
}

void AddOrders(MockAthena &athena) {
  MockTable orders;
  orders.name = "orders";
  orders.columns = {{"id", "bigint"}, {"name", "string"}, {"amount", "decimal(10,2)"}, {"day", "date"}};
  orders.parameters_json = "{\"recordCount\":\"3\"}";
  athena.AddTable("sales", orders,
                  "SELECT * FROM (VALUES (1::BIGINT, 'ann', 10.50::DECIMAL(10,2), DATE '2026-01-01'), "
                  "(2::BIGINT, 'bob', 20.00::DECIMAL(10,2), DATE '2026-01-02'), "
                  "(3::BIGINT, 'cy', 30.25::DECIMAL(10,2), DATE '2026-01-03')) v(id, name, amount, day)");
}

void AddRegionTargets(MockAthena &athena, const string &catalog, const string &store_catalog, const string &database) {
  MockTable t;
  t.name = "region_targets";
  t.columns = {{"id", "bigint"}, {"label", "string"}};
  t.parameters_json = "{\"table_type\":\"ICEBERG\"}";
  athena.AddTable(database, t,
                  "SELECT * FROM (VALUES (1::BIGINT, 'north'), (2::BIGINT, 'south'), (3::BIGINT, 'east')) "
                  "v(id, label)",
                  catalog, store_catalog);
}

const char kRegionRows[] = "1|north;2|south;3|east";

void AddS3TablesGoodsBucket(MockAthena &athena) {
  athena.catalogs = {duckdb::FEDERATION_ATHENA_DEFAULT_CATALOG};
  athena.glue_catalogs["s3tablescatalog"] = {"goods"};
  AddRegionTargets(athena, "s3tablescatalog/goods", "s3tablescatalog/goods");
}

void AnswerCount(MockAthena &athena, int64_t count) {
  const auto text = std::to_string(count);
  athena.csv_body = "\"Count\"\n\"" + text + "\"\n";
  athena.rewrite_stream = [&athena, text](const string &, const string &) {
    return athena.StoreIpc("SELECT " + text + "::BIGINT AS Count");
  };
}

string LastExecutionCatalog(MockAthena &athena) {
  const auto bodies = athena.Bodies("StartQueryExecution");
  return bodies.empty() ? string() : MockAthena::NestedField(bodies.back(), "QueryExecutionContext", "Catalog");
}

string UpdateCountResults(int64_t update_count) {
  return MockAthena::QueryResultsJson(update_count, {{"rows", "bigint", 19, 0}}, {});
}

const string DUCKDB_COUNT_RESULTS = MockAthena::QueryResultsJson(0, {{"Count", "bigint", 19, 0}}, {{"Count"}, {"4"}});

const string DUCKDB_COUNT_HEADER_ONLY_RESULTS =
    MockAthena::QueryResultsJson(0, {{"Count", "bigint", 19, 0}}, {{"Count"}});

const string DUCKDB_SUCCESS_RESULTS = MockAthena::QueryResultsJson(0, {{"Success", "boolean", 0, 0}}, {{"Success"}});

const char DDL_RESULTS[] = "{\"ResultSet\":{\"Rows\":[],\"ResultSetMetadata\":{\"ColumnInfo\":[]}}}";

const char INSERT_SQL[] = "INSERT INTO sales.orders VALUES (4, ''Initech'', 40.00, DATE ''2026-01-04'')";

string AthenaQueryOf(const string &sql) { return "SELECT * FROM athena_query('ath', '" + sql + "')"; }

void ExpectUpdateCountStatement(MockAthena &athena, const string &statement_type, const string &substatement_type,
                                const string &extension, const string &results_body) {
  athena.statement_type = statement_type;
  athena.substatement_type = substatement_type;
  athena.result_extension = extension;
  athena.query_results_body = results_body;
}

}
