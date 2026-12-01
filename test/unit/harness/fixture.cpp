// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "fixture.hpp"

#include <algorithm>
#include <cstdlib>
#include <stdexcept>

#include "duckdb/common/arrow/arrow_converter.hpp"
#include "duckdb/common/exception/http_exception.hpp"
#include "duckdb/common/file_opener.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/secret/secret.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include "engine/register.hpp"
#include "nanoarrow/nanoarrow.h"
#include "nanoarrow/nanoarrow_ipc.h"
#include "source/register.hpp"
#include "source/type_registry.hpp"
#include "transport/arrow_ipc/arrow_type_recovery.hpp"
#include "unit.hpp"

namespace fedtest {

using namespace duckdb;

string RecordedRequest::Header(const string& key) const {
  for (auto& header : headers) {
    if (StringUtil::CIEquals(header.first, key)) {
      return header.second;
    }
  }
  return string();
}

string RecordedRequest::Operation() const {
  auto target = Header("X-Amz-Target");
  auto dot = target.find('.');
  return dot == string::npos ? target : target.substr(dot + 1);
}

FakeResponse FakeResponse::Json(const string& body, int status) {
  FakeResponse response;
  response.status = status;
  response.body = body;
  response.headers.emplace_back("Content-Type", "application/x-amz-json-1.1");
  return response;
}

FakeResponse FakeResponse::Error(int status, const string& type, const string& message) {
  return Json("{\"__type\":" + JsonQuote(type) + ",\"Message\":" + JsonQuote(message) + "}", status);
}

FakeResponse FakeResponse::TransportError(const string& error) {
  FakeResponse response;
  response.status = 0;
  response.request_error = error;
  return response;
}

void FakeResponse::SetHeader(const string& name, const string& value) {
  for (auto& header : headers) {
    if (StringUtil::CIEquals(header.first, name)) {
      header.second = value;
      return;
    }
  }
  headers.emplace_back(name, value);
}

void FakeResponse::RemoveHeader(const string& name) {
  headers.erase(
      std::remove_if(headers.begin(), headers.end(),
                     [&](const std::pair<string, string>& header) { return StringUtil::CIEquals(header.first, name); }),
      headers.end());
}

void FakeHttpUtil::SetHandler(Handler handler_p) {
  std::lock_guard<std::mutex> guard(lock);
  handler = std::move(handler_p);
}

void FakeHttpUtil::SetOperationHandler(
    std::function<FakeResponse(const string& operation, const RecordedRequest&)> by_operation) {
  SetHandler([by_operation](const RecordedRequest& request) {
    const auto operation = request.Operation();
    auto answer = by_operation(operation, request);
    const bool unscripted = answer.status == 200 && answer.body.empty() && answer.headers.empty() &&
                            answer.request_error.empty() && answer.chunk_bytes == 0 &&
                            answer.deliver_bytes == NumericLimits<idx_t>::Maximum() &&
                            answer.request_error_after.empty() && answer.replays.empty();
    if (unscripted) {
      return FakeResponse::Error(400, "UnknownOperationException",
                                 "FakeHttpUtil: no response scripted for operation '" + operation + "'");
    }
    return answer;
  });
}

std::vector<RecordedRequest> FakeHttpUtil::Requests() const {
  std::lock_guard<std::mutex> guard(lock);
  return requests;
}

std::vector<RecordedRequest> FakeHttpUtil::RequestsFor(const string& operation) const {
  vector<RecordedRequest> result;
  for (auto& request : Requests()) {
    if (request.Operation() == operation) {
      result.push_back(request);
    }
  }
  return result;
}

void FakeHttpUtil::ClearRequests() {
  std::lock_guard<std::mutex> guard(lock);
  requests.clear();
}

std::vector<string> FakeHttpUtil::Connections(RequestType type, size_t from) const {
  std::vector<string> ids;
  const auto sent = Requests();
  for (size_t i = from; i < sent.size(); i++) {
    if (sent[i].type == type) {
      ids.push_back(std::to_string(sent[i].connection));
    }
  }
  return ids;
}

void FakeHttpClient::Initialize(HTTPParams& params) {
  if (knobs->initialize_throws) {
    Fail("FakeHttpClient: could not prepare the kept connection");
  }
  knobs->initializations++;
  knobs->initialized_timeout = params.timeout;
}

void FakeHttpClient::Cleanup() {
  if (knobs->cleanup_throws) {
    Fail("FakeHttpClient: could not clear the kept connection");
  }
  knobs->cleanups++;
}

void FakeHttpClient::Fail(const string& message) const {
  if (knobs->failures_are_fatal) {
    throw InterruptException();
  }
  throw IOException(message);
}

unique_ptr<HTTPParams> FakeHttpUtil::InitializeParameters(optional_ptr<FileOpener> opener,
                                                          optional_ptr<FileOpenerInfo> info) {
  auto params = HTTPUtil::InitializeParameters(opener, info);
  bool keep_alive;
  if (FileOpener::TryGetCurrentSetting(opener, "http_keep_alive", keep_alive, info)) {
    params->keep_alive = keep_alive;
  }
  return params;
}

unique_ptr<HTTPResponse> FakeHttpClient::Unused() {
  throw InternalException("FakeHttpClient: requests are answered by FakeHttpUtil::SendRequest");
}

unique_ptr<HTTPClient> FakeHttpUtil::InitializeClient(HTTPParams&, const string&) {
  return make_uniq<FakeHttpClient>(knobs);
}

idx_t FakeHttpUtil::ConnectionFor(unique_ptr<HTTPClient>& client, bool keep_alive) {
  if (!client) {
    client = make_uniq<FakeHttpClient>(knobs);
  }
  auto* fake = dynamic_cast<FakeHttpClient*>(client.get());
  if (!fake) {
    return 0;
  }
  std::lock_guard<std::mutex> guard(lock);
  if (fake->connection == 0) {
    fake->connection = ++connections_opened;
  }
  const auto connection = fake->connection;
  if (!keep_alive) {
    fake->connection = 0;
  }
  return connection;
}

unique_ptr<HTTPResponse> FakeHttpUtil::SendRequest(BaseRequest& request, unique_ptr<HTTPClient>& client) {
  RecordedRequest recorded;
  recorded.connection = ConnectionFor(client, request.params.keep_alive);
  recorded.type = request.type;
  recorded.url = request.url;
  recorded.path = request.path;
  recorded.has_logger = request.params.logger != nullptr;
  recorded.transport_retries = request.params.retries;
  for (auto& header : request.headers) {
    recorded.headers.emplace_back(header.first, header.second);
  }
  if (request.type == RequestType::POST_REQUEST) {
    auto& post = request.Cast<PostRequestInfo>();
    recorded.body = string(const_char_ptr_cast(post.buffer_in), post.buffer_in_len);
  }

  FakeResponse answer;
  for (idx_t hops = 0;; hops++) {
    Handler current;
    {
      std::lock_guard<std::mutex> guard(lock);
      requests.push_back(recorded);
      current = handler;
    }
    if (current) {
      answer = current(recorded);
    } else {
      answer = FakeResponse::Error(500, "InternalFailure", "FakeHttpUtil: no handler installed");
    }

    if (!request.params.follow_location || answer.status < 300 || answer.status >= 400 ||
        !answer.request_error.empty() || hops >= MAX_REDIRECTS) {
      break;
    }
    string location;
    for (auto& header : answer.headers) {
      if (StringUtil::CIEquals(header.first, "Location")) {
        location = header.second;
      }
    }
    if (location.empty()) {
      break;
    }
    recorded.url = location;
  }

  if (!answer.request_error.empty()) {
    if (!request.try_request) {
      throw IOException("FakeHttpUtil: %s", answer.request_error);
    }
    return MakeTransportErrorResponse(request.url, answer.request_error);
  }

  auto response = MakeFakeResponse(request.url, answer.status, answer.headers, answer.reason);

  switch (request.type) {
    case RequestType::POST_REQUEST:
      request.Cast<PostRequestInfo>().buffer_out = answer.body;
      response->body = answer.body;
      break;
    case RequestType::GET_REQUEST: {
      auto& get = request.Cast<GetRequestInfo>();
      for (auto& replay : answer.replays) {
        if (auto refused = PlayReplay(get, request.url, replay.status, replay.headers, replay.body,
                                      replay.deliver_bytes, replay.chunk_bytes, replay.status < 400)) {
          return refused;
        }
      }
      if (get.response_handler && !get.response_handler(*response)) {
        response->body = answer.body;
        return response;
      }
      if (get.content_handler && answer.status < 400) {
        StreamBodyTo(get, answer.body, answer.deliver_bytes, answer.chunk_bytes, answer.after_piece);
        if (!answer.request_error_after.empty()) {
          response->request_error = answer.request_error_after;
          response->success = false;
        }
      } else {
        response->body = answer.body;
      }
      break;
    }
    default:
      response->body = answer.body;
      break;
  }
  if (!response->success && !request.try_request && ShouldRetry(request, *response)) {
    throw HTTPException(*response, "FakeHttpUtil: HTTP %d for %s", answer.status, request.url);
  }
  return response;
}

namespace {

vector<string> DefaultScope(const CreateSecretInput& input) {
  if (!input.scope.empty()) {
    return input.scope;
  }

  if (input.type == Identifier("s3")) {
    return {"s3://", "s3n://", "s3a://"};
  }
  return {""};
}

void StoreRefreshInfo(KeyValueSecret& secret, const CreateSecretInput& input) {
  child_list_t<Value> fields;
  for (auto& option : input.options) {
    fields.emplace_back(StringUtil::Lower(option.first), option.second);
  }
  if (fields.empty()) {
    fields.emplace_back("refresh", Value("auto"));
  }
  secret.secret_map[Identifier("refresh_info")] = Value::STRUCT(std::move(fields));
  secret.redact_keys.insert("refresh_info");
}

unique_ptr<BaseSecret> CreateKeyValueSecret(ClientContext&, CreateSecretInput& input) {
  auto secret = make_uniq<KeyValueSecret>(DefaultScope(input), input.type, input.provider, input.name);
  for (auto& option : input.options) {
    secret->secret_map[Identifier(option.first)] = option.second;
  }
  secret->redact_keys = {"secret", "session_token"};
  auto refresh = input.options.find("refresh");
  if (refresh != input.options.end() && StringUtil::Lower(refresh->second.ToString()) == "auto") {
    StoreRefreshInfo(*secret, input);
  }
  return std::move(secret);
}

unique_ptr<BaseSecret> CreateRotatingSecret(ClientContext&, CreateSecretInput& input) {
  static std::atomic<int> rotation{0};
  if (rotating_secret_failures > 0) {
    rotating_secret_failures--;
    throw InvalidInputException("fedtest: the rotating provider refused to hand out credentials");
  }
  if (rotating_secret_faults > 0) {
    rotating_secret_faults--;
    throw InternalException("fedtest: engine fault inside the secret provider");
  }
  const auto n = std::to_string(++rotation);
  auto secret = make_uniq<KeyValueSecret>(DefaultScope(input), input.type, input.provider, input.name);
  if (rotating_secret_keyless > 0) {
    rotating_secret_keyless--;
  } else {
    secret->secret_map[Identifier("key_id")] = Value("ROTATED" + n);
    secret->secret_map[Identifier("secret")] = Value("rotatedsecret" + n);
    secret->secret_map[Identifier("session_token")] = Value("rotatedtoken" + n);
  }
  for (auto& option : input.options) {
    secret->secret_map[Identifier(option.first)] = option.second;
  }
  secret->redact_keys = {"secret", "session_token"};
  StoreRefreshInfo(*secret, input);
  return std::move(secret);
}

void RegisterSecretType(DatabaseInstance& db, ExtensionLoader& loader, const char* type_name) {
  for (auto& existing : SecretManager::Get(db).AllSecretTypes()) {
    if (existing.name == Identifier(type_name)) {
      return;
    }
  }
  SecretType type;
  type.name = type_name;
  type.deserializer = KeyValueSecret::Deserialize<KeyValueSecret>;
  type.default_provider = "config";
  type.extension = "fedtest";
  loader.RegisterSecretType(type);

  CreateSecretFunction function;
  function.secret_type = type_name;
  function.provider = "config";
  function.function = CreateKeyValueSecret;
  for (auto key : {"key_id", "secret", "region", "session_token", "endpoint", "url_style", "refresh"}) {
    function.named_parameters[key] = LogicalType::VARCHAR;
  }
  function.named_parameters["use_ssl"] = LogicalType::BOOLEAN;
  loader.RegisterFunction(function);

  CreateSecretFunction rotating;
  rotating.secret_type = type_name;
  rotating.provider = "fedtest_rotating";
  rotating.function = CreateRotatingSecret;
  rotating.named_parameters["region"] = LogicalType::VARCHAR;
  loader.RegisterFunction(rotating);
}

}

std::atomic<int> rotating_secret_failures{0};
std::atomic<int> rotating_secret_keyless{0};
std::atomic<int> rotating_secret_faults{0};

namespace {

DBConfig* PrepareConfig(DBConfig& config, const FixtureOptions& options) {
  config.SetOptionByName("threads", Value::BIGINT(4));
  config.SetOptionByName("async_threads", Value::BIGINT(4));
  config.SetOptionByName("autoinstall_known_extensions", Value::BOOLEAN(false));
  config.SetOptionByName("autoload_known_extensions", Value::BOOLEAN(false));
  config.options.custom_user_agent = options.custom_user_agent;
  config.SetOptionByName("enable_external_access", Value::BOOLEAN(options.external_access));
  return &config;
}

}

FedTestDB::FedTestDB(FixtureOptions options)
    : ambient_env(options.isolate_ambient_credentials ? std::make_unique<NoAmbientAwsCredentials>() : nullptr),
      db(nullptr, PrepareConfig(config, options)),
      con(db) {
  auto& instance = *db.instance;
  clock = make_shared_ptr<TestClock>();
  instance.GetObjectCache().Put(FederationClock::ObjectType(), clock);
  SecretManager::Get(instance).SetEnablePersistentSecrets(!options.persistent_secret_dir.empty());
  if (!options.persistent_secret_dir.empty()) {
    SecretManager::Get(instance).SetPersistentSecretPath(options.persistent_secret_dir);
  }
  con.Query("SET TimeZone = 'UTC'");
  if (options.fake_http) {
    http = make_shared_ptr<FakeHttpUtil>();
    DBConfig::GetConfig(instance).SetHTTPUtil(http);
    DBConfig::GetConfig(instance).AddExtensionOption("http_keep_alive", "Keep alive connections, as httpfs does",
                                                     LogicalType::BOOLEAN, Value::BOOLEAN(true));
  }
  {
    ExtensionLoader loader(instance, "fedtest");
    if (options.secret_types) {
      RegisterSecretType(instance, loader, "aws");
      RegisterSecretType(instance, loader, "s3");
      RegisterSecretType(instance, loader, "http");
    }
  }
  if (options.register_extension) {
    ExtensionLoader loader(instance, "athena");
    FedSharedRegister(loader, "athena", ATHENA_TYPE_DETAILS_KEY);
    FedRegisterAthena(loader);
    if (!options.large_catalog_settings && !std::getenv("FEDTEST_SHIPPED_SETTINGS")) {
      con.Query("SET GLOBAL athena_lazy_schema_listing = false");
      con.Query("SET GLOBAL athena_single_table_lookup = false");
    }
  }
  if (options.secret_types && options.default_credentials) {
    Query(
        "CREATE SECRET fedtest_identity (TYPE aws, KEY_ID 'AKIDEXAMPLE', SECRET "
        "'wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY', REGION '" +
        options.region + "')");
  }
}

FedTestDB::QueryResultPtr FedTestDB::Query(const string& sql) {
  auto result = con.Query(sql);
  if (result->HasError()) {
    throw std::runtime_error("query failed: " + sql + "\n  " + result->GetError());
  }
  return result;
}

string FedTestDB::Described(const string& table) {
  return StringUtil::Join(Rows("SELECT column_name || '|' || column_type FROM (DESCRIBE " + table + ")"), ";");
}

string FedTestDB::QueryError(const string& sql) {
  auto result = con.Query(sql);
  if (!result->HasError()) {
    string first_row;
    for (idx_t col = 0; result->RowCount() > 0 && col < result->ColumnCount(); col++) {
      auto value = ValueAt(*result, col, 0);
      first_row += (col > 0 ? "|" : "") + (value.IsNull() ? string("NULL") : value.ToString());
    }
    throw std::runtime_error("query unexpectedly succeeded: " + sql +
                             (first_row.empty() ? string() : "\n  first row: " + first_row));
  }
  return result->GetError();
}

string FedTestDB::Scalar(const string& sql) {
  auto result = Query(sql);
  if (result->RowCount() == 0 || result->ColumnCount() == 0) {
    throw std::runtime_error("query returned no value: " + sql);
  }
  auto value = ValueAt(*result, 0, 0);
  return value.IsNull() ? "NULL" : value.ToString();
}

std::vector<string> FedTestDB::Rows(const string& sql) {
  auto result = Query(sql);
  auto values = result->Collection().GetRows();
  vector<string> rows;
  for (idx_t row = 0; row < result->RowCount(); row++) {
    string line;
    for (idx_t col = 0; col < result->ColumnCount(); col++) {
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

void StreamBodyTo(GetRequestInfo& get, const string& body, idx_t deliver_bytes, idx_t chunk_bytes,
                  const std::function<void()>& after_piece) {
  const idx_t limit = MinValue<idx_t>(deliver_bytes, body.size());
  const idx_t piece = chunk_bytes ? chunk_bytes : MaxValue<idx_t>(limit, 1);
  for (idx_t offset = 0; offset < limit; offset += piece) {
    const idx_t len = MinValue<idx_t>(piece, limit - offset);
    if (!get.content_handler(const_data_ptr_cast(body.data() + offset), len)) {
      return;
    }
    if (after_piece) {
      after_piece();
    }
  }
}

unique_ptr<HTTPResponse> MakeFakeResponse(const string& url, int status,
                                          const std::vector<std::pair<string, string>>& headers, const string& reason) {
  auto response = make_uniq<HTTPResponse>(HTTPUtil::ToStatusCode(status));
  response->url = url;
  response->success = status >= 200 && status < 300;
  response->reason = reason.empty() ? HTTPUtil::GetStatusMessage(response->status) : reason;
  for (auto& header : headers) {
    response->headers.Insert(header.first, header.second);
  }
  return response;
}

unique_ptr<HTTPResponse> MakeTransportErrorResponse(const string& url, const string& error) {
  auto response = make_uniq<HTTPResponse>(HTTPStatusCode::INVALID);
  response->url = url;
  response->request_error = error;
  response->success = false;
  return response;
}

idx_t RangeOffset(const string& range_header) {
  if (!StringUtil::StartsWith(range_header, "bytes=")) {
    return 0;
  }
  return std::stoull(range_header.substr(6));
}

unique_ptr<HTTPResponse> PlayReplay(GetRequestInfo& get, const string& url, int status,
                                    const std::vector<std::pair<string, string>>& headers, const string& body,
                                    idx_t deliver_bytes, idx_t chunk_bytes, bool stream_body) {
  auto replayed = MakeFakeResponse(url, status, headers);
  if (get.response_handler && !get.response_handler(*replayed)) {
    return replayed;
  }
  if (get.content_handler && stream_body) {
    StreamBodyTo(get, body, deliver_bytes, chunk_bytes);
  }
  return nullptr;
}

HeldGet::HeldGet(FakeResponse response, idx_t hold_at, FederationSignedGetRequest request, const string& setup_sql) {
  if (!setup_sql.empty()) {
    t.Query(setup_sql);
  }
  response.chunk_bytes = hold_at;
  response.after_piece = [this] { gate.Wait(); };
  t.http->SetHandler([response](const RecordedRequest&) { return response; });
  if (!request.params) {
    request.params = UnpinnedParams(t.Context(), request.url);
  }
  stream = make_uniq<FederationHttpStream>(t.Context(), std::move(request), 4ULL * 1024 * 1024);
  stream->Start();
}

void FedTestDB::InTransaction(const std::function<void(ClientContext&)>& body) {
  auto& context = Context();
  context.RunFunctionInTransaction([&] { body(context); });
}

namespace {

void Ok(ArrowErrorCode code, const char* what, ArrowError* error = nullptr) {
  if (code != NANOARROW_OK) {
    throw std::runtime_error(string("ArrowIpcFromQuery: ") + what + " failed" +
                             (error ? string(": ") + error->message : string()));
  }
}

void ExportSchema(QueryResult& result, ClientProperties& properties, ArrowSchema& schema) {
  ArrowSchema exported;
  duckdb::vector<string> names;
  for (auto& name : result.GetNames()) {
    names.push_back(name.GetIdentifierName());
  }
  ArrowConverter::ToArrowSchema(&exported, result.GetTypes(), names, properties);
  Ok(ArrowSchemaDeepCopy(&exported, &schema), "schema copy");
  exported.release(&exported);
}

void AttachFieldMetadata(ArrowSchema& schema, const duckdb::vector<LogicalType>& types,
                         const FieldMetadata& field_metadata) {
  for (int64_t i = 0; i < schema.n_children; i++) {
    auto* child = schema.children[i];
    if (field_metadata.empty()) {
      Ok(AppendArrowFieldMetadata(*child, {{ATHENA_TYPE_DETAILS_KEY, WriterSpelling(types[NumericCast<idx_t>(i)])}}),
         "metadata");
      continue;
    }
    auto entry = field_metadata.find(child->name ? child->name : "");
    if (entry != field_metadata.end()) {
      Ok(AppendArrowFieldMetadata(*child, entry->second), "metadata");
    }
  }
}

}

string WriterSpelling(const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::SQLNULL:
      return "NULL";
    case LogicalTypeId::ENUM:
      return "ENUM";
    case LogicalTypeId::LIST:
      return WriterSpelling(ListType::GetChildType(type)) + "[]";
    case LogicalTypeId::ARRAY:
      return WriterSpelling(ArrayType::GetChildType(type)) + "[" + std::to_string(ArrayType::GetSize(type)) + "]";
    case LogicalTypeId::MAP:
      return "MAP(" + WriterSpelling(MapType::KeyType(type)) + ", " + WriterSpelling(MapType::ValueType(type)) + ")";
    case LogicalTypeId::STRUCT: {
      string out = "STRUCT(";
      for (auto& child : StructType::GetChildTypes(type)) {
        out += (out.back() == '(' ? "" : ", ") + child.first.GetIdentifierName() + " " + WriterSpelling(child.second);
      }
      return out + ")";
    }
    case LogicalTypeId::UNION: {
      string out = "UNION(";
      for (idx_t i = 0; i < UnionType::GetMemberCount(type); i++) {
        out += (i ? ", " : "") + UnionType::GetMemberName(type, i).GetIdentifierName() + " " +
               WriterSpelling(UnionType::GetMemberType(type, i));
      }
      return out + ")";
    }
    default:
      return type.HasAlias() ? LogicalType(type.id()).ToString() : type.ToString();
  }
}

string ArrowIpcFromQuery(Connection& con, const string& sql) { return ArrowIpcFromQuery(con, sql, FieldMetadata()); }

string ArrowIpcFromQuery(Connection& con, const string& sql, const FieldMetadata& field_metadata) {
  auto result = con.Query(sql);
  if (result->HasError()) {
    throw std::runtime_error("ArrowIpcFromQuery: " + sql + "\n  " + result->GetError());
  }
  auto properties = con.context->GetClientProperties();
  ArrowSchema schema;
  ExportSchema(*result, properties, schema);
  AttachFieldMetadata(schema, result->GetTypes(), field_metadata);

  ArrowBuffer buffer;
  ArrowBufferInit(&buffer);
  ArrowIpcOutputStream output;
  ArrowIpcWriter writer;
  ArrowError error;
  Ok(ArrowIpcOutputStreamInitBuffer(&output, &buffer), "output stream");
  Ok(ArrowIpcWriterInit(&writer, &output), "writer");
  Ok(ArrowIpcWriterWriteSchema(&writer, &schema, &error), "write schema", &error);

  ArrowArrayView view;
  Ok(ArrowArrayViewInitFromSchema(&view, &schema, &error), "array view", &error);
  unordered_map<idx_t, const shared_ptr<ArrowTypeExtensionData>> no_extensions;
  while (auto chunk = result->Fetch()) {
    if (chunk->size() == 0) {
      break;
    }
    ArrowArray array;
    ArrowConverter::ToArrowArray(*chunk, &array, properties, no_extensions);
    Ok(ArrowArrayViewSetArray(&view, &array, &error), "set array", &error);
    Ok(ArrowIpcWriterWriteArrayView(&writer, &view, &error), "write batch", &error);
    array.release(&array);
  }
  Ok(ArrowIpcWriterWriteArrayView(&writer, nullptr, &error), "write EOS", &error);

  string bytes(reinterpret_cast<const char*>(buffer.data), static_cast<size_t>(buffer.size_bytes));
  ArrowArrayViewReset(&view);
  ArrowIpcWriterReset(&writer);
  ArrowBufferReset(&buffer);
  schema.release(&schema);
  return bytes;
}

string JsonQuote(const string& value) {
  string out = "\"";
  for (char c : value) {
    switch (c) {
      case '"':
        out += "\\\"";
        break;
      case '\\':
        out += "\\\\";
        break;
      case '\n':
        out += "\\n";
        break;
      case '\r':
        out += "\\r";
        break;
      case '\t':
        out += "\\t";
        break;
      default:
        if (static_cast<unsigned char>(c) < 0x20) {
          char hex[8];
          snprintf(hex, sizeof(hex), "\\u%04x", c);
          out += hex;
        } else {
          out += c;
        }
    }
  }
  return out + "\"";
}

}
