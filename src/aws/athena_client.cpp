// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "aws/athena_client.hpp"

#include <chrono>
#include <mutex>
#include <random>

#include "aws/credentials.hpp"
#include "aws/endpoint_validation.hpp"
#include "aws/glue_client.hpp"
#include "aws/json_document.hpp"
#include "aws/s3_object.hpp"
#include "aws/sigv4.hpp"
#include "diagnostics/failure.hpp"
#include "diagnostics/log.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/extension_manager.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "duckdb/storage/object_cache.hpp"
#include "engine/catalog.hpp"
#include "settings/attach_options.hpp"
#include "settings/settings.hpp"
#include "source/profile.hpp"
#include "source/result_source.hpp"
#include "source/type_registry.hpp"
#include "transport/chunk_queue.hpp"
#include "transport/http_stream.hpp"
#include "transport/http_transport.hpp"
#include "transport/service_error.hpp"
#include "yyjson.hpp"

namespace duckdb {

namespace {

constexpr const char* AWS_JSON_CONTENT_TYPE = "application/x-amz-json-1.1";
constexpr const char* ARROW_STREAM_CONTENT_TYPE = "application/vnd.apache.arrow.stream";

constexpr const char* ATHENA_USER_AGENT_FORMAT = "%s AthenaDuckDBExtension/%s";
constexpr const char* ATHENA_EXTENSION_NAME = "athena";
constexpr const char* ATHENA_UNSTAMPED_VERSION = "unstamped";
constexpr const char* ATHENA_RESULT_STREAM_OPERATION = "GetQueryResultStream";

}

string FederationAthenaResultStorageChangedAdvice(const string& workgroup, bool now_managed) {
  const string change =
      now_managed ? string(ATHENA_LOCATION_LOST_SINCE_ATTACH) + ", so Athena keeps its results in managed storage"
                  : string(ATHENA_NO_LOCATION_AT_ATTACH) +
                        " and writes its results to one now, so the statement ran but its result cannot be "
                        "read here";
  return StringUtil::Format(
      " Athena workgroup '%s' %s, and a catalog reads where its workgroup stored results at ATTACH. %s to read "
      "results from %s.",
      workgroup, change, ATHENA_REATTACH_REMEDY, now_managed ? "managed storage" : "that location");
}

FederationHttpResult FederationSignedJsonRpc(ClientContext& context, const string& endpoint, const string& service,
                                             const string& region, const string& target, const string& body,
                                             const FederationAwsCredentials& credentials, bool* may_have_run,
                                             FederationTransportRetries retries,
                                             const FederationCaCertFileSnapshot* ca_cert_file) {
  FederationAwsService aws_service;
  if (service == ATHENA_SERVICE) {
    aws_service = FederationAwsService::ATHENA;
  } else if (service == GLUE_SERVICE) {
    aws_service = FederationAwsService::GLUE;
  } else {
    throw FederationError<InvalidInputException>(FederationOperation::REQUEST,
                                                 "signed JSON RPC supports only Athena and Glue");
  }
  const bool cleanup = aws_service == FederationAwsService::ATHENA && target == "AmazonAthena.StopQueryExecution";
  auto session =
      cleanup ? FederationRequireSignedTransport(context, endpoint, endpoint + "/", aws_service, region, ca_cert_file)
              : FederationRequireSignedSession(context, endpoint, endpoint + "/", aws_service, region, ca_cert_file);
  auto& db = *context.db;
  FederationSignRequestInput request;
  request.method = "POST";
  request.url = endpoint + "/";
  request.service = service;
  request.region = region;
  request.payload = body;
  request.headers.emplace_back("Content-Type", AWS_JSON_CONTENT_TYPE);
  request.headers.emplace_back("X-Amz-Target", target);
  const auto headers = FederationSignedHeaders(db, FederationSignV4(db, credentials, request).headers);
  if (!cleanup) {
    FederationThrowIfInterrupted(&context);
  }
  const bool previously_uncertain = may_have_run && *may_have_run;
  if (may_have_run) {
    *may_have_run = true;
  }
  auto answer =
      FederationHttpPost(&context, request.url, body, AWS_JSON_CONTENT_TYPE, headers, retries, std::move(session));
  if (may_have_run && answer.status >= 400 && answer.status < 500) {
    *may_have_run = previously_uncertain;
  }
  return answer;
}

string FederationJsonRpcBody(ClientContext& context, const string& service, const string& operation,
                             const string& region, const string& endpoint, const FederationSignedAnswer& sent) {
  if (sent.answer.status != 200) {
    const auto error = FederationServiceErrorFrom(service, operation, endpoint, sent.answer, sent.credentials.source,
                                                  region, FederationLoggerFor(&context));
    throw FederationError<IOException>(FederationOperation::REQUEST, FederationServiceErrorInfo(error), error.Text());
  }
  return sent.answer.body;
}

namespace {

FederationAwsCredentials AthenaCredentials(ClientContext& context, const FederationAthenaConfig& config) {
  return config.credentials->Get(context);
}

FederationSignedAnswer AthenaSend(ClientContext& context, const FederationAthenaConfig& config, const string& operation,
                                  const string& body, bool* may_have_run, bool cleanup,
                                  const FederationCaCertFileSnapshot& ca_cert_file) {
  auto capability = FederationHttpCapabilities(*context.db);
  if (!capability.tls || !capability.post) {
    throw FederationError<InvalidConfigurationException>(
        FederationOperation::REQUEST,
        "could not reach Athena at %s: the installed HTTP client '%s' supplies neither TLS nor POST. "
        "Run LOAD httpfs first.",
        config.athena_endpoint, capability.util_name);
  }
  return FederationSendSigned(
      context, *config.credentials,
      [&](const FederationAwsCredentials& credentials) {
        return FederationSignedJsonRpc(context, config.athena_endpoint, ATHENA_SERVICE, config.region,
                                       "AmazonAthena." + operation, body, credentials, may_have_run,
                                       FederationTransportRetries::NONE, &ca_cert_file);
      },
      cleanup);
}

bool ThrottledError(const FederationServiceError& error) {
  return FederationThrottledCode(error.error_type == "MetadataException" ? error.message : error.error_type);
}

string MetadataSignerFingerprint(ClientContext& context, const FederationAwsCredentials& credentials) {
  string material;
  for (const auto& field :
       {credentials.access_key_id, credentials.secret_access_key, credentials.session_token, credentials.region}) {
    material += to_string(field.size()) + ":" + field;
  }
  return FederationSha256Hex(*context.db, material);
}

class MetadataFailure final : public IOException {
 public:
  MetadataFailure(const ErrorData& error, string signer)
      : IOException(error.ExtraInfo(), "%s", error.RawMessage()), signer(std::move(signer)) {}

  const string signer;
};

static FederationRetryVerdict AthenaRetryVerdict(ClientContext& context, const FederationAthenaConfig& config,
                                                 const string& operation, const string& signer,
                                                 const FederationHttpResult& answer,
                                                 FederationAthenaHttpError* http_error, bool& lost_answer_resent) {
  FederationRetryVerdict verdict;
  if (http_error) {
    *http_error = answer.HasAnswer() && answer.status != 200 ? FederationAthenaHttpError{answer.status, answer.body}
                                                             : FederationAthenaHttpError{};
  }
  if (answer.status == 200) {
    return verdict;
  }
  const auto error = FederationServiceErrorFrom(ATHENA_SERVICE, operation, config.athena_endpoint, answer, signer,
                                                config.region, FederationLoggerFor(&context));
  verdict.failure = error.Failure();
  verdict.info = FederationServiceErrorInfo(error);
  if (!answer.HasAnswer() || answer.status == 408) {
    verdict.retryable = !lost_answer_resent;
    lost_answer_resent = true;
    return verdict;
  }
  const bool throttled = answer.status == 429 || (answer.status == ATHENA_BAD_REQUEST_STATUS && ThrottledError(error));
  verdict.throttled = throttled;
  verdict.retryable = throttled || (answer.status / 100 == 5 && FederationRetryableStatus(answer.status));
  return verdict;
}

FederationHttpResult AthenaRetriedAnswer(ClientContext& context, const FederationAthenaConfig& config,
                                         const string& operation, const string& body,
                                         FederationAthenaHttpError* http_error, bool* may_have_run,
                                         string* failure_signer) {
  const auto what = FederationServiceError{ATHENA_SERVICE, operation, config.athena_endpoint}.Lead();
  const bool cleanup = operation == "StopQueryExecution";
  string signer;
  bool lost_answer_resent = false;
  const FederationCaCertFileSnapshot ca_cert_file(context);
  const auto send = [&] {
    if (failure_signer) {
      failure_signer->clear();
    }
    auto sent = AthenaSend(context, config, operation, body, may_have_run, cleanup, ca_cert_file);
    signer = sent.credentials.source;
    if (failure_signer && sent.answer.HasAnswer() && sent.answer.status != 200) {
      *failure_signer = MetadataSignerFingerprint(context, sent.credentials);
    }
    return std::move(sent.answer);
  };
  const auto judge = [&](const FederationHttpResult& answer) {
    return AthenaRetryVerdict(context, config, operation, signer, answer, http_error, lost_answer_resent);
  };
  auto policy = FederationTransientRetryPolicy(FEDERATION_ATHENA_ATTEMPTS);
  policy.jitter = FederationRetryJitter::EQUAL;
  policy.cleanup = cleanup;
  policy.honor_retry_after = !cleanup;
  return FederationRetryRequest(context, policy, what, operation, send, judge);
}

string AthenaRpc(ClientContext& context, const FederationAthenaConfig& config, const string& operation,
                 const string& body, FederationAthenaHttpError* http_error = nullptr, bool* may_have_run = nullptr) {
  return AthenaRetriedAnswer(context, config, operation, body, http_error, may_have_run, nullptr).body;
}

string AthenaMetadataRpc(ClientContext& context, const FederationAthenaConfig& config, const string& operation,
                         const string& body) {
  string failure_signer;
  try {
    return AthenaRetriedAnswer(context, config, operation, body, nullptr, nullptr, &failure_signer).body;
  } catch (const IOException& ex) {
    if (failure_signer.empty()) {
      throw;
    }
    throw MetadataFailure(ErrorData(ex), std::move(failure_signer));
  }
}

bool ReadInteger(duckdb_yyjson::yyjson_val* obj, const char* field, int64_t& value) {
  auto* val = obj ? duckdb_yyjson::yyjson_obj_get(obj, field) : nullptr;
  if (!val || !duckdb_yyjson::yyjson_is_int(val)) {
    return false;
  }
  value = duckdb_yyjson::yyjson_get_sint(val);
  return true;
}

string IntegerText(duckdb_yyjson::yyjson_val* obj, const char* field) {
  int64_t value = 0;
  return ReadInteger(obj, field, value) ? std::to_string(value) : string("unknown");
}

string DescribeFailure(duckdb_yyjson::yyjson_val* status) {
  auto reason = ReadString(status, "StateChangeReason");
  auto* error = status ? duckdb_yyjson::yyjson_obj_get(status, "AthenaError") : nullptr;
  if (!error || !duckdb_yyjson::yyjson_is_obj(error)) {
    return reason.empty() ? "no reason given" : FederationWithoutTrailingPeriod(reason);
  }
  const auto message = ReadString(error, "ErrorMessage");
  if (reason.empty()) {
    reason = message.empty() ? "no reason given" : message;
  }
  const auto tail = message.empty() || reason.find(message) != string::npos ? string() : ", ErrorMessage: " + message;
  reason = FederationWithoutTrailingPeriod(reason);
  return StringUtil::Format("%s, AthenaError ErrorType %s, ErrorCategory %s%s", reason, IntegerText(error, "ErrorType"),
                            IntegerText(error, "ErrorCategory"), tail);
}

struct FederationUserAgentEntry : ObjectCacheEntry {
  std::once_flag composed;
  string agent;
  static string ObjectType() { return "athena_user_agent"; }
  string GetObjectType() override { return ObjectType(); }
  optional_idx GetEstimatedCacheMemory() const override { return optional_idx(); }
};

string ComposeUserAgent(DatabaseInstance& db) {
  string extension_version = ATHENA_UNSTAMPED_VERSION;
  auto info = ExtensionManager::Get(db).GetExtensionInfo(ATHENA_EXTENSION_NAME);
  if (info) {
    lock_guard<mutex> guard(info->lock);
    if (info->install_info && !info->install_info->version.empty()) {
      extension_version = info->install_info->version;
    }
  }
  return StringUtil::Format(ATHENA_USER_AGENT_FORMAT, DBConfig::GetConfig(db).UserAgent(), extension_version);
}

string NewClientRequestToken() {
  std::random_device device;
  std::uniform_int_distribution<uint32_t> bits;
  string token;
  for (idx_t i = 0; i < 4; i++) {
    token += StringUtil::Format("%08x", bits(device));
  }
  return token;
}

}

vector<pair<string, string>> FederationSignedHeaders(DatabaseInstance& db,
                                                     const vector<pair<string, string>>& signed_headers) {
  vector<pair<string, string>> headers;
  for (auto& header : signed_headers) {
    if (!StringUtil::CIEquals(header.first, "Content-Type")) {
      headers.push_back(header);
    }
  }
  headers.emplace_back("User-Agent", FederationAthenaUserAgent(db));
  return headers;
}

string FederationAthenaUserAgent(DatabaseInstance& db) {
  return FederationAthenaUserAgent(db, [&] { return ComposeUserAgent(db); });
}

string FederationAthenaUserAgent(DatabaseInstance& db, const std::function<string()>& compose) {
  static const string KEY = FederationUserAgentEntry::ObjectType() + "-" + ATHENA_EXTENSION_NAME;
  auto entry = db.GetObjectCache().GetOrCreate<FederationUserAgentEntry>(KEY);
  if (!entry) {
    return compose();
  }
  std::call_once(entry->composed, [&] { entry->agent = compose(); });
  return entry->agent;
}

void FederationAthenaStop(ClientContext& context, const FederationAthenaConfig& config, const string& query_id) {
  if (query_id.empty()) {
    return;
  }
  try {
    AthenaRpc(context, config, "StopQueryExecution", "{\"QueryExecutionId\":\"" + query_id + "\"}");
  } catch (std::exception& ex) {
    FederationSkipCaught(&context, ex, "stopping an Athena query");
  } catch (...) {
  }
}

string FederationAthenaPreparedStatement(ClientContext& context, const FederationAthenaConfig& config,
                                         const string& name) {
  const auto answer = AthenaRpc(context, config, "GetPreparedStatement",
                                "{\"StatementName\":\"" + FederationCatalog::JsonEscape(name) + "\",\"WorkGroup\":\"" +
                                    FederationCatalog::JsonEscape(config.workgroup) + "\"}");
  JsonDocument doc(answer, "athena:GetPreparedStatement");
  return ReadString(duckdb_yyjson::yyjson_obj_get(doc.root, "PreparedStatement"), "QueryStatement");
}

string FederationAthenaSelectedEngine(const FederationAthenaConfig& config) {
  const auto selected = config.selected_engine->load();
  return selected == AthenaEngineVersion::UNKNOWN ? string() : AthenaEngineVersionName(selected);
}

string FederationAthenaEngineVersionFor(optional_ptr<ClientContext> context, const FederationAthenaConfig& config) {
  if (!config.engine_version.empty()) {
    return config.engine_version;
  }
  return FederationStringSetting(context, FederationSettingName::ENGINE_VERSION,
                                 FederationAthenaSelectedEngine(config));
}

string FederationAthenaSelectedEngineAdvice() {
  return StringUtil::Format(
      "Use a workgroup that supports '%s' and query-level engine selection, since this catalog selected '%s' because "
      "its workgroup runs engine version 3.",
      ATHENA_ENGINE_DUCKDB, ATHENA_ENGINE_DUCKDB);
}

string FederationAthenaResetSettingAdvice() {
  return StringUtil::Format("RESET %s, with RESET GLOBAL after a SET GLOBAL.", FederationSettingName::ENGINE_VERSION);
}

idx_t FederationAthenaPollMs(optional_ptr<ClientContext> context) {
  return FederationBoundedUIntSetting(context, FederationSettingName::POLL_MS, FEDERATION_ATHENA_DEFAULT_POLL_MS,
                                      FEDERATION_ATHENA_MAX_POLL_MS);
}

idx_t FederationAthenaTimeoutSeconds(optional_ptr<ClientContext> context) {
  return FederationBoundedUIntSetting(context, FederationSettingName::TIMEOUT_SECONDS,
                                      FEDERATION_ATHENA_DEFAULT_TIMEOUT_SECONDS, FEDERATION_ATHENA_MAX_TIMEOUT_SECONDS);
}

FederationAthenaQueryContext FederationAthenaQueryContextFor(const FederationAthenaConfig& config) {
  return config.query_context ? *config.query_context
                              : FederationAthenaQueryContext{config.catalog, config.default_database};
}

string FederationAthenaQueryContextLabel(const FederationAthenaConfig& config) {
  const auto scope = FederationAthenaQueryContextFor(config);
  return scope.database.empty() ? scope.catalog : scope.catalog + "." + scope.database;
}

namespace {

bool SelectedEngineNamed(const FederationAthenaConfig& config, const string& engine_version) {
  return config.engine_version.empty() && !engine_version.empty() &&
         engine_version == FederationAthenaSelectedEngine(config);
}

bool ArmAthenaDuckDbOverrideSelectedEngineFirst(const FederationAthenaConfig& config, AthenaEngineVersion ran) {
  config.selected_engine->store(AthenaEngineVersion::V4);
  return config.workgroup_engine->exchange(ran) != ran;
}

void RefuseEngineMismatchAndArmOverride(ClientContext& context, const FederationAthenaConfig& config, const string& id,
                                        const string& engine_version, const string& effective,
                                        const string& execution_failure) {
  const auto ran = AthenaEngineVersionFor(effective);
  if (ran == (engine_version.empty() ? AthenaEngineVersion::V4 : AthenaEngineVersionFor(engine_version))) {
    return;
  }
  if (ran == AthenaEngineVersion::UNKNOWN) {
    if (effective.empty() || !execution_failure.empty()) {
      return;
    }
    throw FederationError<FederationAthenaEngineMismatch>(
        FederationOperation::QUERY,
        "execution %s ran on '%s', which this extension does not support, so the result is not read although the "
        "statement has run. %s",
        id, effective,
        engine_version.empty() ? string("The submission named no engine.")
                               : StringUtil::Format("The submission named EngineVersion '%s'.", engine_version));
  }
  if (engine_version.empty() && ArmAthenaDuckDbOverrideSelectedEngineFirst(config, ran)) {
    FEDERATION_LOG(
        context,
        FederationMessage(FederationOperation::QUERY,
                          "workgroup '%s' now reports '%s' on execution %s. This catalog keeps the dialect and "
                          "result route it selected at ATTACH and names '%s' on every statement it submits."),
        config.workgroup, effective, id, ATHENA_ENGINE_DUCKDB);
  }
  if (!execution_failure.empty()) {
    const auto detail =
        StringUtil::Format("%s. The execution reports '%s' instead of '%s', so the engine was not honoured.",
                           FederationWithoutTrailingPeriod(execution_failure), effective,
                           engine_version.empty() ? string(ATHENA_ENGINE_DUCKDB) : engine_version);
    FederationLogWarning(
        context, FederationMessage(FederationOperation::QUERY,
                                   StringUtil::Format("execution %s failed and reported a different engine", id)));
    throw FederationError<FederationAthenaEngineMismatch>(FederationOperation::QUERY, detail);
  }
  if (engine_version.empty()) {
    throw FederationError<FederationAthenaEngineMismatch>(
        FederationOperation::QUERY,
        "execution %s ran on '%s' because workgroup '%s' moved to that engine after this catalog was "
        "attached to '%s', so the result is not read although the statement has run. This catalog now names "
        "EngineVersion '%s' on every statement it submits.",
        id, effective, config.workgroup, ATHENA_ENGINE_DUCKDB, ATHENA_ENGINE_DUCKDB);
  }
  throw FederationError<FederationAthenaEngineMismatch>(
      FederationOperation::QUERY,
      "execution %s ran on '%s' although the submission named EngineVersion '%s', so the result is not "
      "read although the statement has run. %s",
      id, effective, engine_version,
      SelectedEngineNamed(config, engine_version) ? FederationAthenaSelectedEngineAdvice()
      : config.engine_version.empty()
          ? FederationAthenaResetSettingAdvice()
          : StringUtil::Format("ATTACH with %s '%s'.", FederationAthenaOptionName::ENGINE_VERSION, effective));
}

}

static string SubmitBody(const FederationAthenaConfig& config, const string& sql, const string& engine_version,
                         const vector<string>& execution_parameters) {
  string body = "{\"QueryString\":\"" + FederationCatalog::JsonEscape(sql) + "\",\"WorkGroup\":\"" +
                FederationCatalog::JsonEscape(config.workgroup) + "\",\"ClientRequestToken\":\"" +
                NewClientRequestToken() + "\"";
  const auto scope = FederationAthenaQueryContextFor(config);
  body += ",\"QueryExecutionContext\":{\"Catalog\":\"" + FederationCatalog::JsonEscape(scope.catalog) + "\"";
  if (!scope.database.empty()) {
    body += ",\"Database\":\"" + FederationCatalog::JsonEscape(scope.database) + "\"";
  }
  body += "}";
  AthenaRequireKnownEngineVersion(engine_version);
  if (!engine_version.empty()) {
    body += ",\"EngineVersion\":\"" + FederationCatalog::JsonEscape(engine_version) + "\"";
  }
  if (!execution_parameters.empty()) {
    body += ",\"ExecutionParameters\":[" +
            StringUtil::Join(
                execution_parameters, execution_parameters.size(), ",",
                [](const string& parameter) { return "\"" + FederationCatalog::JsonEscape(parameter) + "\""; }) +
            "]";
  }
  if (!config.encryption_option.empty()) {
    body += ",\"ResultConfiguration\":{\"EncryptionConfiguration\":{\"EncryptionOption\":\"" +
            FederationCatalog::JsonEscape(config.encryption_option) + "\"";
    if (!config.kms_key.empty()) {
      body += ",\"KmsKey\":\"" + FederationCatalog::JsonEscape(config.kms_key) + "\"";
    }
    body += "}}";
  }
  return body + "}";
}

static string StartQueryExecution(ClientContext& context, const FederationAthenaConfig& config, const string& body,
                                  const string& engine_version, bool* may_have_run) {
  string submit;
  try {
    submit = AthenaRpc(context, config, "StartQueryExecution", body, nullptr, may_have_run);
  } catch (std::exception& ex) {
    FederationRethrowUnless(ex, ExceptionType::IO);
    const auto failure = FederationNestedFailure(ex);
    if (!engine_version.empty() && StringUtil::Contains(failure.detail, FederationAthenaOptionName::ENGINE_VERSION)) {
      throw FederationError<FederationAthenaEngineMismatch>(
          failure.operation, FederationFollowedBy(failure.detail, SelectedEngineNamed(config, engine_version)
                                                                      ? " " + FederationAthenaSelectedEngineAdvice()
                                                                      : string()));
    }
    throw;
  }
  JsonDocument doc(submit, "athena:StartQueryExecution");
  const auto id = ReadString(doc.root, "QueryExecutionId");
  const bool well_formed =
      !id.empty() && id.size() <= 128 &&
      id.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_") == string::npos;
  if (!well_formed) {
    const char* shape = id.empty() ? "without a" : "with a malformed";
    FEDERATION_LOG_TRACE(
        FederationLoggerFor(&context).get(),
        FederationMessage(FederationOperation::QUERY,
                          "athena:StartQueryExecution answered %s QueryExecutionId in a %llu-byte answer"),
        shape, static_cast<unsigned long long>(submit.size()));
    throw FederationError<IOException>(FederationOperation::QUERY,
                                       "athena:StartQueryExecution answered %s QueryExecutionId in a %llu-byte answer",
                                       shape, static_cast<unsigned long long>(submit.size()));
  }
  return id;
}

static void ReadExecutionStatus(const string& answer, FederationAthenaExecution& facts, string& state,
                                string& failure) {
  JsonDocument doc(answer, "athena:GetQueryExecution");
  auto* reported = duckdb_yyjson::yyjson_obj_get(doc.root, "QueryExecution");
  auto* status = reported ? duckdb_yyjson::yyjson_obj_get(reported, "Status") : nullptr;
  state = ReadString(status, "State");
  if (state == "FAILED" || state == "CANCELLED") {
    failure = DescribeFailure(status);
  }
  const auto engine = ReadString(duckdb_yyjson::yyjson_obj_get(reported, "EngineVersion"), "EffectiveEngineVersion");
  if (!engine.empty()) {
    facts.effective_engine_version = engine;
  }
  auto* result_configuration = duckdb_yyjson::yyjson_obj_get(reported, "ResultConfiguration");
  auto* encryption = duckdb_yyjson::yyjson_obj_get(result_configuration, "EncryptionConfiguration");
  facts.output_location = ReadString(result_configuration, "OutputLocation");
  facts.encryption_option = ReadString(encryption, "EncryptionOption");
  facts.kms_key = ReadString(encryption, "KmsKey");
  facts.statement_type = ReadString(reported, "StatementType");
  facts.substatement_type = ReadString(reported, "SubstatementType");
}

static void StopAtTheTimeout(ClientContext& context, const FederationAthenaConfig& config, const string& id,
                             const string& get_body, uint64_t timeout_seconds, FederationAthenaExecution& facts,
                             string& state, string& failure) {
  const auto last_state = state;
  FederationAthenaStop(context, config, id);
  try {
    ReadExecutionStatus(AthenaRpc(context, config, "GetQueryExecution", get_body), facts, state, failure);
  } catch (std::exception& ex) {
    FederationSkipCaught(&context, ex, "re-reading a stopped Athena query");
  }
  if (state != "SUCCEEDED" && state != "FAILED") {
    throw FederationError<IOException>(FederationOperation::QUERY,
                                       "execution %s was still %s after %llu s and has been stopped. Raise "
                                       "athena_timeout_seconds if the query needs longer.",
                                       id, last_state, static_cast<unsigned long long>(timeout_seconds));
  }
  FEDERATION_LOG(context,
                 FederationMessage(FederationOperation::QUERY,
                                   "execution %s was still %s after %llu s and ended %s before the stop took effect"),
                 id, last_state, static_cast<unsigned long long>(timeout_seconds), state);
}

idx_t FederationAthenaNextPollMs(idx_t previous_ms, idx_t setting_ms, idx_t waited_ms) {
  D_ASSERT(setting_ms > 0);
  if (waited_ms < FEDERATION_ATHENA_POLL_HOLD_MS) {
    return MinValue<idx_t>(previous_ms == 0 ? FEDERATION_ATHENA_FIRST_POLL_MS : previous_ms * 2, setting_ms);
  }
  const auto floor_ms = MinValue(setting_ms, FEDERATION_ATHENA_BACKOFF_POLL_MS);
  const auto ceiling_ms = MaxValue(setting_ms, FEDERATION_ATHENA_BACKOFF_POLL_MS);
  return MinValue(MaxValue(previous_ms * 2, floor_ms), ceiling_ms);
}

static void WaitForExecution(ClientContext& context, const FederationAthenaConfig& config, const string& id,
                             FederationAthenaExecution& facts, string& state, string& failure) {
  const string get_body = "{\"QueryExecutionId\":\"" + id + "\"}";
  const auto poll_setting_ms = FederationAthenaPollMs(&context);
  idx_t poll_ms = 0;
  const auto timeout_seconds = FederationAthenaTimeoutSeconds(&context);
  const auto clock = FederationClock::Get(*context.db);
  const auto started = clock->Now();
  const auto deadline = started + std::chrono::seconds(timeout_seconds);
  bool stopped = false;
  try {
    while (true) {
      FederationThrowIfInterrupted(&context);
      ReadExecutionStatus(AthenaRpc(context, config, "GetQueryExecution", get_body), facts, state, failure);
      if (state == "SUCCEEDED" || state == "FAILED" || state == "CANCELLED") {
        return;
      }
      if (state.empty()) {
        throw FederationError<IOException>(FederationOperation::QUERY,
                                           "athena:GetQueryExecution for %s answered no Status.State", id);
      }
      const auto now = clock->Now();
      if (now >= deadline) {
        stopped = true;
        StopAtTheTimeout(context, config, id, get_body, timeout_seconds, facts, state, failure);
        return;
      }
      const auto waited = std::chrono::duration_cast<std::chrono::milliseconds>(now - started);
      poll_ms = FederationAthenaNextPollMs(poll_ms, poll_setting_ms, NumericCast<idx_t>(waited.count()));
      const auto left = std::chrono::ceil<std::chrono::milliseconds>(deadline - now);
      FederationSleepInterruptibly(context, MinValue(poll_ms, NumericCast<idx_t>(left.count())),
                                   FEDERATION_RETRY_NAP_MS);
    }
  } catch (...) {
    if (!stopped) {
      FederationAthenaStop(context, config, id);
    }
    throw;
  }
}

string FederationAthenaSubmitAndWait(ClientContext& context, const FederationAthenaConfig& config, const string& sql,
                                     const string& engine_version, FederationAthenaExecution* execution,
                                     const vector<string>& execution_parameters) {
  if (execution) {
    *execution = FederationAthenaExecution{};
  }
  if (!execution_parameters.empty()) {
    FEDERATION_LOG(context, FederationMessage(FederationOperation::QUERY, "%llu execution parameters"),
                   static_cast<unsigned long long>(execution_parameters.size()));
  }
  const auto id = StartQueryExecution(context, config, SubmitBody(config, sql, engine_version, execution_parameters),
                                      engine_version, execution ? &execution->submission_may_have_run : nullptr);
  if (execution) {
    execution->id = id;
  }
  string state;
  string failure;
  FederationAthenaExecution facts;
  facts.id = id;
  facts.submission_may_have_run = true;
  WaitForExecution(context, config, id, facts, state, failure);
  FEDERATION_LOG(context, FederationMessage(FederationOperation::QUERY, "execution %s ran on %s"), id,
                 facts.effective_engine_version.empty() ? string("no reported engine")
                                                        : "'" + facts.effective_engine_version + "'");
  const auto execution_failure =
      state == "SUCCEEDED" ? string() : StringUtil::Format("execution %s ended %s: %s", id, state, failure);
  RefuseEngineMismatchAndArmOverride(context, config, id, engine_version, facts.effective_engine_version,
                                     execution_failure);
  if (!execution_failure.empty()) {
    auto ended = FederationError<FederationExecutionEnded>(FederationOperation::QUERY, execution_failure);
    ended.warning_promoted = FederationLogWarning(
        context, FederationMessage(FederationOperation::QUERY, StringUtil::Format("execution %s did not succeed", id)));
    throw ended;
  }
  if (execution) {
    *execution = std::move(facts);
  }
  return id;
}

static string ResultStreamUrl(const FederationAthenaConfig& config, const string& query_id) {
  return config.athena_endpoint + "/query-executions/" + query_id + "/result-stream";
}

static vector<pair<string, string>> SignAthenaGet(ClientContext& context, const FederationAthenaConfig& config,
                                                  const string& url, const FederationAwsCredentials& credentials) {
  FederationSignRequestInput to_sign;
  to_sign.method = "GET";
  to_sign.url = url;
  to_sign.service = ATHENA_SERVICE;
  to_sign.region = config.region;
  return FederationSignedHeaders(*context.db, FederationSignV4(*context.db, credentials, to_sign).headers);
}

static FederationFailure ResultStreamRefusal(optional_ptr<Logger> logger, const FederationHttpResult& answer,
                                             const FederationAwsCredentials& used, const FederationAthenaConfig& config,
                                             const string& query_id, const string& location) {
  const auto error = FederationServiceErrorFrom(ATHENA_SERVICE, ATHENA_RESULT_STREAM_OPERATION, config.athena_endpoint,
                                                answer, used.source, config.region, logger);
  FederationFailure failure{
      FederationOperation::RESULT,
      StringUtil::Format("the stream of execution %s could not be read: %s", query_id, error.Text())};
  if (answer.status == ATHENA_BAD_REQUEST_STATUS && !location.empty() && !ThrottledError(error)) {
    failure.detail =
        FederationFollowedBy(failure.detail, FederationAthenaResultStorageChangedAdvice(config.workgroup, false));
  }
  return failure;
}

FederationSignedGetRequest FederationAthenaSignedGet(
    ClientContext& context, const FederationAthenaConfig& config, const string& url,
    std::function<FederationFailure(const FederationHttpResult& answer, const FederationAwsCredentials& used)>
        describe) {
  FederationSignedGetRequest request;
  auto ca_cert_file = make_shared_ptr<FederationCaCertFileSnapshot>(context);
  request.params = make_uniq<FederationHttpTransport>(FederationRequireSignedTransport(
      context, config.athena_endpoint, url, FederationAwsService::ATHENA, config.region, ca_cert_file.get()));
  request.url = url;
  auto used = make_shared_ptr<FederationAwsCredentials>(AthenaCredentials(context, config));
  request.headers = SignAthenaGet(context, config, url, *used);
  request.describe_error = [used, describe = std::move(describe)](const FederationHttpResult& answer) {
    return describe(answer, *used);
  };
  request.sign = [&context, config, url, used, ca_cert_file]() {
    FederationRequireSignedTransport(context, config.athena_endpoint, url, FederationAwsService::ATHENA, config.region,
                                     ca_cert_file.get());
    *used = AthenaCredentials(context, config);
    return SignAthenaGet(context, config, url, *used);
  };
  request.recover = [&context, used](const FederationHttpResult& answer) {
    return FederationRecoverSignedRequest(context, *used, answer);
  };
  return request;
}

FederationSignedGetRequest FederationAthenaResultStreamRequest(ClientContext& context,
                                                               const FederationAthenaConfig& config,
                                                               const FederationAthenaExecution& execution) {
  const auto url = ResultStreamUrl(config, execution.id);
  auto request = FederationAthenaSignedGet(
      context, config, url,
      [logger = FederationLoggerHandle(&context), config, query_id = execution.id,
       location = execution.output_location](const FederationHttpResult& answer, const FederationAwsCredentials& used) {
        return ResultStreamRefusal(logger.get(), answer, used, config, query_id, location);
      });
  request.label =
      StringUtil::Format("the Athena result stream for query %s at %s", execution.id, config.athena_endpoint);
  return request;
}

string FederationAthenaQueryResults(ClientContext& context, const FederationAthenaConfig& config,
                                    const string& query_id, idx_t max_results, const string& next_token,
                                    FederationAthenaHttpError* http_error) {
  if (http_error) {
    *http_error = {};
  }
  string body = "{\"QueryExecutionId\":\"" + query_id + "\",\"MaxResults\":" + to_string(max_results);
  if (!next_token.empty()) {
    body += ",\"NextToken\":\"" + FederationCatalog::JsonEscape(next_token) + "\"";
  }
  return AthenaRpc(context, config, "GetQueryResults", body + "}", http_error);
}

vector<FederationAthenaColumnMeta> FederationAthenaResultMetadata(
    ClientContext& context, const FederationAthenaConfig& config, const string& query_id, int64_t* update_count,
    bool* has_data_row, FederationAthenaHttpError* http_error, bool header_row) {
  const auto answer = FederationAthenaQueryResults(context, config, query_id, 2, string(), http_error);
  vector<FederationAthenaColumnMeta> columns;
  JsonDocument doc(answer, "athena:GetQueryResults");
  if (update_count) {
    auto* count = duckdb_yyjson::yyjson_obj_get(doc.root, "UpdateCount");
    *update_count = count && duckdb_yyjson::yyjson_is_int(count) ? duckdb_yyjson::yyjson_get_sint(count) : 0;
  }
  auto* result_set = duckdb_yyjson::yyjson_obj_get(doc.root, "ResultSet");
  if (has_data_row) {
    auto* rows = result_set ? duckdb_yyjson::yyjson_obj_get(result_set, "Rows") : nullptr;
    auto* next_token = duckdb_yyjson::yyjson_obj_get(doc.root, "NextToken");
    *has_data_row =
        (rows && duckdb_yyjson::yyjson_is_arr(rows) && duckdb_yyjson::yyjson_arr_size(rows) > (header_row ? 1 : 0)) ||
        (next_token && duckdb_yyjson::yyjson_is_str(next_token) && duckdb_yyjson::yyjson_get_len(next_token) > 0);
  }
  auto* metadata = result_set ? duckdb_yyjson::yyjson_obj_get(result_set, "ResultSetMetadata") : nullptr;
  auto* list = metadata ? duckdb_yyjson::yyjson_obj_get(metadata, "ColumnInfo") : nullptr;
  if (!list || !duckdb_yyjson::yyjson_is_arr(list)) {
    return columns;
  }
  size_t index, max;
  duckdb_yyjson::yyjson_val* entry;
  yyjson_arr_foreach(list, index, max, entry) {
    FederationAthenaColumnMeta column;
    column.name = ReadString(entry, "Name");
    column.athena_type = ReadString(entry, "Type");
    ReadInteger(entry, "Precision", column.precision);
    ReadInteger(entry, "Scale", column.scale);
    columns.push_back(std::move(column));
  }
  return columns;
}

namespace {

void ValidateEngineVersionSetting(ClientContext&, SetScope, Value& parameter) {
  AthenaRequireKnownEngineVersion(parameter.IsNull() ? string() : parameter.GetValue<string>());
}

void ValidateFetchSizeSetting(ClientContext&, SetScope, Value& parameter) {
  if (parameter.IsNull() || parameter.GetValue<uint64_t>() > FEDERATION_ATHENA_MAX_FETCH_SIZE) {
    throw FederationError<InvalidInputException>(FederationOperation::NONE,
                                                 "athena_fetch_size must be an integer from 0 to %llu",
                                                 static_cast<unsigned long long>(FEDERATION_ATHENA_MAX_FETCH_SIZE));
  }
}

void ValidateResultFetcherSetting(ClientContext&, SetScope, Value& parameter) {
  AthenaResultFetcherFor(parameter.IsNull() ? string() : parameter.GetValue<string>());
}

string ResultFetcherHelp() {
  return string("How an Athena statement's result is read. '") + ATHENA_RESULT_FETCHER_AUTO +
         "', the default, picks the Arrow result stream for 'DuckDB' on managed storage, otherwise the S3 "
         "result file, falling to GetQueryResults when the file is client-side encrypted or S3 denies it. '" +
         ATHENA_RESULT_FETCHER_S3 + "' reads the file only, '" + ATHENA_RESULT_FETCHER_ARROW +
         "' the Arrow result stream of 'DuckDB' on managed storage only, and '" + ATHENA_RESULT_FETCHER_PAGED +
         "' the paged GetQueryResults API: pages of 1000 rows, typed from GetQueryResults' ColumnInfo unless the "
         "fragment or the table declares the types, with no S3 GET from the client (the result "
         "metadata sidecar the other routes fall back to when GetQueryResults describes no column is not read), while "
         "Athena itself still needs s3:GetObject on a result object in a customer bucket. Read at every submission "
         "like the engine version, so a SET between two statements moves only the next one; a fetcher the statement's "
         "engine and the storage the workgroup had at ATTACH cannot serve is refused before anything is submitted.";
}

}

void RegisterFederationAthenaSettings(DBConfig& config) {
  config.AddExtensionOption(FederationSettingName::ENDPOINT,
                            "Athena endpoint an Athena catalog submits fragments to. Empty means "
                            "https://athena.<region>.amazonaws.com in the catalog's region.",
                            LogicalType::VARCHAR, Value(""));
  config.AddExtensionOption(
      FederationSettingName::GLUE_ENDPOINT,
      "Glue endpoint that S3Tables '*' and 'all' enumerate table buckets through. Empty "
      "means https://glue.<region>.amazonaws.com in the catalog's region. Glue is the only place the S3 Tables "
      "catalogs can be listed - Athena's own "
      "ListDataCatalogs does not report them, though Athena queries them fine - and this "
      "is the one operation an Athena catalog still asks Glue for. An ATTACH that does "
      "not name S3Tables never reads it, and a named list is validated by asking Athena "
      "for each bucket's databases; Glue is read only to write a refusal: when Athena refuses a named bucket, to "
      "tell a missing bucket from one Athena cannot read (a refusal for a missing bucket lists the ones that "
      "exist), and when Athena refuses the catalog itself, to list the S3 Tables catalogs the ATTACH could name "
      "instead.",
      LogicalType::VARCHAR, Value(""));
  config.AddExtensionOption(FederationSettingName::WORKGROUP,
                            "Athena workgroup every fragment is submitted to, for catalogs whose ATTACH names none. A "
                            "workgroup decides where results are written, so this extension never picks one "
                            "implicitly; the default is Athena's own 'primary'. An ATTACH that names a workgroup - in "
                            "its path or with the WorkGroup option - wins over this, because it speaks for one "
                            "catalog where this speaks for every Athena catalog in the session.",
                            LogicalType::VARCHAR, Value(FEDERATION_ATHENA_DEFAULT_WORKGROUP));
  config.AddExtensionOption(
      FederationSettingName::POLL_MS,
      StringUtil::Format("Milliseconds between polls of athena:GetQueryExecution for the first %llu ms after Athena "
                         "accepts a query: waits start at %llu ms, or at this value when it is lower, and double up "
                         "to it. After that each wait doubles from the last one, staying between this value and %llu "
                         "ms, so a query is noticed no later than one wait after Athena reports it done. A cancel "
                         "or the engine's max_execution_time ends the wait between polls within about 50 ms whatever "
                         "the wait, once a poll in flight has answered; athena_timeout_seconds is checked "
                         "between polls. 0 means the built-in default; values above one minute fold to one "
                         "minute. Read at every submission, not at ATTACH, so a SET between two statements on "
                         "one catalog paces the next statement's polls.",
                         static_cast<unsigned long long>(FEDERATION_ATHENA_POLL_HOLD_MS),
                         static_cast<unsigned long long>(FEDERATION_ATHENA_FIRST_POLL_MS),
                         static_cast<unsigned long long>(FEDERATION_ATHENA_BACKOFF_POLL_MS)),
      LogicalType::UBIGINT, Value::UBIGINT(FEDERATION_ATHENA_DEFAULT_POLL_MS));
  config.AddExtensionOption(FederationSettingName::TIMEOUT_SECONDS,
                            "How long one Athena fragment may stay unfinished before it is stopped and the query "
                            "fails. Bounds a fragment that never completes, the way "
                            "athena_stream_stall_seconds bounds a source that goes quiet. 0 means the "
                            "built-in default; values above one year fold to one year. Read at every submission, not "
                            "at ATTACH, so a SET between two statements on one catalog bounds each execution of the "
                            "next statement; the deadline is checked after each answered poll and no wait between "
                            "polls runs past it, so the stop is sent within one poll of it, the poll's retries "
                            "included.",
                            LogicalType::UBIGINT, Value::UBIGINT(FEDERATION_ATHENA_DEFAULT_TIMEOUT_SECONDS));
  config.AddExtensionOption(
      FederationSettingName::FETCH_SIZE,
      "Target rows per ranged S3 fetch of a CSV or tab-delimited result. 0 selects the default of 10000; "
      "values through 1000000 are accepted. Each result starts with 256 KiB, then sizes "
      "the next range from bytes per completed row and this target, between 256 KiB and "
      "10 MiB. A block without a complete row doubles the next range up to that limit. "
      "Read when the result scan opens. The target doesn't limit row size or total result "
      "memory, and doesn't control metadata sidecars or other result transports.",
      LogicalType::UBIGINT, Value::UBIGINT(0), ValidateFetchSizeSetting);
  config.AddExtensionOption(
      FederationSettingName::ENGINE_VERSION,
      string("Engine name sent as EngineVersion on every StartQueryExecution, for catalogs that EngineVersion '") +
          ATHENA_ENGINE_DUCKDB +
          string("' on ATTACH did not pin. Read when a statement binds, not at ATTACH, and the engine named at "
                 "bind is the one its submission carries, so a SET between two statements on one catalog moves "
                 "the next statement to the engine it names; the catalog keeps the dialect of the engine selected at "
                 "ATTACH, a catalog attached to 'DuckDB' that the option did not pin refuses every "
                 "statement while the setting names engine version 3, and the engine that ran each "
                 "execution is logged from GetQueryExecution. Only '") +
          ATHENA_ENGINE_DUCKDB + "' and '" + ATHENA_ENGINE_VERSION_3 +
          "', with that exact spelling and case, are accepted; any other value is refused here. "
          "Empty, the default, sends the engine the catalog selected: '" +
          ATHENA_ENGINE_DUCKDB +
          "' for a catalog without an EngineVersion option whose workgroup ran engine version 3 at its last "
          "discovery or, since then, on a statement the catalog submitted without naming an engine, otherwise no "
          "field at all, leaving the workgroup's own engine selection in charge. Selecting 'DuckDB' on a "
          "version 3 workgroup keeps the "
          "two-engine read check of athena_query. The service refuses the field on accounts not enabled for "
          "query-level engine selection, and an engine change on workgroups that enforce their "
          "configuration; a refusal carries Athena's error message, and a submission Athena ran on a known engine "
          "other than the one it named, or on engine version 3 when it named none, is refused before its result is "
          "read.",
      LogicalType::VARCHAR, Value(""), ValidateEngineVersionSetting);
  config.AddExtensionOption(FederationSettingName::RESULT_FETCHER, ResultFetcherHelp(), LogicalType::VARCHAR,
                            Value(ATHENA_RESULT_FETCHER_AUTO), ValidateResultFetcherSetting);
  (void)ARROW_STREAM_CONTENT_TYPE;
}

namespace {

constexpr idx_t MAX_METADATA_PAGES = 1000;

void ForEachMetadataPage(ClientContext& context, const FederationAthenaConfig& config, const string& operation,
                         const string& body_fields, const std::function<void(duckdb_yyjson::yyjson_val*)>& read_page) {
  string next_token;
  for (idx_t page = 0; page < MAX_METADATA_PAGES; page++) {
    string body = "{" + body_fields;
    if (!next_token.empty()) {
      body += ",\"NextToken\":\"" + FederationCatalog::JsonEscape(next_token) + "\"";
    }
    body += "}";
    const auto answer = AthenaMetadataRpc(context, config, operation, body);
    JsonDocument doc(answer, "athena:" + operation);
    read_page(doc.root);
    next_token = ReadString(doc.root, "NextToken");
    if (next_token.empty()) {
      return;
    }
  }
  throw FederationError<IOException>(
      FederationOperation::REQUEST,
      "athena:%s at %s was still returning a NextToken after %llu pages, so paging stopped", operation,
      config.athena_endpoint, static_cast<unsigned long long>(MAX_METADATA_PAGES));
}

optional_idx ReadTableRowCount(duckdb_yyjson::yyjson_val* table) {
  auto* parameters = duckdb_yyjson::yyjson_obj_get(table, "Parameters");
  if (!parameters || !duckdb_yyjson::yyjson_is_obj(parameters)) {
    return optional_idx();
  }
  for (auto field : {"recordCount", "numRows"}) {
    const auto text = ReadString(parameters, field);
    if (text.empty()) {
      continue;
    }
    int64_t rows;
    if (TryCast::Operation(string_t(text), rows) && rows >= 0) {
      return optional_idx(NumericCast<idx_t>(rows));
    }
  }
  return optional_idx();
}

string TableParameter(duckdb_yyjson::yyjson_val* parameters, const char* wanted) {
  duckdb_yyjson::yyjson_obj_iter iter = duckdb_yyjson::yyjson_obj_iter_with(parameters);
  while (auto* key = duckdb_yyjson::yyjson_obj_iter_next(&iter)) {
    const string name(duckdb_yyjson::yyjson_get_str(key), duckdb_yyjson::yyjson_get_len(key));
    if (!StringUtil::CIEquals(name, wanted)) {
      continue;
    }
    auto* value = duckdb_yyjson::yyjson_obj_iter_get_val(key);
    if (value && duckdb_yyjson::yyjson_is_str(value)) {
      return string(duckdb_yyjson::yyjson_get_str(value), duckdb_yyjson::yyjson_get_len(value));
    }
    return string();
  }
  return string();
}

bool IsIcebergTable(duckdb_yyjson::yyjson_val* table) {
  auto* parameters = duckdb_yyjson::yyjson_obj_get(table, "Parameters");
  if (!parameters || !duckdb_yyjson::yyjson_is_obj(parameters)) {
    return false;
  }
  const auto table_type = TableParameter(parameters, "table_type");
  if (StringUtil::CIEquals(table_type, "ICEBERG")) {
    return true;
  }
  if (StringUtil::CIEquals(table_type, "DELTA") || StringUtil::CIEquals(table_type, "HUDI")) {
    return false;
  }
  const auto provider = TableParameter(parameters, "spark.sql.sources.provider");
  if (StringUtil::CIEquals(provider, "iceberg")) {
    return true;
  }
  if (StringUtil::CIEquals(provider, "delta") || StringUtil::CIEquals(provider, "hudi") ||
      StringUtil::CIEquals(provider, "org.apache.hudi")) {
    return false;
  }
  if (!TableParameter(parameters, "metadata_location").empty()) {
    return true;
  }
  const auto input_format = StringUtil::Lower(TableParameter(parameters, "inputformat"));
  return StringUtil::StartsWith(input_format, "org.apache.iceberg.");
}

void ReadMetadataColumns(duckdb_yyjson::yyjson_val* array, bool partition_key, vector<FederationGlueColumn>& columns) {
  if (!array || !duckdb_yyjson::yyjson_is_arr(array)) {
    return;
  }
  size_t idx, max;
  duckdb_yyjson::yyjson_val* entry;
  yyjson_arr_foreach(array, idx, max, entry) {
    if (!duckdb_yyjson::yyjson_is_obj(entry)) {
      continue;
    }
    FederationGlueColumn column;
    column.name = ReadString(entry, "Name");
    column.glue_type = ReadString(entry, "Type");
    column.partition_key = partition_key;
    FederationGlueTypeToDuckDB(column);
    columns.push_back(std::move(column));
  }
}

}

bool FederationAthenaMetadataFailureMatches(ClientContext& context, const FederationAthenaConfig& config,
                                            const std::exception& ex) {
  const auto* failure = dynamic_cast<const MetadataFailure*>(&ex);
  return failure && failure->signer == MetadataSignerFingerprint(context, config.credentials->Get(context));
}

vector<FederationAthenaDataCatalog> FederationAthenaListDataCatalogs(ClientContext& context,
                                                                     const FederationAthenaConfig& config) {
  vector<FederationAthenaDataCatalog> catalogs;
  ForEachMetadataPage(context, config, "ListDataCatalogs",
                      "\"WorkGroup\":\"" + FederationCatalog::JsonEscape(config.workgroup) + "\"",
                      [&](duckdb_yyjson::yyjson_val* root) {
                        auto* list = duckdb_yyjson::yyjson_obj_get(root, "DataCatalogsSummary");
                        if (!list || !duckdb_yyjson::yyjson_is_arr(list)) {
                          return;
                        }
                        size_t idx, max;
                        duckdb_yyjson::yyjson_val* entry;
                        yyjson_arr_foreach(list, idx, max, entry) {
                          if (!duckdb_yyjson::yyjson_is_obj(entry)) {
                            continue;
                          }
                          FederationAthenaDataCatalog catalog;
                          catalog.name = ReadString(entry, "CatalogName");
                          catalog.type = ReadString(entry, "Type");
                          catalog.status = ReadString(entry, "Status");
                          if (!catalog.name.empty()) {
                            catalogs.push_back(std::move(catalog));
                          }
                        }
                      });
  return catalogs;
}

vector<string> FederationAthenaListDatabases(ClientContext& context, const FederationAthenaConfig& config,
                                             const string& catalog) {
  vector<string> databases;
  ForEachMetadataPage(context, config, "ListDatabases",
                      "\"CatalogName\":\"" + FederationCatalog::JsonEscape(catalog) + "\",\"WorkGroup\":\"" +
                          FederationCatalog::JsonEscape(config.workgroup) + "\"",
                      [&](duckdb_yyjson::yyjson_val* root) {
                        auto* list = duckdb_yyjson::yyjson_obj_get(root, "DatabaseList");
                        if (!list || !duckdb_yyjson::yyjson_is_arr(list)) {
                          return;
                        }
                        size_t idx, max;
                        duckdb_yyjson::yyjson_val* entry;
                        yyjson_arr_foreach(list, idx, max, entry) {
                          if (!duckdb_yyjson::yyjson_is_obj(entry)) {
                            continue;
                          }
                          auto name = ReadString(entry, "Name");
                          if (!name.empty()) {
                            databases.push_back(std::move(name));
                          }
                        }
                      });
  return databases;
}

string FederationAthenaS3TablesCatalog(const string& bucket) {
  return string(FEDERATION_ATHENA_S3TABLES_PARENT) + "/" + bucket;
}

vector<string> FederationAthenaListS3TablesBuckets(ClientContext& context, const FederationAthenaConfig& config) {
  return FederationGlueGetCatalogs(context, config.region, config.glue_endpoint, FEDERATION_ATHENA_S3TABLES_PARENT,
                                   *config.credentials);
}

bool FederationAthenaRefusesListing(const std::exception& ex) {
  if (FederationAnsweredWith(ex, ATHENA_BAD_REQUEST_STATUS, "InvalidRequestException") ||
      FederationAnsweredWith(ex, ATHENA_BAD_REQUEST_STATUS, "AccessDeniedException") ||
      FederationAnsweredWith(ex, 403, "AccessDeniedException")) {
    return true;
  }
  if (!FederationAnsweredWith(ex, ATHENA_BAD_REQUEST_STATUS, ATHENA_METADATA_ERROR_TYPE)) {
    return false;
  }
  const auto error = FederationErrorData(ex);
  const auto& info = error.ExtraInfo();
  const auto service_message = info.find(FEDERATION_ERROR_MESSAGE_KEY);
  if (service_message == info.end()) {
    return false;
  }
  const auto& message = service_message->second;
  if (message.find("Insufficient Lake Formation permission") != string::npos) {
    return true;
  }
  const string code_field = "Error Code: ";
  const auto field = message.find(code_field);
  if (field == string::npos) {
    return false;
  }
  const auto start = field + code_field.size();
  for (const string& code : {string(ATHENA_ENTITY_NOT_FOUND_CODE), string("AccessDeniedException")}) {
    const auto end = start + code.size();
    if (message.compare(start, code.size(), code) == 0 &&
        (end == message.size() || message[end] == ';' || message[end] == ',' || message[end] == ')' ||
         message[end] == ' ')) {
      return true;
    }
  }
  return false;
}

bool FederationAthenaTryListDatabases(ClientContext& context, const FederationAthenaConfig& config,
                                      const string& catalog, vector<string>& databases,
                                      FederationAthenaListingFailure& failure) {
  try {
    databases = FederationAthenaListDatabases(context, config, catalog);
  } catch (std::exception& ex) {
    FederationRethrowUnless(ex, ExceptionType::IO);
    failure.why = FederationNestedMessage(ex);
    failure.info = FederationErrorData(ex).ExtraInfo();
    return false;
  }
  return true;
}

namespace {

FederationGlueTable ReadTableMetadata(duckdb_yyjson::yyjson_val* entry) {
  FederationGlueTable table;
  table.name = ReadString(entry, "Name");
  table.table_type = ReadString(entry, "TableType");
  table.iceberg = IsIcebergTable(entry);
  table.row_count = ReadTableRowCount(entry);
  ReadMetadataColumns(duckdb_yyjson::yyjson_obj_get(entry, "Columns"), false, table.columns);
  ReadMetadataColumns(duckdb_yyjson::yyjson_obj_get(entry, "PartitionKeys"), true, table.columns);
  return table;
}

string TableMetadataScope(const FederationAthenaConfig& config, const string& catalog, const string& database) {
  return "\"CatalogName\":\"" + FederationCatalog::JsonEscape(catalog) + "\",\"DatabaseName\":\"" +
         FederationCatalog::JsonEscape(database) + "\",\"WorkGroup\":\"" +
         FederationCatalog::JsonEscape(config.workgroup) + "\"";
}

void ReadTableMetadataList(duckdb_yyjson::yyjson_val* root, vector<FederationGlueTable>& tables) {
  auto* list = duckdb_yyjson::yyjson_obj_get(root, "TableMetadataList");
  if (!list || !duckdb_yyjson::yyjson_is_arr(list)) {
    return;
  }
  size_t idx, max;
  duckdb_yyjson::yyjson_val* entry;
  yyjson_arr_foreach(list, idx, max, entry) {
    if (!duckdb_yyjson::yyjson_is_obj(entry)) {
      continue;
    }
    auto table = ReadTableMetadata(entry);
    if (!table.name.empty()) {
      tables.push_back(std::move(table));
    }
  }
}

}

bool FederationAthenaIsEntityNotFound(const std::exception& ex) {
  if (!FederationAnsweredWith(ex, ATHENA_BAD_REQUEST_STATUS, ATHENA_METADATA_ERROR_TYPE)) {
    return false;
  }
  const auto message = FederationNestedMessage(ex);
  const string code_field = "Error Code: ";
  const string expected = ATHENA_ENTITY_NOT_FOUND_CODE;
  const auto field = message.find(code_field);
  if (field == string::npos) {
    return false;
  }
  const auto code = field + code_field.size();
  const auto end = code + expected.size();
  return message.compare(code, expected.size(), expected) == 0 &&
         (end == message.size() || !StringUtil::CharacterIsAlphaNumeric(message[end]));
}

bool FederationAthenaIsAccessDenied(const std::exception& ex) {
  const string message = ex.what();
  return message.find("AccessDeniedException") != string::npos ||
         message.find("Insufficient Lake Formation permission") != string::npos;
}

bool FederationAthenaGetDatabase(ClientContext& context, const FederationAthenaConfig& config, const string& catalog,
                                 const string& database, string& name) {
  string answer;
  try {
    answer =
        AthenaMetadataRpc(context, config, "GetDatabase", "{" + TableMetadataScope(config, catalog, database) + "}");
  } catch (const IOException& ex) {
    if (FederationAthenaIsEntityNotFound(ex)) {
      return false;
    }
    throw;
  }
  JsonDocument doc(answer, "athena:GetDatabase");
  auto* found = duckdb_yyjson::yyjson_obj_get(doc.root, "Database");
  name = found ? ReadString(found, "Name") : string();
  return !name.empty();
}

bool FederationAthenaGetTableMetadata(ClientContext& context, const FederationAthenaConfig& config,
                                      const string& catalog, const string& database, const string& table_name,
                                      FederationGlueTable& table) {
  string answer;
  try {
    answer = AthenaMetadataRpc(context, config, "GetTableMetadata",
                               "{" + TableMetadataScope(config, catalog, database) + ",\"TableName\":\"" +
                                   FederationCatalog::JsonEscape(table_name) + "\"}");
  } catch (const IOException& ex) {
    if (FederationAthenaIsEntityNotFound(ex)) {
      return false;
    }
    throw;
  }
  JsonDocument doc(answer, "athena:GetTableMetadata");
  auto* entry = duckdb_yyjson::yyjson_obj_get(doc.root, "TableMetadata");
  if (!entry || !duckdb_yyjson::yyjson_is_obj(entry)) {
    return false;
  }
  table = ReadTableMetadata(entry);
  return !table.name.empty();
}

vector<FederationGlueTable> FederationAthenaListTableMetadataPage(ClientContext& context,
                                                                  const FederationAthenaConfig& config,
                                                                  const string& catalog, const string& database,
                                                                  bool& more) {
  vector<FederationGlueTable> tables;
  const auto answer = AthenaMetadataRpc(context, config, "ListTableMetadata",
                                        "{" + TableMetadataScope(config, catalog, database) + "}");
  JsonDocument doc(answer, "athena:ListTableMetadata");
  ReadTableMetadataList(doc.root, tables);
  more = !ReadString(doc.root, "NextToken").empty();
  return tables;
}

vector<FederationGlueTable> FederationAthenaListTableMetadata(ClientContext& context,
                                                              const FederationAthenaConfig& config,
                                                              const string& catalog, const string& database) {
  vector<FederationGlueTable> tables;
  ForEachMetadataPage(context, config, "ListTableMetadata", TableMetadataScope(config, catalog, database),
                      [&](duckdb_yyjson::yyjson_val* root) { ReadTableMetadataList(root, tables); });
  return tables;
}

FederationAthenaWorkGroupInfo FederationAthenaGetWorkGroup(ClientContext& context,
                                                           const FederationAthenaConfig& config) {
  const auto answer = AthenaMetadataRpc(context, config, "GetWorkGroup",
                                        "{\"WorkGroup\":\"" + FederationCatalog::JsonEscape(config.workgroup) + "\"}");
  FederationAthenaWorkGroupInfo info;
  JsonDocument doc(answer, "athena:GetWorkGroup");
  auto* group = duckdb_yyjson::yyjson_obj_get(doc.root, "WorkGroup");
  if (!group || !duckdb_yyjson::yyjson_is_obj(group)) {
    throw FederationError<IOException>(FederationOperation::ATTACH,
                                       "athena:GetWorkGroup for '%s' answered no WorkGroup", config.workgroup);
  }
  info.name = ReadString(group, "Name");
  info.state = ReadString(group, "State");
  auto* configuration = duckdb_yyjson::yyjson_obj_get(group, "Configuration");
  if (configuration && duckdb_yyjson::yyjson_is_obj(configuration)) {
    auto* engine = duckdb_yyjson::yyjson_obj_get(configuration, "EngineVersion");
    if (engine && duckdb_yyjson::yyjson_is_obj(engine)) {
      info.engine_version = ReadString(engine, "EffectiveEngineVersion");
      if (info.engine_version.empty()) {
        info.engine_version = ReadString(engine, "SelectedEngineVersion");
      }
    }
    auto* results = duckdb_yyjson::yyjson_obj_get(configuration, "ResultConfiguration");
    if (results && duckdb_yyjson::yyjson_is_obj(results)) {
      info.has_output_location = !ReadString(results, "OutputLocation").empty();
    }
    auto* managed = duckdb_yyjson::yyjson_obj_get(configuration, "ManagedQueryResultsConfiguration");
    if (managed && duckdb_yyjson::yyjson_is_obj(managed)) {
      auto* enabled = duckdb_yyjson::yyjson_obj_get(managed, "Enabled");
      info.managed_results_enabled = enabled && duckdb_yyjson::yyjson_is_true(enabled);
    }
    auto* enforce = duckdb_yyjson::yyjson_obj_get(configuration, "EnforceWorkGroupConfiguration");
    info.enforce_configuration = enforce && duckdb_yyjson::yyjson_is_true(enforce);
  }
  return info;
}

FederationAthenaWorkGroupInfo FederationAthenaCheckWorkGroup(ClientContext& context,
                                                             const FederationAthenaConfig& config) {
  const auto info = FederationAthenaGetWorkGroup(context, config);
  if (StringUtil::CIEquals(info.state, "DISABLED")) {
    throw FederationError<InvalidInputException>(
        FederationOperation::ATTACH,
        "workgroup '%s' in %s is DISABLED and will not run queries. Enable it or name another "
        "workgroup.",
        config.workgroup, config.region);
  }
  if (!config.encryption_option.empty() && info.managed_results_enabled) {
    throw FederationError<InvalidInputException>(
        FederationOperation::ATTACH,
        "EncryptionOption '%s' cannot be used with workgroup '%s', which uses managed query results and "
        "takes no client ResultConfiguration. Configure encryption in the workgroup's "
        "ManagedQueryResultsConfiguration.EncryptionConfiguration and drop EncryptionOption and KmsKey from the "
        "ATTACH.",
        config.encryption_option, config.workgroup);
  }
  if (!config.encryption_option.empty() && info.enforce_configuration) {
    throw FederationError<InvalidInputException>(
        FederationOperation::ATTACH,
        "EncryptionOption '%s' would be ignored by workgroup '%s', which enforces its own "
        "configuration. Configure encryption on the workgroup and drop EncryptionOption and KmsKey from the ATTACH.",
        config.encryption_option, config.workgroup);
  }
  return info;
}

}
