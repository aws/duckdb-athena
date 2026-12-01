// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <cstdio>

#include "aws/credentials.hpp"
#include "aws/sigv4.hpp"
#include "duckdb/common/file_opener.hpp"
#include "duckdb/main/secret/secret.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include "engine/engine_compat.hpp"
#include "fixture.hpp"
#include "settings/settings.hpp"
#include "stderr_capture.hpp"
#include "unit.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

const char* const ATHENA_EP = "https://athena.us-east-1.amazonaws.com";
const char* const ATHENA_URL = "https://athena.us-east-1.amazonaws.com/";
const char* const GLUE_EP = "https://glue.us-east-1.amazonaws.com";
const char* const GLUE_URL = "https://glue.us-east-1.amazonaws.com/";
const char* const S3_EP = "https://s3.us-east-1.amazonaws.com";
const char* const S3_URL = "https://s3.us-east-1.amazonaws.com/result-bucket/prefix/execution.csv";

void RegisterCertSettings(FedTestDB& t) {
  auto& config = DBConfig::GetConfig(t.Instance());
  config.AddExtensionOption(FEDERATION_CURL_SERVER_CERT_VERIFICATION_SETTING, "fedtest", LogicalType::BOOLEAN,
                            Value::BOOLEAN(true));
  config.AddExtensionOption(FEDERATION_SERVER_CERT_VERIFICATION_SETTING, "fedtest", LogicalType::BOOLEAN,
                            Value::BOOLEAN(false));
}

void RegisterCaCertFileSetting(FedTestDB& t) {
  DBConfig::GetConfig(t.Instance()).AddExtensionOption("ca_cert_file", "fedtest", LogicalType::VARCHAR, Value(""));
}

class CaCertTransport : public FakeHttpUtil {
 public:
  vector<string> ca_files;

  unique_ptr<HTTPParams> InitializeParameters(optional_ptr<FileOpener> opener,
                                              optional_ptr<FileOpenerInfo> info) override {
    Value ca;
    FileOpener::TryGetCurrentSetting(opener, "ca_cert_file", ca);
    ca_files.push_back(ca.ToString());
    return HTTPUtil::InitializeParameters(opener, info);
  }
};

class HttpSecretProxyTransport : public FakeHttpUtil {
 public:
  unique_ptr<HTTPParams> InitializeParameters(optional_ptr<FileOpener> opener,
                                              optional_ptr<FileOpenerInfo> info) override {
    auto params = HTTPUtil::InitializeParameters(opener, info);
    auto context = FileOpener::TryGetClientContext(opener);
    auto match = SecretManager::Get(*context).LookupSecret(CatalogTransaction::GetSystemCatalogTransaction(*context),
                                                           FederationOpenerInfoPath(*info), "http");
    if (match.HasMatch()) {
      Value proxy;
      if (match.GetSecret().Cast<KeyValueSecret>().TryGetValue(Identifier("http_proxy"), proxy) &&
          !proxy.ToString().empty()) {
        auto value = proxy.ToString();
        HTTPUtil::ParseHTTPProxyHost(value, params->http_proxy, params->http_proxy_port);
      }
    }
    return params;
  }
};

class PublishingHttpUtil : public FakeHttpUtil {
 public:
  PublishingHttpUtil(DatabaseInstance& db, shared_ptr<FakeHttpUtil> replacement)
      : db(db), replacement(std::move(replacement)) {}

  string GetName() const override {
    if (!published) {
      published = true;
      DBConfig::GetConfig(db).SetHTTPUtil(replacement);
    }
    return FakeHttpUtil::GetName();
  }

 private:
  DatabaseInstance& db;
  shared_ptr<FakeHttpUtil> replacement;
  mutable bool published = false;
};

string GateError(FedTestDB& t, const string& endpoint = ATHENA_EP, const string& url = ATHENA_URL,
                 FederationAwsService service = FederationAwsService::ATHENA, const string& region = "us-east-1") {
  string error = "<no error>";
  string session_error = "<no error>";
  t.InTransaction([&](ClientContext& context) {
    try {
      FederationRequireSignedTransport(context, endpoint, url, service, region);
    } catch (std::exception& ex) {
      error = ex.what();
    }
    try {
      FederationRequireSignedSession(context, endpoint, url, service, region);
    } catch (std::exception& ex) {
      session_error = ex.what();
    }
  });
  return error == session_error ? error : "the parameter and session forms disagree: " + error + " | " + session_error;
}

}  // namespace

FED_TEST(SignedTransportAcceptsCurlWithDefaults) {
  FedTestDB t;
  CheckEq(GateError(t), "<no error>", "curl backend, no cert settings registered: curl default on");
  CheckEq(GateError(t, "https://glue.eu-west-1.amazonaws.com", "https://glue.eu-west-1.amazonaws.com/",
                    FederationAwsService::GLUE, "eu-west-1"),
          "<no error>", "glue endpoint accepted");
}

FED_TEST(SignedTransportRefusesUnknownBackends) {
  FedTestDB t;
  t.http->name = "SomethingElse";
  auto error = GateError(t);
  Check(Contains(error, "SomethingElse") && Contains(error, "is not a recognised httpfs backend") &&
            Contains(error, "LOAD httpfs"),
        "unknown util name refused: " + error);
  t.http->name = "WasmHTTPUtils";
  Check(Contains(GateError(t), "WasmHTTPUtils"), "the refused name is quoted back");
}

FED_TEST(SignedTransportChecksTheProviderThatOwnsItsParameters) {
  for (bool pooled : {false, true}) {
    for (bool recognized : {false, true}) {
      FedTestDB t;
      auto replacement = make_shared_ptr<FakeHttpUtil>();
      replacement->name = recognized ? "HTTPFS-Curl" : "UnrecognisedHTTP";
      replacement->SetHandler([](const RecordedRequest&) { return FakeResponse::Json("{}"); });
      auto publishing = make_shared_ptr<PublishingHttpUtil>(t.Instance(), replacement);
      DBConfig::GetConfig(t.Instance()).SetHTTPUtil(publishing);
      bool prepared = false;
      t.InTransaction([&](ClientContext& context) {
        auto send = [&] {
          auto transport = pooled ? FederationRequireSignedSession(context, ATHENA_EP, ATHENA_URL,
                                                                   FederationAwsService::ATHENA, "us-east-1")
                                  : FederationRequireSignedTransport(context, ATHENA_EP, ATHENA_URL,
                                                                     FederationAwsService::ATHENA, "us-east-1");
          prepared = true;
          HTTPHeaders headers;
          headers.Insert("Authorization", "synthetic-signature");
          GetRequestInfo request(ATHENA_URL, headers, transport.Parameters(), nullptr, nullptr);
          request.try_request = true;
          Check(transport.Request(request)->Success(), "recognized replacement sends the prepared request");
        };
        if (recognized) {
          CheckNoThrow(send, "recognized provider publication remains supported");
        } else {
          CheckThrows(send, "is not a recognised httpfs backend", "the actual unrecognized provider is refused");
        }
      });
      Check(prepared == recognized, "only recognized provider ownership returns a checked capability");
      Check(replacement->Requests().size() == (recognized ? 1 : 0),
            "only a recognized provider receives signed headers");
    }
  }
}

FED_TEST(SignedTransportRefusesTheBuiltInUtil) {
  FixtureOptions options;
  options.fake_http = false;
  FedTestDB t(options);
  Check(Contains(GateError(t), HTTPUtil::Get(t.Instance()).GetName()) &&
            Contains(GateError(t), "is not a recognised httpfs backend"),
        "DuckDB's built-in client cannot carry a signed request: " + GateError(t));
}

FED_TEST(SignedTransportCurlSettingGoverns) {
  FedTestDB t;
  RegisterCertSettings(t);
  CheckEq(GateError(t), "<no error>", "curl on");
  t.Query("SET enable_curl_server_cert_verification = false");
  auto error = GateError(t);
  Check(Contains(error, "SET enable_curl_server_cert_verification=true"), "curl off refused: " + error);
  t.Query("SET enable_server_cert_verification = true");
  Check(Contains(GateError(t), "enable_curl_server_cert_verification"),
        "the httplib setting does not rescue the curl backend");
}

FED_TEST(SignedTransportHttplibSettingGoverns) {
  FedTestDB t;
  t.http->name = "HTTPFS";
  auto error = GateError(t);
  Check(Contains(error, "SET enable_server_cert_verification=true"),
        "httplib with its setting unregistered falls back to off: " + error);
  RegisterCertSettings(t);
  Check(Contains(GateError(t), "enable_server_cert_verification"), "httplib default off refused");
  t.Query("SET enable_server_cert_verification = true");
  CheckEq(GateError(t), "<no error>", "httplib on accepted");
  t.Query("SET enable_curl_server_cert_verification = false");
  CheckEq(GateError(t), "<no error>", "the curl setting is ignored on httplib");
}

FED_TEST(SignedTransportHttpSecretVerifySslFalseRefused) {
  FedTestDB t;
  t.Query(string("CREATE SECRET insecure (TYPE http, VERIFY_SSL false, SCOPE '") + ATHENA_EP + "')");
  auto error = GateError(t);
  Check(Contains(error, "http secret 'insecure' sets verify_ssl=false") && Contains(error, "VERIFY_SSL true"),
        "a matching http secret with verify_ssl false is refused: " + error);
}

FED_TEST(SignedTransportHttpSecretScopedElsewhereIgnored) {
  FedTestDB t;
  t.Query("CREATE SECRET other (TYPE http, VERIFY_SSL false, SCOPE 'https://glue.us-east-1.amazonaws.com')");
  CheckEq(GateError(t), "<no error>", "an http secret for another URL does not apply");
  Check(Contains(GateError(t, "https://glue.us-east-1.amazonaws.com", "https://glue.us-east-1.amazonaws.com/",
                           FederationAwsService::GLUE),
                 "http secret 'other'"),
        "it does apply to the URL it is scoped to");
}

FED_TEST(SignedTransportHttpSecretVerifySslTrueOverrides) {
  FedTestDB t;
  RegisterCertSettings(t);
  t.Query("SET enable_curl_server_cert_verification = false");
  t.Query(string("CREATE SECRET secure (TYPE http, VERIFY_SSL true, SCOPE '") + ATHENA_EP + "')");
  CheckEq(GateError(t), "<no error>", "verify_ssl true beats the backend setting being off");
}

FED_TEST(SignedTransportHttpSecretWithoutVerifySslDefersToBackend) {
  FedTestDB t;
  RegisterCertSettings(t);
  t.Query(string("CREATE SECRET bearer (TYPE http, BEARER_TOKEN 'x', SCOPE '") + ATHENA_EP + "')");
  CheckEq(GateError(t), "<no error>", "no verify_ssl key: the backend setting (on) governs");
  t.Query("SET enable_curl_server_cert_verification = false");
  Check(Contains(GateError(t), "enable_curl_server_cert_verification"),
        "no verify_ssl key: the backend setting (off) governs");
}

FED_TEST(SignedTransportEscapeSetRefusedUnderLockedConfiguration) {
  FedTestDB t;
  t.Query("SET lock_configuration = true");
  auto error = t.QueryError("SET athena_allow_unlisted_endpoint = true");
  Check(!error.empty() && Contains(StringUtil::Lower(error), "lock"),
        "a locked configuration refuses the escape SET: " + error);
}

#if !defined(NDEBUG)
FED_TEST(SignedTransportEscapeSettingPermitsUnlistedEndpoints) {
  FedTestDB t;
  RegisterCertSettings(t);
  const string unlisted = "https://athena-escape-unit-test.us-east-1.example";
  auto error = GateError(t, unlisted, unlisted + "/");
  Check(Contains(error, "is not allowed"), "default-off: an unlisted endpoint is refused: " + error);
  t.Query("SET athena_allow_unlisted_endpoint = true");
  t.Query("SET enable_logging = true");
  t.Query("SET logging_level = 'debug'");
  CheckEq(GateError(t, unlisted, unlisted + "/"), "<no error>", "escape on: the unlisted endpoint is permitted");
  CheckEq(GateError(t, unlisted, unlisted + "/"), "<no error>", "escape on: a repeat is permitted too");
  t.Query("SET enable_logging = false");
  auto rows = t.Rows(
      "SELECT message FROM duckdb_logs WHERE type = 'athena' AND message LIKE "
      "'%endpoint allowlist bypass%' ORDER BY timestamp");
  Check(rows.size() == 4, "every bypassed call of both forms logs, got " + std::to_string(rows.size()));
  for (auto& row : rows) {
    Check(Contains(row, unlisted) && Contains(row, "TEST-ONLY"), "the trace names the endpoint: " + row);
  }
  t.Query("RESET athena_allow_unlisted_endpoint");
  Check(Contains(GateError(t, unlisted, unlisted + "/"), "is not allowed"), "RESET restores the refusal");
  t.Query("SET athena_allow_unlisted_endpoint = true");
  t.Query("SET enable_curl_server_cert_verification = false");
  Check(Contains(GateError(t, unlisted, unlisted + "/"), "enable_curl_server_cert_verification"),
        "escape on: TLS verification off is still refused");
}

FED_TEST(SignedTransportEscapeWarnsOnStderrOncePerEndpoint) {
  FedTestDB t;
  const string unlisted = "https://athena-escape-stderr-test.us-east-1.example";
  t.Query("SET athena_allow_unlisted_endpoint = true");
  StderrCapture capture;
  if (!capture.Start()) {
    std::fprintf(stdout, "SKIP: SignedTransportEscapeWarnsOnStderrOncePerEndpoint - stderr capture could not start\n");
    return;
  }
  string first = GateError(t, unlisted, unlisted + "/");
  string second = GateError(t, unlisted, unlisted + "/");
  string captured = capture.Stop();
  CheckEq(first, "<no error>", "first bypassed call permitted");
  CheckEq(second, "<no error>", "second bypassed call permitted");
  auto first_pos = captured.find("TEST-ONLY BYPASS ACTIVE");
  Check(first_pos != string::npos, "the stderr announcement is printed: " + captured);
  Check(Contains(captured, unlisted), "the announcement names the endpoint");
  Check(Contains(captured, "athena_allow_unlisted_endpoint"), "the announcement names the setting");
  Check(captured.find("TEST-ONLY BYPASS ACTIVE", first_pos + 1) == string::npos,
        "the announcement prints once per endpoint");
}
#else
FED_TEST(SignedTransportReleaseBuildRefusesTheEscape) {
  FedTestDB t;
  const string escape = string("SET ") + FederationSettingName::ALLOW_UNLISTED_ENDPOINT + " = true";
  Check(Contains(t.QueryError(escape), "unrecognized configuration parameter"),
        "the escape is not a setting of the release artifact");
  DBConfig::GetConfig(t.Instance())
      .AddExtensionOption(FederationSettingName::ALLOW_UNLISTED_ENDPOINT, "fedtest", LogicalType::BOOLEAN,
                          Value::BOOLEAN(false));
  t.Query(escape);
  const string unlisted = "https://athena-escape-unit-test.us-east-1.example";
  Check(Contains(GateError(t, unlisted, unlisted + "/"), "is not allowed"),
        "an unlisted https host is refused even with a same-named option set to true");
  const string plain = "http://127.0.0.1:19000";
  Check(Contains(GateError(t, plain, plain + "/"), "the scheme must be https"),
        "a plain http endpoint is refused even with a same-named option set to true");
  Check(!Contains(GateError(t, string(ATHENA_EP) + "/stage", ATHENA_URL), "does not lift"),
        "a refusal the escape could not have lifted carries no escape wording, so the gate never saw true");
}
#endif

FED_TEST(SignedTransportRefusesOffAllowlistEndpoints) {
  FedTestDB t;
  auto error = GateError(t, "https://attacker.example", "https://attacker.example/");
  Check(Contains(error, "Athena request: endpoint 'https://attacker.example' is not allowed"),
        "allowlist refusal is reported with the prefix: " + error);
  error = GateError(t, "https://glue.us-east-1.amazonaws.com", "https://glue.us-east-1.amazonaws.com/",
                    FederationAwsService::GLUE, "us-west-2");
  Check(Contains(error, "the athena_glue_endpoint setting"), "glue refusal names its setting: " + error);
}

FED_TEST(SignedTransportAcceptsCaCertFileSetting) {
  for (const string backend : {"HTTPFS-Curl", "HTTPFS"}) {
    FedTestDB t;
    RegisterCertSettings(t);
    RegisterCaCertFileSetting(t);
    t.Query("SET enable_server_cert_verification = true");
    auto http = make_shared_ptr<CaCertTransport>();
    http->name = backend;
    DBConfig::GetConfig(t.Instance()).SetHTTPUtil(http);
    CheckEq(GateError(t), "<no error>", "ca_cert_file at its empty default is accepted");
    t.Query("SET ca_cert_file = '/nonexistent/fedtest/private-ca.pem'");
    http->ca_files.clear();
    CheckEq(GateError(t), "<no error>", "a customer CA bundle is accepted with verification on");
    CheckEq(GateError(t, GLUE_EP, GLUE_URL, FederationAwsService::GLUE), "<no error>",
            "the Glue path accepts the bundle");
    Check(http->ca_files.size() == 4, "parameter and session forms initialize both services");
    for (const auto& ca : http->ca_files) {
      CheckEq(ca, "/nonexistent/fedtest/private-ca.pem", "the provider receives the customer's CA bundle");
    }
    t.Query("RESET ca_cert_file");
    CheckEq(GateError(t), "<no error>", "RESET restores the default trust store");
  }
}

FED_TEST(SignedTransportAcceptsGlobalCaCertFileOnTheS3Path) {
  FedTestDB t;
  RegisterCaCertFileSetting(t);
  CheckEq(GateError(t, S3_EP, S3_URL, FederationAwsService::S3), "<no error>", "the S3 result path at the defaults");
  t.Query("SET GLOBAL ca_cert_file = '/nonexistent/fedtest/private-ca.pem'");
  CheckEq(GateError(t, S3_EP, S3_URL, FederationAwsService::S3), "<no error>",
          "a global ca_cert_file is accepted on the S3 result path");
}

FED_TEST(SignedTransportPassesHostCaCertFileToTheProvider) {
  FedTestDB t;
  RegisterCaCertFileSetting(t);
  auto http = make_shared_ptr<CaCertTransport>();
  auto& config = DBConfig::GetConfig(t.Instance());
  config.SetHTTPUtil(http);
  config.SetOptionByName("ca_cert_file", Value());
  CheckEq(GateError(t), "<no error>", "the provider owns validation of the CA path");
  Check(http->ca_files.size() == 2, "both parameter forms receive the host setting");
  for (const auto& ca : http->ca_files) {
    CheckEq(ca, "NULL", "the host-supplied value keeps its HTTP parameter conversion");
  }
  config.SetOptionByName("ca_cert_file", Value(""));
  CheckEq(GateError(t), "<no error>", "an empty host-supplied CA value restores the default trust store");
}

FED_TEST(SignedTransportAcceptsCaBundleEnvironmentVariables) {
  for (const string backend : {"HTTPFS-Curl", "HTTPFS"}) {
    FedTestDB t;
    RegisterCertSettings(t);
    RegisterCaCertFileSetting(t);
    t.http->name = backend;
    t.Query("SET enable_server_cert_verification = true");
    for (bool setting : {false, true}) {
      t.Query(setting ? "SET ca_cert_file = '/nonexistent/fedtest/private-ca.pem'" : "RESET ca_cert_file");
      for (const char* name : {"CURL_CA_BUNDLE", "SSL_CERT_FILE", "SSL_CERT_DIR"}) {
        ScopedEnv set(name, "/nonexistent/fedtest/ca");
        CheckEq(GateError(t), "<no error>", string(name) + " is accepted with verification on");
      }
      ScopedEnv curl("CURL_CA_BUNDLE", "/nonexistent/fedtest/ca.pem");
      ScopedEnv file("SSL_CERT_FILE", "/nonexistent/fedtest/ca.pem");
      ScopedEnv dir("SSL_CERT_DIR", "/nonexistent/fedtest/certs");
      CheckEq(GateError(t), "<no error>", "combined CA inputs are accepted with verification on");
    }
    ScopedEnv empty("SSL_CERT_FILE", "");
    CheckEq(GateError(t), "<no error>", "an empty CA-bundle variable is accepted");
  }
}

FED_TEST(SignedTransportCaBundleKeepsVerificationAndProxyRefusals) {
  for (const string backend : {"HTTPFS-Curl", "HTTPFS"}) {
    FedTestDB t;
    RegisterCertSettings(t);
    RegisterCaCertFileSetting(t);
    t.http->name = backend;
    t.Query("SET enable_server_cert_verification = true");
    t.Query("SET ca_cert_file = '/nonexistent/fedtest/private-ca.pem'");
    ScopedEnv file("SSL_CERT_FILE", "/nonexistent/fedtest/ca.pem");
    t.Query(string("CREATE SECRET insecure (TYPE http, VERIFY_SSL false, SCOPE '") + ATHENA_EP + "')");
    Check(Contains(GateError(t), "http secret 'insecure' sets verify_ssl=false"),
          "a customer bundle cannot lift the secret verification refusal");
    t.Query("DROP SECRET insecure");
    t.Query("SET http_proxy = 'proxy.fedtest.example:8080'");
    Check(Contains(GateError(t), "http_proxy redirects it to a client-chosen proxy"),
          "a customer bundle cannot lift the client proxy refusal");
    t.Query("RESET http_proxy");
    t.Query(string("CREATE SECRET routed (TYPE http, HTTP_PROXY 'proxy.fedtest.example:8080', SCOPE '") + ATHENA_EP +
            "')");
    Check(Contains(GateError(t), "http secret 'routed' sets an http_proxy"),
          "a customer bundle cannot lift the secret proxy refusal");
    Check(t.http->Requests().empty(), "forbidden transports send no requests");
  }
}

FED_TEST(SignedTransportRefusesSqlProxy) {
  FedTestDB t;
  t.Query("SET http_proxy = 'proxy.fedtest.example:8080'");
  auto error = GateError(t);
  Check(Contains(error, "http_proxy redirects it to a client-chosen proxy") && Contains(error, "RESET http_proxy"),
        "a SQL-set proxy is refused: " + error);
  Check(Contains(GateError(t, GLUE_EP, GLUE_URL, FederationAwsService::GLUE), "http_proxy"),
        "the glue path shares the refusal");
  t.Query("RESET http_proxy");
  CheckEq(GateError(t), "<no error>", "RESET with no HTTP_PROXY in the environment restores the direct route");
  ScopedEnv operator_proxy("HTTP_PROXY", "proxy.fedtest.example:8080");
  t.Query("RESET http_proxy");
  CheckEq(GateError(t), "<no error>", "the operator's HTTP_PROXY environment default is not an override");
  t.Query("SET http_proxy = 'proxy.fedtest.example:8080'");
  CheckEq(GateError(t), "<no error>", "a SET equal to the environment default is not an override");
  t.Query("SET http_proxy = 'http://proxy.fedtest.example:8080'");
  CheckEq(GateError(t), "<no error>", "a scheme-spelled SET naming the same proxy and port is not an override");
  t.Query("SET http_proxy = 'PROXY.fedtest.example:8080'");
  CheckEq(GateError(t), "<no error>", "the host comparison ignores case");
  t.Query("SET http_proxy = 'proxy.fedtest.example'");
  Check(Contains(GateError(t), "http_proxy"), "a SET naming the same host on another port is refused");
  t.Query("SET http_proxy = 'other.fedtest.example:8080'");
  Check(Contains(GateError(t), "http_proxy"), "a SET differing from the environment default is refused");
  t.Query("SET http_proxy = 'not a proxy'");
  Check(Contains(GateError(t), "http_proxy"), "an unparsable SET is refused as a client value");
  ScopedEnv odd_default("HTTP_PROXY", "http://user:secret@proxy.fedtest.example:8080");
  t.Query("RESET http_proxy");
  Check(Contains(GateError(t), "Failed to parse http_proxy"),
        "an operator default DuckDB cannot parse fails while preparing the approved parameters");
}

FED_TEST(SignedTransportRefusesSecretProxy) {
  FedTestDB t;
  DBConfig::GetConfig(t.Instance()).SetHTTPUtil(make_shared_ptr<HttpSecretProxyTransport>());
  t.Query(string("CREATE SECRET routed (TYPE http, HTTP_PROXY 'proxy.fedtest.example:8080', SCOPE '") + ATHENA_EP +
          "')");
  auto error = GateError(t);
  Check(Contains(error, "http secret 'routed' sets an http_proxy") && Contains(error, "without an http_proxy key"),
        "a matching http secret's proxy is refused: " + error);
  Check(!Contains(error, "RESET"), "the secret-sourced refusal does not advise a RESET of the setting");
  CheckEq(GateError(t, GLUE_EP, GLUE_URL, FederationAwsService::GLUE), "<no error>",
          "a secret scoped elsewhere does not apply");
  t.Query("DROP SECRET routed");
  t.Query(string("CREATE SECRET direct (TYPE http, HTTP_PROXY '', SCOPE '") + ATHENA_EP + "')");
  CheckEq(GateError(t), "<no error>", "an empty http_proxy key is not an override");
  t.Query("DROP SECRET direct");
  t.Query(string("CREATE SECRET null_proxy (TYPE http, HTTP_PROXY NULL, SCOPE '") + ATHENA_EP + "')");
  Check(Contains(GateError(t), "http secret 'null_proxy' sets an http_proxy"),
        "a NULL http_proxy key, which httpfs sends to the host named NULL, is refused");
  t.Query("DROP SECRET null_proxy");
  ScopedEnv operator_proxy("HTTP_PROXY", "proxy.fedtest.example:8080");
  t.Query(string("CREATE SECRET same (TYPE http, HTTP_PROXY 'http://proxy.fedtest.example:8080', SCOPE '") + ATHENA_EP +
          "')");
  CheckEq(GateError(t), "<no error>", "a secret naming the operator's HTTP_PROXY proxy is not an override");
  t.Query("SET http_proxy = 'other.fedtest.example:8080'");
  CheckEq(GateError(t), "<no error>", "that secret sets the proxy destination, so a differing SET is not consulted");
  t.Query("DROP SECRET same");
  Check(Contains(GateError(t), "http_proxy redirects it"), "without the secret the differing SET is refused");
  t.Query(string("CREATE SECRET routed2 (TYPE http, HTTP_PROXY 'third.fedtest.example:8080', SCOPE '") + ATHENA_EP +
          "')");
  Check(Contains(GateError(t), "http secret 'routed2'"),
        "with a secret and a SET both overriding, the secret is named");
}

FED_TEST(SignedTransportAcceptsLowercaseProxyEnvironmentSecret) {
  FedTestDB t;
  ScopedEnv operator_proxy("http_proxy", "lower.fedtest.example:8080");
  t.Query(string("CREATE SECRET operator_proxy (TYPE http, PROVIDER env, SCOPE '") + ATHENA_EP + "')");
  Check(Contains(t.Scalar("SELECT secret_string FROM duckdb_secrets() WHERE name = 'operator_proxy'"),
                 "lower.fedtest.example:8080"),
        "the real environment provider stores the lowercase proxy");
  CheckEq(GateError(t), "<no error>", "the lowercase operator proxy supplied by the env provider is accepted");
  t.Query("DROP SECRET operator_proxy");
  t.Query("SET http_proxy = 'http://LOWER.fedtest.example:8080'");
  CheckEq(GateError(t), "<no error>", "SQL may select the same operator proxy destination");
  t.Query("SET http_proxy = 'lower.fedtest.example:8081'");
  Check(Contains(GateError(t), "http_proxy"), "a different port is still client chosen");
  t.Query(
      string("CREATE SECRET overridden (TYPE http, PROVIDER env, HTTP_PROXY 'other.fedtest.example:8080', SCOPE '") +
      ATHENA_EP + "')");
  Check(Contains(GateError(t), "http secret 'overridden'"),
        "an explicit client override is refused even with the env provider");
}

FED_TEST(SignedTransportEnvironmentSecretFallsBackToUppercaseProxy) {
  FedTestDB t;
  ScopedEnv operator_proxy("HTTP_PROXY", "upper.fedtest.example:8080");
  t.Query("RESET http_proxy");
  CheckEq(GateError(t), "<no error>", "the core setting accepts the uppercase operator proxy");
  t.Query(string("CREATE SECRET operator_proxy (TYPE http, PROVIDER env, SCOPE '") + ATHENA_EP + "')");
  CheckEq(GateError(t), "<no error>", "the env provider accepts the uppercase fallback");
}

#ifndef _WIN32
FED_TEST(SignedTransportAcceptsBothOperatorProxyDestinations) {
  FedTestDB t;
  ScopedEnv upper_proxy("HTTP_PROXY", "upper.fedtest.example:8080");
  ScopedEnv lower_proxy("http_proxy", "lower.fedtest.example:8081");
  t.Query("RESET http_proxy");
  CheckEq(t.Scalar("SELECT current_setting('http_proxy')"), "upper.fedtest.example:8080",
          "the core setting selects uppercase when both variables are present");
  CheckEq(GateError(t), "<no error>", "the core uppercase route remains accepted");
  t.Query(string("CREATE SECRET operator_proxy (TYPE http, PROVIDER env, SCOPE '") + ATHENA_EP + "')");
  Check(Contains(t.Scalar("SELECT secret_string FROM duckdb_secrets() WHERE name = 'operator_proxy'"),
                 "lower.fedtest.example:8081"),
        "the env provider selects lowercase when both variables are present");
  CheckEq(GateError(t), "<no error>", "the env provider's lowercase route is also accepted");
  t.Query("DROP SECRET operator_proxy");
  t.Query(string("CREATE SECRET explicit_proxy (TYPE http, HTTP_PROXY 'upper.fedtest.example:8080', SCOPE '") +
          ATHENA_EP + "')");
  CheckEq(GateError(t), "<no error>", "an explicit secret can still select the uppercase operator destination");
  t.Query("DROP SECRET explicit_proxy");
  t.Query("SET http_proxy = 'other.fedtest.example:8080'");
  Check(Contains(GateError(t), "http_proxy"), "a destination matching neither operator variable is refused");
}

FED_TEST(SignedTransportEmptyLowercaseEnvironmentSecretDefersToSetting) {
  FedTestDB t;
  ScopedEnv upper_proxy("HTTP_PROXY", "upper.fedtest.example:8080");
  ScopedEnv lower_proxy("http_proxy", "");
  t.Query("RESET http_proxy");
  t.Query(string("CREATE SECRET operator_proxy (TYPE http, PROVIDER env, SCOPE '") + ATHENA_EP + "')");
  Check(!Contains(t.Scalar("SELECT secret_string FROM duckdb_secrets() WHERE name = 'operator_proxy'"),
                  "upper.fedtest.example"),
        "an empty lowercase variable suppresses the env provider's uppercase fallback");
  CheckEq(GateError(t), "<no error>", "the empty secret proxy falls through to the uppercase core setting");
  t.Query("SET http_proxy = 'other.fedtest.example:8080'");
  Check(Contains(GateError(t), "http_proxy redirects it"),
        "an empty env-secret proxy does not mask a client-chosen setting");
}
#endif

FED_TEST(TransportRefusesASpentSession) {
  FedTestDB t;
  t.http->SetHandler([](const RecordedRequest&) { return FakeResponse::Json("{}"); });
  auto spent = UnpinnedSession(t.Context(), ATHENA_URL);
  auto live = std::move(spent);
  CheckThrows(
      [&] { FederationHttpGet(t.Context(), ATHENA_URL, {}, FederationTransportRetries::DUCKDB, std::move(spent)); },
      "invalid HTTP transport session", "a GET on a spent session is refused");
  CheckThrows(
      [&] {
        FederationHttpPost(t.Context(), ATHENA_URL, "{}", "application/json", {}, FederationTransportRetries::DUCKDB,
                           std::move(spent));
      },
      "invalid HTTP transport session", "a POST on a spent session is refused");
  Check(t.http->Requests().empty(), "nothing is sent on a spent session");
  auto result = FederationHttpGet(t.Context(), ATHENA_URL, {}, FederationTransportRetries::DUCKDB, std::move(live));
  Check(result.status == 200, "a GET on a live session still sends");
}

FED_TEST(SignedTransportRefusesAnEndpointRequestMismatch) {
  FedTestDB t;
  for (const auto& url :
       {"http://unlisted.example/", "https://athena.eu-west-1.amazonaws.com/",
        "https://athena.us-east-1.amazonaws.com:444/", "https://athena.us-east-1.amazonaws.com.evil.example/",
        "https://athena.us-east-1.amazonaws.com@unlisted.example/"}) {
    Check(Contains(GateError(t, ATHENA_EP, url), "configured endpoint"),
          string("both preparation forms reject a different origin: ") + url);
  }
  CheckEq(GateError(t, ATHENA_EP, string(ATHENA_EP) + "/query-executions/synthetic/result-stream"), "<no error>",
          "a path on the configured origin remains valid");
  CheckEq(GateError(t, GLUE_EP, GLUE_URL, FederationAwsService::GLUE), "<no error>",
          "a matching Glue destination remains valid");
  CheckEq(GateError(t, S3_EP, S3_URL, FederationAwsService::S3), "<no error>", "an S3 object path remains valid");
  Check(t.http->Requests().empty(), "preparation never dispatches a request");
}

FED_TEST(SignedSessionRefusesRetargetedRequests) {
  FedTestDB t;
  t.http->SetHandler([](const RecordedRequest&) { return FakeResponse::Json("{}"); });
  t.InTransaction([&](ClientContext& context) {
    for (const auto& url : {"http://unlisted.example/", "https://athena.eu-west-1.amazonaws.com/",
                            "https://athena.us-east-1.amazonaws.com/other"}) {
      auto get =
          FederationRequireSignedSession(context, ATHENA_EP, ATHENA_URL, FederationAwsService::ATHENA, "us-east-1");
      const vector<pair<string, string>> headers = {{"Authorization", "synthetic-signature"},
                                                    {"X-Amz-Security-Token", "synthetic-session-token"}};
      auto answer = FederationHttpGet(context, url, headers, FederationTransportRetries::NONE, std::move(get));
      Check(!answer.HasAnswer() && Contains(answer.request_error, "prepared request"),
            string("GET refuses a changed destination: ") + url);
      auto post =
          FederationRequireSignedSession(context, ATHENA_EP, ATHENA_URL, FederationAwsService::ATHENA, "us-east-1");
      answer = FederationHttpPost(context, url, "{}", "application/json", headers, FederationTransportRetries::DUCKDB,
                                  std::move(post));
      Check(!answer.HasAnswer() && Contains(answer.request_error, "prepared request"),
            string("POST refuses a changed destination: ") + url);
    }
    Check(t.http->Requests().empty(), "a retargeted session never gives signed headers to the provider");
    auto valid =
        FederationRequireSignedSession(context, ATHENA_EP, ATHENA_URL, FederationAwsService::ATHENA, "us-east-1");
    Check(FederationHttpPost(context, ATHENA_URL, "{}", "application/json", {}, FederationTransportRetries::DUCKDB,
                             std::move(valid))
                  .status == 200,
          "the prepared destination still sends");
  });
}

FED_TEST(SignedStreamRefusesARetargetedRequest) {
  FedTestDB t;
  t.http->SetHandler([](const RecordedRequest&) { return FakeResponse::Json("{}"); });
  FederationSignedGetRequest request;
  t.InTransaction([&](ClientContext& context) {
    request.params = make_uniq<FederationHttpTransport>(
        FederationRequireSignedTransport(context, ATHENA_EP, ATHENA_URL, FederationAwsService::ATHENA, "us-east-1"));
  });
  request.url = "http://unlisted.example/";
  request.headers = {{"Authorization", "synthetic-signature"}, {"X-Amz-Security-Token", "synthetic-session-token"}};
  request.label = "synthetic result";
  FederationHttpStream stream(t.Context(), std::move(request), 1024);
  CheckThrows(
      [&] {
        stream.Start();
        char data[8];
        while (stream.Read(data, sizeof(data))) {
        }
        stream.VerifyComplete();
      },
      "prepared request", "a signed stream refuses a URL different from the one checked at preparation");
  Check(t.http->Requests().empty(), "a retargeted stream never sends its signed headers");
}

FED_TEST(SignedTransportBindsEveryDirectSendToItsPreparedRequest) {
  FedTestDB t;
  t.http->SetHandler([](const RecordedRequest&) { return FakeResponse::Json("{}"); });
  t.InTransaction([&](ClientContext& context) {
    auto direct =
        FederationRequireSignedTransport(context, ATHENA_EP, ATHENA_URL, FederationAwsService::ATHENA, "us-east-1");
    auto pooled =
        FederationRequireSignedSession(context, ATHENA_EP, ATHENA_URL, FederationAwsService::ATHENA, "us-east-1");
    for (auto transport : {&direct, &pooled}) {
      HTTPHeaders headers;
      headers.Insert("Authorization", "synthetic-signature");
      GetRequestInfo initial(ATHENA_URL, headers, transport->Parameters(), nullptr, nullptr);
      Check(transport->Request(initial)->status == HTTPStatusCode::OK_200, "the initial request sends");
      const auto before = t.http->Requests().size();
      for (const string changed : {"url", "origin", "path", "parameters"}) {
        auto other = UnpinnedParams(context, ATHENA_URL);
        GetRequestInfo request(ATHENA_URL, headers,
                               changed == "parameters" ? other->Parameters() : transport->Parameters(), nullptr,
                               nullptr);
        if (changed == "url") {
          request.url = "http://unlisted.example/";
        } else if (changed == "origin") {
          request.proto_host_port = "http://unlisted.example";
        } else if (changed == "path") {
          request.path = "/other";
        }
        CheckThrows([&] { transport->Request(request); }, "prepared request",
                    "a repeated send cannot replace its " + changed);
      }
      Check(t.http->Requests().size() == before, "no changed request reaches the provider");
      headers.Insert("Range", "bytes=1-");
      GetRequestInfo resumed(ATHENA_URL, headers, transport->Parameters(), nullptr, nullptr);
      Check(transport->Request(resumed)->status == HTTPStatusCode::OK_200, "a range request to the prepared URL sends");
      CheckEq(t.http->Requests().back().Header("Range"), "bytes=1-", "the resumed request keeps its range");
    }
  });
}

FED_TEST(SignedTransportDirectSendsKeepRedirectsAndProviderLoggingDisabled) {
  FedTestDB t;
  t.http->SetHandler([](const RecordedRequest& request) {
    auto response = FakeResponse::Json("{}", request.url == ATHENA_URL ? 307 : 200);
    if (request.url == ATHENA_URL) {
      response.SetHeader("Location", "https://unlisted.example/result");
    }
    return response;
  });
  t.InTransaction([&](ClientContext& context) {
    auto direct =
        FederationRequireSignedTransport(context, ATHENA_EP, ATHENA_URL, FederationAwsService::ATHENA, "us-east-1");
    auto pooled =
        FederationRequireSignedSession(context, ATHENA_EP, ATHENA_URL, FederationAwsService::ATHENA, "us-east-1");
    auto native = HTTPUtil::Get(t.Instance()).InitializeParameters(context, ATHENA_URL);
    Check(native->logger != nullptr, "the provider can supply a native request logger");
    for (auto transport : {&direct, &pooled}) {
      for (bool change_policy : {false, true}) {
        if (change_policy) {
          transport->Parameters().follow_location = true;
          transport->Parameters().logger = native->logger;
        }
        const auto before = t.http->Requests().size();
        HTTPHeaders headers;
        headers.Insert("Authorization", "synthetic-signature");
        headers.Insert("X-Amz-Security-Token", "synthetic-session-token");
        GetRequestInfo request(ATHENA_URL, headers, transport->Parameters(), nullptr, nullptr);
        request.try_request = true;
        Check(static_cast<int>(transport->Request(request)->status) == 307, "a direct send returns the redirect");
        const auto sent = t.http->Requests();
        Check(sent.size() == before + 1 && sent.back().url == ATHENA_URL,
              "a repeated direct send never follows a redirect with signed headers");
        Check(!sent.back().has_logger, "a repeated direct send keeps signed headers out of provider logging");
      }
    }
  });
}
