// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <cstdio>
#include <string>
#include <vector>

#include "aws/endpoint_validation.hpp"
#include "aws/result_output.hpp"
#include "transport/arrow_ipc/schema_cache_key.hpp"
#include "transport/arrow_ipc/schema_compare.hpp"

namespace {

int g_failures = 0;
int g_checks = 0;

void Check(bool condition, const std::string& what) {
  g_checks++;
  if (!condition) {
    g_failures++;
    std::fprintf(stderr, "FAIL: %s\n", what.c_str());
  }
}

duckdb::FederationArrowField Field(int depth, const std::string& format, int n_children = 0,
                                   bool has_dictionary = false) {
  duckdb::FederationArrowField f;
  f.depth = depth;
  f.kind = duckdb::FederationArrowFieldKind::CHILD;
  f.format = format;
  f.n_children = n_children;
  f.has_dictionary = has_dictionary;
  return f;
}

duckdb::FederationArrowField DictValue(int depth, const std::string& format, int n_children = 0,
                                       bool has_dictionary = false) {
  duckdb::FederationArrowField f;
  f.depth = depth;
  f.kind = duckdb::FederationArrowFieldKind::DICTIONARY_VALUE;
  f.format = format;
  f.n_children = n_children;
  f.has_dictionary = has_dictionary;
  return f;
}

void TestCachedSchemaGuard() {
  using duckdb::FederationArrowFieldsMatch;
  using duckdb::FederationCachedSchemaStillMatches;
  using Col = std::vector<duckdb::FederationArrowField>;
  std::string reason;

  const Col int32_col = {Field(0, "i")};
  const Col int64_col = {Field(0, "l")};
  const Col string_col = {Field(0, "u")};
  const Col struct_int32 = {Field(0, "+s", 1), Field(1, "i")};
  const Col struct_int64 = {Field(0, "+s", 1), Field(1, "l")};
  const Col struct_two = {Field(0, "+s", 2), Field(1, "i"), Field(1, "u")};
  const Col list_int32 = {Field(0, "+l", 1), Field(1, "i")};
  const Col list_string = {Field(0, "+l", 1), Field(1, "u")};
  const Col map_val_int32 = {Field(0, "+m", 1), Field(1, "+s", 2), Field(2, "u"), Field(2, "i")};
  const Col map_val_int64 = {Field(0, "+m", 1), Field(1, "+s", 2), Field(2, "u"), Field(2, "l")};

  const Col dict_vals_string = {Field(0, "c", 0, true), DictValue(1, "u")};
  const Col dict_vals_int64 = {Field(0, "c", 0, true), DictValue(1, "l")};
  const Col dict_struct_int32 = {Field(0, "c", 0, true), DictValue(1, "+s", 1), Field(2, "i")};
  const Col dict_struct_int64 = {Field(0, "c", 0, true), DictValue(1, "+s", 1), Field(2, "l")};
  const Col dict_list_utf8 = {Field(0, "c", 0, true), DictValue(1, "+l", 1), Field(2, "u")};
  const Col dict_list_int32 = {Field(0, "c", 0, true), DictValue(1, "+l", 1), Field(2, "i")};

  Check(FederationCachedSchemaStillMatches({int32_col, string_col, struct_int32}, {int32_col, string_col, struct_int32},
                                           {"a", "b", "c"}, reason),
        "identical cached schema accepted");

  reason.clear();
  Check(!FederationCachedSchemaStillMatches({int32_col}, {int64_col}, {"amount"}, reason),
        "int32->int64 retype refused");
  Check(reason.find("'l'") != std::string::npos && reason.find("'i'") != std::string::npos,
        "retype reason names both encodings");

  reason.clear();
  Check(!FederationCachedSchemaStillMatches({int32_col}, {string_col}, {"id"}, reason), "int->string retype refused");

  Col uuid_text = string_col;
  uuid_text[0].type_details = "UUID";
  Col varchar_text = string_col;
  varchar_text[0].type_details = "VARCHAR";
  reason.clear();
  Check(!FederationCachedSchemaStillMatches({uuid_text}, {varchar_text}, {"u"}, reason),
        "respelled text column refused");
  Check(reason.find("'UUID'") != std::string::npos && reason.find("'VARCHAR'") != std::string::npos,
        "respelling reason names both spellings");

  reason.clear();
  Check(!FederationCachedSchemaStillMatches({struct_int32}, {struct_int64}, {"s"}, reason),
        "nested struct child retype refused");
  Check(reason.find("nested") != std::string::npos, "nested-struct reason flags a nested field");

  reason.clear();
  Check(!FederationCachedSchemaStillMatches({list_int32}, {list_string}, {"xs"}, reason),
        "list element retype refused");

  reason.clear();
  Check(!FederationCachedSchemaStillMatches({map_val_int32}, {map_val_int64}, {"m"}, reason),
        "map value retype refused");

  reason.clear();
  Check(!FederationCachedSchemaStillMatches({dict_vals_string}, {dict_vals_int64}, {"d"}, reason),
        "dictionary value retype refused");

  reason.clear();
  Check(!FederationCachedSchemaStillMatches({dict_struct_int32}, {dict_struct_int64}, {"d"}, reason),
        "dictionary struct-value retype refused");
  Check(reason.find("nested") != std::string::npos, "dictionary struct-value reason flags a nested field");

  reason.clear();
  Check(!FederationCachedSchemaStillMatches({dict_list_utf8}, {dict_list_int32}, {"d"}, reason),
        "dictionary list-value retype refused");

  reason.clear();
  Check(FederationCachedSchemaStillMatches({dict_struct_int32}, {dict_struct_int32}, {"d"}, reason),
        "identical nested dictionary accepted");

  reason.clear();
  Check(!FederationCachedSchemaStillMatches({struct_int32}, {struct_two}, {"s"}, reason),
        "struct child-count change refused");

  reason.clear();
  Check(FederationCachedSchemaStillMatches({struct_int32, list_int32, map_val_int32, dict_vals_string},
                                           {struct_int32, list_int32, map_val_int32, dict_vals_string},
                                           {"s", "xs", "m", "d"}, reason),
        "identical nested schema accepted");

  reason.clear();
  Check(!FederationCachedSchemaStillMatches({int32_col, string_col}, {int32_col}, {"a"}, reason),
        "arity shrink refused");
  reason.clear();
  Check(!FederationCachedSchemaStillMatches({int32_col}, {int32_col, string_col}, {"a", "b"}, reason),
        "arity grow refused");

  reason.clear();
  Check(FederationCachedSchemaStillMatches({}, {}, {}, reason), "zero-column schemas match");

  std::string diff;
  Check(FederationArrowFieldsMatch(struct_int32, struct_int32, diff), "field compare: identical struct matches");
  diff.clear();
  Check(!FederationArrowFieldsMatch(struct_int32, struct_int64, diff), "field compare: nested struct retype caught");

  diff.clear();
  Check(!FederationArrowFieldsMatch({Field(0, "c", 0, true), DictValue(1, "i")},
                                    {Field(0, "c", 0, true), Field(1, "i")}, diff),
        "field compare: dictionary value does not alias a regular child");
  auto child_a = Field(1, "i");
  child_a.name = "a";
  auto child_b = Field(1, "i");
  child_b.name = "b";
  diff.clear();
  Check(!FederationArrowFieldsMatch({Field(0, "+s", 2), child_a, child_b}, {Field(0, "+s", 2), child_b, child_a}, diff),
        "field compare: reordered same-typed struct children caught");
}

void TestSchemaCacheKeyIdentity() {
  using duckdb::FederationSchemaCacheKey;
  const std::string ep = "athena://us-east-1/awsdatacatalog";
  const std::string sql = "SELECT a, b FROM orders";
  const std::string id_a = "AKIAIOSFODNN7EXAMPLE";
  const std::string id_b = "ASIAZZZZZZZZZZEXAMPLE";

  Check(FederationSchemaCacheKey(ep, id_a, "", sql) != FederationSchemaCacheKey(ep, id_b, "", sql),
        "identity A and B get different cache keys");

  Check(FederationSchemaCacheKey(ep, id_a, "", sql) == FederationSchemaCacheKey(ep, id_a, "", sql),
        "same identity reuses the cache key");

  Check(FederationSchemaCacheKey(ep, "", "", sql) == ep + "\n" + "" + "\n" + sql,
        "empty identity preserves the former key layout");

  Check(FederationSchemaCacheKey(ep, id_a, "", sql) != FederationSchemaCacheKey(ep, "", "", sql),
        "identity key differs from no-identity key");

  const std::string prefix = ep + "\n";
  const auto keyed = FederationSchemaCacheKey(ep, id_a, "", sql);
  Check(keyed.compare(0, prefix.size(), prefix) == 0, "endpoint prefix still matches for clear-by-endpoint");

  Check(FederationSchemaCacheKey(ep, id_a, "", sql) !=
            FederationSchemaCacheKey("athena://eu-west-1/awsdatacatalog", id_a, "", sql),
        "endpoint still participates in the key");
  Check(FederationSchemaCacheKey(ep, id_a, "", sql) != FederationSchemaCacheKey(ep, id_a, "tx123", sql),
        "transaction id still participates in the key");
  Check(FederationSchemaCacheKey(ep, id_a, "", sql) !=
            FederationSchemaCacheKey(ep, id_a, "", "SELECT a, b FROM customers"),
        "sql still participates in the key");
}

void TestSchemaCacheKeySessionToken() {
  using duckdb::FederationIdentityFingerprint;
  const std::string akid = "ASIAIOSFODNN7EXAMPLE";
  const std::string digest_a = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08";
  const std::string digest_b = "60303ae22b998861bce3b28f33eec1be758a213c86c93c076dbe9f558c11c752";

  Check(FederationIdentityFingerprint(akid, "") == akid,
        "no session token keeps the akid-only fingerprint (back-compat)");
  Check(FederationIdentityFingerprint(akid, digest_a) == akid + ":" + digest_a,
        "session token digest appended as akid:digest (raw token never present)");
  Check(FederationIdentityFingerprint(akid, digest_a) != FederationIdentityFingerprint(akid, digest_b),
        "same akid, different session token -> different fingerprint (miss)");
  Check(FederationIdentityFingerprint(akid, digest_a) == FederationIdentityFingerprint(akid, digest_a),
        "same akid, same session token -> same fingerprint (hit)");
  Check(FederationIdentityFingerprint(akid, digest_a) != FederationIdentityFingerprint(akid, ""),
        "tokened fingerprint differs from the akid-only fingerprint");
}

void TestEndpointAllowlist() {
  using duckdb::FederationAwsService;
  using duckdb::FederationValidateServiceEndpoint;
  const auto athena = FederationAwsService::ATHENA;
  const auto glue = FederationAwsService::GLUE;

  Check(FederationValidateServiceEndpoint("https://athena.us-east-1.amazonaws.com", athena, "us-east-1").ok,
        "regional default accepted");
  Check(FederationValidateServiceEndpoint("https://glue.eu-west-1.amazonaws.com", glue, "eu-west-1").ok,
        "glue regional default accepted");
  const auto s3 = FederationAwsService::S3;
  Check(FederationValidateServiceEndpoint("https://s3.us-west-2.amazonaws.com", s3, "us-west-2").ok,
        "s3 regional default accepted for the result object read");
  Check(FederationValidateServiceEndpoint("https://s3-fips.us-gov-west-1.amazonaws.com", s3, "us-gov-west-1").ok,
        "s3 fips host accepted");
  Check(FederationValidateServiceEndpoint("https://vpce-0abc123.s3.us-west-2.vpce.amazonaws.com", s3, "us-west-2").ok,
        "s3 VPC endpoint accepted");
  Check(!FederationValidateServiceEndpoint("https://s3.us-west-2.amazonaws.com", s3, "us-east-1").ok,
        "s3 host of another region refused");
  Check(!FederationValidateServiceEndpoint("https://results-bucket.s3.us-west-2.amazonaws.com", s3, "us-west-2").ok,
        "a bucket-named virtual host is not the regional s3 endpoint");
  Check(!FederationValidateServiceEndpoint("https://athena.us-west-2.amazonaws.com", s3, "us-west-2").ok,
        "an athena host is not an s3 endpoint");
  Check(!FederationValidateServiceEndpoint("https://s3.us-west-2.amazonaws.com.attacker.example", s3, "us-west-2").ok,
        "s3 lookalike suffix refused");
  Check(!FederationValidateServiceEndpoint("http://s3.us-west-2.amazonaws.com", s3, "us-west-2").ok,
        "s3 over plain http refused");
  {
    const auto refused = FederationValidateServiceEndpoint("https://attacker.example", s3, "us-west-2");
    Check(!refused.ok && refused.error.find("the Athena result location") != std::string::npos,
          "an s3 refusal names the Athena result location as what the host came from");
  }
  Check(
      FederationValidateServiceEndpoint("https://athena-fips.us-gov-west-1.amazonaws.com", athena, "us-gov-west-1").ok,
      "fips host accepted");
  Check(FederationValidateServiceEndpoint("https://athena.cn-north-1.amazonaws.com.cn", athena, "cn-north-1").ok,
        "China host accepted");
  Check(FederationValidateServiceEndpoint("https://athena.us-east-1.api.aws", athena, "us-east-1").ok,
        "dual-stack api.aws host accepted");
  Check(
      FederationValidateServiceEndpoint("https://vpce-0abc123.athena.us-east-1.vpce.amazonaws.com", athena, "us-east-1")
          .ok,
      "VPC endpoint accepted");
  Check(FederationValidateServiceEndpoint("https://ATHENA.US-EAST-1.amazonaws.com", athena, "us-east-1").ok,
        "host case is normalized");
  Check(FederationValidateServiceEndpoint("https://athena.us-east-1.amazonaws.com:443", athena, "us-east-1").ok,
        "explicit :443 accepted");

  Check(!FederationValidateServiceEndpoint("https://attacker.example", athena, "us-east-1").ok, "non-AWS host refused");
  Check(!FederationValidateServiceEndpoint("http://athena.us-east-1.amazonaws.com", athena, "us-east-1").ok,
        "http scheme refused");
  Check(!FederationValidateServiceEndpoint("https://10.0.0.5", athena, "us-east-1").ok, "IPv4 literal refused");
  Check(!FederationValidateServiceEndpoint("https://user@athena.us-east-1.amazonaws.com", athena, "us-east-1").ok,
        "userinfo refused");
  Check(
      !FederationValidateServiceEndpoint("https://athena.us-east-1.amazonaws.com.attacker.com", athena, "us-east-1").ok,
      "lookalike suffix refused");
  Check(!FederationValidateServiceEndpoint("https://evil.amazonaws.com.attacker.com", athena, "us-east-1").ok,
        "amazonaws.com infix refused");
  Check(!FederationValidateServiceEndpoint("https://athena.us-east-1.amazonaws.com:8443", athena, "us-east-1").ok,
        "non-443 port refused");

  Check(!FederationValidateServiceEndpoint("https://athena.us-east-1.amazonaws.com:", athena, "us-east-1").ok,
        "empty port refused");
  Check(!FederationValidateServiceEndpoint("https://athena.us-east-1.amazonaws.com:0443", athena, "us-east-1").ok,
        "leading-zero port refused");
  Check(!FederationValidateServiceEndpoint("https://athena.us-east-1.amazonaws.com:443x", athena, "us-east-1").ok,
        "non-digit port refused");
  Check(!FederationValidateServiceEndpoint("https://athena.us-east-1.amazonaws.com:+443", athena, "us-east-1").ok,
        "signed port refused");
  Check(!FederationValidateServiceEndpoint("https://athena.us-east-1.amazonaws.com.", athena, "us-east-1").ok,
        "trailing dot refused");

  Check(!FederationValidateServiceEndpoint("https://athena.us-east-1.amazonaws.com", glue, "us-east-1").ok,
        "wrong service refused");
  Check(!FederationValidateServiceEndpoint("https://athena.us-west-2.amazonaws.com", athena, "us-east-1").ok,
        "wrong region refused");

  const auto refused = FederationValidateServiceEndpoint("https://attacker.example", athena, "us-east-1");
  Check(refused.error.find("athena_endpoint") != std::string::npos, "error names the setting");
  Check(refused.error.find("athena.us-east-1.amazonaws.com") != std::string::npos, "error names an allowed pattern");
}

void TestSignedTransportGate() {
  using duckdb::FederationAwsService;
  using duckdb::FederationCertVerificationState;
  using duckdb::FederationCheckSignedTransport;
  using duckdb::FederationHttpBackend;
  const auto athena = FederationAwsService::ATHENA;
  const auto glue = FederationAwsService::GLUE;
  const std::string athena_ep = "https://athena.us-east-1.amazonaws.com";
  const std::string glue_ep = "https://glue.us-east-1.amazonaws.com";

  auto state = [](FederationHttpBackend backend, bool curl, bool httplib, bool ov_present = false, bool ov = true) {
    FederationCertVerificationState s;
    s.backend = backend;
    s.curl_setting = curl;
    s.httplib_setting = httplib;
    s.secret_verify_ssl_present = ov_present;
    s.secret_verify_ssl = ov;
    return s;
  };
  const auto curl = FederationHttpBackend::CURL;
  const auto httplib = FederationHttpBackend::HTTPLIB;

  Check(FederationCheckSignedTransport(athena_ep, athena, "us-east-1", state(curl, true, false)).ok,
        "curl + curl-cert-on accepted (athena)");
  Check(FederationCheckSignedTransport(glue_ep, glue, "us-east-1", state(curl, true, false)).ok,
        "curl + curl-cert-on accepted (glue)");

  const auto curl_off = FederationCheckSignedTransport(athena_ep, athena, "us-east-1", state(curl, false, true));
  Check(!curl_off.ok, "curl cert verification off refused");
  Check(curl_off.error.find("enable_curl_server_cert_verification") != std::string::npos,
        "curl-off error names the curl setting");

  Check(FederationCheckSignedTransport(athena_ep, athena, "us-east-1", state(httplib, false, true)).ok,
        "httplib + httplib-cert-on accepted");
  const auto httplib_off = FederationCheckSignedTransport(athena_ep, athena, "us-east-1", state(httplib, true, false));
  Check(!httplib_off.ok, "httplib cert verification off refused");
  Check(httplib_off.error.find("enable_server_cert_verification") != std::string::npos,
        "httplib-off error names the httplib setting");

  auto secret_state = state(curl, true, false, true, false);
  secret_state.secret_name = "my_http_secret";
  const auto secret_off = FederationCheckSignedTransport(athena_ep, athena, "us-east-1", secret_state);
  Check(!secret_off.ok, "http secret verify_ssl=false refused despite curl setting on");
  Check(secret_off.error.find("verify_ssl") != std::string::npos, "secret-off error names the secret key");
  Check(secret_off.error.find("my_http_secret") != std::string::npos, "secret-off error names the secret");
  Check(FederationCheckSignedTransport(athena_ep, athena, "us-east-1", state(httplib, true, false, true, true)).ok,
        "http secret verify_ssl=true accepted despite httplib setting off");

  Check(!FederationCheckSignedTransport("http://athena.us-east-1.amazonaws.com", athena, "us-east-1",
                                        state(curl, true, true))
             .ok,
        "http scheme refused (curl)");
  Check(!FederationCheckSignedTransport("http://athena.us-east-1.amazonaws.com", athena, "us-east-1",
                                        state(httplib, true, true))
             .ok,
        "http scheme refused (httplib)");

  Check(!FederationCheckSignedTransport("https://attacker.example", athena, "us-east-1", state(curl, false, false)).ok,
        "off-allowlist host still refused");

  const std::string unlisted_ep = "https://athena-test.example";
  const std::string mock_ep = "http://127.0.0.1:19000";
  Check(!FederationCheckSignedTransport(unlisted_ep, athena, "us-west-2", state(curl, true, false)).ok,
        "escape default-off: an unlisted endpoint is refused");
  const auto escape_on =
      FederationCheckSignedTransport(unlisted_ep, athena, "us-west-2", state(curl, true, false), true);
  Check(escape_on.ok, "escape on: an unlisted https endpoint is permitted");
  Check(!escape_on.bypassed_refusal.empty(), "escape on: the bypass carries the refusal it overrode");
  Check(FederationCheckSignedTransport(mock_ep, athena, "us-west-2", state(curl, true, false), true).ok,
        "escape on: a local mock http endpoint is permitted");
  const auto escape_cert_off =
      FederationCheckSignedTransport(mock_ep, athena, "us-west-2", state(curl, false, false), true);
  Check(!escape_cert_off.ok, "escape on: cert verification off is still refused");
  Check(escape_cert_off.bypassed_refusal.empty(), "escape on: a refused check reports no bypass");
  const auto listed_on = FederationCheckSignedTransport(athena_ep, athena, "us-east-1", state(curl, true, false), true);
  Check(listed_on.ok && listed_on.bypassed_refusal.empty(), "escape on: a listed endpoint is not reported as bypassed");
  const auto escape_path =
      FederationCheckSignedTransport(unlisted_ep + "/stage", athena, "us-west-2", state(curl, true, false), true);
  Check(!escape_path.ok && escape_path.bypassed_refusal.empty(),
        "escape on: an endpoint carrying a path is still refused");
  const auto escape_userinfo = FederationCheckSignedTransport("https://user@athena.us-west-2.amazonaws.com", athena,
                                                              "us-west-2", state(curl, true, false), true);
  Check(!escape_userinfo.ok && escape_userinfo.bypassed_refusal.empty(),
        "escape on: a userinfo component is still refused");
}

void TestTrustAnchorPin() {
  using duckdb::FederationCertVerificationState;
  using duckdb::FederationCheckSignedTransport;
  const auto athena = duckdb::FederationAwsService::ATHENA;
  const std::string athena_ep = "https://athena.us-east-1.amazonaws.com";
  const FederationCertVerificationState defaults;
  Check(FederationCheckSignedTransport(athena_ep, athena, "us-east-1", defaults).ok,
        "default trust anchor and route accepted");

  auto ca_file = defaults;
  ca_file.ca_cert_file_overridden = true;
  const auto file_off = FederationCheckSignedTransport(athena_ep, athena, "us-east-1", ca_file);
  Check(!file_off.ok, "ca_cert_file override refused despite verification on");
  Check(file_off.error.find("RESET ca_cert_file") != std::string::npos,
        "ca_cert_file error names the setting and the fix");
  const auto escaped =
      FederationCheckSignedTransport("https://athena-test.example", athena, "us-west-2", ca_file, true);
  Check(!escaped.ok && escaped.bypassed_refusal.empty(), "escape on: a trust-anchor refusal reports no bypass");

  auto ca_env = defaults;
  ca_env.ca_cert_env_var = "SSL_CERT_FILE";
  const auto env_off = FederationCheckSignedTransport(athena_ep, athena, "us-east-1", ca_env);
  Check(!env_off.ok, "CA-bundle environment variable refused despite verification on");
  Check(env_off.error.find("environment variable SSL_CERT_FILE") != std::string::npos,
        "CA-env error names the variable");
  ca_env.backend = duckdb::FederationHttpBackend::HTTPLIB;
  ca_env.httplib_setting = true;
  Check(!FederationCheckSignedTransport(athena_ep, athena, "us-east-1", ca_env).ok,
        "CA-bundle environment variable refused on the httplib backend too");
}

void TestRoutePin() {
  using duckdb::FederationCertVerificationState;
  using duckdb::FederationCheckSignedTransport;
  using duckdb::FederationProxySource;
  const auto athena = duckdb::FederationAwsService::ATHENA;
  const auto glue = duckdb::FederationAwsService::GLUE;
  const std::string athena_ep = "https://athena.us-east-1.amazonaws.com";
  const std::string glue_ep = "https://glue.us-east-1.amazonaws.com";

  FederationCertVerificationState setting;
  setting.proxy_source = FederationProxySource::SETTING;
  const auto setting_off = FederationCheckSignedTransport(glue_ep, glue, "us-east-1", setting);
  Check(!setting_off.ok, "http_proxy setting refused despite verification on (glue)");
  Check(setting_off.error.find("RESET http_proxy") != std::string::npos,
        "setting-proxy error names the setting and the fix");

  FederationCertVerificationState secret;
  secret.proxy_source = FederationProxySource::SECRET;
  secret.secret_name = "my_http_secret";
  const auto secret_off = FederationCheckSignedTransport(athena_ep, athena, "us-east-1", secret);
  Check(!secret_off.ok, "secret-sourced http_proxy refused");
  Check(secret_off.error.find("http secret 'my_http_secret' sets an http_proxy") != std::string::npos,
        "secret-proxy error names the secret");
  Check(secret_off.error.find("RESET") == std::string::npos,
        "secret-proxy error does not advise a RESET of the setting");
  secret.secret_name.clear();
  Check(FederationCheckSignedTransport(athena_ep, athena, "us-east-1", secret)
                .error.find("a matching http secret sets an http_proxy") != std::string::npos,
        "an unnamed secret is described generically");
}

void TestPinPrecedence() {
  using duckdb::FederationCertVerificationState;
  using duckdb::FederationCheckSignedTransport;
  const auto athena = duckdb::FederationAwsService::ATHENA;
  const std::string athena_ep = "https://athena.us-east-1.amazonaws.com";
  auto error = [&](const FederationCertVerificationState& state) {
    return FederationCheckSignedTransport(athena_ep, athena, "us-east-1", state).error;
  };
  const std::string verification = "enable_curl_server_cert_verification";

  FederationCertVerificationState both;
  both.ca_cert_file_overridden = true;
  both.ca_cert_env_var = "SSL_CERT_FILE";
  Check(error(both).find("ca_cert_file") != std::string::npos &&
            error(both).find("environment variable") == std::string::npos,
        "the setting is reported before the environment variable");
  both.curl_setting = false;
  Check(error(both).find(verification) != std::string::npos,
        "verification off is reported before the trust-anchor pin");

  FederationCertVerificationState route;
  route.proxy_source = duckdb::FederationProxySource::SETTING;
  route.ca_cert_file_overridden = true;
  Check(error(route).find("ca_cert_file") != std::string::npos, "the trust anchor is reported before the route");
  route.ca_cert_file_overridden = false;
  route.ca_cert_env_var = "SSL_CERT_DIR";
  Check(error(route).find("SSL_CERT_DIR") != std::string::npos && error(route).find("http_proxy") == std::string::npos,
        "the environment variable is reported before the route");
  route.ca_cert_env_var.clear();
  route.curl_setting = false;
  Check(error(route).find(verification) != std::string::npos, "verification off is reported before the route pin");
}

void TestHttpBackendMapping() {
  using duckdb::FederationHttpBackend;
  using duckdb::FederationHttpBackendFromUtilName;
  FederationHttpBackend backend = FederationHttpBackend::HTTPLIB;
  Check(FederationHttpBackendFromUtilName("HTTPFS-Curl", backend) && backend == FederationHttpBackend::CURL,
        "util HTTPFS-Curl maps to curl");
  backend = FederationHttpBackend::CURL;
  Check(FederationHttpBackendFromUtilName("HTTPFS", backend) && backend == FederationHttpBackend::HTTPLIB,
        "util HTTPFS maps to httplib");
  Check(!FederationHttpBackendFromUtilName("Built-In", backend), "unknown util refused (built-in)");
  Check(!FederationHttpBackendFromUtilName("WasmHTTPUtils", backend), "unknown util refused (wasm)");
  Check(!FederationHttpBackendFromUtilName("", backend), "unknown util refused (empty)");
}

void TestResultOutputRefused() {
  using duckdb::FederationCheckAthenaResultOutput;

  Check(FederationCheckAthenaResultOutput("").ok, "empty OutputLocation accepted (workgroup location used)");

  const auto refused = FederationCheckAthenaResultOutput("s3://attacker-bucket/prefix/");
  Check(!refused.ok, "client OutputLocation refused");
  Check(refused.error.find("another account") != std::string::npos, "refusal explains the cross-account risk");
  Check(refused.error.find("workgroup") != std::string::npos, "refusal points to the workgroup location");

  Check(!FederationCheckAthenaResultOutput("s3://my-results-bucket/x").ok, "same-looking bucket still refused");
}

void TestResultHomeRefused() {
  using duckdb::FederationCheckAthenaResultHome;

  Check(FederationCheckAthenaResultHome(true, false, "wg").ok, "managed query results are a result home");
  Check(FederationCheckAthenaResultHome(false, true, "wg").ok, "a configured S3 location is a result home");
  Check(FederationCheckAthenaResultHome(true, true, "wg").ok, "both at once pass");

  const auto refused = FederationCheckAthenaResultHome(false, false, "stranded");
  Check(!refused.ok, "a workgroup with neither is refused");
  Check(refused.error.find("'stranded'") != std::string::npos, "the refusal names the workgroup");
  Check(refused.error.find("No output location provided") != std::string::npos,
        "the refusal quotes the service's error for the query that would fail");
  Check(refused.error.find("never supplies a client OutputLocation") != std::string::npos,
        "and says why the extension cannot fall back to a client location");
}

}

int main() {
  TestCachedSchemaGuard();
  TestSchemaCacheKeyIdentity();
  TestSchemaCacheKeySessionToken();
  TestEndpointAllowlist();
  TestSignedTransportGate();
  TestTrustAnchorPin();
  TestRoutePin();
  TestPinPrecedence();
  TestHttpBackendMapping();
  TestResultOutputRefused();
  TestResultHomeRefused();

  std::fprintf(stderr, "security_tests: %d checks, %d failures\n", g_checks, g_failures);
  return g_failures == 0 ? 0 : 1;
}
