// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "aws/sigv4.hpp"

#include <algorithm>
#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <mutex>
#include <unordered_set>

#include "aws/credentials.hpp"
#include "diagnostics/failure.hpp"
#include "diagnostics/log.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/hash_functions.hpp"
#include "duckdb/common/http_util.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/time.hpp"
#include "duckdb/common/types/timestamp.hpp"
#include "duckdb/main/client_context_file_opener.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/secret/secret.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include "settings/settings.hpp"
#include "transport/http_transport.hpp"

namespace duckdb {

namespace {

constexpr const char* ALGORITHM = "AWS4-HMAC-SHA256";
constexpr const char* TERMINATOR = "aws4_request";

bool IsReservedHeader(const string& lower_name) {
  return lower_name == "host" || lower_name == "x-amz-date" || lower_name == "authorization" ||
         lower_name == "x-amz-security-token";
}

string CanonicalHeaderValue(const string& value) {
  string collapsed;
  collapsed.reserve(value.size());
  bool in_space = false;
  for (auto c : value) {
    if (c == ' ' || c == '\t') {
      in_space = true;
      continue;
    }
    if (in_space && !collapsed.empty()) {
      collapsed.push_back(' ');
    }
    in_space = false;
    collapsed.push_back(c);
  }
  return collapsed;
}

int HexDigit(char c) {
  if (c >= '0' && c <= '9') {
    return c - '0';
  }
  if (c >= 'a' && c <= 'f') {
    return c - 'a' + 10;
  }
  if (c >= 'A' && c <= 'F') {
    return c - 'A' + 10;
  }
  return -1;
}

string UriDecode(const string& input) {
  string out;
  out.reserve(input.size());
  for (idx_t i = 0; i < input.size(); i++) {
    if (input[i] == '%' && i + 2 < input.size()) {
      const auto hi = HexDigit(input[i + 1]);
      const auto lo = HexDigit(input[i + 2]);
      if (hi >= 0 && lo >= 0) {
        out.push_back(static_cast<char>((hi << 4) | lo));
        i += 2;
        continue;
      }
    }
    out.push_back(input[i]);
  }
  return out;
}

struct ParsedUrl {
  string scheme;
  string host_header;
  string path;
  string query;
};

ParsedUrl ParseUrl(const string& url) {
  const auto scheme_end = url.find("://");
  if (scheme_end == string::npos) {
    throw FederationError<InvalidInputException>(FederationOperation::REQUEST,
                                                 "cannot sign '%s': the URL must be absolute with a scheme, such as "
                                                 "https://glue.us-east-2.amazonaws.com/",
                                                 url);
  }
  ParsedUrl parsed;
  parsed.scheme = StringUtil::Lower(url.substr(0, scheme_end));
  const auto authority_start = scheme_end + 3;
  auto authority_end = url.find_first_of("/?", authority_start);
  if (authority_end == string::npos) {
    authority_end = url.size();
  }
  auto authority = url.substr(authority_start, authority_end - authority_start);
  if (authority.empty()) {
    throw FederationError<InvalidInputException>(FederationOperation::REQUEST,
                                                 "cannot sign '%s': the URL names no host", url);
  }
  const auto colon = authority.rfind(':');
  const auto bracket = authority.rfind(']');
  if (colon != string::npos && (bracket == string::npos || colon > bracket)) {
    const auto port = authority.substr(colon + 1);
    if ((parsed.scheme == "https" && port == "443") || (parsed.scheme == "http" && port == "80")) {
      authority = authority.substr(0, colon);
    }
  }
  parsed.host_header = authority;

  auto remainder = url.substr(authority_end);
  const auto question = remainder.find('?');
  if (question == string::npos) {
    parsed.path = remainder;
  } else {
    parsed.path = remainder.substr(0, question);
    parsed.query = remainder.substr(question + 1);
  }
  if (parsed.path.empty()) {
    parsed.path = "/";
  }
  return parsed;
}

string CanonicalUri(const string& path) { return FederationUriEncode(UriDecode(path), false); }

}

string FederationUriEncode(const string& input, bool encode_slash) {
  string out;
  out.reserve(input.size());
  for (auto raw : input) {
    const auto c = static_cast<unsigned char>(raw);
    const bool unreserved = (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' ||
                            c == '.' || c == '_' || c == '~';
    if (unreserved || (c == '/' && !encode_slash)) {
      out.push_back(raw);
      continue;
    }
    out += StringUtil::Format("%%%02X", static_cast<int>(c));
  }
  return out;
}

string FederationCanonicalQueryString(const string& query) {
  if (query.empty()) {
    return string();
  }
  vector<pair<string, string>> params;
  for (auto& part : StringUtil::Split(query, '&')) {
    if (part.empty()) {
      continue;
    }
    const auto eq = part.find('=');
    if (eq == string::npos) {
      params.emplace_back(FederationUriEncode(UriDecode(part), true), string());
    } else {
      params.emplace_back(FederationUriEncode(UriDecode(part.substr(0, eq)), true),
                          FederationUriEncode(UriDecode(part.substr(eq + 1)), true));
    }
  }
  std::stable_sort(params.begin(), params.end(), [](const pair<string, string>& a, const pair<string, string>& b) {
    if (a.first != b.first) {
      return a.first < b.first;
    }
    return a.second < b.second;
  });
  string canonical;
  for (idx_t i = 0; i < params.size(); i++) {
    if (i > 0) {
      canonical.push_back('&');
    }
    canonical += params[i].first;
    canonical.push_back('=');
    canonical += params[i].second;
  }
  return canonical;
}

static std::atomic<int64_t> signing_clock_offset_seconds{0};

int64_t FederationSigningClockOffsetSeconds() { return signing_clock_offset_seconds.load(); }

void FederationSetSigningClockOffset(int64_t seconds) { signing_clock_offset_seconds.store(seconds); }

string FederationAmzDateNow() {
  const auto now = Timestamp::FromEpochSeconds(Timestamp::GetEpochSeconds(Timestamp::GetCurrentTimestamp()) +
                                               FederationSigningClockOffsetSeconds());
  date_t date;
  dtime_t time;
  Timestamp::Convert(now, date, time);
  int32_t year, month, day;
  Date::Convert(date, year, month, day);
  int32_t hour, minute, second, micros;
  Time::Convert(time, hour, minute, second, micros);
  return StringUtil::Format("%04d%02d%02dT%02d%02d%02dZ", year, month, day, hour, minute, second);
}

string FederationSha256Hex(DatabaseInstance& db, const string& payload) {
  auto encryption_util = db.GetMbedTLSUtil(false);
  hash_bytes digest;
  hash_str hex;
  sha256(*encryption_util, const_data_ptr_cast(payload.data()), payload.size(), digest);
  hex256(digest, hex);
  return string(const_char_ptr_cast(hex), sizeof(hash_str));
}

FederationSignedRequest FederationSignV4(DatabaseInstance& db, const FederationAwsCredentials& credentials,
                                         const FederationSignRequestInput& request) {
  if (credentials.access_key_id.empty() || credentials.secret_access_key.empty()) {
    throw FederationError<InvalidInputException>(
        FederationOperation::REQUEST, "cannot sign a request without an access key id and a secret access key");
  }
  if (request.service.empty()) {
    throw FederationError<InvalidInputException>(
        FederationOperation::REQUEST, "cannot sign a request without a service name such as 'glue' or 'athena'");
  }
  const auto region = request.region.empty() ? credentials.region : request.region;
  if (region.empty()) {
    throw FederationError<InvalidInputException>(
        FederationOperation::REQUEST,
        "cannot sign a request without a region. Set REGION on the secret or name a region in the "
        "ATTACH.");
  }

  const auto parsed = ParseUrl(request.url);
  const auto amz_date = request.amz_date.empty() ? FederationAmzDateNow() : request.amz_date;
  bool timestamp_ok = amz_date.size() == 16 && amz_date[8] == 'T' && amz_date[15] == 'Z';
  for (idx_t i = 0; timestamp_ok && i < 15; i++) {
    timestamp_ok = i == 8 || StringUtil::CharacterIsDigit(amz_date[i]);
  }
  if (!timestamp_ok) {
    throw FederationError<InvalidInputException>(
        FederationOperation::REQUEST, "'%s' is not an AWS request timestamp of the form YYYYMMDDTHHMMSSZ", amz_date);
  }
  const auto date = amz_date.substr(0, 8);

  vector<pair<string, string>> to_sign;
  for (auto& header : request.headers) {
    const auto lower = StringUtil::Lower(header.first);
    if (IsReservedHeader(lower)) {
      throw FederationError<InvalidInputException>(
          FederationOperation::REQUEST, "header '%s' is set by the signer and cannot be supplied with the request",
          header.first);
    }
    to_sign.emplace_back(lower, CanonicalHeaderValue(header.second));
  }
  to_sign.emplace_back("host", parsed.host_header);
  to_sign.emplace_back("x-amz-date", amz_date);
  if (!credentials.session_token.empty()) {
    to_sign.emplace_back("x-amz-security-token", credentials.session_token);
  }
  std::stable_sort(to_sign.begin(), to_sign.end(),
                   [](const pair<string, string>& a, const pair<string, string>& b) { return a.first < b.first; });

  string canonical_headers;
  string signed_headers;
  for (idx_t i = 0; i < to_sign.size();) {
    auto value = to_sign[i].second;
    idx_t j = i + 1;
    while (j < to_sign.size() && to_sign[j].first == to_sign[i].first) {
      value += "," + to_sign[j].second;
      j++;
    }
    canonical_headers += to_sign[i].first + ":" + value + "\n";
    if (!signed_headers.empty()) {
      signed_headers.push_back(';');
    }
    signed_headers += to_sign[i].first;
    i = j;
  }

  FederationSignedRequest result;
  result.payload_hash = FederationSha256Hex(db, request.payload);
  result.signed_headers = signed_headers;
  result.canonical_request = StringUtil::Upper(request.method) + "\n" + CanonicalUri(parsed.path) + "\n" +
                             FederationCanonicalQueryString(parsed.query) + "\n" + canonical_headers + "\n" +
                             signed_headers + "\n" + result.payload_hash;
  result.credential_scope = date + "/" + region + "/" + request.service + "/" + TERMINATOR;

  SignatureV4Params params;
  params.canonical_request = result.canonical_request;
  params.credential_scope = result.credential_scope;
  params.region = region;
  params.service = request.service;
  params.secret_access_key = credentials.secret_access_key;
  params.date_now = date;
  params.datetime_now = amz_date;
  auto encryption_util = db.GetMbedTLSUtil(false);
  result.signature = HTTPUtil::CreateSignatureV4(*encryption_util, params);

  result.string_to_sign = string(ALGORITHM) + "\n" + amz_date + "\n" + result.credential_scope + "\n" +
                          FederationSha256Hex(db, result.canonical_request);

  result.authorization =
      StringUtil::Format("%s Credential=%s/%s, SignedHeaders=%s, Signature=%s", ALGORITHM, credentials.access_key_id,
                         result.credential_scope, result.signed_headers, result.signature);

  result.headers = request.headers;
  result.headers.emplace_back("X-Amz-Date", amz_date);
  if (!credentials.session_token.empty()) {
    result.headers.emplace_back("X-Amz-Security-Token", credentials.session_token);
  }
  result.headers.emplace_back("Authorization", result.authorization);
  return result;
}

namespace {

#if !defined(NDEBUG)
void WarnUnlistedEndpointBypass(ClientContext& context, const string& endpoint, const string& refusal) {
  FEDERATION_LOG(
      context,
      FederationMessage(FederationOperation::REQUEST, "TEST-ONLY endpoint allowlist bypass, signing for '%s': %s"),
      endpoint, refusal);
  static std::mutex warned_lock;
  static std::unordered_set<std::string> warned;
  {
    std::lock_guard<std::mutex> guard(warned_lock);
    if (!warned.insert(endpoint).second) {
      return;
    }
  }
  std::fprintf(stderr, "%s\n",
               FederationMessage(FederationOperation::REQUEST,
                                 StringUtil::Format("TEST-ONLY BYPASS ACTIVE: athena_allow_unlisted_endpoint "
                                                    "is true, so signed requests go to an endpoint the production "
                                                    "allowlist rejects: %s Never set this in production.",
                                                    refusal))
                   .c_str());
}
#endif

bool ProxyDiffersFrom(const string& value, const char* operator_default) {
  string fallback = operator_default ? operator_default : "";
  if (value.empty() || value == fallback) {
    return false;
  }
  string host;
  string default_host;
  idx_t port = 0;
  idx_t default_port = 0;
  try {
    string chosen = value;
    HTTPUtil::ParseHTTPProxyHost(chosen, host, port);
    if (fallback.empty()) {
      return true;
    }
    HTTPUtil::ParseHTTPProxyHost(fallback, default_host, default_port);
  } catch (std::exception& ex) {
    FederationRethrowFatal(ex);
    return true;
  }
  return !StringUtil::CIEquals(host, default_host) || port != default_port;
}

bool ClientChosenProxy(const string& value) {
  return ProxyDiffersFrom(value, std::getenv("http_proxy")) && ProxyDiffersFrom(value, std::getenv("HTTP_PROXY"));
}

string ReadCaCertFile(ClientContext& context) {
  Value value;
  return context.TryGetCurrentSetting(FEDERATION_CA_CERT_FILE_SETTING, value) ? value.ToString() : string();
}

class SignedTransportFileOpener : public ClientContextFileOpener {
 public:
  SignedTransportFileOpener(ClientContext& context, string ca_cert_file)
      : ClientContextFileOpener(context), ca_cert_file_(std::move(ca_cert_file)) {}

  SettingLookupResult TryGetCurrentSetting(const Identifier& key, Value& result, FileOpenerInfo& info) override {
    if (PinnedSetting(key, result)) {
      return SettingLookupResult(SettingScope::LOCAL);
    }
    return ClientContextFileOpener::TryGetCurrentSetting(key, result, info);
  }

  SettingLookupResult TryGetCurrentSetting(const Identifier& key, Value& result) override {
    if (PinnedSetting(key, result)) {
      return SettingLookupResult(SettingScope::LOCAL);
    }
    return ClientContextFileOpener::TryGetCurrentSetting(key, result);
  }

 private:
  bool PinnedSetting(const Identifier& key, Value& result) const {
    if (key == Identifier(FEDERATION_CA_CERT_FILE_SETTING)) {
      result = Value(ca_cert_file_);
      return true;
    }
    if (key == Identifier(FEDERATION_CURL_SERVER_CERT_VERIFICATION_SETTING) ||
        key == Identifier(FEDERATION_SERVER_CERT_VERIFICATION_SETTING)) {
      result = Value(true);
      return true;
    }
    return false;
  }

  string ca_cert_file_;
};

bool ReadHttpSecret(ClientContext& context, const string& request_url, FederationCertVerificationState& cert) {
  auto match = SecretManager::Get(context).LookupSecret(CatalogTransaction::GetSystemCatalogTransaction(context),
                                                        request_url, "http");
  if (!match.HasMatch()) {
    return false;
  }
  auto& secret = match.GetSecret().Cast<KeyValueSecret>();
  cert.secret_name = static_cast<const string&>(match.GetSecret().GetName());
  Value verify_ssl;
  if (secret.TryGetValue(Identifier("verify_ssl"), verify_ssl) && !verify_ssl.IsNull()) {
    cert.secret_verify_ssl_present = true;
    cert.secret_verify_ssl = verify_ssl.GetValue<bool>();
  }
  Value proxy;
  if (!secret.TryGetValue(Identifier(FEDERATION_HTTP_PROXY_SETTING), proxy) || proxy.ToString().empty()) {
    return false;
  }
  if (ClientChosenProxy(proxy.ToString())) {
    cert.proxy_source = FederationProxySource::SECRET;
  }
  return true;
}

FederationHttpBackend CheckedBackend(const string& endpoint, const string& util_name) {
  FederationHttpBackend backend;
  if (!FederationHttpBackendFromUtilName(util_name, backend)) {
    throw FederationError<InvalidConfigurationException>(
        FederationOperation::REQUEST,
        "cannot send a signed request to '%s': the installed HTTP client '%s' is not a recognised "
        "httpfs backend, so its TLS verification cannot be confirmed. Run LOAD httpfs first.",
        endpoint, util_name);
  }
  return backend;
}

FederationCertVerificationState ReadCertVerificationState(ClientContext& context, const string& endpoint,
                                                          const string& request_url, const string& util_name) {
  FederationCertVerificationState cert;
  cert.backend = CheckedBackend(endpoint, util_name);
  cert.curl_setting = FederationBoolSetting(&context, FEDERATION_CURL_SERVER_CERT_VERIFICATION_SETTING, true);
  cert.httplib_setting = FederationBoolSetting(&context, FEDERATION_SERVER_CERT_VERIFICATION_SETTING, false);
  if (!ReadHttpSecret(context, request_url, cert) &&
      ClientChosenProxy(FederationStringSetting(&context, FEDERATION_HTTP_PROXY_SETTING, ""))) {
    cert.proxy_source = FederationProxySource::SETTING;
  }
  return cert;
}

struct SignedTransportCheck {
  FederationCertVerificationState cert;
  bool allow_unlisted = false;
};

SignedTransportCheck CheckBeforeParameters(ClientContext& context, const string& endpoint, const string& request_url,
                                           FederationAwsService service, const string& region) {
  SignedTransportCheck check;
  check.cert = ReadCertVerificationState(context, endpoint, request_url, HTTPUtil::Get(*context.db).GetName());
#if !defined(NDEBUG)
  check.allow_unlisted = FederationBoolSetting(&context, FederationSettingName::ALLOW_UNLISTED_ENDPOINT, false);
#endif
  auto transport = FederationCheckSignedTransport(endpoint, service, region, check.cert, check.allow_unlisted);
  if (!transport.ok) {
    throw FederationError<InvalidConfigurationException>(FederationOperation::REQUEST, transport.error);
  }
  return check;
}

void CheckParameters(ClientContext& context, const string& endpoint, FederationAwsService service, const string& region,
                     SignedTransportCheck check, HTTPParams& params) {
  auto& cert = check.cert;
  cert.backend = CheckedBackend(endpoint, params.http_util.GetName());
  cert.curl_setting = true;
  cert.httplib_setting = true;
  cert.secret_name.clear();
  cert.secret_verify_ssl_present = params.override_verify_ssl;
  cert.secret_verify_ssl = params.verify_ssl;
  cert.proxy_source =
      !params.http_proxy.empty() && ClientChosenProxy(params.http_proxy + ":" + to_string(params.http_proxy_port))
          ? FederationProxySource::PARAMETERS
          : FederationProxySource::NONE;
  auto transport = FederationCheckSignedTransport(endpoint, service, region, cert, check.allow_unlisted);
  if (!transport.ok) {
    throw FederationError<InvalidConfigurationException>(FederationOperation::REQUEST, transport.error);
  }
  params.follow_location = false;
  params.logger = nullptr;
#if !defined(NDEBUG)
  if (!transport.bypassed_refusal.empty()) {
    WarnUnlistedEndpointBypass(context, endpoint, transport.bypassed_refusal);
  }
#endif
}

HTTPParams& ParametersOf(unique_ptr<HTTPParams>& params) { return *params; }

HTTPParams& ParametersOf(HTTPTransportManager::Session& session) { return session.Parameters(); }

template <class MAKE>
auto RequireSigned(ClientContext& context, const string& endpoint, const string& request_url,
                   FederationAwsService service, const string& region, const FederationCaCertFileSnapshot* ca_snapshot,
                   const MAKE& make) {
  const auto ca_cert_file = ca_snapshot ? ca_snapshot->RequireUnchanged(context) : ReadCaCertFile(context);
  auto check = CheckBeforeParameters(context, endpoint, request_url, service, region);
  if (!StringUtil::StartsWith(request_url, endpoint + "/")) {
    throw FederationError<InvalidConfigurationException>(
        FederationOperation::REQUEST, "cannot send a signed request outside the configured endpoint");
  }
  SignedTransportFileOpener opener(context, ca_cert_file);
  FileOpenerInfo info{request_url};
  auto made = make(opener, info);
  CheckParameters(context, endpoint, service, region, std::move(check), ParametersOf(made));
  return made;
}

}

FederationCaCertFileSnapshot::FederationCaCertFileSnapshot(ClientContext& context) : value_(ReadCaCertFile(context)) {}

const string& FederationCaCertFileSnapshot::RequireUnchanged(ClientContext& context) const {
  if (ReadCaCertFile(context) != value_) {
    throw FederationError<InvalidConfigurationException>(
        FederationOperation::REQUEST, "cannot change ca_cert_file during a signed request or result read");
  }
  return value_;
}

FederationHttpTransport FederationRequireSignedTransport(ClientContext& context, const string& endpoint,
                                                         const string& request_url, FederationAwsService service,
                                                         const string& region,
                                                         const FederationCaCertFileSnapshot* ca_cert_file) {
  auto params = RequireSigned(context, endpoint, request_url, service, region, ca_cert_file,
                              [&](FileOpener& opener, FileOpenerInfo& info) {
                                return HTTPUtil::Get(*context.db).InitializeParameters(&opener, &info);
                              });
  return FederationHttpTransport(std::move(params), request_url);
}

FederationHttpTransport FederationRequireSignedSession(ClientContext& context, const string& endpoint,
                                                       const string& request_url, FederationAwsService service,
                                                       const string& region,
                                                       const FederationCaCertFileSnapshot* ca_cert_file) {
  auto session = RequireSigned(
      context, endpoint, request_url, service, region, ca_cert_file, [&](FileOpener& opener, FileOpenerInfo& info) {
        return DBConfig::GetConfig(*context.db).GetHTTPTransportManager().CreateSession(&opener, &info);
      });
  return FederationHttpTransport(std::move(session), request_url);
}

}
