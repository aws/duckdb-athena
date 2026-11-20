// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "transport/service_error.hpp"

#include <cstring>

#include "diagnostics/log.hpp"
#include "diagnostics/log_redaction.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/string_util.hpp"
#include "transport/http_stream.hpp"

namespace duckdb {

namespace {

constexpr const char* REGION_SCOPED_SIGNATURE_PHRASE = "scoped to a valid region";
constexpr const char* EXPIRED_SIGNATURE_PHRASE = "Signature expired";
constexpr const char* FUTURE_SIGNATURE_PHRASE = "Signature not yet current";

string XmlEntity(const string& name) {
  static const unordered_map<string, string> NAMED = {
      {"quot", "\""}, {"apos", "'"}, {"lt", "<"}, {"gt", ">"}, {"amp", "&"}};
  const auto named = NAMED.find(name);
  if (named != NAMED.end()) {
    return named->second;
  }
  const bool hex = name.size() > 2 && name[0] == '#' && (name[1] == 'x' || name[1] == 'X');
  const auto digits = name.size() > 1 && name[0] == '#' ? name.substr(hex ? 2 : 1) : string();
  if (digits.empty() || digits.size() > 3 ||
      digits.find_first_not_of(hex ? "0123456789abcdefABCDEF" : "0123456789") != string::npos) {
    return string();
  }
  const auto code = std::stoi(digits, nullptr, hex ? 16 : 10);
  return code > 0 && code < 0x80 ? string(1, static_cast<char>(code)) : string();
}

string DecodeXmlEntities(const string& text) {
  string out;
  for (size_t at = 0; at < text.size();) {
    const auto end = text[at] == '&' ? text.find(';', at) : string::npos;
    const auto decoded = end == string::npos ? string() : XmlEntity(text.substr(at + 1, end - at - 1));
    if (decoded.empty()) {
      out += text[at++];
    } else {
      out += decoded;
      at = end + 1;
    }
  }
  return out;
}

string XmlText(const string& body, const char* tag) {
  const string open = string("<") + tag + ">";
  const auto start = body.find(open);
  if (start == string::npos) {
    return string();
  }
  const auto from = start + open.size();
  const auto end = body.find(string("</") + tag + ">", from);
  return end == string::npos ? string() : DecodeXmlEntities(body.substr(from, end - from));
}

string TypeName(string type) {
  type = type.substr(0, type.find(':'));
  const auto hash = type.rfind('#');
  return hash == string::npos ? type : type.substr(hash + 1);
}

bool ReadJsonError(const string& body, FederationServiceError& error) {
  const auto fields = StringUtil::ParseJSONMap(body, true);
  auto field = [&](const char* name) {
    const auto found = fields.find(name);
    return found == fields.end() ? string() : found->second;
  };
  const auto type = TypeName(field("__type"));
  const auto code = field("AthenaErrorCode");
  auto message = field("Message");
  if (message.empty()) {
    message = field("message");
  }
  if (type.empty() && message.empty()) {
    return false;
  }
  error.error_type = type;
  error.athena_error_code = code;
  error.message = message;
  return true;
}

bool ReadXmlError(const string& body, FederationServiceError& error) {
  const auto code = XmlText(body, "Code");
  auto message = XmlText(body, "Message");
  if (code.empty() && message.empty()) {
    return false;
  }
  const auto endpoint = XmlText(body, "Endpoint");
  if (!endpoint.empty()) {
    message = FederationWithoutTrailingPeriod(message) + (message.empty() ? "" : ", ") + "endpoint " + endpoint;
  }
  error.error_type = code;
  error.message = message;
  if (error.request_id.empty()) {
    error.request_id = XmlText(body, "RequestId");
  }
  error.extended_request_id = XmlText(body, "HostId");
  return true;
}

string TypeFromCutJson(const string& body) {
  static const char* KEY = "\"__type\":\"";
  const auto at = body.find(KEY);
  if (body.empty() || body[0] != '{' || at == string::npos) {
    return string();
  }
  const auto from = at + strlen(KEY);
  const auto end = body.find('"', from);
  return end == string::npos ? string() : TypeName(body.substr(from, end - from));
}

string Excerpt(const string& body, bool truncated) {
  string excerpt = body.substr(0, FederationHttpStream::MAX_ERROR_BODY_BYTES);
  if (truncated || body.size() > FederationHttpStream::MAX_ERROR_BODY_BYTES) {
    excerpt += StringUtil::Format(", body truncated at %llu bytes",
                                  static_cast<unsigned long long>(FederationHttpStream::MAX_ERROR_BODY_BYTES));
  }
  return excerpt;
}

string SigningHint(const FederationServiceError& error, const string& source, const string& region) {
  if (source.empty() || error.status < 0) {
    return string();
  }
  const string label = " The request was signed with " + source;
  const auto& type = error.error_type;
  if (StringUtil::StartsWith(type, "ExpiredToken") || type == "TokenRefreshRequired") {
    return label + ", whose session token has expired. Recreate the secret.";
  }
  const string clock = label + ", but this machine's clock disagrees with the service's. Correct the system time.";
  if (type == "RequestTimeTooSkewed" || type == "RequestExpired") {
    return clock;
  }
  if (type == "SignatureDoesNotMatch" || type == "InvalidSignatureException") {
    if (StringUtil::Contains(error.message, REGION_SCOPED_SIGNATURE_PHRASE)) {
      return label + " for region '" + region + "', but " + FederationRedactUrl(error.target) +
             " rejected the signature's region scope. Check that the signing region and endpoint match.";
    }
    if (StringUtil::Contains(error.message, EXPIRED_SIGNATURE_PHRASE) ||
        StringUtil::Contains(error.message, FUTURE_SIGNATURE_PHRASE)) {
      return clock;
    }
    return label + ", whose key the service rejected. Check its KEY_ID and SECRET.";
  }
  if (type == "UnrecognizedClientException" || type == "InvalidClientTokenId" || type == "InvalidAccessKeyId" ||
      type == "InvalidToken") {
    return label + ", whose key or session token the service does not recognize. Recreate the secret.";
  }
  if (StringUtil::StartsWith(type, "AccessDenied") || error.status == 403) {
    return label + ".";
  }
  return string();
}

}

string FederationServiceError::Detail() const {
  string text = error_type;
  if (!athena_error_code.empty()) {
    text += (text.empty() ? "" : ", ") + string("AthenaErrorCode ") + athena_error_code;
  }
  if (!message.empty()) {
    text += (text.empty() ? "" : ": ") + message;
  }
  if (!request_id.empty()) {
    text = FederationWithoutTrailingPeriod(text);
    text += (text.empty() ? "" : ", ") + string("request id ") + request_id +
            (extended_request_id.empty() ? "" : ", extended request id " + extended_request_id);
  }
  return text;
}

string FederationServiceError::Lead() const { return service + ":" + operation + " to " + FederationRedactUrl(target); }

string FederationServiceError::Failure() const {
  const auto detail = Detail();
  const string joiner = error_type.empty() && athena_error_code.empty() ? (message.empty() ? ", " : ": ") : " ";
  const string body = status < 0 ? " did not answer: " + message
                                 : " answered HTTP " + to_string(status) + (detail.empty() ? "" : joiner + detail);
  return FederationFollowedBy(body, hint);
}

string FederationServiceError::Text() const { return Lead() + Failure(); }

FederationServiceError FederationServiceErrorFrom(const string& service, const string& operation, const string& target,
                                                  const FederationHttpResult& answer, const string& source,
                                                  const string& region) {
  FederationServiceError error;
  error.service = service;
  error.operation = operation;
  error.target = target;
  error.status = answer.status;
  error.request_id = answer.request_id;
  if (!answer.HasAnswer()) {
    error.message = answer.request_error;
  } else if (ReadJsonError(answer.body, error) || ReadXmlError(answer.body, error)) {
    error.message = Excerpt(error.message, false);
  } else {
    error.error_type = TypeFromCutJson(answer.body);
    error.message = Excerpt(answer.body, answer.body_truncated);
  }
  for (auto* field :
       {&error.error_type, &error.athena_error_code, &error.message, &error.request_id, &error.extended_request_id}) {
    *field = FederationSanitizeDiagnostic(*field);
  }
  error.hint = SigningHint(error, FederationSanitizeDiagnostic(source), FederationSanitizeDiagnostic(region));
  return error;
}

unordered_map<string, string> FederationServiceErrorInfo(const FederationServiceError& error) {
  return {{FEDERATION_ERROR_STATUS_KEY, to_string(error.status)}, {FEDERATION_ERROR_TYPE_KEY, error.error_type}};
}

bool FederationAnsweredWith(const std::exception& ex, int status, const string& error_type) {
  const ErrorData data(ex);
  const auto& info = data.ExtraInfo();
  const auto answered_status = info.find(FEDERATION_ERROR_STATUS_KEY);
  const auto answered_type = info.find(FEDERATION_ERROR_TYPE_KEY);
  return answered_status != info.end() && answered_type != info.end() && answered_status->second == to_string(status) &&
         answered_type->second == error_type;
}
string FederationWithoutTrailingPeriod(string text) {
  if (!text.empty() && text.back() == '.') {
    text.pop_back();
  }
  return text;
}

string FederationFollowedBy(const string& text, const string& sentence) {
  return text + (sentence.empty() || StringUtil::EndsWith(text, ".") ? "" : ".") + sentence;
}

}
