// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "transport/service_error.hpp"

#include <memory>

#include "diagnostics/failure.hpp"
#include "diagnostics/log.hpp"
#include "diagnostics/log_redaction.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/string_util.hpp"
#include "transport/http_stream.hpp"
#include "yyjson.hpp"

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

constexpr size_t MAX_XML_ENTITY_BYTES = 7;

string DecodeXmlEntities(const string& text) {
  string out;
  for (size_t at = 0; at < text.size();) {
    const auto semicolon = text[at] == '&' ? text.substr(at, MAX_XML_ENTITY_BYTES).find(';') : string::npos;
    const auto decoded = semicolon == string::npos ? string() : XmlEntity(text.substr(at + 1, semicolon - 1));
    if (decoded.empty()) {
      out += text[at++];
    } else {
      out += decoded;
      at += semicolon + 1;
    }
  }
  return out;
}

string TypeName(string type) {
  type = type.substr(0, type.find(':'));
  const auto hash = type.rfind('#');
  return hash == string::npos ? type : type.substr(hash + 1);
}

bool ReadJsonError(const string& body, FederationServiceError& error, bool& parsed, bool& unread_message) {
  using namespace duckdb_yyjson;
  const std::unique_ptr<yyjson_doc, decltype(&yyjson_doc_free)> doc(
      yyjson_read(body.data(), body.size(), YYJSON_READ_ALLOW_INVALID_UNICODE), yyjson_doc_free);
  auto* root = doc ? yyjson_doc_get_root(doc.get()) : nullptr;
  parsed = yyjson_is_obj(root);
  if (!parsed) {
    return false;
  }
  unordered_map<string, string> fields;
  size_t index, count;
  yyjson_val* key;
  yyjson_val* value;
  yyjson_obj_foreach(root, index, count, key, value) {
    const string name(yyjson_get_str(key), yyjson_get_len(key));
    if (name != "__type" && name != "AthenaErrorCode" && name != "Message" && name != "message") {
      continue;
    }
    if (yyjson_is_str(value)) {
      fields[name] = string(yyjson_get_str(value), yyjson_get_len(value));
    } else {
      fields.erase(name);
      unread_message = unread_message || name == "Message" || name == "message";
    }
  }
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

constexpr const char* XML_WHITESPACE = " \t\r\n";

struct XmlErrorDocument {
  bool root = false;
  bool unread = false;
  unordered_map<string, string> fields;

  string Field(const char* name) const {
    const auto found = fields.find(name);
    return found == fields.end() ? string() : found->second;
  }
};

bool SkipXmlAnnotation(const string& body, size_t& at, string* text = nullptr) {
  const bool comment = body.compare(at, 4, "<!--") == 0;
  const bool instruction = body.compare(at, 2, "<?") == 0;
  const bool cdata = body.compare(at, 9, "<![CDATA[") == 0;
  if (!comment && !instruction && !cdata) {
    return false;
  }
  const auto from = at + (comment ? 4 : instruction ? 2 : 9);
  const auto end = body.find(comment ? "-->" : instruction ? "?>" : "]]>", from);
  if (cdata && text && end != string::npos) {
    text->append(body, from, end - from);
  }
  at = end == string::npos ? end : end + (instruction ? 2 : 3);
  return true;
}

bool XmlName(const string& name) {
  return !name.empty() &&
         string("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ_:").find(name[0]) != string::npos &&
         name.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_:.-") == string::npos;
}

XmlErrorDocument ReadXmlDocument(const string& body) {
  XmlErrorDocument result;
  auto at = body.find_first_not_of(XML_WHITESPACE);
  while (at != string::npos && (body.compare(at, 2, "<?") == 0 || body.compare(at, 4, "<!--") == 0)) {
    SkipXmlAnnotation(body, at);
    at = at == string::npos ? at : body.find_first_not_of(XML_WHITESPACE, at);
  }
  if (at == string::npos || body.compare(at, 6, "<Error") != 0 || at + 6 >= body.size() ||
      string(" \t\r\n>").find(body[at + 6]) == string::npos) {
    return result;
  }
  result.root = true;
  at += 6;
  for (;;) {
    const auto next = body.find_first_not_of(XML_WHITESPACE, at);
    if (next == string::npos) {
      result.unread = true;
      return result;
    }
    if (body[next] == '>') {
      at = next + 1;
      break;
    }
    if (body.compare(next, 2, "/>") == 0) {
      return XmlErrorDocument();
    }
    const auto name_end = body.find_first_of(" \t\r\n=/>", next);
    if (next == at || name_end == string::npos || !XmlName(body.substr(next, name_end - next))) {
      result.unread = true;
      return result;
    }
    const auto equals = body.find_first_not_of(XML_WHITESPACE, name_end);
    const auto value = equals == string::npos ? equals : body.find_first_not_of(XML_WHITESPACE, equals + 1);
    if (equals == string::npos || body[equals] != '=' || value == string::npos ||
        (body[value] != '\'' && body[value] != '"')) {
      result.unread = true;
      return result;
    }
    const auto end = body.find(body[value], value + 1);
    const auto markup = body.find('<', value + 1);
    if (end == string::npos || (markup != string::npos && markup < end)) {
      result.unread = true;
      return result;
    }
    at = end + 1;
  }
  while (at < body.size()) {
    at = body.find_first_not_of(XML_WHITESPACE, at);
    if (at == string::npos) {
      break;
    }
    if (body.compare(at, 8, "</Error>") == 0) {
      at += 8;
      for (;;) {
        at = body.find_first_not_of(XML_WHITESPACE, at);
        if (at == string::npos) {
          return result;
        }
        if ((body.compare(at, 2, "<?") != 0 && body.compare(at, 4, "<!--") != 0) || !SkipXmlAnnotation(body, at) ||
            at == string::npos) {
          result.unread = true;
          return result;
        }
      }
    }
    if (SkipXmlAnnotation(body, at)) {
      if (at == string::npos) {
        result.unread = true;
        return result;
      }
      continue;
    }
    const auto name_end = body.find_first_of(" \t\r\n/>", at + 1);
    if (body[at] != '<' || name_end == string::npos || name_end == at + 1) {
      result.unread = true;
      return result;
    }
    const auto name = body.substr(at + 1, name_end - at - 1);
    if (!XmlName(name)) {
      result.unread = true;
      return result;
    }
    if (result.fields.find(name) != result.fields.end()) {
      result.fields.erase(name);
      result.unread = true;
      return result;
    }
    const bool empty = body.compare(name_end, 2, "/>") == 0;
    if (!empty && body[name_end] != '>') {
      result.unread = true;
      return result;
    }
    at = name_end + (empty ? 2 : 1);
    string text;
    const auto close = "</" + name + ">";
    if (!empty) {
      for (;;) {
        const auto markup = body.find('<', at);
        if (markup == string::npos) {
          result.unread = true;
          return result;
        }
        text += DecodeXmlEntities(body.substr(at, markup - at));
        at = markup;
        if (body.compare(at, close.size(), close) == 0) {
          at += close.size();
          break;
        }
        if (!SkipXmlAnnotation(body, at, &text) || at == string::npos) {
          result.unread = true;
          return result;
        }
      }
    }
    if (name == "Code" || name == "Message" || name == "Endpoint" || name == "RequestId" || name == "HostId") {
      result.fields.emplace(name, std::move(text));
    }
  }
  result.unread = true;
  return result;
}

bool ReadXmlError(const XmlErrorDocument& document, FederationServiceError& error, bool body_truncated) {
  if (document.unread && !body_truncated) {
    return false;
  }
  const auto code = document.Field("Code");
  auto message = document.Field("Message");
  if (code.empty() && message.empty()) {
    return false;
  }
  const auto endpoint = document.Field("Endpoint");
  if (!endpoint.empty()) {
    message = FederationWithoutTrailingPeriod(message) + (message.empty() ? "" : ", ") + "endpoint " + endpoint;
  }
  error.error_type = code;
  error.message = message;
  if (error.request_id.empty()) {
    error.request_id = document.Field("RequestId");
  }
  error.extended_request_id = document.Field("HostId");
  return true;
}

string TypeFromCutJson(const string& body) {
  size_t complete = string::npos;
  int64_t depth = 0;
  bool quoted = false;
  bool escaped = false;
  for (size_t at = 0; at < body.size(); at++) {
    const auto c = body[at];
    if (quoted) {
      if (escaped) {
        escaped = false;
      } else if (c == '\\') {
        escaped = true;
      } else if (c == '"') {
        quoted = false;
      }
    } else if (c == '"') {
      quoted = true;
    } else if (c == '{' || c == '[') {
      depth++;
    } else if (c == '}' || c == ']') {
      if (--depth < 0) {
        return string();
      }
    } else if (c == ',' && depth == 1) {
      complete = at;
    }
  }
  FederationServiceError prefix;
  bool parsed = false;
  bool unread = false;
  ReadJsonError(body.substr(0, complete) + "}", prefix, parsed, unread);
  return prefix.error_type;
}

string TruncationNote(const string& body, bool truncated) {
  if (!truncated && body.size() <= FederationHttpStream::MAX_ERROR_BODY_BYTES) {
    return string();
  }
  return StringUtil::Format(", body truncated at %llu bytes",
                            static_cast<unsigned long long>(FederationHttpStream::MAX_ERROR_BODY_BYTES));
}

string Excerpt(const string& body, bool truncated) {
  return body.substr(0, FederationHttpStream::MAX_ERROR_BODY_BYTES) + TruncationNote(body, truncated);
}

string UnparsedAnswer(const FederationHttpResult& answer, const string& excerpt, bool document) {
  const auto head = StringUtil::Lower(excerpt.substr(0, 9));
  const bool html = StringUtil::StartsWith(head, "<html") || StringUtil::StartsWith(head, "<!doctype");
  const auto bytes = static_cast<unsigned long long>(answer.body.size());
  return (document ? StringUtil::Format("a %llu-byte error document whose message could not be read", bytes)
                   : StringUtil::Format("a %llu-byte %s that is not a service error document", bytes,
                                        html ? "HTML answer" : "answer")) +
         TruncationNote(answer.body, answer.body_truncated);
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

string FederationServiceError::Lead() const {
  const auto lead = service.empty() ? operation : service + ":" + operation;
  return target.empty() ? lead : lead + " to " + FederationRedactUrl(target);
}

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
                                                  const string& region, optional_ptr<Logger> logger) {
  FederationServiceError error;
  error.service = service;
  error.operation = operation;
  error.target = target;
  error.status = answer.status;
  error.request_id = answer.request_id;
  bool parsed_json = false;
  bool unread_json_message = false;
  bool counted = false;
  const auto xml = answer.HasAnswer() ? ReadXmlDocument(answer.body) : XmlErrorDocument();
  if (!answer.HasAnswer()) {
    error.message = FederationBodyExcerpt(answer.request_error);
  } else if (ReadJsonError(answer.body, error, parsed_json, unread_json_message) ||
             ReadXmlError(xml, error, answer.body_truncated)) {
    counted = (xml.unread && xml.Field("Message").empty()) ||
              (error.message.empty() && (answer.body_truncated || unread_json_message));
    error.message = counted ? string() : Excerpt(error.message, false);
  } else {
    error.error_type = answer.body_truncated && !parsed_json ? TypeFromCutJson(answer.body) : string();
    counted = true;
  }
  if (counted && (answer.body_truncated || answer.body.find_first_not_of(XML_WHITESPACE) != string::npos)) {
    const auto excerpt = FederationBodyExcerpt(answer.body);
    const bool document = !error.error_type.empty() || (xml.root && (answer.body_truncated || xml.unread));
    error.message = UnparsedAnswer(answer, excerpt, document);
    if (!excerpt.empty()) {
      FEDERATION_LOG_TRACE(logger.get(), FederationMessage(FederationOperation::REQUEST, "%s answered HTTP %d with %s"),
                           error.Lead(), answer.status, error.message);
    }
  }
  if (error.error_type.empty()) {
    error.error_type = TypeName(answer.error_type);
  }
  for (auto* field : {&error.error_type, &error.athena_error_code, &error.request_id, &error.extended_request_id}) {
    *field = FederationSanitizeField(*field);
  }
  error.message = FederationSanitizeDiagnostic(error.message);
  error.hint = SigningHint(error, FederationSanitizeDiagnostic(source), FederationSanitizeDiagnostic(region));
  return error;
}

unordered_map<string, string> FederationServiceErrorInfo(const FederationServiceError& error) {
  return {{FEDERATION_ERROR_STATUS_KEY, to_string(error.status)},
          {FEDERATION_ERROR_TYPE_KEY, error.error_type},
          {FEDERATION_ERROR_MESSAGE_KEY, error.message}};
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
