// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "diagnostics/log_redaction.hpp"

#include <cctype>

namespace duckdb {

const char* const FEDERATION_REDACTED_VALUE = "<redacted>";

namespace {

std::string ToLower(const std::string& text) {
  std::string out;
  out.reserve(text.size());
  for (char c : text) {
    out.push_back(static_cast<char>(std::tolower(static_cast<unsigned char>(c))));
  }
  return out;
}

}  // namespace

bool FederationHeaderValueIsSensitive(const std::string& name) {
  const std::string lower = ToLower(name);
  return lower == "authorization" || lower == "proxy-authorization" || lower == "x-amz-security-token" ||
         lower == "cookie";
}

std::string FederationRedactHeader(const std::string& name, const std::string& value) {
  return name + "=" + (FederationHeaderValueIsSensitive(name) ? FEDERATION_REDACTED_VALUE : value);
}

std::string FederationRedactHeaderLine(const std::vector<std::pair<std::string, std::string>>& headers) {
  std::string line;
  for (const auto& header : headers) {
    if (!line.empty()) {
      line += ", ";
    }
    line += FederationRedactHeader(header.first, header.second);
  }
  return line;
}

std::string FederationRedactUrl(const std::string& url) {
  const auto fragment = url.find('#');
  std::string out = fragment == std::string::npos ? url : url.substr(0, fragment);
  const auto query = out.find('?');
  if (query != std::string::npos) {
    out = out.substr(0, query) + "?" + FEDERATION_REDACTED_VALUE;
  }
  const auto scheme_end = out.find("://");
  if (scheme_end != std::string::npos) {
    const auto authority_start = scheme_end + 3;
    const auto path_start = out.find('/', authority_start);
    const auto at = out.rfind('@', path_start == std::string::npos ? std::string::npos : path_start);
    if (at != std::string::npos && at >= authority_start) {
      out = out.substr(0, authority_start) + FEDERATION_REDACTED_VALUE + "@" + out.substr(at + 1);
    }
  }
  return out;
}

std::string FederationRequestStatusText(int status, const std::string& reason, const std::string& error) {
  if (status < 0) {
    return "no answer (" + (error.empty() ? std::string("did not answer") : error) + ")";
  }
  std::string text = std::to_string(status);
  if (!reason.empty()) {
    text += " " + reason;
  }
  if (!error.empty()) {
    text += " (transfer ended: " + error + ")";
  }
  return text;
}

std::string FederationRequestTraceLine(const std::string& method, const std::string& url,
                                       const std::string& status_text, long long elapsed_ms,
                                       const std::string& request_id,
                                       const std::vector<std::pair<std::string, std::string>>& headers) {
  std::string line =
      method + " " + FederationRedactUrl(url) + " -> " + status_text + " in " + std::to_string(elapsed_ms) + " ms";
  if (!request_id.empty()) {
    line += "; request-id=" + request_id;
  }
  line += "; headers: [" + FederationRedactHeaderLine(headers) + "]";
  return line;
}

}  // namespace duckdb
