// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <string>
#include <utility>
#include <vector>

namespace duckdb {

extern const char* const FEDERATION_REDACTED_VALUE;

bool FederationHeaderValueIsSensitive(const std::string& name);

std::string FederationRedactHeader(const std::string& name, const std::string& value);

std::string FederationRedactHeaderLine(const std::vector<std::pair<std::string, std::string>>& headers);

std::string FederationRedactUrl(const std::string& url);

std::string FederationRequestStatusText(int status, const std::string& reason, const std::string& error);

std::string FederationRequestTraceLine(const std::string& method, const std::string& url,
                                       const std::string& status_text, long long elapsed_ms,
                                       const std::string& request_id,
                                       const std::vector<std::pair<std::string, std::string>>& headers);

}  // namespace duckdb
