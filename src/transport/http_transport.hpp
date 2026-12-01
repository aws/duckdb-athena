// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <functional>
#include <variant>

#include "duckdb.hpp"
#include "duckdb/common/http_util.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/http/http_transport_manager.hpp"
#include "transport/clock.hpp"

namespace duckdb {

class ExtensionLoader;

struct HTTPResponse;

class FederationHttpTransport {
 public:
  FederationHttpTransport(HTTPTransportManager::Session session, string url);
  FederationHttpTransport(unique_ptr<HTTPParams> params, string url);

  HTTPParams& Parameters();
  void ValidateUrl(const string& url) const;
  unique_ptr<HTTPResponse> Request(BaseRequest& request);
  void Invalidate() noexcept;

  void SetLogger(shared_ptr<Logger> logger) { logger_ = std::move(logger); }

 private:
  std::variant<HTTPTransportManager::Session, unique_ptr<HTTPParams>> transport_;
  string url_;
  shared_ptr<Logger> logger_;
};

struct FederationHttpCapability {
  string util_name;
  bool tls = false;
  bool post = false;
};
FederationHttpCapability FederationHttpCapabilities(DatabaseInstance& db);

struct FederationHttpResult {
  int status = -1;
  string body;
  string request_error;
  string request_id;
  string reason;
  string retry_after;
  string content_range;
  string date;
  string error_type;
  int64_t declared_bytes = -1;
  bool body_truncated = false;

  bool HasAnswer() const { return status >= 0; }

  bool SizeConfirmed() const { return declared_bytes >= 0 && NumericCast<int64_t>(body.size()) == declared_bytes; }
};

enum class FederationTransportRetries : uint8_t { DUCKDB, NONE };

FederationHttpResult FederationHttpGet(optional_ptr<ClientContext> context, const string& url,
                                       const vector<pair<string, string>>& headers, FederationTransportRetries retries,
                                       FederationHttpTransport session);

string FederationIncompleteBody(const FederationHttpResult& result, const string& what);

void FederationParseContentRange(const string& raw, int64_t& start, int64_t& total);

int64_t DeclaredContentLength(const HTTPResponse& response);

bool FederationParseHttpDate(const string& value, timestamp_t& out);

FederationHttpResult FederationHttpPost(optional_ptr<ClientContext> context, const string& url, const string& body,
                                        const string& content_type, const vector<pair<string, string>>& extra_headers,
                                        FederationTransportRetries retries, FederationHttpTransport session);

string FederationResponseRequestId(const HTTPResponse& response);

string FederationResponseDate(const HTTPResponse& response);

string FederationResponseErrorType(const HTTPResponse& response);

string FederationResponseRetryAfter(const HTTPResponse& response);

enum class FederationRetryJitter : uint8_t { NONE, FULL, EQUAL };

struct FederationRetryPolicy {
  idx_t attempts;
  idx_t base_ms;
  idx_t cap_ms;
  idx_t retry_after_cap_ms;
  FederationRetryJitter jitter;
  bool honor_retry_after;
  idx_t nap_ms;
  bool cleanup = false;
};

constexpr idx_t FEDERATION_RETRY_NAP_MS = 50;
constexpr idx_t FEDERATION_RETRY_BASE_MS = 1000;
constexpr idx_t FEDERATION_RETRY_CAP_MS = 2000;
constexpr idx_t FEDERATION_RETRY_AFTER_CAP_MS = 20000;

FederationRetryPolicy FederationTransientRetryPolicy(idx_t attempts);

void FederationSleepInterruptibly(ClientContext& context, idx_t delay_ms, idx_t nap_ms);

struct FederationRetryVerdict {
  string failure;
  unordered_map<string, string> info;
  bool retryable = false;
  bool throttled = false;
};

class FederationThrottleTally : public ClientContextState {
 public:
  static idx_t Count(ClientContext& context);
  static void Add(ClientContext& context);

 private:
  atomic<idx_t> throttles_{0};
};

inline bool IsHttpSuccess(int status) { return status >= 200 && status < 300; }

inline bool IsHttpClientError(int status) { return status >= 400 && status < 500; }

bool FederationRetryableStatus(int status);

bool FederationThrottledCode(const string& code);

FederationRetryVerdict FederationRetryClassification(const FederationHttpResult& result);

FederationRetryVerdict FederationRetryVerdictByStatus(const FederationHttpResult& result, const string& operation,
                                                      optional_ptr<Logger> logger = nullptr);

idx_t FederationRetryAfterMs(const string& header, idx_t cap_ms);

idx_t FederationRetryDelayMs(ClientContext& context, const FederationRetryPolicy& policy, idx_t attempt,
                             const string& retry_after);

FederationHttpResult FederationRetryRequest(
    ClientContext& context, const FederationRetryPolicy& policy, const string& what, const string& operation,
    const std::function<FederationHttpResult()>& send,
    const std::function<FederationRetryVerdict(const FederationHttpResult&)>& classify = {});

struct FederationRequestMetrics {
  static constexpr const char* REQUESTS = "athena.requests";
  static constexpr const char* REQUEST_TIME = "athena.request_time";
  static constexpr const char* RETRIES = "athena.retries";
  static void Register(ExtensionLoader& loader);
  static void Record(optional_ptr<ClientContext> context, idx_t requests, idx_t retries, idx_t elapsed_ns) noexcept;
  static void RecordRetry(ClientContext& context) noexcept { Record(&context, 0, 1, 0); }
};

}
