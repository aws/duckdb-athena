// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "aws/credentials.hpp"
#include "aws/endpoint_validation.hpp"
#include "duckdb.hpp"
#include "duckdb/common/http_util.hpp"
#include "duckdb/common/pair.hpp"
#include "duckdb/main/client_context.hpp"
#include "transport/http_transport.hpp"

namespace duckdb {

struct FederationSignedRequest {
  string canonical_request;
  string string_to_sign;
  string credential_scope;
  string signed_headers;
  string payload_hash;
  string signature;
  string authorization;
  vector<pair<string, string>> headers;
};

struct FederationSignRequestInput {
  string method = "POST";
  string url;
  string payload;
  string service;
  string region;
  string amz_date;
  vector<pair<string, string>> headers;
};

string FederationUriEncode(const string& input, bool encode_slash);

string FederationCanonicalQueryString(const string& query);

string FederationAmzDateNow();

int64_t FederationSigningClockOffsetSeconds();

void FederationSetSigningClockOffset(int64_t seconds);

string FederationSha256Hex(DatabaseInstance& db, const string& payload);

FederationSignedRequest FederationSignV4(DatabaseInstance& db, const FederationAwsCredentials& credentials,
                                         const FederationSignRequestInput& request);

class FederationCaCertFileSnapshot {
 public:
  explicit FederationCaCertFileSnapshot(ClientContext& context);
  const string& RequireUnchanged(ClientContext& context) const;

 private:
  string value_;
};

FederationHttpTransport FederationRequireSignedTransport(ClientContext& context, const string& endpoint,
                                                         const string& request_url, FederationAwsService service,
                                                         const string& region,
                                                         const FederationCaCertFileSnapshot* ca_cert_file = nullptr);

FederationHttpTransport FederationRequireSignedSession(ClientContext& context, const string& endpoint,
                                                       const string& request_url, FederationAwsService service,
                                                       const string& region,
                                                       const FederationCaCertFileSnapshot* ca_cert_file = nullptr);

}
