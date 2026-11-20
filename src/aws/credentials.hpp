// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <functional>

#include "aws/endpoint_validation.hpp"
#include "duckdb.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/pair.hpp"
#include "duckdb/main/client_context.hpp"
#include "transport/http_transport.hpp"

namespace duckdb {

constexpr const char* FEDERATION_SECRET_RECIPE =
    "CREATE SECRET name (TYPE aws, KEY_ID '...', SECRET '...', SESSION_TOKEN '...') and attach with Secret 'name'";

struct FederationAwsCredentials {
  string access_key_id;
  string secret_access_key;
  string session_token;
  string region;
  string secret_name;
  string secret_storage;
  string source;
};

FederationAwsCredentials FederationResolveAwsCredentials(ClientContext& context, const string& region_override,
                                                         const string& secret_name = string());

struct FederationCredentialBinding;

class FederationCredentialProvider {
 public:
  FederationCredentialProvider();
  FederationCredentialProvider(string region, string secret_name);

  FederationAwsCredentials Get(ClientContext& context);

 private:
  FederationAwsCredentials Resolve(ClientContext& context);

  string region_;
  string secret_name_;
  shared_ptr<FederationCredentialBinding> binding_;
};

bool FederationRecoverSignedRequest(ClientContext& context, const FederationAwsCredentials& used,
                                    const FederationHttpResult& answer);

struct FederationSignedAnswer {
  FederationHttpResult answer;
  FederationAwsCredentials credentials;
};

FederationSignedAnswer FederationSendSigned(
    ClientContext& context, FederationCredentialProvider& provider,
    const std::function<FederationHttpResult(const FederationAwsCredentials& credentials)>& send, bool cleanup = false);

}
