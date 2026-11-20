// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <string>

namespace duckdb {

enum class FederationAwsService { ATHENA, GLUE, S3 };

constexpr const char* FEDERATION_SERVER_CERT_VERIFICATION_SETTING = "enable_server_cert_verification";
constexpr const char* FEDERATION_CURL_SERVER_CERT_VERIFICATION_SETTING = "enable_curl_server_cert_verification";
constexpr const char* FEDERATION_CA_CERT_FILE_SETTING = "ca_cert_file";
constexpr const char* FEDERATION_HTTP_PROXY_SETTING = "http_proxy";
constexpr const char* const FEDERATION_CA_BUNDLE_ENV_VARS[] = {"CURL_CA_BUNDLE", "SSL_CERT_FILE", "SSL_CERT_DIR"};

enum class FederationHttpBackend { CURL, HTTPLIB };

enum class FederationProxySource { NONE, SETTING, SECRET, PARAMETERS };

struct FederationCertVerificationState {
  FederationHttpBackend backend = FederationHttpBackend::CURL;
  bool curl_setting = true;
  bool httplib_setting = false;
  bool secret_verify_ssl_present = false;
  bool secret_verify_ssl = true;
  std::string secret_name;
  bool ca_cert_file_overridden = false;
  std::string ca_cert_env_var;
  FederationProxySource proxy_source = FederationProxySource::NONE;
};

bool FederationHttpBackendFromUtilName(const std::string& util_name, FederationHttpBackend& backend);

struct FederationEndpointCheck {
  bool ok = false;
  std::string error;
  std::string bypassed_refusal;
  bool refusal_bypassable = false;
};

FederationEndpointCheck FederationValidateServiceEndpoint(const std::string& endpoint, FederationAwsService service,
                                                          const std::string& region);

FederationEndpointCheck FederationCheckSignedTransport(const std::string& endpoint, FederationAwsService service,
                                                       const std::string& region,
                                                       const FederationCertVerificationState& cert,
                                                       bool allow_unlisted_endpoint = false);

}
