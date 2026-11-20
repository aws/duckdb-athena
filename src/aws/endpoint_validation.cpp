// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "aws/endpoint_validation.hpp"

#include <cctype>
#include <cstddef>
#include <vector>

namespace duckdb {

namespace {

std::string ToLower(const std::string& text) {
  std::string out;
  out.reserve(text.size());
  for (char c : text) {
    out.push_back(static_cast<char>(std::tolower(static_cast<unsigned char>(c))));
  }
  return out;
}

std::vector<std::string> SplitLabels(const std::string& host) {
  std::vector<std::string> labels;
  std::string current;
  for (char c : host) {
    if (c == '.') {
      labels.push_back(current);
      current.clear();
    } else {
      current.push_back(c);
    }
  }
  labels.push_back(current);
  return labels;
}

bool IsIpv4Literal(const std::string& host) {
  const auto labels = SplitLabels(host);
  if (labels.size() != 4) {
    return false;
  }
  for (const auto& label : labels) {
    if (label.empty()) {
      return false;
    }
    for (char c : label) {
      if (std::isdigit(static_cast<unsigned char>(c)) == 0) {
        return false;
      }
    }
  }
  return true;
}

constexpr const char* HTTPS_PORT = "443";

const char* ServiceToken(FederationAwsService service) {
  switch (service) {
    case FederationAwsService::ATHENA:
      return "athena";
    case FederationAwsService::S3:
      return "s3";
    default:
      return "glue";
  }
}

std::string SettingLabel(FederationAwsService service) {
  switch (service) {
    case FederationAwsService::ATHENA:
      return "the athena_endpoint setting";
    case FederationAwsService::S3:
      return "the Athena result location";
    default:
      return "the athena_glue_endpoint setting";
  }
}

std::string AllowedPatterns(const std::string& svc, const std::string& region) {
  return "It must be https and an AWS " + svc + " host for region " + region + ": " + svc + "." + region +
         ".amazonaws.com, " + svc + "-fips." + region +
         ".amazonaws.com, the .amazonaws.com.cn and .api.aws forms "
         "of those, or a VPC endpoint vpce-*." +
         svc + "." + region + ".vpce.amazonaws.com.";
}

bool HostOnAllowlist(const std::string& host, const std::string& svc, const std::string& region) {
  const std::string base = svc + "." + region;
  const std::string fips = svc + "-fips." + region;
  const std::string exact[] = {
      base + ".amazonaws.com",    fips + ".amazonaws.com", base + ".amazonaws.com.cn",
      fips + ".amazonaws.com.cn", base + ".api.aws",       fips + ".api.aws",
  };
  for (const auto& candidate : exact) {
    if (host == candidate) {
      return true;
    }
  }
  const auto labels = SplitLabels(host);
  if ((labels.size() == 6 || labels.size() == 7) && labels[0].rfind("vpce-", 0) == 0 && labels[0].size() > 5 &&
      labels[1] == svc && labels[2] == region && labels[3] == "vpce" && labels[4] == "amazonaws" &&
      labels[5] == "com" && (labels.size() == 6 || labels[6] == "cn")) {
    return true;
  }
  return false;
}

bool IsWellFormedPort(const std::string& port) {
  bool well_formed = !port.empty() && port.size() <= 5 && port[0] != '0';
  for (char c : port) {
    well_formed = well_formed && std::isdigit(static_cast<unsigned char>(c)) != 0;
  }
  return well_formed && std::stoi(port) <= 65535;
}

std::string SecretLabel(const FederationCertVerificationState& cert) {
  return cert.secret_name.empty() ? "a matching http secret" : "http secret '" + cert.secret_name + "'";
}

std::string UnverifiedRefusal(const FederationCertVerificationState& cert, bool is_curl) {
  if (cert.secret_verify_ssl_present) {
    return SecretLabel(cert) +
           " sets verify_ssl=false, and the session token and governed rows must travel on a verified connection. "
           "Recreate that secret with VERIFY_SSL true.";
  }
  const char* setting =
      is_curl ? FEDERATION_CURL_SERVER_CERT_VERIFICATION_SETTING : FEDERATION_SERVER_CERT_VERIFICATION_SETTING;
  return "server TLS certificate verification is off for the active httpfs client, and the session token and governed "
         "rows must not travel on an unverified connection. SET " +
         std::string(setting) + "=true to turn it back on.";
}

std::string PinnedTransportRefusal(const FederationCertVerificationState& cert) {
  const std::string capture =
      ", and a client-chosen CA lets a proxy or an attacker on the path present a forged certificate for the AWS "
      "endpoint and capture the session token and governed rows.";
  if (cert.ca_cert_file_overridden) {
    return std::string(FEDERATION_CA_CERT_FILE_SETTING) + " overrides the system trust store" + capture + " RESET " +
           FEDERATION_CA_CERT_FILE_SETTING + " to restore the system trust store.";
  }
  if (!cert.ca_cert_env_var.empty()) {
    return "the environment variable " + cert.ca_cert_env_var + " overrides the system trust store" + capture +
           " Unset " + cert.ca_cert_env_var + " before launching.";
  }
  const std::string direct =
      ", and the signed request keeps the operator's route as defense in depth beside the trust-anchor pin.";
  if (cert.proxy_source == FederationProxySource::SECRET) {
    return SecretLabel(cert) + " sets an http_proxy" + direct + " Recreate that secret without an http_proxy key.";
  }
  if (cert.proxy_source == FederationProxySource::SETTING) {
    return std::string(FEDERATION_HTTP_PROXY_SETTING) + " redirects it to a client-chosen proxy" + direct + " RESET " +
           FEDERATION_HTTP_PROXY_SETTING + " to restore the operator's default.";
  }
  if (cert.proxy_source == FederationProxySource::PARAMETERS) {
    return "the effective http_proxy redirects it to a client-chosen proxy" + direct +
           " Reset http_proxy or recreate the matching http secret with the operator's proxy.";
  }
  return std::string();
}

}

FederationEndpointCheck FederationValidateServiceEndpoint(const std::string& endpoint, FederationAwsService service,
                                                          const std::string& region) {
  const std::string svc = ServiceToken(service);
  const std::string region_lc = ToLower(region);
  FederationEndpointCheck result;
  auto message = [&](const std::string& why) {
    return "endpoint '" + endpoint + "' is not allowed by " + SettingLabel(service) + ": " + why + ". " +
           AllowedPatterns(svc, region_lc);
  };
  auto reject = [&](const std::string& why) {
    result.ok = false;
    result.refusal_bypassable = false;
    result.error = message(why);
    return result;
  };
  std::string bypassable_why;
  auto note_bypassable = [&](const std::string& why) {
    if (bypassable_why.empty()) {
      bypassable_why = why;
    }
  };

  const std::string lower = ToLower(endpoint);
  std::size_t scheme_size = 0;
  if (lower.rfind("https://", 0) == 0) {
    scheme_size = 8;
  } else if (lower.rfind("http://", 0) == 0) {
    scheme_size = 7;
    note_bypassable("the scheme must be https");
  } else {
    return reject("the scheme must be https");
  }

  const std::string rest = endpoint.substr(scheme_size);
  const std::size_t delim = rest.find_first_of("/?#");
  const std::string authority = delim == std::string::npos ? rest : rest.substr(0, delim);
  if (authority.empty()) {
    return reject("the host is empty");
  }
  if (delim != std::string::npos) {
    return reject("a path, query or fragment is not allowed, only the bare https://host");
  }
  if (authority.find('@') != std::string::npos) {
    return reject("a userinfo component is not allowed");
  }
  if (authority.find('[') != std::string::npos || authority.find(']') != std::string::npos) {
    return reject("an IP address literal is not allowed");
  }

  std::string host = authority;
  std::string port = HTTPS_PORT;
  const std::size_t colon = authority.find(':');
  if (colon != std::string::npos) {
    if (authority.find(':', colon + 1) != std::string::npos) {
      return reject("the host is malformed");
    }
    host = authority.substr(0, colon);
    port = authority.substr(colon + 1);
  }
  if (port != HTTPS_PORT) {
    if (!IsWellFormedPort(port)) {
      return reject(std::string("only port ") + HTTPS_PORT + " is allowed");
    }
    note_bypassable(std::string("only port ") + HTTPS_PORT + " is allowed");
  }
  if (host.empty()) {
    return reject("the host is empty");
  }
  host = ToLower(host);
  if (host.back() == '.') {
    return reject("a trailing dot in the host is not allowed");
  }
  if (host.front() == '.' || host.find("..") != std::string::npos) {
    return reject("the host is malformed");
  }
  for (char c : host) {
    if (std::isalnum(static_cast<unsigned char>(c)) == 0 && c != '-' && c != '.' && c != '_') {
      return reject("the host is malformed");
    }
  }
  if (IsIpv4Literal(host)) {
    note_bypassable("an IP address literal is not allowed");
  } else if (!HostOnAllowlist(host, svc, region_lc)) {
    note_bypassable("the host is not an AWS " + svc + " endpoint for region " + region_lc);
  }
  if (!bypassable_why.empty()) {
    result.ok = false;
    result.refusal_bypassable = true;
    result.error = message(bypassable_why);
    return result;
  }
  result.ok = true;
  return result;
}

bool FederationHttpBackendFromUtilName(const std::string& util_name, FederationHttpBackend& backend) {
  if (util_name == "HTTPFS-Curl") {
    backend = FederationHttpBackend::CURL;
    return true;
  }
  if (util_name == "HTTPFS") {
    backend = FederationHttpBackend::HTTPLIB;
    return true;
  }
  return false;
}

FederationEndpointCheck FederationCheckSignedTransport(const std::string& endpoint, FederationAwsService service,
                                                       const std::string& region,
                                                       const FederationCertVerificationState& cert,
                                                       bool allow_unlisted_endpoint) {
  auto check = FederationValidateServiceEndpoint(endpoint, service, region);
  if (!check.ok) {
    if (!allow_unlisted_endpoint) {
      return check;
    }
    if (!check.refusal_bypassable) {
      check.error += " The athena_allow_unlisted_endpoint setting does not lift this check.";
      return check;
    }
    check.bypassed_refusal = check.error;
    check.error.clear();
    check.ok = true;
  }
  const bool is_curl = cert.backend == FederationHttpBackend::CURL;
  const bool backend_on = is_curl ? cert.curl_setting : cert.httplib_setting;
  const bool verified = cert.secret_verify_ssl_present ? cert.secret_verify_ssl : backend_on;
  const std::string refusal = verified ? PinnedTransportRefusal(cert) : UnverifiedRefusal(cert, is_curl);
  if (!refusal.empty()) {
    check.ok = false;
    check.bypassed_refusal.clear();
    check.error = "cannot send a signed request to '" + endpoint + "' while " + refusal;
  }
  return check;
}

}
