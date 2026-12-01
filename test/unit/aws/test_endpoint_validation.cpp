// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "aws/endpoint_validation.hpp"
#include "unit.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

const auto ATHENA = FederationAwsService::ATHENA;
const auto GLUE = FederationAwsService::GLUE;

bool Ok(const std::string& endpoint, FederationAwsService service = ATHENA, const std::string& region = "us-east-1") {
  return FederationValidateServiceEndpoint(endpoint, service, region).ok;
}

std::string Why(const std::string& endpoint, FederationAwsService service = ATHENA,
                const std::string& region = "us-east-1") {
  return FederationValidateServiceEndpoint(endpoint, service, region).error;
}

}

FED_TEST(AllowlistAcceptsEveryDocumentedForm) {
  Check(Ok("https://glue-fips.us-east-1.amazonaws.com", GLUE), "glue fips");
  Check(Ok("https://glue.cn-northwest-1.amazonaws.com.cn", GLUE, "cn-northwest-1"), "glue China");
  Check(Ok("https://athena-fips.cn-north-1.amazonaws.com.cn", ATHENA, "cn-north-1"), "fips China");
  Check(Ok("https://athena-fips.us-east-1.api.aws"), "fips dual-stack");
  Check(Ok("https://glue.us-east-1.api.aws", GLUE), "glue dual-stack");
  Check(Ok("https://vpce-0abc.glue.cn-north-1.vpce.amazonaws.com.cn", GLUE, "cn-north-1"), "China VPC endpoint");
  Check(Ok("https://vpce-0abc-xyz.glue.us-east-1.vpce.amazonaws.com", GLUE), "glue VPC endpoint");
}

FED_TEST(AllowlistRefusesPathQueryAndFragment) {
  for (auto endpoint : {"https://athena.us-east-1.amazonaws.com/", "https://athena.us-east-1.amazonaws.com/some/path",
                        "https://athena.us-east-1.amazonaws.com?x=1", "https://athena.us-east-1.amazonaws.com#frag",
                        "https://athena.us-east-1.amazonaws.com:443/path"}) {
    Check(Contains(Why(endpoint), "a path, query or fragment is not allowed"), std::string("refuses ") + endpoint);
  }
}

FED_TEST(AllowlistIsCaseInsensitiveOnSchemeAndRegion) {
  Check(Ok("HTTPS://athena.us-east-1.amazonaws.com"), "upper-case scheme");
  Check(Ok("https://athena.us-east-1.amazonaws.com", ATHENA, "US-EAST-1"), "upper-case region argument");
  Check(Contains(Why("https://x.example", ATHENA, "US-EAST-1"), "for region us-east-1"),
        "the message names the lower-cased region");
}

FED_TEST(AllowlistRefusesMalformedVpcEndpoints) {
  Check(!Ok("https://vpce-.athena.us-east-1.vpce.amazonaws.com"), "vpce- with no id");
  Check(!Ok("https://vpc-0abc.athena.us-east-1.vpce.amazonaws.com"), "id without the vpce- prefix");
  Check(!Ok("https://vpce-0abc.glue.us-east-1.vpce.amazonaws.com"), "VPC endpoint for the other service");
  Check(!Ok("https://vpce-0abc.athena.us-west-2.vpce.amazonaws.com"), "VPC endpoint for another region");
  Check(!Ok("https://vpce-0abc.athena.us-east-1.vpcx.amazonaws.com"), "wrong vpce label");
  Check(!Ok("https://vpce-0abc.athena.us-east-1.vpce.amazonaws.net"), "wrong TLD");
  Check(!Ok("https://vpce-0abc.athena.us-east-1.vpce.amazonaws.com.de"), "seventh label that is not cn");
  Check(!Ok("https://vpce-0abc.athena.us-east-1.vpce.example.com"), "not amazonaws");
  Check(!Ok("https://a.vpce-0abc.athena.us-east-1.vpce.amazonaws.com.cn"), "too many labels");
}

FED_TEST(AllowlistRefusalReasons) {
  Check(Contains(Why("ftp://athena.us-east-1.amazonaws.com"), "the scheme must be https"), "scheme reason");
  Check(Contains(Why("https://"), "the host is empty"), "empty authority reason");
  Check(Contains(Why("https:///path"), "the host is empty"), "empty authority before a path");
  Check(Contains(Why("https://:443"), "the host is empty"), "port with no host");
  Check(Contains(Why("https://a@athena.us-east-1.amazonaws.com"), "a userinfo component is not allowed"),
        "userinfo reason");
  Check(Contains(Why("https://[::1]"), "an IP address literal is not allowed"), "IPv6 literal reason");
  Check(Contains(Why("https://[::1]:443"), "an IP address literal is not allowed"), "IPv6 literal with port");
  Check(Contains(Why("https://athena.us-east-1.amazonaws.com:443:443"), "the host is malformed"), "two colons reason");
  Check(Contains(Why("https://athena.us-east-1.amazonaws.com:80"), "only port 443 is allowed"), "port reason");
  Check(Contains(Why("https://athena.us-east-1.amazonaws.com."), "a trailing dot in the host is not allowed"),
        "trailing dot reason");
  Check(Contains(Why("https://192.168.1.1:443"), "an IP address literal is not allowed"), "IPv4 with port");
  Check(Contains(Why("https://athena.example", GLUE), "the host is not an AWS glue endpoint for region us-east-1"),
        "off-allowlist reason names the service");
}

FED_TEST(AllowlistIpv4DetectionIsStrict) {
  Check(Contains(Why("https://1.2.3"), "is not an AWS athena endpoint"), "three labels");
  Check(Contains(Why("https://1..2.3"), "the host is malformed"), "an empty label is a shape refusal");
  Check(Contains(Why("https://1.2.3.a"), "is not an AWS athena endpoint"), "non-digit label");
  Check(Contains(Why("https://1.2.3.4.5"), "is not an AWS athena endpoint"), "five labels");
}

FED_TEST(AllowlistMessageNamesSettingAndPatterns) {
  auto athena = Why("https://x.example");
  Check(Contains(athena,
                 "endpoint 'https://x.example' is not allowed by the athena_endpoint "
                 "setting"),
        "athena message names the setting: " + athena);
  auto glue = Why("https://x.example", GLUE, "eu-west-1");
  Check(Contains(glue, "the athena_glue_endpoint setting"), "glue message names the setting: " + glue);
  Check(Contains(glue, "glue.eu-west-1.amazonaws.com, glue-fips.eu-west-1.amazonaws.com") &&
            Contains(glue, "vpce-*.glue.eu-west-1.vpce.amazonaws.com"),
        "glue message lists the allowed patterns: " + glue);
  Check(FederationValidateServiceEndpoint("https://athena.us-east-1.amazonaws.com", ATHENA, "us-east-1").error.empty(),
        "an accepted endpoint carries no error");
}

FED_TEST(AllowlistAdmitsPort443Only) {
  Check(Contains(Why("https://athena.us-east-1.amazonaws.com:444"), "only port 443 is allowed"),
        "another port is refused");
  Check(Contains(Why("https://athena.us-east-1.amazonaws.com:443000"), "only port 443 is allowed"),
        "a port of more than five digits is refused outright");
}

FED_TEST(TransportGateNamesAnUnnamedSecretGenerically) {
  FederationCertVerificationState cert;
  cert.secret_verify_ssl_present = true;
  cert.secret_verify_ssl = false;
  auto check = FederationCheckSignedTransport("https://athena.us-east-1.amazonaws.com", ATHENA, "us-east-1", cert);
  Check(!check.ok, "verify_ssl false refused");
  Check(Contains(check.error, "while a matching http secret sets verify_ssl=false"),
        "an unnamed secret is described generically: " + check.error);
}

FED_TEST(TransportGateEscapePermitsUnlistedEndpointsOnly) {
  FederationCertVerificationState cert;
  const std::string unlisted = "https://athena.unlisted.example";
  const std::string mock = "http://127.0.0.1:19000";
  const std::string listed = "https://athena.us-west-2.amazonaws.com";
  Check(!FederationCheckSignedTransport(unlisted, ATHENA, "us-west-2", cert).ok,
        "default-off: an unlisted endpoint is refused");
  auto escaped = FederationCheckSignedTransport(unlisted, ATHENA, "us-west-2", cert, true);
  Check(escaped.ok && escaped.error.empty(), "escape on: an unlisted https endpoint is permitted");
  Check(Contains(escaped.bypassed_refusal, "is not allowed"), "the bypass carries the refusal it overrode");
  Check(FederationCheckSignedTransport(mock, ATHENA, "us-west-2", cert, true).ok,
        "escape on: a local mock http endpoint is permitted");
  cert.curl_setting = false;
  auto cert_off = FederationCheckSignedTransport(mock, ATHENA, "us-west-2", cert, true);
  Check(!cert_off.ok && Contains(cert_off.error, "certificate verification is off"),
        "escape on: cert verification off is still refused");
  Check(cert_off.bypassed_refusal.empty(), "a refused check reports no bypass");
  cert.curl_setting = true;
  auto listed_on = FederationCheckSignedTransport(listed, ATHENA, "us-west-2", cert, true);
  Check(listed_on.ok && listed_on.bypassed_refusal.empty(), "a listed endpoint is not reported as bypassed");
}

FED_TEST(TransportGateEscapeKeepsShapeRefusals) {
  FederationCertVerificationState cert;
  for (const auto* bad :
       {"https://athena.unlisted.example/stage", "https://user@athena.us-west-2.amazonaws.com",
        "https://athena.us-west-2.amazonaws.com:443:443", "https://athena.us-west-2.amazonaws.com:8x0",
        "ftp://athena.us-west-2.amazonaws.com", "https://athena.us-west-2.amazonaws.com:70000",
        "https://athena.us-west-2.amazonaws.com:99999999999", "https://my mock:19000", "https://my%6dock:19000",
        "https://.example:19000", "https://a..b:19000"}) {
    auto check = FederationCheckSignedTransport(bad, ATHENA, "us-west-2", cert, true);
    Check(!check.ok, std::string("escape on: a malformed endpoint is still refused: ") + bad);
    Check(check.bypassed_refusal.empty(), "a refused endpoint reports no bypass");
    Check(Contains(check.error, "does not lift this check"),
          "the refusal says the escape does not cover it: " + check.error);
  }
  auto mock = FederationCheckSignedTransport("http://127.0.0.1:19000", ATHENA, "us-west-2", cert, true);
  Check(mock.ok && Contains(mock.bypassed_refusal, "the scheme must be https"),
        "escape on: the local-mock combination is permitted and the bypass names the scheme");
  Check(FederationCheckSignedTransport("https://athena.us-west-2.amazonaws.com:65535", ATHENA, "us-west-2", cert, true)
            .ok,
        "escape on: the highest real port is still bypassable");
}

FED_TEST(TransportGateDefaultsAreSafe) {
  FederationCertVerificationState cert;
  Check(cert.backend == FederationHttpBackend::CURL && cert.curl_setting && !cert.httplib_setting,
        "defaults mirror httpfs: curl, curl verification on, httplib off");
  Check(FederationCheckSignedTransport("https://glue.us-east-1.amazonaws.com", GLUE, "us-east-1", cert).ok,
        "the default state passes");
  cert.backend = FederationHttpBackend::HTTPLIB;
  auto check = FederationCheckSignedTransport("https://glue.us-east-1.amazonaws.com", GLUE, "us-east-1", cert);
  Check(!check.ok && Contains(check.error, "SET enable_server_cert_verification=true"),
        "httplib at its default is refused: " + check.error);
}
