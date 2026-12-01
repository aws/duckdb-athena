// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "aws/athena_client.hpp"
#include "fixture.hpp"
#include "signed_get.hpp"
#include "unit.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

FederationAthenaConfig SignedGetConfig() {
  FederationAthenaConfig config;
  config.region = "us-east-1";
  config.athena_endpoint = "https://athena.us-east-1.amazonaws.com";
  config.credentials = make_shared_ptr<FederationCredentialProvider>(config.region, "fedtest_identity");
  return config;
}

FederationSignedGetRequest SignedGet(ClientContext& context, const FederationAthenaConfig& config) {
  return RefusingSignedGet(context, config, config.athena_endpoint + "/result");
}

}

FED_TEST(AthenaSignedGetDirectInitialUseRefusesForbiddenTransport) {
  for (const string setting : {"http_proxy", "verify_ssl"}) {
    FedTestDB t;
    DBConfig::GetConfig(t.Instance()).AddExtensionOption("ca_cert_file", "fedtest", LogicalType::VARCHAR, Value(""));
    t.Query("SET ca_cert_file = '/nonexistent/fedtest/ca.pem'");
    if (setting == "verify_ssl") {
      t.Query("CREATE SECRET insecure (TYPE http, VERIFY_SSL false, SCOPE 'https://athena.us-east-1.amazonaws.com')");
    } else {
      t.Query("SET http_proxy = 'proxy.fedtest.example:8080'");
    }
    t.InTransaction([&](ClientContext& context) {
      CheckThrows([&] { SignedGet(context, SignedGetConfig()); }, setting,
                  "direct first request refuses " + setting + " before returning signed headers");
    });
    Check(t.http->Requests().empty(), "refused helper does not send a request");
  }
}

FED_TEST(AthenaSignedGetDirectInitialUseSendsSignedRequest) {
  for (const string ca : {"", "/nonexistent/fedtest/ca.pem"}) {
    FedTestDB t;
    DBConfig::GetConfig(t.Instance()).AddExtensionOption("ca_cert_file", "fedtest", LogicalType::VARCHAR, Value(""));
    t.Query("SET ca_cert_file = '" + ca + "'");
    t.http->SetHandler([](const RecordedRequest&) {
      auto response = FakeResponse::Json("x");
      response.SetHeader("Content-Length", "1");
      return response;
    });
    t.InTransaction([&](ClientContext& context) {
      auto request = SignedGet(context, SignedGetConfig());
      request.sign = []() -> vector<std::pair<string, string>> {
        throw InvalidInputException("initial request must use prepared headers");
      };
      FederationHttpStream stream(context, std::move(request), 1024);
      stream.Start();
      char body[2] = {};
      Check(stream.Read(body, sizeof(body)) == 1, "valid direct helper supplies the first response");
      CheckEq(string(body, 1), "x", "first GET response is delivered");
      Check(stream.Read(body, sizeof(body)) == 0, "first GET completes");
      stream.VerifyComplete();
    });
    const auto requests = t.http->Requests();
    Check(requests.size() == 1, "one initial GET reaches the transport");
    if (requests.size() == 1) {
      Check(Contains(requests[0].Header("Authorization"), "AWS4-HMAC-SHA256"), "initial GET carries a signature");
      CheckEq(requests[0].url, "https://athena.us-east-1.amazonaws.com/result", "initial GET uses the supplied URL");
    }
  }
}

FED_TEST(AthenaSignedGetDirectResignRefusesChangedTransport) {
  for (const string initial : {"", "/nonexistent/fedtest/approved-ca.pem"}) {
    for (const string changed : {"", "/nonexistent/fedtest/changed-ca.pem"}) {
      if (initial == changed) {
        continue;
      }
      FedTestDB t;
      DBConfig::GetConfig(t.Instance()).AddExtensionOption("ca_cert_file", "fedtest", LogicalType::VARCHAR, Value(""));
      t.Query("SET GLOBAL ca_cert_file = '" + initial + "'");
      t.InTransaction([&](ClientContext& context) {
        auto request = SignedGet(context, SignedGetConfig());
        Check(!request.sign().empty(), "unchanged transport allows resigning");
        Connection settings(t.db);
        auto result = settings.Query("SET GLOBAL ca_cert_file = '" + changed + "'");
        Check(!result->HasError(), "transport setting changes");
        CheckThrows([&] { request.sign(); }, "cannot change ca_cert_file", "direct retry refuses changed transport");
      });
      Check(t.http->Requests().empty(), "signing alone does not send requests");
    }
  }
}

FED_TEST(AthenaSignedGetRefusesUrlOutsideConfiguredEndpoint) {
  FedTestDB t;
  const auto config = SignedGetConfig();
  t.InTransaction([&](ClientContext& context) {
    for (const string url : {"https://unlisted.example/result", "http://athena.us-east-1.amazonaws.com/result",
                             "https://athena.us-east-1.amazonaws.com.unlisted.example/result",
                             "https://athena.us-east-1.amazonaws.com@unlisted.example/result",
                             "https://athena.us-east-1.amazonaws.com:8443/result"}) {
      CheckThrows([&] { RefusingSignedGet(context, config, url); }, "outside the configured endpoint",
                  "direct GET refuses a URL outside its configured endpoint");
    }
  });
  Check(t.http->Requests().empty(), "invalid GET destinations do not reach transport");
}

FED_TEST(SignedJsonRpcDirectCallsEnforceTransport) {
  for (const string service : {"athena", "glue"}) {
    for (const string setting : {"", "ca_cert_file", "http_proxy", "verify_ssl"}) {
      FedTestDB t;
      DBConfig::GetConfig(t.Instance()).AddExtensionOption("ca_cert_file", "fedtest", LogicalType::VARCHAR, Value(""));
      const string endpoint = "https://" + service + ".us-east-1.amazonaws.com";
      if (setting == "verify_ssl") {
        t.Query("CREATE SECRET insecure (TYPE http, VERIFY_SSL false, SCOPE '" + endpoint + "')");
      } else if (!setting.empty()) {
        t.Query("SET " + setting + " = '" +
                (setting == "ca_cert_file" ? "/nonexistent/fedtest/ca.pem" : "proxy.fedtest.example:8080") + "'");
      }
      t.http->SetHandler([](const RecordedRequest&) { return FakeResponse::Json("{}"); });
      t.InTransaction([&](ClientContext& context) {
        const auto credentials = SignedGetConfig().credentials->Get(context);
        auto send = [&] {
          return FederationSignedJsonRpc(context, endpoint, service, "us-east-1", "Get", "{}", credentials);
        };
        if (setting.empty() || setting == "ca_cert_file") {
          CheckEq(send().body, "{}", "valid direct " + service + " RPC returns the response");
        } else {
          CheckThrows([&] { send(); }, setting, "direct " + service + " RPC refuses " + setting);
        }
      });
      const auto requests = t.http->Requests();
      if (setting.empty() || setting == "ca_cert_file") {
        Check(requests.size() == 1, "valid direct RPC sends once");
        if (requests.size() == 1) {
          Check(Contains(requests[0].Header("Authorization"), "/" + service + "/aws4_request"),
                "direct RPC signs for its checked service");
          CheckEq(requests[0].url, endpoint + "/", "direct RPC sends to the checked endpoint");
        }
      } else {
        Check(requests.empty(), "refused direct RPC never reaches the transport");
      }
    }
  }
}

FED_TEST(SignedJsonRpcRefusesUnsupportedServiceAndEndpoint) {
  FedTestDB t;
  t.InTransaction([&](ClientContext& context) {
    const auto credentials = SignedGetConfig().credentials->Get(context);
    CheckThrows(
        [&] {
          FederationSignedJsonRpc(context, "https://sts.us-east-1.amazonaws.com", "sts", "us-east-1", "Get", "{}",
                                  credentials);
        },
        "supports only Athena and Glue", "RPC rejects services with no defined transport policy");
    CheckThrows(
        [&] {
          FederationSignedJsonRpc(context, "https://unlisted.example", "athena", "us-east-1", "Get", "{}", credentials);
        },
        "athena_endpoint", "RPC rejects an unlisted service endpoint");
  });
  Check(t.http->Requests().empty(), "unsupported RPC destinations never reach the transport");
}

FED_TEST(SignedJsonRpcSubmissionCancelledBeforeItsCallIsNotSentButCleanupIs) {
  for (bool deadline : {false, true}) {
    FedTestDB t;
    t.http->SetHandler([](const RecordedRequest&) { return FakeResponse::Json("{}"); });
    t.InTransaction([&](ClientContext& context) {
      const auto credentials = SignedGetConfig().credentials->Get(context);
      bool may_have_run = false;
      auto send = [&](const string& operation) {
        return FederationSignedJsonRpc(context, "https://athena.us-east-1.amazonaws.com", "athena", "us-east-1",
                                       "AmazonAthena." + operation, "{}", credentials, &may_have_run);
      };
      CheckEq(send("StartQueryExecution").body, "{}", "active submission reaches the provider");
      may_have_run = false;
      if (deadline) {
        context.query_deadline = 1;
      } else {
        context.Interrupt();
      }
      CheckThrows([&] { send("StartQueryExecution"); }, deadline ? "maximum execution time" : "INTERRUPT",
                  "a submission cancelled before its call is refused before dispatch");
      Check(!may_have_run, "a refused submission does not become uncertain");
      CheckEq(send("StopQueryExecution").body, "{}", "cleanup is allowed after cancellation");
      context.query_deadline = optional_idx();
    });
    Check(t.http->RequestsFor("StartQueryExecution").size() == 1, "only the active submission is sent");
    Check(t.http->RequestsFor("StopQueryExecution").size() == 1, "cleanup is sent exactly once");
  }
}
