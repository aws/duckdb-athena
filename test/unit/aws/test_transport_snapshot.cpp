// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <map>
#include <stdexcept>

#include "aws/athena_client.hpp"
#include "aws/s3_object.hpp"
#include "aws/sigv4.hpp"
#include "duckdb/common/file_opener.hpp"
#include "fixture.hpp"
#include "signed_get.hpp"
#include "unit.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

struct TransportSnapshot {
  string proxy;
  string ca;
  bool verify = true;
};

class SnapshotTransport : public FakeHttpUtil {
 public:
  std::function<void()> before_initialize;
  vector<TransportSnapshot> sent;

  unique_ptr<HTTPParams> InitializeParameters(optional_ptr<FileOpener> opener,
                                              optional_ptr<FileOpenerInfo> info) override {
    if (before_initialize) {
      before_initialize();
    }
    auto params = HTTPUtil::InitializeParameters(opener, info);
    Value ca;
    Value verify;
    FileOpener::TryGetCurrentSetting(opener, "ca_cert_file", ca);
    FileOpener::TryGetCurrentSetting(opener, "enable_curl_server_cert_verification", verify);
    initialized[params.get()] = {params->http_proxy, ca.ToString(), verify.GetValue<bool>()};
    return params;
  }

  unique_ptr<HTTPResponse> SendRequest(BaseRequest& request, unique_ptr<HTTPClient>& client) override {
    Check(request.headers.HasHeader("Authorization"), "the observed request is signed");
    sent.push_back(initialized.at(&request.params));
    return FakeHttpUtil::SendRequest(request, client);
  }

 private:
  std::map<const HTTPParams*, TransportSnapshot> initialized;
};

struct SnapshotFixture {
  SnapshotFixture() : settings(t.db), clock(FederationSigningClockOffsetSeconds()) {
    auto& config = DBConfig::GetConfig(t.Instance());
    config.AddExtensionOption("ca_cert_file", "fedtest", LogicalType::VARCHAR, Value(""));
    config.AddExtensionOption("enable_curl_server_cert_verification", "fedtest", LogicalType::BOOLEAN, Value(true));
    http = make_shared_ptr<SnapshotTransport>();
    config.SetHTTPUtil(http);
    http->SetHandler([](const RecordedRequest& request) {
      const bool s3 = Contains(request.url, "s3.us-east-1");
      auto response = FakeResponse::Json(s3 ? "x" : "{}", s3 ? 206 : 200);
      response.SetHeader("Content-Length", s3 ? "1" : "2");
      if (s3) {
        response.SetHeader("Content-Range", "bytes 0-0/1");
      }
      return response;
    });
  }

  ~SnapshotFixture() { FederationSetSigningClockOffset(clock); }

  void Change(const string& sql) {
    auto result = settings.Query(sql);
    if (result->HasError()) {
      throw std::runtime_error(result->GetError());
    }
  }

  FedTestDB t;
  Connection settings;
  shared_ptr<SnapshotTransport> http;
  int64_t clock;
};

FederationAthenaConfig SnapshotConfig() {
  FederationAthenaConfig config;
  config.region = "us-east-1";
  config.athena_endpoint = "https://athena.us-east-1.amazonaws.com";
  config.credentials = make_shared_ptr<FederationCredentialProvider>(config.region, "fedtest_identity");
  return config;
}

string SendSnapshotRequest(ClientContext& context, const string& service) {
  const auto config = SnapshotConfig();
  if (service == "s3") {
    return FederationS3GetObject(context, config, {"bucket", "result.csv"});
  }
  return FederationSignedJsonRpc(context, "https://" + service + ".us-east-1.amazonaws.com", service, config.region,
                                 "Get", "{}", config.credentials->Get(context))
      .body;
}

FederationSignedGetRequest PrepareSnapshotGet(ClientContext& context) {
  const auto config = SnapshotConfig();
  return RefusingSignedGet(context, config, config.athena_endpoint + "/result");
}

void ReadSnapshotGet(ClientContext& context, FederationSignedGetRequest request) {
  FederationHttpStream stream(context, std::move(request), 1024);
  stream.Start();
  char body[8] = {};
  Check(stream.Read(body, sizeof(body)) == 2, "the signed stream returns its response");
  Check(stream.Read(body, sizeof(body)) == 0, "the signed stream completes");
  stream.VerifyComplete();
}

}

FED_TEST(SignedGetUsesTheApprovedTransportSnapshot) {
  for (bool changed : {false, true}) {
    SnapshotFixture f;
    f.t.InTransaction([&](ClientContext& context) {
      auto request = PrepareSnapshotGet(context);
      if (changed) {
        f.Change("SET GLOBAL http_proxy = 'proxy.fedtest.example:8080'");
        f.Change("SET GLOBAL ca_cert_file = '/nonexistent/fedtest/ca.pem'");
      }
      ReadSnapshotGet(context, std::move(request));
    });
    Check(f.http->sent.size() == 1, "the initial signed GET sends once");
    if (f.http->sent.size() == 1) {
      Check(f.http->sent[0].proxy.empty() && f.http->sent[0].ca.empty(),
            "a prepared GET retains its approved proxy and CA inputs");
    }
  }
}

FED_TEST(SignedRequestsRefuseAProxyChangedDuringInitialization) {
  for (const string service : {"athena", "glue", "s3"}) {
    SnapshotFixture f;
    f.http->before_initialize = [&] { f.Change("SET GLOBAL http_proxy = 'proxy.fedtest.example:8080'"); };
    f.t.InTransaction([&](ClientContext& context) {
      CheckThrows([&] { SendSnapshotRequest(context, service); }, "http_proxy",
                  service + ": the effective proxy must pass the gate");
    });
    Check(f.http->sent.empty(), service + ": no signed request uses the changed proxy");
  }
}

FED_TEST(SignedRequestsPinCaAndVerificationDuringInitialization) {
  for (const string service : {"athena", "glue", "s3"}) {
    for (const string ca : {"", "/nonexistent/fedtest/approved-ca.pem"}) {
      SnapshotFixture f;
      f.Change("SET GLOBAL ca_cert_file = '" + ca + "'");
      f.http->before_initialize = [&] {
        f.Change("SET GLOBAL ca_cert_file = '/nonexistent/fedtest/ca.pem'");
        f.Change("SET GLOBAL enable_curl_server_cert_verification = false");
      };
      f.t.InTransaction([&](ClientContext& context) {
        CheckEq(SendSnapshotRequest(context, service), service == "s3" ? "x" : "{}",
                service + ": the approved transport remains usable");
      });
      Check(f.http->sent.size() == 1, service + ": the request sends once");
      if (f.http->sent.size() == 1) {
        Check(f.http->sent[0].ca == ca && f.http->sent[0].verify,
              service + ": parameter initialization uses the approved CA and verification inputs");
      }
    }
  }
}

FED_TEST(SignedGetRecoveryRetainsOnlyApprovedParameters) {
  SnapshotFixture f;
  f.http->SetHandler([&](const RecordedRequest&) {
    if (f.http->Requests().size() == 1) {
      f.Change("RESET http_proxy");
      auto response = FakeResponse::Error(403, "RequestTimeTooSkewed", "retry");
      response.SetHeader("Date", FederationAmzDateNow());
      return response;
    }
    auto response = FakeResponse::Json("{}");
    response.SetHeader("Content-Length", "2");
    return response;
  });
  f.t.InTransaction([&](ClientContext& context) {
    auto request = PrepareSnapshotGet(context);
    f.Change("SET GLOBAL http_proxy = 'proxy.fedtest.example:8080'");
    ReadSnapshotGet(context, std::move(request));
  });
  Check(f.http->sent.size() == 2, "the signed stream recovers");
  for (const auto& snapshot : f.http->sent) {
    Check(snapshot.proxy.empty(), "the initial request and recovery both retain the approved proxy");
  }
}
