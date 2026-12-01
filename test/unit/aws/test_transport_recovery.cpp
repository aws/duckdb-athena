// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <istream>
#include <iterator>
#include <stdexcept>

#include "aws/athena_client.hpp"
#include "aws/s3_object.hpp"
#include "aws/sigv4.hpp"
#include "fixture.hpp"
#include "unit.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

FederationAthenaConfig RecoveryConfig() {
  FederationAthenaConfig config;
  config.region = "us-east-1";
  config.athena_endpoint = "https://athena.us-east-1.amazonaws.com";
  config.credentials = make_shared_ptr<FederationCredentialProvider>(config.region, "recovery_identity");
  return config;
}

string SendForRecovery(ClientContext& context, FederationAwsService service) {
  const auto config = RecoveryConfig();
  if (service == FederationAwsService::ATHENA) {
    return FederationAthenaQueryResults(context, config, "query", 1, "");
  }
  if (service == FederationAwsService::GLUE) {
    FederationGlueGetCatalogs(context, config.region, "https://glue.us-east-1.amazonaws.com", "catalog",
                              *config.credentials);
    return "{}";
  }
  FederationS3ObjectStream stream(context, config, {"bucket", "result.csv"}, 7);
  std::istream input(&stream);
  return string(std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>());
}

struct RecoveryFixture {
  RecoveryFixture() : settings(t.db), clock_offset(FederationSigningClockOffsetSeconds()) {
    DBConfig::GetConfig(t.Instance()).AddExtensionOption("ca_cert_file", "fedtest", LogicalType::VARCHAR, Value(""));
    t.Query("CREATE SECRET recovery_identity (TYPE aws, PROVIDER fedtest_rotating, REGION 'us-east-1')");
  }

  ~RecoveryFixture() { FederationSetSigningClockOffset(clock_offset); }

  void Change(const string& sql) {
    auto result = settings.Query(sql);
    if (result->HasError()) {
      throw std::runtime_error(result->GetError());
    }
  }

  FedTestDB t;
  Connection settings;
  int64_t clock_offset;
};

void CheckRecovery(FederationAwsService service, bool expired, const string& setting, const string& initial_ca) {
  RecoveryFixture f;
  f.Change("SET GLOBAL ca_cert_file = '" + initial_ca + "'");
  f.t.http->SetHandler([&](const RecordedRequest&) {
    if (f.t.http->Requests().size() == 1) {
      if (!setting.empty()) {
        const string value = setting == "ca_cert_file" ? "/nonexistent/fedtest/ca.pem" : "proxy.fedtest.example:8080";
        f.Change("SET GLOBAL " + setting + " = '" + value + "'");
      }
      auto response = FakeResponse::Error(403, expired ? "ExpiredToken" : "RequestTimeTooSkewed", "retry");
      response.SetHeader("Date", FederationAmzDateNow());
      return response;
    }
    const bool s3 = service == FederationAwsService::S3;
    auto response = FakeResponse::Json(s3 ? "x" : "{}", s3 ? 206 : 200);
    response.SetHeader("Content-Length", s3 ? "1" : "2");
    response.SetHeader("Content-Range", "bytes 0-0/1");
    return response;
  });
  const string label = (expired ? "token recovery: " : "clock recovery: ") + setting + ": ";
  f.t.InTransaction([&](ClientContext& context) {
    if (setting.empty()) {
      CheckEq(SendForRecovery(context, service), service == FederationAwsService::S3 ? "x" : "{}",
              label + "unchanged transport still recovers");
    } else {
      CheckThrows([&] { SendForRecovery(context, service); }, setting, label + "changed transport is refused");
    }
  });
  const auto requests = f.t.http->Requests();
  Check(requests.size() == (setting.empty() ? 2 : 1), label + "only permitted requests leave the transport");
  for (const auto& request : requests) {
    Check(!request.Header("Authorization").empty(), label + "the request is signed");
  }
  if (expired && setting.empty() && requests.size() == 2) {
    Check(requests[0].Header("X-Amz-Security-Token") != requests[1].Header("X-Amz-Security-Token"),
          "recovery signs with the refreshed credentials");
  }
}

void CheckServiceRecovery(FederationAwsService service) {
  for (bool expired : {false, true}) {
    for (const string setting : {"", "ca_cert_file", "http_proxy"}) {
      for (const string initial_ca : {"", "/nonexistent/fedtest/approved-ca.pem"}) {
        CheckRecovery(service, expired, setting, initial_ca);
      }
    }
  }
}

}

FED_TEST(SignedTransportS3RecoveryRechecksTransport) { CheckServiceRecovery(FederationAwsService::S3); }

FED_TEST(SignedTransportAthenaRecoveryRechecksTransport) { CheckServiceRecovery(FederationAwsService::ATHENA); }

FED_TEST(SignedTransportGlueRecoveryRechecksTransport) { CheckServiceRecovery(FederationAwsService::GLUE); }

FED_TEST(AthenaStopRecoverySurvivesCancellation) {
  for (bool expired : {false, true}) {
    for (const string cancellation : {"", "interrupt", "deadline"}) {
      for (bool reject_again : {false, true}) {
        RecoveryFixture f;
        f.t.http->SetHandler([&](const RecordedRequest&) {
          if (f.t.http->Requests().size() == 1 || reject_again) {
            auto response = FakeResponse::Error(403, expired ? "ExpiredToken" : "RequestTimeTooSkewed", "retry");
            response.SetHeader("Date", FederationAmzDateNow());
            return response;
          }
          return FakeResponse::Json("{}");
        });
        f.t.InTransaction([&](ClientContext& context) {
          if (cancellation == "interrupt") {
            context.Interrupt();
          } else if (cancellation == "deadline") {
            context.query_deadline = 1;
          }
          CheckNoThrow([&] { FederationAthenaStop(context, RecoveryConfig(), "synthetic-query"); },
                       "best-effort cleanup can correct rejected credentials after " + cancellation);
          context.query_deadline = optional_idx();
        });
        const auto requests = f.t.http->RequestsFor("StopQueryExecution");
        Check(requests.size() == 2, "cleanup makes exactly one corrected attempt");
        if (expired && requests.size() == 2) {
          Check(requests[0].Header("X-Amz-Security-Token") != requests[1].Header("X-Amz-Security-Token"),
                "cleanup signs its correction with refreshed credentials");
        }
      }
    }
  }
}

FED_TEST(AthenaReadRecoveryStillHonorsCancellation) {
  for (bool expired : {false, true}) {
    RecoveryFixture f;
    f.t.InTransaction([&](ClientContext& context) {
      f.t.http->SetHandler([&](const RecordedRequest&) {
        context.Interrupt();
        auto response = FakeResponse::Error(403, expired ? "ExpiredToken" : "RequestTimeTooSkewed", "retry");
        response.SetHeader("Date", FederationAmzDateNow());
        return response;
      });
      CheckThrows([&] { SendForRecovery(context, FederationAwsService::ATHENA); }, "INTERRUPT",
                  "cancelled reads do not resend after correcting credentials");
    });
    Check(f.t.http->Requests().size() == 1, "cancelled reads send no corrected request");
  }
}
