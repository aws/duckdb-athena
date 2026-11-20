// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <atomic>
#include <thread>

#include "aws/athena_client.hpp"
#include "aws/glue_client.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/extension_manager.hpp"
#include "duckdb/storage/object_cache.hpp"
#include "mock_athena.hpp"
#include "settings/attach_options.hpp"

using namespace fedtest;
using duckdb::StringUtil;
using std::string;

namespace {

string ExpectedUserAgent(FedTestDB& t, const string& extension_version) {
  return duckdb::DBConfig::GetConfig(t.Instance()).UserAgent() + " AthenaDuckDBExtension/" + extension_version;
}

void StampExtensionVersion(FedTestDB& t, const string& version) {
  duckdb::ExtensionLoadOptions options("athena");
  auto load = duckdb::ExtensionManager::Get(t.Instance()).BeginLoad(options);
  duckdb::ExtensionInstallInfo install;
  install.mode = duckdb::ExtensionInstallMode::NOT_INSTALLED;
  install.version = version;
  load->FinishLoad(install);
}

void GlueGetCatalogs(FedTestDB& t) {
  t.http->SetOperationHandler([](const string& operation, const RecordedRequest&) {
    if (operation == "GetCatalogs") {
      return FakeResponse::Json("{\"CatalogList\":[{\"Name\":\"goods\"}]}");
    }
    return FakeResponse::Error(400, "UnknownOperationException", operation);
  });
  duckdb::FederationCredentialProvider session;
  t.InTransaction([&](duckdb::ClientContext& context) {
    duckdb::FederationGlueGetCatalogs(context, "us-east-1", duckdb::FederationGlueDefaultEndpoint("us-east-1"),
                                      "s3tablescatalog", session);
  });
}

void CheckOneUserAgent(const RecordedRequest& request, const string& expected, const string& what) {
  CheckEq(request.Header("User-Agent"), expected, what + ": the User-Agent is present with the expected value");
  const auto auth = request.Header("Authorization");
  Check(Contains(auth, "AWS4-HMAC-SHA256"), what + ": the request is signed: " + auth);
  Check(!Contains(StringUtil::Lower(auth), "user-agent"), what + ": User-Agent is not a signed header: " + auth);
}

}

FED_TEST(UserAgentExactlyOnceInStreamRequestHeaderVector) {
  FedTestDB t;
  t.InTransaction([&](duckdb::ClientContext& context) {
    auto config = duckdb::FederationAthenaResolveConfig(t.Instance(), &context, "athena://us-east-1", nullptr);
    duckdb::FederationAthenaExecution execution;
    execution.id = "qid-ua";
    auto request = duckdb::FederationAthenaResultStreamRequest(context, config, execution);
    duckdb::idx_t field_lines = 0;
    for (auto& header : request.headers) {
      if (StringUtil::CIEquals(header.first, "User-Agent")) {
        field_lines++;
      }
    }
    Check(field_lines == 1, "exactly one User-Agent field line in the pre-transport signed header vector, got " +
                                std::to_string(field_lines));
  });
}

FED_TEST(UserAgentUnstampedWithoutExtensionInfo) {
  FedTestDB t;
  const auto agent = duckdb::FederationAthenaUserAgent(t.Instance());
  CheckEq(agent, ExpectedUserAgent(t, "unstamped"), "no artifact footer in the harness reads back as unstamped");
  Check(StringUtil::StartsWith(agent, "duckdb/" + string(duckdb::DuckDB::LibraryVersion()) + "("),
        "the engine's own product token leads, carrying its version: " + agent);
}

FED_TEST(UserAgentKeepsCustomUserAgentOnEveryRequest) {
  FixtureOptions options;
  options.custom_user_agent = "notebook-x";
  FedTestDB t(options);
  const auto agent = duckdb::FederationAthenaUserAgent(t.Instance());
  CheckEq(agent, ExpectedUserAgent(t, "unstamped"), "the composed agent is the engine's string plus our token");
  Check(agent.find("notebook-x") != string::npos && agent.find("notebook-x") < agent.find("AthenaDuckDBExtension/"),
        "custom_user_agent rides inside the engine's string, ahead of our token: " + agent);
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  AttachAthena(t);
  t.Query("SELECT id FROM ath.sales.orders");
  GlueGetCatalogs(t);
  auto requests = t.http->Requests();
  bool saw_glue = false;
  for (auto& request : requests) {
    saw_glue = saw_glue || request.Operation() == "GetCatalogs";
    const auto sent = request.Header("User-Agent");
    Check(Contains(sent, "notebook-x") && Contains(sent, "AthenaDuckDBExtension/"),
          "custom_user_agent and our token both reach the wire: " + request.url + " sent [" + sent + "]");
  }
  Check(requests.size() > 2 && saw_glue, "the requests cover Athena RPCs, the result-stream GET and a Glue RPC");
}

FED_TEST(UserAgentReadsStampedExtensionVersion) {
  FedTestDB t;
  StampExtensionVersion(t, "9.9.9-fedtest");
  CheckEq(duckdb::FederationAthenaUserAgent(t.Instance()), ExpectedUserAgent(t, "9.9.9-fedtest"),
          "the stamped extension version is read back from the extension info");
}

FED_TEST(UserAgentEmptyStampedVersionFallsBack) {
  FedTestDB t;
  StampExtensionVersion(t, "");
  CheckEq(duckdb::FederationAthenaUserAgent(t.Instance()), ExpectedUserAgent(t, "unstamped"),
          "an empty stamped version reads back as unstamped");
}

FED_TEST(UserAgentOnEveryAthenaRpcAndStreamGet) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  AttachAthena(t);
  t.Query("SELECT id, name FROM ath.sales.orders");
  const auto expected = ExpectedUserAgent(t, "unstamped");
  auto requests = t.http->Requests();
  Check(!requests.empty(), "the scan sent requests");
  bool saw_start = false;
  bool saw_workgroup = false;
  bool saw_stream_get = false;
  for (auto& request : requests) {
    const auto operation = request.Operation();
    saw_start = saw_start || operation == "StartQueryExecution";
    saw_workgroup = saw_workgroup || operation == "GetWorkGroup";
    const bool stream_get = request.type == duckdb::RequestType::GET_REQUEST && Contains(request.url, "/result-stream");
    saw_stream_get = saw_stream_get || stream_get;
    const auto what = operation.empty() ? (stream_get ? string("GET result-stream") : request.url) : operation;
    CheckOneUserAgent(request, expected, what);
  }
  Check(saw_start, "the requests cover StartQueryExecution");
  Check(saw_workgroup, "the requests cover ATTACH discovery (GetWorkGroup)");
  Check(saw_stream_get, "the requests cover the result-stream GET");
}

FED_TEST(UserAgentOnS3ResultObjectGet) {
  FedTestDB t;
  MockAthena athena(t);
  auto& wg = athena.workgroups["primary"];
  wg.managed_results = false;
  wg.output_location = "s3://results-bucket/prefix/";
  AddOrders(athena);
  FastPolling(t);
  AttachAthena(t);
  t.Query("SELECT id FROM ath.sales.orders");
  auto get = t.http->Requests().back();
  Check(get.type == duckdb::RequestType::GET_REQUEST && Contains(get.url, "/results-bucket/prefix/"),
        "the CSV route ends in the S3 GET of the result object: " + get.url);
  CheckOneUserAgent(get, ExpectedUserAgent(t, "unstamped"), "S3 GET");
}

FED_TEST(UserAgentOnGlueRpc) {
  FedTestDB t;
  GlueGetCatalogs(t);
  auto requests = t.http->RequestsFor("GetCatalogs");
  Check(requests.size() == 1, "one Glue RPC");
  for (auto& request : requests) {
    CheckOneUserAgent(request, ExpectedUserAgent(t, "unstamped"), "glue:GetCatalogs");
  }
}

FED_TEST(UserAgentOnRequestsReflectsAStampMadeBeforeFirstUse) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  StampExtensionVersion(t, "1.2.3-fedtest");
  AttachAthena(t);
  t.Query("SELECT id FROM ath.sales.orders");
  const auto expected = ExpectedUserAgent(t, "1.2.3-fedtest");
  auto requests = t.http->Requests();
  Check(!requests.empty(), "the scan sent requests");
  for (auto& request : requests) {
    CheckEq(request.Header("User-Agent"), expected, "stamped version rides every request: " + request.url);
  }
}

FED_TEST(UserAgentIsFixedPerInstanceOnceUsedAndSharedByEveryConnection) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  AttachAthena(t);
  const auto expected = ExpectedUserAgent(t, "unstamped");
  StampExtensionVersion(t, "7.7.7-fedtest");
  CheckEq(duckdb::FederationAthenaUserAgent(t.Instance()), expected,
          "the agent ATTACH sent is the instance's agent from then on; a later stamp does not change it");
  duckdb::Connection second(t.db);
  for (const char* statement : {"SELECT id FROM ath.sales.orders", "PREPARE p AS SELECT id FROM ath.sales.orders",
                                "EXECUTE p", "EXPLAIN SELECT id FROM ath.sales.orders"}) {
    auto result = second.Query(statement);
    Check(!result->HasError(), string(statement) + " on a second connection: " + result->GetError());
  }
  for (const char* setting :
       {"SET custom_user_agent = 'x'", "RESET custom_user_agent", "SET duckdb_api = 'x'", "RESET duckdb_api"}) {
    auto refused = second.Query(setting);
    Check(refused->HasError() && Contains(refused->GetError(), "while database is running"),
          string(setting) + " is refused while the database runs: " + refused->GetError());
  }
  auto requests = t.http->Requests();
  Check(requests.size() > 2, "ATTACH and the second connection's statements both sent requests");
  for (auto& request : requests) {
    CheckEq(request.Header("User-Agent"), expected, "one agent for every connection and request: " + request.url);
  }
}

FED_TEST(UserAgentConcurrentFirstUseWaitsOnOneSharedEntry) {
  FedTestDB t;
  auto& db = t.Instance();
  Gate composing;
  Gate finish;
  std::atomic<int> compositions{0};
  const auto expected = ExpectedUserAgent(t, "5.5.5-fedtest");
  const auto compose = [&] {
    compositions++;
    composing.Release();
    finish.Wait();
    return expected;
  };
  std::vector<string> agents(4);
  std::vector<std::thread> callers;
  for (size_t i = 0; i < agents.size(); i++) {
    callers.emplace_back([&db, &agents, &compose, i] { agents[i] = duckdb::FederationAthenaUserAgent(db, compose); });
  }
  Check(composing.WaitFor(), "the first caller starts composition");
  const string key = "athena_user_agent-athena";
  Check(db.GetObjectCache().GetObject(key) != nullptr,
        "the shared entry exists while the first composition is paused, so the other first "
        "callers wait on it instead of composing");
  finish.Release();
  for (auto& caller : callers) {
    caller.join();
  }
  Check(compositions == 1, "concurrent first callers compose exactly once");
  for (auto& agent : agents) {
    CheckEq(agent, expected, "every concurrent first caller got the one composed agent");
  }
}
