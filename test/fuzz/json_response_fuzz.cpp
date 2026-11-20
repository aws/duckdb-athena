// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <memory>
#include <set>

#include "aws/athena_client.hpp"
#include "aws/glue_client.hpp"
#include "diagnostics/log.hpp"
#include "fixture.hpp"
#include "harness.hpp"
#include "source/profile.hpp"
#include "source/query_results_page.hpp"
#include "transport/service_error.hpp"

namespace {

struct FakeAthena {
  fedtest::FedTestDB t;
  duckdb::FederationAthenaConfig config =
      duckdb::FederationAthenaResolveConfig(t.Instance(), &t.Context(), "athena://us-east-1", nullptr);

  FakeAthena() { t.Query("SET " + std::string(duckdb::FederationAthenaSettingName::POLL_MS) + " = 1"); }

  void AnswerOnceEach(const std::string& body) {
    t.http->ClearRequests();
    auto answered = std::make_shared<std::set<std::string>>();
    t.http->SetHandler([answered, body](const fedtest::RecordedRequest& request) {
      const auto operation = request.Operation();
      if (operation == "StartQueryExecution") {
        return fedtest::FakeResponse::Json("{\"QueryExecutionId\":\"q\"}");
      }
      if (answered->insert(operation).second) {
        return fedtest::FakeResponse::Json(body);
      }
      return fedtest::FakeResponse::Json(
          operation == "GetQueryExecution" ? "{\"QueryExecution\":{\"Status\":{\"State\":\"CANCELLED\"}}}" : "{}");
    });
  }
};

FakeAthena& Athena() {
  static FakeAthena athena;
  return athena;
}

std::string Seed(const std::string& json, bool rpc, bool tab = false) {
  return std::string(1, fedfuzz::ModeByte(2, tab, rpc)) + json;
}

std::vector<std::string> ResponseSeeds() {
  return {Seed("{\"ResultSet\":{\"Rows\":[{\"Data\":[{\"VarCharValue\":\"id\"},{\"VarCharValue\":\"name\"}]},"
               "{\"Data\":[{\"VarCharValue\":\"1\"},{}]}],\"ResultSetMetadata\":{\"ColumnInfo\":["
               "{\"Name\":\"id\",\"Type\":\"integer\",\"Precision\":10,\"Scale\":0},"
               "{\"Name\":\"name\",\"Type\":\"varchar\",\"Precision\":0,\"Scale\":0}]}},\"UpdateCount\":0}",
               false),
          Seed("{\"WorkGroup\":{\"Name\":\"primary\",\"State\":\"ENABLED\",\"Configuration\":{\"EngineVersion\":"
               "{\"SelectedEngineVersion\":\"AUTO\",\"EffectiveEngineVersion\":\"Athena DuckDB\"},"
               "\"ResultConfiguration\":{\"OutputLocation\":\"s3://results/prefix/\"},"
               "\"ManagedQueryResultsConfiguration\":{\"Enabled\":true},\"EnforceWorkGroupConfiguration\":false}}}",
               true),
          Seed("{\"TableMetadataList\":[{\"Name\":\"t\",\"TableType\":\"EXTERNAL_TABLE\",\"Columns\":[{\"Name\":\"id\","
               "\"Type\":\"int\"}],\"PartitionKeys\":[{\"Name\":\"dt\",\"Type\":\"date\"}],\"Parameters\":{\"numRows\":"
               "\"3\"}}],\"NextToken\":\"\"}",
               true),
          Seed("{\"QueryExecution\":{\"QueryExecutionId\":\"q\",\"Status\":{\"State\":\"FAILED\",\"StateChangeReason\":"
               "\"synthetic\",\"AthenaError\":{\"ErrorCategory\":2,\"ErrorType\":1001,\"ErrorMessage\":\"synthetic\"}},"
               "\"EngineVersion\":{\"EffectiveEngineVersion\":\"Athena DuckDB\"},\"ResultConfiguration\":"
               "{\"OutputLocation\":\"s3://results/q.csv\",\"EncryptionConfiguration\":{\"EncryptionOption\":"
               "\"SSE_S3\"}},\"StatementType\":\"DML\"}}",
               true),
          Seed("{\"DataCatalogsSummary\":[{\"CatalogName\":\"AwsDataCatalog\",\"Type\":\"GLUE\"}]}", true),
          Seed("{\"DatabaseList\":[{\"Name\":\"db\"}]}", true),
          Seed("{\"CatalogList\":[{\"Name\":\"c1\"},{\"Name\":\"c2\"}]}", true),
          Seed("{\"PreparedStatement\":{\"QueryStatement\":\"SELECT 1\"}}", true),
          Seed("{\"ResultSet\":{\"Rows\":[{\"Data\":[{\"VarCharValue\":\"1\\tx\"}]}]}}", false, true)};
}

std::vector<std::string> ErrorSeeds() {
  return {Seed("{\"__type\":\"com.amazonaws.athena#InvalidRequestException\",\"AthenaErrorCode\":\"INVALID_INPUT\","
               "\"Message\":\"synthetic\"}",
               false),
          Seed("<?xml version=\"1.0\"?><Error><Code>AccessDenied</Code><Message>synthetic &amp; &#x41;</Message>"
               "<RequestId>r</RequestId><HostId>h</HostId></Error>",
               false),
          Seed("{\"exception_type\":\"IO\",\"exception_message\":\"synthetic\"}", false)};
}

void ReadErrorBodies(const std::string& body) {
  auto& athena = Athena();
  duckdb::FederationHttpResult answer;
  answer.status = 403;
  answer.body = body;
  fedfuzz::ParseOrRefuse([&] {
    duckdb::FederationServiceErrorFrom(duckdb::ATHENA_SERVICE, "GetQueryResults", athena.config.athena_endpoint, answer,
                                       "secret fedtest_identity", athena.config.region);
  });
  fedfuzz::ParseOrRefuse([&] { duckdb::UnwrapSerializedException(body); });
}

void ReadServiceResponses(duckdb::ClientContext& context, const std::string& body) {
  auto& athena = Athena();
  const auto& config = athena.config;
  athena.AnswerOnceEach(body);
  fedfuzz::ParseOrRefuse([&] { duckdb::FederationAthenaResultMetadata(context, config, "q"); });
  fedfuzz::ParseOrRefuse([&] { duckdb::FederationAthenaGetWorkGroup(context, config); });
  fedfuzz::ParseOrRefuse([&] {
    duckdb::FederationAthenaListTableMetadata(context, config, duckdb::FEDERATION_ATHENA_DEFAULT_CATALOG, "db");
  });
  fedfuzz::ParseOrRefuse([&] { duckdb::FederationAthenaListDataCatalogs(context, config); });
  fedfuzz::ParseOrRefuse(
      [&] { duckdb::FederationAthenaListDatabases(context, config, duckdb::FEDERATION_ATHENA_DEFAULT_CATALOG); });
  fedfuzz::ParseOrRefuse([&] { duckdb::FederationAthenaPreparedStatement(context, config, "p"); });
  fedfuzz::ParseOrRefuse(
      [&] { duckdb::FederationAthenaSubmitAndWait(context, config, "SELECT 1", duckdb::ATHENA_ENGINE_DUCKDB); });
  fedfuzz::ParseOrRefuse([&] {
    duckdb::FederationGlueGetCatalogs(context, config.region, config.glue_endpoint, "parent", *config.credentials);
  });
}

}  // namespace

extern "C" int LLVMFuzzerInitialize(int* argc, char*** argv) {
  Athena();
  auto seeds = ResponseSeeds();
  const auto errors = ErrorSeeds();
  seeds.insert(seeds.end(), errors.begin(), errors.end());
  fedfuzz::WriteSeeds(*argc, *argv, seeds);
  return 0;
}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t* data, size_t size) {
  if (size == 0) {
    return 0;
  }
  const auto mode = fedfuzz::ModeOf(data[0]);
  const auto body = fedfuzz::Input(data + 1, size - 1);
  fedfuzz::ParseOrRefuse([&] { duckdb::AthenaParseQueryResultsPage(body, mode.width, mode.tab, "q"); });
  ReadErrorBodies(body);
  if (mode.rpc) {
    Athena().t.InTransaction([&](duckdb::ClientContext& context) { ReadServiceResponses(context, body); });
  }
  return 0;
}
