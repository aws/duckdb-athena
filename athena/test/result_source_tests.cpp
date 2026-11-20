// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <cstdio>
#include <string>

#include "aws/result_output.hpp"
#include "duckdb.hpp"
#include "duckdb/catalog/catalog_transaction.hpp"
#include "duckdb/common/http_util.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "engine/catalog.hpp"
#include "engine/register.hpp"
#include "engine/scan.hpp"
#include "nanoarrow/nanoarrow.h"
#include "source/athena_source.hpp"
#include "source/athena_stream.hpp"
#include "source/remote_source.hpp"
#include "source/result_source.hpp"
#include "source/row_scan.hpp"
#include "transport/arrow_ipc/arrow_result.hpp"
#include "transport/arrow_ipc/arrow_type_recovery.hpp"
#include "transport/arrow_ipc/fragment_stream.hpp"
#include "transport/arrow_ipc/ipc_pipeline.hpp"
#include "transport/arrow_ipc/schema_cache_key.hpp"
#include "transport/arrow_ipc/stream_result.hpp"

namespace {

int failures = 0;

void Check(bool ok, const char* label, const std::string& detail = "") {
  std::printf("%s  %s\n", ok ? "PASS" : "FAIL", label);
  if (!ok && !detail.empty()) {
    std::printf("      %s\n", detail.c_str());
  }
  if (!ok) {
    failures++;
  }
}

}

using namespace duckdb;

static FederationAthenaConfig MakeConfig() {
  FederationAthenaConfig config;
  config.region = "us-west-2";
  config.credentials = make_shared_ptr<FederationCredentialProvider>(config.region, "");
  config.athena_endpoint = "https://athena.us-west-2.amazonaws.com";
  config.catalog = "AwsDataCatalog";
  config.workgroup = "primary";
  return config;
}

namespace {

class OfflineHTTPUtil final : public HTTPUtil {
 public:
  string GetName() const override { return "offline-result-source-tests"; }
  unique_ptr<HTTPClient> InitializeClient(HTTPParams&, const string&) override {
    throw IOException("result-source tests forbid HTTP clients");
  }
  unique_ptr<HTTPResponse> SendRequest(BaseRequest&, unique_ptr<HTTPClient>&) override {
    throw IOException("result-source tests forbid HTTP requests");
  }
};

struct TestSchema {
  ArrowSchema value{};

  ~TestSchema() {
    if (value.release) {
      value.release(&value);
    }
  }
};

void InstallIdentity(ClientContext& context, const string& key, const string& token) {
  auto secret = make_uniq<KeyValueSecret>(vector<string>{""}, Identifier("aws"), Identifier("test"),
                                          Identifier("result_source_identity"));
  secret->secret_map[Identifier("key_id")] = Value(key);
  secret->secret_map[Identifier("secret")] = Value("test-secret");
  secret->secret_map[Identifier("session_token")] = Value(token);
  SecretManager::Get(context).RegisterSecret(CatalogTransaction::GetSystemCatalogTransaction(context),
                                             std::move(secret), OnCreateConflict::REPLACE_ON_CONFLICT,
                                             SecretPersistType::TEMPORARY);
}

void PublishSchema(ClientContext& context, const string& key, const string& name) {
  TestSchema schema;
  ArrowSchemaInit(&schema.value);
  if (ArrowSchemaSetTypeStruct(&schema.value, 1) ||
      ArrowSchemaSetType(schema.value.children[0], NANOARROW_TYPE_INT64) ||
      ArrowSchemaSetName(schema.value.children[0], name.c_str())) {
    throw IOException("result-source test schema setup failed");
  }
  auto& held = *context.registered_state->GetOrCreate<FederationArrowResults>(FederationArrowResults::StateKey());
  held.PublishSchema(key, schema.value, nullptr);
}

string SchemaName(FederationStreamResult& stream) {
  TestSchema schema;
  stream.CopyArrivedSchema(schema.value);
  if (schema.value.n_children != 1 || !schema.value.children[0]->name) {
    throw IOException("result-source test expected a single named column");
  }
  return schema.value.children[0]->name;
}

bool IsScanOf(const TableRef& ref, const string& function_name) {
  if (ref.type != TableReferenceType::TABLE_FUNCTION) {
    return false;
  }
  const auto& function = ref.Cast<TableFunctionRef>().function;
  return function && function->GetExpressionType() == ExpressionType::FUNCTION &&
         function->Cast<FunctionExpression>().FunctionName() == Identifier(function_name);
}

bool IsArrowScan(const TableRef& ref) { return IsScanOf(ref, FedNames().arrow_scan); }

void TestProductionResultSource(const FederationAthenaConfig& config) {
  DBConfig options;
  options.SetOptionByName("autoload_known_extensions", Value::BOOLEAN(false));
  options.SetOptionByName("autoinstall_known_extensions", Value::BOOLEAN(false));
  DuckDB db(nullptr, &options);
  DBConfig::GetConfig(*db.instance).SetHTTPUtil(make_shared_ptr<OfflineHTTPUtil>());
  Connection con(db);
  auto& context = *con.context;
  auto& manager = SecretManager::Get(context);
  manager.SetEnablePersistentSecrets(false);
  bool has_aws_type = false;
  for (const auto& type : manager.AllSecretTypes()) {
    has_aws_type |= type.name == Identifier("aws");
  }
  if (!has_aws_type) {
    SecretType type;
    type.name = Identifier("aws");
    type.deserializer = KeyValueSecret::Deserialize<KeyValueSecret>;
    type.default_provider = "test";
    manager.RegisterSecretType(type);
  }

  if (HTTPUtil::Get(*db.instance).GetName() != "offline-result-source-tests") {
    throw IOException("result-source tests require their offline HTTP provider");
  }
  RegisterFederationAthenaSettings(DBConfig::GetConfig(*db.instance));
  auto pinned = con.Query("SET athena_engine_version = 'Athena DuckDB'");
  if (pinned->HasError()) {
    throw IOException(pinned->GetError());
  }
  con.BeginTransaction();

  const string endpoint = "athena://us-west-2";

  const auto ns = FederationAthenaSubmissionScope(context, config) +
                  "|generation=" + FederationSchemaCacheGeneration(endpoint) + "|metadata-only";
  const string sql = "SELECT 1";
  const string transaction = "test-transaction";
  FedRegisterAthenaSource();
  FederationCatalog catalog(Catalog::GetSystemCatalog(context).GetAttached(), endpoint, &context);
  auto& source = catalog.Source();
  Check(dynamic_cast<AthenaArrowStreamResultSource*>(FederationAthenaMakeResultSource(endpoint, config,
                                                                                      AthenaEngineVersion::V4, string(),
                                                                                      false, AthenaResultFetcher::AUTO)
                                                         .get()),
        "the real factory constructs the Arrow result source for Athena DuckDB on managed storage");
  Check(
      dynamic_cast<AthenaFileResultSource*>(FederationAthenaMakeResultSource(endpoint, config, AthenaEngineVersion::V4,
                                                                             string(), true, AthenaResultFetcher::AUTO)
                                                .get()),
      "and for Athena DuckDB writing to a customer bucket");

  const string digest_a = "a70bf50e531ce1a817561f2f5d5b6645d4e806becf58ccc5e8cf6b8045a090a8";
  const string digest_b = "49e2bb7eab54cf09b409ffafd3fa8a8a955a60eb972faacaefbed3dbd3207132";
  PublishSchema(context, FederationSchemaCacheKey(endpoint, "key-shared:" + digest_a + ns, transaction, sql),
                "identity_a");
  PublishSchema(context, FederationSchemaCacheKey(endpoint, "key-shared:" + digest_b + ns, transaction, sql),
                "identity_b");
  InstallIdentity(context, "key-shared", "token-a");
  auto first = source.MakeStreamResult(context, sql, 1024, transaction);
  Check(dynamic_cast<AthenaStreamResult*>(first.get()), "whole-table delegation constructs the real Athena stream");
  Check(SchemaName(*first) == "identity_a", "the first execution reads its credential-scoped cached schema");

  InstallIdentity(context, "key-shared", "token-b");
  auto second = source.MakeStreamResult(context, sql, 1024, transaction);
  Check(SchemaName(*second) == "identity_b",
        "a new STS token with the same access key selects a separate schema on the next execution");
  InstallIdentity(context, "key-longterm", "");
  PublishSchema(context, FederationSchemaCacheKey(endpoint, "key-longterm" + ns, transaction, sql), "longterm");
  auto longterm = source.MakeStreamResult(context, sql, 1024, transaction);
  Check(SchemaName(*longterm) == "longterm", "long-term credentials retain the cache key without a token suffix");

  const case_insensitive_map_t<LogicalType> declared;
  FedFragmentRequest request{context, catalog, sql, declared, optional_idx(7), transaction, 1024};
  auto ref = source.ExecuteFragment(request);
  Check(ref && IsArrowScan(*ref), "streamed fragment delegation returns the registered Arrow scan");
  const string write_sql = "INSERT INTO t VALUES (1)";
  FedFragmentRequest write_request{context, catalog, write_sql, declared, optional_idx(), transaction, 1024};
  auto deferred = source.ExecuteFragment(write_request);
  Check(deferred && IsScanOf(*deferred, AthenaRowScanFunctionName()),
        "a write through the Arrow source returns the rows scan and submits nothing at bind: the offline transport "
        "guard did not fire");
  bool transaction_refused = false;
  try {
    source.ShipStatement(context, "ath", write_sql, false);
  } catch (const NotImplementedException& ex) {
    transaction_refused = string(ex.what()).find("explicit transaction") != string::npos;
  }
  Check(transaction_refused,
        "the Athena source's ShipStatement refuses inside this test's explicit transaction without submitting");
  AthenaArrowStreamResultSource arrow(endpoint, config, AthenaEngineVersion::V4, string());
  AthenaResultSource& behind_arrow = arrow;
  auto shipped = behind_arrow.ShipStatement(context, write_sql, string());
  Check(shipped && IsScanOf(*shipped, AthenaRowScanFunctionName()),
        "the Arrow result source ships a statement as the rows scan and submits nothing at bind");
  const string schema_query = FederationAthenaMetadataQuery(sql);
  Check(behind_arrow.MakeStreamResult(context, sql, 1024, transaction, {}, schema_query)->DefersDataQuery(),
        "a schema query within the statement bound defers the data query to the scan");
  Check(
      !behind_arrow.MakeStreamResult(context, sql, 1024, transaction, {}, string(FEDERATION_MAX_QUERY_BYTES + 1, 'x'))
           ->DefersDataQuery(),
      "a schema query over the bound is dropped, so the statement binds by running");
  Check(!behind_arrow.MakeStreamResult(context, sql, 1024, transaction, {})->DefersDataQuery(),
        "without a schema query the statement binds by running, as athena_query reads do");

  ref = source.ExecuteFragment(request);
  Check(ref && IsArrowScan(*ref), "a second execution on the same source returns the Arrow scan again");

  AthenaFileResultSource file(endpoint, config, AthenaEngineVersion::V4, string(), AthenaResultFetcher::AUTO, false);
  AthenaResultSource& behind_interface = file;
  bool csv_refused_offline = false;
  string thrown;
  try {
    behind_interface.ExecuteFragment(request);
  } catch (const InvalidConfigurationException& ex) {
    thrown = ex.what();
    csv_refused_offline = thrown.find("offline-result-source-tests") != string::npos;
  }
  Check(csv_refused_offline,
        "the CSV source's ExecuteFragment submits through the signed transport and its offline guard", thrown);
  shipped = behind_interface.ShipStatement(context, write_sql, string());
  Check(shipped && IsScanOf(*shipped, AthenaRowScanFunctionName()),
        "the CSV result source ships a statement as the rows scan and submits nothing at bind");
  con.Rollback();
}

}

int main() {
  const auto config = MakeConfig();

  Check(FederationAthenaChooseResultSource(AthenaEngineVersion::V4, false, AthenaResultFetcher::AUTO) ==
            AthenaResultSourceKind::ARROW_STREAM,
        "the per-execution chooser picks the Arrow stream for Athena DuckDB with managed results");
  Check(FederationAthenaChooseResultSource(AthenaEngineVersion::V4, true, AthenaResultFetcher::AUTO) ==
            AthenaResultSourceKind::OUTPUT_LOCATION_FILE,
        "and the CSV result file for Athena DuckDB writing to a customer bucket");
  bool unknown_refused = false;
  try {
    FederationAthenaChooseResultSource(AthenaEngineVersion::UNKNOWN, true, AthenaResultFetcher::AUTO);
  } catch (const InternalException&) {
    unknown_refused = true;
  }
  Check(unknown_refused, "an engine the extension does not know is never routed to a result source");
  bool forced_unknown_refused = false;
  try {
    FederationAthenaChooseResultSource(AthenaEngineVersion::UNKNOWN, true, AthenaResultFetcher::GET_QUERY_RESULTS);
  } catch (const InternalException&) {
    forced_unknown_refused = true;
  }
  Check(forced_unknown_refused, "nor with a forced fetcher");
  Check(FederationAthenaChooseResultSource(AthenaEngineVersion::V4, false,
                                           AthenaResultFetcher::GET_QUERY_RESULT_STREAM) ==
            AthenaResultSourceKind::ARROW_STREAM,
        "the Arrow fetcher names the Arrow result source");
  Check(!AthenaResultFetcherAvailable(AthenaResultFetcher::GET_QUERY_RESULT_STREAM, AthenaEngineVersion::V4, true),
        "and is available on Athena DuckDB managed storage only");
  Check(FederationAthenaChooseResultSource(AthenaEngineVersion::V4, false, AthenaResultFetcher::GET_QUERY_RESULTS) ==
            AthenaResultSourceKind::OUTPUT_LOCATION_FILE,
        "a forced fetcher routes Athena DuckDB on managed storage to the row source that hosts the paged read");
  bool s3_refused = false;
  try {
    AthenaRequireResultFetcherAvailable(AthenaResultFetcher::S3, AthenaEngineVersion::V4, false, "wg");
  } catch (const InvalidInputException&) {
    s3_refused = true;
  }
  Check(s3_refused, "a forced S3 read of a managed-storage result is refused before anything is submitted");
  AthenaRequireResultFetcherAvailable(AthenaResultFetcher::GET_QUERY_RESULTS, AthenaEngineVersion::V4, false, "wg");
  bool stream_refused = false;
  try {
    AthenaRequireResultFetcherAvailable(AthenaResultFetcher::GET_QUERY_RESULTS_STREAM, AthenaEngineVersion::V4, true,
                                        "wg");
  } catch (const InvalidInputException&) {
    stream_refused = true;
  }
  Check(stream_refused, "the GetQueryResultsStream fetcher, which only engine version 3 served, is refused");
  Check(AthenaResultFetcherFor("getqueryresultsstream") == AthenaResultFetcher::GET_QUERY_RESULTS_STREAM,
        "fetcher names are matched without regard to case");

  Check(!duckdb::FederationCheckAthenaResultOutput("s3://customer-managed-results/").ok,
        "the refusal rejects a client-named OutputLocation while the ATTACH options are read, so in production the "
        "chooser cannot be handed one; the CSV source selects on the workgroup's own result configuration");
  Check(duckdb::FederationCheckAthenaResultOutput("").ok,
        "and an empty location, the only shape ATTACH lets through, passes the output-location check");

  duckdb::DuckDB db(nullptr);
  duckdb::Connection con(db);
  AthenaFileResultSource file_source("athena://us-west-2", config, AthenaEngineVersion::V4, string(),
                                     AthenaResultFetcher::AUTO, false);
  AthenaResultSource& behind_interface = file_source;

  bool refused_cleanly = false;
  std::string thrown;
  try {
    behind_interface.MakeStreamResult(*con.context, "SELECT 1", 1024, "", {});
    thrown = "no exception";
  } catch (duckdb::InternalException& ex) {
    refused_cleanly = true;
    thrown = ex.what();
  } catch (std::exception& ex) {
    thrown = ex.what();
  }
  Check(refused_cleanly, "invoking the CSV source's MakeStreamResult behind the interface is unreachable and says so",
        thrown);
  Check(thrown.find("reads a whole table through its own scan") != std::string::npos,
        "and the thrown refusal names the scan that replaces it", thrown);

  try {
    TestProductionResultSource(config);
  } catch (const std::exception& ex) {
    Check(false, "production result-source checks complete without unexpected exceptions", ex.what());
  }

  std::printf("\n%d check(s) failed\n", failures);
  return failures == 0 ? 0 : 1;
}
