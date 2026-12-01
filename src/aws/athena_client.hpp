// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstddef>

#include "aws/credentials.hpp"
#include "aws/glue_client.hpp"
#include "diagnostics/failure.hpp"
#include "duckdb.hpp"
#include "duckdb/main/client_context.hpp"
#include "settings/attach_options.hpp"
#include "transport/chunk_queue.hpp"
#include "transport/http_stream.hpp"

namespace duckdb {

constexpr const char* ATHENA_ENTITY_NOT_FOUND_CODE = "EntityNotFoundException";

constexpr const char* ATHENA_SERVICE = "athena";

constexpr std::size_t FEDERATION_MAX_QUERY_BYTES = 262144;

constexpr idx_t FEDERATION_ATHENA_ATTEMPTS = 5;

constexpr const char* ATHENA_REATTACH_REMEDY = "DETACH and ATTACH the catalog again";

constexpr int ATHENA_BAD_REQUEST_STATUS = 400;
constexpr const char* ATHENA_METADATA_ERROR_TYPE = "MetadataException";

constexpr const char* ATHENA_NO_LOCATION_AT_ATTACH = "had no S3 output location when this catalog was attached";

constexpr const char* ATHENA_LOCATION_LOST_SINCE_ATTACH =
    "had an S3 output location when this catalog was attached and has none now";

string FederationAthenaResultStorageChangedAdvice(const string& workgroup, bool now_managed);

struct FederationAthenaExecution {
  string id;
  bool submission_may_have_run = false;
  string effective_engine_version;
  string output_location;
  string statement_type;
  string substatement_type;
  string encryption_option;
  string kms_key;
};

class FederationAthenaEngineMismatch final : public IOException {
 public:
  using IOException::IOException;
};

string FederationAthenaEngineVersionFor(optional_ptr<ClientContext> context, const FederationAthenaConfig& config);

string FederationAthenaSelectedEngine(const FederationAthenaConfig& config);

string FederationAthenaSelectedEngineAdvice();

string FederationAthenaResetSettingAdvice();

idx_t FederationAthenaPollMs(optional_ptr<ClientContext> context);

idx_t FederationAthenaNextPollMs(idx_t previous_ms, idx_t setting_ms, idx_t waited_ms);

idx_t FederationAthenaTimeoutSeconds(optional_ptr<ClientContext> context);

FederationAthenaQueryContext FederationAthenaQueryContextFor(const FederationAthenaConfig& config);
string FederationAthenaQueryContextLabel(const FederationAthenaConfig& config);

string FederationAthenaSubmitAndWait(ClientContext& context, const FederationAthenaConfig& config, const string& sql,
                                     const string& engine_version, FederationAthenaExecution* execution = nullptr,
                                     const vector<string>& execution_parameters = {});

FederationSignedGetRequest FederationAthenaSignedGet(
    ClientContext& context, const FederationAthenaConfig& config, const string& url,
    std::function<FederationFailure(const FederationHttpResult& answer, const FederationAwsCredentials& used)>
        describe);

FederationSignedGetRequest FederationAthenaResultStreamRequest(ClientContext& context,
                                                               const FederationAthenaConfig& config,
                                                               const FederationAthenaExecution& execution);

string FederationAthenaUserAgent(DatabaseInstance& db);
string FederationAthenaUserAgent(DatabaseInstance& db, const std::function<string()>& compose);

class FederationCaCertFileSnapshot;

FederationHttpResult FederationSignedJsonRpc(ClientContext& context, const string& endpoint, const string& service,
                                             const string& region, const string& target, const string& body,
                                             const FederationAwsCredentials& credentials, bool* may_have_run = nullptr,
                                             FederationTransportRetries retries = FederationTransportRetries::DUCKDB,
                                             const FederationCaCertFileSnapshot* ca_cert_file = nullptr);

string FederationJsonRpcBody(ClientContext& context, const string& service, const string& operation,
                             const string& region, const string& endpoint, const FederationSignedAnswer& sent);

vector<pair<string, string>> FederationSignedHeaders(DatabaseInstance& db,
                                                     const vector<pair<string, string>>& signed_headers);

struct FederationAthenaColumnMeta {
  string name;
  string athena_type;
  int64_t precision = 0;
  int64_t scale = 0;
};

struct FederationAthenaHttpError {
  int status = -1;
  string body;
};

string FederationAthenaQueryResults(ClientContext& context, const FederationAthenaConfig& config,
                                    const string& query_id, idx_t max_results, const string& next_token,
                                    FederationAthenaHttpError* http_error = nullptr);

vector<FederationAthenaColumnMeta> FederationAthenaResultMetadata(
    ClientContext& context, const FederationAthenaConfig& config, const string& query_id,
    int64_t* update_count = nullptr, bool* has_data_row = nullptr, FederationAthenaHttpError* http_error = nullptr,
    bool header_row = true);

void FederationAthenaStop(ClientContext& context, const FederationAthenaConfig& config, const string& query_id);

string FederationAthenaPreparedStatement(ClientContext& context, const FederationAthenaConfig& config,
                                         const string& name);

void RegisterFederationAthenaSettings(DBConfig& config);

struct FederationAthenaDataCatalog {
  string name;
  string type;
  string status;
};

struct FederationAthenaWorkGroupInfo {
  string name;
  string state;
  string engine_version;
  bool has_output_location = false;
  bool managed_results_enabled = false;
  bool enforce_configuration = false;
};

vector<FederationAthenaDataCatalog> FederationAthenaListDataCatalogs(ClientContext& context,
                                                                     const FederationAthenaConfig& config);

bool FederationAthenaMetadataFailureMatches(ClientContext& context, const FederationAthenaConfig& config,
                                            const std::exception& ex);

vector<string> FederationAthenaListDatabases(ClientContext& context, const FederationAthenaConfig& config,
                                             const string& catalog);

string FederationAthenaS3TablesCatalog(const string& bucket);

vector<string> FederationAthenaListS3TablesBuckets(ClientContext& context, const FederationAthenaConfig& config);

bool FederationAthenaGetDatabase(ClientContext& context, const FederationAthenaConfig& config, const string& catalog,
                                 const string& database, string& name);

bool FederationAthenaIsEntityNotFound(const std::exception& ex);
bool FederationAthenaIsAccessDenied(const std::exception& ex);
bool FederationAthenaGetTableMetadata(ClientContext& context, const FederationAthenaConfig& config,
                                      const string& catalog, const string& database, const string& table_name,
                                      FederationGlueTable& table);
vector<FederationGlueTable> FederationAthenaListTableMetadataPage(ClientContext& context,
                                                                  const FederationAthenaConfig& config,
                                                                  const string& catalog, const string& database,
                                                                  bool& more);

struct FederationAthenaListingFailure {
  string why;
  unordered_map<string, string> info;
};

bool FederationAthenaTryListDatabases(ClientContext& context, const FederationAthenaConfig& config,
                                      const string& catalog, vector<string>& databases,
                                      FederationAthenaListingFailure& failure);

bool FederationAthenaRefusesListing(const std::exception& ex);

vector<FederationGlueTable> FederationAthenaListTableMetadata(ClientContext& context,
                                                              const FederationAthenaConfig& config,
                                                              const string& catalog, const string& database);

FederationAthenaWorkGroupInfo FederationAthenaGetWorkGroup(ClientContext& context,
                                                           const FederationAthenaConfig& config);

FederationAthenaWorkGroupInfo FederationAthenaCheckWorkGroup(ClientContext& context,
                                                             const FederationAthenaConfig& config);

}
