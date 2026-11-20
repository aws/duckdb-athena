// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <atomic>

#include "aws/credentials.hpp"
#include "aws/glue_client.hpp"
#include "duckdb.hpp"
#include "duckdb/main/client_context.hpp"
#include "source/profile.hpp"
#include "transport/chunk_queue.hpp"
#include "transport/http_stream.hpp"

namespace duckdb {

enum class FederationAthenaS3Tables : uint8_t {
  NONE,
  ALL,

  LIST
};

struct FederationAthenaQueryContext {
  string catalog;
  string database;
};

struct FederationAthenaConfig {
  string region;
  string athena_endpoint;
  string glue_endpoint;

  string catalog;
  FederationAthenaS3Tables s3tables = FederationAthenaS3Tables::NONE;
  vector<string> s3tables_buckets;
  string s3tables_option;
  string workgroup;
  string default_database;
  optional<FederationAthenaQueryContext> query_context;
  string secret_name;
  shared_ptr<FederationCredentialProvider> credentials;
  string engine_option;
  string engine_version;
  shared_ptr<std::atomic<AthenaEngineVersion>> selected_engine =
      make_shared_ptr<std::atomic<AthenaEngineVersion>>(AthenaEngineVersion::UNKNOWN);
  shared_ptr<std::atomic<AthenaEngineVersion>> workgroup_engine =
      make_shared_ptr<std::atomic<AthenaEngineVersion>>(AthenaEngineVersion::UNKNOWN);
  string encryption_option;
  string kms_key;
};

namespace FederationAthenaSettingName {
constexpr const char* ENDPOINT = "athena_endpoint";

constexpr const char* GLUE_ENDPOINT = "athena_glue_endpoint";
constexpr const char* WORKGROUP = "athena_workgroup";
constexpr const char* POLL_MS = "athena_poll_ms";
constexpr const char* TIMEOUT_SECONDS = "athena_timeout_seconds";
constexpr const char* ENGINE_VERSION = "athena_engine_version";
constexpr const char* FETCH_SIZE = "athena_fetch_size";
constexpr const char* RESULT_FETCHER = "athena_result_fetcher";
}

namespace FederationAthenaOptionName {
constexpr const char* REGION = "Region";
constexpr const char* WORKGROUP = "WorkGroup";
constexpr const char* CATALOG = "Catalog";
constexpr const char* S3TABLES = "S3Tables";
constexpr const char* DATABASE = "Database";
constexpr const char* SCHEMA = "Schema";
constexpr const char* OUTPUT_LOCATION = "OutputLocation";
constexpr const char* S3_OUTPUT_LOCATION = "S3OutputLocation";
constexpr const char* SECRET = "Secret";
constexpr const char* ENGINE_VERSION = "EngineVersion";
constexpr const char* ENCRYPTION_OPTION = "EncryptionOption";
constexpr const char* KMS_KEY = "KmsKey";
}

constexpr const char* FEDERATION_ATHENA_SCHEME = "athena://";
constexpr const char* FEDERATION_ATHENA_DEFAULT_WORKGROUP = "primary";
constexpr const char* FEDERATION_ATHENA_DEFAULT_CATALOG = "AwsDataCatalog";

constexpr const char* FEDERATION_ATHENA_S3TABLES_PARENT = "s3tablescatalog";
constexpr const char* FEDERATION_ATHENA_S3TABLES_NONE = "none";
constexpr idx_t FEDERATION_ATHENA_DEFAULT_POLL_MS = 200;
constexpr idx_t FEDERATION_ATHENA_MAX_POLL_MS = 60000;
constexpr idx_t FEDERATION_ATHENA_DEFAULT_TIMEOUT_SECONDS = 900;
constexpr idx_t FEDERATION_ATHENA_MAX_TIMEOUT_SECONDS = 31536000;

bool FederationAthenaIsEndpoint(const string& endpoint);

FederationAthenaConfig FederationAthenaResolveConfig(DatabaseInstance& db, optional_ptr<ClientContext> context,
                                                     const string& endpoint,
                                                     optional_ptr<const unordered_map<string, Value>> options);

}
