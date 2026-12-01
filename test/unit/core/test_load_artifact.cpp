// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <cstdio>
#include <filesystem>
#include <random>
#include <string>

#include "duckdb/common/http_util.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"
#include "scoped_env.hpp"
#include "transport/http_transport.hpp"
#include "unit.hpp"

using namespace duckdb;
using namespace fedtest;

#if defined(FED_UNIT_EXTENSION)

namespace {

const std::string LOAD_ATHENA = std::string("LOAD '") + FED_UNIT_EXTENSION + "'";
const std::string ATTACH_ATHENA = "ATTACH 'athena://us-east-1' AS ath (TYPE athena)";
const std::string HTTPFS_LOADED = "SELECT loaded FROM duckdb_extensions() WHERE extension_name = 'httpfs'";

struct Engine {
  NoAmbientAwsCredentials ambient;
  DBConfig config;
  unique_ptr<DuckDB> db;
  unique_ptr<Connection> con;

  Engine(bool autoload, const std::string& extension_directory) {
    config.SetOptionByName("allow_unsigned_extensions", Value(true));
    config.SetOptionByName("allow_persistent_secrets", Value(false));
    config.SetOptionByName("autoinstall_known_extensions", Value(false));
    config.SetOptionByName("autoload_known_extensions", Value(autoload));
    if (!extension_directory.empty()) {
      config.SetOptionByName("extension_directory", Value(extension_directory));
    }
    db = make_uniq<DuckDB>(nullptr, &config);
    con = make_uniq<Connection>(*db);
  }

  std::string Error(const std::string& sql) {
    auto result = con->Query(sql);
    return result->HasError() ? result->GetError() : std::string();
  }

  std::string Scalar(const std::string& sql) {
    auto result = con->Query(sql);
    return result->HasError() ? result->GetError() : ValueAt(*result, 0, 0).ToString();
  }
};

struct EmptyExtensionDirectory {
  std::string path =
      (std::filesystem::temp_directory_path() / ("fed_unit_no_httpfs_" + std::to_string(std::random_device{}())))
          .string();
  ~EmptyExtensionDirectory() {
    std::error_code ignored;
    std::filesystem::remove_all(path, ignored);
  }
};

void CheckLoadsWithoutHttpfs(bool autoload) {
  const std::string label = autoload ? "autoload on, httpfs not installed" : "autoload off";
  EmptyExtensionDirectory directory;
  Engine engine(autoload, autoload ? directory.path : "");
  if (engine.Scalar(HTTPFS_LOADED) == "true") {
    std::printf("SKIP: this engine has httpfs built in, so '%s' cannot be tried\n", label.c_str());
    return;
  }
  CheckEq(engine.Error(LOAD_ATHENA), "", label + ": LOAD athena succeeds without httpfs");
  CheckEq(engine.Scalar(HTTPFS_LOADED), "false", label + ": httpfs stays unloaded");
  CheckEq(engine.Scalar("SELECT count(*) FROM duckdb_secret_types() WHERE type IN ('aws', 's3')"), "0",
          label + ": no aws or s3 secret type is registered");
  const auto refusal = engine.Error(ATTACH_ATHENA);
  Check(Contains(refusal,
                 "Athena request: could not reach Athena at https://athena.us-east-1.amazonaws.com: the installed HTTP "
                 "client '" +
                     HTTPUtil::Get(*engine.db->instance).GetName() +
                     "' supplies neither TLS nor POST. Run LOAD httpfs first."),
        label + ": the first signed request refuses and names LOAD httpfs: " + refusal);
  Check(Contains(engine.Error("CREATE SECRET aws_identity (TYPE aws, KEY_ID 'k', SECRET 's')"), "httpfs"),
        label + ": CREATE SECRET names httpfs as the extension that carries TYPE aws");
}

}  // namespace

FED_TEST(BuiltArtifactLoadsIntoTheEngineItWasBuiltAgainst) {
  Engine engine(false, "");
  CheckEq(engine.Error(LOAD_ATHENA), "", LOAD_ATHENA);
  CheckEq(engine.Scalar("SELECT loaded FROM duckdb_extensions() WHERE extension_name = 'athena'"), "true",
          "duckdb_extensions() reports athena loaded");
  CheckEq(engine.Error("SELECT current_setting('athena_stream_stall_seconds')"), "",
          "the loaded artifact registered its settings");
}

FED_TEST(LoadAthenaSucceedsWithAutoloadOff) { CheckLoadsWithoutHttpfs(false); }

FED_TEST(LoadAthenaSucceedsWhenNoHttpfsIsInstalled) { CheckLoadsWithoutHttpfs(true); }

FED_TEST(LoadAthenaAutoloadsHttpfsWithItsSecretTypes) {
  Engine engine(true, "");
  const auto installed = engine.Scalar("SELECT installed FROM duckdb_extensions() WHERE extension_name = 'httpfs'");
  if (installed == "false") {
    std::printf("SKIP: no httpfs is installed for this engine, so the autoload pin has nothing to load\n");
    return;
  }
  CheckEq(installed, "true", "duckdb_extensions() reports whether httpfs is installed");
  CheckEq(engine.Error(LOAD_ATHENA), "", "LOAD athena with autoload on");
  CheckEq(engine.Scalar(HTTPFS_LOADED), "true", "LOAD athena autoloaded httpfs");
  Check(FederationHttpCapabilities(*engine.db->instance).tls,
        "httpfs installed the TLS client: " + HTTPUtil::Get(*engine.db->instance).GetName());
  CheckEq(engine.Scalar("SELECT string_agg(type || ':' || extension, ',' ORDER BY type) FROM duckdb_secret_types() "
                        "WHERE type IN ('aws', 's3')"),
          "aws:httpfs,s3:httpfs", "httpfs registered the aws and s3 secret types");
  const auto refusal = engine.Error(ATTACH_ATHENA);
  Check(Contains(refusal, "Athena secret: no AWS credentials are available") && Contains(refusal, "LOAD httpfs;") &&
            Contains(refusal, "LOAD aws;") &&
            Contains(refusal, "CREATE SECRET aws_identity (TYPE aws, PROVIDER credential_chain, REFRESH 'auto');"),
        "with httpfs loaded and no secret, the first signed request refuses with the credentials recipe: " + refusal);
}

#endif
