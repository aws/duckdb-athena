// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "settings/attach_options.hpp"

#include <chrono>
#include <random>
#include <thread>

#include "aws/athena_client.hpp"
#include "aws/credentials.hpp"
#include "aws/endpoint_validation.hpp"
#include "aws/glue_client.hpp"
#include "aws/result_output.hpp"
#include "aws/sigv4.hpp"
#include "diagnostics/failure.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/extension_manager.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "engine/catalog.hpp"
#include "settings/settings.hpp"
#include "source/profile.hpp"
#include "source/type_registry.hpp"
#include "transport/chunk_queue.hpp"
#include "transport/http_stream.hpp"
#include "transport/http_transport.hpp"
#include "yyjson.hpp"

namespace duckdb {

bool FederationAthenaIsEndpoint(const string& endpoint) {
  return StringUtil::StartsWith(StringUtil::Lower(endpoint), FEDERATION_ATHENA_SCHEME);
}

namespace {

const Value* FindAttachOption(optional_ptr<const unordered_map<string, Value>> options, const char* name) {
  if (!options) {
    return nullptr;
  }
  for (const auto& entry : *options) {
    if (StringUtil::CIEquals(entry.first, name)) {
      return &entry.second;
    }
  }
  return nullptr;
}

string ReadAttachOption(optional_ptr<const unordered_map<string, Value>> options, const char* name,
                        const char* alias_name) {
  auto* primary = FindAttachOption(options, name);
  auto* alias = alias_name ? FindAttachOption(options, alias_name) : nullptr;
  for (const auto* given : {primary, alias}) {
    if (given && given->type().id() == LogicalTypeId::BOOLEAN) {
      throw FederationError<InvalidInputException>(
          FederationOperation::ATTACH,
          "option %s is set to the boolean '%s' but takes a string. Give it a value, since a bare "
          "option reads as the flag true.",
          given == primary ? name : alias_name, given->GetValue<bool>() ? "true" : "false");
    }
  }
  auto as_string = [](const Value& value) { return StringValue::Get(value.DefaultCastAs(LogicalType::VARCHAR)); };
  string value;
  const char* spelling;
  if (primary && alias) {
    const auto first = as_string(*primary);
    const auto second = as_string(*alias);
    if (!StringUtil::CIEquals(first, second)) {
      throw FederationError<InvalidInputException>(
          FederationOperation::ATTACH, "%s '%s' and %s '%s' are two spellings of one option and disagree. Set only %s.",
          name, first, alias_name, second, name);
    }
    value = first;
    spelling = name;
  } else if (primary) {
    value = as_string(*primary);
    spelling = name;
  } else if (alias) {
    value = as_string(*alias);
    spelling = alias_name;
  } else {
    return string();
  }
  if (value.empty()) {
    throw FederationError<InvalidInputException>(
        FederationOperation::ATTACH, "option %s is an empty string. Give it a value or drop the option.", spelling);
  }
  return value;
}

constexpr const char* ATHENA_OPTION_NAMES[] = {FederationAthenaOptionName::REGION,
                                               FederationAthenaOptionName::WORKGROUP,
                                               FederationAthenaOptionName::CATALOG,
                                               FederationAthenaOptionName::S3TABLES,
                                               FederationAthenaOptionName::DATABASE,
                                               FederationAthenaOptionName::SCHEMA,
                                               FederationAthenaOptionName::SECRET,
                                               FederationAthenaOptionName::ENGINE_VERSION,
                                               FederationAthenaOptionName::ENCRYPTION_OPTION,
                                               FederationAthenaOptionName::KMS_KEY};

constexpr const char* ATHENA_KEY_OPTION_NAMES[] = {"User",        "Password",        "UID",         "PWD",
                                                   "AccessKeyId", "SecretAccessKey", "SessionToken"};
constexpr const char* ATHENA_PROFILE_OPTION_NAMES[] = {"ProfileName", "AwsProfile"};

template <size_t N>
bool NamesOneOf(const string& value, const char* const (&names)[N]) {
  for (const auto* name : names) {
    if (StringUtil::CIEquals(value, name)) {
      return true;
    }
  }
  return false;
}

void RefuseClientOutputLocation(optional_ptr<const unordered_map<string, Value>> options) {
  for (const auto* name :
       {FederationAthenaOptionName::OUTPUT_LOCATION, FederationAthenaOptionName::S3_OUTPUT_LOCATION}) {
    if (auto* given = FindAttachOption(options, name)) {
      const auto value = given->ToString();
      throw FederationError<InvalidInputException>(
          FederationOperation::ATTACH, FederationCheckAthenaResultOutput(value.empty() ? "(empty)" : value).error);
    }
  }
}

void RefuseKeyBearingOptions(const unordered_map<string, Value>& options) {
  for (const auto& entry : options) {
    if (NamesOneOf(entry.first, ATHENA_KEY_OPTION_NAMES)) {
      throw FederationError<InvalidInputException>(
          FederationOperation::ATTACH,
          "option %s is not accepted because keys never go on the statement, where they would land in "
          "notebooks and logs. Run %s.",
          entry.first, FEDERATION_SECRET_RECIPE);
    }
  }
}

void RefuseProfileOptions(optional_ptr<const unordered_map<string, Value>> options) {
  for (const auto* name : ATHENA_PROFILE_OPTION_NAMES) {
    if (auto* given = FindAttachOption(options, name)) {
      const bool bare = given->type().id() == LogicalTypeId::BOOLEAN;
      const auto value = bare ? string() : StringValue::Get(given->DefaultCastAs(LogicalType::VARCHAR));
      throw FederationError<InvalidInputException>(
          FederationOperation::ATTACH,
          "option %s is not supported: an athena:// catalog reads no AWS profile and signs with DuckDB "
          "secrets only. Read the profile into a secret with LOAD aws; CREATE SECRET aws_identity (TYPE aws, PROVIDER "
          "credential_chain, PROFILE '%s', REFRESH 'auto'); adding CHAIN 'sso' for an SSO profile or CHAIN 'process' "
          "for a credential_process profile, then attach with Secret 'aws_identity'. The default profile needs no "
          "PROFILE.",
          bare ? string(name) : name + (" '" + value + "'"), value.empty() ? "<name>" : value);
    }
  }
}

constexpr const char* ATHENA_ENCRYPTION_SSE_S3 = "SSE_S3";
constexpr const char* ATHENA_ENCRYPTION_SSE_KMS = "SSE_KMS";

void ResolveResultEncryption(optional_ptr<const unordered_map<string, Value>> options, FederationAthenaConfig& config) {
  const auto option =
      StringUtil::Upper(ReadAttachOption(options, FederationAthenaOptionName::ENCRYPTION_OPTION, nullptr));
  const auto kms_key = ReadAttachOption(options, FederationAthenaOptionName::KMS_KEY, nullptr);
  if (option.empty()) {
    if (!kms_key.empty()) {
      throw FederationError<InvalidInputException>(
          FederationOperation::ATTACH,
          "KmsKey '%s' is set without EncryptionOption, so nothing would use the key. Add "
          "EncryptionOption 'SSE_KMS' or drop KmsKey.",
          kms_key);
    }
    return;
  }
  if (option == ATHENA_ENCRYPTION_SSE_KMS) {
    if (kms_key.empty()) {
      throw FederationError<InvalidInputException>(
          FederationOperation::ATTACH,
          "EncryptionOption 'SSE_KMS' needs a KmsKey. Add KmsKey with the ARN or key id Athena encrypts "
          "the results with.");
    }
  } else if (option == ATHENA_ENCRYPTION_SSE_S3) {
    if (!kms_key.empty()) {
      throw FederationError<InvalidInputException>(
          FederationOperation::ATTACH,
          "EncryptionOption 'SSE_S3' takes no KmsKey, but KmsKey '%s' is set. Use EncryptionOption "
          "'SSE_KMS' to encrypt with that key, or drop KmsKey.",
          kms_key);
    }
  } else {
    throw FederationError<InvalidInputException>(
        FederationOperation::ATTACH,
        "EncryptionOption '%s' is not supported, and a CSE_KMS result cannot be decrypted here. Use "
        "SSE_S3 or SSE_KMS.",
        option);
  }
  config.encryption_option = option;
  config.kms_key = kms_key;
}

void ReadS3TablesOption(optional_ptr<const unordered_map<string, Value>> options, FederationAthenaConfig& config) {
  auto* given = FindAttachOption(options, FederationAthenaOptionName::S3TABLES);
  if (!given) {
    config.s3tables = FederationAthenaS3Tables::NONE;
    return;
  }
  if (given->type().id() == LogicalTypeId::BOOLEAN) {
    throw FederationError<InvalidInputException>(
        FederationOperation::ATTACH,
        "S3Tables is set to the boolean '%s' and is not a flag. Spell it 'none', '*' or 'all', or a "
        "comma-separated list of table bucket names.",
        given->GetValue<bool>() ? "true" : "false");
  }
  config.s3tables_option = StringValue::Get(given->DefaultCastAs(LogicalType::VARCHAR));
  auto value = config.s3tables_option;
  StringUtil::Trim(value);
  if (value.empty()) {
    throw FederationError<InvalidInputException>(
        FederationOperation::ATTACH,
        "S3Tables is empty. Spell it 'none' for no table bucket, '*' or 'all' for every one, or a "
        "comma-separated list of table bucket names.");
  }
  const auto lower = StringUtil::Lower(value);
  if (lower == FEDERATION_ATHENA_S3TABLES_NONE) {
    config.s3tables = FederationAthenaS3Tables::NONE;
    return;
  }
  if (lower == "*" || lower == "all") {
    config.s3tables = FederationAthenaS3Tables::ALL;
    return;
  }
  vector<string> buckets;
  for (auto& bucket : FederationSplitKeepingEmpties(value, ',')) {
    StringUtil::Trim(bucket);
    if (bucket.empty()) {
      throw FederationError<InvalidInputException>(
          FederationOperation::ATTACH,
          "S3Tables '%s' has an empty name in it. Spell it 'none' for no table bucket, '*' or 'all' for "
          "every one, or a comma-separated list of table bucket names.",
          config.s3tables_option);
    }
    buckets.push_back(std::move(bucket));
  }
  config.s3tables = FederationAthenaS3Tables::LIST;
  config.s3tables_buckets = std::move(buckets);
}

void RefuseUnknownAttachOptions(optional_ptr<const unordered_map<string, Value>> options) {
  if (!options) {
    return;
  }
  RefuseKeyBearingOptions(*options);
  RefuseProfileOptions(options);
  set<string> unknown;
  for (const auto& entry : *options) {
    if (!NamesOneOf(entry.first, ATHENA_OPTION_NAMES)) {
      unknown.insert(entry.first);
    }
  }
  if (unknown.empty()) {
    return;
  }
  vector<string> accepted;
  for (const auto* name : ATHENA_OPTION_NAMES) {
    accepted.emplace_back(name);
  }
  throw FederationError<InvalidInputException>(FederationOperation::ATTACH,
                                               "unknown options: %s. An athena:// ATTACH takes %s, in any letter case.",
                                               StringUtil::Join(unknown, ", "), StringUtil::Join(accepted, ", "));
}

}

FederationAthenaConfig FederationAthenaResolveConfig(DatabaseInstance& db, optional_ptr<ClientContext> context,
                                                     const string& endpoint,
                                                     optional_ptr<const unordered_map<string, Value>> options) {
  RefuseClientOutputLocation(options);
  RefuseUnknownAttachOptions(options);
  FederationAthenaConfig config;
  auto remainder = endpoint.substr(std::string(FEDERATION_ATHENA_SCHEME).size());
  const auto slash = remainder.find('/');
  string path_workgroup;
  if (slash == string::npos) {
    config.region = remainder;
  } else {
    config.region = remainder.substr(0, slash);
    path_workgroup = remainder.substr(slash + 1);
    StringUtil::Trim(path_workgroup);
  }
  StringUtil::Trim(config.region);
  config.region = StringUtil::Lower(config.region);
  if (config.region.empty()) {
    throw FederationError<InvalidInputException>(
        FederationOperation::ATTACH,
        "'%s' names no region. Spell the path athena://<region> for the primary workgroup or "
        "athena://<region>/<workgroup> for another one.",
        endpoint);
  }
  if (path_workgroup.find(',') != string::npos) {
    throw FederationError<InvalidInputException>(
        FederationOperation::ATTACH,
        "'%s' lists databases after the region, and the path takes only an optional workgroup, with "
        "every database of the data catalog in scope. Spell it athena://%s for the primary workgroup or "
        "athena://%s/<workgroup> for another one.",
        endpoint, config.region, config.region);
  }
  if (path_workgroup.find('/') != string::npos) {
    throw FederationError<InvalidInputException>(
        FederationOperation::ATTACH,
        "'%s' has more than one path segment after the region, and the path takes only the workgroup. "
        "Spell it athena://%s for the primary workgroup or athena://%s/<workgroup> for another one.",
        endpoint, config.region, config.region);
  }

  const auto option_region = ReadAttachOption(options, FederationAthenaOptionName::REGION, nullptr);
  if (!option_region.empty() && !StringUtil::CIEquals(option_region, config.region)) {
    throw FederationError<InvalidInputException>(
        FederationOperation::ATTACH,
        "the path names region '%s' and the option Region '%s' disagrees. Drop the option or make the "
        "two agree.",
        config.region, option_region);
  }

  const auto option_workgroup = ReadAttachOption(options, FederationAthenaOptionName::WORKGROUP, nullptr);
  if (!path_workgroup.empty() && !option_workgroup.empty() && !StringUtil::CIEquals(path_workgroup, option_workgroup)) {
    throw FederationError<InvalidInputException>(
        FederationOperation::ATTACH,
        "the path names workgroup '%s' and the option WorkGroup '%s' disagrees. Set only one of them.", path_workgroup,
        option_workgroup);
  }
  config.catalog = ReadAttachOption(options, FederationAthenaOptionName::CATALOG, nullptr);
  if (config.catalog.empty()) {
    config.catalog = FEDERATION_ATHENA_DEFAULT_CATALOG;
  }
  ReadS3TablesOption(options, config);
  config.default_database =
      ReadAttachOption(options, FederationAthenaOptionName::DATABASE, FederationAthenaOptionName::SCHEMA);
  config.secret_name = ReadAttachOption(options, FederationAthenaOptionName::SECRET, nullptr);
  config.credentials = make_shared_ptr<FederationCredentialProvider>(config.region, config.secret_name);
  config.engine_option = ReadAttachOption(options, FederationAthenaOptionName::ENGINE_VERSION, nullptr);
  ResolveResultEncryption(options, config);

  config.athena_endpoint = FederationStringSetting(context, FederationAthenaSettingName::ENDPOINT,
                                                   "https://athena." + config.region + ".amazonaws.com");
  config.glue_endpoint = FederationStringSetting(context, FederationAthenaSettingName::GLUE_ENDPOINT,
                                                 FederationGlueDefaultEndpoint(config.region));
  if (!option_workgroup.empty()) {
    config.workgroup = option_workgroup;
  } else if (!path_workgroup.empty()) {
    config.workgroup = path_workgroup;
  } else {
    config.workgroup =
        FederationStringSetting(context, FederationAthenaSettingName::WORKGROUP, FEDERATION_ATHENA_DEFAULT_WORKGROUP);
  }
  AthenaRequireKnownEngineVersion(config.engine_option);
  if (AthenaEngineVersionFor(config.engine_option) == AthenaEngineVersion::V3) {
    throw FederationError<InvalidInputException>(
        FederationOperation::ATTACH,
        "EngineVersion 'Athena engine version 3' is not supported. Use EngineVersion 'Athena DuckDB' or "
        "omit EngineVersion.");
  }
  (void)db;
  return config;
}

}
