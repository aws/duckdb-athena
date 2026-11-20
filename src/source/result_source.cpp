// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "source/result_source.hpp"

#include <functional>

#include "aws/credentials.hpp"
#include "aws/sigv4.hpp"
#include "diagnostics/failure.hpp"
#include "duckdb/common/string_util.hpp"
#include "engine/scan.hpp"
#include "settings/settings.hpp"
#include "source/athena_stream.hpp"
#include "source/remote_source.hpp"
#include "transport/arrow_ipc/arrow_type_recovery.hpp"
#include "transport/arrow_ipc/schema_cache_key.hpp"
#include "transport/arrow_ipc/stream_result.hpp"

namespace duckdb {

string FederationAthenaSubmissionScope(ClientContext& context, const FederationAthenaConfig& config) {
  string scope;
  const auto query_context = FederationAthenaQueryContextFor(config);
  for (const auto& field : {config.catalog, config.workgroup, config.default_database, query_context.catalog,
                            query_context.database, FederationAthenaEngineVersionFor(&context, config),
                            config.athena_endpoint, config.encryption_option, config.kms_key}) {
    scope += "|" + to_string(field.size()) + ":" + field;
  }
  return scope;
}

unique_ptr<FederationStreamResult> AthenaArrowStreamResultSource::MakeStreamResult(
    ClientContext& context, const string& sql, idx_t queue_max_bytes, const string& transaction_id,
    const vector<string>& execution_parameters, const string& metadata_sql) {
  const auto credentials = config_.credentials->Get(context);
  const auto token_digest =
      credentials.session_token.empty() ? string() : FederationSha256Hex(*context.db, credentials.session_token);
  const auto identity_fingerprint = FederationIdentityFingerprint(credentials.access_key_id, token_digest);
  auto cache_identity = identity_fingerprint + FederationAthenaSubmissionScope(context, config_) +
                        "|generation=" + FederationSchemaCacheGeneration(endpoint_);
  if (!execution_parameters.empty()) {
    cache_identity += "|parameters=" + StringUtil::Join(execution_parameters, "\x1f");
  }
  auto metadata = metadata_sql;
  if (metadata.size() > FEDERATION_MAX_QUERY_BYTES) {
    metadata.clear();
  }
  if (!metadata.empty()) {
    cache_identity += "|metadata-only";
  }
  return make_uniq<AthenaStreamResult>(context, endpoint_, sql, queue_max_bytes, transaction_id, config_,
                                       engine_version_, cache_identity, execution_parameters, metadata);
}

AthenaRowRoute AthenaArrowStreamResultSource::WriteRoute() const {
  return AthenaRowRoute{engine_, engine_version_, AthenaResultFetcher::AUTO, true};
}

unique_ptr<TableRef> AthenaArrowStreamResultSource::ExecuteFragment(FedFragmentRequest& request) {
  if (!request.rendered && FederationAthenaStatementWrites(request.context, config_, engine_, request.fragment_sql,
                                                           request.execution_parameters)) {
    return FederationAthenaDeferredWriteScanRef(
        request.context, config_, AthenaRowRoute{engine_, engine_version_, AthenaResultFetcher::AUTO, true},
        AthenaResultSourceKind::ARROW_STREAM, request.fragment_sql, request.execution_parameters);
  }
  auto result = MakeStreamResult(request.context, request.fragment_sql, request.queue_max_bytes, request.transaction_id,
                                 request.execution_parameters,
                                 request.rendered ? FederationAthenaMetadataQuery(request.fragment_sql) : string());
  result->TrySetDeclaredSchema(request.output_names, request.output_types, std::move(request.output_origins),
                               request.output_names_fixed);
  if (!request.rendered) {
    result->ReadExecutionAgainOnRescan();
  }
  return MakeArrowIpcStreamScanRef(request.context, std::move(result), request.declared, request.estimated_rows);
}

unique_ptr<TableRef> AthenaResultSource::ShipStatement(ClientContext& context, const string& sql,
                                                       const string& rediscover, FederationStatementResult result,
                                                       const string& clear, const FederationDdlTable& ddl_table) const {
  return FederationAthenaDeferredWriteScanRef(context, config_, WriteRoute(), Route(), sql, {}, rediscover, result,
                                              clear, ddl_table);
}

TableFunction AthenaResultSource::TableScan(ClientContext&, const string&, const string&, TableCatalogEntry&,
                                            unique_ptr<FunctionData>&, optional_ptr<const BoundAtClause>) {
  throw FederationError<InternalException>(FederationOperation::SCAN,
                                           "this Athena result source declares no table scan of its own");
}

namespace {

struct FetcherSpelling {
  const char* name;
  AthenaResultFetcher fetcher;
};

constexpr FetcherSpelling FETCHER_SPELLINGS[] = {
    {ATHENA_RESULT_FETCHER_AUTO, AthenaResultFetcher::AUTO},
    {ATHENA_RESULT_FETCHER_S3, AthenaResultFetcher::S3},
    {ATHENA_RESULT_FETCHER_STREAM, AthenaResultFetcher::GET_QUERY_RESULTS_STREAM},
    {ATHENA_RESULT_FETCHER_PAGED, AthenaResultFetcher::GET_QUERY_RESULTS},
    {ATHENA_RESULT_FETCHER_ARROW, AthenaResultFetcher::GET_QUERY_RESULT_STREAM},
};

static_assert(static_cast<idx_t>(AthenaResultFetcher::GET_QUERY_RESULT_STREAM) + 1 ==
                  sizeof(FETCHER_SPELLINGS) / sizeof(FETCHER_SPELLINGS[0]),
              "every result fetcher needs a spelling: the parser, the names and the messages read this table");

string FetcherSpellings(const std::function<bool(AthenaResultFetcher)>& include) {
  vector<string> names;
  for (const auto& entry : FETCHER_SPELLINGS) {
    if (include(entry.fetcher)) {
      names.push_back(string("'") + entry.name + "'");
    }
  }
  return StringUtil::Join(names, ", ");
}

}  // namespace

AthenaResultFetcher AthenaResultFetcherFor(const string& spelling) {
  for (const auto& entry : FETCHER_SPELLINGS) {
    if (StringUtil::CIEquals(spelling, entry.name)) {
      return entry.fetcher;
    }
  }
  throw FederationError<InvalidInputException>(
      FederationOperation::NONE, "%s is '%s', which names no result fetcher. Use one of %s, in any letter case.",
      FederationAthenaSettingName::RESULT_FETCHER, spelling,
      FetcherSpellings([](AthenaResultFetcher) { return true; }));
}

const char* AthenaResultFetcherName(AthenaResultFetcher fetcher) {
  for (const auto& entry : FETCHER_SPELLINGS) {
    if (entry.fetcher == fetcher) {
      return entry.name;
    }
  }
  throw FederationError<InternalException>(FederationOperation::NONE, "a result fetcher has no spelling");
}

AthenaResultFetcher FederationAthenaResultFetcher(optional_ptr<ClientContext> context) {
  return AthenaResultFetcherFor(
      FederationStringSetting(context, FederationAthenaSettingName::RESULT_FETCHER, ATHENA_RESULT_FETCHER_AUTO));
}

bool AthenaResultFetcherAvailable(AthenaResultFetcher fetcher, AthenaEngineVersion engine, bool customer_bucket) {
  switch (fetcher) {
    case AthenaResultFetcher::S3:
      return customer_bucket;
    case AthenaResultFetcher::GET_QUERY_RESULTS_STREAM:
      return false;
    case AthenaResultFetcher::GET_QUERY_RESULT_STREAM:
      return !customer_bucket && engine == AthenaEngineVersion::V4;
    default:
      return true;
  }
}

void AthenaRequireResultFetcherAvailable(AthenaResultFetcher fetcher, AthenaEngineVersion engine, bool customer_bucket,
                                         const string& workgroup) {
  if (AthenaResultFetcherAvailable(fetcher, engine, customer_bucket)) {
    return;
  }
  throw FederationError<InvalidInputException>(
      FederationOperation::QUERY,
      "result fetcher '%s' is not available for '%s' with %s on workgroup '%s', which takes %s. RESET %s "
      "or set it to one of those.",
      AthenaResultFetcherName(fetcher), AthenaEngineVersionName(engine),
      customer_bucket ? "an S3 output location" : "managed query results", workgroup,
      FetcherSpellings([&](AthenaResultFetcher candidate) {
        return AthenaResultFetcherAvailable(candidate, engine, customer_bucket);
      }),
      FederationAthenaSettingName::RESULT_FETCHER);
}

AthenaResultSourceKind FederationAthenaChooseResultSource(AthenaEngineVersion engine, bool customer_bucket,
                                                          AthenaResultFetcher fetcher) {
  if (engine == AthenaEngineVersion::UNKNOWN) {
    throw FederationError<InternalException>(FederationOperation::QUERY,
                                             "a statement was routed to a result source before its engine was known");
  }
  if (fetcher == AthenaResultFetcher::GET_QUERY_RESULT_STREAM) {
    return AthenaResultSourceKind::ARROW_STREAM;
  }
  if (fetcher != AthenaResultFetcher::AUTO) {
    return AthenaResultSourceKind::OUTPUT_LOCATION_FILE;
  }
  return engine == AthenaEngineVersion::V4 && !customer_bucket ? AthenaResultSourceKind::ARROW_STREAM
                                                               : AthenaResultSourceKind::OUTPUT_LOCATION_FILE;
}

unique_ptr<AthenaResultSource> FederationAthenaMakeResultSource(string endpoint, const FederationAthenaConfig& config,
                                                                AthenaEngineVersion engine, string engine_version,
                                                                bool customer_bucket, AthenaResultFetcher fetcher) {
  if (FederationAthenaChooseResultSource(engine, customer_bucket, fetcher) ==
      AthenaResultSourceKind::OUTPUT_LOCATION_FILE) {
    return make_uniq<AthenaFileResultSource>(std::move(endpoint), config, engine, std::move(engine_version), fetcher,
                                             !customer_bucket);
  }
  return make_uniq<AthenaArrowStreamResultSource>(std::move(endpoint), config, engine, std::move(engine_version));
}

}
