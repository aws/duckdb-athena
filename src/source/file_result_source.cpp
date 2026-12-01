// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <functional>
#include <istream>

#include "aws/s3_object.hpp"
#include "diagnostics/failure.hpp"
#include "diagnostics/log.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/catalog/entry_lookup_info.hpp"
#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/main/query_result.hpp"
#include "duckdb/main/setting_info.hpp"
#include "duckdb/parser/expression/subquery_expression.hpp"
#include "duckdb/parser/parsed_expression_iterator.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/query_node/merge_query_node.hpp"
#include "duckdb/parser/query_node/recursive_cte_node.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/query_node/set_operation_node.hpp"
#include "duckdb/parser/query_node/update_query_node.hpp"
#include "duckdb/parser/statement/copy_statement.hpp"
#include "duckdb/parser/statement/delete_statement.hpp"
#include "duckdb/parser/statement/explain_statement.hpp"
#include "duckdb/parser/statement/insert_statement.hpp"
#include "duckdb/parser/statement/merge_into_statement.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/statement/update_statement.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/expressionlistref.hpp"
#include "duckdb/parser/tableref/joinref.hpp"
#include "duckdb/parser/tableref/pivotref.hpp"
#include "duckdb/parser/tableref/showref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include "duckdb/transaction/meta_transaction.hpp"
#include "engine/catalog.hpp"
#include "engine/engine_compat.hpp"
#include "engine/metadata_cache.hpp"
#include "engine/write.hpp"
#include "settings/attach_options.hpp"
#include "settings/settings.hpp"
#include "source/csv_parser.hpp"
#include "source/query_results_page.hpp"
#include "source/remote_source.hpp"
#include "source/result_source.hpp"
#include "source/row_cells.hpp"
#include "source/row_scan.hpp"
#include "source/s3_metadata.hpp"
#include "source/time_travel.hpp"
#include "source/type_registry.hpp"
#include "transport/arrow_ipc/arrow_type_recovery.hpp"
#include "transport/arrow_ipc/stream_result.hpp"
#include "transport/http_stream.hpp"
#include "transport/service_error.hpp"
#include "yyjson.hpp"

namespace duckdb {

namespace {

struct AthenaFallbackReason {
  string why;
  string remedy;
};

bool RequiresEngineOverride(AthenaEngineVersion workgroup_engine, AthenaEngineVersion routed) {
  return workgroup_engine != AthenaEngineVersion::UNKNOWN && workgroup_engine != routed;
}

bool HasStableEngineSelection(ClientContext& context, const FederationAthenaConfig& config, bool overridden) {
  if (overridden) {
    return false;
  }
  if (!config.engine_version.empty()) {
    return true;
  }
  Value selection;
  auto lookup = context.TryGetCurrentSetting(FederationSettingName::ENGINE_VERSION, selection);
  return lookup && lookup.GetScope() == SettingScope::LOCAL && !selection.IsNull() &&
         !StringValue::Get(selection).empty();
}

string MissingLocationReport(const FederationAthenaConfig& config, const FederationAthenaExecution& execution,
                             const string& wanted) {
  if (!execution.output_location.empty()) {
    return StringUtil::Format(
        "a result location this extension cannot parse, so %s cannot be read: '%s' is not an s3://bucket/key location.",
        wanted, execution.output_location);
  }
  const auto lead = StringUtil::Format("no S3 result location, so %s cannot be read", wanted);
  return FederationFollowedBy(lead, FederationAthenaResultStorageChangedAdvice(config.workgroup, true));
}

constexpr const char* CSE_KMS_REMEDY =
    " Change the workgroup's result encryption to SSE_S3 or SSE_KMS, or ATTACH with EncryptionOption 'SSE_S3', or "
    "'SSE_KMS' with a KmsKey, on a workgroup that neither enforces its configuration nor sets CSE_KMS as its minimum "
    "encryption.";

bool ClientSideEncrypted(const FederationAthenaExecution& execution) {
  return StringUtil::CIEquals(execution.encryption_option, "CSE_KMS");
}

string ClientSideEncryptedWhy(const FederationAthenaExecution& execution) {
  return StringUtil::Format("its result is client-side encrypted with %s and key '%s'", execution.encryption_option,
                            execution.kms_key);
}

bool UtilityOrDdl(const FederationAthenaExecution& execution) {
  return StringUtil::CIEquals(execution.statement_type, "UTILITY") ||
         StringUtil::CIEquals(execution.statement_type, "DDL");
}

bool RanOnAthenaDuckDb(const FederationAthenaExecution& execution) {
  return AthenaEngineVersionFor(execution.effective_engine_version) == AthenaEngineVersion::V4;
}

bool PlainTextResult(const FederationAthenaExecution& execution) {
  if (!execution.output_location.empty()) {
    return StringUtil::EndsWith(execution.output_location, ".txt");
  }
  return !RanOnAthenaDuckDb(execution) &&
         (UtilityOrDdl(execution) || StringUtil::CIEquals(execution.substatement_type, "EXPLAIN"));
}

FederationS3Location ResultObject(const FederationAthenaConfig& config, const FederationAthenaExecution& execution,
                                  const string& wanted) {
  if (ClientSideEncrypted(execution)) {
    throw FederationError<InvalidInputException>(FederationOperation::RESULT,
                                                 "execution %s: %s, so %s cannot be read from S3.%s", execution.id,
                                                 ClientSideEncryptedWhy(execution), wanted, CSE_KMS_REMEDY);
  }
  FederationS3Location location;
  if (!FederationParseS3Location(execution.output_location, location)) {
    throw FederationError<InvalidInputException>(FederationOperation::RESULT, "execution %s ran on '%s' and reports %s",
                                                 execution.id, execution.effective_engine_version,
                                                 MissingLocationReport(config, execution, wanted));
  }
  return location;
}

InvalidInputException HeaderRowMissing(const FederationAthenaExecution& execution, idx_t width) {
  return FederationError<InvalidInputException>(
      FederationOperation::RESULT,
      "the result of execution %s is empty where a header row of %llu columns was expected", execution.id,
      static_cast<unsigned long long>(width));
}

void VerifyDescribedNames(const vector<AthenaRowCell>& header, const FederationAthenaExecution& execution,
                          const vector<AthenaRowColumn>& described) {
  for (idx_t i = 0; i < described.size(); i++) {
    if (!StringUtil::CIEquals(header[i].value, described[i].name)) {
      throw FederationError<InvalidInputException>(
          FederationOperation::RESULT,
          "the header row of execution %s names column %llu \"%s\" where \"%s\" was described, so the "
          "fields cannot be read by position",
          execution.id, static_cast<unsigned long long>(i), header[i].value, described[i].name);
    }
  }
}

void VerifyHeaderRow(std::istream& input, std::string& line, std::vector<AthenaCsvColumn>& columns,
                     const FederationAthenaExecution& execution, const vector<AthenaRowColumn>& described) {
  if (!AthenaParseCsvLine(input, line, columns)) {
    throw FederationError<InvalidInputException>(
        FederationOperation::RESULT, "the header row of execution %s does not carry %llu quoted fields: %s",
        execution.id, static_cast<unsigned long long>(described.size()), AthenaTextPreview(line));
  }
}

class AthenaCsvRowCursor final : public AthenaRowCursor {
 public:
  AthenaCsvRowCursor(ClientContext& context, const FederationAthenaConfig& config,
                     const FederationAthenaExecution& execution, const vector<AthenaRowColumn>& described,
                     bool require_count_header = false)
      : execution_(execution),
        plain_text_(PlainTextResult(execution)),
        location_(ResultObject(config, execution, "its CSV result")),
        object_(context, config, location_, FEDERATION_S3_MIN_BLOCK_BYTES, FederationAthenaFetchSize(context)),
        input_(&object_),
        columns_(described.size()) {
    input_.exceptions(std::ios::badbit);
    if (!FederationAthenaResultHasHeaderRow(execution)) {
      input_.peek();
      return;
    }
    if (!AthenaReadCsvPhysicalLine(input_, line_)) {
      throw HeaderRowMissing(execution, described.size());
    }
    if (!plain_text_) {
      VerifyHeaderRow(input_, line_, columns_, execution, described);
      if (require_count_header &&
          (columns_.size() != 1 || !StringUtil::CIEquals(columns_[0].column, FEDERATION_WRITE_COUNT_COLUMN))) {
        throw FederationError<InvalidInputException>(
            FederationOperation::RESULT, "the header row of execution %s does not describe a %s result: %s",
            execution.id, FEDERATION_WRITE_COUNT_COLUMN, AthenaTextPreview(line_));
      }
    }
    object_.RecordRow();
  }

  bool Next(ClientContext& context, vector<AthenaRowCell>& row) override {
    if (!AthenaReadCsvPhysicalLine(input_, line_)) {
      FEDERATION_LOG(
          context,
          FederationMessage(FederationOperation::RESULT,
                            "execution %s: read %llu bytes of CSV in %llu ranged blocks from result object %s"),
          execution_.id, static_cast<unsigned long long>(object_.BytesRead()),
          static_cast<unsigned long long>(object_.Blocks()), execution_.output_location);
      return false;
    }
    if (plain_text_ ? !AthenaParseTabDelimitedLine(line_, columns_) : !AthenaParseCsvLine(input_, line_, columns_)) {
      throw FederationError<InvalidInputException>(
          FederationOperation::RESULT, "a line of execution %s is not the %s Athena writes: %s", execution_.id,
          plain_text_ ? "tab-delimited text" : "CSV", AthenaTextPreview(line_));
    }
    object_.RecordRow();
    AthenaRowCellsFrom(columns_, row, Wanted());
    return true;
  }

 private:
  const FederationAthenaExecution execution_;
  const bool plain_text_;
  const FederationS3Location location_;
  FederationS3ObjectStream object_;
  std::istream input_;
  std::string line_;
  std::vector<AthenaCsvColumn> columns_;
};

string FallbackFailure(const string& query_id, const AthenaFallbackReason& reason, const char* operation,
                       const string& failure) {
  return StringUtil::Format("execution %s: %s, so its rows were requested through athena:%s, which failed: %s",
                            query_id, reason.why, operation, FederationFollowedBy(failure, reason.remedy));
}

void ReadHeaderRow(ClientContext& context, AthenaRowCursor& cursor, const FederationAthenaExecution& execution,
                   const vector<AthenaRowColumn>& described) {
  if (!FederationAthenaResultHasHeaderRow(execution)) {
    return;
  }
  vector<AthenaRowCell> header;
  if (!cursor.Next(context, header)) {
    throw HeaderRowMissing(execution, described.size());
  }
  if (!PlainTextResult(execution)) {
    VerifyDescribedNames(header, execution, described);
  }
}

class AthenaPagedRowCursor final : public AthenaRowCursor {
 public:
  AthenaPagedRowCursor(ClientContext& context, const FederationAthenaConfig& config,
                       const FederationAthenaExecution& execution, const vector<AthenaRowColumn>& described,
                       AthenaFallbackReason reason)
      : config_(config),
        execution_(execution),
        width_(described.size()),
        tab_delimited_(PlainTextResult(execution)),
        reason_(std::move(reason)) {
    FEDERATION_LOG(context,
                   FederationMessage(FederationOperation::RESULT,
                                     "execution %s: rows are read through GetQueryResults in pages of %llu "
                                     "rows on %s"),
                   execution.id, static_cast<unsigned long long>(ATHENA_QUERY_RESULTS_PAGE_ROWS),
                   AthenaEngineVersionName(AthenaEngineVersion::V4));
    ReadHeaderRow(context, *this, execution, described);
  }

  bool Next(ClientContext& context, vector<AthenaRowCell>& row) override {
    idx_t empty_pages = 0;
    while (position_ == page_.rows.size()) {
      if (last_page_) {
        return false;
      }
      if (empty_pages++ == ATHENA_MAX_CONSECUTIVE_EMPTY_PAGES) {
        throw FederationError<IOException>(
            FederationOperation::RESULT,
            FallbackFailure(execution_.id, reason_, "GetQueryResults",
                            StringUtil::Format(
                                "%llu pages in a row were empty while still returning a NextToken, so the read stopped",
                                static_cast<unsigned long long>(ATHENA_MAX_CONSECUTIVE_EMPTY_PAGES))));
      }
      FetchPage(context);
    }
    row = std::move(page_.rows[position_++]);
    return true;
  }

 private:
  void FetchPage(ClientContext& context) {
    FederationThrowIfInterrupted(&context);
    const auto asked = page_.next_token;
    try {
      page_ = FederationAthenaQueryResultsPage(context, config_, execution_.id, width_, tab_delimited_, asked, rows_,
                                               Wanted());
    } catch (std::exception& ex) {
      FederationRethrowUnless(ex, ExceptionType::IO);
      throw FederationError<IOException>(
          FederationOperation::RESULT,
          FallbackFailure(execution_.id, reason_, "GetQueryResults", FederationNestedMessage(ex)));
    }
    if (!page_.rows.empty() && !page_.next_token.empty() && page_.next_token == asked) {
      throw FederationError<IOException>(
          FederationOperation::RESULT,
          FallbackFailure(execution_.id, reason_, "GetQueryResults",
                          StringUtil::Format("the GetQueryResults pages of execution %s returned the NextToken they "
                                             "were asked with, so the pages would never end",
                                             execution_.id)));
    }
    position_ = 0;
    pages_++;
    rows_ += page_.rows.size();
    last_page_ = page_.next_token.empty();
    if (last_page_) {
      FEDERATION_LOG(context,
                     FederationMessage(FederationOperation::RESULT,
                                       "execution %s: read %llu row lines through GetQueryResults in %llu pages"),
                     execution_.id, static_cast<unsigned long long>(rows_), static_cast<unsigned long long>(pages_));
    }
  }

  const FederationAthenaConfig config_;
  const FederationAthenaExecution execution_;
  const idx_t width_;
  const bool tab_delimited_;
  const AthenaFallbackReason reason_;
  AthenaRowPage page_;
  idx_t position_ = 0;
  idx_t pages_ = 0;
  idx_t rows_ = 0;
  bool last_page_ = false;
};

vector<FederationAthenaColumnMeta> SidecarColumns(ClientContext& context, const FederationAthenaConfig& config,
                                                  const FederationAthenaExecution& execution, const string& why) {
  FederationS3Location location;
  string sidecar;
  try {
    location = ResultObject(config, execution, "the metadata sidecar that would describe its columns instead");
    location.key += ".metadata";
    sidecar = FederationS3GetObject(context, config, location);
  } catch (std::exception& ex) {
    FederationRethrowFatal(ex);
    throw FederationError<IOException>(
        FederationOperation::RESULT,
        "%s, and the result metadata sidecar for execution %s could not be read either: %s", why, execution.id,
        FederationNestedMessage(ex));
  }
  const auto columns = FederationParseAthenaMetadataSidecar(sidecar);
  FEDERATION_LOG(context,
                 FederationMessage(FederationOperation::RESULT,
                                   "execution %s: %llu columns were typed from the result metadata sidecar s3://%s/%s"),
                 execution.id, static_cast<unsigned long long>(columns.size()), location.bucket, location.key);
  return columns;
}

[[noreturn]] void RefuseSidecar(const FederationAthenaExecution& execution, const string& why) {
  throw FederationError<IOException>(
      FederationOperation::RESULT,
      "execution %s: %s, and the result metadata sidecar is not read from S3 while %s is '%s'", execution.id, why,
      FederationSettingName::RESULT_FETCHER, ATHENA_RESULT_FETCHER_PAGED);
}

bool SidecarAllowed(const AthenaRowRoute& route) { return route.fetcher != AthenaResultFetcher::GET_QUERY_RESULTS; }

vector<FederationAthenaColumnMeta> ResultMetadata(ClientContext& context, const FederationAthenaConfig& config,
                                                  const AthenaRowRoute& route,
                                                  const FederationAthenaExecution& execution,
                                                  vector<FederationAthenaColumnMeta> metadata) {
  const bool sidecar = SidecarAllowed(route);
  if (metadata.empty()) {
    try {
      metadata = FederationAthenaResultMetadata(context, config, execution.id);
    } catch (std::exception& ex) {
      FederationRethrowFatal(ex);
      FederationThrowIfInterrupted(&context);
      const auto nested = FederationWithoutTrailingPeriod(FederationNestedMessage(ex));
      const string why = StringUtil::StartsWith(nested, "athena:GetQueryResults")
                             ? nested
                             : "athena:GetQueryResults failed with " + nested;
      if (!sidecar) {
        RefuseSidecar(execution, why);
      }
      metadata = SidecarColumns(context, config, execution, why);
    }
  }
  if (metadata.empty()) {
    const string why = "athena:GetQueryResults described no columns";
    if (!sidecar) {
      RefuseSidecar(execution, why);
    }
    metadata = SidecarColumns(context, config, execution, why);
  }
  if (metadata.empty()) {
    throw FederationError<IOException>(
        FederationOperation::RESULT,
        "neither athena:GetQueryResults nor the result metadata sidecar described any column for "
        "execution %s, so its rows cannot be typed",
        execution.id);
  }
  return metadata;
}

AthenaResolvedType ResultColumnType(ClientContext& context, const FederationAthenaColumnMeta& column) {
  const auto resolved = AthenaResolveColumnInfo(column.athena_type, column.precision, column.scale);
  if (resolved.recognized) {
    return resolved;
  }
  LogicalType bound;
  string why;
  if (!TryBindSpelling(context, column.athena_type, bound, why) || !bound.IsNested()) {
    return resolved;
  }
  const bool unsupported = TypeVisitor::Contains(bound, [](const LogicalType& node) {
    if (node.HasAlias()) {
      return true;
    }
    if (node.id() == LogicalTypeId::LIST || node.id() == LogicalTypeId::MAP || node.id() == LogicalTypeId::STRUCT) {
      return false;
    }
    return !AthenaSpellsType(node.id());
  });
  auto spelling = column.athena_type;
  StringUtil::Trim(spelling);
  if (unsupported || !StringUtil::CIEquals(bound.ToString(), spelling)) {
    return resolved;
  }
  return AthenaResolvedType{std::move(bound), true};
}

vector<AthenaRowColumn> DescribedColumns(ClientContext& context, const FederationAthenaConfig& config,
                                         const AthenaRowRoute& route, const FederationAthenaExecution& execution,
                                         vector<FederationAthenaColumnMeta> metadata) {
  vector<AthenaRowColumn> columns;
  vector<string> names;
  for (const auto& column : ResultMetadata(context, config, route, execution, std::move(metadata))) {
    names.push_back(column.name);
    columns.push_back(AthenaRowColumn{column.name, AthenaDeclaredType(ResultColumnType(context, column).type)});
  }
  QueryResult::DeduplicateColumns(names);
  for (idx_t i = 0; i < columns.size(); i++) {
    columns[i].name = names[i];
  }
  return columns;
}

void PassIntervalTextThrough(const AthenaRowRoute& route, vector<AthenaRowColumn>& described) {
  if (SidecarAllowed(route)) {
    return;
  }
  for (auto& column : described) {
    if (column.type.id() == LogicalTypeId::INTERVAL) {
      column.type = LogicalType::VARCHAR;
    }
  }
}

void Submit(ClientContext& context, const FederationAthenaConfig& config, const AthenaRowRoute& route,
            const string& sql, const vector<string>& execution_parameters, FederationAthenaExecution& execution) {
  FederationAthenaSubmitAndWait(context, config, sql, route.engine_version, &execution, execution_parameters);
  FEDERATION_LOG(context,
                 FederationMessage(FederationOperation::RESULT, "execution %s ran on '%s', %s, result location '%s'"),
                 execution.id, execution.effective_engine_version, execution.statement_type, execution.output_location);
}

FederationAthenaExecution SubmitForCsv(ClientContext& context, const FederationAthenaConfig& config,
                                       const AthenaRowRoute& route, const string& sql, const char* what,
                                       const vector<string>& execution_parameters = {}) {
  FEDERATION_LOG(context, FederationMessage(FederationOperation::QUERY, "%s as csv to %s [%s], %llu SQL bytes"), what,
                 config.region.c_str(), FederationAthenaQueryContextLabel(config).c_str(),
                 static_cast<unsigned long long>(sql.size()));
  FederationAthenaExecution execution;
  Submit(context, config, route, sql, execution_parameters, execution);
  return execution;
}

case_insensitive_map_t<LogicalType> DiscoveredTypes(ClientContext& context, const FederationAthenaConfig& config,
                                                    const AthenaRowRoute& route, const string& sql) {
  const auto execution = SubmitForCsv(context, config, route, sql, "table type query");
  case_insensitive_map_t<LogicalType> discovered;
  for (const auto& column : ResultMetadata(context, config, route, execution, {})) {
    const auto resolved = ResultColumnType(context, column);
    if (resolved.recognized) {
      discovered[column.name] = resolved.type;
    }
  }
  return discovered;
}

bool ForcedPagesOfManagedAthenaDuckDb(const AthenaRowRoute& route) {
  return route.fetcher == AthenaResultFetcher::GET_QUERY_RESULTS && route.managed_catalog;
}

void DeclareDescribedColumns(ClientContext& context, const FederationAthenaConfig& config, const AthenaRowRoute& route,
                             FederationTableCatalogEntry& entry, const string& relation, const string& sql) {
  const auto execution =
      SubmitForCsv(context, config, route, FederationAthenaMetadataQuery(sql), "table columns query");
  vector<string> names;
  vector<LogicalType> types;
  case_insensitive_set_t text_columns;
  for (const auto& column : ResultMetadata(context, config, route, execution, {})) {
    const auto resolved = ResultColumnType(context, column);
    if (!resolved.recognized && ForcedPagesOfManagedAthenaDuckDb(route)) {
      throw FederationError<NotImplementedException>(
          FederationOperation::RESULT,
          "athena:GetQueryResults describes column \"%s\" of %s as '%s', a label this catalog cannot "
          "type. RESET %s to declare %s over the default stream route, or read it through athena_query, where the "
          "column arrives as text.",
          column.name, relation, column.athena_type, FederationSettingName::RESULT_FETCHER, relation);
    }
    if (!resolved.recognized) {
      text_columns.insert(column.name);
      FEDERATION_LOG(context,
                     FederationMessage(FederationOperation::SCAN,
                                       "Athena describes column \"%s\" of %s as '%s', a label this catalog cannot "
                                       "type, so the column is declared and read as text"),
                     column.name, relation, column.athena_type);
    }
    names.push_back(column.name);
    types.push_back(AthenaDeclaredType(resolved.type));
  }
  entry.AdoptEngineColumns(context, names, types, std::move(text_columns));
}

void DiscoverEngineTypes(ClientContext& context, const FederationAthenaConfig& config, const AthenaRowRoute& route,
                         FederationTableCatalogEntry& entry, const string& scan_sql) {
  const string sql = scan_sql + " WHERE 1 = 0";
  try {
    entry.AdoptDiscoveredEngineTypes(context, [&] { return DiscoveredTypes(context, config, route, sql); });
  } catch (std::exception& ex) {
    const auto* ended = dynamic_cast<const FederationExecutionEnded*>(&ex);
    if (!FederationAthenaQueryFailed(context, ex) || (ended && ended->warning_promoted)) {
      throw;
    }
    const bool iceberg = entry.MarkedIceberg();
    FEDERATION_LOG(context,
                   FederationMessage(FederationOperation::NONE,
                                     "could not resolve column types for table %s: %s. The table keeps its Glue types "
                                     "until %s."),
                   entry.name.GetIdentifierName(), FederationWithoutTrailingPeriod(FederationLogFailure(ex)),
                   iceberg ? "the next bind" : "the catalog is attached again");
    if (iceberg) {
      return;
    }
    entry.AdoptDiscoveredEngineTypes(context, [] { return case_insensitive_map_t<LogicalType>(); });
  }
}

unique_ptr<AthenaRowCursor> OpenFallbackCursor(ClientContext& context, const FederationAthenaConfig& config,
                                               const FederationAthenaExecution& execution,
                                               const vector<AthenaRowColumn>& described, AthenaFallbackReason reason) {
  return make_uniq<AthenaPagedRowCursor>(context, config, execution, described, std::move(reason));
}

unique_ptr<AthenaRowCursor> OpenCsvCursor(ClientContext& context, const FederationAthenaConfig& config,
                                          const FederationAthenaExecution& execution,
                                          const vector<AthenaRowColumn>& described, bool require_count_header = false) {
  if (ClientSideEncrypted(execution)) {
    return OpenFallbackCursor(context, config, execution, described,
                              AthenaFallbackReason{ClientSideEncryptedWhy(execution), CSE_KMS_REMEDY});
  }
  try {
    return make_uniq<AthenaCsvRowCursor>(context, config, execution, described, require_count_header);
  } catch (FederationS3AccessDenied& denied) {
    return OpenFallbackCursor(context, config, execution, described, AthenaFallbackReason{denied.why, string()});
  }
}

AthenaFallbackReason ForcedBySetting(AthenaResultFetcher fetcher) {
  return AthenaFallbackReason{
      StringUtil::Format("%s is '%s'", FederationSettingName::RESULT_FETCHER, AthenaResultFetcherName(fetcher)),
      string()};
}

AthenaFallbackReason NoLocationReason(const FederationAthenaExecution& execution) {
  return AthenaFallbackReason{
      StringUtil::Format("it ran on '%s' and reports no S3 result location", execution.effective_engine_version),
      string()};
}

[[noreturn]] void RefuseForcedS3OnManagedResult(const FederationAthenaExecution& execution) {
  throw FederationError<InvalidInputException>(
      FederationOperation::RESULT,
      "%s is '%s', but execution %s ran on '%s' with no S3 result location to read. RESET %s to read it "
      "the way '%s' does, or set it to '%s'.",
      FederationSettingName::RESULT_FETCHER, ATHENA_RESULT_FETCHER_S3, execution.id, execution.effective_engine_version,
      FederationSettingName::RESULT_FETCHER, ATHENA_RESULT_FETCHER_AUTO, ATHENA_RESULT_FETCHER_PAGED);
}

[[noreturn]] void RefuseNestedManagedColumn(const string& column, const LogicalType& type) {
  throw FederationError<NotImplementedException>(
      FederationOperation::RESULT,
      "column %s is %s, and GetQueryResults serves a managed-storage result of 'DuckDB' as text "
      "that is not decoded into a nested type. Read the column through athena_query, where it arrives as text.",
      column, type.ToString());
}

void RefuseNestedManagedColumns(const vector<AthenaRowColumn>& described) {
  for (const auto& column : described) {
    if (column.type.IsNested()) {
      RefuseNestedManagedColumn("\"" + column.name + "\"", column.type);
    }
  }
}

void RefuseNestedManagedTypesAtBind(const AthenaRowRoute& route, const vector<LogicalType>& types) {
  if (!ForcedPagesOfManagedAthenaDuckDb(route)) {
    return;
  }
  for (idx_t i = 0; i < types.size(); i++) {
    if (types[i].IsNested()) {
      RefuseNestedManagedColumn(to_string(i + 1), types[i]);
    }
  }
}

vector<AthenaRowColumn> DeclaredColumns(const TableCatalogEntry& entry) {
  vector<AthenaRowColumn> columns;
  for (const auto& column : entry.GetColumns().Logical()) {
    columns.push_back(AthenaRowColumn{column.GetName().GetIdentifierName(), column.GetType()});
  }
  return columns;
}

unique_ptr<AthenaRowCursor> OpenRowCursor(ClientContext& context, const FederationAthenaConfig& config,
                                          const AthenaRowRoute& route, const FederationAthenaExecution& execution,
                                          const vector<AthenaRowColumn>& described, bool require_count_header = false) {
  const bool managed = execution.output_location.empty();
  switch (route.fetcher) {
    case AthenaResultFetcher::S3:
      if (managed) {
        RefuseForcedS3OnManagedResult(execution);
      }
      return make_uniq<AthenaCsvRowCursor>(context, config, execution, described, require_count_header);
    case AthenaResultFetcher::GET_QUERY_RESULTS:
      if (managed) {
        RefuseNestedManagedColumns(described);
      }
      return make_uniq<AthenaPagedRowCursor>(context, config, execution, described, ForcedBySetting(route.fetcher));
    default:
      break;
  }
  return OpenCsvCursor(context, config, execution, described, require_count_header);
}

vector<SimplifiedToken> Tokens(const string& sql) {
  try {
    return Parser::Tokenize(sql);
  } catch (std::exception& ex) {
    FederationRethrowFatal(ex);
    return {};
  }
}

string TokenText(const string& sql, const vector<SimplifiedToken>& tokens, idx_t i) {
  const idx_t end = i + 1 < tokens.size() ? tokens[i + 1].start : sql.size();
  string text = sql.substr(tokens[i].start, end - tokens[i].start);
  StringUtil::Trim(text);
  return text;
}

string FirstWord(const string& sql, const vector<SimplifiedToken>& tokens, idx_t* rest = nullptr) {
  for (idx_t i = 0; i < tokens.size(); i++) {
    if (tokens[i].type == SimplifiedTokenType::SIMPLIFIED_TOKEN_COMMENT) {
      continue;
    }
    idx_t next = i + 1;
    while (next < tokens.size() && tokens[next].type == SimplifiedTokenType::SIMPLIFIED_TOKEN_COMMENT) {
      next++;
    }
    if (rest) {
      *rest = next < tokens.size() ? tokens[next].start : sql.size();
    }
    return TokenText(sql, tokens, i);
  }
  return string();
}

string FirstWord(const string& sql, idx_t* rest = nullptr) { return FirstWord(sql, Tokens(sql), rest); }

bool ReturnsRows(const string& sql, const vector<SimplifiedToken>& tokens) {
  string previous;
  for (idx_t i = 0; i < tokens.size(); i++) {
    if (tokens[i].type == SimplifiedTokenType::SIMPLIFIED_TOKEN_COMMENT) {
      continue;
    }
    const auto text = TokenText(sql, tokens, i);
    if (tokens[i].type == SimplifiedTokenType::SIMPLIFIED_TOKEN_KEYWORD && StringUtil::CIEquals(text, "RETURNING") &&
        !StringUtil::CIEquals(previous, "AS")) {
      return true;
    }
    previous = text;
  }
  return false;
}

bool ReturnsRows(const SQLStatement& statement) {
  switch (statement.type) {
    case StatementType::INSERT_STATEMENT:
      return !statement.Cast<InsertStatement>().node->returning_list.empty();
    case StatementType::UPDATE_STATEMENT:
      return !statement.Cast<UpdateStatement>().node->returning_list.empty();
    case StatementType::DELETE_STATEMENT:
      return !statement.Cast<DeleteStatement>().node->returning_list.empty();
    case StatementType::MERGE_INTO_STATEMENT:
      return !statement.Cast<MergeIntoStatement>().node->returning_list.empty();
    default:
      return false;
  }
}

bool ReadOnly(const QueryNode& node);
bool ReadOnly(const TableRef& ref);
bool ReadOnly(const ParsedExpression& expression);

template <class T>
bool ReadOnly(const unique_ptr<T>& value) {
  return !value || ReadOnly(*value);
}

template <class T>
bool ReadOnly(const vector<T>& values) {
  for (const auto& value : values) {
    if (!ReadOnly(value)) {
      return false;
    }
  }
  return true;
}

bool ReadOnly(const ParsedExpression& expression) {
  if (expression.GetExpressionClass() == ExpressionClass::SUBQUERY) {
    const auto& subquery = expression.Cast<SubqueryExpression>().Subquery();
    if (subquery && !ReadOnly(subquery->node)) {
      return false;
    }
  }
  bool read_only = true;
  ParsedExpressionIterator::EnumerateChildren(
      expression, [&](const ParsedExpression& child) { read_only = read_only && ReadOnly(child); });
  return read_only;
}

bool ReadOnly(const TableRef& ref) {
  switch (ref.type) {
    case TableReferenceType::BASE_TABLE: {
      const auto& at = ref.Cast<BaseTableRef>().at_clause;
      return !at || ReadOnly(at->ExpressionMutable());
    }
    case TableReferenceType::EMPTY_FROM:
      return true;
    case TableReferenceType::JOIN: {
      const auto& join = ref.Cast<JoinRef>();
      return ReadOnly(join.left) && ReadOnly(join.right) && ReadOnly(join.condition) &&
             ReadOnly(join.ranking_expression) && ReadOnly(join.duplicate_eliminated_columns);
    }
    case TableReferenceType::SUBQUERY: {
      const auto& subquery = ref.Cast<SubqueryRef>().subquery;
      return subquery && ReadOnly(subquery->node);
    }
    case TableReferenceType::TABLE_FUNCTION: {
      const auto& function = ref.Cast<TableFunctionRef>();
      return ReadOnly(function.function) && (!function.subquery || ReadOnly(function.subquery->node));
    }
    case TableReferenceType::EXPRESSION_LIST:
      for (const auto& row : ref.Cast<ExpressionListRef>().values) {
        if (!ReadOnly(row)) {
          return false;
        }
      }
      return true;
    case TableReferenceType::SHOW_REF:
      return ReadOnly(ref.Cast<ShowRef>().query);
    case TableReferenceType::PIVOT: {
      const auto& pivot = ref.Cast<PivotRef>();
      if (!ReadOnly(pivot.source) || !ReadOnly(pivot.aggregates)) {
        return false;
      }
      for (const auto& column : pivot.pivots) {
        if (!ReadOnly(column.pivot_expressions) || !ReadOnly(column.subquery)) {
          return false;
        }
        for (const auto& entry : column.entries) {
          if (!ReadOnly(entry.expr)) {
            return false;
          }
        }
      }
      return true;
    }
    default:
      return false;
  }
}

bool ReadOnly(const QueryNode& node) {
  switch (node.type) {
    case QueryNodeType::SELECT_NODE:
    case QueryNodeType::SET_OPERATION_NODE:
    case QueryNodeType::RECURSIVE_CTE_NODE:
      break;
    default:
      return false;
  }
  for (const auto& entry : node.cte_map.map) {
    if (!entry.second || !ReadOnly(entry.second->query_node) || !ReadOnly(entry.second->key_targets) ||
        !ReadOnly(entry.second->payload_aggregates)) {
      return false;
    }
  }
  for (const auto& modifier : node.modifiers) {
    switch (modifier->type) {
      case ResultModifierType::LIMIT_MODIFIER: {
        const auto& limit = modifier->Cast<LimitModifier>();
        if (!ReadOnly(limit.limit) || !ReadOnly(limit.offset)) {
          return false;
        }
        break;
      }
      case ResultModifierType::ORDER_MODIFIER:
        for (const auto& order : modifier->Cast<OrderModifier>().orders) {
          if (!ReadOnly(order.expression)) {
            return false;
          }
        }
        break;
      case ResultModifierType::DISTINCT_MODIFIER:
        if (!ReadOnly(modifier->Cast<DistinctModifier>().distinct_on_targets)) {
          return false;
        }
        break;
      default:
        return false;
    }
  }
  switch (node.type) {
    case QueryNodeType::SELECT_NODE: {
      const auto& select = node.Cast<SelectNode>();
      return ReadOnly(select.select_list) && ReadOnly(select.from_table) && ReadOnly(select.where_clause) &&
             ReadOnly(select.groups.group_expressions) && ReadOnly(select.having) && ReadOnly(select.qualify);
    }
    case QueryNodeType::SET_OPERATION_NODE:
      return ReadOnly(node.Cast<SetOperationNode>().children);
    case QueryNodeType::RECURSIVE_CTE_NODE: {
      const auto& cte = node.Cast<RecursiveCTENode>();
      return ReadOnly(cte.left) && ReadOnly(cte.right) && ReadOnly(cte.key_targets);
    }
    default:
      return false;
  }
}

bool CopyReturnsRows(const CopyInfo& copy) {
  for (const char* name : {"return_files", "return_stats"}) {
    if (copy.parsed_options.count(Identifier(name)) > 0) {
      return true;
    }
    const auto option = copy.options.find(Identifier(name));
    if (option == copy.options.end()) {
      continue;
    }
    if (option->second.size() != 1 || option->second[0].IsNull()) {
      return true;
    }
    const auto enabled = option->second[0].DefaultTryCastAs(LogicalType::BOOLEAN);
    if (!enabled || enabled->IsNull() || enabled->GetValue<bool>()) {
      return true;
    }
  }
  return false;
}

enum class StatementKind : uint8_t { UNKNOWN, READS, WRITES, RETURNING, COPY_RESULTS, EXECUTE };

const char* StatementKindName(StatementKind kind) {
  switch (kind) {
    case StatementKind::READS:
      return "READS";
    case StatementKind::WRITES:
      return "WRITES";
    case StatementKind::RETURNING:
      return "RETURNING";
    case StatementKind::COPY_RESULTS:
      return "COPY_RESULTS";
    case StatementKind::EXECUTE:
      return "EXECUTE";
    default:
      return "UNKNOWN";
  }
}

StatementKind ClassifyParsedStatement(const SQLStatement& statement) {
  switch (statement.type) {
    case StatementType::SELECT_STATEMENT:
      return ReadOnly(statement.Cast<SelectStatement>().node) ? StatementKind::READS : StatementKind::UNKNOWN;
    case StatementType::EXPLAIN_STATEMENT: {
      const auto& explain = statement.Cast<ExplainStatement>();
      return explain.explain_type == ExplainType::EXPLAIN_STANDARD ||
                     (explain.stmt && ClassifyParsedStatement(*explain.stmt) == StatementKind::READS)
                 ? StatementKind::READS
                 : StatementKind::UNKNOWN;
    }
    case StatementType::EXECUTE_STATEMENT:
      return StatementKind::EXECUTE;
    case StatementType::INSERT_STATEMENT:
    case StatementType::UPDATE_STATEMENT:
    case StatementType::DELETE_STATEMENT:
    case StatementType::MERGE_INTO_STATEMENT:
      return ReturnsRows(statement) ? StatementKind::RETURNING : StatementKind::WRITES;
    case StatementType::CREATE_STATEMENT:
    case StatementType::DROP_STATEMENT:
    case StatementType::ALTER_STATEMENT:
    case StatementType::PREPARE_STATEMENT:
    case StatementType::VACUUM_STATEMENT:
      return StatementKind::WRITES;
    case StatementType::COPY_STATEMENT:
      return CopyReturnsRows(*statement.Cast<CopyStatement>().info) ? StatementKind::COPY_RESULTS
                                                                    : StatementKind::WRITES;
    default:
      return StatementKind::UNKNOWN;
  }
}

class MetadataCursor {
 public:
  MetadataCursor(const string& sql, const vector<SimplifiedToken>& tokens) : sql_(sql), tokens_(tokens) {
    for (idx_t i = 0; i < tokens.size(); i++) {
      const auto text = TokenText(sql, tokens, i);
      if (tokens[i].type != SimplifiedTokenType::SIMPLIFIED_TOKEN_COMMENT && !text.empty() && text != ";") {
        significant_.push_back(i);
      }
    }
  }

  bool Word(const char* word) {
    if (at_ < significant_.size() && StringUtil::CIEquals(Text(), word)) {
      at_++;
      return true;
    }
    return false;
  }

  bool Name() {
    if (!Identifier()) {
      return false;
    }
    while (at_ < significant_.size() && Text() == ".") {
      at_++;
      if (!Identifier()) {
        return false;
      }
    }
    return true;
  }

  bool Literal() {
    if (at_ < significant_.size() && Type() == SimplifiedTokenType::SIMPLIFIED_TOKEN_STRING_CONSTANT) {
      at_++;
      return true;
    }
    return false;
  }

  bool Done() const { return at_ == significant_.size(); }

 private:
  bool Identifier() {
    if (at_ < significant_.size() && (Type() == SimplifiedTokenType::SIMPLIFIED_TOKEN_IDENTIFIER ||
                                      Type() == SimplifiedTokenType::SIMPLIFIED_TOKEN_KEYWORD)) {
      at_++;
      return true;
    }
    return false;
  }

  string Text() const { return TokenText(sql_, tokens_, significant_[at_]); }
  SimplifiedTokenType Type() const { return tokens_[significant_[at_]].type; }

  const string& sql_;
  const vector<SimplifiedToken>& tokens_;
  vector<idx_t> significant_;
  idx_t at_ = 0;
};

bool MentionsWrite(const string& sql, const vector<SimplifiedToken>& tokens) {
  static const case_insensitive_set_t WRITE_WORDS = {"INSERT", "UPDATE", "DELETE", "MERGE", "RETURNING",
                                                     "COPY",   "CREATE", "DROP",   "ALTER", "TRUNCATE"};
  for (idx_t i = 0; i < tokens.size(); i++) {
    if (tokens[i].type == SimplifiedTokenType::SIMPLIFIED_TOKEN_KEYWORD &&
        WRITE_WORDS.count(TokenText(sql, tokens, i)) > 0) {
      return true;
    }
  }
  return false;
}

enum class MarkerKind { NONE, POSITIONAL, NAMED };

char LastChar(const string& sql, const SimplifiedToken& token, const string& text) {
  return text.empty() ? sql[token.start] : text.back();
}

char OperatorChar(const string& sql, const vector<SimplifiedToken>& tokens, idx_t i) {
  return LastChar(sql, tokens[i], TokenText(sql, tokens, i));
}

bool IsDollar(const string& sql, const SimplifiedToken& token, const string& text) {
  return text == "$" || (text.empty() && sql[token.start] == '$');
}

bool IsWord(SimplifiedTokenType type) {
  return type == SimplifiedTokenType::SIMPLIFIED_TOKEN_IDENTIFIER ||
         type == SimplifiedTokenType::SIMPLIFIED_TOKEN_KEYWORD;
}

bool WordIs(const string& sql, const vector<SimplifiedToken>& tokens, idx_t i, const char* word) {
  return IsWord(tokens[i].type) && StringUtil::CIEquals(TokenText(sql, tokens, i), word);
}

idx_t NextSignificant(const vector<SimplifiedToken>& tokens, idx_t i) {
  idx_t next = i + 1;
  while (next < tokens.size() && tokens[next].type == SimplifiedTokenType::SIMPLIFIED_TOKEN_COMMENT) {
    next++;
  }
  return next;
}

idx_t PreviousSignificant(const vector<SimplifiedToken>& tokens, idx_t i) {
  for (idx_t prev = i; prev-- > 0;) {
    if (tokens[prev].type != SimplifiedTokenType::SIMPLIFIED_TOKEN_COMMENT) {
      return prev;
    }
  }
  return tokens.size();
}

MarkerKind DollarMarker(const vector<SimplifiedToken>& tokens, idx_t i) {
  const auto next = NextSignificant(tokens, i);
  if (next == tokens.size()) {
    return MarkerKind::NONE;
  }
  if (tokens[next].type == SimplifiedTokenType::SIMPLIFIED_TOKEN_NUMERIC_CONSTANT) {
    return MarkerKind::POSITIONAL;
  }
  return IsWord(tokens[next].type) ? MarkerKind::NAMED : MarkerKind::NONE;
}

bool MarkerShaped(const string& sql, const vector<SimplifiedToken>& tokens, idx_t j) {
  if (tokens[j].type != SimplifiedTokenType::SIMPLIFIED_TOKEN_OPERATOR) {
    return false;
  }
  const auto text = TokenText(sql, tokens, j);
  const bool marker = text.find('?') != string::npos ||
                      (IsDollar(sql, tokens[j], text) && DollarMarker(tokens, j) == MarkerKind::POSITIONAL);
  const auto prev = PreviousSignificant(tokens, j);
  if (!marker || prev == tokens.size() || tokens[prev].type != SimplifiedTokenType::SIMPLIFIED_TOKEN_OPERATOR) {
    return false;
  }
  const char c = OperatorChar(sql, tokens, prev);
  return c == '(' || c == ',' || c == '=' || c == '<' || c == '>' || c == '!';
}

bool OpensRowPattern(const string& sql, const vector<SimplifiedToken>& tokens, idx_t i) {
  if (!WordIs(sql, tokens, i, "PATTERN")) {
    return false;
  }
  const auto prev = PreviousSignificant(tokens, i);
  if (prev == tokens.size()) {
    return true;
  }
  if (IsWord(tokens[prev].type)) {
    static const case_insensitive_set_t EXPRESSION_WORDS = {
        "BY",   "AND",    "OR",     "NOT",  "AS", "SELECT", "WHERE",  "ON",      "IN",       "THEN", "ELSE",  "WHEN",
        "FROM", "HAVING", "VALUES", "LIKE", "IS", "CASE",   "EXISTS", "BETWEEN", "DISTINCT", "FOR",  "ESCAPE"};
    return EXPRESSION_WORDS.count(TokenText(sql, tokens, prev)) == 0;
  }
  const auto before = PreviousSignificant(tokens, prev);
  return tokens[prev].type == SimplifiedTokenType::SIMPLIFIED_TOKEN_OPERATOR &&
         OperatorChar(sql, tokens, prev) == '(' && before < tokens.size() &&
         WordIs(sql, tokens, before, "MATCH_RECOGNIZE");
}

bool ClosesRowPattern(const string& sql, const vector<SimplifiedToken>& tokens, idx_t close) {
  const auto next = NextSignificant(tokens, close);
  if (next == tokens.size()) {
    return false;
  }
  if (tokens[next].type == SimplifiedTokenType::SIMPLIFIED_TOKEN_OPERATOR) {
    return OperatorChar(sql, tokens, next) == ')';
  }
  return WordIs(sql, tokens, next, "DEFINE") || WordIs(sql, tokens, next, "SUBSET");
}

idx_t SkipRowPattern(const string& sql, const vector<SimplifiedToken>& tokens, idx_t i) {
  if (!OpensRowPattern(sql, tokens, i)) {
    return i;
  }
  idx_t depth = 0;
  for (idx_t j = i + 1; j < tokens.size(); j++) {
    const auto type = tokens[j].type;
    if (type == SimplifiedTokenType::SIMPLIFIED_TOKEN_COMMENT) {
      continue;
    }
    if (MarkerShaped(sql, tokens, j)) {
      return i;
    }
    const char c = type == SimplifiedTokenType::SIMPLIFIED_TOKEN_OPERATOR ? OperatorChar(sql, tokens, j) : '\0';
    if (c == '(') {
      depth++;
    } else if (c == ')' && depth > 0) {
      depth--;
      if (depth == 0) {
        return ClosesRowPattern(sql, tokens, j) ? j : i;
      }
    } else if (depth == 0) {
      return i;
    }
  }
  return i;
}

struct RowPatternScope {
  bool armed = false;
  bool window = false;
  bool opened = false;
  idx_t depth = 0;
};

bool NamedWindowFollows(const string& sql, const vector<SimplifiedToken>& tokens, idx_t i) {
  const auto name = NextSignificant(tokens, i);
  const auto as = name < tokens.size() ? NextSignificant(tokens, name) : tokens.size();
  return name < tokens.size() && IsWord(tokens[name].type) && as < tokens.size() && WordIs(sql, tokens, as, "AS");
}

void ArmRowPattern(const string& sql, const vector<SimplifiedToken>& tokens, idx_t i, RowPatternScope& scope) {
  if (WordIs(sql, tokens, i, "MATCH_RECOGNIZE")) {
    scope = {true, false, false, 0};
  } else if (WordIs(sql, tokens, i, "OVER")) {
    const auto next = NextSignificant(tokens, i);
    if (next < tokens.size() && tokens[next].type == SimplifiedTokenType::SIMPLIFIED_TOKEN_OPERATOR &&
        OperatorChar(sql, tokens, next) == '(') {
      scope = {true, false, false, 0};
    }
  } else if (WordIs(sql, tokens, i, "WINDOW") && NamedWindowFollows(sql, tokens, i)) {
    scope = {true, true, false, 0};
  }
}

void TrackScopeGroup(const string& sql, const vector<SimplifiedToken>& tokens, idx_t i, char c,
                     RowPatternScope& scope) {
  if (!scope.armed) {
    return;
  }
  if (c == '(') {
    scope.depth++;
    scope.opened = true;
    return;
  }
  if (c != ')' || scope.depth == 0 || --scope.depth > 0) {
    return;
  }
  const auto comma = NextSignificant(tokens, i);
  const bool another = scope.window && comma < tokens.size() &&
                       tokens[comma].type == SimplifiedTokenType::SIMPLIFIED_TOKEN_OPERATOR &&
                       OperatorChar(sql, tokens, comma) == ',' && NamedWindowFollows(sql, tokens, comma);
  scope = another ? RowPatternScope{true, true, false, 0} : RowPatternScope{};
}

MarkerKind BareMarker(const string& sql, const vector<SimplifiedToken>& tokens) {
  RowPatternScope scope;
  for (idx_t i = 0; i < tokens.size(); i++) {
    if (IsWord(tokens[i].type)) {
      ArmRowPattern(sql, tokens, i, scope);
      if (!scope.opened) {
        continue;
      }
      i = SkipRowPattern(sql, tokens, i);
      continue;
    }
    if (tokens[i].type != SimplifiedTokenType::SIMPLIFIED_TOKEN_OPERATOR) {
      continue;
    }
    const auto text = TokenText(sql, tokens, i);
    TrackScopeGroup(sql, tokens, i, LastChar(sql, tokens[i], text), scope);
    if (text.find('?') != string::npos) {
      return MarkerKind::POSITIONAL;
    }
    const auto marker = IsDollar(sql, tokens[i], text) ? DollarMarker(tokens, i) : MarkerKind::NONE;
    if (marker != MarkerKind::NONE) {
      return marker;
    }
  }
  return MarkerKind::NONE;
}

MarkerKind ParsedMarker(const SQLStatement& statement) {
  if (statement.named_param_map.empty()) {
    return MarkerKind::NONE;
  }
  return statement.has_anonymous_parameters ? MarkerKind::POSITIONAL : MarkerKind::NAMED;
}

bool EndsWithEscapedQuote(const string& text) {
  if (text.size() < 2) {
    return false;
  }
  idx_t backslashes = 0;
  for (idx_t i = text.size() - 1; i-- > 0 && text[i] == '\\';) {
    backslashes++;
  }
  return backslashes % 2 == 1;
}

bool HasEscapedQuote(const string& sql, const vector<SimplifiedToken>& tokens) {
  for (idx_t i = 0; i < tokens.size(); i++) {
    const auto type = tokens[i].type;
    if (type != SimplifiedTokenType::SIMPLIFIED_TOKEN_STRING_CONSTANT &&
        type != SimplifiedTokenType::SIMPLIFIED_TOKEN_IDENTIFIER) {
      continue;
    }
    const auto text = TokenText(sql, tokens, i);
    if ((text[0] == '\'' || text[0] == '"') && EndsWithEscapedQuote(text)) {
      return true;
    }
  }
  return false;
}

bool HiveEscapeHatch(const string& first_word, const string& sql, const vector<SimplifiedToken>& tokens) {
  static const case_insensitive_set_t HIVE_DDL = {"CREATE", "ALTER", "DROP", "MSCK", "SHOW", "DESCRIBE"};
  return HIVE_DDL.count(first_word) > 0 && HasEscapedQuote(sql, tokens);
}

MarkerKind FallbackMarker(const string& first_word, const string& sql, const vector<SimplifiedToken>& tokens) {
  if (StringUtil::CIEquals(first_word, "PREPARE") || HiveEscapeHatch(first_word, sql, tokens)) {
    return MarkerKind::NONE;
  }
  return BareMarker(sql, tokens);
}

MarkerKind MultiStatementMarker(const string& sql, const vector<SimplifiedToken>& tokens) {
  idx_t start = 0;
  for (idx_t i = 0; i <= tokens.size(); i++) {
    const bool ends = i == tokens.size() || (tokens[i].type == SimplifiedTokenType::SIMPLIFIED_TOKEN_OPERATOR &&
                                             OperatorChar(sql, tokens, i) == ';');
    if (!ends) {
      continue;
    }
    const string text = sql.substr(0, i < tokens.size() ? tokens[i].start : sql.size());
    const vector<SimplifiedToken> statement(tokens.begin() + start, tokens.begin() + i);
    start = i + 1;
    idx_t first = 0;
    while (first < statement.size() && statement[first].type == SimplifiedTokenType::SIMPLIFIED_TOKEN_COMMENT) {
      first++;
    }
    if (first == statement.size()) {
      continue;
    }
    const auto first_word = TokenText(text, statement, first);
    if (StringUtil::CIEquals(first_word, "PREPARE")) {
      continue;
    }
    if (HiveEscapeHatch(first_word, text, statement)) {
      return MarkerKind::NONE;
    }
    const auto marker = BareMarker(text, statement);
    if (marker != MarkerKind::NONE) {
      return marker;
    }
  }
  return MarkerKind::NONE;
}

void RefuseUnboundMarker(MarkerKind marker, const vector<string>& execution_parameters, const char* missing) {
  if (marker == MarkerKind::NONE || !execution_parameters.empty()) {
    return;
  }
  const char* remedy =
      "or, on a 'DuckDB' catalog, rewrite it as DuckDB SQL over <alias>.<database>.<table> and PREPARE and "
      "EXECUTE it with the values.";
  if (marker == MarkerKind::POSITIONAL) {
    throw FederationError<NotImplementedException>(
        FederationOperation::QUERY,
        "this statement was not submitted because it has a parameter marker, a ? or numbered $ marker "
        "outside a string, comment or identifier, and %s. Pass each value as a further athena_query argument, %s",
        missing, remedy);
  }
  throw FederationError<NotImplementedException>(
      FederationOperation::QUERY,
      "this statement was not submitted because it has a named parameter marker, which Athena does not "
      "bind from athena_query arguments. Write it as ? and pass each value as a further athena_query argument, %s",
      remedy);
}

struct Classification {
  StatementKind kind;
  MarkerKind marker;
  string parse_failure;
};

bool MetadataRead(const string& sql, const vector<SimplifiedToken>& tokens) {
  MetadataCursor c(sql, tokens);
  if (c.Word("SHOW")) {
    if (c.Word("COLUMNS")) {
      if (!(c.Word("FROM") || c.Word("IN")) || !c.Name()) {
        return false;
      }
      return c.Done() || ((c.Word("FROM") || c.Word("IN")) && c.Name() && c.Done());
    }
    if (c.Word("CREATE")) {
      return (c.Word("TABLE") || c.Word("VIEW")) && c.Name() && c.Done();
    }
    if (c.Word("PARTITIONS")) {
      return c.Name() && c.Done();
    }
    if (c.Word("TBLPROPERTIES")) {
      return c.Name() && (c.Done() || (c.Word("(") && c.Literal() && c.Word(")") && c.Done()));
    }
    if (c.Word("TABLES")) {
      if (c.Word("IN") && !c.Name()) {
        return false;
      }
      c.Literal();
      return c.Done();
    }
    if (c.Word("VIEWS")) {
      if (c.Word("IN") && !c.Name()) {
        return false;
      }
      return (!c.Word("LIKE") || c.Literal()) && c.Done();
    }
    if (c.Word("DATABASES") || c.Word("SCHEMAS")) {
      return (!c.Word("LIKE") || c.Literal()) && c.Done();
    }
    return false;
  }
  if (c.Word("DESCRIBE") || c.Word("DESC")) {
    return (c.Word("FORMATTED") || c.Word("EXTENDED")) && c.Name() && c.Done();
  }
  return false;
}

StatementKind ClassifyFirstWord(AthenaEngineVersion routed, const string& sql, const vector<SimplifiedToken>& tokens,
                                const string& first_word) {
  static const case_insensitive_set_t WRITE_FIRST_WORDS = {"INSERT",     "UPDATE",   "DELETE", "MERGE", "UNLOAD",
                                                           "CREATE",     "DROP",     "ALTER",  "MSCK",  "PREPARE",
                                                           "DEALLOCATE", "OPTIMIZE", "VACUUM"};
  static const case_insensitive_set_t RETURNING_FIRST_WORDS = {"INSERT", "UPDATE", "DELETE", "MERGE"};
  if (StringUtil::CIEquals(first_word, "EXECUTE")) {
    return StatementKind::EXECUTE;
  }
  if (routed == AthenaEngineVersion::V3 &&
      (StringUtil::CIEquals(first_word, "SELECT") || StringUtil::CIEquals(first_word, "WITH")) &&
      !MentionsWrite(sql, tokens)) {
    return StatementKind::READS;
  }
  if (WRITE_FIRST_WORDS.count(first_word) == 0) {
    return StatementKind::UNKNOWN;
  }
  return RETURNING_FIRST_WORDS.count(first_word) > 0 && ReturnsRows(sql, tokens) ? StatementKind::RETURNING
                                                                                 : StatementKind::WRITES;
}

struct StatementHead {
  string first_word;
  bool second_statement = false;
};

StatementHead HeadOf(const string& sql, const vector<SimplifiedToken>& tokens) {
  StatementHead head;
  bool ended = false;
  for (idx_t i = 0; i < tokens.size(); i++) {
    if (tokens[i].type == SimplifiedTokenType::SIMPLIFIED_TOKEN_COMMENT) {
      continue;
    }
    const auto text = TokenText(sql, tokens, i);
    if (text.empty()) {
      continue;
    }
    if (text == ";") {
      ended = !head.first_word.empty();
      continue;
    }
    if (ended) {
      head.second_statement = true;
      return head;
    }
    if (head.first_word.empty()) {
      head.first_word = text;
    }
  }
  return head;
}

Classification ClassifyStatement(ClientContext& context, AthenaEngineVersion routed, const string& raw_sql) {
  const auto sql = AthenaTextAsEngineLexes(routed, raw_sql);
  const auto tokens = Tokens(sql);
  const auto head = HeadOf(sql, tokens);
  if (head.second_statement) {
    return {StatementKind::UNKNOWN, MultiStatementMarker(sql, tokens)};
  }
  const auto& first_word = head.first_word;
  auto parser = FederationParserFor(context);
  const char* fallback = "parsed to no statement";
  string parse_failure;
  try {
    parser.ParseQuery(sql);
  } catch (std::exception& ex) {
    FederationSkipCaught(&context, ex, "parsing the statement to classify it");
    parser.statements.clear();
    fallback = "could not be parsed";
    parse_failure = FederationWithoutTrailingPeriod(FederationNestedMessage(ex));
  }
  if (parser.statements.size() == 1) {
    auto& statement = *parser.statements[0];
    return {ClassifyParsedStatement(statement), ParsedMarker(statement)};
  }
  if (!parser.statements.empty()) {
    return {StatementKind::UNKNOWN, MarkerKind::NONE};
  }
  if (MetadataRead(sql, tokens)) {
    return {StatementKind::READS, MarkerKind::NONE};
  }
  const auto kind = ClassifyFirstWord(routed, sql, tokens, first_word);
  FEDERATION_LOG(
      context,
      FederationMessage(FederationOperation::QUERY, "statement %s, so lexical classification on %s reports %s"),
      fallback, AthenaEngineVersionName(routed), StatementKindName(kind));
  return {kind, FallbackMarker(first_word, sql, tokens), kind == StatementKind::UNKNOWN ? parse_failure : string()};
}

string PreparedStatementName(const string& sql) {
  idx_t start = 0;
  if (!StringUtil::CIEquals(FirstWord(sql, &start), "EXECUTE")) {
    return string();
  }
  idx_t end = start;
  while (end < sql.size() &&
         (StringUtil::CharacterIsAlphaNumeric(sql[end]) || sql[end] == '_' || sql[end] == '@' || sql[end] == ':')) {
    end++;
  }
  return sql.substr(start, end - start);
}

Classification PreparedStatementClassification(ClientContext& context, const FederationAthenaConfig& config,
                                               AthenaEngineVersion routed, const string& sql) {
  const auto name = PreparedStatementName(AthenaTextAsEngineLexes(routed, sql));
  if (name.empty()) {
    return {StatementKind::UNKNOWN, MarkerKind::NONE};
  }
  string text;
  try {
    text = FederationAthenaPreparedStatement(context, config, name);
  } catch (std::exception& ex) {
    FederationRethrowFatal(ex);
    FederationThrowIfInterrupted(&context);
    throw FederationError<IOException>(
        FederationOperation::QUERY, "EXECUTE was not submitted because athena:GetPreparedStatement for '%s' failed: %s",
        name, FederationNestedMessage(ex));
  }
  FederationThrowIfInterrupted(&context);
  if (text.empty()) {
    return {StatementKind::UNKNOWN, MarkerKind::NONE};
  }
  return ClassifyStatement(context, routed, text);
}
AthenaRowScanRequest CountScan() {
  AthenaRowScanRequest scan;
  scan.columns.push_back(AthenaRowColumn{FEDERATION_WRITE_COUNT_COLUMN, LogicalType::BIGINT});
  scan.estimated_rows = 1;
  return scan;
}

struct DescribedExecution {
  vector<FederationAthenaColumnMeta> columns;
  int64_t update_count = 0;
  bool has_data_row = false;
  FederationAthenaHttpError http_error;
  FederationFailure failure;
};

DescribedExecution DescribeExecution(ClientContext& context, const FederationAthenaConfig& config,
                                     const FederationAthenaExecution& execution) {
  DescribedExecution described;
  try {
    described.columns =
        FederationAthenaResultMetadata(context, config, execution.id, &described.update_count, &described.has_data_row,
                                       &described.http_error, FederationAthenaResultHasHeaderRow(execution));
  } catch (std::exception& ex) {
    FederationRethrowFatal(ex);
    FederationThrowIfInterrupted(&context);
    described.failure.operation = FederationOperation::RESULT;
    described.failure.detail =
        StringUtil::Format("execution %s ran, but athena:GetQueryResults could not describe its result: %s",
                           execution.id, FederationNestedMessage(ex));
    return described;
  }
  FederationThrowIfInterrupted(&context);
  return described;
}

class AthenaCountRowCursor final : public AthenaRowCursor {
 public:
  explicit AthenaCountRowCursor(int64_t update_count) : update_count_(update_count) {}

  bool Next(ClientContext&, vector<AthenaRowCell>& row) override {
    if (served_) {
      return false;
    }
    served_ = true;
    row = {AthenaRowCell{to_string(update_count_)}};
    return true;
  }

 private:
  const int64_t update_count_;
  bool served_ = false;
};

class AthenaEmptyRowCursor final : public AthenaRowCursor {
 public:
  AthenaEmptyRowCursor() = default;

  bool Next(ClientContext&, vector<AthenaRowCell>&) override { return false; }
};

unique_ptr<AthenaRowCursor> CountCursor(ClientContext& context, const FederationAthenaExecution& execution,
                                        int64_t update_count) {
  FEDERATION_LOG(context,
                 FederationMessage(FederationOperation::QUERY,
                                   "execution %s, %s %s, reports an update count of %lld, so its result is not read"),
                 execution.id, execution.statement_type, execution.substatement_type,
                 static_cast<long long>(update_count));
  return make_uniq<AthenaCountRowCursor>(update_count);
}

unique_ptr<AthenaRowCursor> OpenCountCursor(ClientContext& context, const FederationAthenaConfig& config,
                                            const AthenaRowRoute& route, AthenaResultSourceKind kind,
                                            const FederationAthenaExecution& execution,
                                            bool require_count_header = false) {
  if (kind == AthenaResultSourceKind::ARROW_STREAM) {
    return FederationAthenaOpenStreamCountCursor(context, config, execution);
  }
  const auto columns = CountScan().columns;
  if (execution.output_location.empty() && route.fetcher != AthenaResultFetcher::GET_QUERY_RESULTS) {
    return OpenFallbackCursor(context, config, execution, columns, NoLocationReason(execution));
  }
  if (route.fetcher == AthenaResultFetcher::S3) {
    return OpenCsvCursor(context, config, execution, columns, require_count_header);
  }
  return OpenRowCursor(context, config, route, execution, columns, require_count_header);
}

bool DescribesAWrite(const vector<FederationAthenaColumnMeta>& columns) {
  return columns.empty() ||
         (columns.size() == 1 &&
          ((StringUtil::CIEquals(columns[0].name, "rows") && StringUtil::CIEquals(columns[0].athena_type, "bigint")) ||
           (StringUtil::CIEquals(columns[0].name, FEDERATION_WRITE_COUNT_COLUMN) &&
            StringUtil::CIEquals(columns[0].athena_type, "bigint")) ||
           (StringUtil::CIEquals(columns[0].name, FEDERATION_WRITE_SUCCESS_COLUMN) &&
            StringUtil::CIEquals(columns[0].athena_type, "boolean"))));
}

bool ReadsCountRow(const vector<FederationAthenaColumnMeta>& columns, bool has_data_row) {
  return has_data_row && columns.size() == 1 && StringUtil::CIEquals(columns[0].name, FEDERATION_WRITE_COUNT_COLUMN);
}

string ColumnNames(const vector<FederationAthenaColumnMeta>& columns) {
  return StringUtil::Join(columns, columns.size(), ", ",
                          [](const FederationAthenaColumnMeta& column) { return column.name; });
}

unique_ptr<TableRef> StatementScanRef(ClientContext& context, FederationStatementResult result,
                                      AthenaRowCursorOpen open) {
  auto scan = CountScan();
  if (result == FederationStatementResult::EMPTY_SUCCESS) {
    scan.columns = {AthenaRowColumn{FEDERATION_WRITE_SUCCESS_COLUMN, LogicalType::BOOLEAN}};
  }
  scan.open = std::move(open);
  return MakeAthenaRowScanRef(context, std::move(scan));
}

bool IsMissingWriteResult(const FederationAthenaHttpError& error) {
  if (error.status != ATHENA_BAD_REQUEST_STATUS) {
    return false;
  }
  auto* doc = duckdb_yyjson::yyjson_read(error.body.data(), error.body.size(), 0);
  if (!doc) {
    return false;
  }
  unique_ptr<duckdb_yyjson::yyjson_doc, void (*)(duckdb_yyjson::yyjson_doc*)> guard(
      doc, [](duckdb_yyjson::yyjson_doc* value) { duckdb_yyjson::yyjson_doc_free(value); });
  auto* root = duckdb_yyjson::yyjson_doc_get_root(doc);
  if (!duckdb_yyjson::yyjson_is_obj(root)) {
    return false;
  }
  auto* message = duckdb_yyjson::yyjson_obj_get(root, "Message");
  if (!duckdb_yyjson::yyjson_is_str(message) ||
      string(duckdb_yyjson::yyjson_get_str(message), duckdb_yyjson::yyjson_get_len(message)) !=
          "Could not find results") {
    return false;
  }
  bool found = false;
  for (const auto* field : {"AthenaErrorCode", "ErrorCode"}) {
    auto* code = duckdb_yyjson::yyjson_obj_get(root, field);
    if (!code) {
      continue;
    }
    if (!duckdb_yyjson::yyjson_is_str(code) ||
        string(duckdb_yyjson::yyjson_get_str(code), duckdb_yyjson::yyjson_get_len(code)) != "RESULT_NOT_FOUND") {
      return false;
    }
    found = true;
  }
  return found;
}

unique_ptr<AthenaRowCursor> OpenCountUnderBoundShape(ClientContext& context, const FederationAthenaConfig& config,
                                                     const AthenaRowRoute& route, AthenaResultSourceKind kind,
                                                     const FederationAthenaExecution& execution,
                                                     const FederationFailure& failure) {
  const auto why = FederationWithoutTrailingPeriod(failure.detail);
  FEDERATION_LOG(context,
                 FederationMessage(FederationOperation::RESULT,
                                   "execution %s could not be described, so its result is read under the %s shape "
                                   "the statement was bound with"),
                 execution.id, FEDERATION_WRITE_COUNT_COLUMN);
  try {
    return OpenCountCursor(context, config, route, kind, execution, true);
  } catch (std::exception& read) {
    FederationRethrowFatal(read);
    FederationThrowIfInterrupted(&context);
    throw FederationError<IOException>(
        FederationOperation::RESULT, "%s, it reports no statement type, and its result %s could not be read either: %s",
        why, kind == AthenaResultSourceKind::ARROW_STREAM ? "stream" : "object", FederationNestedMessage(read));
  }
}

unique_ptr<AthenaRowCursor> OpenCount(ClientContext& context, const FederationAthenaConfig& config,
                                      const AthenaRowRoute& route, AthenaResultSourceKind kind,
                                      const FederationAthenaExecution& execution, bool prepared, bool count_rows) {
  const auto described = DescribeExecution(context, config, execution);
  if (!described.failure.Empty()) {
    if (!prepared && kind == AthenaResultSourceKind::OUTPUT_LOCATION_FILE &&
        IsMissingWriteResult(described.http_error)) {
      FEDERATION_LOG(context,
                     FederationMessage(FederationOperation::QUERY,
                                       "execution %s: 'DuckDB' reports no result, so the write answers Count 0"),
                     execution.id);
      return make_uniq<AthenaCountRowCursor>(0);
    }
    if (!count_rows || prepared || !execution.statement_type.empty()) {
      throw FederationError<IOException>(described.failure);
    }
    return OpenCountUnderBoundShape(context, config, route, kind, execution, described.failure);
  }
  if (prepared && !DescribesAWrite(described.columns)) {
    throw FederationError<InvalidInputException>(
        FederationOperation::RESULT,
        "execution %s ran an EXECUTE that describes columns %s where its prepared statement was a write "
        "at bind time. Bind the statement again.",
        execution.id, ColumnNames(described.columns));
  }
  if (count_rows && ReadsCountRow(described.columns, described.has_data_row)) {
    return OpenCountCursor(context, config, route, kind, execution);
  }
  return CountCursor(context, execution, described.update_count);
}

struct DeferredWrite {
  DeferredWrite(const FederationAthenaConfig& config, const AthenaRowRoute& route, AthenaResultSourceKind kind,
                AthenaStatementRequest request)
      : config(config), route(route), kind(kind), request(std::move(request)) {}

  const FederationAthenaConfig config;
  const AthenaRowRoute route;
  const AthenaResultSourceKind kind;
  const AthenaStatementRequest request;
  StatementKind classified = StatementKind::WRITES;
  bool prepared = false;
  mutex lock;
  FederationAthenaExecution execution;
};

optional_ptr<FederationCatalog> AttachedFederationCatalog(ClientContext& context, const string& catalog_name) {
  return dynamic_cast<FederationCatalog*>(Catalog::GetCatalogEntry(context, Identifier(catalog_name)).get());
}

optional_ptr<FederationTableCatalogEntry> LookupDdlTable(ClientContext& context, const QualifiedName& ddl_table) {
  const FederationResolvingLookupScope resolving;
  auto entry =
      Catalog::GetEntry(context, EntryLookupInfo(CatalogType::TABLE_ENTRY, ddl_table), OnEntryNotFound::RETURN_NULL);
  if (!entry || entry->type != CatalogType::TABLE_ENTRY) {
    return nullptr;
  }
  return &entry->Cast<FederationTableCatalogEntry>();
}

optional_ptr<FederationTableCatalogEntry> ListedDdlTable(ClientContext& context, FederationCatalog& catalog,
                                                         const QualifiedName& ddl_table) {
  FederationTableInfo info;
  info.name = ddl_table.Name().GetIdentifierName();
  info.declared_namespace = ddl_table.Schema().GetIdentifierName();
  return catalog.FindDeclaredEntry(context, info);
}

void LogDdlTypingFailure(ClientContext& context, const string& execution_id, const string& relation, bool found,
                         bool typed, const std::exception& ex) {
  const auto why = FederationLogFailure(ex);
  if (typed) {
    FEDERATION_LOG(
        context,
        FederationMessage(FederationOperation::QUERY,
                          "execution %s ran, but the listing published while %s was being typed could not be "
                          "looked up: %s. Its entry there keeps the Glue types until the next bind."),
        execution_id, relation, why);
    return;
  }
  if (!found) {
    FEDERATION_LOG(
        context,
        FederationMessage(FederationOperation::QUERY,
                          "execution %s ran, but %s could not be looked up afterwards: %s. Its column types are "
                          "read at its first bind."),
        execution_id, relation, why);
    return;
  }
  FEDERATION_LOG(
      context,
      FederationMessage(FederationOperation::QUERY,
                        "execution %s ran, but the column types of %s could not be read from the engine: %s. "
                        "The table keeps its Glue types until the next bind."),
      execution_id, relation, why);
}

void TypeDdlTable(ClientContext& context, const FederationDdlTable& ddl_table, const string& execution_id) {
  const auto& name = ddl_table.name;
  const auto relation = name.Schema().GetIdentifierName() + "." + name.Name().GetIdentifierName();
  optional_ptr<FederationTableCatalogEntry> entry;
  bool typed = false;
  try {
    entry = LookupDdlTable(context, name);
    if (!entry) {
      FEDERATION_LOG(
          context,
          FederationMessage(FederationOperation::QUERY,
                            "execution %s ran, but the listing read afterwards does not name %s, so its column "
                            "types are read at its first bind."),
          execution_id, relation);
      return;
    }
    entry->TypeColumnsFromEngine(context);
    typed = true;
    auto current = LookupDdlTable(context, name);
    if (current && current.get() != entry.get()) {
      entry = current;
      typed = false;
      entry->TypeColumnsFromEngine(context);
    }
  } catch (std::exception& ex) {
    FederationThrowIfInterrupted(&context);
    FederationRethrowFatal(ex);
    LogDdlTypingFailure(context, execution_id, relation, entry != nullptr, typed, ex);
  }
}

void RediscoverAfterDdl(ClientContext& context, const string& catalog_name, const string& execution_id,
                        const FederationDdlTable& ddl_table) {
  optional_ptr<FederationCatalog> catalog;
  optional_ptr<FederationTableCatalogEntry> before;
  const bool named = !ddl_table.name.Name().empty();
  try {
    catalog = AttachedFederationCatalog(context, catalog_name);
    if (catalog && named && !ddl_table.stale) {
      before = ListedDdlTable(context, *catalog, ddl_table.name);
    }
    if (catalog) {
      catalog->RefreshAfterDdl(context, ddl_table);
    }
  } catch (std::exception& ex) {
    FederationRethrowFatal(ex);
    FederationThrowIfInterrupted(&context);
    FEDERATION_LOG(
        context,
        FederationMessage(FederationOperation::QUERY,
                          "execution %s ran, but catalog \"%s\" could not be rediscovered afterwards: %s. "
                          "CALL athena_clear_cache(), then query it again to see what the statement changed."),
        execution_id, catalog_name, FederationLogFailure(ex));
    if (catalog) {
      catalog->ForgetDescribedSource(context);
    }
    return;
  }
  const bool altered = named && !ddl_table.stale && before && before->MarkedIceberg() && before->HasEngineTypes();
  if (catalog && (ddl_table.probe || altered)) {
    TypeDdlTable(context, ddl_table, execution_id);
  }
}

void ClearListing(ClientContext& context, const string& catalog_name) {
  if (catalog_name.empty()) {
    return;
  }
  if (auto catalog = AttachedFederationCatalog(context, catalog_name)) {
    catalog->ClearCache();
    FederationMetadataCache::Invalidate(context, *catalog);
  }
}

FederationAthenaExecution SubmitAndClear(ClientContext& context, const FederationAthenaConfig& config,
                                         const AthenaRowRoute& route, const AthenaStatementRequest& request) {
  FederationAthenaExecution execution;
  try {
    Submit(context, config, route, request.sql, request.execution_parameters, execution);
  } catch (...) {
    if (execution.submission_may_have_run) {
      ClearListing(context, request.rediscover.empty() ? request.clear : request.rediscover);
    }
    throw;
  }
  if (request.rediscover.empty()) {
    ClearListing(context, request.clear);
  } else {
    RediscoverAfterDdl(context, request.rediscover, execution.id, request.ddl_table);
  }
  return execution;
}

}

bool FederationAthenaResultHasHeaderRow(const FederationAthenaExecution& execution) {
  if (StringUtil::CIEquals(execution.substatement_type, "EXPLAIN")) {
    return true;
  }
  if (!execution.output_location.empty()) {
    return !PlainTextResult(execution);
  }
  return RanOnAthenaDuckDb(execution) || !UtilityOrDdl(execution);
}

bool FederationAthenaSelectsOnly(ClientContext& context, AthenaEngineVersion engine, const string& sql,
                                 const char* purpose) {
  try {
    auto parser = FederationParserFor(context);
    parser.ParseQuery(AthenaTextAsEngineLexes(engine, sql));
    if (parser.statements.empty()) {
      return false;
    }
    for (auto& statement : parser.statements) {
      if (statement->type != StatementType::SELECT_STATEMENT ||
          ClassifyParsedStatement(*statement) != StatementKind::READS) {
        return false;
      }
    }
    return true;
  } catch (std::exception& ex) {
    FederationSkipCaught(&context, ex,
                         string("parsing the ") + AthenaEngineVersionName(engine) + " reading for " + purpose);
    return false;
  }
}

namespace {

string TwoEngineReadRemedy(AthenaEngineVersion workgroup_engine, AthenaEngineVersion routed, bool overridden) {
  if (overridden) {
    return StringUtil::Format(
        "Rewrite the SQL so both engines read it as a read, since binding must not execute a write while this catalog "
        "names %s on a workgroup that runs %s.",
        AthenaEngineVersionName(routed), AthenaEngineVersionName(workgroup_engine));
  }
  const auto pin = workgroup_engine == AthenaEngineVersion::V4
                       ? StringUtil::Format("pin the engine with %s '%s' on ATTACH or ",
                                            FederationAthenaOptionName::ENGINE_VERSION, ATHENA_ENGINE_DUCKDB)
                       : string();
  return StringUtil::Format(
      "Rewrite the SQL so both engines read it as a read, or, if your account supports query-level engine selection, "
      "%sSET SESSION %s to the engine the workgroup runs.",
      pin, FederationSettingName::ENGINE_VERSION);
}

[[noreturn]] void RefuseTwoEngineRead(AthenaEngineVersion workgroup_engine, AthenaEngineVersion routed,
                                      AthenaEngineVersion other, bool overridden) {
  throw FederationError<NotImplementedException>(
      FederationOperation::QUERY, "this statement was not submitted because it is not a read under both %s and %s. %s",
      AthenaEngineVersionName(routed), AthenaEngineVersionName(other),
      TwoEngineReadRemedy(workgroup_engine, routed, overridden));
}

}

void RefuseUnsubmittable(const Classification& classified) {
  if (classified.kind == StatementKind::RETURNING) {
    throw FederationError<NotImplementedException>(
        FederationOperation::QUERY,
        "this write was not submitted because RETURNING is not supported, since its columns cannot be "
        "determined without executing it. Run the write without RETURNING.");
  }
  if (classified.kind == StatementKind::COPY_RESULTS) {
    throw FederationError<NotImplementedException>(
        FederationOperation::QUERY,
        "this COPY was not submitted because RETURN_FILES or RETURN_STATS is not the literal false. Set "
        "them to false or drop them.");
  }
  if (!classified.parse_failure.empty()) {
    throw FederationError<NotImplementedException>(
        FederationOperation::QUERY,
        "this statement was not submitted because it could not be parsed to classify it: %s. Rewrite it so it parses "
        "as one recognized read or count-producing write.",
        classified.parse_failure);
  }
  if (classified.kind == StatementKind::UNKNOWN || classified.kind == StatementKind::EXECUTE) {
    throw FederationError<NotImplementedException>(
        FederationOperation::QUERY,
        "this statement was not submitted because athena_query takes one recognized read or "
        "count-producing write and cannot classify it without executing it. Rewrite it without modifying CTEs or "
        "EXPLAIN ANALYZE of a write.");
  }
}

bool FederationAthenaStatementWrites(ClientContext& context, const FederationAthenaConfig& config,
                                     AthenaEngineVersion routed, const string& sql,
                                     const vector<string>& execution_parameters) {
  auto classified = ClassifyStatement(context, routed, sql);
  RefuseUnboundMarker(classified.marker, execution_parameters, "athena_query was given no value for it");
  if (classified.kind == StatementKind::EXECUTE) {
    classified = PreparedStatementClassification(context, config, routed, sql);
    if (!classified.parse_failure.empty()) {
      throw FederationError<NotImplementedException>(
          FederationOperation::QUERY,
          "this EXECUTE was not submitted because its prepared statement could not be parsed to classify it: %s. "
          "Rewrite the prepared statement so it parses as one recognized read or count-producing write.",
          classified.parse_failure);
    }
    if (classified.kind == StatementKind::READS) {
      throw FederationError<NotImplementedException>(
          FederationOperation::QUERY,
          "this EXECUTE was not submitted because binding a row-returning EXECUTE would execute its "
          "prepared statement. Submit the SELECT text directly instead.");
    }
  }
  RefuseUnsubmittable(classified);
  const auto kind = classified.kind;
  const auto workgroup_engine = config.workgroup_engine->load();
  const bool overridden = kind == StatementKind::READS && RequiresEngineOverride(workgroup_engine, routed);
  if (kind == StatementKind::READS && !HasStableEngineSelection(context, config, overridden)) {
    const auto other = routed == AthenaEngineVersion::V3 ? AthenaEngineVersion::V4 : AthenaEngineVersion::V3;
    if (ClassifyStatement(context, other, sql).kind != StatementKind::READS) {
      RefuseTwoEngineRead(workgroup_engine, routed, other, overridden);
    }
  }
  return kind == StatementKind::WRITES;
}

static unique_ptr<AthenaRowCursor> OpenDeferredWrite(ClientContext& opening, DeferredWrite& write) {
  FederationThrowIfInterrupted(&opening);
  lock_guard<mutex> guard(write.lock);
  const auto& request = write.request;
  if (write.execution.id.empty()) {
    FEDERATION_LOG(opening,
                   write.kind == AthenaResultSourceKind::ARROW_STREAM
                       ? FederationMessage(FederationOperation::QUERY, "fragment streamed to %s [%s], %llu SQL bytes")
                       : FederationMessage(FederationOperation::QUERY, "fragment as csv to %s [%s], %llu SQL bytes"),
                   write.config.region.c_str(), FederationAthenaQueryContextLabel(write.config).c_str(),
                   static_cast<unsigned long long>(request.sql.size()));
    write.execution = SubmitAndClear(opening, write.config, write.route, request);
  }
  if (write.classified == StatementKind::READS) {
    return make_uniq<AthenaCountRowCursor>(0);
  }
  if (request.result != FederationStatementResult::COUNT &&
      request.result != FederationStatementResult::STATEMENT_COUNT) {
    return make_uniq<AthenaEmptyRowCursor>();
  }
  return OpenCount(opening, write.config, write.route, write.kind, write.execution, write.prepared,
                   write.classified == StatementKind::WRITES);
}

unique_ptr<TableRef> FederationAthenaDeferredWriteScanRef(ClientContext& context, const FederationAthenaConfig& config,
                                                          const AthenaRowRoute& route, AthenaResultSourceKind kind,
                                                          AthenaStatementRequest request) {
  auto write = make_shared_ptr<DeferredWrite>(config, route, kind, std::move(request));
  const auto& sql = write->request.sql;
  const bool passthrough = write->request.result == FederationStatementResult::STATEMENT_COUNT;
  if (passthrough) {
    const auto classified = ClassifyStatement(context, route.engine, sql);
    RefuseUnboundMarker(classified.marker, write->request.execution_parameters,
                        "athena_execute takes no values for it");
    write->classified = classified.kind;
  }
  write->prepared = !passthrough && StringUtil::CIEquals(FirstWord(sql), "EXECUTE");
  return StatementScanRef(context, write->request.result,
                          [write](ClientContext& opening, const vector<idx_t>&, const FederationScanNarrowing&) {
                            return OpenDeferredWrite(opening, *write);
                          });
}

unique_ptr<FederationStreamResult> AthenaFileResultSource::MakeStreamResult(const FedFragmentRequest&, const string&) {
  throw FederationError<InternalException>(
      FederationOperation::SCAN,
      "the CSV result source reads a whole table through its own scan and has no stream result");
}

string FederationAthenaMetadataQuery(const string& raw_sql) {
  auto sql = raw_sql;
  const auto tokens = Tokens(sql);
  const auto first = FirstWord(sql, tokens);
  if (!StringUtil::CIEquals(first, "SELECT") && !StringUtil::CIEquals(first, "WITH") &&
      !StringUtil::CIEquals(first, "VALUES") && first != "(") {
    return string();
  }
  for (idx_t i = 0; i < tokens.size(); i++) {
    if (tokens[i].type != SimplifiedTokenType::SIMPLIFIED_TOKEN_COMMENT && TokenText(sql, tokens, i) == ";") {
      sql.resize(tokens[i].start);
      break;
    }
  }
  return "SELECT * FROM (" + sql + "\n) LIMIT 0";
}

void RefuseUntypedTextOnForcedPages(ClientContext& context, const AthenaRowRoute& route,
                                    const FederationAthenaExecution& execution,
                                    const vector<FederationAthenaColumnMeta>& metadata,
                                    const vector<LogicalType>& planned) {
  if (!ForcedPagesOfManagedAthenaDuckDb(route)) {
    return;
  }
  for (idx_t i = 0; i < metadata.size(); i++) {
    if ((i < planned.size() && planned[i].id() != LogicalTypeId::INVALID) ||
        ResultColumnType(context, metadata[i]).recognized) {
      continue;
    }
    throw FederationError<NotImplementedException>(
        FederationOperation::RESULT,
        "athena:GetQueryResults describes column \"%s\" of execution %s as '%s', a label this catalog "
        "cannot type, and the statement's plan did not type it either. RESET %s to read it over the default stream "
        "route, or read it through athena_query, where the column arrives as text.",
        metadata[i].name, execution.id, metadata[i].athena_type, FederationSettingName::RESULT_FETCHER);
  }
}

void TypeDescribedColumnsFromPlan(ClientContext& context, const FederationAthenaExecution& execution,
                                  const vector<LogicalType>& planned,
                                  const vector<FederationAthenaColumnMeta>& metadata,
                                  vector<AthenaRowColumn>& described) {
  if (planned.size() != described.size()) {
    if (!planned.empty()) {
      FEDERATION_LOG(context,
                     FederationMessage(FederationOperation::RESULT,
                                       "execution %s: GetQueryResults described %llu columns where the fragment binds "
                                       "%llu, so its rows are typed as described"),
                     execution.id, static_cast<unsigned long long>(described.size()),
                     static_cast<unsigned long long>(planned.size()));
    }
    return;
  }
  for (idx_t i = 0; i < described.size(); i++) {
    const auto& plan = planned[i];
    auto& column = described[i];
    if (plan.id() == LogicalTypeId::INVALID || FederationEngineDeclaresZoned(plan, column.type) ||
        FederationIntegerTypeDiffers(plan, column.type)) {
      continue;
    }
    if (plan != column.type && plan.id() != LogicalTypeId::VARCHAR &&
        ResultColumnType(context, metadata[i]).recognized) {
      throw FederationError<IOException>(
          FederationOperation::RESULT,
          "execution %s describes column %llu '%s' as %s, but the plan types it as %s. CAST the "
          "expression to the planned type or read the statement through athena_query. %s",
          execution.id, static_cast<unsigned long long>(i + 1), column.name, column.type.ToString(), plan.ToString(),
          FederationSchemaChangedRemedy());
    }
    column.type = plan;
  }
}

class AthenaFragmentExecutions : public ClientContextState {
 public:
  static const char* StateKey() { return "athena_fragment_executions"; }

  void QueryEnd() override { calls_.clear(); }

  bool Recall(ClientContext& context, const string& call, const vector<string>& parameters,
              FederationAthenaExecution& execution) {
    if (!EnterStatement(context)) {
      return false;
    }
    auto& runs = calls_[call];
    const auto pass = FederationTableAdmissions::Pass(context);
    if (runs.pass != pass) {
      runs.pass = pass;
      runs.next = 0;
    }
    if (runs.next >= runs.executions.size()) {
      return false;
    }
    const auto& run = runs.executions[runs.next];
    if (run.first != parameters && !FederationTableAdmissions::Binding(context)) {
      return false;
    }
    execution = run.second;
    runs.next++;
    return true;
  }

  void Remember(ClientContext& context, const string& call, const vector<string>& parameters,
                const FederationAthenaExecution& execution) {
    if (!EnterStatement(context)) {
      return;
    }
    auto& runs = calls_[call];
    runs.executions.emplace_back(parameters, execution);
    runs.next = runs.executions.size();
  }

 private:
  struct Runs {
    idx_t pass = 0;
    idx_t next = 0;
    vector<pair<vector<string>, FederationAthenaExecution>> executions;
  };

  bool EnterStatement(ClientContext& context) {
    const auto query = context.transaction.HasActiveTransaction()
                           ? context.transaction.ActiveTransaction().GetActiveQuery()
                           : MAXIMUM_QUERY_ID;
    if (query == MAXIMUM_QUERY_ID) {
      return false;
    }
    if (query != query_) {
      calls_.clear();
      query_ = query;
    }
    return true;
  }

  transaction_t query_ = MAXIMUM_QUERY_ID;
  unordered_map<string, Runs> calls_;
};

unique_ptr<TableRef> AthenaFileResultSource::ExecuteFragment(FedFragmentRequest& request) {
  if (!request.rendered && FederationAthenaStatementWrites(request.context, config_, engine_, request.fragment_sql,
                                                           request.execution_parameters)) {
    return ShipStatement(request.context, {request.fragment_sql, request.execution_parameters});
  }
  RefuseNestedManagedTypesAtBind(route_, request.output_types);
  auto memo =
      request.context.registered_state->GetOrCreate<AthenaFragmentExecutions>(AthenaFragmentExecutions::StateKey());
  const string call = request.call_location.IsValid()
                          ? request.catalog.GetName().GetIdentifierName() + "\n" +
                                std::to_string(request.call_location.GetIndex()) + "\n" + request.fragment_sql
                          : string();
  FederationAthenaExecution execution;
  if (call.empty() || !memo->Recall(request.context, call, request.execution_parameters, execution)) {
    execution =
        SubmitForCsv(request.context, config_, route_, request.fragment_sql, "fragment", request.execution_parameters);
    if (!call.empty()) {
      memo->Remember(request.context, call, request.execution_parameters, execution);
    }
  }
  AthenaRowScanRequest scan;
  const auto metadata = ResultMetadata(request.context, config_, route_, execution, {});
  scan.columns = DescribedColumns(request.context, config_, route_, execution, metadata);
  TypeDescribedColumnsFromPlan(request.context, execution, request.output_types, metadata, scan.columns);
  if (request.rendered) {
    RefuseUntypedTextOnForcedPages(request.context, route_, execution, metadata, request.output_types);
    if (ForcedPagesOfManagedAthenaDuckDb(route_)) {
      RefuseNestedManagedColumns(scan.columns);
    }
  } else {
    PassIntervalTextThrough(route_, scan.columns);
  }
  scan.estimated_rows = request.estimated_rows;
  const auto config = config_;
  const auto route = route_;
  const auto described = scan.columns;
  scan.open = [config, route, execution, described](ClientContext& context, const vector<idx_t>&,
                                                    const FederationScanNarrowing&) {
    return OpenRowCursor(context, config, route, execution, described);
  };
  scan.catalog_read = request.rendered;
  return MakeAthenaRowScanRef(request.context, std::move(scan));
}

static void RefuseNestedOnForcedPages(const AthenaRowRoute& route, const TableCatalogEntry& entry) {
  if (ForcedPagesOfManagedAthenaDuckDb(route)) {
    RefuseNestedManagedColumns(DeclaredColumns(entry));
  }
}

static vector<string> NamesOf(const vector<AthenaRowColumn>& columns) {
  vector<string> names;
  for (const auto& column : columns) {
    names.push_back(column.name);
  }
  return names;
}

static vector<AthenaRowColumn> ProjectedColumns(const vector<AthenaRowColumn>& described,
                                                const vector<idx_t>& projected) {
  vector<AthenaRowColumn> columns;
  for (const auto index : projected) {
    columns.push_back(described[index]);
  }
  return columns;
}

static bool ComparesAtAnotherPrecision(const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_TZ:
    case LogicalTypeId::TIME:
      return true;
    default:
      return false;
  }
}

static case_insensitive_set_t LocalOnlyColumns(FederationTableCatalogEntry& table) {
  case_insensitive_set_t local;
  const auto declared = table.DeclaredInfo();
  const bool engine_declared = declared && declared->engine_declared;
  for (const auto& column : table.ColumnInfos()) {
    if (column.text_requested || (!engine_declared && ComparesAtAnotherPrecision(column.type))) {
      local.insert(column.name);
    }
  }
  if (!declared) {
    return local;
  }
  const auto confirmed_columns = table.ConfirmedEngineColumns();
  for (const auto& column : declared->columns) {
    const bool confirmed = !declared->is_view && confirmed_columns.count(column.name);
    if (column.text_requested || (!confirmed && FederationDeclaresUnconfirmed(*declared, column))) {
      local.insert(column.name);
    }
  }
  return local;
}

static void DiscoverTypesAtBind(ClientContext& context, const FederationAthenaConfig& config,
                                const AthenaRowRoute& route, FederationTableCatalogEntry& table,
                                const string& table_name, const string& sql, bool unlisted) {
  if (FederationTableAdmissions::Binding(context)) {
    return;
  }
  if (FederationTypingBind::Active(context)) {
    if (!ForcedPagesOfManagedAthenaDuckDb(route) && table.AwaitsNestedEngineTypes()) {
      DiscoverEngineTypes(context, config, route, table, sql);
    }
    if (table.AwaitsEngineTypes()) {
      throw BinderException("table %s has not read its engine types yet", table_name);
    }
    return;
  }
  RefuseNestedOnForcedPages(route, table);
  if (!unlisted) {
    DiscoverEngineTypes(context, config, route, table, sql);
  }
}

TableFunction AthenaFileResultSource::TableScan(ClientContext& context, const string& schema_name,
                                                const string& table_name, TableCatalogEntry& entry,
                                                unique_ptr<FunctionData>& bind_data,
                                                optional_ptr<const BoundAtClause> at_clause) {
  auto& federation = entry.ParentCatalog().Cast<FederationCatalog>();
  const string relation = federation.RemoteTableReference(schema_name, table_name);
  const string from = relation + FederationTimeTravelClause(at_clause);
  auto& table = entry.Cast<FederationTableCatalogEntry>();
  const bool unlisted = table.Undeclared();
  if (unlisted) {
    DeclareDescribedColumns(context, config_, route_, table, table_name, "SELECT * FROM " + from);
  }
  const FederationTableRead read{from, {}};
  DiscoverTypesAtBind(context, config_, route_, table, table_name,
                      FederationSelectColumns(read, NamesOf(DeclaredColumns(entry))), unlisted);
  AthenaRowScanRequest scan;
  scan.estimated_rows = federation.DeclaredRowCount(schema_name, table_name);
  scan.local_only = LocalOnlyColumns(table);
  scan.columns = DeclaredColumns(entry);
  scan.narrows = true;
  scan.catalog_read = true;
  scan.relation = relation;
  scan.from = from;
  const bool filters_travel = FederationBoolSetting(context, FederationSettingName::ENABLE_FILTER_PUSHDOWN, true);
  if (!filters_travel) {
    scan.blocked =
        StringUtil::Format("no filter can travel while %s = false", FederationSettingName::ENABLE_FILTER_PUSHDOWN);
  }
  const auto config = config_;
  const auto route = route_;
  const auto described = scan.columns;
  const auto rows = scan.estimated_rows;
  scan.open = [config, route, read, described, relation, rows](ClientContext& context, const vector<idx_t>& projected,
                                                               const FederationScanNarrowing& narrowing) {
    const auto columns = ProjectedColumns(described, projected);
    const auto head = FederationSelectColumns(read, NamesOf(columns));
    const auto sql = head + FederationBudgetedWhere(context, FEDERATION_MAX_QUERY_BYTES, head, narrowing.conjuncts);
    auto execution = SubmitForCsv(context, config, route, sql, "table scan");
    if (sql == head) {
      FEDERATION_LOG_INFO(context, FederationMessage(FederationOperation::SCAN, "%s"),
                          FederationWholeReadNote(relation, rows, true, FederationScanWholeReason(&narrowing, true)));
    }
    return OpenRowCursor(context, config, route, execution, columns);
  };
  bind_data = MakeAthenaRowScanBindData(context, std::move(scan), &entry);
  auto function = AthenaRowScanFunction();
  if (filters_travel) {
    function.pushdown_complex_filter = AthenaRowScanPushdownFilters;
  }
  return function;
}

bool FederationAthenaQueryFailed(ClientContext& context, const std::exception& ex) {
  FederationRethrowFatal(ex);
  if (dynamic_cast<const FederationAthenaEngineMismatch*>(&ex)) {
    return false;
  }
  FederationThrowIfInterrupted(&context);
  return true;
}

}
