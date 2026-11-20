// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "source/athena_source.hpp"

#include <algorithm>

#include "aws/result_output.hpp"
#include "diagnostics/failure.hpp"
#include "diagnostics/log.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/parser/parsed_data/create_table_info.hpp"
#include "engine/catalog.hpp"
#include "engine/scan.hpp"
#include "source/result_source.hpp"
#include "source/type_registry.hpp"
#include "transport/arrow_ipc/arrow_result.hpp"
#include "transport/arrow_ipc/arrow_type_recovery.hpp"
#include "transport/arrow_ipc/stream_result.hpp"
#include "transport/service_error.hpp"

namespace duckdb {

namespace {

bool TryListS3TablesBuckets(ClientContext& context, const FederationAthenaConfig& config, vector<string>& buckets) {
  try {
    buckets = FederationAthenaListS3TablesBuckets(context, config);
    return true;
  } catch (std::exception& ex) {
    if (FederationRethrowFatal(ex).Type() != ExceptionType::IO) {
      FEDERATION_LOG(context, FederationMessage(
                                  FederationOperation::S3_TABLES,
                                  "could not list the table buckets, so the buckets that exist cannot be named. "
                                  "Check the athena_glue_endpoint setting, the HTTP client and your AWS credentials."));
    }
    return false;
  }
}

string DescribeAvailableCatalogs(ClientContext& context, const FederationAthenaConfig& config) {
  vector<string> listed;
  try {
    for (const auto& candidate : FederationAthenaListDataCatalogs(context, config)) {
      listed.push_back(candidate.name);
    }
  } catch (std::exception& ex) {
    FederationRethrowFatal(ex);
  }
  vector<string> buckets;
  if (config.s3tables != FederationAthenaS3Tables::NONE && TryListS3TablesBuckets(context, config, buckets)) {
    for (auto& bucket : buckets) {
      bucket = FederationAthenaS3TablesCatalog(bucket);
    }
  }
  string described;
  if (!listed.empty()) {
    described += " The data catalogs Athena lists are " + StringUtil::Join(listed, ", ") + ".";
  }
  if (!buckets.empty()) {
    described +=
        " These S3 Tables catalogs are queryable without being listed: " + StringUtil::Join(buckets, ", ") + ".";
  }
  if (described.empty()) {
    return string();
  }
  return described +
         " Name one with the Catalog option, or expose the S3 Tables ones alongside the default catalog with S3Tables.";
}

vector<string> ResolveExtraBuckets(ClientContext& context, const FederationAthenaConfig& config) {
  vector<string> extra;
  if (config.s3tables == FederationAthenaS3Tables::NONE) {
    return extra;
  }
  const auto buckets = config.s3tables == FederationAthenaS3Tables::ALL
                           ? FederationAthenaListS3TablesBuckets(context, config)
                           : config.s3tables_buckets;
  for (const auto& bucket : buckets) {
    if (StringUtil::CIEquals(FederationAthenaS3TablesCatalog(bucket), config.catalog) ||
        std::find(extra.begin(), extra.end(), bucket) != extra.end()) {
      continue;
    }
    extra.push_back(bucket);
  }
  return extra;
}

[[noreturn]] void RefuseExtraCatalog(ClientContext& context, const FederationAthenaConfig& config, const string& bucket,
                                     const string& why, bool attaching) {
  vector<string> buckets;
  if (attaching && config.s3tables == FederationAthenaS3Tables::LIST &&
      TryListS3TablesBuckets(context, config, buckets) &&
      std::find(buckets.begin(), buckets.end(), bucket) == buckets.end()) {
    throw FederationError<InvalidInputException>(
        FederationOperation::S3_TABLES,
        "S3Tables '%s' names '%s', which is not a table bucket in %s: %s. The table buckets that "
        "exist are %s.",
        config.s3tables_option, bucket, config.region, FederationWithoutTrailingPeriod(why),
        buckets.empty() ? "none" : StringUtil::Join(buckets, ", "));
  }
  throw FederationError<InvalidInputException>(
      FederationOperation::S3_TABLES,
      "Athena in %s could not read the databases of data catalog '%s', named by S3Tables '%s': %s", config.region,
      FederationAthenaS3TablesCatalog(bucket), config.s3tables_option, why);
}

bool RegisterRelation(FederationSchema& schema, const string& name, bool is_view, vector<ColumnDefinition> col_defs,
                      const case_insensitive_set_t& reserved_names, FederationTableInfo declared) {
  if (!is_view) {
    CreateTableInfo table_info;
    table_info.columns = ColumnList(std::move(col_defs));
    return schema.RegisterTable(name, table_info, std::move(declared));
  }
  CreateViewInfo view_info;
  for (const auto& column : col_defs) {
    view_info.names.push_back(column.Name());
    view_info.aliases.push_back(column.Name());
    view_info.types.push_back(column.Type());
  }
  return schema.RegisterView(name, view_info, std::move(col_defs), reserved_names, std::move(declared));
}

void RefuseAmbiguousCompoundNames(const string& catalog_name, const vector<string>& databases) {
  if (catalog_name.find('.') != string::npos) {
    throw FederationError<InvalidInputException>(
        FederationOperation::ATTACH,
        "data catalog '%s' has a dot in its name, so its schema names such as '%s' could not be split "
        "back into catalog and database. Name the table buckets you want with S3Tables to leave this catalog out.",
        catalog_name, FederationCatalog::CompoundSchemaName(catalog_name, "<database>"));
  }
  for (const auto& database : databases) {
    if (database.find('.') != string::npos) {
      throw FederationError<InvalidInputException>(
          FederationOperation::ATTACH,
          "database '%s' of data catalog '%s' has a dot in its name, so the schema name '%s' could not "
          "be split back into catalog and database. Name the table buckets you want with S3Tables to leave this "
          "catalog out.",
          database, catalog_name, FederationCatalog::CompoundSchemaName(catalog_name, database));
    }
  }
}

struct AthenaEngineSelection {
  AthenaEngineVersion engine;
  string pinned;
  AthenaEngineVersion selected = AthenaEngineVersion::UNKNOWN;
};

[[noreturn]] void RefuseWorkGroupEngine(const FederationAthenaConfig& config,
                                        const FederationAthenaWorkGroupInfo& workgroup) {
  throw FederationError<InvalidInputException>(
      FederationOperation::ATTACH,
      "workgroup '%s' reports %s, which this extension does not support. Use a workgroup on '%s' or "
      "'%s'.",
      config.workgroup,
      workgroup.engine_version.empty() ? string("no engine version") : "'" + workgroup.engine_version + "'",
      ATHENA_ENGINE_DUCKDB, ATHENA_ENGINE_VERSION_3);
}

[[noreturn]] void RefuseEnforcedEngineVersion3(const FederationAthenaConfig& config,
                                               const FederationAthenaWorkGroupInfo& workgroup) {
  throw FederationError<InvalidInputException>(
      FederationOperation::ATTACH,
      "workgroup '%s' runs on '%s' and enforces its configuration, so statements cannot be routed to "
      "'%s'. Switch the workgroup to '%s' or turn off enforce workgroup configuration.",
      config.workgroup, workgroup.engine_version, ATHENA_ENGINE_DUCKDB, ATHENA_ENGINE_DUCKDB);
}

[[noreturn]] void RefuseEngineOptionMismatch(const FederationAthenaConfig& config,
                                             const FederationAthenaWorkGroupInfo& workgroup) {
  throw FederationError<InvalidInputException>(
      FederationOperation::ATTACH,
      "%s '%s' names a different engine than workgroup '%s', which runs on '%s'. Drop the option or "
      "name a workgroup that runs that engine.",
      FederationAthenaOptionName::ENGINE_VERSION, config.engine_option, config.workgroup, workgroup.engine_version);
}

AthenaEngineSelection SelectEngine(ClientContext& context, const FederationAthenaConfig& config,
                                   const FederationAthenaWorkGroupInfo& workgroup, bool quiet) {
  const auto reported = AthenaEngineVersionFor(workgroup.engine_version);
  if (reported == AthenaEngineVersion::UNKNOWN) {
    RefuseWorkGroupEngine(config, workgroup);
  }
  const auto requested = AthenaEngineVersionFor(config.engine_option);
  AthenaEngineSelection selection{reported, config.engine_option};
  if (reported == AthenaEngineVersion::V3) {
    if (workgroup.enforce_configuration) {
      RefuseEnforcedEngineVersion3(config, workgroup);
    }
    selection.engine = AthenaEngineVersion::V4;
    if (requested == AthenaEngineVersion::UNKNOWN) {
      selection.selected = AthenaEngineVersion::V4;
      if (!quiet) {
        FEDERATION_LOG(context,
                       FederationMessage(FederationOperation::ATTACH,
                                         "workgroup '%s' runs on '%s' and does not enforce its configuration, so this "
                                         "catalog selects '%s' on every statement it submits"),
                       config.workgroup, workgroup.engine_version, ATHENA_ENGINE_DUCKDB);
      }
    }
    return selection;
  }
  if (requested != AthenaEngineVersion::UNKNOWN && requested != reported) {
    RefuseEngineOptionMismatch(config, workgroup);
  }
  return selection;
}

}

AthenaRemoteSource::AthenaRemoteSource(FederationCatalog& catalog, const string& endpoint,
                                       optional_ptr<ClientContext> context,
                                       optional_ptr<const unordered_map<string, Value>> options)
    : AthenaRemoteSource(
          endpoint, FederationAthenaResolveConfig(catalog.GetAttached().GetDatabase(), context, endpoint, options)) {}

AthenaRemoteSource::AthenaRemoteSource(const string& endpoint, FederationAthenaConfig config)
    : FedRemoteSource(endpoint), config_(std::move(config)) {}

unique_ptr<TableRef> AthenaRemoteSource::ShipStatement(ClientContext& context, const string& catalog_name,
                                                       const string& sql, bool is_ddl, FederationStatementResult result,
                                                       const FederationDdlTable& ddl_table) const {
  if (!context.transaction.IsAutoCommit()) {
    throw FederationError<NotImplementedException>(
        FederationOperation::WRITE,
        "this statement cannot run on catalog \"%s\" inside an explicit transaction because Athena has "
        "no transactions and a ROLLBACK could not undo it. COMMIT first and run it under autocommit.",
        catalog_name);
  }
  return ResultSource(&context)->ShipStatement(context, sql, is_ddl ? catalog_name : string(), result, string(),
                                               ddl_table);
}

AthenaEngineVersion AthenaRemoteSource::ResolvedEngine(optional_ptr<ClientContext> context) const {
  return EngineRoutedBy(FederationAthenaEngineVersionFor(context, config_));
}

AthenaEngineVersion AthenaRemoteSource::EngineRoutedBy(const string& engine_version) const {
  const auto pinned = AthenaEngineVersionFor(engine_version);
  if (pinned == AthenaEngineVersion::V3 && engine_ == AthenaEngineVersion::V4) {
    throw FederationError<InvalidInputException>(
        FederationOperation::QUERY,
        "%s names '%s', but this extension runs statements on %s only, so the catalog attached on %s "
        "with workgroup '%s' cannot run them there. Nothing was sent to Athena. %s",
        FederationAthenaSettingName::ENGINE_VERSION, ATHENA_ENGINE_VERSION_3, ATHENA_ENGINE_DUCKDB,
        ATHENA_ENGINE_DUCKDB, config_.workgroup, FederationAthenaResetSettingAdvice());
  }
  return pinned == AthenaEngineVersion::UNKNOWN ? engine_ : pinned;
}

unique_ptr<AthenaResultSource> AthenaRemoteSource::ResultSource(optional_ptr<ClientContext> context) const {
  const auto engine_version = FederationAthenaEngineVersionFor(context, config_);
  const auto engine = EngineRoutedBy(engine_version);
  const auto fetcher = FederationAthenaResultFetcher(context);
  AthenaRequireResultFetcherAvailable(fetcher, engine, customer_bucket_, config_.workgroup);
  return FederationAthenaMakeResultSource(endpoint_, config_, engine, engine_version, customer_bucket_, fetcher);
}

unique_ptr<FederationStreamResult> AthenaRemoteSource::MakeStreamResult(ClientContext& context, const string& sql,
                                                                        idx_t queue_max_bytes,
                                                                        const string& transaction_id) {
  return ResultSource(&context)->MakeStreamResult(context, sql, queue_max_bytes, transaction_id, {},
                                                  FederationAthenaMetadataQuery(sql));
}

unique_ptr<TableRef> AthenaRemoteSource::ExecuteFragment(FedFragmentRequest& request) {
  return ResultSource(&request.context)->ExecuteFragment(request);
}

unique_ptr<TableRef> AthenaRemoteSource::RunStatement(ClientContext& context, const string& sql,
                                                      FederationStatementResult result, const string& clear) const {
  return ResultSource(&context)->ShipStatement(context, sql, string(), result, clear);
}

bool AthenaRemoteSource::ProvidesTableScan(ClientContext& context) const {
  return FederationAthenaChooseResultSource(ResolvedEngine(&context), customer_bucket_,
                                            FederationAthenaResultFetcher(&context)) ==
         AthenaResultSourceKind::OUTPUT_LOCATION_FILE;
}

TableFunction AthenaRemoteSource::ProvideTableScan(ClientContext& context, const string& schema_name,
                                                   const string& table_name, TableCatalogEntry& entry,
                                                   unique_ptr<FunctionData>& bind_data,
                                                   optional_ptr<const BoundAtClause> at_clause) {
  return ResultSource(&context)->TableScan(context, schema_name, table_name, entry, bind_data, at_clause);
}

void FedRegisterAthenaSource() {
  FedRegisterRemoteSource("athena", FederationAthenaIsEndpoint,
                          [](FederationCatalog& catalog, const string& endpoint, optional_ptr<ClientContext> context,
                             optional_ptr<const unordered_map<string, Value>> options) -> unique_ptr<FedRemoteSource> {
                            return make_uniq<AthenaRemoteSource>(catalog, endpoint, context, options);
                          });
}

shared_ptr<FederationCatalog::DiscoveredState> AthenaRemoteSource::ListSchemas(FederationCatalog& catalog,
                                                                               ClientContext& context, bool attaching) {
  auto built = make_shared_ptr<FederationCatalog::DiscoveredState>();
  auto& state = *built;
  const auto& config = config_;
  vector<string> databases;
  string why;
  if (!FederationAthenaTryListDatabases(context, config, config.catalog, databases, why)) {
    if (!attaching) {
      throw FederationError<InvalidInputException>(FederationOperation::NONE,
                                                   "Athena in %s could not read the databases of data catalog '%s': %s",
                                                   config.region, config.catalog, why);
    }
    const auto catalogs = DescribeAvailableCatalogs(context, config);
    throw FederationError<InvalidInputException>(FederationOperation::ATTACH,
                                                 "Athena in %s could not read the databases of data catalog '%s': %s",
                                                 config.region, config.catalog, FederationFollowedBy(why, catalogs));
  }

  const auto extra = ResolveExtraBuckets(context, config);

  RegisterCatalogSchemas(catalog, state, config.catalog, databases, false);

  for (const auto& bucket : extra) {
    const auto extra_catalog = FederationAthenaS3TablesCatalog(bucket);
    vector<string> extra_databases;
    string extra_why;
    if (!FederationAthenaTryListDatabases(context, config, extra_catalog, extra_databases, extra_why)) {
      RefuseExtraCatalog(context, config, bucket, extra_why, attaching);
    }
    RefuseAmbiguousCompoundNames(extra_catalog, extra_databases);
    RegisterCatalogSchemas(catalog, state, extra_catalog, extra_databases, true);
  }
  if (attaching && config.s3tables == FederationAthenaS3Tables::ALL) {
    FEDERATION_LOG(context,
                   FederationMessage(FederationOperation::S3_TABLES,
                                     "in %s, S3Tables '*' loaded %llu catalogs and %llu databases"),
                   config.region, static_cast<unsigned long long>(extra.size() + 1),
                   static_cast<unsigned long long>(state.schemas.size()));
  }
  return built;
}

shared_ptr<const FederationCatalog::DiscoveredState> AthenaRemoteSource::Relist(FederationCatalog& catalog,
                                                                                ClientContext& context) {
  auto built = ListSchemas(catalog, context, false);
  catalog.GetOrCreateSchema(*built, DEFAULT_SCHEMA);
  return built;
}

shared_ptr<const FederationCatalog::DiscoveredState> AthenaRemoteSource::Discover(FederationCatalog& catalog,
                                                                                  optional_ptr<ClientContext> context) {
  if (!context) {
    throw FederationError<InvalidInputException>(
        FederationOperation::ATTACH,
        "an Athena catalog can only be discovered from a connection, which supplies the secret");
  }
  const auto& config = config_;
  const bool rediscovery = profile_ != nullptr;

  const auto workgroup = FederationAthenaCheckWorkGroup(*context, config);
  const bool customer_bucket = workgroup.has_output_location && !workgroup.managed_results_enabled;
  const auto selection = SelectEngine(*context, config, workgroup, rediscovery);
  const auto home = FederationCheckAthenaResultHome(workgroup.managed_results_enabled, workgroup.has_output_location,
                                                    config.workgroup);
  if (!home.ok && !rediscovery) {
    throw FederationError<InvalidInputException>(FederationOperation::ATTACH, home.error);
  }
  const auto& profile = AthenaProfileFor(selection.engine);

  auto built = ListSchemas(catalog, *context, !rediscovery);
  auto& state = *built;
  if (!config.default_database.empty() && !rediscovery) {
    const auto listed = state.schemas.find(config.default_database);
    if (listed == state.schemas.end()) {
      throw FederationError<InvalidInputException>(FederationOperation::ATTACH,
                                                   "Database '%s' is not a database of data catalog '%s' in %s",
                                                   config.default_database, config.catalog, config.region);
    }
    const auto origin = state.schema_origins.find(listed->first);
    config_.query_context =
        origin == state.schema_origins.end()
            ? FederationAthenaQueryContext{config.catalog, listed->first}
            : FederationAthenaQueryContext{origin->second.remote_catalog, origin->second.remote_database};
    config_.default_database = listed->first;
  }
  catalog.GetOrCreateSchema(state, DEFAULT_SCHEMA);

  if (rediscovery) {
    config_.selected_engine->store(selection.selected);
    PublishWorkgroupChange(*context, workgroup, customer_bucket);
    return built;
  }
  profile_ = &profile;
  engine_ = selection.engine;
  config_.engine_version = selection.pinned;
  config_.selected_engine->store(selection.selected);
  config_.workgroup_engine->store(AthenaEngineVersionFor(workgroup.engine_version));
  customer_bucket_ = customer_bucket;
  reported_customer_bucket_.store(customer_bucket);
  FederationCatalog::SourceDeclarations declarations;
  declarations.dialect = FederationDialect::SOURCE;
  declarations.dialect_name = profile.dialect.name;
  catalog.DeclareSource(std::move(declarations));
  return built;
}

void AthenaRemoteSource::PublishWorkgroupChange(ClientContext& context, const FederationAthenaWorkGroupInfo& workgroup,
                                                bool customer_bucket) {
  const auto engine = AthenaEngineVersionFor(workgroup.engine_version);
  const auto was_engine = config_.workgroup_engine->exchange(engine);
  const bool was_customer_bucket = reported_customer_bucket_.exchange(customer_bucket);
  if (was_engine == engine && was_customer_bucket == customer_bucket) {
    return;
  }
  const auto selected = config_.selected_engine->load();
  FEDERATION_LOG(
      context,
      FederationMessage(FederationOperation::QUERY,
                        "workgroup '%s' now reports '%s' with %s. This catalog keeps the dialect and result route it "
                        "selected at ATTACH%s."),
      config_.workgroup, workgroup.engine_version, customer_bucket ? "an S3 output location" : "managed results",
      selected == AthenaEngineVersion::UNKNOWN
          ? string()
          : StringUtil::Format(" and names '%s' on its submissions while the workgroup runs the other engine",
                               AthenaEngineVersionName(selected)));
}

const AthenaProfile& AthenaRemoteSource::Profile() const {
  if (!profile_) {
    throw FederationError<InternalException>(FederationOperation::QUERY,
                                             "the engine was checked before the catalog selected an engine profile");
  }
  return *profile_;
}

string AthenaRemoteSource::FragmentRefusal(const QueryNode& node, const Identifier& catalog) const {
  return Profile().dialect.refusal(node, catalog);
}

string AthenaRemoteSource::ExpressionRefusal(const ParsedExpression& expression, const Identifier& catalog) const {
  return Profile().dialect.expression_refusal(expression, catalog);
}

string AthenaRemoteSource::RenderFragment(const QueryNode& node) const { return Profile().dialect.render(node); }

string AthenaRemoteSource::RenderStatement(const SQLStatement& statement) const {
  return Profile().dialect.render_statement(statement);
}

void AthenaRemoteSource::RegisterCatalogSchemas(FederationCatalog& catalog, FederationCatalog::DiscoveredState& state,
                                                const string& catalog_name, const vector<string>& databases,
                                                bool compound) {
  if (compound) {
    state.remote_catalogs.push_back(catalog_name);
  }
  for (const auto& database : databases) {
    const auto schema_name = compound ? FederationCatalog::CompoundSchemaName(catalog_name, database) : database;
    if (compound && state.schemas.find(schema_name) != state.schemas.end()) {
      throw FederationError<InvalidInputException>(
          FederationOperation::S3_TABLES,
          "data catalog '%s' would register schema '%s', which the default catalog already has. "
          "Leave this table bucket out of S3Tables or attach it on its own.",
          catalog_name, schema_name);
    }
    auto& schema = catalog.GetOrCreateSchema(state, schema_name);
    if (compound) {
      state.schema_origins[schema_name] = FederationSchemaOrigin{catalog_name, database};
    }
    schema.SetLazyLoader(
        [this, catalog_name, database, schema_name](ClientContext& load_context, FederationSchema& target) {
          LoadSchema(load_context, catalog_name, database, schema_name, target);
        },
        [this](ClientContext& load_context, const std::exception& ex) {
          return FederationAthenaMetadataFailureMatches(load_context, config_, ex);
        });
  }
}

static string SkippedRelationReason(bool is_view, const string& name, const string& database, const string& why,
                                    const string& remedy) {
  return StringUtil::Format(
      "%s \"%s\" in database \"%s\" was skipped when the schema loaded: %s. After %s, "
      "CALL athena_clear_cache() and run the statement again.",
      FederationRelationKind(is_view), name, database, why, remedy);
}

static const char* GlueColumnDeclarationLog(const FederationGlueColumn& column, bool engine_typed) {
  if (!column.mapped) {
    return "%s '%s.%s' declares column '%s' as '%s', a Glue type this catalog cannot type, so the "
           "column is declared and read as text";
  }
  if (engine_typed) {
    return "%s '%s.%s' declares column '%s' as '%s', a nested type whose string or timestamp node the "
           "Iceberg mirror also writes for uuid, time and timestamptz, so the engine's first read re-types it where "
           "the engine spells the type";
  }
  return column.ambiguous ? "%s '%s.%s' declares column '%s' as '%s', a list spelling the Iceberg "
                            "mirror writes for more than one engine type, which only an Iceberg table read can type, "
                            "so the column is declared and read as text"
                          : nullptr;
}

static bool DeclareGlueColumns(ClientContext& context, FederationSchema& schema, const string& database,
                               const FederationGlueTable& table, bool is_view, bool iceberg,
                               vector<FederationColumnInfo>& column_infos, vector<ColumnDefinition>& col_defs) {
  const auto kind = FederationRelationKind(is_view);
  case_insensitive_set_t seen_columns;
  for (const auto& column : table.columns) {
    const auto seen = seen_columns.insert(column.name);
    if (!seen.second) {
      FEDERATION_LOG(context,
                     FederationMessage(FederationOperation::ATTACH,
                                       "%s '%s.%s' declares column '%s' more than once, so the %s is skipped"),
                     kind, database, table.name, *seen.first, kind);
      vector<string> notes;
      if (*seen.first != column.name) {
        notes.push_back("also spelled \"" + column.name + "\"");
      }
      if (column.partition_key) {
        notes.push_back("\"" + column.name + "\" is also a partition key");
      }
      const auto why = StringUtil::Format("it declares column \"%s\" more than once%s", *seen.first,
                                          notes.empty() ? string() : " (" + StringUtil::Join(notes, "; ") + ")");
      schema.RefuseName(table.name, SkippedRelationReason(is_view, table.name, database, why,
                                                          "the repeated column is renamed or removed"));
      return false;
    }
    const bool typed = column.mapped && (!column.ambiguous || iceberg);
    const bool engine_typed = typed && iceberg && column.type.IsNested() && IcebergMirrorSpellsAmbiguously(column.type);
    if (const auto* log = GlueColumnDeclarationLog(column, engine_typed)) {
      FEDERATION_LOG(context, FederationMessage(FederationOperation::ATTACH, log), kind, database, table.name,
                     column.name, column.glue_type);
    }
    const auto declared = AthenaDeclaredType(typed ? column.type : LogicalType::INVALID);
    column_infos.push_back(FederationColumnInfo{column.name, declared, !typed});
    col_defs.emplace_back(Identifier(column.name), declared);
  }
  return true;
}

static bool DatabaseDropped(ClientContext& context, const FederationAthenaConfig& config, const string& catalog,
                            const string& database, const std::exception& failure) {
  if (!FederationAnsweredWith(failure, ATHENA_METADATA_ERROR_STATUS, ATHENA_METADATA_ERROR_TYPE)) {
    return false;
  }
  vector<string> databases;
  try {
    databases = FederationAthenaListDatabases(context, config, catalog);
  } catch (std::exception& ex) {
    FederationRethrowFatal(ex);
    FEDERATION_LOG(
        context,
        FederationMessage(FederationOperation::ATTACH,
                          "database '%s' could not be listed and the databases of %s could not be read again: %s"),
        database, catalog, FederationNestedMessage(ex));
    return false;
  }
  return std::none_of(databases.begin(), databases.end(),
                      [&](const string& listed) { return StringUtil::CIEquals(listed, database); });
}

void AthenaRemoteSource::LoadSchema(ClientContext& context, const string& catalog_name, const string& database,
                                    const string& schema_name, FederationSchema& schema) {
  vector<FederationGlueTable> tables;
  try {
    tables = FederationAthenaListTableMetadata(context, config_, catalog_name, database);
  } catch (std::exception& ex) {
    FederationRethrowUnless(ex, ExceptionType::IO);
    if (!DatabaseDropped(context, config_, catalog_name, database, ex)) {
      throw;
    }
    FEDERATION_LOG(
        context,
        FederationMessage(FederationOperation::ATTACH,
                          "database '%s' is no longer listed by %s, so namespace %s is left out of this catalog "
                          "until it is listed again (CALL athena_clear_cache() re-reads the listing): %s"),
        database, catalog_name, schema_name, FederationNestedMessage(ex));
    schema.MarkVanished();
    return;
  }
  case_insensitive_set_t conflicting;
  case_insensitive_set_t reserved_names;
  {
    case_insensitive_map_t<idx_t> first_rows;
    for (idx_t i = 0; i < tables.size(); i++) {
      reserved_names.insert(tables[i].name);
      auto found = first_rows.find(tables[i].name);
      if (found == first_rows.end()) {
        first_rows[tables[i].name] = i;
        continue;
      }
      const auto& first = tables[found->second].columns;
      const auto& repeat = tables[i].columns;
      const bool same_shape = std::equal(
          first.begin(), first.end(), repeat.begin(), repeat.end(),
          [](const FederationGlueColumn& a, const FederationGlueColumn& b) {
            return StringUtil::CIEquals(a.name, b.name) && a.mapped == b.mapped && a.ambiguous == b.ambiguous &&
                   (a.mapped ? a.type == b.type : StringUtil::CIEquals(a.glue_type, b.glue_type));
          });
      const auto& listed_name = tables[found->second].name;
      if (!same_shape && conflicting.insert(listed_name).second) {
        FEDERATION_LOG(
            context,
            FederationMessage(FederationOperation::ATTACH,
                              "database '%s' lists '%s' more than once with disagreeing columns, so every row "
                              "of that name is skipped"),
            database, listed_name);
        schema.RefuseName(listed_name,
                          SkippedRelationReason(false, listed_name, database,
                                                "the database listed that name more than once with disagreeing columns",
                                                "the duplicate is removed"));
      }
    }
  }
  for (const auto& table : tables) {
    if (conflicting.count(table.name)) {
      continue;
    }
    vector<FederationColumnInfo> column_infos;
    vector<ColumnDefinition> col_defs;
    const bool is_view = StringUtil::CIEquals(table.table_type, "VIRTUAL_VIEW");
    const bool iceberg = table.iceberg && !is_view;
    if (!DeclareGlueColumns(context, schema, database, table, is_view, iceberg, column_infos, col_defs)) {
      continue;
    }
    if (col_defs.empty()) {
      FEDERATION_LOG(
          context,
          FederationMessage(FederationOperation::ATTACH,
                            "%s '%s.%s' lists no columns, so they are read from the engine when it is first used%s"),
          FederationRelationKind(is_view), database, table.name,
          iceberg ? "; Athena's ALTER TABLE SET TBLPROPERTIES or an Iceberg SDK 0.13+ write fills them in" : "");
    }
    FederationTableInfo declared{table.name, std::move(column_infos), schema_name, table.row_count, is_view, iceberg};
    const bool registered =
        RegisterRelation(schema, table.name, is_view, std::move(col_defs), reserved_names, std::move(declared));
    if (registered && !is_view) {
      if (const auto carried = schema.Carried(table.name)) {
        schema.FindTable(table.name)->AdoptCarried(context, *carried);
      }
    }
    if (!registered) {
      FEDERATION_LOG(context,
                     FederationMessage(FederationOperation::ATTACH,
                                       "database '%s' lists '%s' more than once, so the first is kept"),
                     database, table.name);
    }
  }
}

}
