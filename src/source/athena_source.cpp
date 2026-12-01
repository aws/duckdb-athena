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
#include "engine/metadata_cache.hpp"
#include "engine/scan.hpp"
#include "settings/settings.hpp"
#include "source/result_source.hpp"
#include "source/type_registry.hpp"
#include "transport/arrow_ipc/arrow_result.hpp"
#include "transport/arrow_ipc/arrow_type_recovery.hpp"
#include "transport/arrow_ipc/stream_result.hpp"
#include "transport/service_error.hpp"

namespace duckdb {

struct AthenaEngineSelection {
  AthenaEngineVersion engine;
  string pinned;
  AthenaEngineVersion selected = AthenaEngineVersion::UNKNOWN;
};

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

[[noreturn]] void RefuseListing(ClientContext& context, const FederationAthenaConfig& config,
                                const FederationAthenaListingFailure& failure, bool attaching) {
  const string detail =
      "Athena in " + config.region + " could not read the databases of data catalog '" + config.catalog + "': ";
  if (!attaching) {
    throw FederationError<InvalidInputException>(FederationOperation::NONE, failure.info, detail + failure.why);
  }
  throw FederationError<InvalidInputException>(
      FederationOperation::ATTACH, failure.info,
      detail + FederationFollowedBy(failure.why, DescribeAvailableCatalogs(context, config)));
}

bool RegisterGlueTable(FederationSchema& schema, const string& name, vector<ColumnDefinition> col_defs,
                       FederationTableInfo declared) {
  CreateTableInfo table_info;
  table_info.columns = ColumnList(std::move(col_defs));
  return schema.RegisterTable(name, table_info, std::move(declared));
}

bool RegisterGlueView(FederationSchema& schema, const string& name, vector<ColumnDefinition> col_defs,
                      const case_insensitive_set_t& reserved_names, FederationTableInfo declared) {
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

AthenaEngineSelection SelectEngine(const FederationAthenaConfig& config,
                                   const FederationAthenaWorkGroupInfo& workgroup) {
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
    }
    return selection;
  }
  if (requested != AthenaEngineVersion::UNKNOWN && requested != reported) {
    RefuseEngineOptionMismatch(config, workgroup);
  }
  return selection;
}

}

AthenaRemoteSource::AthenaRemoteSource(const string& endpoint, optional_ptr<ClientContext> context,
                                       optional_ptr<const unordered_map<string, Value>> options)
    : AthenaRemoteSource(endpoint, FederationAthenaResolveConfig(context, endpoint, options)) {
  lazy_listing_ = config_.s3tables == FederationAthenaS3Tables::NONE &&
                  FederationBoolSetting(context, FederationSettingName::LAZY_SCHEMA_LISTING, true);
  single_table_lookup_ = FederationBoolSetting(context, FederationSettingName::SINGLE_TABLE_LOOKUP, true);
}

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
  AthenaStatementRequest request{sql};
  request.rediscover = is_ddl ? catalog_name : string();
  request.result = result;
  request.ddl_table = ddl_table;
  return ResultSource(&context)->ShipStatement(context, std::move(request));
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
        FederationSettingName::ENGINE_VERSION, ATHENA_ENGINE_VERSION_3, ATHENA_ENGINE_DUCKDB, ATHENA_ENGINE_DUCKDB,
        config_.workgroup, FederationAthenaResetSettingAdvice());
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

unique_ptr<FederationStreamResult> AthenaRemoteSource::MakeStreamResult(const FedFragmentRequest& request) {
  return ResultSource(&request.context)->MakeStreamResult(request, FederationAthenaMetadataQuery(request.fragment_sql));
}

unique_ptr<TableRef> AthenaRemoteSource::ExecuteFragment(FedFragmentRequest& request) {
  return ResultSource(&request.context)->ExecuteFragment(request);
}

unique_ptr<TableRef> AthenaRemoteSource::RunStatement(ClientContext& context, const string& sql,
                                                      FederationStatementResult result, const string& clear) const {
  AthenaStatementRequest request{sql};
  request.result = result;
  request.clear = clear;
  return ResultSource(&context)->ShipStatement(context, std::move(request));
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
                          [](FederationCatalog&, const string& endpoint, optional_ptr<ClientContext> context,
                             optional_ptr<const unordered_map<string, Value>> options) -> unique_ptr<FedRemoteSource> {
                            return make_uniq<AthenaRemoteSource>(endpoint, context, options);
                          });
}

bool AthenaRemoteSource::ResolveSchema(FederationCatalog& catalog, ClientContext& context, const string& schema_name,
                                       FederationCatalog::DiscoveredState& into) {
  const auto compound = catalog.InferredSchemaOrigin(schema_name, false);
  const auto& remote_catalog = compound ? compound->remote_catalog : config_.catalog;
  auto found = ReadDatabase(context, remote_catalog, compound ? compound->remote_database : schema_name,
                            FederationMetadataCache::Of(context, catalog));
  if (!found) {
    return false;
  }
  RegisterCatalogSchemas(context, catalog, into, remote_catalog,
                         {static_cast<const FederationCachedDatabase&>(*found).name}, compound.has_value());
  return true;
}

bool AthenaRemoteSource::RefusesListing(const std::exception& ex) const { return FederationAthenaRefusesListing(ex); }

bool AthenaRemoteSource::ProvisionalSchema(FederationCatalog& catalog, ClientContext& context,
                                           const string& schema_name, FederationCatalog::DiscoveredState& into) {
  if (!lazy_listing_ || !single_table_lookup_) {
    return false;
  }
  RegisterCatalogSchemas(context, catalog, into, config_.catalog, {StringUtil::Lower(schema_name)}, false);
  return true;
}

shared_ptr<const FederationCatalog::DiscoveredState> AthenaRemoteSource::ListAll(FederationCatalog& catalog,
                                                                                 ClientContext& context) {
  auto built = ListSchemas(catalog, context, false, true);
  catalog.GetOrCreateSchema(*built, DEFAULT_SCHEMA);
  return built;
}

shared_ptr<FederationCatalog::DiscoveredState> AthenaRemoteSource::ListSchemas(FederationCatalog& catalog,
                                                                               ClientContext& context, bool attaching,
                                                                               bool full) {
  auto built = make_shared_ptr<FederationCatalog::DiscoveredState>();
  auto& state = *built;
  const auto& config = config_;
  if (!full && lazy_listing_) {
    ListDefaultDatabase(context, catalog, state);
    return built;
  }
  vector<string> databases;
  FederationAthenaListingFailure failure;
  if (!FederationAthenaTryListDatabases(context, config, config.catalog, databases, failure)) {
    RefuseListing(context, config, failure, attaching);
  }

  const auto extra = ResolveExtraBuckets(context, config);

  RegisterCatalogSchemas(context, catalog, state, config.catalog, databases, false);
  RegisterExtraBuckets(context, catalog, state, extra, attaching);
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
  const auto workgroup = FederationAthenaCheckWorkGroup(*context, config_);
  const bool customer_bucket = workgroup.has_output_location && !workgroup.managed_results_enabled;
  const auto selection = SelectEngine(config_, workgroup);
  if (profile_) {
    return Rediscover(catalog, *context, workgroup, selection, customer_bucket);
  }
  return Attach(catalog, *context, workgroup, selection, customer_bucket);
}

shared_ptr<const FederationCatalog::DiscoveredState> AthenaRemoteSource::Rediscover(
    FederationCatalog& catalog, ClientContext& context, const FederationAthenaWorkGroupInfo& workgroup,
    const AthenaEngineSelection& selection, bool customer_bucket) {
  auto built = Relist(catalog, context);
  config_.selected_engine->store(selection.selected);
  PublishWorkgroupChange(context, workgroup, customer_bucket);
  return built;
}

void AthenaRemoteSource::SelectDefaultDatabase(const FederationCatalog::DiscoveredState& state) {
  const auto listed = state.schemas.find(config_.default_database);
  if (listed == state.schemas.end()) {
    throw FederationError<InvalidInputException>(FederationOperation::ATTACH,
                                                 "Database '%s' is not a database of data catalog '%s' in %s",
                                                 config_.default_database, config_.catalog, config_.region);
  }
  const auto origin = state.schema_origins.find(listed->first);
  config_.query_context =
      origin == state.schema_origins.end()
          ? FederationAthenaQueryContext{config_.catalog, listed->first}
          : FederationAthenaQueryContext{origin->second.remote_catalog, origin->second.remote_database};
  config_.default_database = listed->first;
}

shared_ptr<const FederationCatalog::DiscoveredState> AthenaRemoteSource::Attach(
    FederationCatalog& catalog, ClientContext& context, const FederationAthenaWorkGroupInfo& workgroup,
    const AthenaEngineSelection& selection, bool customer_bucket) {
  if (selection.selected != AthenaEngineVersion::UNKNOWN) {
    FEDERATION_LOG(context,
                   FederationMessage(FederationOperation::ATTACH,
                                     "workgroup '%s' runs on '%s' and does not enforce its configuration, so this "
                                     "catalog selects '%s' on every statement it submits"),
                   config_.workgroup, workgroup.engine_version, ATHENA_ENGINE_DUCKDB);
  }
  const auto home = FederationCheckAthenaResultHome(workgroup.managed_results_enabled, workgroup.has_output_location,
                                                    config_.workgroup);
  if (!home.ok) {
    throw FederationError<InvalidInputException>(FederationOperation::ATTACH, home.error);
  }
  const auto& profile = AthenaProfileFor(selection.engine);
  auto built = ListSchemas(catalog, context, true);
  if (!config_.default_database.empty()) {
    SelectDefaultDatabase(*built);
  }
  catalog.GetOrCreateSchema(*built, DEFAULT_SCHEMA);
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

void AthenaRemoteSource::ListDefaultDatabase(ClientContext& context, FederationCatalog& catalog,
                                             FederationCatalog::DiscoveredState& state) {
  state.complete = false;
  if (config_.default_database.empty()) {
    return;
  }
  string listed;
  if (FederationAthenaGetDatabase(context, config_, config_.catalog, config_.default_database, listed)) {
    RegisterCatalogSchemas(context, catalog, state, config_.catalog, {listed}, false);
  } else {
    catalog.ForgetDatabase(config_.default_database);
  }
}

void AthenaRemoteSource::RegisterExtraBuckets(ClientContext& context, FederationCatalog& catalog,
                                              FederationCatalog::DiscoveredState& state, const vector<string>& extra,
                                              bool attaching) {
  for (const auto& bucket : extra) {
    const auto extra_catalog = FederationAthenaS3TablesCatalog(bucket);
    vector<string> extra_databases;
    FederationAthenaListingFailure extra_failure;
    if (!FederationAthenaTryListDatabases(context, config_, extra_catalog, extra_databases, extra_failure)) {
      RefuseExtraCatalog(context, config_, bucket, extra_failure.why, attaching);
    }
    RefuseAmbiguousCompoundNames(extra_catalog, extra_databases);
    RegisterCatalogSchemas(context, catalog, state, extra_catalog, extra_databases, true);
  }
}

void AthenaRemoteSource::RegisterCatalogSchemas(ClientContext& context, FederationCatalog& catalog,
                                                FederationCatalog::DiscoveredState& state, const string& catalog_name,
                                                const vector<string>& databases, bool compound) {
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
    InstallLoaders(schema, catalog_name, database, schema_name);
  }
}

void AthenaRemoteSource::InstallLoaders(FederationSchema& schema, const string& catalog_name, const string& database,
                                        const string& schema_name) {
  schema.SetLazyLoader(
      [this, catalog_name, database, schema_name](ClientContext& load_context, FederationSchema& target) {
        LoadSchema(load_context, catalog_name, database, schema_name, target);
      },
      [this](ClientContext& load_context, const std::exception& ex) {
        return FederationAthenaMetadataFailureMatches(load_context, config_, ex);
      });
  schema.SetTableFetcher([this, catalog_name, database, schema_name](
                             ClientContext& fetch_context, FederationSchema& target, const string& table_name) {
    return FetchTable(fetch_context, catalog_name, database, schema_name, table_name, target);
  });
  if (!single_table_lookup_) {
    return;
  }
  schema.SetPartialLoaders(
      [this, catalog_name, database, schema_name](ClientContext& load_context, FederationSchema& target,
                                                  const string& table_name, optional_ptr<FederationMetadataCache> cache,
                                                  bool& asked) {
        return LoadOneTable(load_context, catalog_name, database, schema_name, table_name, cache, asked, target);
      },
      [this, catalog_name, database](ClientContext& load_context, FederationSchema&, FederationMetadataCache& cache) {
        LoadOnePage(load_context, catalog_name, database, cache);
      },
      [this, catalog_name, database, schema_name](ClientContext& load_context, FederationSchema& target,
                                                  optional_ptr<FederationMetadataCache> cache) {
        return RefreshSchema(load_context, catalog_name, database, schema_name, target, cache);
      });
}

static shared_ptr<const FederationCachedValue> CachedTable(FederationGlueTable table) {
  auto cached = make_shared_ptr<FederationCachedTable>();
  cached->table = std::move(table);
  return cached;
}

bool AthenaRemoteSource::LoadOneTable(ClientContext& context, const string& catalog_name, const string& database,
                                      const string& schema_name, const string& table_name,
                                      optional_ptr<FederationMetadataCache> cache, bool& asked,
                                      FederationSchema& schema) {
  if (!FederationNameFitsMetadataCall(table_name)) {
    return FetchTable(context, catalog_name, database, schema_name, table_name, schema);
  }
  auto fetch = [&]() -> shared_ptr<const FederationCachedValue> {
    asked = true;
    FederationGlueTable table;
    if (!FederationAthenaGetTableMetadata(context, config_, catalog_name, database, table_name, table)) {
      return nullptr;
    }
    return CachedTable(std::move(table));
  };
  auto value = cache ? cache->Get(TableCacheKey(catalog_name, database, table_name), fetch) : fetch();
  if (!value) {
    schema.Retire(table_name);
    if (!DatabaseExists(context, catalog_name, database, cache)) {
      schema.MarkVanished();
      if (cache) {
        cache->MarkListed(FederationCatalog::MissingDatabaseKey(schema_name));
      }
    }
    return false;
  }
  ReconcileTable(context, database, schema_name, static_cast<const FederationCachedTable&>(*value).table, schema);
  return true;
}

bool AthenaRemoteSource::DatabaseExists(ClientContext& context, const string& catalog_name, const string& database,
                                        optional_ptr<FederationMetadataCache> cache) {
  return ReadDatabase(context, catalog_name, database, cache) != nullptr;
}

void AthenaRemoteSource::LoadOnePage(ClientContext& context, const string& catalog_name, const string& database,
                                     FederationMetadataCache& cache) {
  bool more = false;
  for (const auto& table : FederationAthenaListTableMetadataPage(context, config_, catalog_name, database, more)) {
    if (FederationNameFitsMetadataCall(table.name)) {
      cache.Get(TableCacheKey(catalog_name, database, table.name), [&] { return CachedTable(table); });
    }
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

struct DeclaredGlueColumns {
  vector<FederationColumnInfo> infos;
  vector<ColumnDefinition> definitions;
  bool is_view;
  bool iceberg;
};

static optional<DeclaredGlueColumns> DeclareGlueColumns(ClientContext& context, FederationSchema& schema,
                                                        const string& database, const FederationGlueTable& table) {
  const bool is_view = StringUtil::CIEquals(table.table_type, "VIRTUAL_VIEW");
  const bool iceberg = table.iceberg && !is_view;
  const auto kind = FederationRelationKind(is_view);
  DeclaredGlueColumns declared{{}, {}, is_view, iceberg};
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
      return nullopt;
    }
    const bool typed = column.mapped && (!column.ambiguous || iceberg);
    const bool engine_typed = typed && iceberg && column.type.IsNested() && IcebergMirrorSpellsAmbiguously(column.type);
    if (const auto* log = GlueColumnDeclarationLog(column, engine_typed)) {
      FEDERATION_LOG(context, FederationMessage(FederationOperation::ATTACH, log), kind, database, table.name,
                     column.name, column.glue_type);
    }
    const auto type = AthenaDeclaredType(typed ? column.type : LogicalType::INVALID);
    declared.infos.push_back(FederationColumnInfo{column.name, type, !typed});
    declared.definitions.emplace_back(Identifier(column.name), type);
  }
  return declared;
}

static bool DatabaseDropped(ClientContext& context, const FederationAthenaConfig& config, const string& catalog,
                            const string& database, const std::exception& failure) {
  if (!FederationAnsweredWith(failure, ATHENA_BAD_REQUEST_STATUS, ATHENA_METADATA_ERROR_TYPE)) {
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
        database, catalog, FederationLogFailure(ex));
    return false;
  }
  return std::none_of(databases.begin(), databases.end(),
                      [&](const string& listed) { return StringUtil::CIEquals(listed, database); });
}

static bool SameGlueShape(const FederationGlueColumn& a, const FederationGlueColumn& b) {
  return StringUtil::CIEquals(a.name, b.name) && a.mapped == b.mapped && a.ambiguous == b.ambiguous &&
         (a.mapped ? a.type == b.type : StringUtil::CIEquals(a.glue_type, b.glue_type));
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
        database, catalog_name, schema_name, FederationLogFailure(ex));
    schema.MarkVanished();
    return;
  }
  case_insensitive_set_t reserved_names;
  for (const auto& table : tables) {
    reserved_names.insert(table.name);
  }
  const auto conflicting = RefuseCollidingNames(context, database, tables, schema);
  for (const auto& table : tables) {
    if (conflicting.count(table.name) || (schema.ReadPartially() && schema.HasEntry(table.name))) {
      continue;
    }
    RegisterListedTable(context, database, schema_name, table, reserved_names, schema);
  }
}

case_insensitive_set_t AthenaRemoteSource::RefuseCollidingNames(ClientContext& context, const string& database,
                                                                const vector<FederationGlueTable>& tables,
                                                                FederationSchema& schema) {
  case_insensitive_set_t conflicting;
  case_insensitive_map_t<idx_t> first_rows;
  for (idx_t i = 0; i < tables.size(); i++) {
    auto found = first_rows.find(tables[i].name);
    if (found == first_rows.end()) {
      first_rows[tables[i].name] = i;
      continue;
    }
    const auto& first = tables[found->second].columns;
    const auto& repeat = tables[i].columns;
    const auto& listed_name = tables[found->second].name;
    if (std::equal(first.begin(), first.end(), repeat.begin(), repeat.end(), SameGlueShape) ||
        !conflicting.insert(listed_name).second) {
      continue;
    }
    FEDERATION_LOG(context,
                   FederationMessage(FederationOperation::ATTACH,
                                     "database '%s' lists '%s' more than once with disagreeing columns, so every row "
                                     "of that name is skipped"),
                   database, listed_name);
    schema.Retire(listed_name);
    schema.RefuseName(listed_name,
                      SkippedRelationReason(false, listed_name, database,
                                            "the database listed that name more than once with disagreeing columns",
                                            "the duplicate is removed"));
  }
  return conflicting;
}

string AthenaRemoteSource::TableCacheKey(const string& catalog_name, const string& database, const string& table_name) {
  return "table\n" + catalog_name + "\n" + database + "\n" + table_name;
}

string AthenaRemoteSource::DatabaseCacheKey(const string& catalog_name, const string& database) {
  return "database\n" + catalog_name + "\n" + database;
}

shared_ptr<const FederationCachedValue> AthenaRemoteSource::ReadDatabase(ClientContext& context,
                                                                         const string& catalog_name,
                                                                         const string& database,
                                                                         optional_ptr<FederationMetadataCache> cache) {
  auto fetch = [&]() -> shared_ptr<const FederationCachedValue> {
    auto found = make_shared_ptr<FederationCachedDatabase>();
    if (!FederationAthenaGetDatabase(context, config_, catalog_name, database, found->name)) {
      return nullptr;
    }
    return found;
  };
  return cache ? cache->Get(DatabaseCacheKey(catalog_name, database), fetch) : fetch();
}

string AthenaRemoteSource::TableFingerprint(const FederationGlueTable& table) {
  string fingerprint = table.table_type + "|" + (table.iceberg ? "iceberg" : "");
  for (const auto& column : table.columns) {
    fingerprint += "|" + column.name + ":" + column.glue_type + (column.partition_key ? ":p" : "");
  }
  return fingerprint;
}

void AthenaRemoteSource::ReconcileTable(ClientContext& context, const string& database, const string& schema_name,
                                        const FederationGlueTable& table, FederationSchema& schema) {
  auto fingerprint = TableFingerprint(table);
  const bool held = schema.HasEntry(table.name);
  if (held && schema.Fingerprint(table.name) == fingerprint) {
    schema.SetRowCount(table.name, table.row_count);
    return;
  }
  schema.Retire(table.name);
  RegisterListedTable(context, database, schema_name, table, schema.EntryNames(), schema);
  if (!schema.HasEntry(table.name)) {
    return;
  }
  schema.SetFingerprint(table.name, std::move(fingerprint));
  if (held) {
    schema.catalog.Cast<FederationCatalog>().ForgetDescribedSource(context);
  }
}

bool AthenaRemoteSource::RefreshSchema(ClientContext& context, const string& catalog_name, const string& database,
                                       const string& schema_name, FederationSchema& schema,
                                       optional_ptr<FederationMetadataCache> cache) {
  vector<FederationGlueTable> tables;
  try {
    tables = FederationAthenaListTableMetadata(context, config_, catalog_name, database);
  } catch (const IOException& ex) {
    if (DatabaseDropped(context, config_, catalog_name, database, ex)) {
      schema.MarkVanished();
      return true;
    }
    if (FederationAthenaIsAccessDenied(ex)) {
      FEDERATION_LOG(context,
                     FederationMessage(FederationOperation::NONE,
                                       "could not list the tables of %s, so the tables already read are kept: %s"),
                     database, FederationLogFailure(ex));
      return false;
    }
    throw;
  }
  const auto conflicting = RefuseCollidingNames(context, database, tables, schema);
  case_insensitive_set_t listed;
  for (const auto& table : tables) {
    if (!listed.insert(table.name).second || conflicting.count(table.name)) {
      continue;
    }
    const auto held =
        cache ? cache->Get(TableCacheKey(catalog_name, database, table.name), [&] { return CachedTable(table); })
              : CachedTable(table);
    if (!held) {
      continue;
    }
    ReconcileTable(context, database, schema_name, static_cast<const FederationCachedTable&>(*held).table, schema);
  }
  for (const auto& name : schema.EntryNames()) {
    if (!listed.count(name) && !FederationSchema::IsViewBackingName(name)) {
      schema.Retire(name);
    }
  }
  return true;
}

static bool FindListedTable(ClientContext& context, const FederationAthenaConfig& config, const string& catalog_name,
                            const string& database, const string& table_name, FederationSchema& schema,
                            vector<FederationGlueTable>& listed, FederationGlueTable& table) {
  try {
    listed = FederationAthenaListTableMetadata(context, config, catalog_name, database);
  } catch (std::exception& ex) {
    FederationRethrowUnless(ex, ExceptionType::IO);
    if (DatabaseDropped(context, config, catalog_name, database, ex)) {
      schema.MarkVanished();
      return false;
    }
    throw;
  }
  for (const auto& candidate : listed) {
    if (StringUtil::CIEquals(candidate.name, table_name)) {
      table = candidate;
      return true;
    }
  }
  return false;
}

bool AthenaRemoteSource::FetchTable(ClientContext& context, const string& catalog_name, const string& database,
                                    const string& schema_name, const string& table_name, FederationSchema& schema) {
  if (FederationNameFitsMetadataCall(table_name)) {
    bool asked = false;
    LoadOneTable(context, catalog_name, database, schema_name, table_name,
                 FederationMetadataCache::Of(context, schema.catalog).get(), asked, schema);
    return schema.HasEntry(table_name);
  }
  auto fetch = [&]() -> shared_ptr<const FederationCachedValue> {
    vector<FederationGlueTable> listed;
    FederationGlueTable table;
    if (!FindListedTable(context, config_, catalog_name, database, table_name, schema, listed, table) ||
        RefuseCollidingNames(context, database, listed, schema).count(table.name)) {
      return nullptr;
    }
    return CachedTable(std::move(table));
  };
  auto cache = FederationMetadataCache::Of(context, schema.catalog);
  const auto value = cache ? cache->Get(TableCacheKey(catalog_name, database, table_name), fetch) : fetch();
  if (!value) {
    if (schema.HasEntry(table_name)) {
      schema.Retire(table_name);
    }
    return false;
  }
  ReconcileTable(context, database, schema_name, static_cast<const FederationCachedTable&>(*value).table, schema);
  return schema.HasEntry(table_name);
}

void AthenaRemoteSource::RegisterListedTable(ClientContext& context, const string& database, const string& schema_name,
                                             const FederationGlueTable& table,
                                             const case_insensitive_set_t& reserved_names, FederationSchema& schema) {
  auto declared_columns = DeclareGlueColumns(context, schema, database, table);
  if (!declared_columns) {
    return;
  }
  const bool is_view = declared_columns->is_view;
  const bool iceberg = declared_columns->iceberg;
  if (declared_columns->definitions.empty()) {
    FEDERATION_LOG(
        context,
        FederationMessage(FederationOperation::ATTACH,
                          "%s '%s.%s' lists no columns, so they are read from the engine when it is first used%s"),
        FederationRelationKind(is_view), database, table.name,
        iceberg ? "; Athena's ALTER TABLE SET TBLPROPERTIES or an Iceberg SDK 0.13+ write fills them in" : "");
  }
  FederationTableInfo declared{table.name, std::move(declared_columns->infos), schema_name, table.row_count, is_view,
                               iceberg};
  const bool registered =
      is_view ? RegisterGlueView(schema, table.name, std::move(declared_columns->definitions), reserved_names,
                                 std::move(declared))
              : RegisterGlueTable(schema, table.name, std::move(declared_columns->definitions), std::move(declared));
  if (registered && !is_view) {
    if (const auto carried = schema.Carried(table.name)) {
      schema.FindTable(table.name)->AdoptCarried(context, *carried);
    }
  }
  if (!registered) {
    FEDERATION_LOG(
        context,
        FederationMessage(FederationOperation::ATTACH, "database '%s' lists '%s' more than once, so the first is kept"),
        database, table.name);
  }
}

}
