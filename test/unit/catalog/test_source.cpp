// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "test_source.hpp"

#include <atomic>
#include <stdexcept>

#include "duckdb/common/string_util.hpp"
#include "duckdb/parser/constraints/not_null_constraint.hpp"
#include "engine/engine_compat.hpp"
#include "source/row_scan.hpp"

using namespace duckdb;

namespace fedtest {

TestWorld *&CurrentWorld() {
  static TestWorld *world = nullptr;
  return world;
}

std::atomic<bool> &CatchAllEnabled() {
  static std::atomic<bool> enabled{false};
  return enabled;
}

namespace {

constexpr const char *STREAM_URL = "https://fedtest.invalid/stream";
constexpr const char *SQL_HEADER = "X-Fedtest-Sql";
constexpr const char *TXN_HEADER = "X-Fedtest-Txn";

TestWorld &World() {
  auto *world = CurrentWorld();
  if (!world) {
    throw std::runtime_error("fedtest source used with no TestWorld in scope");
  }
  return *world;
}

class TestStreamResult : public FederationStreamResult {
 public:
  TestStreamResult(ClientContext &context, string endpoint, string sql, idx_t queue_max_bytes, string transaction_id)
      : FederationStreamResult(context, std::move(endpoint), std::move(sql), queue_max_bytes, transaction_id),
        txn_(std::move(transaction_id)) {}

 protected:
  bool SupportsDeclaredSchema() const override { return World().declared_schema; }

  unique_ptr<FederationFragmentStream> OpenFragmentStream(bool schema_only, const string &sql) override {
    FederationSignedGetRequest request;
    request.url = STREAM_URL;
    request.headers.emplace_back(SQL_HEADER, sql);
    request.headers.emplace_back(TXN_HEADER, txn_);
    request.label = "the fedtest stream";
    request.params = fedtest::UnpinnedParams(*context_, request.url);
    return make_uniq<FederationFragmentStream>(*context_, std::move(request), queue_max_bytes_, DecodeThreads(),
                                               DecodeBudgetBytes(), schema_only);
  }

 private:
  string txn_;
};

class TestCountCursor final : public AthenaRowCursor {
 public:
  TestCountCursor(int64_t count, bool answers) : count_(count), served_(!answers) {}

  bool Next(ClientContext &, vector<AthenaRowCell> &row) override {
    if (served_) {
      return false;
    }
    served_ = true;
    row = {AthenaRowCell{std::to_string(count_)}};
    return true;
  }

 private:
  const int64_t count_;
  bool served_;
};

int64_t RunShipped(const string &sql, bool is_ddl) {
  auto &world = World();
  {
    std::lock_guard<std::mutex> guard(world.lock);
    world.shipped.push_back(ShippedStatement{sql, is_ddl});
  }
  std::lock_guard<std::mutex> guard(world.remote_lock);
  auto result = world.remote_con->Query(sql);
  if (result->HasError()) {
    throw IOException("fedtest source refused: %s", result->GetError());
  }
  if (result->RowCount() > 0 && result->ColumnCount() > 0) {
    return ValueAt(*result, 0, 0).GetValue<int64_t>();
  }
  return 0;
}

class TestRemoteSource : public FedRemoteSource {
 public:
  explicit TestRemoteSource(string endpoint) : FedRemoteSource(std::move(endpoint)) {}

  string Kind() const override { return World().kind; }
  string CatalogTypeName() const override { return World().catalog_type; }

  shared_ptr<const FederationCatalog::DiscoveredState> Discover(FederationCatalog &catalog,
                                                                optional_ptr<ClientContext> context) override {
    auto &world = World();
    {
      std::lock_guard<std::mutex> guard(world.lock);
      world.discover_calls++;
    }
    if (!world.discover_error.empty()) {
      throw IOException("%s", world.discover_error);
    }
    auto state = make_shared_ptr<FederationCatalog::DiscoveredState>();
    if (world.discover) {
      world.discover(catalog, *state, context);
    }
    if (state->schemas.empty()) {
      catalog.GetOrCreateSchema(*state, DEFAULT_SCHEMA);
    }
    return state;
  }

  string DefaultSchema() const override { return World().default_schema; }
  string PlainSchemaCatalog() const override { return World().plain_schema_catalog; }
  bool RecoversDeclaredTypes() const override { return World().recovers_declared_types; }
  string FragmentRefusal(const QueryNode &node, const Identifier &) const override {
    auto &world = World();
    return world.fragment_refusal ? world.fragment_refusal(node) : string();
  }
  string ExpressionRefusal(const ParsedExpression &expression, const Identifier &) const override {
    auto &world = World();
    return world.expression_refusal ? world.expression_refusal(expression) : string();
  }

  unique_ptr<TableRef> ShipStatement(ClientContext &context, const string &catalog_name, const string &sql, bool is_ddl,
                                     FederationStatementResult result_shape,
                                     const FederationDdlTable &) const override {
    if (World().use_base_ship) {
      return FedRemoteSource::ShipStatement(context, catalog_name, sql, is_ddl, result_shape);
    }
    AthenaRowScanRequest request;
    request.columns = {result_shape == FederationStatementResult::EMPTY_SUCCESS
                           ? AthenaRowColumn{FEDERATION_WRITE_SUCCESS_COLUMN, LogicalType::BOOLEAN}
                           : AthenaRowColumn{FEDERATION_WRITE_COUNT_COLUMN, LogicalType::BIGINT}};
    const bool answers_count = result_shape == FederationStatementResult::COUNT;
    request.open = [sql, is_ddl, answers_count](ClientContext &, const vector<idx_t> &,
                                                const FederationScanNarrowing &) -> unique_ptr<AthenaRowCursor> {
      return make_uniq<TestCountCursor>(RunShipped(sql, is_ddl), answers_count);
    };
    return MakeAthenaRowScanRef(context, std::move(request));
  }

  FederationExecuteOutcome ExecuteStatement(optional_ptr<ClientContext> context, const string &sql,
                                            const string &transaction_id) const override {
    auto &world = World();
    {
      std::lock_guard<std::mutex> guard(world.lock);
      world.statements.push_back(SentStatement{sql, transaction_id, context != nullptr});
    }
    if (world.use_base_execute) {
      return FedRemoteSource::ExecuteStatement(context, sql, transaction_id);
    }
    if (world.execute_throws) {
      throw IOException("fedtest: ExecuteStatement threw");
    }
    FederationExecuteOutcome outcome;
    outcome.error = world.execute_error;
    return outcome;
  }

  unique_ptr<TableRef> ExecuteFragment(FedFragmentRequest &request) override {
    auto &world = World();
    {
      SentFragment sent;
      sent.sql = request.fragment_sql;
      sent.transaction_id = request.transaction_id;
      sent.estimated_rows = request.estimated_rows;
      for (auto &entry : request.declared) {
        sent.declared.push_back(entry.first + ":" + entry.second.ToString());
      }
      std::lock_guard<std::mutex> guard(world.lock);
      world.fragments.push_back(std::move(sent));
    }
    if (!world.fragment_error.empty()) {
      throw IOException("%s", world.fragment_error);
    }
    return MakeArrowIpcStreamScanRef(request.context, MakeStreamResult(request), request.declared,
                                     request.estimated_rows);
  }

  unique_ptr<FederationStreamResult> MakeStreamResult(const FedFragmentRequest &request) override {
    return make_uniq<TestStreamResult>(request.context, endpoint_, request.fragment_sql, request.queue_max_bytes,
                                       request.transaction_id);
  }
};

unique_ptr<FedRemoteSource> MakeTestSourceTagged(const char *tag, const string &endpoint,
                                                 optional_ptr<ClientContext> context,
                                                 optional_ptr<const unordered_map<string, Value>> options) {
  auto &world = World();
  {
    std::lock_guard<std::mutex> guard(world.lock);
    world.factory_calls++;
    world.last_factory = tag;
    world.factory_saw_context = context != nullptr;
    world.factory_option_keys.clear();
    if (options) {
      for (auto &option : *options) {
        world.factory_option_keys.push_back(option.first);
      }
    }
  }
  return make_uniq<TestRemoteSource>(endpoint);
}

struct RegisterOnce {
  RegisterOnce() {
    FedRegisterRemoteSource(
        "fedtest_catchall", [](const string &) { return CatchAllEnabled().load(); },
        [](FederationCatalog &, const string &endpoint, optional_ptr<ClientContext> context,
           optional_ptr<const unordered_map<string, Value>> options) {
          return MakeTestSourceTagged("catchall", endpoint, context, options);
        });
    FedRegisterRemoteSource(
        "fedtest", [](const string &path) { return StringUtil::StartsWith(path, "fedtest://"); },
        [](FederationCatalog &, const string &endpoint, optional_ptr<ClientContext> context,
           optional_ptr<const unordered_map<string, Value>> options) {
          return MakeTestSourceTagged("fedtest", endpoint, context, options);
        });
  }
};
RegisterOnce register_once;

}

TestWorld::TestWorld() {
  remote_db = make_uniq<DuckDB>(nullptr);
  remote_con = make_uniq<Connection>(*remote_db);
  remote_con->Query("SET TimeZone = 'UTC'");
  CurrentWorld() = this;
}

TestWorld::~TestWorld() {
  if (CurrentWorld() == this) {
    CurrentWorld() = nullptr;
  }
}

void TestWorld::Install(FedTestDB &t) {
  t.http->SetHandler([this](const RecordedRequest &request) {
    if (request.url.find("fedtest.invalid") == string::npos) {
      return FakeResponse::Error(404, "NotFound", "fedtest: unexpected request " + request.url);
    }
    const auto sql = request.Header(SQL_HEADER);
    {
      std::lock_guard<std::mutex> guard(lock);
      stream_sql.push_back(sql);
      stream_txn.push_back(request.Header(TXN_HEADER));
    }
    FakeResponse response;
    try {
      response.body = stream_override ? stream_override(sql) : RemoteIpc(sql);
    } catch (duckdb::Exception &) {
      throw;
    } catch (std::runtime_error &ex) {
      return FakeResponse::Error(400, "QueryFailed", ex.what());
    }
    response.headers.emplace_back("Content-Length", std::to_string(response.body.size()));
    return response;
  });
}

void TestWorld::Remote(const string &sql) { RemoteRows(sql); }

string TestWorld::RemoteIpc(const string &sql) {
  std::lock_guard<std::mutex> guard(remote_lock);
  return ArrowIpcFromQuery(*remote_con, sql);
}

string TestWorld::RemoteRows(const string &sql) {
  std::lock_guard<std::mutex> guard(remote_lock);
  auto result = remote_con->Query(sql);
  if (result->HasError()) {
    throw std::runtime_error("remote query failed: " + sql + "\n  " + result->GetError());
  }
  return Joined(RenderRows(*result));
}

duckdb::vector<SentFragment> TestWorld::Fragments() const {
  std::lock_guard<std::mutex> guard(lock);
  return fragments;
}
duckdb::vector<SentStatement> TestWorld::Statements() const {
  std::lock_guard<std::mutex> guard(lock);
  return statements;
}
duckdb::vector<ShippedStatement> TestWorld::Shipped() const {
  std::lock_guard<std::mutex> guard(lock);
  return shipped;
}
duckdb::vector<string> TestWorld::StreamSql() const {
  std::lock_guard<std::mutex> guard(lock);
  return stream_sql;
}
string TestWorld::LastFragmentSql() const {
  std::lock_guard<std::mutex> guard(lock);
  return fragments.empty() ? string() : fragments.back().sql;
}

void AddTable(FederationCatalog &catalog, FederationCatalog::DiscoveredState &state, const TableSpec &spec) {
  const string schema_name = spec.ns.empty() ? string(DEFAULT_SCHEMA) : spec.ns;
  auto &schema = catalog.GetOrCreateSchema(state, schema_name);
  auto columns = FederationBuiltinParser().ParseColumnList(spec.columns);
  if (spec.bound) {
    for (idx_t i = 0; i < columns.LogicalColumnCount(); i++) {
      auto &column = columns.GetColumnMutable(LogicalIndex(i));
      column.SetType(UnboundType::TryDefaultBind(column.Type()));
    }
  }
  FederationTableInfo info;
  info.name = spec.name;
  info.declared_namespace = spec.ns;
  info.row_count = spec.row_count;
  info.iceberg = spec.iceberg;
  for (auto &column : columns.Logical()) {
    info.columns.push_back(FederationColumnInfo{column.Name().GetIdentifierName(), column.Type()});
    if (column.Type().ToString().find("TIME WITH TIME ZONE") != string::npos ||
        StringUtil::Contains(StringUtil::Upper(column.Type().ToString()), "TIMETZ")) {
      state.text_form_columns.insert(column.Name().GetIdentifierName());
    }
  }
  CreateTableInfo create;
  create.columns = columns.Copy();
  if (!spec.primary_key.empty()) {
    duckdb::vector<Identifier> keys;
    for (auto &key : spec.primary_key) {
      keys.emplace_back(key);
    }
    create.constraints.push_back(make_uniq<UniqueConstraint>(std::move(keys), true));
  }
  if (spec.not_null_index >= 0) {
    create.constraints.push_back(make_uniq<NotNullConstraint>(LogicalIndex(spec.not_null_index)));
  }
  if (spec.unique_index >= 0) {
    create.constraints.push_back(make_uniq<UniqueConstraint>(LogicalIndex(spec.unique_index), false));
  }
  Check(schema.RegisterTable(spec.name, create, info), "fixture registers table " + spec.name + " once");
}

void ExtendDiscover(TestWorld &world,
                    std::function<void(FederationCatalog &, FederationCatalog::DiscoveredState &)> extra) {
  auto previous = world.discover;
  world.discover = [previous, extra](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                                     optional_ptr<ClientContext> context) {
    if (previous) {
      previous(catalog, state, context);
    }
    extra(catalog, state);
  };
}

void AddView(FederationCatalog &catalog, FederationCatalog::DiscoveredState &state, const string &ns,
             const string &name, const string &columns_sql, const string &definition, bool declare) {
  const string schema_name = ns.empty() ? string(DEFAULT_SCHEMA) : ns;
  auto &schema = catalog.GetOrCreateSchema(state, schema_name);
  auto columns = FederationBuiltinParser().ParseColumnList(columns_sql);
  FederationTableInfo info;
  info.name = name;
  info.declared_namespace = ns;
  info.is_view = true;
  CreateViewInfo view;
  duckdb::vector<ColumnDefinition> definitions;
  for (auto &column : columns.Logical()) {
    info.columns.push_back(FederationColumnInfo{column.Name().GetIdentifierName(), column.Type()});
    view.types.push_back(column.Type());
    view.names.push_back(column.Name());
    view.aliases.push_back(column.Name());
    definitions.push_back(column.Copy());
  }
  view.sql = definition;
  Check(schema.RegisterView(name, view, std::move(definitions), {},
                            declare ? optional<FederationTableInfo>(info) : optional<FederationTableInfo>()),
        "fixture registers view " + name + " once");
}

void AddType(FederationCatalog &catalog, FederationCatalog::DiscoveredState &state, const string &ns,
             const string &name, const LogicalType &type) {
  const string schema_name = ns.empty() ? string(DEFAULT_SCHEMA) : ns;
  auto &schema = catalog.GetOrCreateSchema(state, schema_name);
  CreateTypeInfo info(name, type);
  Check(schema.RegisterType(name, info), "fixture registers type " + name + " once");
}

void AttachTest(FedTestDB &t, const string &name, const string &path, const string &extra) {
  t.Query("ATTACH 'fedtest://" + path + "' AS " + name + " (TYPE athena" + extra + ")");
}

FederationCatalog &GetFedCatalog(ClientContext &context, const string &name) {
  return Catalog::GetCatalog(context, Identifier(name)).Cast<FederationCatalog>();
}

void StandardWorld(TestWorld &world) {
  world.Remote("CREATE TABLE t (id INTEGER, name VARCHAR)");
  world.Remote("INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c')");
  world.Remote("CREATE SCHEMA sales");
  world.Remote("CREATE TABLE sales.orders (oid INTEGER, amount INTEGER)");
  world.Remote("INSERT INTO sales.orders VALUES (1, 5), (3, 7)");
  world.Remote("CREATE VIEW v AS SELECT id FROM t");
  world.discover = [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                      optional_ptr<ClientContext>) {
    AddTable(catalog, state, TableSpec{"", "t", "id INTEGER, name VARCHAR", optional_idx(3), {"id"}});
    AddView(catalog, state, "", "v", "id INTEGER", "SELECT id FROM t");
    AddTable(catalog, state, TableSpec{"sales", "orders", "oid INTEGER, amount INTEGER", optional_idx(2)});
    AddType(catalog, state, "", "mood", LogicalType::VARCHAR);
  };
}

idx_t RowCount(FedTestDB &t, const string &sql) { return t.Query(sql)->RowCount(); }

}
