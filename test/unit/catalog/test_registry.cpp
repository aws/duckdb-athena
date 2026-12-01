// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "duckdb/parser/parsed_data/alter_table_info.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "engine/engine_compat.hpp"
#include "test_source.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

class BareSource : public FedRemoteSource {
 public:
  BareSource() : FedRemoteSource("bare://x") {}
  string Kind() const override { return "bare"; }
  string CatalogTypeName() const override { return "bare"; }
  shared_ptr<const FederationCatalog::DiscoveredState> Discover(FederationCatalog &,
                                                                optional_ptr<ClientContext>) override {
    return nullptr;
  }
  unique_ptr<TableRef> ExecuteFragment(FedFragmentRequest &) override { return nullptr; }
  unique_ptr<FederationStreamResult> MakeStreamResult(const FedFragmentRequest &) override { return nullptr; }
};

}

FED_TEST(RegistryUnclaimedPathIsRefused) {
  FedTestDB t;
  TestWorld world;
  auto error = t.QueryError("ATTACH 'nothing://x' AS c (TYPE athena)");
  Check(Contains(error, "the path 'nothing://x' is not an athena:// path"), "an unclaimed path names itself: " + error);
  Check(Contains(error, "Spell it arn:aws:athena or athena://") && Contains(error, "Region, WorkGroup and Catalog") &&
            !Contains(error, "remote_pushdown"),
        "and the path this extension reads: " + error);
}

FED_TEST(RegistrySecondRegistrationOfAKindIsIgnored) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  bool called = false;
  FedRegisterRemoteSource(
      "fedtest", [](const string &) { return true; },
      [&called](FederationCatalog &, const string &, optional_ptr<ClientContext>,
                optional_ptr<const unordered_map<string, Value>>) -> unique_ptr<FedRemoteSource> {
        called = true;
        return nullptr;
      });
  AttachTest(t);
  Check(!called, "the first registration of a kind stands");
  CheckEq(world.last_factory, "fedtest", "the original factory built the source");
  auto error = t.QueryError("ATTACH 'nothing://y' AS d (TYPE athena)");
  Check(Contains(error, "is not an athena:// path"), "the ignored claim-everything did not take effect: " + error);
}

FED_TEST(RegistrySchemeClaimWinsOverCatchAll) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  CatchAllEnabled() = true;
  try {
    t.Query("ATTACH 'anything://x' AS a (TYPE athena)");
    CheckEq(world.last_factory, "catchall", "an otherwise unclaimed path goes to the catch-all");
    t.Query("ATTACH 'fedtest://y' AS b (TYPE athena)");
    CheckEq(world.last_factory, "fedtest", "a scheme claim wins although the catch-all registered first");
  } catch (...) {
    CatchAllEnabled() = false;
    throw;
  }
  CatchAllEnabled() = false;
}

FED_TEST(RemoteSourceDefaults) {
  FedTestDB t;
  BareSource source;
  CheckEq(source.Endpoint(), "bare://x", "endpoint kept");
  CheckEq(source.DefaultSchema(), "", "no default schema");
  Check(source.RecoversDeclaredTypes(), "recovers declared types by default");
  auto select = FederationParseSelect("SELECT 1 AS one");
  CheckEq(source.FragmentRefusal(*select->node, Identifier("c")), "", "refuses no fragment");
  auto expressions = FederationBuiltinParser().ParseExpressionList("1 + 1");
  CheckEq(source.ExpressionRefusal(*expressions[0], Identifier("c")), "", "refuses no expression");
  CheckEq(source.RenderFragment(*select->node), "SELECT 1 AS one", "renders as DuckDB prints");
  CheckThrows([&] { source.ShipStatement(t.Context(), "c", "INSERT", false); },
              "is a bare source and cannot run a statement", "default ShipStatement");
  auto outcome = source.ExecuteStatement(nullptr, "COMMIT", "id");
  Check(outcome.Failed() && outcome.error == "a bare source has no verb for running a statement",
        "default ExecuteStatement answers an error: " + outcome.error);
  Check(outcome.row_count == 0, "and no row count");
}

FED_TEST(CatalogInitializeWithoutContextRediscovers) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  StandardWorld(world);
  AttachTest(t);
  t.InTransaction([&](ClientContext &context) {
    auto &catalog = GetFedCatalog(context, "c");
    catalog.Initialize(false);
  });
  CheckEq(std::to_string(world.discover_calls), "2", "the one-argument Initialize discovers again");
  CheckEq(t.Scalar("SELECT count(*) FROM c.t"), "3", "and the catalog still answers");
}

FED_TEST(CatalogDirectRefusalsAndHelpers) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  StandardWorld(world);
  AttachTest(t);
  t.InTransaction([&](ClientContext &context) {
    auto &catalog = GetFedCatalog(context, "c");
    SchemaCatalogEntry &schema = Catalog::GetSchema(context, Identifier("c"), Identifier("main"));
    auto transaction = CatalogTransaction(catalog, context);
    RenameTableInfo rename(AlterEntryData(QualifiedName(Identifier("c"), Identifier("main"), Identifier("t")),
                                          OnEntryNotFound::THROW_EXCEPTION),
                           Identifier("t2"));
    CheckThrows([&] { schema.Alter(transaction, rename); }, "ALTER cannot run on catalog", "Alter refuses");
    auto similar =
        schema.GetSimilarEntry(transaction, EntryLookupInfo(CatalogType::TABLE_ENTRY, QualifiedName(Identifier("tt"))));
    Check(similar.Found() && similar.name.GetIdentifierName() == "t", "the closest table is suggested");
    CheckEq(catalog.GetCatalogType(), "fedtest_type", "the source's TYPE");
  });
}

FED_TEST(CatalogViewWithNoDeclaredColumns) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  world.discover = [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                      optional_ptr<ClientContext>) {
    auto &schema = catalog.GetOrCreateSchema(state, DEFAULT_SCHEMA);
    CreateViewInfo view;
    view.sql = "SELECT 1";
    (void)schema.RegisterView("empty_view", view, duckdb::vector<ColumnDefinition>());
  };
  AttachTest(t);
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_views() WHERE database_name = 'c'"), "1",
          "an unbound view is still listed");
}

FED_TEST(CatalogBoundViewTypesAreLeftAlone) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  world.discover = [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                      optional_ptr<ClientContext>) {
    auto &schema = catalog.GetOrCreateSchema(state, DEFAULT_SCHEMA);
    CreateViewInfo view;
    view.types.push_back(LogicalType::INTEGER);
    view.names.emplace_back("k");
    duckdb::vector<ColumnDefinition> columns;
    columns.emplace_back(Identifier("k"), LogicalType::INTEGER);
    (void)schema.RegisterView("bv", view, std::move(columns));
  };
  AttachTest(t);
  CheckEq(t.Scalar("SELECT data_type FROM duckdb_columns() WHERE database_name = 'c'"), "INTEGER",
          "a bound view column keeps its type");
}

FED_TEST(TransactionRollbackSwallowsAThrowingSource) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  StandardWorld(world);
  world.execute_throws = true;
  AttachTest(t);
  t.Query("CALL enable_logging('athena')");
  t.Query("BEGIN");
  t.Query("SELECT 1 FROM c.t LIMIT 1");
  auto &context = t.Context();
  Transaction::Get(context, GetFedCatalog(context, "c").GetAttached())
      .Cast<FederationTransaction>()
      .SetRemoteId("txn-throw");
  CheckNoThrow([&] { t.Query("ROLLBACK"); }, "a throwing source cannot fail a rollback");
  Check(world.Statements().size() == 1, "the rollback was attempted");
  auto lines = t.Rows(
      "SELECT message FROM duckdb_logs WHERE type = 'athena' AND message LIKE 'Athena write: rollback at the source%'");
  Check(
      lines.size() == 1 && Contains(lines[0], "catalog \"c\"") &&
          !Contains(lines[0], "fedtest: ExecuteStatement threw"),
      "one log line names the catalog without source error content: " + (lines.empty() ? string("<none>") : lines[0]));
}
