// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "duckdb/parser/query_node/select_node.hpp"
#include "test_source.hpp"

using namespace duckdb;
using namespace fedtest;
using std::string;

namespace {

void ViewOver(const ColumnList &columns, CreateViewInfo &view, duckdb::vector<ColumnDefinition> &definitions) {
  for (auto &column : columns.Logical()) {
    view.types.push_back(column.Type());
    view.names.push_back(column.Name());
    view.aliases.push_back(column.Name());
    definitions.push_back(column.Copy());
  }
  view.sql = "SELECT 1 AS i";
}

}

FED_TEST(RegisterTableFirstSpellingWins) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  bool first = false;
  bool second = false;
  bool same_spelling = false;
  world.discover = [&](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                       optional_ptr<ClientContext>) {
    auto &schema = catalog.GetOrCreateSchema(state, "dup");
    auto columns = FederationBuiltinParser().ParseColumnList("i INTEGER");
    CreateTableInfo a;
    a.columns = columns.Copy();
    a.temporary = true;
    first = schema.RegisterTable("Orders", a);
    CreateTableInfo b;
    b.columns = columns.Copy();
    second = schema.RegisterTable("orders", b);
    CreateTableInfo c;
    c.columns = columns.Copy();
    same_spelling = schema.RegisterTable("Orders", c);
  };
  AttachTest(t);
  Check(first, "the first registration of a name is taken");
  Check(!second, "a case-colliding second spelling is refused");
  Check(!same_spelling, "the same spelling again is refused");
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_tables() WHERE database_name = 'c' AND schema_name = 'dup'"), "1",
          "the listing holds exactly the surviving entry");
  CheckEq(t.Scalar("SELECT table_name FROM duckdb_tables() WHERE database_name = 'c' AND schema_name = 'dup'"),
          "Orders", "and it is the first spelling");
  CheckEq(t.Scalar("SELECT temporary FROM duckdb_tables() WHERE database_name = 'c' AND schema_name = 'dup'"), "false",
          "a registered table is never temporary, whatever the info said");
}

FED_TEST(RegisterViewRefusesTakenAndBackingNames) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  bool view_first = false;
  bool view_again = false;
  bool table_over_view = false;
  bool table_over_backing = false;
  world.discover = [&](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                       optional_ptr<ClientContext>) {
    auto &schema = catalog.GetOrCreateSchema(state, "dup");
    auto columns = FederationBuiltinParser().ParseColumnList("i INTEGER");
    CreateViewInfo v1;
    duckdb::vector<ColumnDefinition> d1;
    ViewOver(columns, v1, d1);
    v1.temporary = true;
    view_first = schema.RegisterView("v", v1, std::move(d1));
    CreateViewInfo v2;
    duckdb::vector<ColumnDefinition> d2;
    ViewOver(columns, v2, d2);
    view_again = schema.RegisterView("V", v2, std::move(d2));
    CreateTableInfo over_view;
    over_view.columns = columns.Copy();
    table_over_view = schema.RegisterTable("v", over_view);
    CreateTableInfo over_backing;
    over_backing.columns = columns.Copy();
    table_over_backing = schema.RegisterTable(FederationSchema::ViewBackingName("v"), over_backing);
  };
  AttachTest(t);
  Check(view_first, "the first view registration is taken");
  Check(!view_again, "a case-colliding view name is refused");
  Check(!table_over_view, "a table over the view's name is refused");
  Check(!table_over_backing, "a table over the view's backing name is refused");
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_views() WHERE database_name = 'c' AND schema_name = 'dup'"), "1",
          "one view listed");
  CheckEq(t.Scalar("SELECT temporary FROM duckdb_views() WHERE database_name = 'c' AND schema_name = 'dup'"), "false",
          "a registered view is never temporary, whatever the info said");
}

FED_TEST(RegisterTypeFirstSpellingWins) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  bool first = false;
  bool second = false;
  world.discover = [&](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                       optional_ptr<ClientContext>) {
    auto &schema = catalog.GetOrCreateSchema(state, "dup");
    CreateTypeInfo a("tt", LogicalType::INTEGER);
    first = schema.RegisterType("tt", a);
    CreateTypeInfo b("TT", LogicalType::VARCHAR);
    second = schema.RegisterType("TT", b);
  };
  AttachTest(t);
  Check(first, "the first type registration is taken");
  Check(!second, "a case-colliding type name is refused");
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_types() WHERE database_name = 'c' AND schema_name = 'dup'"), "1",
          "one type listed");
  CheckEq(t.Scalar("SELECT logical_type FROM duckdb_types() WHERE database_name = 'c' AND schema_name = 'dup'"),
          "INTEGER", "the first registration's type survives");
}
