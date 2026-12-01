// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "duckdb/parser/query_node/delete_query_node.hpp"
#include "duckdb/parser/query_node/insert_query_node.hpp"
#include "duckdb/parser/query_node/merge_query_node.hpp"
#include "duckdb/parser/query_node/update_query_node.hpp"
#include "duckdb/parser/statement/delete_statement.hpp"
#include "duckdb/parser/statement/insert_statement.hpp"
#include "duckdb/parser/statement/merge_into_statement.hpp"
#include "duckdb/parser/statement/update_statement.hpp"
#include "engine/engine_compat.hpp"
#include "test_source.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

struct WriteTargetFixture {
  FedTestDB db;
  TestWorld world;

  WriteTargetFixture() {
    world.Install(db);
    StandardWorld(world);
    AttachTest(db);
  }
};

unique_ptr<QueryNode> WriteNode(const string &sql) {
  auto parser = FederationBuiltinParser();
  parser.ParseQuery(sql);
  if (parser.statements.size() != 1) {
    throw InvalidInputException("expected one write statement");
  }
  auto &statement = *parser.statements[0];
  switch (statement.type) {
    case StatementType::INSERT_STATEMENT:
      return std::move(statement.Cast<InsertStatement>().node);
    case StatementType::UPDATE_STATEMENT:
      return std::move(statement.Cast<UpdateStatement>().node);
    case StatementType::DELETE_STATEMENT:
      return std::move(statement.Cast<DeleteStatement>().node);
    case StatementType::MERGE_INTO_STATEMENT:
      return std::move(statement.Cast<MergeIntoStatement>().node);
    default:
      throw InvalidInputException("expected a write statement");
  }
}

unique_ptr<TableRef> &TargetRef(QueryNode &node) {
  if (node.type == QueryNodeType::UPDATE_QUERY_NODE) {
    return node.Cast<UpdateQueryNode>().table;
  }
  if (node.type == QueryNodeType::DELETE_QUERY_NODE) {
    return node.Cast<DeleteQueryNode>().table;
  }
  return node.Cast<MergeQueryNode>().target;
}

const vector<string> kReferenceWrites = {"UPDATE c.t SET id = 9", "DELETE FROM c.t",
                                         "MERGE INTO c.t USING c.t AS src ON c.t.id = src.id WHEN MATCHED THEN DELETE"};

}

FED_TEST(AliasedBaseTableWriteTargetsStillShip) {
  WriteTargetFixture fixture;
  for (const auto &sql : {"UPDATE c.t AS dst SET id = 9", "DELETE FROM c.t AS dst",
                          "MERGE INTO c.t AS dst USING c.t AS src ON dst.id = src.id WHEN MATCHED THEN DELETE"}) {
    fixture.db.Query(sql);
  }
  fixture.db.Query("USE c");
  for (const auto &sql : {"UPDATE t AS dst SET id = 9", "DELETE FROM t AS dst",
                          "MERGE INTO t AS dst USING t AS src ON dst.id = src.id WHEN MATCHED THEN DELETE"}) {
    fixture.db.Query(sql);
  }
  Check(fixture.world.Shipped().size() == 6,
        "all aliased table writes, qualified and bare, reached the writable source");
  for (const auto &shipped : fixture.world.Shipped()) {
    Check(Contains(shipped.sql, "main.t"), "the shipped write names the table with its database: " + shipped.sql);
  }
}

FED_TEST(UnlistedWriteTargetsAreRefusedBeforeShipping) {
  WriteTargetFixture fixture;
  fixture.world.Remote("CREATE TABLE unlisted (id INTEGER)");
  for (const auto &sql :
       {"INSERT INTO main.unlisted VALUES (9)", "UPDATE main.unlisted SET id = 9", "DELETE FROM main.unlisted",
        "MERGE INTO main.unlisted AS dst USING t AS src ON dst.id = src.id WHEN MATCHED THEN DELETE"}) {
    fixture.db.InTransaction([&](ClientContext &context) {
      auto node = WriteNode(sql);
      auto &catalog = GetFedCatalog(context, "c");
      CheckThrows([&] { catalog.RemoteExecute(context, std::move(node)); }, "does not exist",
                  "an unlisted target cannot bypass catalog validation");
    });
  }
  CheckEq(fixture.world.RemoteRows("SELECT count(*) FROM unlisted"), "0", "the unlisted table is untouched");
  Check(fixture.world.Shipped().empty(), "nothing was shipped");
  CheckEq(fixture.world.RemoteRows("SELECT id, name FROM t ORDER BY id"), "1|a;2|b;3|c",
          "the source's rows are untouched");
}

FED_TEST(MissingWriteTargetReferencesAreRefusedBeforeShipping) {
  WriteTargetFixture fixture;
  for (const auto &sql : kReferenceWrites) {
    fixture.db.InTransaction([&](ClientContext &context) {
      auto node = WriteNode(sql);
      TargetRef(*node).reset();
      auto &catalog = GetFedCatalog(context, "c");
      CheckThrows([&] { catalog.RemoteExecute(context, std::move(node)); }, "base table target",
                  "a missing target is rejected before rendering");
    });
  }
  Check(fixture.world.Shipped().empty(), "nothing was shipped");
  CheckEq(fixture.world.RemoteRows("SELECT id, name FROM t ORDER BY id"), "1|a;2|b;3|c",
          "the source's rows are untouched");
}

FED_TEST(NonTableWriteTargetReferencesAreRefusedBeforeShipping) {
  WriteTargetFixture fixture;
  for (const auto &sql : kReferenceWrites) {
    fixture.db.InTransaction([&](ClientContext &context) {
      auto node = WriteNode(sql);
      auto parser = FederationBuiltinParser();
      parser.ParseQuery("SELECT * FROM c.t");
      auto select = unique_ptr_cast<SQLStatement, SelectStatement>(std::move(parser.statements[0]));
      TargetRef(*node) = make_uniq<SubqueryRef>(std::move(select));
      auto &catalog = GetFedCatalog(context, "c");
      CheckThrows([&] { catalog.RemoteExecute(context, std::move(node)); }, "base table target",
                  "a non-table target is rejected before rendering");
    });
  }
  Check(fixture.world.Shipped().empty(), "nothing was shipped");
  CheckEq(fixture.world.RemoteRows("SELECT id, name FROM t ORDER BY id"), "1|a;2|b;3|c",
          "the source's rows are untouched");
}
