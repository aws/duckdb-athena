// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "duckdb/main/client_context.hpp"
#include "mock_athena.hpp"

using namespace fedtest;
using duckdb::Value;
using std::string;

namespace {

struct Form {
  const char *label;
  const char *use;
  const char *name;
};

const Form FORMS[] = {{"three-part", "", "ath.sales.returns"},
                      {"two-part under USE ath", "USE ath", "sales.returns"},
                      {"bare under USE ath.sales", "USE ath.sales", "returns"}};

struct Appeared {
  explicit Appeared(const Form &form) : athena(t), use(form.use) {
    AddOrders(athena);
    FastPolling(t);
    t.Query("SET catalog_error_max_schemas = 0");
    AttachAthena(t);
    CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the sales listing is loaded by a read");
    athena.AddTable("sales", Table("returns", {{"id", "bigint"}}), "SELECT 9::BIGINT AS id");
    if (*use) {
      t.Query(use);
    }
  }
  string Fetches() { return fedtest::Fetches(athena); }
  FedTestDB t;
  MockAthena athena;
  const char *use;
};

string First(duckdb::QueryResult &result) {
  if (result.HasError()) {
    return "ERROR " + result.GetError();
  }
  auto chunk = result.Fetch();
  return chunk && chunk->size() ? chunk->GetValue(0, 0).ToString() : "";
}

template <class BODY>
void EachForm(const BODY &body) {
  for (const auto &form : FORMS) {
    Appeared f(form);
    body(f, string(form.label) + ": ", string(form.name));
  }
}

}

FED_TEST(AdmissionPathsARunWithParameterValuesFindsANewTableFirstTime) {
  EachForm([](Appeared &f, const string &at, const string &name) {
    auto result = f.t.con.Query("SELECT count(*) FROM " + name + " WHERE id = $1", Value::BIGINT(9));
    Check(!result->HasError(),
          at + "a run with parameter values binds the new table first time: " + result->GetError());
    CheckEq(First(*result), "1", at + "and answers");
    CheckEq(f.Fetches(), "1", at + "at the cost of one read of the table");
  });
}

FED_TEST(AdmissionPathsEXPLAINWithABoundValueFindsANewTableFirstTime) {
  EachForm([](Appeared &f, const string &at, const string &name) {
    auto result = f.t.con.Query("EXPLAIN SELECT count(*) FROM " + name + " WHERE id = $1", Value::BIGINT(9));
    Check(!result->HasError(), at + "EXPLAIN with a bound value plans the new table first time: " + result->GetError());
    const auto plan = Joined(RenderRows(*result));
    Check(!Contains(plan, "Aggregate"),
          at + "and shows the pushed plan, the count left to Athena: " + plan.substr(0, 120));
    CheckEq(f.Fetches(), "1", at + "at the cost of one read of the table");
  });
}

FED_TEST(AdmissionPathsARunWithParameterValuesInsideBEGINKeepsTheTransactionUsable) {
  EachForm([](Appeared &f, const string &at, const string &name) {
    f.t.Query("BEGIN");
    auto result = f.t.con.Query("SELECT count(*) FROM " + name + " WHERE id = $1", Value::BIGINT(9));
    Check(!result->HasError(), at + "inside BEGIN the first run binds the new table: " + result->GetError());
    CheckEq(f.t.Scalar("SELECT 1"), "1", at + "and the transaction stays usable");
    f.t.Query("COMMIT");
  });
}

FED_TEST(AdmissionPathsAPreparedStatementOverANewTableAdmitsAtPrepareAndRunsPushed) {
  EachForm([](Appeared &f, const string &at, const string &name) {
    auto prepared = f.t.con.Prepare("SELECT count(*) FROM " + name + " WHERE id = $1");
    Check(!prepared->HasError(), at + "preparing over the new table admits it: " + prepared->GetError());
    CheckEq(f.Fetches(), "1", at + "after one read of the table");
    auto result = prepared->Execute(Value::BIGINT(9));
    Check(!result->HasError(), at + "and the first run with a value answers: " + result->GetError());
    CheckEq(First(*result), "1", at + "one row");
    Check(Contains(f.athena.LastQuery(), "count(*)"), at + "pushed whole: " + f.athena.LastQuery());
    CheckEq(f.Fetches(), "1", at + "without another read");
  });
}

FED_TEST(AdmissionPathsASecondConnectionFindsATableAdmittedThroughTheFirst) {
  EachForm([](Appeared &f, const string &at, const string &name) {
    const string read = "SELECT count(*) FROM " + name + " WHERE id = $1";
    CheckEq(First(*f.t.con.Query(read, Value::BIGINT(9))), "1", at + "the first connection admits the table");
    duckdb::Connection second(f.t.db);
    if (*f.use) {
      second.Query(f.use);
    }
    auto result = second.Query(read, Value::BIGINT(9));
    Check(!result->HasError(),
          at + "a second connection's run with parameter values binds it first time: " + result->GetError());
    CheckEq(First(*result), "1", at + "and answers");
    CheckEq(f.Fetches(), "1", at + "without another read");
    Check(Contains(f.athena.LastQuery(), "count(*)"),
          at + "shipped whole, since the listing now has the table: " + f.athena.LastQuery());
  });
}

FED_TEST(AdmissionPathsAnotherConnectionsReadStaysPushedWhileAParameterizedStreamIsOpen) {
  Appeared f(FORMS[0]);
  duckdb::vector<Value> values{Value::BIGINT(9)};
  auto stream = f.t.con.Submit("SELECT count(*) FROM ath.sales.returns WHERE id = $1", values);
  Check(!stream->HasError(), "a streamed run with a parameter value admits the new table: " + stream->GetError());
  CheckEq(f.Fetches(), "1", "after one read of the table");
  duckdb::Connection second(f.t.db);
  auto other = second.Query("SELECT count(*) FROM ath.sales.orders");
  CheckEq(First(*other), "3", "another connection reads a listed table while the stream is still open");
  Check(Contains(f.athena.LastQuery(), "count(*)"), "pushed whole: " + f.athena.LastQuery());
  CheckEq(First(*stream), "1", "and the stream still answers");
  string shipped;
  for (const auto &submission : f.athena.Submissions()) {
    if (Contains(submission.query, "returns")) {
      shipped = submission.query;
    }
  }
  Check(Contains(shipped, "count(*)") && Contains(shipped, "CAST(9 AS BIGINT)"),
        "the stream's own statement shipped whole with the value folded in: " + shipped);
}

FED_TEST(AdmissionPathsABindAloneWhileATwoCatalogParameterizedStreamIsOpenStillBinds) {
  Appeared f(FORMS[0]);
  f.t.Query("ATTACH 'athena://us-east-1' AS other (TYPE athena)");
  duckdb::vector<Value> values{Value::BIGINT(9)};
  auto stream =
      f.t.con.Submit("SELECT count(*) FROM ath.sales.returns r, other.sales.orders o WHERE r.id = $1", values);
  Check(!stream->HasError(),
        "a streamed two-catalog run with a parameter value admits the new table: " + stream->GetError());
  CheckEq(f.Fetches(), "1", "after one read of the table");
  duckdb::Connection second(f.t.db);
  const string sql = "SELECT sum(id) FROM ath.sales.orders";
  auto signature = second.context->BindStatement(std::move(second.ExtractStatements(sql)[0]));
  CheckEq(signature.names.size() == 1 ? signature.names[0].GetIdentifierName() : "", "sum(id)",
          "binding alone on another connection while the stream is open reports its schema");
  CheckEq(First(*stream), "3", "and the stream still answers");
}

FED_TEST(AdmissionPathsTheBindOnlyEntryReportsTheAdmissionOnceThenBinds) {
  EachForm([](Appeared &f, const string &at, const string &name) {
    const string sql = "SELECT id FROM " + name;
    string error;
    try {
      f.t.con.context->BindStatement(std::move(f.t.con.ExtractStatements(sql)[0]));
    } catch (std::exception &ex) {
      error = ex.what();
    }
    Check(Contains(error, "run the statement again"),
          at +
              "binding alone is planned without the second chance a statement gets, so the first bind reports the "
              "admission: " +
              error);
    CheckEq(f.Fetches(), "1", at + "which read the table on its own");
    auto signature = f.t.con.context->BindStatement(std::move(f.t.con.ExtractStatements(sql)[0]));
    CheckEq(signature.names.size() == 1 ? signature.names[0].GetIdentifierName() : "", "id",
            at + "and the second bind reports its schema");
    CheckEq(f.Fetches(), "1", at + "without another read");
  });
}
