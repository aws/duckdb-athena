// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "mock_athena.hpp"

using namespace fedtest;
using std::string;

namespace {

const char COPY_RESULTS_DETAIL[] =
    "RETURN_FILES or RETURN_STATS is not the literal false. Set them to false or drop them.";
const char UNCLASSIFIED_DETAIL[] =
    "cannot classify it without executing it. Rewrite it without modifying CTEs or EXPLAIN ANALYZE of a write.";
const char COALESCE_PARSE_DETAIL[] =
    "could not be parsed to classify it: Unrecognized expression type COALESCE. Rewrite it so it parses as one "
    "recognized read or count-producing write.";
const char PREPARED_COALESCE_PARSE_DETAIL[] =
    "its prepared statement could not be parsed to classify it: Unrecognized expression type COALESCE. Rewrite the "
    "prepared statement so it parses as one recognized read or count-producing write.";
const char *const MODIFYING_CTES[] = {
    "WITH changed AS (DELETE FROM sales.orders RETURNING id) SELECT * FROM changed",
    "WITH changed AS (DELETE FROM sales.orders RETURNING id) SELECT 1",
    "WITH changed AS (INSERT INTO sales.orders (id) VALUES (4)) SELECT 1",
    "WITH changed AS (UPDATE sales.orders SET id = 4 RETURNING id) SELECT * FROM changed",
    "WITH changed AS (COPY sales.orders TO '/missing-directory/output.csv') SELECT * FROM changed",
    "WITH outer_cte AS (WITH changed AS (DELETE FROM sales.orders RETURNING id) SELECT * FROM changed) "
    "SELECT * FROM outer_cte",
    "SELECT (WITH changed AS (DELETE FROM sales.orders RETURNING id) SELECT count(*) FROM changed)",
    "SELECT 1 WHERE EXISTS (WITH changed AS (DELETE FROM sales.orders RETURNING id) SELECT * FROM changed)",
    "SELECT * FROM (WITH changed AS (DELETE FROM sales.orders RETURNING id) SELECT * FROM changed) q",
    "SELECT 1 UNION ALL (WITH changed AS (DELETE FROM sales.orders RETURNING id) SELECT id FROM changed)",
    "SELECT 1 FROM sales.orders a JOIN sales.orders b ON "
    "(WITH changed AS (DELETE FROM sales.orders RETURNING id) SELECT count(*) FROM changed) = 0",
    "SELECT 1 ORDER BY (WITH changed AS (DELETE FROM sales.orders RETURNING id) SELECT count(*) FROM changed)",
    "SELECT 1 LIMIT (WITH changed AS (DELETE FROM sales.orders RETURNING id) SELECT count(*) FROM changed)",
    "SELECT * FROM arbitrary_function((WITH changed AS (DELETE FROM sales.orders RETURNING id) "
    "SELECT * FROM changed))",
    "EXPLAIN ANALYZE WITH changed AS (DELETE FROM sales.orders RETURNING id) SELECT * FROM changed",
    "SELECT unsupported_syntax WITH changed AS (DELETE FROM sales.orders RETURNING id) SELECT * FROM changed"};

const std::pair<const char *, const char *> IDENTIFIER_ONLY_WRITES[] = {
    {"INSERT", "INSERT INTO sales.orders (id) SELECT s.returning FROM (SELECT 1 AS returning) s"},
    {"UPDATE", "UPDATE sales.orders SET id = s.returning FROM (SELECT 1 AS returning) s"},
    {"DELETE", "DELETE FROM sales.orders USING (SELECT 1 AS returning) s WHERE id = s.returning"},
    {"MERGE",
     "MERGE INTO sales.orders AS t USING (SELECT 1 AS returning) s ON t.id = s.returning "
     "WHEN MATCHED THEN DELETE"}};

string DollarQuotedAthenaQuery(const string &sql) { return "SELECT * FROM athena_query('ath', $$" + sql + "$$)"; }

void CheckRefusedBeforeSubmission(FedTestDB &t, MockAthena &athena, const string &query, const string &what,
                                  const string &detail = "", const string &alternative_detail = "") {
  const auto refused = [&](const string &error) {
    return Contains(error, "not submitted") &&
           (Contains(error, detail) || (!alternative_detail.empty() && Contains(error, alternative_detail)));
  };
  auto prepared = t.con.Prepare(query);
  Check(prepared->HasError() && refused(prepared->GetError()), what + ": PREPARE refuses: " + prepared->GetError());
  for (const auto &operation : {std::make_pair("execution", query), std::make_pair("DESCRIBE", "DESCRIBE " + query),
                                std::make_pair("EXPLAIN", "EXPLAIN " + query)}) {
    const auto error = t.QueryError(operation.second);
    Check(refused(error), what + ": " + operation.first + " refuses: " + error);
  }
  Check(athena.Submissions().empty(), what + ": no statement was submitted");
}

template <class Body>
void ForEachRoute(Body body) {
  for (const string route : {"arrow", "duckdb_csv"}) {
    FedTestDB t;
    MockAthena athena(t);
    auto &workgroup = athena.workgroups["primary"];
    workgroup.managed_results = route == "arrow";
    workgroup.output_location = workgroup.managed_results ? "" : "s3://results-bucket/prefix/";
    AddOrders(athena);
    FastPolling(t);
    AttachAthena(t);
    body(route, t, athena);
  }
}

}

FED_TEST(AthenaMetadataCommandsKeepTheirDocumentedForms) {
  ForEachRoute([&](const string &route, FedTestDB &t, MockAthena &athena) {
    athena.accept_writes = true;
    athena.query_results_body =
        MockAthena::QueryResultsJson(0, {{"column_name", "varchar", 0, 0}}, {{"column_name"}, {"id"}});
    athena.csv_body = "\"column_name\"\n\"id\"\n";
    athena.rewrite_stream = [&](const string &, const string &) {
      return athena.StoreIpc("SELECT 'id' AS column_name");
    };
    for (const char *statement :
         {"SHOW COLUMNS FROM sales.orders", "SHOW CREATE TABLE sales.orders", "SHOW CREATE VIEW sales.orders",
          "SHOW PARTITIONS sales.orders", "DESCRIBE FORMATTED sales.orders", "DESC EXTENDED sales.orders",
          "SHOW COLUMNS FROM \"sales\".\"orders\";", "show columns from sales.orders;", "SHOW COLUMNS IN sales.orders",
          "SHOW COLUMNS FROM orders FROM sales", "SHOW COLUMNS IN orders IN sales", "SHOW TABLES IN sales",
          "SHOW TABLES IN sales 'ord.*'", "SHOW VIEWS IN sales", "SHOW VIEWS IN sales LIKE 'v%'",
          "SHOW TBLPROPERTIES sales.orders", "SHOW TBLPROPERTIES sales.orders ('comment')", "SHOW DATABASES LIKE 's%'",
          "SHOW SCHEMAS LIKE 's%'"}) {
      CheckEq(Joined(t.Rows(DollarQuotedAthenaQuery(statement))), "id",
              route + ": a metadata command preserves its result");
    }
    const auto before = athena.Submissions().size();
    for (const char *statement :
         {"SHOW COLUMNS FROM", "SHOW COLUMNS FROM sales.", "SHOW COLUMNS FROM sales.orders extra",
          "SHOW COLUMNS FROM (WITH changed AS (DELETE FROM sales.orders RETURNING id) SELECT * FROM changed)",
          "DESCRIBE FORMATTED sales.orders; DELETE FROM sales.orders", "SHOW COLUMNS IN sales.orders WHERE 1 = 1",
          "SHOW TABLES IN (SELECT 1)", "SHOW TBLPROPERTIES sales.orders (SELECT 1)", "SHOW VIEWS IN sales LIKE 1",
          "SHOW TABLES IN sales (WITH changed AS (DELETE FROM sales.orders RETURNING id) SELECT * FROM changed)"}) {
      Check(Contains(t.QueryError(DollarQuotedAthenaQuery(statement)), "not submitted"),
            route + ": a malformed metadata command is refused");
    }
    Check(athena.Submissions().size() == before, route + ": metadata fallback refuses extra syntax before submission");
  });
}

FED_TEST(ModifyingCtesAreRefusedBeforeSubmission) {
  ForEachRoute([&](const string &route, FedTestDB &t, MockAthena &athena) {
    for (const char *statement : MODIFYING_CTES) {
      CheckRefusedBeforeSubmission(t, athena, DollarQuotedAthenaQuery(statement), route + ": " + statement);
    }
    Check(athena.Count("GetQueryResults") == 0 && athena.StreamGets().empty() && athena.S3Gets().empty(),
          route + ": refusal does not read results");
    for (const char *statement :
         {"WITH q AS (SELECT id FROM sales.orders) SELECT count(*) FROM q",
          "SELECT count(*) FROM (WITH q AS (SELECT id FROM sales.orders) SELECT * FROM q) s",
          "SELECT (WITH q AS (SELECT id FROM sales.orders) SELECT count(*) FROM q)",
          "WITH RECURSIVE q(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM q WHERE n < 3) SELECT max(n) FROM q",
          "SELECT count(*) FROM sales.orders WHERE id IN (SELECT id FROM sales.orders) ORDER BY 1 LIMIT 1"}) {
      CheckEq(Joined(t.Rows(DollarQuotedAthenaQuery(statement))), "3",
              route + ": ordinary reads still work and stored rows remain intact");
    }
  });
}

FED_TEST(CopyResultOptionsAreRefusedBeforeSubmission) {
  ForEachRoute([&](const string &route, FedTestDB &t, MockAthena &athena) {
    athena.accept_writes = true;
    ExpectUpdateCountStatement(athena, "", "", ".csv",
                               MockAthena::QueryResultsJson(0, {{"Count", "bigint", 19, 0}, {"Files", "varchar", 0, 0}},
                                                            {{"Count", "Files"}, {"3", "output.csv"}}));
    for (const char *option :
         {"RETURN_FILES", "RETURN_STATS", "return_Files true", "return_STATS (true)", "RETURN_FILES 1",
          "RETURN_STATS 'true'", "RETURN_FILES NULL", "RETURN_STATS 'invalid'", "RETURN_FILES (CAST(true AS BOOLEAN))",
          "RETURN_STATS (coalesce(false, true))", "RETURN_FILES false, RETURN_STATS true"}) {
      const string statement = "COPY sales.orders TO 'output.csv' (" + string(option) + ")";
      athena.prepared_statements["copy_result"] = statement;
      for (const auto &sql : {statement, string("EXECUTE copy_result")}) {
        const char *parse_detail = !Contains(option, "coalesce") ? ""
                                   : sql == statement            ? COALESCE_PARSE_DETAIL
                                                                 : PREPARED_COALESCE_PARSE_DETAIL;
        CheckRefusedBeforeSubmission(t, athena, DollarQuotedAthenaQuery(sql),
                                     route + ": " + sql +
                                         ": an option the engine parses names the COPY rule, one it cannot parse "
                                         "names the parse failure and its owner",
                                     COPY_RESULTS_DETAIL, parse_detail);
      }
    }
    Check(athena.Count("GetQueryResults") == 0 && athena.StreamGets().empty() && athena.S3Gets().empty(),
          route + ": refusal does not discard result rows");
  });
}

FED_TEST(OrdinaryCopyBindsWithoutSubmittingAndAnswersItsCount) {
  ForEachRoute([&](const string &route, FedTestDB &t, MockAthena &athena) {
    athena.accept_writes = true;
    ExpectUpdateCountStatement(athena, "", "", ".csv", DUCKDB_COUNT_RESULTS);
    AnswerCount(athena, 4);
    for (const char *statement : {"COPY sales.orders TO 'output.csv'",
                                  "COPY sales.orders TO 'output.csv' (RETURN_FILES false, RETURN_STATS (false))",
                                  "COPY sales.orders TO 'output.csv' (return_FILES 0, return_STATS 'false')",
                                  "COPY (SELECT id AS return_files FROM sales.orders) TO 'return_stats.csv'"}) {
      const string query = DollarQuotedAthenaQuery(statement);
      const auto before = athena.Submissions().size();
      auto prepared = t.con.Prepare(query);
      Check(!prepared->HasError(), route + ": ordinary COPY prepares");
      CheckEq(Joined(t.Rows("SELECT column_name, column_type FROM (DESCRIBE " + query + ")")), "Count|BIGINT",
              route + ": ordinary COPY has the count shape");
      Check(athena.Submissions().size() == before, route + ": ordinary COPY binds without submitting");
      CheckEq(Joined(t.Rows(query)), "4", route + ": ordinary COPY returns its count");
      Check(athena.Submissions().size() == before + 1, route + ": ordinary COPY submits once");
    }
  });
}

FED_TEST(ReturningIdentifiersDoNotSubmitWritesAtBind) {
  ForEachRoute([&](const string &route, FedTestDB &t, MockAthena &athena) {
    athena.accept_writes = true;
    for (const auto &write : IDENTIFIER_ONLY_WRITES) {
      const string what = route + " " + write.first;
      const string sql = AthenaQueryOf(write.second);
      ExpectUpdateCountStatement(athena, "", "", ".csv", DUCKDB_COUNT_RESULTS);
      AnswerCount(athena, 4);
      const auto before = athena.Submissions().size();
      auto prepared = t.con.Prepare(sql);
      Check(!prepared->HasError(), what + ": PREPARE succeeds");
      Check(athena.Submissions().size() == before, what + ": PREPARE does not submit an identifier-only write");
      CheckEq(Joined(t.Rows("SELECT column_name, column_type FROM (DESCRIBE " + sql + ")")), "Count|BIGINT",
              what + ": DESCRIBE keeps the count shape");
      t.Query("EXPLAIN " + sql);
      Check(athena.Submissions().size() == before, what + ": DESCRIBE and EXPLAIN do not submit the write");
      if (prepared->HasError()) {
        continue;
      }
      auto result = prepared->Execute();
      Check(!result->HasError(), what + ": execution succeeds");
      if (!result->HasError()) {
        auto chunk = result->Fetch();
        Check(chunk && chunk->size() == 1 && chunk->GetValue(0, 0).ToString() == "4",
              what + ": execution returns the count");
      }
      Check(athena.Submissions().size() == before + 1, what + ": execution submits once");
    }
  });
}

FED_TEST(ReturningClausesAreRefusedBeforeExecution) {
  ForEachRoute([&](const string &route, FedTestDB &t, MockAthena &athena) {
    athena.accept_writes = true;
    for (const auto &write : IDENTIFIER_ONLY_WRITES) {
      const string what = route + " " + write.first;
      const auto before = athena.Submissions().size();
      const auto returning = AthenaQueryOf(string(write.second) + " RETURNING id");
      auto unsupported = t.con.Prepare(returning);
      Check(unsupported->HasError() && Contains(unsupported->GetError(), "RETURNING is not supported"),
            what + ": PREPARE refuses RETURNING without a known result schema");
      for (const auto &query : {returning, "DESCRIBE " + returning, "EXPLAIN " + returning}) {
        Check(Contains(t.QueryError(query), "was not submitted"), what + ": RETURNING is refused before execution");
      }
      Check(athena.Submissions().size() == before, what + ": RETURNING never submits");
    }
  });
}

FED_TEST(UnknownResultShapesDoNotExecuteDuringBinding) {
  ForEachRoute([&](const string &route, FedTestDB &t, MockAthena &athena) {
    athena.accept_writes = true;
    athena.prepared_statements = {{"reads", "SELECT id FROM sales.orders"},
                                  {"returns", "DELETE FROM sales.orders RETURNING id"},
                                  {"unknown", "CALL arbitrary_procedure()"},
                                  {"empty", ""}};
    for (const char *statement :
         {"EXPLAIN ANALYZE DELETE FROM sales.orders",
          "EXPLAIN ANALYZE WITH v AS (SELECT 1) INSERT INTO sales.orders SELECT * FROM v", "CALL arbitrary_procedure()",
          "PRAGMA arbitrary_setting", "SELECT 1; DELETE FROM sales.orders",
          "SELECT '';'' AS value; DELETE FROM sales.orders", "EXECUTE reads", "EXECUTE returns", "EXECUTE unknown",
          "EXECUTE empty", "EXECUTE missing"}) {
      CheckRefusedBeforeSubmission(t, athena, AthenaQueryOf(statement), route + ": " + statement);
    }
    for (const char *statement : {"CALL arbitrary_procedure()", "EXECUTE unknown"}) {
      const auto query = AthenaQueryOf(statement);
      Check(Contains(t.con.Prepare(query)->GetError(), UNCLASSIFIED_DETAIL) &&
                Contains(t.QueryError(query), UNCLASSIFIED_DETAIL),
            route + ": " + statement + " names the remedy at PREPARE and at execution");
    }
    athena.override_op["GetPreparedStatement"] = FakeResponse::Error(400, "AccessDeniedException", "access denied");
    auto denied = t.con.Prepare(AthenaQueryOf("EXECUTE denied"));
    Check(denied->HasError() && Contains(denied->GetError(), "GetPreparedStatement") &&
              Contains(denied->GetError(), "AccessDeniedException") && athena.Submissions().empty(),
          route + ": a lookup denial is preserved without submitting the statement");
    Check(athena.Count("GetQueryResults") == 0 && athena.StreamGets().empty() && athena.S3Gets().empty(),
          route + ": refusals never read result metadata or rows");
  });
}

FED_TEST(PreparedWriteResultShapesAreCheckedBeforeReadingRows) {
  ForEachRoute([&](const string &route, FedTestDB &t, MockAthena &athena) {
    athena.accept_writes = true;
    athena.prepared_statements["writes"] = "INSERT INTO sales.orders (id) VALUES (1)";
    ExpectUpdateCountStatement(athena, "", "", ".csv",
                               MockAthena::QueryResultsJson(0, {{"id", "bigint", 19, 0}}, {{"id"}, {"9"}}));
    const auto changed = t.QueryError(AthenaQueryOf("EXECUTE writes"));
    Check(Contains(changed, "EXECUTE that describes columns id where") && Contains(changed, "Bind the statement again"),
          route + ": a prepared write rejects incompatible columns even without service statement types");
    Check(athena.Submissions().size() == 1 && athena.StreamGets().empty() && athena.S3Gets().empty(),
          route + ": the changed shape is detected after submission and before reading rows");
    for (const char *name : {"Count", "rows"}) {
      ExpectUpdateCountStatement(athena, "", "", ".csv",
                                 MockAthena::QueryResultsJson(0, {{name, "varchar", 0, 0}}, {{name}, {"9"}}));
      const auto incompatible = t.QueryError(AthenaQueryOf("EXECUTE writes"));
      Check(Contains(incompatible, "EXECUTE that describes columns " + string(name) + " where") &&
                athena.StreamGets().empty() && athena.S3Gets().empty(),
            route + ": an expected column name with an incompatible type is refused before reading rows");
    }
    athena.override_op["GetQueryResults"] = FakeResponse::Error(400, "AccessDeniedException", "access denied");
    const auto unavailable = t.QueryError(AthenaQueryOf("EXECUTE writes"));
    Check(Contains(unavailable, "ran, but athena:GetQueryResults could not describe its result") &&
              athena.StreamGets().empty() && athena.S3Gets().empty(),
          route + ": a prepared write requires result metadata before reading its result");
  });
}

FED_TEST(UnparseableStatementsNameTheParseFailure) {
  ForEachRoute([&](const string &route, FedTestDB &t, MockAthena &athena) {
    athena.accept_writes = true;
    struct Case {
      const char *statement;
      const char *words;
    };
    for (const auto &c :
         {Case{"COPY sales.orders TO 'output.csv' (RETURN_STATS", "syntax error at or near \"RETURN_STATS\""},
          Case{"SELECT id FROM sales.orders WHERE id = 1 AND", "syntax error at or near \"AND\""}}) {
      athena.prepared_statements["unparseable"] = c.statement;
      for (const auto &sql : {string(c.statement), string("EXECUTE unparseable")}) {
        const bool prepared = sql == "EXECUTE unparseable";
        const auto error = t.QueryError("SELECT * FROM athena_query('ath', $$" + sql + "$$)");
        Check(Contains(error, prepared ? "this EXECUTE was not submitted because its prepared statement could not be "
                                         "parsed to classify it: "
                                       : "this statement was not submitted because it could not be parsed to classify "
                                         "it: ") &&
                  Contains(error, c.words) && !Contains(error, "exception_type") &&
                  Contains(error, prepared ? ". Rewrite the prepared statement so it parses as one recognized read"
                                           : ". Rewrite it so it parses as one recognized read"),
              route + ": " + sql + ": the refusal names the parse failure and its owner: " + error);
        Check(athena.Submissions().empty(), route + ": " + sql + ": nothing was submitted");
      }
    }
  });
}

FED_TEST(ReadsDuckDbCannotParseAreRefusedOnEveryRoute) {
  const char *reads[] = {"SELECT * FROM sales.orders FOR TIMESTAMP AS OF TIMESTAMP '2026-01-01 00:00:00 UTC'",
                         "WITH t AS (SELECT * FROM sales.orders FOR VERSION AS OF 1) SELECT * FROM t",
                         "SELECT CAST(name AS ARRAY(VARCHAR)) FROM sales.orders"};
  ForEachRoute([&](const string &route, FedTestDB &t, MockAthena &athena) {
    athena.accept_writes = true;
    for (const char *statement : reads) {
      const string query = DollarQuotedAthenaQuery(statement);
      Check(Contains(t.QueryError(query), "not submitted") && athena.Submissions().empty(),
            route + ": " + statement + ": Athena DuckDB keeps refusing text DuckDB cannot parse");
    }
    for (const char *statement : {"GRANT SELECT ON sales.orders TO ROLE analyst", "SELECT 1; DELETE FROM sales.orders",
                                  "WITH changed AS (DELETE FROM sales.orders RETURNING id) SELECT * FROM changed"}) {
      Check(Contains(t.QueryError(DollarQuotedAthenaQuery(statement)), "not submitted"),
            route + ": " + statement + ": stays refused");
    }
    Check(athena.Submissions().empty(), route + ": nothing was submitted");
  });
}
