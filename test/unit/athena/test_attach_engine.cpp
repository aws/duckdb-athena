// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "mock_athena.hpp"
#include "source/profile.hpp"

using namespace fedtest;
using std::string;

namespace {

const string ATHENA_DUCKDB = duckdb::ATHENA_ENGINE_DUCKDB;
const char FILTERED_READ[] = "SELECT name FROM ath.sales.orders WHERE id = 2";
const char PASSTHROUGH_READ[] = "SELECT * FROM athena_query('ath', 'SELECT name FROM sales.orders WHERE id = 3')";
const char TRINO_ONLY_READ[] =
    "SELECT * FROM athena_query('ath', 'SELECT date_format(current_timestamp, ''%Y'') AS y')";
const char ENFORCING_REFUSAL[] =
    "Athena ATTACH: workgroup 'primary' runs on 'Athena engine version 3' and enforces its configuration, so "
    "statements cannot be routed to 'DuckDB'. Switch the workgroup to 'DuckDB' or turn off enforce "
    "workgroup configuration.";
const char ROUTING_REFUSAL[] =
    "Athena query: athena_engine_version names 'Athena engine version 3', but this extension runs "
    "statements on DuckDB only, so the catalog attached on DuckDB with workgroup 'primary' cannot run "
    "them there. Nothing was sent to Athena. RESET athena_engine_version, with RESET GLOBAL after "
    "a SET GLOBAL.";
const char SELECTION_LOG[] =
    "Athena ATTACH: workgroup 'primary' runs on 'Athena engine version 3' and does not enforce its configuration, "
    "so this "
    "catalog selects 'DuckDB' on every statement it submits";

struct Workgroup {
  Workgroup(const string &engine, bool managed, bool enforcing = false) : athena(t) {
    WorkGroupOn(athena, engine, managed);
    athena.workgroups["primary"].enforce_configuration = enforcing;
    AddOrders(athena);
    FastPolling(t);
    t.Query("CALL enable_logging('athena')");
  }
  FedTestDB t;
  MockAthena athena;
};

struct EngineVersion3Workgroup : Workgroup {
  explicit EngineVersion3Workgroup(bool managed, bool enforcing = false)
      : Workgroup(duckdb::ATHENA_ENGINE_VERSION_3, managed, enforcing) {}
};

struct EngineSelection : EngineVersion3Workgroup {
  const string label;
  const bool session;

  EngineSelection(bool managed, const string &selection)
      : EngineVersion3Workgroup(managed),
        label(selection + (managed ? ", managed results" : ", S3 bucket")),
        session(Contains(selection, "session")) {
    AttachAthena(t, selection == "attach pin" ? EngineOption(ATHENA_DUCKDB) : string());
    if (session) {
      t.Query("SET SESSION athena_engine_version = 'DuckDB'");
    }
    athena.effective_engine_override = duckdb::ATHENA_ENGINE_VERSION_3;
  }
};

void CheckEveryBindingIsRefused(EngineSelection &f, const string &sql) {
  auto prepared = f.t.con.Prepare(sql);
  Check(prepared->HasError() && Contains(prepared->GetError(), "is not a read under both"),
        f.label + ": PREPARE refuses the other engine's write before submission");
  for (const string &operation : {sql, "EXPLAIN " + sql, "DESCRIBE " + sql, sql + " WHERE false", sql + " LIMIT 0"}) {
    auto result = f.t.con.Query(operation);
    const auto error = result->HasError() ? result->GetError() : string();
    Check(Contains(error, "is not a read under both") &&
              Contains(error, "binding must not execute a write while this catalog names") &&
              Contains(error, "Rewrite the SQL so both engines read it as a read") &&
              !Contains(error, "pin the engine") && !Contains(error, "SET SESSION"),
          f.label + ": binding refuses without suggesting a pin can bypass the guard: " + error);
  }
}

struct FailingMirrorDiscovery : Workgroup {
  FailingMirrorDiscovery(bool warnings_as_errors, bool mismatch) : Workgroup(ATHENA_DUCKDB, false) {
    auto table = Table("mirror", {{"id", "int"}, {"tm", "string"}});
    table.parameters_json = "{\"table_type\":\"ICEBERG\"}";
    athena.AddTable("sales", table, "SELECT 1 AS id, TIME '12:34:56' AS tm");
    AttachAthena(t);
    NoPushdown(t);
    t.Query(warnings_as_errors ? "SET warnings_as_errors = true" : "SET warnings_as_errors = false");
    athena.force_state = "FAILED";
    athena.force_reason = "metadata failure";
    if (mismatch) {
      athena.effective_engine_override = duckdb::ATHENA_ENGINE_VERSION_3;
    }
  }
};

string SubmittedEngines(MockAthena &athena) {
  std::vector<string> engines;
  for (const auto &submission : athena.Submissions()) {
    engines.push_back(submission.engine_version.empty() ? "(none)" : submission.engine_version);
  }
  return Joined(engines);
}

string Repeated(const string &engine, size_t times) {
  std::vector<string> engines(times, engine);
  return Joined(engines);
}

string Routes(MockAthena &athena) {
  return "arrow=" + std::to_string(athena.StreamGets().size()) + " s3=" + std::to_string(athena.S3Gets().size()) +
         " paged=" + std::to_string(athena.Count("GetQueryResults"));
}

}

FED_TEST(AttachSelectsAthenaDuckDbOnAnUnenforcedEngineVersion3Workgroup) {
  for (const bool managed : {true, false}) {
    const string route = managed ? "managed results" : "S3 result bucket";
    EngineVersion3Workgroup f(managed);
    AttachAthena(f.t);
    const auto logged = LogLines(f.t, SELECTION_LOG);
    Check(logged.size() == 1, route + ": the attach log names the selection once: " + Joined(logged));
    CheckEq(f.t.Scalar(FILTERED_READ), "bob", route + ": the catalog read answers");
    Check(Contains(f.athena.LastQuery(), "WHERE"),
          route + ": the filter is rendered in the DuckDB dialect and pushed down: " + f.athena.LastQuery());
    CheckEq(f.t.Scalar(PASSTHROUGH_READ), "cy", route + ": athena_query answers");
    CheckEq(SubmittedEngines(f.athena), Repeated(ATHENA_DUCKDB, 2),
            route + ": both the catalog read and athena_query name DuckDB on StartQueryExecution");
    const bool arrow_route = !f.athena.StreamGets().empty() && f.athena.S3Gets().empty();
    const bool file_route = f.athena.StreamGets().empty() && !f.athena.S3Gets().empty();
    Check(managed ? arrow_route : file_route, route + ": results take the DuckDB route: " + Routes(f.athena));
  }
}

FED_TEST(AttachRefusesAnEnforcingEngineVersion3Workgroup) {
  for (const auto &options : {string(), EngineOption(ATHENA_DUCKDB)}) {
    EngineVersion3Workgroup f(true, true);
    const auto error = f.t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena" +
                                      (options.empty() ? "" : ", " + options) + ")");
    Check(Contains(error, ENFORCING_REFUSAL), "ATTACH (" + options + ") is refused with the full message: " + error);
    Check(f.athena.Count("GetWorkGroup") == 1 && f.athena.Submissions().empty() &&
              f.athena.Count("ListDataCatalogs") == 0 && f.athena.Count("ListDatabases") == 0,
          "GetWorkGroup alone decides: nothing is queried, listed or submitted");
    Check(Contains(f.t.QueryError("SELECT count(*) FROM ath.sales.orders"), "does not exist"),
          "the catalog is not attached");
  }
}

FED_TEST(AttachRejectsEngineVersion3BeforeDiscovery) {
  for (const string &engine : {string(duckdb::ATHENA_ENGINE_VERSION_3), ATHENA_DUCKDB}) {
    for (const bool enforcing : {false, true}) {
      for (const bool managed : {false, true}) {
        Workgroup f(engine, managed, enforcing);
        const auto error = f.t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, " +
                                          EngineOption(duckdb::ATHENA_ENGINE_VERSION_3) + ")");
        Check(Contains(error, "EngineVersion 'Athena engine version 3' is not supported"),
              "the explicit V3 option is rejected for every workgroup configuration: " + error);
        Check(f.athena.Count("GetWorkGroup") == 0 && f.athena.Count("ListDatabases") == 0 &&
                  f.athena.Submissions().empty(),
              "rejection precedes discovery and query submission");
      }
    }
  }
}

FED_TEST(AthenaDuckDbWorkgroupAttachIsUnchanged) {
  for (const bool enforcing : {false, true}) {
    Workgroup f(ATHENA_DUCKDB, true, enforcing);
    AttachAthena(f.t);
    CheckEq(f.t.Scalar(FILTERED_READ), "bob", "a plain ATTACH reads");
    Check(Contains(f.athena.LastQuery(), "WHERE"), "with the filter pushed down");
    CheckEq(SubmittedEngines(f.athena), "(none)",
            "and names no engine, leaving the workgroup's own selection in charge");
    f.t.Query("DETACH ath");
    AttachAthena(f.t, EngineOption(ATHENA_DUCKDB));
    CheckEq(f.t.Scalar(FILTERED_READ), "bob", "the explicit option reads");
    CheckEq(SubmittedEngines(f.athena), "(none);" + ATHENA_DUCKDB, "and rides on StartQueryExecution as before");
    f.t.Query("DETACH ath");
    const auto error = f.t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, " +
                                      EngineOption(duckdb::ATHENA_ENGINE_VERSION_3) + ")");
    Check(Contains(error, "EngineVersion 'Athena engine version 3' is not supported"),
          "the engine version 3 option on a DuckDB workgroup is still refused: " + error);
  }
}

FED_TEST(DuckDbEngineAliasesReadThroughAttachSettingsAndRediscovery) {
  for (const string &reported : {string("DuckDB"), string("Athena DuckDB")}) {
    const string alternate = reported == "DuckDB" ? "Athena DuckDB" : "DuckDB";
    for (const bool managed : {false, true}) {
      for (const bool enforcing : {false, true}) {
        Workgroup f(reported, managed, enforcing);
        f.athena.effective_engine_override = alternate;
        AttachAthena(f.t);
        CheckEq(f.t.Scalar(FILTERED_READ), "bob", "a workgroup and execution using different aliases read");
        CheckEq(SubmittedEngines(f.athena), "(none)", "equivalent engine names require no override");
        f.t.Query("SET athena_engine_version = '" + alternate + "'");
        CheckEq(f.t.Scalar(PASSTHROUGH_READ), "cy", "the alias setting reaches athena_query");
        CheckEq(f.athena.Submissions().back().engine_version, alternate, "the setting preserves its spelling");
        f.t.Query("RESET athena_engine_version");
        WorkGroupOn(f.athena, alternate, managed);
        Rediscover(f.t);
        CheckEq(f.t.Scalar(FILTERED_READ), "bob", "rediscovery accepts a change of spelling");
        Check(f.athena.Submissions().back().engine_version.empty(), "a spelling change arms no override");
        Check(LogLines(f.t, "Athena query: workgroup 'primary' now reports").empty(),
              "a spelling change is not logged as engine drift");
        f.t.Query("DETACH ath");
        f.athena.workgroups["primary"].enforce_configuration = enforcing;
        f.athena.effective_engine_override = reported;
        AttachAthena(f.t, EngineOption(reported));
        CheckEq(f.t.Scalar(FILTERED_READ), "bob", "an explicit option accepts the other workgroup spelling");
        CheckEq(f.athena.Submissions().back().engine_version, reported, "the option preserves its spelling");
        Check(managed ? !f.athena.StreamGets().empty() && f.athena.S3Gets().empty()
                      : f.athena.StreamGets().empty() && !f.athena.S3Gets().empty(),
              "both aliases use the expected result route: " + Routes(f.athena));
      }
    }
  }
}

FED_TEST(SelectedDuckDbEngineAcceptsTheAthenaDuckDbExecutionAlias) {
  for (const bool managed : {false, true}) {
    EngineVersion3Workgroup f(managed);
    f.athena.effective_engine_override = "Athena DuckDB";
    AttachAthena(f.t);
    CheckEq(f.t.Scalar(FILTERED_READ), "bob", "automatic DuckDB selection accepts the execution alias");
    CheckEq(SubmittedEngines(f.athena), "DuckDB", "automatic selection keeps the canonical wire spelling");
  }
}

FED_TEST(SelectedEngineHoldsThroughTheStatementLifecycle) {
  EngineVersion3Workgroup f(true);
  AttachAthena(f.t);
  f.t.Query("PREPARE by_id AS SELECT name FROM ath.sales.orders WHERE id = $1");
  CheckEq(f.t.Scalar("EXECUTE by_id(2)"), "bob", "EXECUTE answers");
  CheckEq(f.t.Scalar("EXECUTE by_id(3)"), "cy", "a second EXECUTE answers");
  Check(!f.t.Query("DESCRIBE " + string(FILTERED_READ))->HasError(), "DESCRIBE binds");
  Check(!f.t.Rows("EXPLAIN " + string(FILTERED_READ)).empty(), "EXPLAIN plans");
  CheckEq(f.t.Scalar(FILTERED_READ), "bob", "the statement runs");
  CheckEq(f.t.Scalar(FILTERED_READ), "bob", "and runs again");
  CheckEq(f.t.Scalar("SELECT (SELECT count(*) FROM ath.sales.orders WHERE id > 1) + "
                     "(SELECT count(*) FROM ath.sales.orders WHERE id < 3)"),
          "4", "two scans of one table in one statement answer");
  const auto before = f.athena.Submissions().size();
  Check(before == 5 && SubmittedEngines(f.athena) == Repeated(ATHENA_DUCKDB, before),
        "the two EXECUTEs, the two runs and the two subquery fragments submit once each, every submission naming "
        "DuckDB: " +
            SubmittedEngines(f.athena));
  f.t.Query("SET athena_engine_version = 'DuckDB'");
  CheckEq(f.t.Scalar(FILTERED_READ), "bob", "a SET naming the selected engine changes nothing");
  f.t.Query("SET athena_engine_version = ''");
  CheckEq(f.t.Scalar(FILTERED_READ), "bob", "a SET to the empty string reads as unset and keeps the selection");
  f.t.Query("SET athena_engine_version = 'Athena engine version 3'");
  for (const auto &sql : {string(FILTERED_READ), string(PASSTHROUGH_READ), string("EXECUTE by_id(2)")}) {
    const auto error = f.t.QueryError(sql);
    Check(Contains(error, ROUTING_REFUSAL),
          "a SET naming engine version 3 refuses every statement and names the way out: " + sql + " -> " + error);
  }
  f.t.Query("RESET athena_engine_version");
  CheckEq(f.t.Scalar(FILTERED_READ), "bob", "RESET returns the catalog to its selection");
  CheckEq(f.t.Scalar("EXECUTE by_id(3)"), "cy", "and the prepared statement executes again");
  CheckEq(SubmittedEngines(f.athena), Repeated(ATHENA_DUCKDB, before + 4),
          "every submission names the selected engine, and the refused statements submitted nothing");
}

FED_TEST(SelectedEngineIsSharedWithASecondConnection) {
  EngineVersion3Workgroup f(false);
  AttachAthena(f.t);
  f.t.Query("SET athena_engine_version = 'Athena engine version 3'");
  duckdb::Connection second(f.t.db);
  auto result = second.Query(FILTERED_READ);
  Check(!result->HasError() && ValueAt(*result, 0, 0).ToString() == "bob",
        "a second connection reads the catalog attached by the first: " +
            (result->HasError() ? result->GetError() : string()));
  Check(SubmittedEngines(f.athena) == ATHENA_DUCKDB && Contains(f.athena.LastQuery(), "WHERE") &&
            !f.athena.S3Gets().empty() && f.athena.StreamGets().empty(),
        "its submission names the engine selected at ATTACH, pushes the dialect down and reads the DuckDB bucket "
        "route, untouched by the first connection's SET: " +
            Routes(f.athena));
  auto passthrough = second.Query(PASSTHROUGH_READ);
  Check(!passthrough->HasError() && ValueAt(*passthrough, 0, 0).ToString() == "cy", "athena_query answers there too");
  CheckEq(SubmittedEngines(f.athena), Repeated(ATHENA_DUCKDB, 2), "with the same engine");
}

FED_TEST(TrinoOnlySqlThroughAthenaQueryNowReachesAthenaDuckDb) {
  EngineVersion3Workgroup f(true);
  AttachAthena(f.t);
  const auto error = f.t.QueryError(TRINO_ONLY_READ);
  Check(Contains(error, "date_format") && Contains(error, "does not exist"),
        "DuckDB answers the Trino function with its own error message: " + error);
  CheckEq(SubmittedEngines(f.athena), ATHENA_DUCKDB, "because the statement was submitted for DuckDB");
}

FED_TEST(WithoutQueryLevelEngineSelectionTheSelectedEngineIsRefusedByAthena) {
  EngineVersion3Workgroup f(false);
  AttachAthena(f.t);
  f.athena.override_op["StartQueryExecution"] =
      FakeResponse::Error(400, "InvalidRequestException", "EngineVersion is not supported for this workgroup.");
  auto error = f.t.QueryError(FILTERED_READ);
  Check(Contains(error, "EngineVersion is not supported for this workgroup") &&
            Contains(error, "Use a workgroup that supports 'DuckDB' and query-level engine selection"),
        "Athena's refusal comes back as its error message, followed by the way out: " + error);
  f.athena.override_op["StartQueryExecution"] =
      FakeResponse::Error(400, "InvalidRequestException",
                          "AthenaErrorCode INVALID_ENGINE_VERSION: The selected engine version is not valid");
  error = f.t.QueryError(FILTERED_READ);
  const auto bodies = f.athena.Bodies("StartQueryExecution");
  Check(Contains(error, "INVALID_ENGINE_VERSION: The selected engine version is not valid") &&
            !Contains(error, "Use a workgroup") && f.athena.StreamGets().empty() && f.athena.S3Gets().empty(),
        "a service that does not know 'DuckDB' yet refuses the selection in its own words, nothing is read, and the "
        "extension adds no advice: " +
            error);
  Check(bodies.size() == 2 && MockAthena::Field(bodies[0], "EngineVersion") == "DuckDB" &&
            MockAthena::Field(bodies[1], "EngineVersion") == "DuckDB",
        "both refused submissions named 'DuckDB'");
}

FED_TEST(ExecutionReportingAnUnknownEngineIsRefusedBeforeItsResultIsRead) {
  Workgroup f(ATHENA_DUCKDB, true);
  AttachAthena(f.t);
  f.athena.effective_engine_override = "Athena engine version 27";
  const auto error = f.t.QueryError(FILTERED_READ);
  f.athena.effective_engine_override.clear();
  Check(
      Contains(error, "ran on 'Athena engine version 27', which this extension does not support") &&
          Contains(error, "The submission named no engine.") && !Contains(error, "Use a workgroup") &&
          f.athena.StreamGets().empty() && f.athena.S3Gets().empty(),
      "an execution read back on an engine the extension does not know is refused before its result is read: " + error);
  CheckEq(f.t.Scalar(FILTERED_READ), "bob", "once the read-back names 'DuckDB' again the catalog reads");
  CheckEq(SubmittedEngines(f.athena), Repeated("(none)", 2),
          "neither submission named an engine, so the refusal armed no override");
  EngineVersion3Workgroup v3(false);
  AttachAthena(v3.t);
  v3.athena.effective_engine_override = "Athena engine version 27";
  const auto named = v3.t.QueryError(FILTERED_READ);
  Check(Contains(named, "ran on 'Athena engine version 27', which this extension does not support") &&
            Contains(named, "The submission named EngineVersion 'DuckDB'.") && !Contains(named, "Use a workgroup") &&
            v3.athena.StreamGets().empty() && v3.athena.S3Gets().empty(),
        "when the submission named the engine the refusal says so instead of advising a workgroup change: " + named);
  CheckEq(SubmittedEngines(v3.athena), ATHENA_DUCKDB, "and that submission did name 'DuckDB' on the wire");
}

FED_TEST(RediscoveryDoesNotRefuseAWorkgroupThatLostItsResultHome) {
  Workgroup f(ATHENA_DUCKDB, false);
  AttachAthena(f.t);
  CheckEq(f.t.Scalar(FILTERED_READ), "bob", "a bucket workgroup reads");
  f.athena.workgroups["primary"].output_location.clear();
  Rediscover(f.t);
  Check(f.athena.Count("GetWorkGroup") == 2,
        "a rediscovery re-reads a workgroup that lost its location and keeps the catalog");
  const auto error = f.t.QueryError("ATTACH 'athena://us-east-1' AS fresh (TYPE athena)");
  Check(Contains(error, "has no query result location"), "while a fresh ATTACH on it is refused: " + error);
}

FED_TEST(RediscoveryKeepsTheEngineSelectedAtAttach) {
  EngineVersion3Workgroup f(false);
  AttachAthena(f.t);
  Rediscover(f.t);
  CheckEq(f.t.Scalar(FILTERED_READ), "bob", "the selected catalog reads after a rediscovery");
  CheckEq(SubmittedEngines(f.athena), ATHENA_DUCKDB, "and still names DuckDB");
  Check(Contains(f.athena.LastQuery(), "WHERE"), "with the same dialect as before: " + f.athena.LastQuery());
  Check(LogLines(f.t, SELECTION_LOG).size() == 1, "and the rediscovery repeats no attach-time engine line");
}

FED_TEST(RediscoveryNamesAthenaDuckDbOnceTheWorkgroupMovesToEngineVersion3) {
  for (const bool managed : {true, false}) {
    Workgroup f(ATHENA_DUCKDB, managed);
    AttachAthena(f.t);
    CheckEq(f.t.Scalar(FILTERED_READ), "bob", "a plain ATTACH on a DuckDB workgroup reads");
    WorkGroupOn(f.athena, duckdb::ATHENA_ENGINE_VERSION_3, managed);
    Rediscover(f.t);
    CheckEq(f.t.Scalar(FILTERED_READ), "bob", "and reads after its workgroup moved to engine version 3");
    CheckEq(SubmittedEngines(f.athena), "(none);" + ATHENA_DUCKDB,
            "naming the engine it selected at ATTACH once the workgroup no longer runs it");
    Check(Contains(f.athena.LastQuery(), "WHERE"), "with the same dialect as before: " + f.athena.LastQuery());
    Rediscover(f.t);
    const auto moved = LogLines(f.t, "Athena query: workgroup 'primary' now reports");
    Check(moved.size() == 1 && Contains(moved[0], "names 'DuckDB' on its submissions"),
          "and the engine change is logged once, naming the engine the submissions now carry");
    Check(LogLines(f.t, SELECTION_LOG).empty(), "without a selection line per rediscovery");
    WorkGroupOn(f.athena, ATHENA_DUCKDB, managed);
    Rediscover(f.t);
    CheckEq(f.t.Scalar(FILTERED_READ), "bob", "and reads after the workgroup moved back to DuckDB");
    CheckEq(SubmittedEngines(f.athena), "(none);" + ATHENA_DUCKDB + ";(none)",
            "naming no engine again once the workgroup runs the one it selected");
    const auto back = LogLines(f.t, "Athena query: workgroup 'primary' now reports");
    Check(back.size() == 2 && Contains(back[0], "names ") != Contains(back[1], "names "),
          "each move logged once, only the move to engine version 3 naming an engine");
  }
}

FED_TEST(SettingCannotRouteAnAthenaDuckDbCatalogToEngineVersion3) {
  struct Route {
    const char *engine;
    bool managed;
  };
  for (const auto &route :
       {Route{duckdb::ATHENA_ENGINE_DUCKDB, true}, Route{duckdb::ATHENA_ENGINE_DUCKDB, false},
        Route{duckdb::ATHENA_ENGINE_VERSION_3, true}, Route{duckdb::ATHENA_ENGINE_VERSION_3, false}}) {
    const string label = string(route.engine) + (route.managed ? ", managed results" : ", S3 bucket");
    Workgroup f(route.engine, route.managed);
    AttachAthena(f.t);
    CheckEq(f.t.Scalar(PASSTHROUGH_READ), "cy", label + ": athena_query runs before the SET");
    f.t.Query("SET athena_engine_version = 'Athena engine version 3'");
    for (const auto &sql : {string(TRINO_ONLY_READ), string(PASSTHROUGH_READ), string(FILTERED_READ),
                            "DESCRIBE " + string(FILTERED_READ), "EXPLAIN " + string(FILTERED_READ)}) {
      const auto error = f.t.QueryError(sql);
      Check(Contains(error, ROUTING_REFUSAL), label + ": refused before submission: " + sql + " -> " + error);
    }
    Check(f.athena.Submissions().size() == 1, label + ": nothing was submitted under the setting");
    f.t.Query("RESET athena_engine_version");
    CheckEq(f.t.Scalar(PASSTHROUGH_READ), "cy", label + ": athena_query runs again after the RESET");
    const string engine = route.engine == string(duckdb::ATHENA_ENGINE_VERSION_3) ? ATHENA_DUCKDB : "(none)";
    CheckEq(SubmittedEngines(f.athena), Repeated(engine, 2), label + ": both executions name the catalog's engine");
  }
}

FED_TEST(RediscoveryRefusedByEnforcementKeepsTheSelection) {
  EngineVersion3Workgroup f(false);
  AttachAthena(f.t);
  f.athena.workgroups["primary"].enforce_configuration = true;
  CheckThrows([&] { Rediscover(f.t); }, "enforces its configuration",
              "a re-discovery after the workgroup turned enforcing is refused as an ATTACH would be");
  const auto error = f.t.QueryError(FILTERED_READ);
  Check(Contains(error, "not supported for workgroups that enforce workgroup configuration") &&
            Contains(f.athena.LastQuery(), "WHERE") && SubmittedEngines(f.athena) == ATHENA_DUCKDB,
        "the catalog keeps its selection, dialect and engine field, so Athena refuses the field with its own error "
        "message "
        "instead of running the DuckDB dialect on engine version 3: " +
            error);
}

FED_TEST(EngineOverrideKeepsTheTwoEngineReadGuardForEverySelection) {
  const string sql = AthenaQueryOf(BehindNestedComments("INSERT INTO sales.orders (id) VALUES (9)"));
  for (const bool managed : {true, false}) {
    for (const string selection : {"automatic", "attach pin", "session"}) {
      EngineSelection f(managed, selection);
      CheckEveryBindingIsRefused(f, sql);
      Check(f.athena.Submissions().empty() && f.athena.S3Gets().empty() && f.athena.StreamGets().empty() &&
                f.athena.Count("GetQueryResults") == 0,
            f.label + ": no statement was submitted and no results were fetched");
      Rediscover(f.t);
      duckdb::Connection second(f.t.db);
      if (f.session) {
        auto setting = second.Query("SET SESSION athena_engine_version = 'DuckDB'");
        Check(!setting->HasError(), f.label + ": the second connection selects DuckDB");
      }
      auto second_prepared = second.Prepare(sql);
      Check(second_prepared->HasError() && Contains(second_prepared->GetError(), "is not a read under both") &&
                f.athena.Submissions().empty(),
            f.label + ": rediscovery and a second connection retain the guard");
      f.athena.effective_engine_override.clear();
      CheckEq(f.t.Scalar(FILTERED_READ), "bob", f.label + ": an ordinary read still answers");
      CheckEq(SubmittedEngines(f.athena), ATHENA_DUCKDB, f.label + ": the read names DuckDB exactly once");
    }
  }
}

FED_TEST(RediscoveryUpdatesTheEngineOverrideReadGuardOnlyOnSuccess) {
  const string sql = AthenaQueryOf(BehindNestedComments("INSERT INTO sales.orders (id) VALUES (9)"));
  for (const bool managed : {true, false}) {
    Workgroup f(ATHENA_DUCKDB, managed);
    AttachAthena(f.t, EngineOption(ATHENA_DUCKDB));
    CheckEq(f.t.Scalar(sql), "1", "a pin matching the discovered workgroup engine permits the dialect read");
    WorkGroupOn(f.athena, duckdb::ATHENA_ENGINE_VERSION_3, managed);
    Rediscover(f.t);
    auto prepared = f.t.con.Prepare(sql);
    Check(prepared->HasError() && Contains(prepared->GetError(), "is not a read under both") &&
              f.athena.Submissions().size() == 1,
          "rediscovering a version 3 workgroup enables the guard before the next statement binds");
    WorkGroupOn(f.athena, duckdb::ATHENA_ENGINE_DUCKDB, managed);
    f.athena.override_op["ListDatabases"] = FakeResponse::Error(400, "InvalidRequestException", "discovery failed");
    CheckThrows([&] { Rediscover(f.t); }, "discovery failed",
                "a failed metadata refresh does not publish engine state");
    prepared = f.t.con.Prepare(sql);
    Check(prepared->HasError() && Contains(prepared->GetError(), "is not a read under both") &&
              f.athena.Submissions().size() == 1,
          "the failed rediscovery retains the last successful workgroup engine and its read guard");
    f.athena.override_op.erase("ListDatabases");
    Rediscover(f.t);
    CheckEq(f.t.Scalar(sql), "1", "a successful rediscovery restores the pin matching the workgroup engine");
    CheckEq(SubmittedEngines(f.athena), Repeated(ATHENA_DUCKDB, 2), "only the two accepted reads were submitted");
  }
}

FED_TEST(UnnamedSubmissionRunOnEngineVersion3IsRefusedOnTheArrowRoute) {
  Workgroup f(ATHENA_DUCKDB, true);
  AttachAthena(f.t);
  CheckEq(f.t.Scalar(PASSTHROUGH_READ), "cy", "a plain DuckDB catalog reads on managed storage");
  f.athena.effective_engine_override = duckdb::ATHENA_ENGINE_VERSION_3;
  const auto error = f.t.QueryError(FILTERED_READ);
  Check(Contains(error,
                 "ran on 'Athena engine version 3' because workgroup 'primary' moved to that engine after this "
                 "catalog was attached to 'DuckDB'") &&
            Contains(error, "names EngineVersion 'DuckDB' on every statement it submits"),
        "the workgroup moved under the catalog: the statement that ran there is refused before its result is read: " +
            error);
  Check(f.athena.StreamGets().size() == 1 && f.athena.Submissions().back().engine_version.empty(),
        "the refused submission named no engine and opened no result stream: " + Routes(f.athena));
  const auto moved = LogLines(f.t, "Athena query: workgroup 'primary' now reports");
  Check(moved.size() == 1 && Contains(moved[0], "names 'DuckDB' on every statement it submits"),
        "the move is logged once, as a rediscovery logs it, naming the engine the submissions now carry");
  f.athena.effective_engine_override.clear();
  CheckEq(f.t.Scalar(FILTERED_READ), "bob", "the statement run again reads");
  Check(f.athena.Submissions().back().engine_version == ATHENA_DUCKDB && f.athena.StreamGets().size() == 2,
        "naming DuckDB from then on, through the Arrow stream as before");
}

FED_TEST(FailedExecutionOnTheMovedWorkgroupWarnsWithTheMismatchText) {
  Workgroup f(ATHENA_DUCKDB, true);
  AttachAthena(f.t);
  f.t.Query("SET enable_logging = true");
  f.t.Query("SET warnings_as_errors = true");
  f.athena.effective_engine_override = duckdb::ATHENA_ENGINE_VERSION_3;
  f.athena.force_state = "FAILED";
  f.athena.force_reason = "SYNTAX_ERROR: line 1:8: mismatched input.";
  const string note =
      "ended FAILED: SYNTAX_ERROR: line 1:8: mismatched input. The execution reports 'Athena engine version 3' "
      "instead of 'DuckDB', so the engine was not honoured.";
  auto error = f.t.QueryError(FILTERED_READ);
  Check(Contains(error, "IO Error") && !Contains(error, "Invalid Input Error") && Contains(error, note) &&
            WarningLogLines(f.t).empty(),
        "with warnings as errors the engine stores no row and the refusal keeps its type and text: " + error);
  f.t.Query("SET warnings_as_errors = false");
  error = f.t.QueryError(FILTERED_READ);
  const auto warnings = WarningLogLines(f.t);
  Check(f.athena.Submissions().back().engine_version == ATHENA_DUCKDB && warnings.size() == 1 &&
            Contains(error, note) && Contains(warnings[0], "execution qid-2 failed and reported a different engine") &&
            !Contains(warnings[0], f.athena.force_reason),
        "the unstored row still armed the override; the caller keeps the detail and the next warning names only the "
        "execution and mismatch: " +
            Joined(warnings));
}

FED_TEST(FailedMetadataDiscoveryKeepsEngineMismatchWithWarningsAsErrors) {
  for (const bool warnings_as_errors : {false, true}) {
    for (const bool mismatch : {false, true}) {
      FailingMirrorDiscovery f(warnings_as_errors, mismatch);
      auto result = f.t.con.Query("DESCRIBE ath.sales.mirror");
      const string outcome = result->HasError() ? result->GetError() : Joined(RenderRows(*result));
      if (mismatch || warnings_as_errors) {
        Check(result->HasError() && Contains(outcome, "IO Error: Athena query: execution qid-") &&
                  Contains(outcome, "ended FAILED: metadata failure") && !Contains(outcome, "Invalid Input") &&
                  Contains(outcome, "so the engine was not honoured.") == mismatch,
              mismatch
                  ? "metadata from a failed execution on the wrong engine is refused with either warning policy: " +
                        outcome
                  : "with warnings as errors an ordinary metadata failure fails the statement with its own error: " +
                        outcome);
      } else {
        Check(!result->HasError() && Contains(outcome, "id|INTEGER|") && Contains(outcome, "tm|VARCHAR|"),
              "an ordinary metadata failure retains the Glue declarations while warnings are not promoted: " + outcome);
      }
      Check(f.athena.Submissions().size() == 1 && Contains(f.athena.LastQuery(), "WHERE 1 = 0") &&
                f.athena.Count("GetQueryResults") == 0 && f.athena.S3Gets().empty(),
            "the metadata execution failed before any result was read");
      Check(WarningLogLines(f.t).size() == (warnings_as_errors ? 0 : 1),
            "the actual engine logger stores the warning only when it is not promoted to an error");
      f.athena.force_state.clear();
      f.athena.effective_engine_override.clear();
      CheckEq(f.t.Described("ath.sales.mirror"), "id|INTEGER;tm|TIME",
              "a later successful discovery adopts the engine types after either failure");
    }
  }
}

FED_TEST(PromotedWarningsLeaveAnUnloggedProbeFailureToTheGlueTypes) {
  Workgroup f(ATHENA_DUCKDB, false);
  auto table = Table("mirror", {{"id", "int"}, {"tm", "string"}});
  table.parameters_json = "{\"table_type\":\"ICEBERG\"}";
  f.athena.AddTable("sales", table, "SELECT 1 AS id, TIME '12:34:56' AS tm");
  AttachAthena(f.t);
  NoPushdown(f.t);
  f.t.Query("SET warnings_as_errors = true");
  f.t.Query("SET enable_logging = false");
  f.athena.force_state = "FAILED";
  f.athena.force_reason = "metadata failure";
  CheckEq(f.t.Described("ath.sales.mirror"), "id|INTEGER;tm|VARCHAR",
          "with logging off the engine promotes nothing, so the failed probe keeps the Glue types as before");
  Check(f.athena.Submissions().size() == 1 && Contains(f.athena.LastQuery(), "WHERE 1 = 0") &&
            f.t.Scalar("SELECT current_setting('warnings_as_errors')") == "true",
        "the probe ran once and failed while the setting stayed on");
}

FED_TEST(MoveToAnEnforcingEngineVersion3WorkgroupIsRefusedByAthenaOnTheNextStatement) {
  Workgroup f(ATHENA_DUCKDB, true);
  AttachAthena(f.t);
  auto &workgroup = f.athena.workgroups["primary"];
  workgroup.effective_engine = duckdb::ATHENA_ENGINE_VERSION_3;
  workgroup.enforce_configuration = true;
  const auto moved = f.t.QueryError(FILTERED_READ);
  Check(Contains(moved, "moved to that engine after this catalog was attached") &&
            !Contains(moved, "run the statement again") && !Contains(moved, "when it was attached"),
        "the statement that ran after the move is refused unread; the message promises no re-run, since a write would "
        "run twice and an enforcing workgroup refuses the named engine: " +
            moved);
  const auto refused = f.t.QueryError(FILTERED_READ);
  Check(Contains(refused, "is not supported for workgroups that enforce workgroup configuration") &&
            Contains(refused,
                     "Use a workgroup that supports \'DuckDB\' and query-level engine selection, since this catalog "
                     "selected \'DuckDB\' because its workgroup runs engine version 3.") &&
            f.athena.Submissions().back().engine_version == ATHENA_DUCKDB && f.athena.StreamGets().empty(),
        "the next statement names DuckDB, Athena refuses it with its own error message, and the advice claims "
        "nothing "
        "about enforcement: " +
            refused);
}

FED_TEST(ASecondConnectionSeesTheOverrideAnotherConnectionsRefusalArmed) {
  Workgroup f(ATHENA_DUCKDB, true);
  AttachAthena(f.t);
  duckdb::Connection second(f.t.db);
  second.Query("SET athena_engine_version = 'DuckDB'");
  const auto hidden = AthenaQueryOf(BehindNestedComments("INSERT INTO sales.orders (id) VALUES (9)"));
  CheckEq(ValueAt(*second.Query(hidden), 0, 0).ToString(), "1",
          "a session pin on the second connection makes its selection stable, so the ambiguous read passes the guard");
  CheckEq(SubmittedEngines(f.athena), ATHENA_DUCKDB, "and its submission named the pinned engine");
  f.athena.workgroups["primary"].effective_engine = duckdb::ATHENA_ENGINE_VERSION_3;
  Check(Contains(f.t.QueryError(FILTERED_READ), "moved to that engine after this catalog was attached"),
        "the first connection's unnamed statement runs on engine version 3 and is refused");
  second.Query("RESET athena_engine_version");
  auto read = second.Query(FILTERED_READ);
  Check(!read->HasError() && ValueAt(*read, 0, 0).ToString() == "bob" &&
            f.athena.Submissions().back().engine_version == ATHENA_DUCKDB,
        "with its own pin reset the second connection still names DuckDB: the catalog's selection is shared");
  second.Query("SET athena_engine_version = 'DuckDB'");
  const auto refused = second.Query(hidden)->GetError();
  Check(Contains(refused, "is not a read under both"),
        "with the same pin as before the move, the ambiguous read is now refused: the workgroup engine the refusal "
        "stored is shared, and it alone changed: " +
            refused);
  Check(
      LogLines(f.t, "Athena query: workgroup 'primary' now reports").size() == 1 && f.athena.Count("GetWorkGroup") == 1,
      "the move was logged once and nothing rediscovered the workgroup");
}

FED_TEST(SuccessfulEngineOverrideDoesNotRediscoverTheWorkgroupEngine) {
  for (const bool managed : {false, true}) {
    Workgroup f(ATHENA_DUCKDB, managed);
    AttachAthena(f.t);
    auto &workgroup = f.athena.workgroups["primary"];
    workgroup.effective_engine = duckdb::ATHENA_ENGINE_VERSION_3;
    Check(Contains(f.t.QueryError(FILTERED_READ), "moved to that engine"),
          "the unnamed execution detects the workgroup move");
    f.t.Query("SET SESSION athena_engine_version = 'DuckDB'");
    const auto ambiguous = AthenaQueryOf(BehindNestedComments("INSERT INTO sales.orders (id) VALUES (9)"));
    for (const auto &engine : {string(duckdb::ATHENA_ENGINE_VERSION_3), ATHENA_DUCKDB}) {
      workgroup.effective_engine = engine;
      CheckEq(f.t.Scalar(FILTERED_READ), "bob", "the explicit override succeeds while the workgroup reports " + engine);
      const auto before = f.athena.Submissions().size();
      Check(Contains(f.t.QueryError(ambiguous), "is not a read under both") && f.athena.Submissions().size() == before,
            "the successful V4 execution does not change the discovered workgroup engine");
    }
    Check(f.athena.Count("GetWorkGroup") == 1, "query execution does not rediscover the workgroup");
    Rediscover(f.t);
    CheckEq(f.t.Scalar(ambiguous), "1", "rediscovery restores single-engine classification for the matching pin");
    Check(f.athena.Count("GetWorkGroup") == 2, "the explicit rediscovery reads the workgroup once");
  }
}

FED_TEST(SelectedEngineRefusedWhenAthenaRunsTheWorkgroupsEngineInstead) {
  for (const bool managed : {true, false}) {
    const string route = managed ? "managed results" : "S3 result bucket";
    EngineVersion3Workgroup f(managed);
    AttachAthena(f.t);
    f.athena.effective_engine_override = "Athena engine version 3";
    const auto error = f.t.QueryError(FILTERED_READ);
    Check(Contains(error, "ran on 'Athena engine version 3' although the submission named EngineVersion 'DuckDB'") &&
              Contains(error, "Use a workgroup that supports \'DuckDB\'"),
          route + ": an account that ignores the engine field is refused before any result is read: " + error);
    Check(f.athena.Submissions().size() == 1 && f.athena.S3Gets().empty() && f.athena.StreamGets().empty(),
          route + ": one submission, nothing read: " + Routes(f.athena));
  }
}

FED_TEST(DuckDbOptionPinsAgainstTheSettingOnAnEngineVersion3Workgroup) {
  EngineVersion3Workgroup f(false);
  AttachAthena(f.t, EngineOption(ATHENA_DUCKDB));
  f.t.Query("SET athena_engine_version = 'Athena engine version 3'");
  CheckEq(f.t.Scalar(FILTERED_READ), "bob", "the pinned catalog reads under a setting naming engine version 3");
  CheckEq(SubmittedEngines(f.athena), ATHENA_DUCKDB, "and the pin rides the submission, as on any pinned catalog");
}

FED_TEST(SettingNamedBeforeAttachRefusesTheSelectedCatalogAfterIt) {
  EngineVersion3Workgroup f(true);
  f.t.Query("SET athena_engine_version = 'Athena engine version 3'");
  AttachAthena(f.t);
  const auto error = f.t.QueryError(FILTERED_READ);
  Check(Contains(error, ROUTING_REFUSAL) && f.athena.Submissions().empty(),
        "the setting is not checked at ATTACH, and the first statement is refused naming the way out: " + error);
  f.t.Query("RESET athena_engine_version");
  CheckEq(f.t.Scalar(FILTERED_READ), "bob", "after the RESET the selected catalog reads");
  CheckEq(SubmittedEngines(f.athena), ATHENA_DUCKDB, "on DuckDB");
}

FED_TEST(GlobalSettingRefusesEveryConnectionUntilResetGlobal) {
  Workgroup f(ATHENA_DUCKDB, true);
  AttachAthena(f.t);
  f.t.Query("SET GLOBAL athena_engine_version = 'Athena engine version 3'");
  duckdb::Connection other(f.t.db);
  auto result = other.Query(FILTERED_READ);
  Check(Contains(f.t.QueryError(FILTERED_READ), "RESET GLOBAL after a SET GLOBAL") && result->HasError() &&
            Contains(result->GetError(), ROUTING_REFUSAL) && f.athena.Submissions().empty(),
        "a GLOBAL setting refuses both connections and the message names the RESET GLOBAL: " +
            (result->HasError() ? result->GetError() : string()));
  f.t.Query("RESET GLOBAL athena_engine_version");
  CheckEq(f.t.Scalar(FILTERED_READ), "bob", "RESET GLOBAL restores the catalog");
  result = other.Query(FILTERED_READ);
  Check(!result->HasError(), "in every connection");
}

FED_TEST(SelectedEngineRendersTimeTravelInItsOwnSpelling) {
  EngineVersion3Workgroup f(true);
  AttachAthena(f.t);
  f.t.QueryError("SELECT * FROM ath.sales.orders AT (VERSION => 5)");
  Check(Contains(f.athena.LastQuery(), "AT (VERSION => 5)") && !Contains(f.athena.LastQuery(), "FOR VERSION AS OF"),
        "the selected catalog spells time travel as DuckDB does: " + f.athena.LastQuery());
  CheckEq(SubmittedEngines(f.athena), ATHENA_DUCKDB,
          "and names that engine for snapshot discovery, whose failure prevents the fragment");
}

FED_TEST(ReadBackRefusalNamesResetGlobalOnASettingRoutedCatalog) {
  Workgroup f(ATHENA_DUCKDB, false);
  AttachAthena(f.t);
  f.t.Query("SET athena_engine_version = 'DuckDB'");
  f.athena.effective_engine_override = duckdb::ATHENA_ENGINE_VERSION_3;
  const auto error = f.t.QueryError(FILTERED_READ);
  Check(Contains(error, "ran on 'Athena engine version 3' although the submission named EngineVersion 'DuckDB'") &&
            Contains(error, "RESET athena_engine_version, with RESET GLOBAL after a SET GLOBAL.") &&
            !Contains(error, "ATTACH with"),
        "a catalog the setting routed is told to RESET, GLOBAL included, and not to re-ATTACH: " + error);
}

FED_TEST(PlainAthenaDuckDbCatalogKeepsThePinAdviceInTheReadGuard) {
  Workgroup f(ATHENA_DUCKDB, true);
  AttachAthena(f.t);
  const auto error = f.t.QueryError(AthenaQueryOf(BehindNestedComments("INSERT INTO sales.orders (id) VALUES (9)")));
  Check(Contains(error, "is not a read under both") &&
            Contains(error, "pin the engine with EngineVersion 'DuckDB' on ATTACH") && f.athena.Submissions().empty(),
        "with no override in play the guard still names the pin as the way to single-engine classification: " + error);
}

FED_TEST(PinnedCatalogOnADuckDbWorkgroupNamesDuckDbOnEveryRoute) {
  for (const bool managed : {true, false}) {
    const string route = managed ? "managed results" : "S3 result bucket";
    Workgroup f("DuckDB", managed, true);
    AttachAthena(f.t, EngineOption("DuckDB"));
    f.t.Query("PREPARE by_id AS SELECT name FROM ath.sales.orders WHERE id = $1");
    CheckEq(f.t.Scalar("EXECUTE by_id(2)"), "bob", route + ": EXECUTE answers");
    CheckEq(f.t.Scalar("EXECUTE by_id(3)"), "cy", route + ": and again");
    f.t.Query("SET athena_engine_version = 'DuckDB'");
    CheckEq(f.t.Scalar(FILTERED_READ), "bob", route + ": a read under the setting answers");
    f.t.Query("RESET athena_engine_version");
    CheckEq(f.t.Scalar(PASSTHROUGH_READ), "cy", route + ": athena_query answers after the RESET");
    CheckEq(SubmittedEngines(f.athena), Repeated("DuckDB", 4),
            route + ": the two EXECUTEs, the read and athena_query submit once each, every submission naming 'DuckDB'");
    const bool arrow_route = !f.athena.StreamGets().empty() && f.athena.S3Gets().empty();
    const bool file_route = f.athena.StreamGets().empty() && !f.athena.S3Gets().empty();
    Check(managed ? arrow_route : file_route, route + ": results take the DuckDB route: " + Routes(f.athena));
  }
}
