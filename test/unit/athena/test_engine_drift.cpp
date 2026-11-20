// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "duckdb/common/string_util.hpp"
#include "mock_athena.hpp"
#include "source/result_source.hpp"

using namespace fedtest;
using std::string;

namespace {

struct EngineDriftFixture {
  explicit EngineDriftFixture(const string &route) : athena(t) {
    WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, route == "v4_arrow");
    AddOrders(athena);
    FastPolling(t);
    AttachAthena(t);
  }

  string AmbiguousRead() const { return BehindNestedComments("INSERT INTO sales.orders (id) VALUES (9)"); }

  void SwitchEngine() { WorkGroupOn(athena, duckdb::ATHENA_ENGINE_VERSION_3, false); }

  FedTestDB t;
  MockAthena athena;
};

}

FED_TEST(UnpinnedReadsRefuseEngineDisagreementBeforeSubmission) {
  for (const string route : {"v4_csv", "v4_arrow"}) {
    EngineDriftFixture f(route);
    f.SwitchEngine();
    const string sql = AthenaQueryOf(f.AmbiguousRead());
    auto prepared = f.t.con.Prepare(sql);
    Check(prepared->HasError() && Contains(prepared->GetError(), "is not a read under both"),
          route + ": PREPARE refuses SQL the new engine could execute as a write");
    for (const string &operation : {sql, "EXPLAIN " + sql, "DESCRIBE " + sql, sql + " WHERE false", sql + " LIMIT 0"}) {
      auto result = f.t.con.Query(operation);
      Check(result->HasError() && Contains(result->GetError(), "is not a read under both"),
            route + ": binding refuses the engine disagreement");
    }
    Check(f.athena.Submissions().empty(), route + ": neither preparation nor execution submitted the hidden write");
    Check(f.athena.Count("GetQueryResults") == 0 && f.athena.S3Gets().empty() && f.athena.StreamGets().empty(),
          route + ": refusal does not fetch results");
  }
}

FED_TEST(UnpinnedReadsRefuseHiddenPreparedExecution) {
  EngineDriftFixture f("v4_csv");
  f.athena.prepared_statements["writes"] = "INSERT INTO sales.orders (id) VALUES (9)";
  f.SwitchEngine();
  auto prepared = f.t.con.Prepare(AthenaQueryOf(BehindNestedComments("EXECUTE writes")));
  Check(prepared->HasError() && Contains(prepared->GetError(), "is not a read under both"),
        "a mutable prepared statement cannot hide behind the cached engine's comments");
  Check(f.athena.Submissions().empty() && f.athena.Count("GetPreparedStatement") == 0,
        "the alternate EXECUTE interpretation refuses without submitting or resolving its mutable text");
}

FED_TEST(UnpinnedReadsKeepOrdinaryCommentsAndReadDisagreements) {
  for (const string route : {"v4_csv", "v4_arrow"}) {
    EngineDriftFixture f(route);
    for (const string sql :
         {"-- note\n/* note */ SELECT 1", "SELECT '/* text */' AS s", "/* /* */ SELECT 1 AS n -- */ SELECT 2 AS n"}) {
      auto result =
          f.t.con.Query("SELECT * FROM athena_query('ath', '" + duckdb::StringUtil::Replace(sql, "'", "''") + "')");
      Check(!result->HasError(), route + ": SQL both engines classify as reads remains accepted");
      CheckEq(f.athena.LastQuery(), sql, route + ": accepted SQL is sent unchanged");
    }
    Check(f.athena.Submissions().size() == 3, route + ": each accepted read executes once");
  }
}

FED_TEST(EnginePinPreservesDialectReadsAndResetRestoresGuard) {
  EngineDriftFixture f("v4_csv");
  const string sql = AthenaQueryOf(f.AmbiguousRead());
  f.t.Query("SET athena_engine_version = '" + string(duckdb::ATHENA_ENGINE_DUCKDB) + "'");
  f.SwitchEngine();
  CheckEq(f.t.Scalar(sql), "1", "an explicit pin keeps the selected engine's comment interpretation");
  Check(f.athena.Submissions().size() == 1 &&
            f.athena.Submissions().back().engine_version == duckdb::ATHENA_ENGINE_DUCKDB,
        "the selected engine is included in the actual submission");
  f.t.Query("RESET athena_engine_version");
  auto prepared = f.t.con.Prepare(sql);
  Check(prepared->HasError() && Contains(prepared->GetError(), "is not a read under both"),
        "RESET restores the guard on the same attachment");
  Check(f.athena.Submissions().size() == 1, "the unpinned read does not submit");
}

FED_TEST(AttachEnginePinTakesPrecedenceForDialectReads) {
  EngineDriftFixture f("v4_csv");
  f.t.Query("DETACH ath");
  AttachAthena(f.t, "EngineVersion '" + string(duckdb::ATHENA_ENGINE_DUCKDB) + "'");
  f.t.Query("SET athena_engine_version = '" + string(duckdb::ATHENA_ENGINE_VERSION_3) + "'");
  f.SwitchEngine();
  CheckEq(f.t.Scalar(AthenaQueryOf(f.AmbiguousRead())), "1", "the attach pin preserves the V4 read");
  Check(f.athena.Submissions().size() == 1 &&
            f.athena.Submissions().back().engine_version == duckdb::ATHENA_ENGINE_DUCKDB,
        "the attach pin wins over the session setting and changed workgroup engine");
}

FED_TEST(PreparedDialectReadDoesNotResubmitAfterEnginePinReset) {
  EngineDriftFixture f("v4_csv");
  f.t.Query("SET athena_engine_version = '" + string(duckdb::ATHENA_ENGINE_DUCKDB) + "'");
  auto prepared = f.t.con.Prepare(AthenaQueryOf(f.AmbiguousRead()));
  Check(!prepared->HasError() && f.athena.Submissions().size() == 1,
        "preparation obtains the read schema using the explicit engine pin");
  f.t.Query("RESET athena_engine_version");
  f.SwitchEngine();
  auto result = prepared->Execute();
  Check(!result->HasError() || Contains(result->GetError(), "is not a read under both"),
        "execution either consumes the pinned result or refuses an unpinned rebind");
  Check(f.athena.Submissions().size() == 1, "execution cannot resubmit the ambiguous read without its engine pin");
}

FED_TEST(EngineVersion3OnlySyntaxIsRefusedWhenAthenaDuckDbCannotClassifyIt) {
  FedTestDB t;
  duckdb::FederationAthenaConfig config;
  const string sql = "SELECT CAST(name AS ARRAY(VARCHAR)) FROM sales.orders";
  CheckThrows(
      [&] { duckdb::FederationAthenaStatementWrites(t.Context(), config, duckdb::AthenaEngineVersion::V3, sql, {}); },
      "is not a read under both", "unclassified alternate syntax refuses before submission");
}

FED_TEST(GlobalEngineSelectionStillRequiresBothReadClassifications) {
  EngineDriftFixture f("v4_csv");
  const string sql = AthenaQueryOf(f.AmbiguousRead());
  f.t.Query("SET GLOBAL athena_engine_version = '" + string(duckdb::ATHENA_ENGINE_DUCKDB) + "'");
  auto prepared = f.t.con.Prepare(sql);
  Check(prepared->HasError() && Contains(prepared->GetError(), "is not a read under both"),
        "a globally selected engine can change from another connection, so it does not bypass the guard");
  Check(f.athena.Submissions().empty(), "the global selection did not allow a bind-time submission");
  f.t.Query("SET SESSION athena_engine_version = '" + string(duckdb::ATHENA_ENGINE_DUCKDB) + "'");
  f.t.Query("SET GLOBAL athena_engine_version = '" + string(duckdb::ATHENA_ENGINE_VERSION_3) + "'");
  CheckEq(f.t.Scalar(sql), "1", "the connection-local selection remains stable when the global engine changes");
  Check(f.athena.Submissions().size() == 1 &&
            f.athena.Submissions().back().engine_version == duckdb::ATHENA_ENGINE_DUCKDB,
        "the stable connection-local engine is included in the submission");
}

FED_TEST(PreparedStreamReadsRebindAfterEngineSelectionChanges) {
  for (const bool warm_cache : {false, true}) {
    for (const bool reset : {false, true}) {
      EngineDriftFixture f("v4_arrow");
      f.t.Query("SET SESSION athena_engine_version = 'Athena DuckDB'");
      const string sql = AthenaQueryOf(f.AmbiguousRead());
      if (warm_cache) {
        CheckEq(f.t.Scalar(sql), "1", "the first read populates the stream schema cache");
      }
      auto prepared = f.t.con.Prepare(sql);
      Check(!prepared->HasError(), "the pinned stream read can be prepared");
      Check(f.athena.Submissions().size() == 1, warm_cache ? "cached schema lets PREPARE bind without a new submission"
                                                           : "cold PREPARE submits once to obtain its schema");
      if (reset) {
        f.t.Query("RESET athena_engine_version");
      } else {
        f.t.Query("SET SESSION athena_engine_version = 'Athena engine version 3'");
      }
      f.SwitchEngine();
      for (int execution = 0; execution < 2; execution++) {
        auto result = prepared->Execute();
        Check(result->HasError() && Contains(result->GetError(), reset ? "is not a read under both"
                                                                       : "the catalog attached on Athena DuckDB"),
              reset ? "prepared execution rebinds and refuses the unpinned ambiguity"
                    : "with engine version 3 selected, prepared execution rebinds and is refused, since the catalog is "
                      "attached to Athena DuckDB: " +
                          result->GetError());
      }
      Check(f.athena.Submissions().size() == 1, "neither prepared execution submits anything");
    }
  }
}
