// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <stdexcept>

#include "duckdb/main/config.hpp"
#include "nanoarrow/nanoarrow.h"
#include "nanoarrow/nanoarrow_ipc.h"
#include "source/type_registry.hpp"
#include "test_source.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

const string ZONED_FIRST = "2024-01-02 03:04:05";
const string ZONED_SECOND = "2024-01-03 03:04:05";
const string ZONED_FIRST_UTC = ZONED_FIRST + "+00";
const string ZONED_SECOND_UTC = ZONED_SECOND + "+00";
const string ZONED_FIRST_IN_LOS_ANGELES = "2024-01-01 19:04:05-08";
const string ZONED_DDL = "CREATE TABLE z (k INTEGER, ts TIMESTAMPTZ, n TIMESTAMP); INSERT INTO z VALUES (1, '" +
                         ZONED_FIRST_UTC + "', '" + ZONED_FIRST + "'), (2, '" + ZONED_SECOND_UTC + "', '" +
                         ZONED_SECOND + "')";
const TableSpec ZONED_SPEC{"", "z", "k INTEGER, ts TIMESTAMP, n TIMESTAMP", optional_idx(2)};
const string ZONED_DECLARED_BY_ENGINE = "k|INTEGER;ts|TIMESTAMP WITH TIME ZONE;n|TIMESTAMP";

string ZeroColumnIpc() {
  ArrowSchema schema;
  ArrowSchemaInit(&schema);
  ArrowSchemaSetTypeStruct(&schema, 0);
  ArrowBuffer buffer;
  ArrowBufferInit(&buffer);
  ArrowIpcOutputStream output;
  ArrowIpcWriter writer;
  ArrowError error;
  if (ArrowIpcOutputStreamInitBuffer(&output, &buffer) != NANOARROW_OK ||
      ArrowIpcWriterInit(&writer, &output) != NANOARROW_OK) {
    throw std::runtime_error("ZeroColumnIpc: could not set up the IPC writer");
  }
  if (ArrowIpcWriterWriteSchema(&writer, &schema, &error) != NANOARROW_OK ||
      ArrowIpcWriterWriteArrayView(&writer, nullptr, &error) != NANOARROW_OK) {
    throw std::runtime_error(string("ZeroColumnIpc: write failed: ") + error.message);
  }
  string bytes(reinterpret_cast<const char *>(buffer.data), static_cast<size_t>(buffer.size_bytes));
  ArrowIpcWriterReset(&writer);
  ArrowBufferReset(&buffer);
  schema.release(&schema);
  return bytes;
}

struct OneTable {
  FedTestDB t;
  TestWorld world;
  OneTable(const string &remote_ddl, const TableSpec &spec) {
    world.Install(t);
    world.Remote(remote_ddl);
    auto copy = spec;
    world.discover = [copy](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                            optional_ptr<ClientContext>) { AddTable(catalog, state, copy); };
    AttachTest(t);
    NoPushdown(t);
  }
};

void ArriveSpelledOnly(OneTable &s, const fedtest::FieldMetadata &metadata) {
  s.world.stream_override = [&s, metadata](const string &sql) {
    return ArrowIpcFromQuery(*s.world.remote_con, sql, metadata);
  };
}

}

FED_TEST(ScanFallbackReadsTheWholeTable) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  StandardWorld(world);
  AttachTest(t);
  NoPushdown(t);
  auto rows = t.Rows("SELECT id, name FROM c.t ORDER BY id");
  Check(rows.size() == 3 && rows[0] == "1|a", "the scan fallback returns the table's rows");
  Check(world.Fragments().empty(), "nothing was pushed");
  auto streams = world.StreamSql();
  Check(!streams.empty() && streams.back() == "SELECT * FROM main.t",
        "the stream reads the table whole: " + (streams.empty() ? "" : streams.back()));
  CheckEq(t.Scalar("SELECT sum(amount) FROM c.sales.orders"), "12", "a namespaced table");
  CheckEq(world.StreamSql().back(), "SELECT * FROM sales.orders", "qualified by its declared namespace");
  CheckEq(t.Scalar("SELECT count(*) FROM c.v"), "3", "a view reads its backing entry");
  CheckEq(world.StreamSql().back(), "SELECT * FROM main.v", "which names the view at the source");
  auto described = t.Rows("DESCRIBE SELECT * FROM c.t");
  Check(described.size() == 2, "DESCRIBE over the scan");
  Check(!described.empty() && Contains(described[0], "|PRI|"),
        "DESCRIBE reads the key column off the base table the scan names");
}

FED_TEST(ScanFallbackQuotesEveryMappedNameComponent) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  world.discover = [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                      optional_ptr<ClientContext>) {
    AddTable(catalog, state, TableSpec{"my schema", "my table", "a INTEGER"});
    state.schema_origins["my schema"] = FederationSchemaOrigin{"my cat", "my db"};
  };
  world.stream_override = [&world](const string &) { return world.RemoteIpc("SELECT 1 AS a"); };
  AttachTest(t);
  NoPushdown(t);
  CheckEq(t.Scalar("SELECT a FROM c.\"my schema\".\"my table\""), "1", "a table mapped to a remote catalog scans");
  CheckEq(world.StreamSql().back(), "SELECT * FROM \"my cat\".\"my db\".\"my table\"",
          "the stream quotes every component of the mapped name");
}

FED_TEST(ScanFallbackQualifiesAPlainSchemaWithTheContextCatalog) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  StandardWorld(world);
  world.plain_schema_catalog = "awsdatacatalog";
  world.stream_override = [&world](const string &) { return world.RemoteIpc("SELECT * FROM sales.orders"); };
  AttachTest(t);
  NoPushdown(t);
  CheckEq(t.Scalar("SELECT sum(amount) FROM c.sales.orders"), "12", "a namespaced table scans under a context catalog");
  CheckEq(world.StreamSql().back(), "SELECT * FROM awsdatacatalog.sales.orders",
          "a schema with no origin is qualified by the context catalog on the wire");
}

FED_TEST(ScanFallbackWhenTheSourceTakesNoFragment) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  StandardWorld(world);
  world.fragment_refusal = [](const QueryNode &) { return string("every fragment"); };
  AttachTest(t);
  CheckEq(t.Scalar("SELECT count(*) FROM c.t WHERE id > 1"), "2", "the local engine filters a whole-table read");
  Check(world.Fragments().empty(), "a source that takes no fragment gets none");
  Check(AnyContains(world.StreamSql(), "SELECT * FROM main.t"), "the table was read whole");
}

FED_TEST(ScanFallbackAsksForEnumAndTimetzAsText) {
  OneTable s(
      "CREATE TYPE mood AS ENUM ('sad', 'ok'); CREATE TABLE e (k INTEGER, m mood, ts TIMETZ, h HUGEINT);"
      "INSERT INTO e VALUES (1, 'ok', '10:00:00+02', 12345678901234567890)",
      TableSpec{"", "e", "k INTEGER, m ENUM('sad', 'ok'), ts TIMETZ, h HUGEINT", optional_idx(1)});
  auto rows = s.t.Rows("SELECT k, m::VARCHAR, ts, h FROM c.e");
  Check(rows.size() == 1, "one row");
  if (!rows.empty()) {
    CheckEq(rows[0], "1|ok|10:00:00+02|12345678901234567890", "every declared type arrives as itself");
  }
  auto streams = s.world.StreamSql();
  Check(!streams.empty() && Contains(streams.back(), "CAST(m AS VARCHAR) AS m") &&
            Contains(streams.back(), "CAST(ts AS VARCHAR) AS ts") && Contains(streams.back(), " h FROM main.e"),
        "ENUM and TIMETZ are asked for as text, the rest by name: " + (streams.empty() ? "" : streams.back()));
}

FED_TEST(ScanFallbackRefusesAWidthMismatch) {
  OneTable s("CREATE TABLE w (a INTEGER, b INTEGER)", TableSpec{"", "w", "a INTEGER, b INTEGER, c INTEGER"});
  auto error = s.t.QueryError("SELECT * FROM c.w");
  Check(
      Contains(error, "cannot read table 'w' by column position: it is declared with 3 columns but Athena returned 2"),
      "the width check names both counts: " + error);
}

FED_TEST(ScanFallbackRefusesANameMismatch) {
  OneTable s("CREATE TABLE n (a INTEGER, b INTEGER)", TableSpec{"", "n", "a INTEGER, x INTEGER"});
  auto error = s.t.QueryError("SELECT * FROM c.n");
  Check(Contains(error, "column 1 is declared 'x' but Athena returned 'b'"), "the name check: " + error);
}

FED_TEST(ScanFallbackRefusesATypeMismatch) {
  OneTable s("CREATE TABLE ty (a VARCHAR)", TableSpec{"", "ty", "a INTEGER"});
  auto error = s.t.QueryError("SELECT * FROM c.ty");
  Check(Contains(error,
                 "Invalid Input Error: Athena scan: cannot read table 'ty' without pushdown: column 'a' is declared "
                 "INTEGER but arrives as VARCHAR"),
        "the type check, refused as invalid input like the name check: " + error);
}

FED_TEST(ScanFallbackAdoptsAnIntegerOfAnotherWidth) {
  OneTable s("CREATE TABLE ty (a BIGINT); INSERT INTO ty VALUES (3000000000)", TableSpec{"", "ty", "a INTEGER"});
  CheckEq(Joined(s.t.Rows("SELECT a, typeof(a) FROM c.ty")), "3000000000|BIGINT",
          "a read bound from the wire takes the engine's integer width");
  CheckEq(s.t.Described("c.ty"), "a|BIGINT", "and the catalog entry adopts it");
}

FED_TEST(ScanFallbackUnresolvableDeclaredTypeIsRefusedByType) {
  OneTable s("CREATE TABLE u (a INTEGER, w INTEGER); INSERT INTO u VALUES (1, 2)",
             TableSpec{"", "u", "a INTEGER, w nosuchtype_s"});
  s.t.Query("CALL enable_logging('athena')");
  auto error = s.t.QueryError("SELECT * FROM c.u");
  Check(Contains(error, "column 'w' is declared") || Contains(error, "nosuchtype_s"),
        "a column whose type does not resolve cannot be scanned: " + error);
  const string traced =
      "SELECT message FROM duckdb_logs WHERE message LIKE 'Athena: skipped resolving a declared type%' ORDER BY "
      "timestamp";
  Check(s.t.Rows(traced).empty(), "nothing is traced with the gate off");
  s.t.Query("CALL enable_logging('athena')");
  s.t.Query("SET logging_level = 'trace'");
  s.t.QueryError("SELECT * FROM c.u");
  auto lines = s.t.Rows(traced);
  Check(!lines.empty() && lines[0] == "Athena: skipped resolving a declared type after a recoverable failure",
        "the whole-table scan traces the skipped resolution without source metadata: " +
            (lines.empty() ? string("<none>") : lines[0]));
}

FED_TEST(ScanFallbackWorkerFaultAcrossTheStatementLifecycle) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  StandardWorld(world);
  AttachTest(t);
  NoPushdown(t);
  t.Query("SET threads = 1");
  CheckEq(t.Scalar("SELECT count(*) FROM c.t"), "3", "the scan answers before any failure");
  world.stream_override = [](const string &) -> string {
    throw IOException("fedtest: plain failure on the reader thread");
  };
  auto error = t.QueryError("SELECT count(*) FROM c.t");
  Check(Contains(error, "IO Error") && Contains(error, "fedtest: plain failure on the reader thread"),
        "a plain failure on the reader thread keeps its words and stays an IO error: " + error);
  world.stream_override = nullptr;
  CheckEq(t.Scalar("SELECT count(*) FROM c.t"), "3", "the same scan answers again after a plain failure");
  world.stream_override = [](const string &) -> string {
    throw InternalException("fedtest: engine fault on the reader thread");
  };
  error = t.QueryError("SELECT count(*) FROM c.t");
  Check(Contains(error, "INTERNAL") && Contains(error, "fedtest: engine fault on the reader thread"),
        "an engine fault on the reader thread fails the statement as itself: " + error);
  Check(!Contains(error, "IO Error"), "not as an IO error: " + error);
  error = t.QueryError("SELECT 1");
  Check(Contains(error, "invalidated"),
        "and, as DuckDB does for an internal fault it meets on the statement thread, the instance is invalidated: " +
            error);
}

FED_TEST(ScanFallbackRefusesAZeroColumnAnswer) {
  OneTable s("CREATE TABLE z (a INTEGER)", TableSpec{"", "z", "a INTEGER"});
  s.world.stream_override = [](const string &) { return ZeroColumnIpc(); };
  auto error = s.t.QueryError("SELECT * FROM c.z");
  Check(Contains(error, "table 'z' at endpoint 'fedtest://src' returned no columns"), "zero columns: " + error);
}

FED_TEST(ScanFallbackBoundTypesAndConstraints) {
  TableSpec spec{"", "b", "a INTEGER, d DECIMAL(10,2)", optional_idx(2)};
  spec.bound = true;
  spec.not_null_index = 0;
  OneTable s("CREATE TABLE b (a INTEGER, d DECIMAL(10,2)); INSERT INTO b VALUES (1, 1.50), (2, 2.25)", spec);
  CheckEq(s.t.Scalar("SELECT sum(d) FROM c.b"), "3.75", "already-bound declared types scan as declared");
  CheckEq(s.t.Scalar("SELECT index_count FROM duckdb_tables() WHERE database_name = 'c'"), "0",
          "a NOT NULL constraint is not an index");
}

FED_TEST(ScanFallbackViewWithoutTableInfo) {
  FedTestDB t;
  TestWorld world;
  world.Install(t);
  world.Remote("CREATE TABLE base (x INTEGER); INSERT INTO base VALUES (4), (5); CREATE VIEW vv AS SELECT x FROM base");
  world.discover = [](FederationCatalog &catalog, FederationCatalog::DiscoveredState &state,
                      optional_ptr<ClientContext>) {
    AddView(catalog, state, "", "vv", "x INTEGER", "SELECT x FROM base", false);
  };
  AttachTest(t);
  NoPushdown(t);
  CheckEq(t.Scalar("SELECT sum(x) FROM c.vv"), "9", "a relation with no declared info is read as SELECT *");
  CheckEq(world.StreamSql().back(), "SELECT * FROM main.vv", "the whole relation is qualified with its source schema");
}

FED_TEST(ScanFallbackDeclaresATimestampColumnAsTheEngineDoes) {
  OneTable s(ZONED_DDL, ZONED_SPEC);
  const string catalog_type = "SELECT data_type FROM duckdb_columns() WHERE database_name = 'c' AND column_name = 'ts'";
  CheckEq(s.t.Scalar(catalog_type), "TIMESTAMP", "before any bind the catalog shows the Glue declaration");
  CheckEq(s.t.Described("c.z"), ZONED_DECLARED_BY_ENGINE,
          "DESCRIBE declares the zoned column as the engine does and keeps the naive one");
  CheckEq(Joined(s.t.Rows("SELECT k, ts, typeof(ts), n FROM c.z ORDER BY k")),
          "1|" + ZONED_FIRST_UTC + "|TIMESTAMP WITH TIME ZONE|" + ZONED_FIRST + ";2|" + ZONED_SECOND_UTC +
              "|TIMESTAMP WITH TIME ZONE|" + ZONED_SECOND,
          "the scan returns the instant as the engine's type and the naive value as declared");
  CheckEq(s.world.StreamSql().back(), "SELECT * FROM main.z", "nothing is cast on the wire");
  CheckEq(s.t.Scalar(catalog_type), "TIMESTAMP WITH TIME ZONE", "the catalog entry now carries the engine's type");
  Pushdown(s.t);
  CheckEq(Joined(s.t.Rows("SELECT ts, typeof(ts) FROM c.z WHERE k = 1")), ZONED_FIRST_UTC + "|TIMESTAMP WITH TIME ZONE",
          "the pushed route returns the same instant and type");
  Check(!s.world.Fragments().empty(), "and it was pushed");
}

FED_TEST(ScanFallbackRendersTheAdoptedInstantInTheSessionTimeZone) {
  OneTable s(ZONED_DDL, ZONED_SPEC);
  if (!SessionZone(s.t, "America/Los_Angeles")) {
    return;
  }
  const string scan = "SELECT CAST(ts AS VARCHAR) FROM c.z WHERE k = 1";
  CheckEq(s.t.Scalar(scan), ZONED_FIRST_IN_LOS_ANGELES, "the scan route renders the instant in the session zone");
  Pushdown(s.t);
  s.t.Query("CREATE TEMP TABLE pushed AS SELECT ts FROM c.z WHERE k = 1");
  Check(!s.world.Fragments().empty(), "the rows of the local copy came through a pushed fragment");
  const string copy = "SELECT CAST(ts AS VARCHAR) FROM pushed";
  CheckEq(s.t.Scalar(copy), ZONED_FIRST_IN_LOS_ANGELES, "the pushed route's instant renders the same wall clock");
  SessionZone(s.t, "UTC");
  CheckEq(s.t.Scalar(copy), ZONED_FIRST_UTC, "a SET TimeZone between two statements reaches the next one");
  NoPushdown(s.t);
  CheckEq(s.t.Scalar(scan), ZONED_FIRST_UTC, "and the next scan");
}

FED_TEST(ScanFallbackZonedTimestampLifecycle) {
  OneTable s(ZONED_DDL, ZONED_SPEC);
  s.t.Query("PREPARE p AS SELECT max(ts) FROM c.z WHERE k > ?");
  CheckEq(s.t.Scalar("EXECUTE p(0)"), ZONED_SECOND_UTC, "PREPARE then EXECUTE over the zoned scan");
  CheckEq(s.t.Scalar("EXECUTE p(1)"), ZONED_SECOND_UTC, "EXECUTE again");
  Check(!s.t.Rows("EXPLAIN SELECT ts FROM c.z").empty(), "EXPLAIN binds the zoned scan");
  s.t.Query("SET athena_schema_cache_entries = 0");
  CheckEq(s.t.Scalar("SELECT min(ts) FROM c.z"), ZONED_FIRST_UTC,
          "a SET between statements: this bind is still served from the schema cache, which its end then empties");
  CheckEq(s.t.Scalar("SELECT count(*) FROM c.z a JOIN c.z b USING (k)"), "2",
          "two zoned scans in one statement, bound from the stream's own schema without the cache");
  CheckEq(s.t.Scalar("SELECT count(*) FROM c.z"), "2", "the zoned scan repeats");
  s.t.Query("CREATE VIEW lv AS SELECT * FROM c.z");
  CheckEq(s.t.Scalar("SELECT typeof(ts) FROM lv LIMIT 1"), "TIMESTAMP WITH TIME ZONE",
          "a local view over the table binds the adopted scan");
}

FED_TEST(ScanFallbackStillRefusesOtherMismatches) {
  {
    OneTable s("CREATE TABLE tn (ts TIMESTAMP)", TableSpec{"", "tn", "ts TIMESTAMPTZ"});
    auto error = s.t.QueryError("SELECT * FROM c.tn");
    Check(Contains(error, "column 'ts' is declared TIMESTAMP WITH TIME ZONE but arrives as TIMESTAMP"),
          "a naive arrival for a declared zoned column: " + error);
  }
  {
    OneTable s("CREATE TABLE td (ts DATE)", TableSpec{"", "td", "ts TIMESTAMP"});
    auto error = s.t.QueryError("SELECT * FROM c.td");
    Check(Contains(error, "column 'ts' is declared TIMESTAMP but arrives as DATE"),
          "a declared timestamp meeting anything but a zoned timestamp: " + error);
  }
  {
    OneTable s("CREATE TABLE half (a TIMESTAMPTZ, b TIMESTAMP)", TableSpec{"", "half", "a TIMESTAMP, b TIMESTAMPTZ"});
    auto error = s.t.QueryError("SELECT * FROM c.half");
    Check(Contains(error, "column 'b' is declared TIMESTAMP WITH TIME ZONE but arrives as TIMESTAMP"),
          "one refused column refuses the table: " + error);
    CheckEq(s.t.Scalar("SELECT data_type FROM duckdb_columns() WHERE database_name = 'c' AND column_name = 'a'"),
            "TIMESTAMP", "and nothing was adopted on the way");
  }
  {
    OneTable s(ZONED_DDL, ZONED_SPEC);
    ArriveSpelledOnly(s, {{"ts", {{ATHENA_TYPE_DETAILS_KEY, "TIMESTAMP"}}}});
    auto error = s.t.QueryError("SELECT * FROM c.z");
    Check(Contains(error, "column 'ts' is declared TIMESTAMP but arrives as TIMESTAMP WITH TIME ZONE"),
          "a zone label on a column the writer spells naive is not the engine declaring it zoned: " + error);
  }
}

FED_TEST(ScanFallbackAdoptsAZonedArrivalTheWriterLeftUnspelled) {
  OneTable s(ZONED_DDL, ZONED_SPEC);
  ArriveSpelledOnly(s, {{"ts", {}}});
  CheckEq(Joined(s.t.Rows("SELECT k, ts, typeof(ts) FROM c.z ORDER BY k")),
          "1|" + ZONED_FIRST_UTC + "|TIMESTAMP WITH TIME ZONE;2|" + ZONED_SECOND_UTC + "|TIMESTAMP WITH TIME ZONE",
          "a zoned arrival the writer left unspelled is taken as the engine declaring it zoned");
}

FED_TEST(ScanFallbackRefusesAZonedArrivalWhoseSpellingBindsToNoSingleType) {
  OneTable s(ZONED_DDL, ZONED_SPEC);
  ArriveSpelledOnly(s, {{"ts", {{ATHENA_TYPE_DETAILS_KEY, "TIMESTAMP WITH TIME ZONE, extra INTEGER"}}}});
  auto error = s.t.QueryError("SELECT * FROM c.z");
  Check(Contains(error, "column 'ts' is declared TIMESTAMP but arrives as TIMESTAMP WITH TIME ZONE"),
        "a spelling that binds to no single type is not the engine declaring the column zoned: " + error);
}

namespace {

const string MIRROR_TIME = "12:34:56.789";
const string MIRROR_UUID = "6ba7b810-9dad-11d1-80b4-00c04fd430c8";
const string MIRROR_DDL = "CREATE TABLE m (k INTEGER, tm TIME, u UUID, s VARCHAR); INSERT INTO m VALUES (1, '" +
                          MIRROR_TIME + "', '" + MIRROR_UUID + "', 'text'), (2, '01:02:03', '" + MIRROR_UUID +
                          "', 'more')";
const string MIRROR_DDL_LOSSLESS = "SET arrow_lossless_conversion = true; " + MIRROR_DDL;
TableSpec MirrorSpec(bool iceberg) {
  TableSpec spec{"", "m", "k INTEGER, tm VARCHAR, u VARCHAR, s VARCHAR", optional_idx(2)};
  spec.bound = true;
  spec.iceberg = iceberg;
  return spec;
}

const TableSpec MIRROR_SPEC = MirrorSpec(true);
const TableSpec MIRROR_HIVE_SPEC = MirrorSpec(false);
const char MIRROR_GLUE_TYPES[] = "k:INTEGER;tm:VARCHAR;u:VARCHAR;s:VARCHAR";

TableSpec HuSpec() {
  TableSpec spec{"", "hu", "k INTEGER, u VARCHAR", optional_idx(1)};
  spec.bound = true;
  return spec;
}
const string MIRROR_DECLARED_BY_ENGINE = "k|INTEGER;tm|TIME;u|UUID;s|VARCHAR";
const string MIRROR_FIRST_ROW = "1|" + MIRROR_TIME + "|TIME|" + MIRROR_UUID + "|UUID|text";
const string MIRROR_CATALOG_TYPES =
    "SELECT string_agg(column_name || ':' || data_type, ';' ORDER BY column_index) FROM duckdb_columns() WHERE "
    "database_name = 'c' AND table_name = 'm'";

fedtest::FieldMetadata MirrorSpellings(const fedtest::FieldMetadata &overrides) {
  fedtest::FieldMetadata spelled{{"k", {{ATHENA_TYPE_DETAILS_KEY, "INTEGER"}}},
                                 {"tm", {{ATHENA_TYPE_DETAILS_KEY, "TIME"}}},
                                 {"u", {{ATHENA_TYPE_DETAILS_KEY, "UUID"}}},
                                 {"s", {{ATHENA_TYPE_DETAILS_KEY, "VARCHAR"}}}};
  for (const auto &entry : overrides) {
    spelled[entry.first] = entry.second;
  }
  return spelled;
}

}

FED_TEST(ScanFallbackDeclaresAStringColumnAsTheEngineDoes) {
  for (const bool lossless : {true, false}) {
    const string shape = lossless ? "uuid as arrow.uuid: " : "uuid as spelled text: ";
    OneTable s(lossless ? MIRROR_DDL_LOSSLESS : MIRROR_DDL, MIRROR_SPEC);
    CheckEq(s.t.Scalar(MIRROR_CATALOG_TYPES), MIRROR_GLUE_TYPES,
            shape + "before any bind the catalog shows the Glue declaration");
    CheckEq(s.t.Described("c.m"), MIRROR_DECLARED_BY_ENGINE,
            shape + "DESCRIBE declares the string columns the engine types as TIME and UUID as the engine does");
    CheckEq(Joined(s.t.Rows("SELECT k, tm, typeof(tm), u, typeof(u), s FROM c.m WHERE k = 1")), MIRROR_FIRST_ROW,
            shape + "the scan returns the engine's values under the engine's types and the plain string as declared");
    CheckEq(s.world.StreamSql().back(), "SELECT * FROM main.m", shape + "nothing is cast on the wire");
    CheckEq(s.t.Scalar(MIRROR_CATALOG_TYPES), "k:INTEGER;tm:TIME;u:UUID;s:VARCHAR",
            shape + "the catalog entry now carries the engine's types");
    Pushdown(s.t);
    CheckEq(Joined(s.t.Rows("SELECT k, tm, u, s FROM c.m WHERE k = 1")) + "|" +
                LocalTypes(s.t, "SELECT k, tm, u, s FROM c.m WHERE k = 1"),
            "1|" + MIRROR_TIME + "|" + MIRROR_UUID + "|text|INTEGER;TIME;UUID;VARCHAR",
            shape + "the pushed route returns the same values under the same types");
    Check(!s.world.Fragments().empty(), shape + "and it was pushed");
  }
}

FED_TEST(ScanFallbackStringColumnLifecycle) {
  OneTable s(MIRROR_DDL_LOSSLESS, MIRROR_SPEC);
  s.t.Query("PREPARE p AS SELECT max(tm) FROM c.m WHERE k > ?");
  CheckEq(s.t.Scalar("EXECUTE p(0)"), MIRROR_TIME, "PREPARE then EXECUTE over the adopted scan");
  CheckEq(s.t.Scalar("EXECUTE p(1)"), "01:02:03", "EXECUTE again");
  Check(!s.t.Rows("EXPLAIN SELECT tm, u FROM c.m").empty(), "EXPLAIN binds the adopted scan");
  s.t.Query("SET athena_schema_cache_entries = 0");
  CheckEq(s.t.Scalar("SELECT min(tm) FROM c.m"), "01:02:03",
          "a SET between statements: this bind is still served from the schema cache, which its end then empties");
  CheckEq(s.t.Scalar("SELECT count(*) FROM c.m a JOIN c.m b USING (k)"), "2",
          "two adopted scans in one statement, bound from the stream's own schema without the cache");
  CheckEq(s.t.Scalar("SELECT count(DISTINCT u) FROM c.m"), "1", "the adopted scan repeats");
  s.t.Query("CREATE VIEW mv AS SELECT * FROM c.m");
  CheckEq(s.t.Scalar("SELECT typeof(tm) || '|' || typeof(u) FROM mv LIMIT 1"), "TIME|UUID",
          "a local view over the table binds the adopted scan");
}

FED_TEST(ScanFallbackKeepsAnUnmarkedStringColumnAsTextHoweverSpelled) {
  const string ddl = "CREATE TABLE hu (k INTEGER, u UUID); INSERT INTO hu VALUES (1, '" + MIRROR_UUID + "')";
  const TableSpec spec = HuSpec();
  {
    OneTable s(ddl, spec);
    CheckEq(Joined(s.t.Rows("SELECT u, typeof(u) FROM c.hu")), MIRROR_UUID + "|VARCHAR",
            "a uuid the writer sends as text spelled UUID stays the declared text on a table not marked Iceberg");
  }
  {
    OneTable s(ddl, spec);
    ArriveSpelledOnly(s, {{"k", {{ATHENA_TYPE_DETAILS_KEY, "INTEGER"}}}, {"u", {}}});
    CheckEq(Joined(s.t.Rows("SELECT u, typeof(u) FROM c.hu")), MIRROR_UUID + "|VARCHAR",
            "and an unspelled text arrival still reads as the declared text there");
  }
}

FED_TEST(ScanFallbackAdoptsATaggedArrivalTheWriterLeftUnspelled) {
  {
    OneTable s(MIRROR_DDL_LOSSLESS, MIRROR_SPEC);
    ArriveSpelledOnly(s, MirrorSpellings({{"u", {}}}));
    CheckEq(
        Joined(s.t.Rows("SELECT u, typeof(u) FROM c.m WHERE k = 1")), MIRROR_UUID + "|UUID",
        "an arrow.uuid arrival without a spelling adopts the extension's type on a marked table, as the pushed route "
        "reads it");
    CheckEq(s.t.Scalar(MIRROR_CATALOG_TYPES), "k:INTEGER;tm:TIME;u:UUID;s:VARCHAR", "and the entry carries it");
  }
  {
    const string ddl =
        "SET arrow_lossless_conversion = true; CREATE TABLE hu (k INTEGER, u UUID); INSERT INTO hu VALUES (1, '" +
        MIRROR_UUID + "')";
    const TableSpec spec = HuSpec();
    OneTable s(ddl, spec);
    ArriveSpelledOnly(s, {{"k", {{ATHENA_TYPE_DETAILS_KEY, "INTEGER"}}}, {"u", {}}});
    auto error = s.t.QueryError("SELECT * FROM c.hu");
    Check(Contains(error, "column 'u' is declared VARCHAR but arrives as UUID"),
          "on a table not marked Iceberg the same arrival keeps mainline's refusal: " + error);
  }
}

FED_TEST(ScanFallbackRefusesAStringArrivalTheWriterSpellsOtherwise) {
  {
    OneTable s(MIRROR_DDL_LOSSLESS, MIRROR_SPEC);
    ArriveSpelledOnly(s, MirrorSpellings({{"tm", {{ATHENA_TYPE_DETAILS_KEY, "VARCHAR"}}}}));
    auto error = s.t.QueryError("SELECT * FROM c.m");
    Check(Contains(error, "column 'tm' is declared VARCHAR but arrives as TIME"),
          "a time arrival the writer spells as text is not the engine declaring the column: " + error);
    CheckEq(s.t.Scalar(MIRROR_CATALOG_TYPES), MIRROR_GLUE_TYPES, "and nothing was adopted on the way");
  }
  {
    OneTable s(MIRROR_DDL_LOSSLESS, MIRROR_SPEC);
    ArriveSpelledOnly(s, MirrorSpellings({{"u", {{ATHENA_TYPE_DETAILS_KEY, "UUID, extra INTEGER"}}}}));
    auto error = s.t.QueryError("SELECT * FROM c.m");
    Check(Contains(error, "column 'u' is declared VARCHAR but arrives as UUID"),
          "a spelling that binds to no single type is not the engine declaring the column: " + error);
    CheckEq(s.t.Scalar(MIRROR_CATALOG_TYPES), MIRROR_GLUE_TYPES,
            "and the adoptable time column before it was not adopted on the way");
  }
  {
    OneTable s(MIRROR_DDL_LOSSLESS, MIRROR_SPEC);
    ArriveSpelledOnly(s, MirrorSpellings({{"tm", {}}}));
    auto error = s.t.QueryError("SELECT * FROM c.m");
    Check(Contains(error, "column 'tm' arrived without the ATHENA:type_details metadata"),
          "a Glue string column arriving unspelled is refused as every unspelled field is: " + error);
  }
  {
    OneTable s(MIRROR_DDL_LOSSLESS, MIRROR_SPEC);
    ArriveSpelledOnly(s, MirrorSpellings({{"s", {}}}));
    auto error = s.t.QueryError("SELECT * FROM c.m");
    Check(Contains(error, "column 's' arrived without the ATHENA:type_details metadata"),
          "so is a plain text arrival without a spelling on a marked table, where mainline read it as text: " + error);
    CheckEq(s.t.Scalar(MIRROR_CATALOG_TYPES), MIRROR_GLUE_TYPES, "and nothing was adopted on the way");
  }
  {
    OneTable s("CREATE TABLE sv (a VARCHAR)", TableSpec{"", "sv", "a TIME"});
    auto error = s.t.QueryError("SELECT * FROM c.sv");
    Check(Contains(error, "column 'a' is declared TIME but arrives as VARCHAR"),
          "a declared time meeting text is still refused; only the Glue string declaration is provisional: " + error);
  }
  {
    OneTable s(MIRROR_DDL_LOSSLESS, MIRROR_HIVE_SPEC);
    auto error = s.t.QueryError("SELECT * FROM c.m");
    Check(Contains(error, "column 'tm' is declared VARCHAR but arrives as TIME"),
          "a string column of a table the source does not mark Iceberg is not provisional and still refuses: " + error);
    CheckEq(s.t.Scalar(MIRROR_CATALOG_TYPES), MIRROR_GLUE_TYPES, "and nothing was adopted");
  }
}
