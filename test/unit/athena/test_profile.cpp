// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "mock_athena.hpp"
#include "source/profile.hpp"
#include "unit.hpp"

using namespace fedtest;
using duckdb::AthenaEngineVersion;

FED_TEST(ProfileNamesEngineVersionsAsTheServiceDoes) {
  CheckEq(duckdb::AthenaEngineVersionName(AthenaEngineVersion::V4), "DuckDB",
          "V4 is named as the renamed service names it");
  CheckEq(duckdb::AthenaEngineVersionName(AthenaEngineVersion::V3), "Athena engine version 3", "V3 likewise");
  Check(Contains(duckdb::AthenaEngineVersionName(AthenaEngineVersion::UNKNOWN), "does not know"),
        "an unknown engine is named as such rather than given a service name");
}

FED_TEST(ProfileEngineVersionForName) {
  Check(duckdb::AthenaEngineVersionFor(duckdb::ATHENA_ENGINE_DUCKDB) == AthenaEngineVersion::V4,
        "DuckDB, the name the service reports for the DuckDB engine after its rename, is V4");
  Check(duckdb::AthenaEngineVersionFor(duckdb::ATHENA_ENGINE_VERSION_3) == AthenaEngineVersion::V3,
        "Athena engine version 3 is V3");
  Check(duckdb::AthenaEngineVersionFor("athena duckdb") == AthenaEngineVersion::UNKNOWN,
        "the former name in another case is not the engine: the comparison is exact");
  Check(duckdb::AthenaEngineVersionFor("duckdb") == AthenaEngineVersion::UNKNOWN &&
            duckdb::AthenaEngineVersionFor("DUCKDB") == AthenaEngineVersion::UNKNOWN,
        "nor is the one name in another case");
  Check(duckdb::AthenaEngineVersionFor("Athena engine version 4") == AthenaEngineVersion::UNKNOWN,
        "the numbered engine spelling remains unsupported");
  Check(duckdb::AthenaEngineVersionFor("Athena DuckDB") == AthenaEngineVersion::V4,
        "Athena DuckDB names the same engine as DuckDB");
  Check(duckdb::AthenaEngineVersionFor("AUTO") == AthenaEngineVersion::UNKNOWN, "AUTO is unknown");
  Check(duckdb::AthenaEngineVersionFor("") == AthenaEngineVersion::UNKNOWN, "none reported is unknown");
  Check(duckdb::AthenaEngineVersionFor("DuckDB ") == AthenaEngineVersion::UNKNOWN, "a padded spelling is unknown");
}

FED_TEST(ProfileRequireKnownEngineVersion) {
  CheckNoThrow([] { duckdb::AthenaRequireKnownEngineVersion(duckdb::ATHENA_ENGINE_DUCKDB); }, "DuckDB passes");
  CheckNoThrow([] { duckdb::AthenaRequireKnownEngineVersion("Athena DuckDB"); }, "Athena DuckDB passes");
  CheckNoThrow([] { duckdb::AthenaRequireKnownEngineVersion(duckdb::ATHENA_ENGINE_VERSION_3); },
               "Athena engine version 3 passes");
  CheckNoThrow([] { duckdb::AthenaRequireKnownEngineVersion(""); }, "empty means no field and passes");
  CheckThrows([] { duckdb::AthenaRequireKnownEngineVersion("athena duckdb"); },
              "EngineVersion 'athena duckdb' names no engine this extension knows. It knows 'DuckDB' and "
              "'Athena engine version 3', exactly as written.",
              "a different case is refused naming the value and canonical engine names");
  CheckThrows([] { duckdb::AthenaRequireKnownEngineVersion("Athena engine version 4"); },
              "EngineVersion 'Athena engine version 4' names no engine this extension knows",
              "the engine's former name is refused like any other literal");
  CheckThrows([] { duckdb::AthenaRequireKnownEngineVersion("Athena DuckDB "); },
              "EngineVersion 'Athena DuckDB ' names no engine this extension knows",
              "the alias with trailing whitespace is refused");
}

FED_TEST(ProfileForEngineVersion) {
  auto &v4 = duckdb::AthenaProfileFor(AthenaEngineVersion::V4);
  auto &unknown = duckdb::AthenaProfileFor(AthenaEngineVersion::UNKNOWN);
  Check(v4.engine_version == AthenaEngineVersion::V4, "V4 profile");
  Check(unknown.engine_version == AthenaEngineVersion::UNKNOWN, "unknown profile");
  Check(&v4.dialect == &duckdb::ATHENA_DIALECT_V4, "V4 pushes in the V4 dialect");
  Check(&unknown.dialect == &duckdb::ATHENA_DIALECT_NONE, "unknown pushes nothing");
  Check(&duckdb::AthenaProfileFor(AthenaEngineVersion::V3) == &unknown,
        "engine version 3, which no catalog attaches to, has no profile of its own");
  Check(&duckdb::AthenaProfileFor(static_cast<AthenaEngineVersion>(9)) == &unknown,
        "an out-of-range version selects the unknown profile");
}

FED_TEST(ProfileLexesCommentsAsTheEngineDoes) {
  using duckdb::AthenaTextAsEngineLexes;
  const std::string hidden = BehindNestedComments("INSERT INTO t VALUES (1)");
  CheckEq(AthenaTextAsEngineLexes(AthenaEngineVersion::V3, hidden), "  INSERT INTO t VALUES (1)  ",
          "engine version 3 ends a block comment at the first */ and drops the line after --, leaving the INSERT");
  CheckEq(AthenaTextAsEngineLexes(AthenaEngineVersion::V4, hidden), hidden,
          "DuckDB nests block comments as this DuckDB does, so its text is left to DuckDB's own lexer");
  CheckEq(AthenaTextAsEngineLexes(AthenaEngineVersion::UNKNOWN, hidden), hidden, "an unknown engine likewise");
  const std::string quoted = "SELECT '/* a */ -- b', \"c--d\", 'it''s */' FROM t";
  CheckEq(AthenaTextAsEngineLexes(AthenaEngineVersion::V3, quoted), quoted,
          "a comment opener inside a string literal or a quoted identifier is text, and a doubled quote stays inside");
  CheckEq(AthenaTextAsEngineLexes(AthenaEngineVersion::V3, "SELECT 1 -- note\r\nFROM t"), "SELECT 1  \r\nFROM t",
          "a line comment ends at the line break, which stays");
  CheckEq(AthenaTextAsEngineLexes(AthenaEngineVersion::V3, "SELECT 1 /* open"), "SELECT 1  ",
          "the strip runs an unterminated block comment to the end of the text; engine version 3 rejects such text");
  CheckEq(AthenaTextAsEngineLexes(AthenaEngineVersion::V3, "SELECT 'open /* x */"), "SELECT 'open /* x */",
          "the strip keeps an unterminated string literal to the end, so nothing after it is a comment; engine version "
          "3 rejects such text");
}

FED_TEST(ProfileLexerBoundariesFollowEngineVersion3) {
  using duckdb::AthenaTextAsEngineLexes;
  const auto v3 = [](const std::string &sql) { return AthenaTextAsEngineLexes(AthenaEngineVersion::V3, sql); };
  CheckEq(v3("SELECT 1 /*/ 2"), "SELECT 1  ",
          "the slash after an opener does not close it, so the strip runs the comment to the end; engine version 3 "
          "rejects such text");
  CheckEq(v3("SELECT 1 */* a */ 2"), "SELECT 1 *  2", "a star before an opener is text, and the opener still opens");
  CheckEq(v3("SELECT 1 /* /* */ */"), "SELECT 1   */",
          "the first */ closes the comment, so the second is left as text for engine version 3 to reject");
  const std::string identifiers = "SELECT \"a/*b\", \"c\"\"d\" FROM t";
  CheckEq(v3(identifiers), identifiers,
          "an opener inside a quoted identifier is text, and a doubled double quote stays inside the identifier");
  CheckEq(v3("SELECT 1 -- /* not open\nFROM t"), "SELECT 1  \nFROM t", "an opener inside a line comment opens nothing");
  for (const char *separator : {"\xC2\x85", "\xE2\x80\xA8", "\xE2\x80\xA9"}) {
    CheckEq(v3(std::string("SELECT 1 -- a") + separator + " INSERT"), "SELECT 1  ",
            "only \\r and \\n end a line comment, as in both engines; a Unicode line separator does not");
  }
  CheckEq(v3("SELECT 1 # not a comment"), "SELECT 1 # not a comment",
          "# starts no comment in either engine, so it is left for the parser to reject");
}
