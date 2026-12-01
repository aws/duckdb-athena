// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <chrono>
#include <limits>
#include <set>
#include <string>
#include <type_traits>

#include "duckdb/common/case_insensitive_map.hpp"
#include "duckdb/common/string_util.hpp"
#include "engine/engine_compat.hpp"
#include "mock_athena.hpp"
#include "source/athena_stream.hpp"
#include "source/type_registry.hpp"
#include "type_samples.hpp"
#include "unit.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

void CheckResolves(const string& spelling, const LogicalType& want) {
  const auto resolved = AthenaResolveTypeSpelling(spelling);
  Check(resolved.recognized && !resolved.ambiguous, "[" + spelling + "] is recognized and not ambiguous");
  CheckEq(resolved.type.ToString(), want.ToString(), "[" + spelling + "] resolved type");
}

void CheckUnrecognized(const string& spelling) {
  const auto resolved = AthenaResolveTypeSpelling(spelling);
  Check(!resolved.recognized && !resolved.ambiguous && resolved.type.id() == LogicalTypeId::INVALID,
        "[" + spelling + "] resolves recognized=false and ambiguous=false with an INVALID type, never a throw");
}

void CheckAmbiguous(const string& spelling, const LogicalType& want) {
  const auto resolved = AthenaResolveTypeSpelling(spelling);
  Check(resolved.recognized && resolved.ambiguous,
        "[" + spelling + "] is recognized and names more than one engine type");
  CheckEq(resolved.type.ToString(), want.ToString(), "[" + spelling + "] resolved type");
}

struct Spelling {
  const char* spelling;
  LogicalTypeId duck_type;
};

const Spelling SPELLINGS[] = {{"boolean", LogicalTypeId::BOOLEAN},
                              {"tinyint", LogicalTypeId::TINYINT},
                              {"byte", LogicalTypeId::TINYINT},
                              {"smallint", LogicalTypeId::SMALLINT},
                              {"short", LogicalTypeId::SMALLINT},
                              {"int", LogicalTypeId::INTEGER},
                              {"integer", LogicalTypeId::INTEGER},
                              {"bigint", LogicalTypeId::BIGINT},
                              {"long", LogicalTypeId::BIGINT},
                              {"float", LogicalTypeId::FLOAT},
                              {"real", LogicalTypeId::FLOAT},
                              {"double", LogicalTypeId::DOUBLE},
                              {"double precision", LogicalTypeId::DOUBLE},
                              {"string", LogicalTypeId::VARCHAR},
                              {"varchar", LogicalTypeId::VARCHAR},
                              {"char", LogicalTypeId::VARCHAR},
                              {"binary", LogicalTypeId::BLOB},
                              {"varbinary", LogicalTypeId::BLOB},
                              {"blob", LogicalTypeId::BLOB},
                              {"varbyte", LogicalTypeId::BLOB},
                              {"date", LogicalTypeId::DATE},
                              {"decimal", LogicalTypeId::DECIMAL},
                              {"numeric", LogicalTypeId::DECIMAL},
                              {"timestamp", LogicalTypeId::TIMESTAMP},
                              {"timestamp with time zone", LogicalTypeId::TIMESTAMP_TZ},
                              {"timestamptz", LogicalTypeId::TIMESTAMP_TZ},
                              {"timestamp_with_local_time_zone", LogicalTypeId::TIMESTAMP_TZ},
                              {"time", LogicalTypeId::TIME},
                              {"time_ns", LogicalTypeId::TIME_NS},
                              {"timestamp_s", LogicalTypeId::TIMESTAMP_SEC},
                              {"timestamp_ms", LogicalTypeId::TIMESTAMP_MS},
                              {"timestamp_ns", LogicalTypeId::TIMESTAMP_NS},
                              {"time with time zone", LogicalTypeId::TIME_TZ},
                              {"timetz", LogicalTypeId::TIME_TZ},
                              {"utinyint", LogicalTypeId::UTINYINT},
                              {"usmallint", LogicalTypeId::USMALLINT},
                              {"uinteger", LogicalTypeId::UINTEGER},
                              {"ubigint", LogicalTypeId::UBIGINT},
                              {"hugeint", LogicalTypeId::HUGEINT},
                              {"uhugeint", LogicalTypeId::UHUGEINT},
                              {"uuid", LogicalTypeId::UUID},
                              {"interval", LogicalTypeId::INTERVAL}};

}  // namespace

FED_TEST(TypeRegistryTableResolvesEverySpelling) {
  for (const auto& row : SPELLINGS) {
    const auto resolved = AthenaResolveTypeSpelling(row.spelling);
    Check(resolved.recognized && resolved.type.id() == row.duck_type,
          string("the spelling resolves to its LogicalType: ") + row.spelling);
  }
  Check(!AthenaResolveTypeSpelling("nosuchtype").recognized && !AthenaResolveTypeSpelling("json").recognized,
        "spellings outside the table stay unrecognized");
}

FED_TEST(TypeRegistrySpellingResolution) {
  CheckResolves("timestamp", LogicalType::TIMESTAMP);
  CheckResolves("timestamp with time zone", LogicalType::TIMESTAMP_TZ);
  CheckResolves("TiMeStAmP WITH time ZONE", LogicalType::TIMESTAMP_TZ);
  CheckResolves("time", LogicalType::TIME);
  CheckResolves("time with time zone", LogicalType::TIME_TZ);
  CheckResolves("hugeint", LogicalType::HUGEINT);
  CheckResolves("uhugeint", LogicalType::UHUGEINT);
  CheckResolves("uinteger", LogicalType::UINTEGER);
  CheckResolves("uuid", LogicalType::UUID);
  CheckResolves("interval", LogicalType::INTERVAL);
  CheckResolves("decimal", LogicalType::DECIMAL(10, 0));
  CheckResolves("decimal(12,2)", LogicalType::DECIMAL(12, 2));
  CheckResolves("decimal(10)", LogicalType::DECIMAL(10, 0));
  CheckResolves("numeric(7)", LogicalType::DECIMAL(7, 0));
  CheckResolves("varchar", LogicalType::VARCHAR);
  CheckResolves("blob", LogicalType::BLOB);
  CheckResolves("varchar(255)", LogicalType::VARCHAR);
  CheckResolves("char(5)", LogicalType::VARCHAR);
  CheckResolves("array<int>", LogicalType::LIST(LogicalType::INTEGER));
  CheckResolves("map<string,bigint>", LogicalType::MAP(LogicalType::VARCHAR, LogicalType::BIGINT));
  Check(AthenaResolveTypeSpelling("struct<a:int,b:string>").recognized, "'struct<a:int,b:string>' resolves");

  for (const char* refused : {"uniontype<int,string>", "nosuchtype", "", "   ", "decimal(3,5)", "decimal(0,0)",
                              "decimal()", "decimal(abc)", "array<nosuchtype>", "map<string>", "struct<>", "array<int",
                              "varchar(abc", "varchar(abc)", "varchar()", "varchar(10", "char(0)", "char(2x)"}) {
    CheckUnrecognized(refused);
  }
}

FED_TEST(TypeRegistryBooleanAliasPreservesNestedTypes) {
  for (const char* spelling : {"bool", "BOOL", " bool "}) {
    CheckResolves(spelling, LogicalType::BOOLEAN);
    CheckEq(AthenaResolveColumnInfo(spelling, 0, 0).type.ToString(), "BOOLEAN",
            string("Boolean metadata aliases stay typed: ") + spelling);
  }
  CheckResolves("struct<a:bool>", LogicalType::STRUCT({{"a", LogicalType::BOOLEAN}}));
  CheckResolves("array<bool>", LogicalType::LIST(LogicalType::BOOLEAN));
  CheckResolves("map<string,array<bool>>",
                LogicalType::MAP(LogicalType::VARCHAR, LogicalType::LIST(LogicalType::BOOLEAN)));
  const auto nested = AthenaResolveTypeSpelling("struct<a:bool>").type;
  Check(AthenaDeclaredType(nested) == nested, "the Boolean struct is declared native");
  CheckUnrecognized("boolish");
  CheckUnrecognized("struct<a:boolish>");
}

FED_TEST(TypeRegistryDecimalTermination) {
  for (const char* refused :
       {"decimal(12,2", "decimal(12,21", "numeric(12,21", "decimal(12,2]", "numeric(12,2)x", "decimal(12,2)x"}) {
    CheckUnrecognized(refused);
  }
}

FED_TEST(TypeRegistryNestingDepthIsBounded) {
  const auto nest = [](idx_t levels, const string& generic) {
    string spelling;
    for (idx_t i = 0; i < levels; i++) {
      spelling += generic + "<";
    }
    spelling += "int";
    for (idx_t i = 0; i < levels; i++) {
      spelling += ">";
    }
    return spelling;
  };
  static_assert(FEDERATION_TYPE_SPELLING_DEPTH == 64, "the shared type spelling depth constant is 64");
  for (const char* generic : {"array", "list"}) {
    Check(AthenaResolveTypeSpelling(nest(FEDERATION_TYPE_SPELLING_DEPTH, generic)).recognized,
          to_string(FEDERATION_TYPE_SPELLING_DEPTH) + " nested " + generic + " levels, the shared constant, resolve");
    CheckUnrecognized(nest(FEDERATION_TYPE_SPELLING_DEPTH + 1, generic));
    CheckUnrecognized(nest(2000, generic));
    CheckUnrecognized("map<string," + nest(70, generic) + ">");
    CheckUnrecognized("struct<a:" + nest(70, generic) + ">");
  }
}

FED_TEST(TypeRegistryMetadataRouteSpellsLikeTheResultWriter) {
  struct Row {
    const char* label;
    const char* writer_spelling;
  } rows[] = {{"boolean", "BOOLEAN"},   {"tinyint", "TINYINT"},
              {"smallint", "SMALLINT"}, {"integer", "INTEGER"},
              {"bigint", "BIGINT"},     {"float", "FLOAT"},
              {"double", "DOUBLE"},     {"varchar", "VARCHAR"},
              {"date", "DATE"},         {"decimal(12,2)", "DECIMAL(12,2)"}};
  for (const auto& row : rows) {
    CheckEq(AthenaResolveTypeSpelling(row.label).type.ToString(), row.writer_spelling,
            string("a metadata-built schema spells ") + row.label +
                " the way the result writer does, so the first "
                "run and the cached runs bind the same type");
  }
}

namespace {

string RowName(const AthenaTypeEntry& row) {
  return row.engine_spelling ? row.engine_spelling : SampleOf(row.duck_type).ToString();
}

}  // namespace

FED_TEST(TypeRegistryRowsAreDeclaredAsThemselves) {
  for (const auto* row = AthenaTypeRowsBegin(); row != AthenaTypeRowsEnd(); row++) {
    const auto type = SampleOf(row->duck_type);
    const auto name = RowName(*row);
    Check(AthenaDeclaredType(type) == type, "Athena DuckDB declares " + name + " as itself");
    Check(AthenaDecisionsOf(row->duck_type) == row->decisions, "the decisions of " + name + " are its row's");
  }
  Check(AthenaDeclaredType(LogicalType::LIST(LogicalType::INTEGER)) == LogicalType::LIST(LogicalType::INTEGER),
        "a type with no row is kept");
  Check(AthenaDeclaredType(LogicalType::INVALID) == LogicalType::VARCHAR, "an unrecognized spelling is text");
}

namespace {

constexpr int LAST_TYPE_ID = std::numeric_limits<std::underlying_type_t<LogicalTypeId>>::max();

string TypeIdName(LogicalTypeId id, const std::set<LogicalTypeId>& rows) {
  return rows.count(id) ? SampleOf(id).ToString() : "type id " + std::to_string(static_cast<int>(id));
}

void CheckColumnForEveryTypeId(const std::set<LogicalTypeId>& expected, bool (*column)(const AthenaTypeDecisions&),
                               const string& yes, const string& no) {
  const auto rows = RegistryTypes();
  for (int value = 0; value <= LAST_TYPE_ID; value++) {
    const auto id = static_cast<LogicalTypeId>(value);
    CheckEq(column(AthenaDecisionsOf(id)) ? yes : no, expected.count(id) ? yes : no, TypeIdName(id, rows));
  }
}

}  // namespace

FED_TEST(TypeRegistryDecidesWhichConstantsTravelForEveryTypeId) {
  CheckColumnForEveryTypeId(
      TravellingConstantTypes(), [](const AthenaTypeDecisions& d) { return d.renderable_constant; }, "travels",
      "stays local");
}

FED_TEST(TypeRegistryDecidesWhichParametersAreSentForEveryTypeId) {
  CheckColumnForEveryTypeId(
      SentParameterTypes(), [](const AthenaTypeDecisions& d) { return d.execution_parameter; }, "sent", "refused");
}

FED_TEST(TypeRegistryDecidesWhichArrivalsAreKnownForEveryTypeId) {
  CheckColumnForEveryTypeId(
      KnownArrowTypes(), [](const AthenaTypeDecisions& d) { return d.known_arrow_type; }, "known", "discovered");
}

FED_TEST(TypeRegistryGivesATypeIdWithNoRowNoDecisions) {
  const auto rows = RegistryTypes();
  for (int value = 0; value <= LAST_TYPE_ID; value++) {
    const auto id = static_cast<LogicalTypeId>(value);
    Check(rows.count(id) > 0 || AthenaDecisionsOf(id) == AthenaTypeDecisions{},
          TypeIdName(id, rows) + " has no row, so it travels nowhere, is refused, is discovered and asks for nothing");
  }
}

FED_TEST(TypeRegistryDeclaredSchemaKnowsTheArrowTypeOfEachRow) {
  const auto known = KnownArrowTypes();
  AttachedWorkGroup f;
  FederationAthenaConfig config;
  const string sql;
  const case_insensitive_map_t<LogicalType> declared;
  unique_ptr<AthenaStreamResult> result;
  f.t.InTransaction([&](ClientContext& context) {
    auto& catalog = Catalog::GetCatalog(context, Identifier("ath")).Cast<FederationCatalog>();
    const FedFragmentRequest request{context, catalog, sql, declared, optional_idx(), string(), 1024};
    result = make_uniq<AthenaStreamResult>(request, "", config, "", "");
  });
  const auto verdict = [&result](const LogicalType& declared) {
    return result->TrySetDeclaredSchema({"value"}, {declared}) ? "known" : "discovered";
  };
  for (const auto id : RegistryTypes()) {
    const auto type = SampleOf(id);
    const bool top = known.count(id) > 0;
    const bool nested = top && id != LogicalTypeId::TIMESTAMP;
    CheckEq(verdict(type), top ? "known" : "discovered", type.ToString() + " at the top level");
    for (const auto& container :
         {LogicalType::LIST(type), LogicalType::STRUCT({{"nested", type}}),
          LogicalType::MAP(LogicalType::VARCHAR, type), LogicalType::MAP(type, LogicalType::VARCHAR)}) {
      CheckEq(verdict(container), nested ? "known" : "discovered", container.ToString() + " inside a container");
    }
  }
  CheckEq(verdict(LogicalType::SQLNULL), "discovered", "a NULL column has no Arrow type");
  CheckEq(verdict(LogicalType::ARRAY(LogicalType::INTEGER, 2)), "discovered", "a fixed-size array is not a list");
  CheckEq(verdict(LogicalType::UNION({{"a", LogicalType::INTEGER}})), "discovered",
          "a type with no registry row and no special case");
  CheckEq(verdict(LogicalType::STRUCT({{"a", LogicalType::INTEGER}, {"b", LogicalType::INTERVAL}})), "discovered",
          "one undeclarable child among declarable ones");
  CheckEq(verdict(LogicalType(LogicalTypeId::INTEGER).WithAlias("tagged")), "discovered",
          "an alias hides the Arrow type of what it wraps");
}

FED_TEST(TypeRegistryParameterOfEachRowIsSentOrRefusedBeforeSubmission) {
  const auto sendable = SentParameterTypes();
  AttachedWorkGroup f(false, {}, "athena://us-east-1", "",
                      [](MockAthena& athena) { athena.duckdb_accepts_execution_parameters = true; });
  const auto outcome = [&f](const string& value) {
    const auto before = f.athena.Submissions().size();
    auto result = f.t.con.Query("SELECT * FROM athena_query('ath', 'SELECT count(*) FROM (SELECT ?)', " + value + ")");
    const auto sent = f.athena.Submissions();
    if (result->HasError()) {
      Check(Contains(result->GetError(), "Cast it in SQL to") && sent.size() == before,
            value + " is refused before submission: " + result->GetError());
      return string("refused");
    }
    Check(sent.size() > before && sent.back().execution_parameters.size() == 1 &&
              ValueAt(*result, 0, 0).ToString() == "1",
          value + " went out as the one parameter of the execution and the count came back");
    return string("sent");
  };
  for (const auto id : RegistryTypes()) {
    for (const auto& value : {SampleLiteral(id), "[" + SampleLiteral(id) + "]"}) {
      CheckEq(outcome(value), sendable.count(id) > 0 ? "sent" : "refused", value);
    }
  }
  CheckEq(outcome("NULL"), "sent", "a NULL parameter");
  CheckEq(outcome("[NULL]"), "sent", "a list of untyped NULLs");
  CheckEq(outcome("CAST([1, 2] AS INTEGER[2])"), "sent", "a fixed-size array of a sendable type");
  CheckEq(outcome("union_value(a := 1)"), "refused", "a type with no registry row and no special case");
  CheckEq(outcome("CAST(['1 day', '2 days'] AS INTERVAL[2])"), "refused", "a fixed-size array of a refused type");
}

FED_TEST(TypeRegistryParameterRefusalNamesEverySentType) {
  AttachedWorkGroup f(false, {}, "athena://us-east-1", "",
                      [](MockAthena& athena) { athena.duckdb_accepts_execution_parameters = true; });
  auto result = f.t.con.Query("SELECT * FROM athena_query('ath', 'SELECT ?', INTERVAL 1 DAY)");
  Check(result->HasError(), "an INTERVAL parameter is refused");
  const auto text = result->GetError();
  const string lead = "Cast it in SQL to ";
  const auto from = text.find(lead);
  const auto to = text.find(" or an array of these", from);
  Check(from != string::npos && to != string::npos, "the refusal names the types to cast to: " + text);
  std::set<LogicalTypeId> named;
  for (const auto& spelling : StringUtil::Split(text.substr(from + lead.size(), to - from - lead.size()), ", ")) {
    const auto resolved = AthenaResolveTypeSpelling(spelling);
    Check(resolved.recognized, spelling + " is a registry spelling");
    named.insert(resolved.type.id());
  }
  Check(named == SentParameterTypes(), "the refusal names exactly the types a parameter may have");
}

FED_TEST(TypeRegistrySpellingsResolveToOneRow) {
  case_insensitive_set_t spellings;
  for (const auto* row = AthenaTypeRowsBegin(); row != AthenaTypeRowsEnd(); row++) {
    Check(AthenaSpellsType(row->duck_type) == (row->engine_spelling != nullptr),
          RowName(*row) + " is spelled exactly when its row carries a spelling");
    if (!row->engine_spelling) {
      Check((row->duck_type == LogicalTypeId::ENUM || row->duck_type == LogicalTypeId::BIT) &&
                row->decisions.recovery != AthenaTypeRecovery::NONE,
            RowName(*row) + " is ENUM or BIT, which have no Athena spelling and exist for their type restatement");
      continue;
    }
    Check(spellings.insert(row->engine_spelling).second, string("spelled in one row only: ") + row->engine_spelling);
    Check(AthenaResolveTypeSpelling(row->engine_spelling).type.id() == row->duck_type,
          string("the spelling resolves to its row: ") + row->engine_spelling);
  }
  Check(AthenaSpellsType(LogicalTypeId::INTERVAL), "Athena spells a type with a spelled row");
  Check(!AthenaSpellsType(LogicalTypeId::ENUM) && !AthenaSpellsType(LogicalTypeId::BIT),
        "Athena spells neither ENUM nor BIT, whose rows exist only for their type restatement");
  Check(!AthenaSpellsType(LogicalTypeId::UNION) && !AthenaSpellsType(LogicalTypeId::SQLNULL),
        "Athena spells no type without a row");
}

FED_TEST(TypeRegistryColumnInfoDecimalBounds) {
  struct Row {
    const char* label;
    int64_t precision;
    int64_t scale;
  } refused[] = {{"decimal", 0, 0}, {"decimal", 39, 0}, {"decimal", 10, -1},
                 {"decimal", 5, 6}, {"decimal", -1, 0}, {"nosuchtype", 10, 2}};
  for (const auto& row : refused) {
    Check(!AthenaResolveColumnInfo(row.label, row.precision, row.scale).recognized,
          string("ColumnInfo ") + row.label + " with precision " + to_string(row.precision) + " and scale " +
              to_string(row.scale) + " is not recognized, so the column is read as VARCHAR");
  }
  CheckEq(AthenaResolveColumnInfo("decimal", 18, 9).type.ToString(), "DECIMAL(18,9)",
          "ColumnInfo decimal takes its precision and scale");
  CheckEq(AthenaResolveColumnInfo("Decimal", 12, 2).type.ToString(), "DECIMAL(12,2)",
          "a label in another case keeps its precision and scale, as every spelling resolves case-insensitively");
  CheckEq(AthenaResolveColumnInfo(" decimal ", 12, 2).type.ToString(), "DECIMAL(12,2)",
          "and so does a label with surrounding blanks");
  CheckEq(AthenaResolveColumnInfo("numeric", 18, 9).type.ToString(), "DECIMAL(10,0)",
          "a label the registry does not parameterize ignores the fields and resolves as a spelling");
  CheckEq(AthenaResolveColumnInfo("decimal(12,2)", 0, 0).type.ToString(), "DECIMAL(12,2)",
          "a parameterised label resolves as a spelling");
  CheckEq(AthenaResolveColumnInfo("bigint", 19, 0).type.ToString(), "BIGINT", "fields on a plain label are ignored");
}

FED_TEST(TypeRegistryParameterisedSpellingsDropTheirParameters) {
  CheckResolves("time(3)", LogicalType::TIME);
  CheckResolves("timestamp(6)", LogicalType::TIMESTAMP);
  CheckResolves("timestamp(3) with time zone", LogicalType::TIMESTAMP_TZ);
  CheckResolves("time(3) with time zone", LogicalType::TIME_TZ);
  CheckResolves("TIMESTAMP(3)  WITH TIME ZONE", LogicalType::TIMESTAMP_TZ);
  CheckResolves(" time (0) ", LogicalType::TIME);
  CheckResolves("time()", LogicalType::TIME);
  CheckResolves("time(x)", LogicalType::TIME);
  CheckResolves("date(3)", LogicalType::DATE);
  CheckResolves("char (5)", LogicalType::VARCHAR);
  CheckResolves("boolean(3)", LogicalType::BOOLEAN);
  CheckResolves("uuid(16)", LogicalType::UUID);
  CheckResolves("int(x)", LogicalType::INTEGER);
  CheckResolves("array<int(3)>", LogicalType::LIST(LogicalType::INTEGER));
  CheckResolves("varchar (10)", LogicalType::VARCHAR);
  CheckResolves("decimal (3,2)", LogicalType::DECIMAL(3, 2));
  CheckUnrecognized("decimal\t(10,2)");
  CheckUnrecognized("numeric\t(3)");
  CheckResolves("numeric (3)", LogicalType::DECIMAL(3, 0));
  for (const char* refused :
       {"time(3", "time(3) with zone", "timestamp(3)x", "timestamp(3) with time zone(1)", "nosuchtype(3)", "(3)"}) {
    CheckUnrecognized(refused);
  }
  Check(AthenaDeclaredType(AthenaResolveTypeSpelling("timestamp(3) with time zone").type) == LogicalType::TIMESTAMP_TZ,
        "a parameter-stripped zoned spelling follows its base row");
}

FED_TEST(TypeRegistryAthenaDuckDbPrecisionLabelsAreTyped) {
  struct Row {
    const char* label;
    LogicalType type;
  } rows[] = {{"TIMESTAMP_S", LogicalType::TIMESTAMP_S},
              {"TIMESTAMP_MS", LogicalType::TIMESTAMP_MS},
              {"TIMESTAMP_NS", LogicalType::TIMESTAMP_NS},
              {"TIME_NS", LogicalType::TIME_NS}};
  for (const auto& row : rows) {
    CheckEq(AthenaResolveColumnInfo(row.label, 0, 0).type.ToString(), row.type.ToString(),
            string("the ColumnInfo label Athena DuckDB writes for the type is typed: ") + row.label);
    Check(AthenaDeclaredType(row.type) == row.type, string("typed on Athena DuckDB: ") + row.label);
  }
  CheckUnrecognized("variant");
  CheckEq(AthenaDeclaredType(AthenaResolveColumnInfo("VARIANT", 0, 0).type).ToString(), "VARCHAR",
          "a VARIANT result column stays text: its text cannot be cast back to the value the engine held");
}

FED_TEST(TypeRegistryIntervalSpellingsAreTyped) {
  for (const char* spelling : {"interval", "interval year to month", "interval day to second"}) {
    CheckResolves(spelling, LogicalType::INTERVAL);
  }
  CheckEq(AthenaResolveColumnInfo("INTERVAL", 0, 0).type.ToString(), "INTERVAL",
          "the ColumnInfo label Athena DuckDB writes for an interval is typed, and a Glue column declared with a "
          "qualified interval spelling stays typed too");
}

FED_TEST(TypeRegistryVarbyteIsBlob) {
  CheckResolves("varbyte", LogicalType::BLOB);
  CheckResolves(" VarByte ", LogicalType::BLOB);
  CheckResolves("array<varbyte>", LogicalType::LIST(LogicalType::BLOB));
  CheckResolves("varbyte(64000)", LogicalType::BLOB);
}

FED_TEST(TypeRegistryListGenericIsArray) {
  CheckResolves("list<int>", LogicalType::LIST(LogicalType::INTEGER));
  CheckResolves("LIST< bigint >", LogicalType::LIST(LogicalType::BIGINT));
  CheckResolves("list<list<int>>", LogicalType::LIST(LogicalType::LIST(LogicalType::INTEGER)));
  CheckResolves("list<struct<a:int,b:boolean>>",
                LogicalType::LIST(LogicalType::STRUCT({{"a", LogicalType::INTEGER}, {"b", LogicalType::BOOLEAN}})));
  CheckResolves("array<list<int>>", LogicalType::LIST(LogicalType::LIST(LogicalType::INTEGER)));
  CheckResolves("map<string,list<int>>",
                LogicalType::MAP(LogicalType::VARCHAR, LogicalType::LIST(LogicalType::INTEGER)));
  CheckResolves("list<varbyte>", LogicalType::LIST(LogicalType::BLOB));
  CheckResolves("list<struct<a:date,b:decimal(10,2)>>",
                LogicalType::LIST(LogicalType::STRUCT({{"a", LogicalType::DATE}, {"b", LogicalType::DECIMAL(10, 2)}})));
  CheckResolves("list<timestamptz>", LogicalType::LIST(LogicalType::TIMESTAMP_TZ));
  CheckResolves("array<string>", LogicalType::LIST(LogicalType::VARCHAR));
  CheckResolves("array<timestamp>", LogicalType::LIST(LogicalType::TIMESTAMP));
  for (const char* refused :
       {"list", "list<>", "list<nosuchtype>", "list<int", "list<int,int>", "array<list<>>",
        "struct<t:list<nosuchtype>>", "map<string,list<int,int>>", "struct<a:list<string>,b:nosuchtype>",
        "struct<b:nosuchtype,a:list<string>>", "map<nosuchtype,list<string>>", "map<list<string>,nosuchtype>",
        "list<struct<a:list<string>,b:nosuchtype>>"}) {
    CheckUnrecognized(refused);
  }
}

FED_TEST(TypeRegistryListElementTheMirrorSpellsAmbiguouslyIsFlagged) {
  const auto strings = LogicalType::LIST(LogicalType::VARCHAR);
  const auto instants = LogicalType::LIST(LogicalType::TIMESTAMP);
  for (const char* spelling : {"list<string>", "list<char>", "list<varchar>", "LIST< String >"}) {
    CheckAmbiguous(spelling, strings);
  }
  CheckAmbiguous("list<timestamp>", instants);
  CheckAmbiguous("list<struct<t:string>>", LogicalType::LIST(LogicalType::STRUCT({{"t", LogicalType::VARCHAR}})));
  CheckAmbiguous("list<list<timestamp>>", LogicalType::LIST(instants));
  CheckAmbiguous("list<map<int,string>>",
                 LogicalType::LIST(LogicalType::MAP(LogicalType::INTEGER, LogicalType::VARCHAR)));
  CheckAmbiguous("list<array<string>>", LogicalType::LIST(strings));
  CheckAmbiguous("array<list<string>>", LogicalType::LIST(strings));
  CheckAmbiguous("struct<t:list<string>>", LogicalType::STRUCT({{"t", strings}}));
  CheckAmbiguous("struct<a:int,b:struct<c:list<timestamp>>>",
                 LogicalType::STRUCT({{"a", LogicalType::INTEGER}, {"b", LogicalType::STRUCT({{"c", instants}})}}));
  CheckAmbiguous("map<string,list<string>>", LogicalType::MAP(LogicalType::VARCHAR, strings));
  CheckAmbiguous("map<list<string>,int>", LogicalType::MAP(strings, LogicalType::INTEGER));
  CheckResolves("array<string>", strings);
  CheckResolves("array<timestamp>", instants);
  CheckResolves("list<uuid>", LogicalType::LIST(LogicalType::UUID));
  CheckResolves("list<time>", LogicalType::LIST(LogicalType::TIME));
  CheckResolves("struct<t:string>", LogicalType::STRUCT({{"t", LogicalType::VARCHAR}}));
  CheckResolves("map<string,timestamp>", LogicalType::MAP(LogicalType::VARCHAR, LogicalType::TIMESTAMP));
}

FED_TEST(TypeRegistryBareCharIsVarchar) {
  CheckResolves("char", LogicalType::VARCHAR);
  CheckResolves(" CHAR ", LogicalType::VARCHAR);
  CheckResolves("struct<c:char>", LogicalType::STRUCT({{"c", LogicalType::VARCHAR}}));
  CheckEq(AthenaResolveColumnInfo("char", 0, 0).type.ToString(), "VARCHAR", "a bare char label is typed text");
  CheckUnrecognized("char(0)");
  CheckUnrecognized("character");
}

FED_TEST(TypeRegistryLocalTimeZoneTimestampIsZoned) {
  CheckResolves("timestamp_with_local_time_zone", LogicalType::TIMESTAMP_TZ);
  CheckResolves("TIMESTAMP_WITH_LOCAL_TIME_ZONE", LogicalType::TIMESTAMP_TZ);
  CheckResolves("array<timestamp_with_local_time_zone>", LogicalType::LIST(LogicalType::TIMESTAMP_TZ));
  CheckResolves("timestamp_with_local_time_zone(3)", LogicalType::TIMESTAMP_TZ);
  Check(
      AthenaDeclaredType(AthenaResolveTypeSpelling("timestamp_with_local_time_zone").type) == LogicalType::TIMESTAMP_TZ,
      "the local time zone spelling is declared zoned like timestamptz");
}

FED_TEST(TypeRegistryBlankRunsBeforeParametersResolveInLinearTime) {
  const string spelling = "decimal" + string(200000, ' ') + "(10,2)";
  const auto start = std::chrono::steady_clock::now();
  CheckResolves(spelling, LogicalType::DECIMAL(10, 2));
  const auto elapsed =
      std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - start).count();
  Check(elapsed < 10000, "200000 blanks before the parameters resolve in " + to_string(elapsed) +
                             " ms; a linear pass takes milliseconds where one Replace per blank took minutes");
  CheckUnrecognized("decimal" + string(200000, ' ') + "\t(10,2)");
}
