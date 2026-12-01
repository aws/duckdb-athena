// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "arrow_helpers.hpp"
#include "duckdb/common/arrow/arrow_converter.hpp"
#include "duckdb/common/arrow/arrow_type_extension.hpp"
#include "duckdb/common/arrow/schema_metadata.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/function/table/arrow.hpp"
#include "duckdb/main/config.hpp"
#include "nanoarrow/nanoarrow.h"
#include "source/type_registry.hpp"

using namespace duckdb;
using fedtest::ArrowIpcFromQuery;
using fedtest::Check;
using fedtest::CheckEq;
using fedtest::CheckNoThrow;
using fedtest::CheckThrows;
using fedtest::Contains;
using fedtest::FedTestDB;
using fedtest::MetadataValue;
using fedtest::RegisterBytesRef;
using fedtest::RegisterRef;
using fedtest::SignedGetStreamResult;

namespace {

struct Spec {
  string name;
  string format;
  vector<Spec> children;
  bool dictionary = false;
  bool empty_name = false;
  vector<std::pair<string, string>> metadata;
};

Spec Field(const string& name, const string& format, vector<Spec> children = {}) {
  Spec spec;
  spec.name = name;
  spec.format = format;
  spec.children = std::move(children);
  return spec;
}

void Ok(int code, const char* what) {
  if (code != NANOARROW_OK) {
    throw std::runtime_error(string("schema builder: ") + what);
  }
}

void BuildInto(ArrowSchema* schema, const Spec& spec) {
  ArrowSchemaInit(schema);
  if (!spec.format.empty()) {
    Ok(ArrowSchemaSetFormat(schema, spec.format.c_str()), "format");
  }
  if (!spec.name.empty() || spec.empty_name) {
    Ok(ArrowSchemaSetName(schema, spec.name.c_str()), "name");
  }
  if (!spec.children.empty()) {
    Ok(ArrowSchemaAllocateChildren(schema, static_cast<int64_t>(spec.children.size())), "children");
    for (idx_t i = 0; i < spec.children.size(); i++) {
      BuildInto(schema->children[i], spec.children[i]);
    }
  }
  if (spec.dictionary) {
    Ok(ArrowSchemaAllocateDictionary(schema), "dictionary");
    BuildInto(schema->dictionary, Field("", "u"));
  }
  if (!spec.metadata.empty()) {
    ArrowBuffer buffer;
    Ok(ArrowMetadataBuilderInit(&buffer, nullptr), "metadata init");
    for (auto& kv : spec.metadata) {
      Ok(ArrowMetadataBuilderAppend(&buffer, ArrowCharView(kv.first.c_str()), ArrowCharView(kv.second.c_str())),
         "metadata append");
    }
    Ok(ArrowSchemaSetMetadata(schema, reinterpret_cast<const char*>(buffer.data)), "metadata set");
    ArrowBufferReset(&buffer);
  }
}

struct OwnedSchema {
  explicit OwnedSchema(vector<Spec> columns) {
    Spec root;
    root.format = "+s";
    root.children = std::move(columns);
    BuildInto(&schema, root);
  }
  ~OwnedSchema() {
    if (schema.release) {
      schema.release(&schema);
    }
  }
  ArrowSchema& Column(idx_t i) { return *schema.children[i]; }
  ArrowSchema schema;
};

using Declared = case_insensitive_map_t<LogicalType>;

idx_t RecoveredCount(const LogicalType& declared, const Spec& column) {
  OwnedSchema owned({column});
  Declared map{{column.name.empty() ? string("c") : column.name, declared}};
  return RecoverUntaggedColumnTypes(owned.schema, map);
}

LogicalType Enum(const vector<string>& members) {
  Vector names(LogicalType::VARCHAR, members.size());
  for (idx_t i = 0; i < members.size(); i++) {
    names.SetValue(i, Value(members[i]));
  }
  return LogicalType::ENUM(names, members.size());
}

string Vendor() { return FedNames().arrow_vendor; }

const char* const EXOTIC_SCALARS_SQL =
    "SELECT '340282366920938463463374607431768211455'::UHUGEINT AS uh, '6ba7b810-9dad-11d1-80b4-00c04fd430c8'::UUID AS "
    "u, "
    "'12:34:56.123456+02'::TIMETZ AS tz, '101'::BIT AS bt, '12345'::BIGNUM AS bn, union_value(big := 1::HUGEINT) AS "
    "unh";

const char* const EXOTIC_SCALARS_TYPED =
    "UHUGEINT|340282366920938463463374607431768211455|UUID|6ba7b810-9dad-11d1-80b4-00c04fd430c8|TIME|"
    "12:34:56.123456|BIT|101|BIGNUM|12345|UNION(big HUGEINT)|1";

const char* const EXOTIC_SCALARS_COLUMNS =
    "SELECT typeof(uh), uh, typeof(u), u, typeof(tz), tz, typeof(bt), bt, typeof(bn), bn, typeof(unh), unh FROM ";

string TextTypeMetadata() { return "{\"type_name\":\"declared_from_text\",\"vendor_name\":\"" + Vendor() + "\"}"; }

string OpaqueTypeMetadata(const string& type_name) {
  return ArrowSchemaMetadata::NonCanonicalType(type_name, "DuckDB").GetOption(ArrowSchemaMetadata::ARROW_METADATA_KEY);
}

}  // namespace

FED_TEST(RecoveryNothingToDo) {
  OwnedSchema owned({Field("a", "d:38,0")});
  CheckEq(to_string(RecoverUntaggedColumnTypes(owned.schema, Declared())), "0",
          "an empty declared map restates nothing");
  Declared other{{"zzz", LogicalType::HUGEINT}};
  CheckEq(to_string(RecoverUntaggedColumnTypes(owned.schema, other)), "0", "an undeclared column is left alone");
  CheckEq(string(owned.Column(0).format), "d:38,0", "the format is untouched");

  OwnedSchema empty({});
  Declared some{{"a", LogicalType::HUGEINT}};
  CheckEq(to_string(RecoverUntaggedColumnTypes(empty.schema, some)), "0", "a schema with no columns restates nothing");

  OwnedSchema unnamed({Field("", "d:38,0")});
  Declared blank{{"", LogicalType::HUGEINT}};
  CheckEq(to_string(RecoverUntaggedColumnTypes(unnamed.schema, blank)), "0", "an unnamed column cannot be matched");
}

FED_TEST(RecoveryHugeintFromDecimal128) {
  OwnedSchema owned({Field("H", "d:38,0"), Field("other", "i")});
  Declared declared{{"h", LogicalType::HUGEINT}};
  CheckEq(to_string(RecoverUntaggedColumnTypes(owned.schema, declared)), "1",
          "one column restated, matched by name CI");
  CheckEq(string(owned.Column(0).format), "w:16", "decimal128(38,0) becomes fixed_size_binary(16)");
  CheckEq(MetadataValue(owned.Column(0), "ARROW:extension:name"), "arrow.opaque", "tagged arrow.opaque");
  CheckEq(MetadataValue(owned.Column(0), "ARROW:extension:metadata"),
          "{\"type_name\":\"hugeint\",\"vendor_name\":\"DuckDB\"}", "tagged as DuckDB hugeint");
  CheckEq(string(owned.Column(1).name), "other", "the other column survives the deep copy");
  CheckEq(string(owned.Column(1).format), "i", "and keeps its format");
}

FED_TEST(RecoveryUhugeintFromFixedBinary) {
  OwnedSchema owned({Field("u", "w:16")});
  Declared declared{{"u", LogicalType::UHUGEINT}};
  CheckEq(to_string(RecoverUntaggedColumnTypes(owned.schema, declared)), "1", "w:16 qualifies for UHUGEINT");
  CheckEq(string(owned.Column(0).format), "w:16", "format unchanged");
  Check(Contains(MetadataValue(owned.Column(0), "ARROW:extension:metadata"), "\"uhugeint\""), "tagged uhugeint");
}

FED_TEST(RecoveryLeafMismatchesAreLeftAlone) {
  CheckEq(to_string(RecoveredCount(LogicalType::HUGEINT, Field("c", "i"))), "0", "HUGEINT over int32");
  CheckEq(to_string(RecoveredCount(LogicalType::HUGEINT, Field("c", "d:38,2"))), "0", "HUGEINT over a scaled decimal");
  CheckEq(to_string(RecoveredCount(LogicalType::BIT, Field("c", "u"))), "0", "BIT over text");
  CheckEq(to_string(RecoveredCount(LogicalType::UUID, Field("c", "z"))), "0", "UUID over binary");
  CheckEq(to_string(RecoveredCount(LogicalType::TIME_TZ, Field("c", "ttu"))), "0", "TIMETZ over time64");
  CheckEq(to_string(RecoveredCount(LogicalType::INTEGER, Field("c", "u"))), "0", "INTEGER is not text-recoverable");
  CheckEq(to_string(RecoveredCount(LogicalType::HUGEINT, Field("c", ""))), "0", "a field with no format");

  Spec dict = Field("c", "i");
  dict.dictionary = true;
  CheckEq(to_string(RecoveredCount(LogicalType::UUID, dict)), "0", "a dictionary-encoded field is never restated");

  Spec tagged = Field("c", "u");
  tagged.metadata = {{"ARROW:extension:name", "arrow.uuid"}};
  CheckEq(to_string(RecoveredCount(LogicalType::UUID, tagged)), "0", "an already-tagged field is left to arrow_scan");

  auto aliased = LogicalType(LogicalType::UUID).WithAlias("my_uuid");
  CheckEq(to_string(RecoveredCount(aliased, Field("c", "u"))), "0", "an aliased declared type is not spelled out");
}

FED_TEST(RecoveryBitKeepsFormat) {
  OwnedSchema owned({Field("b", "z")});
  Declared declared{{"b", LogicalType::BIT}};
  CheckEq(to_string(RecoverUntaggedColumnTypes(owned.schema, declared)), "1", "binary qualifies for BIT");
  CheckEq(string(owned.Column(0).format), "z", "format unchanged");
  Check(Contains(MetadataValue(owned.Column(0), "ARROW:extension:metadata"), "\"bit\""), "tagged bit");
}

FED_TEST(RecoveryTextFormsTagDeclaredType) {
  for (auto format : {"u", "U", "vu"}) {
    OwnedSchema owned({Field("u", format)});
    Declared declared{{"u", LogicalType::UUID}};
    CheckEq(to_string(RecoverUntaggedColumnTypes(owned.schema, declared)), "1", string("UUID over ") + format);
    CheckEq(string(owned.Column(0).format), format, "string format unchanged");
    CheckEq(MetadataValue(owned.Column(0), "ARROW:extension:metadata"), TextTypeMetadata(),
            "tagged with the artifact's declared_from_text type");
    CheckEq(MetadataValue(owned.Column(0), FedNames().declared_type_key), "UUID", "declared type rides along");
  }
  OwnedSchema owned({Field("m", "u"), Field("tz", "u")});
  Declared declared{{"m", Enum({"sad", "ok"})}, {"tz", LogicalType::TIME_TZ}};
  CheckEq(to_string(RecoverUntaggedColumnTypes(owned.schema, declared)), "2", "ENUM and TIMETZ over text");
  CheckEq(MetadataValue(owned.Column(0), FedNames().declared_type_key), "ENUM('sad', 'ok')", "ENUM members spelled");
  CheckEq(MetadataValue(owned.Column(1), FedNames().declared_type_key), "TIME WITH TIME ZONE", "TIMETZ spelled");
}

FED_TEST(RecoveryPreservesExistingMetadata) {
  Spec column = Field("h", "d:38,0");
  column.metadata = {{"origin", "source"}};
  OwnedSchema owned({column});
  Declared declared{{"h", LogicalType::HUGEINT}};
  CheckEq(to_string(RecoverUntaggedColumnTypes(owned.schema, declared)), "1", "restated");
  CheckEq(MetadataValue(owned.Column(0), "origin"), "source", "existing metadata keys are kept");
}

FED_TEST(RecoveryDescendsIntoListsAndArrays) {
  auto hugeint = LogicalType::HUGEINT;
  for (auto format : {"+l", "+L", "+vl", "+vL"}) {
    CheckEq(to_string(RecoveredCount(LogicalType::LIST(hugeint), Field("c", format, {Field("item", "d:38,0")}))), "1",
            string("LIST(HUGEINT) over ") + format);
  }
  CheckEq(to_string(RecoveredCount(LogicalType::LIST(hugeint), Field("c", "+s", {Field("item", "d:38,0")}))), "0",
          "LIST over a struct");
  CheckEq(to_string(RecoveredCount(LogicalType::LIST(hugeint), Field("c", "+l"))), "0", "LIST with no child");
  auto array = LogicalType::ARRAY(hugeint, 2);
  CheckEq(to_string(RecoveredCount(array, Field("c", "+w:2", {Field("item", "d:38,0")}))), "1", "ARRAY over +w:2");
  CheckEq(to_string(RecoveredCount(array, Field("c", "+l", {Field("item", "d:38,0")}))), "0", "ARRAY over a list");
  CheckEq(to_string(RecoveredCount(array, Field("c", "+w:2"))), "0", "ARRAY with no child");
}

FED_TEST(RecoveryDescendsIntoStructs) {
  child_list_t<LogicalType> members{{"a", LogicalType::UUID}, {"b", LogicalType::INTEGER}};
  auto strct = LogicalType::STRUCT(members);
  CheckEq(to_string(RecoveredCount(strct, Field("c", "+s", {Field("A", "u"), Field("b", "i")}))), "1",
          "STRUCT child matched by name CI");
  CheckEq(to_string(RecoveredCount(strct, Field("c", "+s", {Field("a", "u")}))), "0", "STRUCT child count differs");
  CheckEq(to_string(RecoveredCount(strct, Field("c", "+s", {Field("x", "u"), Field("b", "i")}))), "0",
          "STRUCT child name differs");
  CheckEq(to_string(RecoveredCount(strct, Field("c", "+s", {Field("", "u"), Field("b", "i")}))), "0",
          "STRUCT child unnamed");
  CheckEq(to_string(RecoveredCount(strct, Field("c", "+l", {Field("a", "u"), Field("b", "i")}))), "0",
          "STRUCT over a list");
}

FED_TEST(RecoveryDescendsIntoMaps) {
  auto map = LogicalType::MAP(LogicalType::UUID, LogicalType::HUGEINT);
  auto entries = [](const string& format, vector<Spec> kv) { return Field("entries", format, std::move(kv)); };
  CheckEq(
      to_string(RecoveredCount(map, Field("c", "+m", {entries("+s", {Field("key", "u"), Field("value", "d:38,0")})}))),
      "2", "MAP key and value both restated");
  CheckEq(
      to_string(RecoveredCount(map, Field("c", "+l", {entries("+s", {Field("key", "u"), Field("value", "d:38,0")})}))),
      "0", "MAP over a list");
  CheckEq(
      to_string(RecoveredCount(map, Field("c", "+m", {entries("+l", {Field("key", "u"), Field("value", "d:38,0")})}))),
      "0", "MAP whose entries are not a struct");
  CheckEq(to_string(RecoveredCount(map, Field("c", "+m", {entries("+s", {Field("key", "u")})}))), "0",
          "MAP entries with one field");
  CheckEq(to_string(RecoveredCount(map, Field("c", "+m"))), "0", "MAP with no entries");
  Spec tagged_entries = entries("+s", {Field("key", "u"), Field("value", "d:38,0")});
  tagged_entries.metadata = {{"ARROW:extension:name", "x.custom"}};
  CheckEq(to_string(RecoveredCount(map, Field("c", "+m", {tagged_entries}))), "0", "MAP whose entries are tagged");
}

FED_TEST(RecoveryDescendsIntoUnions) {
  child_list_t<LogicalType> union_members{{"k", LogicalType::HUGEINT}, {"s", LogicalType::VARCHAR}};
  auto un = LogicalType::UNION(union_members);
  CheckEq(to_string(RecoveredCount(un, Field("c", "+us:0,1", {Field("k", "d:38,0"), Field("s", "u")}))), "1",
          "sparse UNION member restated");
  CheckEq(to_string(RecoveredCount(un, Field("c", "+ud:0,1", {Field("k", "d:38,0"), Field("s", "u")}))), "1",
          "dense UNION member restated");
  CheckEq(to_string(RecoveredCount(un, Field("c", "+s", {Field("k", "d:38,0"), Field("s", "u")}))), "0",
          "UNION over a struct");
  CheckEq(to_string(RecoveredCount(un, Field("c", "+us:0", {Field("k", "d:38,0")}))), "0",
          "UNION member count differs");
}

FED_TEST(RecoveryStopsAtScalarsOverContainersAndTaggedContainers) {
  CheckEq(to_string(RecoveredCount(LogicalType::INTEGER, Field("c", "+l", {Field("item", "d:38,0")}))), "0",
          "a scalar declared over a container");
  Spec tagged_list = Field("c", "+l", {Field("item", "d:38,0")});
  tagged_list.metadata = {{"ARROW:extension:name", "x.custom"}};
  CheckEq(to_string(RecoveredCount(LogicalType::LIST(LogicalType::HUGEINT), tagged_list)), "0",
          "a tagged container is not entered");
}

FED_TEST(RecoveryNestedRewritesTheChild) {
  OwnedSchema owned({Field("m", "+m", {Field("entries", "+s", {Field("key", "u"), Field("value", "d:38,0")})})});
  Declared declared{{"m", LogicalType::MAP(LogicalType::VARCHAR, LogicalType::HUGEINT)}};
  CheckEq(to_string(RecoverUntaggedColumnTypes(owned.schema, declared)), "1", "only the HUGEINT value qualifies");
  auto& entries = *owned.Column(0).children[0];
  CheckEq(string(entries.children[0]->format), "u", "VARCHAR key untouched");
  Check(!entries.children[0]->metadata, "VARCHAR key untagged");
  CheckEq(string(entries.children[1]->format), "w:16", "HUGEINT value restated");
}

namespace {

ArrowTypeExtension TextExtension(FedTestDB& t) {
  ArrowExtensionMetadata info(ArrowExtensionMetadata::ARROW_EXTENSION_NON_CANONICAL, Vendor(), "declared_from_text",
                              "u");
  return DBConfig::GetConfig(t.Instance()).GetArrowExtension(info);
}

Spec TaggedText(const string& format, const string& declared, bool with_declared = true) {
  Spec spec = Field("c", format);
  spec.metadata = {{"ARROW:extension:name", "arrow.opaque"}, {"ARROW:extension:metadata", TextTypeMetadata()}};
  if (with_declared) {
    spec.metadata.emplace_back(FedNames().declared_type_key, declared);
  }
  return spec;
}

vector<LogicalType> BoundTypes(FedTestDB& t, ArrowSchema& schema) {
  vector<LogicalType> types;
  t.InTransaction([&](ClientContext& context) {
    ArrowTableSchema table;
    ArrowTableFunction::PopulateArrowTableSchema(context, table, schema);
    types = table.GetTypes();
  });
  return types;
}

vector<LogicalType> BoundTypes(FedTestDB& t, vector<Spec> columns) {
  OwnedSchema owned(std::move(columns));
  return BoundTypes(t, owned.schema);
}

fedtest::FieldMetadata Spellings(const vector<string>& keys) {
  fedtest::FieldMetadata details;
  for (auto& column : vector<std::pair<string, string>>{{"uh", "UHUGEINT"},
                                                        {"u", "UUID"},
                                                        {"tz", "TIME WITH TIME ZONE"},
                                                        {"bt", "BIT"},
                                                        {"bn", "BIGNUM"},
                                                        {"unh", "UNION(big HUGEINT)"}}) {
    for (auto& key : keys) {
      details[column.first].emplace_back(key, column.second);
    }
  }
  return details;
}

Spec Detailed(Spec spec, const string& spelled, const string& key = ATHENA_TYPE_DETAILS_KEY) {
  spec.metadata.emplace_back(key, spelled);
  return spec;
}

Spec UhugeintColumn(const string& name) { return Detailed(Field(name, "d:38,0"), "UHUGEINT"); }

Spec WriterTaggedUhugeintColumn(const string& name) {
  Spec spec = Field(name, "w:16");
  spec.metadata = {{"ARROW:extension:name", "arrow.opaque"},
                   {"ARROW:extension:metadata", OpaqueTypeMetadata("uhugeint")},
                   {"ATHENA:type", "UHUGEINT"},
                   {ATHENA_TYPE_DETAILS_KEY, "UHUGEINT"}};
  return spec;
}

Spec BareEnumDictionary() {
  Spec dictionary = Detailed(Field("en", "c"), "ENUM");
  dictionary.dictionary = true;
  return dictionary;
}

string NestedFiveDeep() {
  string nested = "HUGEINT";
  for (idx_t i = 0; i < 5; i++) {
    nested = "STRUCT(a " + nested + ")";
  }
  return nested;
}

struct ThrowCase {
  string what;
  vector<Spec> columns;
  vector<string> needles;
};

vector<ThrowCase> MissingKeyCases() {
  Spec old = Detailed(Field("old", "d:38,0"), "UHUGEINT", "ATHENA:TypeDetail");
  old.metadata.emplace_back("ATHENA:Type", "UHUGEINT");
  return {
      {"no metadata at all", {Field("plain", "i")}, {"column 'plain'", "without"}},
      {"the CamelCase keys alone", {old}, {"column 'old'", "without"}},
      {"the coarse ATHENA:type alone",
       {Detailed(Field("coarse", "d:38,0"), "UHUGEINT", "ATHENA:type")},
       {"column 'coarse'", "without"}},
      {"an empty spelling, which is treated as missing",
       {Detailed(Field("blank", "u"), "")},
       {"column 'blank'", "without"}},
      {"a second occurrence of a name without the key",
       {Detailed(Field("dup", "u"), "UUID"), Field("DUP", "u")},
       {"column 'DUP'", "without"}},
      {"a first occurrence of a name without the key",
       {Field("dup", "u"), Detailed(Field("DUP", "u"), "UUID")},
       {"column 'dup'", "without"}},
      {"an empty spelling followed by a same-named column without the key",
       {Detailed(Field("dup", "u"), ""), Field("DUP", "u")},
       {"column 'dup'", "without"}},
  };
}

vector<ThrowCase> KeptPhysicalCases() {
  string wide = "STRUCT(f0 INTEGER";
  for (idx_t i = 1; wide.size() <= MAX_TYPE_DETAILS_BYTES; i++) {
    wide += ", f" + to_string(i) + " INTEGER";
  }
  wide += ")";
  const string shown = "STRUCT(\"" + string(MAX_TYPE_DETAILS_BYTES - 9, 'a');
  const string straddling = shown + "\xC3\xA9\" INTEGER)";
  string chain = "INTEGER";
  for (idx_t i = 0; i < 65; i++) {
    chain += "[]";
  }
  return {
      {"an unparseable spelling", {Detailed(Field("bad", "u"), "NOT A TYPE(")}, {"column bad", "NOT A TYPE("}},
      {"a type DuckDB does not have built in", {Detailed(Field("net", "u"), "INET")}, {"column net", "INET"}},
      {"a nested non-built-in type",
       {Detailed(Field("snet", "+s", {Field("a", "u")}), "STRUCT(a INET)")},
       {"column snet", "STRUCT(a INET)"}},
      {"a generated-column suffix", {Detailed(Field("gen", "i"), "AS (1)")}, {"column gen", "AS (1)"}},
      {"a two-column spelling",
       {Detailed(Field("two", "d:38,0"), "UHUGEINT, x INTEGER")},
       {"column two", "more than one column"}},
      {"a spelling over the cap",
       {Detailed(Field("wide", "+s"), wide)},
       {"column wide", to_string(MAX_TYPE_DETAILS_BYTES), to_string(wide.size()) + " bytes"}},
      {"a spelling straddling the cap with a two-byte code point",
       {Detailed(Field("s", "+s", {Field("m", "i")}), straddling)},
       {"'" + shown + "' keeps the physical type", to_string(straddling.size()) + " bytes"}},
      {"a spelling nested past the parser depth", {Detailed(Field("chain", "i"), chain)}, {"column chain"}},
      {"the bare ENUM spelling", {BareEnumDictionary()}, {"column en", "ENUM"}},
      {"a struct member name the writer leaves unquoted",
       {Detailed(Field("ms", "+s", {Field("my field", "i")}), "STRUCT(my field INTEGER)")},
       {"column ms", "STRUCT(my field INTEGER)"}},
      {"a reserved-word struct member the writer leaves unquoted",
       {Detailed(Field("rs", "+s", {Field("order", "i")}), "STRUCT(order INTEGER)")},
       {"column rs", "STRUCT(order INTEGER)"}},
      {"a list of bare ENUM", {Detailed(Field("le", "+l", {Field("item", "c")}), "ENUM[]")}, {"column le", "ENUM[]"}},
      {"an unnamed struct, which the writer spells with empty member names",
       {Detailed(Field("tup", "+s", {Field("element1", "i"), Field("element2", "i")}), "STRUCT( INTEGER,  INTEGER)")},
       {"column tup", "STRUCT( INTEGER,  INTEGER)"}},
      {"the bare NULL spelling", {Detailed(Field("n", "n"), "NULL")}, {"column n", "'NULL'"}},
      {"a list of bare NULL", {Detailed(Field("ln", "+l", {Field("item", "n")}), "NULL[]")}, {"column ln", "NULL[]"}},
      {"a member typed with bare NULL",
       {Detailed(Field("sn", "+s", {Field("null", "n"), Field("b", "i")}), "STRUCT(null NULL, b INTEGER)")},
       {"column sn", "STRUCT(null NULL, b INTEGER)"}},
      {"a name that occurs twice with differing spellings",
       {Detailed(Field("dup", "u"), "UUID"), Detailed(Field("DUP", "u"), "VARCHAR")},
       {"column DUP", "differs", "'UUID'", "'VARCHAR'"}},
  };
}

vector<Spec> TypedColumns() {
  Spec tagged = Detailed(Field("tagged", "w:16"), "HUGEINT");
  tagged.metadata.emplace_back("ARROW:extension:name", "arrow.uuid");
  return {UhugeintColumn("uh"),
          UhugeintColumn("cat"),
          Detailed(Field("lh", "+l", {Field("item", "d:38,0")}), "HUGEINT[]"),
          Detailed(Field("st", "+s", {Field("a", "d:38,0"), Field("b", "u")}), "STRUCT(a HUGEINT, b VARCHAR)"),
          Detailed(Field("un", "+us:0", {Field("big", "d:38,0")}), "UNION(big HUGEINT)"),
          Detailed(Field("u", "u"), "UUID"),
          Detailed(Field("tz", "ttu"), "TIME WITH TIME ZONE"),
          Detailed(Field("d", "d:10,2"), "DECIMAL(10,2)"),
          Field("nokey", "i"),
          tagged,
          BareEnumDictionary(),
          Detailed(Field("nested", "i"), NestedFiveDeep())};
}

}  // namespace

FED_TEST(TextExtensionIsRegisteredOnce) {
  FedTestDB t;
  auto& config = DBConfig::GetConfig(t.Instance());
  ArrowExtensionMetadata info(ArrowExtensionMetadata::ARROW_EXTENSION_NON_CANONICAL, Vendor(), "declared_from_text",
                              "u");
  Check(config.HasArrowExtension(info), "the extension type is registered at load");
  CheckNoThrow([&] { RegisterFederationArrowExtensions(config); }, "registering again is a no-op, not a throw");
  Check(config.HasArrowExtension(info), "still registered");
}

FED_TEST(TextExtensionBindsDeclaredTypeForEachStringFormat) {
  FedTestDB t;
  for (auto format : {"u", "U", "vu"}) {
    auto types = BoundTypes(t, {TaggedText(format, "UUID")});
    Check(types.size() == 1 && types[0].id() == LogicalTypeId::UUID, string("UUID bound from ") + format);
  }
  auto types = BoundTypes(t, {TaggedText("u", "ENUM('a', 'b')")});
  Check(types.size() == 1 && types[0].id() == LogicalTypeId::ENUM, "ENUM bound from text");
  types = BoundTypes(t, {TaggedText("u", "ENUM('it''s', 'null', 'US$5$')")});
  CheckEq(types.at(0).ToString(), "ENUM('it''s', 'null', 'US$5$')",
          "members with a quote, a reserved word or a dollar sign round-trip through the extension's own tag");
}

FED_TEST(TextExtensionRefusesBadTags) {
  FedTestDB t;
  CheckThrows([&] { BoundTypes(t, {TaggedText("u", "", false)}); }, "carries no '" + FedNames().declared_type_key,
              "a tag without the declared type");
  CheckThrows([&] { BoundTypes(t, {TaggedText("u", "NOT_A_TYPE_AT_ALL")}); }, "cannot resolve the declared type",
              "an unresolvable declared type");
  CheckThrows([&] { BoundTypes(t, {TaggedText("u", "INTEGER")}); },
              "INTEGER is not a type this extension reads from its text form", "a lossy declared type");
  CheckThrows([&] { BoundTypes(t, {TaggedText("i", "UUID")}); }, "Arrow format 'i' is not a string type",
              "a tag on a non-string field");
  CheckThrows([&] { BoundTypes(t, {TaggedText("u", "UUID" + string(MAX_TYPE_DETAILS_BYTES, ' '))}); }, "byte cap",
              "a declared type over the spelling cap is refused before it is parsed");
}

FED_TEST(TextExtensionIsReadOnly) {
  FedTestDB t;
  auto extension = TextExtension(t);
  Check(extension.populate_arrow_schema != nullptr, "registration carries an export callback");
  CheckThrows(
      [&] {
        DuckDBArrowSchemaHolder holder;
        ArrowSchema child;
        extension.populate_arrow_schema(holder, child, LogicalType::UUID, t.Context(), extension);
      },
      "Arrow extension type is read-only", "export through it is refused");
}

FED_TEST(TypeDetailsKeepThePhysicalTypeForTheWriterBareNull) {
  FedTestDB t;
  t.Query("SET enable_logging = true");
  t.Query("SET logging_level = 'debug'");
  t.Query("CALL enable_logging('athena')");
  t.Query("SET logging_level = 'trace'");
  fedtest::RegisterBytesRef(t, "fedref_null", ArrowIpcFromQuery(t.con, "SELECT NULL AS n, [] AS ln, 7 AS i"));
  CheckEq(t.Rows("SELECT typeof(n), typeof(ln), typeof(i), n IS NULL, len(ln), i FROM fedref_null").at(0),
          "\"NULL\"|\"NULL\"[]|INTEGER|true|0|7",
          "a NULL column and a list of it read with the physical type the Arrow null format carries");
  const auto traced = StringUtil::Join(t.Rows("SELECT message FROM duckdb_logs WHERE type = 'athena'"), "\n");
  Check(Contains(traced, "Athena result: type details: unresolved spelling keeps the physical type"),
        "the physical-type decision is traced without the source metadata");
  t.Query("SET enable_logging = false");
  CheckEq(fedtest::WriterSpelling(LogicalType::SQLNULL), "NULL", "the harness renders NULL the way the writer does");
  CheckEq(fedtest::WriterSpelling(LogicalType::STRUCT({{"my field", LogicalType::INTEGER}})),
          "STRUCT(my field INTEGER)", "the harness leaves member names unquoted the way the writer does");
}

FED_TEST(TypeDetailsTypeUndeclaredColumnsOfAStreamedResult) {
  FedTestDB t;
  const auto bytes = ArrowIpcFromQuery(t.con, EXOTIC_SCALARS_SQL, Spellings({ATHENA_TYPE_DETAILS_KEY}));
  RegisterRef(t, "fedref_spelled_stream", [&t, bytes](ClientContext& context) {
    return MakeArrowIpcStreamScanRef(context, make_uniq<SignedGetStreamResult>(t, bytes), {});
  });
  CheckEq(t.Rows(string(EXOTIC_SCALARS_COLUMNS) + "fedref_spelled_stream").at(0), EXOTIC_SCALARS_TYPED,
          "the streamed transport types the same columns from the writer's ATHENA:type_details");
}

FED_TEST(TypeDetailsAreMergedOnceForAStreamedResult) {
  FedTestDB t;
  const auto bytes = ArrowIpcFromQuery(t.con, "SELECT 'x' AS net, 7 AS i",
                                       fedtest::FieldMetadata{{"net", {{ATHENA_TYPE_DETAILS_KEY, "INET"}}},
                                                              {"i", {{ATHENA_TYPE_DETAILS_KEY, "INTEGER"}}}});
  t.Query("SET enable_logging = true");
  t.Query("SET logging_level = 'debug'");
  t.Query("CALL enable_logging('athena')");
  t.Query("SET logging_level = 'trace'");
  SignedGetStreamResult result(t, bytes);
  result.SetDeclaredTypes({{"i", LogicalType::INTEGER}});
  for (int read = 0; read < 2; read++) {
    ArrowSchemaWrapper schema;
    FederationStreamResult::GetSchema(reinterpret_cast<ArrowArrayStream*>(result.Handle()), schema.arrow_schema);
  }
  CheckEq(to_string(result.ArrivedColumns().size()), "2", "the arrived-columns lookup reads the schema too");
  t.Query("SET enable_logging = false");
  auto rows = t.Rows(
      "SELECT message FROM duckdb_logs WHERE type = 'athena' AND starts_with(message, 'Athena result: type details: ') "
      "ORDER BY "
      "message");
  CheckEq(to_string(rows.size()), "2",
          "each spelling is traced once across two schema reads and the arrived-columns lookup, not once per read");
  Check(rows.size() == 2 && rows[0] == "Athena result: type details: declared type takes precedence",
        "the declared-type decision is traced once");
  Check(rows.size() == 2 && rows[1] == "Athena result: type details: unresolved spelling keeps the physical type",
        "the physical-type decision is traced once");
}

FED_TEST(TypeDetailsMissingKeyIsRefusedOnEveryStreamedSchemaRead) {
  FedTestDB t;
  const auto bytes = ArrowIpcFromQuery(t.con, "SELECT 7 AS nokey", fedtest::FieldMetadata{{"nokey", {}}});
  SignedGetStreamResult result(t, bytes);
  for (int read = 1; read <= 2; read++) {
    ArrowSchemaWrapper schema;
    CheckThrows(
        [&] {
          FederationStreamResult::GetSchema(reinterpret_cast<ArrowArrayStream*>(result.Handle()), schema.arrow_schema);
        },
        "column 'nokey' arrived without the " + string(ATHENA_TYPE_DETAILS_KEY),
        "schema read " + to_string(read) + " refuses the key-less column by name, the retry the same way");
  }
  fedtest::RegisterBytesRef(t, "fedref_nokey", bytes);
  CheckThrows([&] { t.Rows("SELECT * FROM fedref_nokey"); }, ATHENA_TYPE_DETAILS_KEY,
              "a streamed scan of a key-less column fails through SQL naming the key");
  fedtest::RegisterBytesRef(
      t, "fedref_camel", ArrowIpcFromQuery(t.con, EXOTIC_SCALARS_SQL, Spellings({"ATHENA:TypeDetail", "ATHENA:Type"})));
  CheckThrows([&] { t.Rows(string(EXOTIC_SCALARS_COLUMNS) + "fedref_camel"); },
              "column 'uh' arrived without the " + string(ATHENA_TYPE_DETAILS_KEY),
              "the CamelCase keys alone are a missing key on this fixture's own first column, so the scan is refused");
}

FED_TEST(TypeDetailsTraceDecisionsWithoutSourceMetadata) {
  FedTestDB t;
  OwnedSchema owned({UhugeintColumn("private_column"), UhugeintColumn("private_catalog_column"), BareEnumDictionary()});
  Declared catalog{{"private_catalog_column", LogicalType::HUGEINT}};
  t.Query("CALL enable_logging('athena', level := 'debug')");
  CheckEq(to_string(DeclaredWithSourceTypeDetails(t.Context(), owned.schema, catalog).size()), "2",
          "the merge is unchanged at DEBUG");
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_logs WHERE type = 'athena'"), "0", "metadata decisions require TRACE");
  t.Query("CALL enable_logging('athena')");
  t.Query("SET logging_level = 'trace'");
  CheckEq(to_string(DeclaredWithSourceTypeDetails(t.Context(), owned.schema, catalog).size()), "2",
          "the merge is unchanged at TRACE");
  t.Query("SET enable_logging = false");
  const auto rows = t.Rows("SELECT message FROM duckdb_logs WHERE type = 'athena' ORDER BY message");
  Check(rows.size() == 2 && rows[0] == "Athena result: type details: declared type takes precedence" &&
            rows[1] == "Athena result: type details: unresolved spelling keeps the physical type",
        "only fixed decisions are logged, without column names, type spellings or parser errors");
}

FED_TEST(TypeDetailsThrowForAnUndeclaredColumnWithoutTheKey) {
  FedTestDB t;
  for (auto& c : MissingKeyCases()) {
    OwnedSchema owned(c.columns);
    for (auto& needle : c.needles) {
      CheckThrows([&] { DeclaredWithSourceTypeDetails(t.Context(), owned.schema, Declared{}); }, needle,
                  c.what + " throws naming " + needle);
    }
    CheckThrows([&] { DeclaredWithSourceTypeDetails(t.Context(), owned.schema, Declared{}); },
                "Athena result:", c.what + " throws in the package's error style");
  }
}

FED_TEST(TypeDetailsKeepThePhysicalTypeForASpellingThatDoesNotBind) {
  FedTestDB t;
  t.Query("SET enable_logging = true");
  t.Query("SET logging_level = 'debug'");
  t.Query("CALL enable_logging('athena')");
  t.Query("SET logging_level = 'trace'");
  for (auto& c : KeptPhysicalCases()) {
    t.Query("CALL truncate_duckdb_logs()");
    OwnedSchema owned(c.columns);
    CheckEq(to_string(DeclaredWithSourceTypeDetails(t.Context(), owned.schema, Declared{}).size()), "0",
            c.what + " declares nothing and does not fail the query");
    const auto traced = StringUtil::Join(t.Rows("SELECT message FROM duckdb_logs WHERE type = 'athena'"), "\n");
    Check(Contains(traced, "type details: ") && Contains(traced, "physical type"),
          c.what + " traces the fallback decision");
    for (const auto& needle : c.needles) {
      Check(!Contains(traced, needle), c.what + " does not log source metadata or parser details");
    }
  }
  t.Query("SET enable_logging = false");
  OwnedSchema agreeing({Detailed(Field("k", "i"), "INTEGER"), Detailed(Field("K", "i"), "integer")});
  CheckEq(to_string(DeclaredWithSourceTypeDetails(t.Context(), agreeing.schema, Declared{}).size()), "1",
          "a name that occurs twice with one spelling in any case, as SELECT k, * produces, is typed once");
  Check(TypeVisitor::Contains(FederationBindTypeSpelling(t.Context(), "INET"), LogicalTypeId::UNBOUND),
        "a type name DuckDB does not have built in binds unbound rather than through the catalog");
}

FED_TEST(TypeDetailsDeclareUndeclaredBuiltinColumns) {
  FedTestDB t;
  OwnedSchema owned(TypedColumns());
  Declared catalog{{"cat", LogicalType::HUGEINT}, {"nokey", LogicalType::INTEGER}};
  auto merged = DeclaredWithSourceTypeDetails(t.Context(), owned.schema, catalog);
  CheckEq(to_string(merged.size()), "10", "the writer's type_details declare every undeclared built-in column");
  CheckEq(merged.at("nested").ToString(), NestedFiveDeep(), "a spelling nested five deep binds");
  CheckEq(merged.at("cat").ToString(), "HUGEINT", "a catalog declaration wins over the writer's spelling");
  CheckEq(merged.at("nokey").ToString(), "INTEGER", "a declared column never consults the key");
  CheckEq(merged.at("uh").ToString(), "UHUGEINT", "UHUGEINT declared over decimal128(38,0)");
  CheckEq(merged.at("lh").ToString(), "HUGEINT[]", "DuckDB bracket spellings parse through the engine");
  CheckEq(merged.at("st").ToString(), "STRUCT(a HUGEINT, b VARCHAR)", "STRUCT spelling parses with its field names");
  CheckEq(merged.at("un").ToString(), "UNION(big HUGEINT)", "UNION spelling parses with its member");
  CheckEq(merged.at("u").ToString(), "UUID", "UUID declared");
  CheckEq(merged.at("tz").ToString(), "TIME WITH TIME ZONE", "TIMETZ declared");
  CheckEq(merged.at("d").ToString(), "DECIMAL(10,2)", "the spelling carries precision and scale itself");
  Check(merged.count("tagged") == 0, "a field the writer tagged is left to arrow_scan");
  Check(merged.count("en") == 0,
        "the bare ENUM spelling does not bind, so the dictionary column keeps its physical type");
  CheckEq(to_string(RecoverUntaggedColumnTypes(owned.schema, merged)), "6",
          "the two 128-bit columns, the list item, the struct leaf, the union member and the UUID text are restated");
  CheckEq(string(owned.Column(0).format), "w:16", "UHUGEINT over decimal128 becomes fixed-size binary");
  CheckEq(string(owned.Column(1).format), "w:16", "the catalog's HUGEINT is restated the same way");
  CheckEq(string(owned.Column(2).children[0]->format), "w:16", "the HUGEINT list item is restated");
  CheckEq(string(owned.Column(3).children[0]->format), "w:16", "the HUGEINT struct leaf is restated");
  CheckEq(string(owned.Column(4).children[0]->format), "w:16", "the HUGEINT union member is restated");
  CheckEq(MetadataValue(owned.Column(5), FedNames().declared_type_key), "UUID", "UUID rides the text-form tag");
  CheckEq(string(owned.Column(6).format), "ttu", "time64 stays TIME: the writer dropped the offset");
  CheckEq(string(owned.Column(7).format), "d:10,2", "a DECIMAL the physical type already states is left alone");
  CheckEq(string(owned.Column(10).format), "c", "the ENUM dictionary column is left alone");
}

FED_TEST(TypeDetailsLeaveTheWriterTaggedUhugeintToArrowScan) {
  FedTestDB t;
  OwnedSchema owned({WriterTaggedUhugeintColumn("u"),
                     Detailed(Field("lu", "+l", {WriterTaggedUhugeintColumn("l")}), "UHUGEINT[]"),
                     UhugeintColumn("pre")});
  auto merged = DeclaredWithSourceTypeDetails(t.Context(), owned.schema, Declared{});
  CheckEq(to_string(merged.size()), "2", "the list and the decimal128 column are typed from their spellings");
  Check(merged.count("u") == 0, "the tagged field's spelling is not merged; arrow_scan reads the tag");
  CheckEq(to_string(RecoverUntaggedColumnTypes(owned.schema, merged)), "1",
          "only the decimal128 column is restated; the tagged field and the tagged list item are skipped");
  CheckEq(string(owned.Column(2).format), "w:16", "the restating pass ran over the copied schema");
  for (auto* field : {&owned.Column(0), owned.Column(1).children[0]}) {
    CheckEq(string(field->format) + "|" + MetadataValue(*field, "ARROW:extension:name") + "|" +
                MetadataValue(*field, "ARROW:extension:metadata") + "|" +
                MetadataValue(*field, ATHENA_TYPE_DETAILS_KEY),
            "w:16|arrow.opaque|" + OpaqueTypeMetadata("uhugeint") + "|UHUGEINT",
            string(field->name) + " keeps its format, tag and spelling through the pass");
  }
  merged.emplace("u", LogicalType::UHUGEINT);
  CheckEq(to_string(RecoverUntaggedColumnTypes(owned.schema, merged)), "0",
          "a catalog UHUGEINT over the tagged field is not restated either");
  auto types = BoundTypes(t, owned.schema);
  CheckEq(to_string(types.size()) + "|" + types.at(0).ToString() + "|" + types.at(1).ToString() + "|" +
              types.at(2).ToString(),
          "3|UHUGEINT|UHUGEINT[]|UHUGEINT",
          "arrow_scan binds UHUGEINT from the tag itself, top level and list item, beside the restated column");
}

namespace {

LogicalType Tuple(vector<LogicalType> members) { return LogicalType::TUPLE(std::move(members)); }

Spec Nameless(const string& format) {
  Spec spec = Field("", format);
  spec.empty_name = true;
  return spec;
}

}  // namespace

FED_TEST(RecoveryUnnamesTheWriterTupleChildren) {
  FedTestDB t;
  const auto tuple = Tuple({LogicalType::INTEGER, LogicalType::VARCHAR});
  OwnedSchema owned({Field("c", "+s", {Field("element1", "i"), Field("element2", "u")})});
  Declared declared{{"c", tuple}};
  CheckEq(to_string(RecoverUntaggedColumnTypes(owned.schema, declared)), "1",
          "a TUPLE over the writer's element-numbered struct is restated once");
  CheckEq(string(owned.Column(0).children[0]->name) + "|" + string(owned.Column(0).children[1]->name), "|",
          "its children lose the writer's names");
  CheckEq(string(owned.Column(0).format), "+s", "the struct layout is untouched");
  Check(!owned.Column(0).metadata, "no tag is added");
  CheckEq(BoundTypes(t, owned.schema).at(0).ToString(), "TUPLE(INTEGER, VARCHAR)",
          "arrow_scan binds the engine's TUPLE from the unnamed children");
  OwnedSchema blank({Field("c", "+s", {Nameless("i"), Nameless("u")})});
  CheckEq(to_string(RecoverUntaggedColumnTypes(blank.schema, declared)), "0",
          "children arriving with empty names, the decoder's only no-name form, need nothing");
  CheckEq(BoundTypes(t, blank.schema).at(0).ToString(), "TUPLE(INTEGER, VARCHAR)",
          "and the engine binds them as a TUPLE on its own");
}

FED_TEST(RecoveryTupleSitesFollowTheSpelling) {
  const auto tuple = Tuple({LogicalType::INTEGER, LogicalType::VARCHAR});
  CheckEq(to_string(RecoveredCount(tuple, Field("c", "+s", {Field("a", "i"), Field("b", "u")}))), "1",
          "the spelling decides, whatever the writer called the children");
  CheckEq(to_string(RecoveredCount(tuple, Field("c", "+s", {Field("element1", "i")}))), "0", "TUPLE arity differs");
  CheckEq(to_string(RecoveredCount(tuple, Field("c", "+s", {Field("element1", "i"), Field("", "u")}))), "1",
          "a named child beside a nameless one restates");
  CheckEq(to_string(RecoveredCount(tuple, Field("c", "+l", {Field("element1", "i"), Field("element2", "u")}))), "0",
          "TUPLE over a list");
  Spec tagged = Field("c", "+s", {Field("element1", "i"), Field("element2", "u")});
  tagged.metadata = {{"ARROW:extension:name", "x.custom"}};
  CheckEq(to_string(RecoveredCount(tuple, tagged)), "0", "a tagged tuple field is left to arrow_scan");
  OwnedSchema nameless({Field("c", "+s", {Field("", "i"), Field("", "u")})});
  Declared declared{{"c", tuple}};
  CheckEq(to_string(RecoverUntaggedColumnTypes(nameless.schema, declared)), "1",
          "children that arrive without a name at all are restated too");
  const auto* first = nameless.Column(0).children[0]->name;
  const auto* second = nameless.Column(0).children[1]->name;
  Check(first && !*first && second && !*second, "so the engine never reads a null child name");
}

FED_TEST(RecoveryDescendsIntoTuples) {
  const auto tuple = Tuple({LogicalType::INTEGER, LogicalType::VARCHAR});
  CheckEq(
      to_string(RecoveredCount(LogicalType::LIST(tuple),
                               Field("c", "+l", {Field("l", "+s", {Field("element1", "i"), Field("element2", "u")})}))),
      "1", "a list of TUPLE restates the element struct");
  OwnedSchema leaf({Field("c", "+s", {Field("element1", "d:38,0"), Field("element2", "u")})});
  Declared leaf_declared{{"c", Tuple({LogicalType::HUGEINT, LogicalType::VARCHAR})}};
  CheckEq(to_string(RecoverUntaggedColumnTypes(leaf.schema, leaf_declared)), "2",
          "a TUPLE with a HUGEINT member restates the tuple and the leaf");
  CheckEq(string(leaf.Column(0).children[0]->name) + "|" + string(leaf.Column(0).children[0]->format), "|w:16",
          "the leaf is both unnamed and restated");
  const auto one = Tuple({LogicalType::INTEGER});
  child_list_t<LogicalType> members{{"t", one}};
  CheckEq(to_string(RecoveredCount(LogicalType::STRUCT(members),
                                   Field("c", "+s", {Field("t", "+s", {Field("element1", "i")})}))),
          "1", "a TUPLE member of a named struct is reached");
  CheckEq(to_string(RecoveredCount(
              Tuple({one, LogicalType::VARCHAR}),
              Field("c", "+s", {Field("element1", "+s", {Field("element1", "i")}), Field("element2", "u")}))),
          "2", "a TUPLE inside a TUPLE restates both");
  CheckEq(to_string(RecoveredCount(
              LogicalType::MAP(LogicalType::VARCHAR, one),
              Field("c", "+m",
                    {Field("entries", "+s", {Field("key", "u"), Field("value", "+s", {Field("element1", "i")})})}))),
          "1", "a TUPLE map value is reached");
}

FED_TEST(TypeDetailsReadAnUnnamedRowAsTheEngineTuple) {
  FedTestDB t;
  const string rows =
      "SELECT ROW(1, 'x') AS st_row, [ROW(1, 'x')] AS l_row, ROW(1) AS one, ROW(ROW(1), 'x') AS nested, MAP {'k': "
      "ROW(1)} AS m";
  const string shown =
      "SELECT typeof(st_row), st_row::VARCHAR, typeof(l_row), l_row::VARCHAR, typeof(one), one::VARCHAR, "
      "typeof(nested), nested::VARCHAR, typeof(m), m::VARCHAR FROM ";
  const auto bytes = ArrowIpcFromQuery(t.con, rows);
  auto arrived = fedtest::SchemaOfBytes(bytes);
  CheckEq(string(arrived.children[0]->children[0]->name) + "|" + string(arrived.children[0]->children[1]->name) + "|" +
              string(arrived.children[1]->children[0]->children[0]->name) + "|" +
              string(arrived.children[3]->children[0]->children[0]->name) + "|" +
              string(arrived.children[4]->children[0]->children[1]->children[0]->name),
          "element1|element2|element1|element1|element1",
          "the fixture carries the writer's numbered children alone, in the list, nested and as the map value, so the "
          "read must rename");
  arrived.release(&arrived);
  fedtest::RegisterBytesRef(t, "fedref_unnamed_row", bytes);
  CheckEq(t.Rows(shown + "fedref_unnamed_row").at(0),
          "TUPLE(INTEGER, VARCHAR)|(1, x)|TUPLE(INTEGER, VARCHAR)[]|[(1, x)]|TUPLE(INTEGER)|(1,)|TUPLE(TUPLE(INTEGER), "
          "VARCHAR)|((1,), x)|MAP(VARCHAR, TUPLE(INTEGER))|{k=(1,)}",
          "an unnamed row alone, in a list, in a row and as a map value reads as the engine's TUPLE, not as a struct "
          "with the writer's element-numbered fields");
  CheckEq(t.Rows(shown + "fedref_unnamed_row").at(0), t.Rows(shown + "(" + rows + ")").at(0),
          "the streamed result renders as the local engine renders it");
}
