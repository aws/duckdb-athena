// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "duckdb/parser/expression/star_expression.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/basetableref.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "engine/engine_compat.hpp"
#include "engine/type_recovery.hpp"
#include "unit.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

LogicalType Enum2() {
  Vector members(LogicalType::VARCHAR, 2);
  members.SetValue(0, Value("a"));
  members.SetValue(1, Value("b"));
  return LogicalType::ENUM(members, 2);
}

unique_ptr<TableRef> ParseFrom(const string& from) {
  auto parser = FederationBuiltinParser();
  parser.ParseQuery("SELECT * FROM " + from);
  return std::move(parser.statements[0]->Cast<SelectStatement>().node->Cast<SelectNode>().from_table);
}

string RawBitBlobLiteral(const string& bits) {
  const auto padding = (8 - bits.size() % 8) % 8;
  const auto padded = string(padding, '1') + bits;
  static const char* const HEX = "0123456789ABCDEF";
  string out = "'\\x0";
  out += HEX[padding];
  for (idx_t i = 0; i < padded.size(); i += 8) {
    int byte = 0;
    for (idx_t j = 0; j < 8; j++) {
      byte = byte * 2 + (padded[i + j] == '1' ? 1 : 0);
    }
    out += "\\x";
    out += HEX[byte >> 4];
    out += HEX[byte & 15];
  }
  return out + "'::BLOB";
}

string SelectStarFrom(unique_ptr<TableRef> ref) {
  SelectNode node;
  node.select_list.push_back(make_uniq<StarExpression>());
  node.from_table = std::move(ref);
  return node.ToString();
}

}  // namespace

FED_TEST(TypeRecoveryRecoverableTypes) {
  const LogicalType recoverable[] = {LogicalType::HUGEINT,
                                     LogicalType::UHUGEINT,
                                     LogicalType::UUID,
                                     Enum2(),
                                     LogicalType::BIT,
                                     LogicalType::TIME_TZ,
                                     LogicalType::LIST(LogicalType::HUGEINT),
                                     LogicalType::ARRAY(LogicalType::UUID, 2),
                                     LogicalType::MAP(LogicalType::VARCHAR, LogicalType::HUGEINT),
                                     LogicalType::MAP(LogicalType::UUID, LogicalType::VARCHAR),
                                     LogicalType::STRUCT({{"a", LogicalType::INTEGER}, {"b", LogicalType::BIT}}),
                                     LogicalType::UNION({{"a", LogicalType::INTEGER}, {"b", LogicalType::UUID}})};
  for (auto& type : recoverable) {
    Check(IsRecoverableType(type), "recoverable: " + type.ToString());
  }
  const LogicalType plain[] = {LogicalType::INTEGER,
                               LogicalType::VARCHAR,
                               LogicalType::LIST(LogicalType::INTEGER),
                               LogicalType::ARRAY(LogicalType::INTEGER, 2),
                               LogicalType::MAP(LogicalType::VARCHAR, LogicalType::INTEGER),
                               LogicalType::STRUCT({{"a", LogicalType::INTEGER}}),
                               LogicalType::UNION({{"a", LogicalType::INTEGER}})};
  for (auto& type : plain) {
    Check(!IsRecoverableType(type), "not recoverable: " + type.ToString());
  }
}

FED_TEST(TypeRecoveryTextForm) {
  const LogicalType text[] = {LogicalType::TIME_TZ,
                              LogicalType::LIST(LogicalType::TIME_TZ),
                              LogicalType::ARRAY(LogicalType::TIME_TZ, 3),
                              LogicalType::MAP(LogicalType::TIME_TZ, LogicalType::INTEGER),
                              LogicalType::MAP(LogicalType::INTEGER, LogicalType::TIME_TZ),
                              LogicalType::STRUCT({{"a", LogicalType::INTEGER}, {"t", LogicalType::TIME_TZ}}),
                              LogicalType::UNION({{"a", LogicalType::INTEGER}, {"t", LogicalType::TIME_TZ}})};
  for (auto& type : text) {
    Check(NeedsTextForm(type), "needs text form: " + type.ToString());
  }
  const LogicalType binary[] = {LogicalType::HUGEINT,
                                LogicalType::LIST(LogicalType::UUID),
                                LogicalType::ARRAY(LogicalType::INTEGER, 3),
                                LogicalType::MAP(LogicalType::INTEGER, LogicalType::INTEGER),
                                LogicalType::STRUCT({{"a", LogicalType::INTEGER}}),
                                LogicalType::UNION({{"a", LogicalType::INTEGER}})};
  for (auto& type : binary) {
    Check(!NeedsTextForm(type), "no text form: " + type.ToString());
  }
  Check(TextFormRecoverable(LogicalType::TIME_TZ), "a bare TIMETZ is restated");
  auto aliased = LogicalType(LogicalType::TIME_TZ).WithAlias("zoned");
  Check(!TextFormRecoverable(aliased), "an aliased TIMETZ is not restated");
  Check(!TextFormRecoverable(LogicalType::LIST(LogicalType::TIME_TZ)), "a container of TIMETZ is not restated");
}

FED_TEST(TypeRecoveryWalksTupleAndContainerMembers) {
  const auto zoned =
      LogicalType::TUPLE(child_list_t<LogicalType>{{"", LogicalType::TIME_TZ}, {"", LogicalType::INTEGER}});
  const auto wide = LogicalType::TUPLE(child_list_t<LogicalType>{{"", LogicalType::HUGEINT}});
  const auto plain = LogicalType::TUPLE(child_list_t<LogicalType>{{"", LogicalType::INTEGER}});
  Check(NeedsTextForm(zoned), "a TUPLE member needing the text form is found: " + zoned.ToString());
  Check(IsRecoverableType(wide), "a recoverable TUPLE member is found: " + wide.ToString());
  Check(!NeedsTextForm(plain) && !IsRecoverableType(plain), "a plain TUPLE is neither: " + plain.ToString());
  DeclaredTypeMap declared;
  declared["c"] = LogicalType::LIST(LogicalType::TIME_TZ);
  auto out = ApplyTypeRecovery(ParseFrom("src"), {{"c", ""}}, declared);
  Check(out->type == TableReferenceType::SUBQUERY, "a container needing the text form is cast back whole");
  CheckEq(out->Cast<SubqueryRef>().subquery->node->Cast<SelectNode>().select_list[0]->ToString(), "CAST(c AS TIMETZ[])",
          "the cast names the whole container type");
}

FED_TEST(TypeRecoveryLookupDeclaredType) {
  DeclaredTypeMap declared;
  declared["h"] = LogicalType::HUGEINT;
  declared["u"] = LogicalType::UUID;
  auto direct = LookupDeclaredType("H", declared);
  Check(direct && direct->id() == LogicalTypeId::HUGEINT, "a direct match ignores case");
  auto suffixed = LookupDeclaredType("orders__u", declared);
  Check(suffixed && suffixed->id() == LogicalTypeId::UUID, "a prefixed name matches on its suffix");
  Check(!LookupDeclaredType("__h", declared), "an internal __ column never matches");
  Check(!LookupDeclaredType("h__", declared), "a trailing separator has no suffix");
  Check(!LookupDeclaredType("x__y", declared), "an unknown suffix");
  Check(!LookupDeclaredType("zzz", declared), "an unknown name");
}

FED_TEST(TypeRecoveryLookupSingleUnderscore) {
  DeclaredTypeMap declared;
  declared["_h"] = LogicalType::HUGEINT;
  Check(LookupDeclaredType("_h", declared) != nullptr, "one leading underscore is an ordinary name");
  Check(!LookupDeclaredType("_x", declared), "and misses like any other");
}

FED_TEST(TypeRecoveryPassThrough) {
  DeclaredTypeMap empty;
  auto scan = ParseFrom("src");
  auto* raw = scan.get();
  auto out = ApplyTypeRecovery(std::move(scan), {{"a", ""}}, empty);
  Check(out.get() == raw, "no declared types: the scan comes back untouched");

  DeclaredTypeMap declared;
  declared["h"] = LogicalType::HUGEINT;
  declared["i"] = LogicalType::INTEGER;
  declared["e"] = LogicalType::HUGEINT;
  scan = ParseFrom("src");
  raw = scan.get();
  out = ApplyTypeRecovery(std::move(scan), {}, declared);
  Check(out.get() == raw, "no arrived columns: untouched");

  scan = ParseFrom("src");
  raw = scan.get();
  out = ApplyTypeRecovery(std::move(scan), {{"i", ""}, {"e", "arrow.uuid"}, {"other", ""}}, declared);
  Check(out.get() == raw, "nothing to recover (plain type, extension-restored, undeclared): untouched");

  DeclaredTypeMap container;
  container["l"] = LogicalType::LIST(LogicalType::HUGEINT);
  Check(IsRecoverableType(container["l"]), "a list of HUGEINT is recoverable");
  scan = ParseFrom("src");
  raw = scan.get();
  out = ApplyTypeRecovery(std::move(scan), {{"l", ""}}, container);
  Check(out.get() == raw, "a recoverable container is restated instead of cast: untouched");
}

FED_TEST(TypeRecoveryProjectionShape) {
  DeclaredTypeMap declared;
  declared["h"] = LogicalType::HUGEINT;
  declared["t"] = LogicalType::TIME_TZ;
  declared["e"] = Enum2();
  auto out = ApplyTypeRecovery(ParseFrom("src"), {{"id", ""}, {"h", ""}, {"t", ""}, {"e", ""}}, declared);
  Check(out->type == TableReferenceType::SUBQUERY, "a recovered scan is wrapped in a subquery");
  CheckEq(out->alias.GetIdentifierName(), "__fed_recovered", "the wrapper's alias");
  auto& node = out->Cast<SubqueryRef>().subquery->node->Cast<SelectNode>();
  Check(node.select_list.size() == 4, "one projection item per arrived column");
  const char* names[] = {"id", "h", "t", "e"};
  for (idx_t i = 0; i < 4; i++) {
    CheckEq(node.select_list[i]->GetAlias().GetIdentifierName(), names[i], "projection keeps the column name");
  }
  CheckEq(node.select_list[0]->ToString(), "id", "a plain column passes through");
  CheckEq(node.select_list[1]->ToString(), "CAST(h AS HUGEINT)", "HUGEINT is cast back");
  CheckEq(node.select_list[2]->ToString(), "CAST(t AS TIMETZ)", "TIMETZ text is cast back");
  Check(Contains(node.select_list[3]->ToString(), "CAST(e AS ENUM("),
        "ENUM is cast back to its exact enum: " + node.select_list[3]->ToString());
  auto* base = node.from_table.get();
  Check(base && base->type == TableReferenceType::BASE_TABLE, "the original scan sits under the projection");
}

FED_TEST(TypeRecoveryRestoresValuesEndToEnd) {
  DuckDB db(nullptr);
  Connection con(db);
  const char* bits[] = {"1", "0", "11110000", "11111111", "11110", "101", "10110011100011110"};
  for (auto* bit : bits) {
    DeclaredTypeMap declared;
    declared["b"] = LogicalType::BIT;
    declared["h"] = LogicalType::HUGEINT;
    declared["u"] = LogicalType::UUID;
    declared["z"] = LogicalType::UHUGEINT;
    declared["t"] = LogicalType::TIME_TZ;
    auto from = ParseFrom("(SELECT " + RawBitBlobLiteral(bit) +
                          " AS b, '170141183460469231731687303715884105727' AS h, "
                          "'12345678-1234-1234-1234-123456789012' AS u, '7' AS z, '12:00:00+02' AS t) AS src");
    auto out = ApplyTypeRecovery(std::move(from), {{"b", ""}, {"h", ""}, {"u", ""}, {"z", ""}, {"t", ""}}, declared);
    auto sql =
        "SELECT b::VARCHAR, typeof(b), h::VARCHAR, typeof(h), typeof(u), typeof(z), t::VARCHAR, typeof(t) FROM (" +
        SelectStarFrom(std::move(out)) + ")";
    auto result = con.Query(sql);
    if (result->HasError()) {
      Check(false, "recovery SQL runs: " + result->GetError() + "\n" + sql);
      continue;
    }
    CheckEq(ValueAt(*result, 0, 0).ToString(), bit, string("BIT recovered exactly for ") + bit);
    CheckEq(ValueAt(*result, 1, 0).ToString(), "BIT", "BIT type restored");
    CheckEq(ValueAt(*result, 2, 0).ToString(), "170141183460469231731687303715884105727", "HUGEINT value");
    CheckEq(ValueAt(*result, 3, 0).ToString(), "HUGEINT", "HUGEINT type restored");
    CheckEq(ValueAt(*result, 4, 0).ToString(), "UUID", "UUID type restored");
    CheckEq(ValueAt(*result, 5, 0).ToString(), "UHUGEINT", "UHUGEINT type restored");
    CheckEq(ValueAt(*result, 6, 0).ToString(), "12:00:00+02", "TIMETZ value");
    CheckEq(ValueAt(*result, 7, 0).ToString(), "TIME WITH TIME ZONE", "TIMETZ type restored");
  }
}
