// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

// The pure cached-schema comparison behind the arrival gates (transport/arrow_ipc/schema_compare.hpp).

#include "transport/arrow_ipc/schema_compare.hpp"
#include "unit.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

FederationArrowField Node(int depth, const std::string& format, int n_children = 0, bool dict = false,
                          FederationArrowFieldKind kind = FederationArrowFieldKind::CHILD) {
  FederationArrowField field;
  field.depth = depth;
  field.format = format;
  field.n_children = n_children;
  field.has_dictionary = dict;
  field.kind = kind;
  return field;
}

using Tree = std::vector<FederationArrowField>;

std::string Diff(const Tree& cached, const Tree& arrived, bool& matched) {
  std::string diff;
  matched = FederationArrowFieldsMatch(cached, arrived, diff);
  return diff;
}

}  // namespace

FED_TEST(SchemaCompareIdenticalTreesMatch) {
  Tree tree{Node(0, "+s", 2), Node(1, "i"), Node(1, "u")};
  bool matched = false;
  auto diff = Diff(tree, tree, matched);
  Check(matched, "identical trees match");
  CheckEq(diff, "", "no diff for identical trees");
  Check(FederationArrowFieldsMatch({}, {}, diff), "two empty trees match");
}

FED_TEST(SchemaCompareTopLevelFormatChange) {
  bool matched = true;
  auto diff = Diff({Node(0, "i")}, {Node(0, "l")}, matched);
  Check(!matched, "a retyped leaf does not match");
  CheckEq(diff, "arrived encoded as 'l' but 'i' was expected", "top-level format diff has no depth prefix");
}

FED_TEST(SchemaCompareNestedFormatChangeNamesDepth) {
  bool matched = true;
  auto diff = Diff({Node(0, "+l", 1), Node(1, "i")}, {Node(0, "+l", 1), Node(1, "g")}, matched);
  Check(!matched, "a retyped list element does not match");
  CheckEq(diff, "a nested field at depth 1 arrived encoded as 'g' but 'i' was expected", "nested diff names depth");
}

FED_TEST(SchemaCompareNestedChildNameChange) {
  auto named = [](int depth, const std::string& format, const std::string& name) {
    auto node = Node(depth, format);
    node.name = name;
    return node;
  };
  bool matched = true;
  auto diff = Diff({Node(0, "+s", 2), named(1, "i", "a"), named(1, "i", "b")},
                   {Node(0, "+s", 2), named(1, "i", "b"), named(1, "i", "a")}, matched);
  Check(!matched, "same-typed struct children in a new order do not match");
  CheckEq(diff, "a nested field at depth 1 arrived as child field 'b' where 'a' was expected",
          "the diff names the child that moved");
  diff = Diff({Node(0, "+s", 1), named(1, "i", "a")}, {Node(0, "+s", 1), named(1, "i", "a")}, matched);
  Check(matched, "same name, same type matches");
  diff = Diff({Node(0, "+s", 1), named(1, "i", "a")}, {Node(0, "+s", 1), named(1, "l", "b")}, matched);
  Check(!matched, "a child that moved and retyped does not match");
  CheckEq(diff, "a nested field at depth 1 arrived as child field 'b' where 'a' was expected",
          "the name is compared before the format");
}

FED_TEST(SchemaCompareChildCountChange) {
  bool matched = true;
  auto diff = Diff({Node(0, "+s", 2)}, {Node(0, "+s", 3)}, matched);
  Check(!matched, "a struct that grew a field does not match");
  CheckEq(diff, "arrived with a child count of 3 where 2 was expected", "child count diff");
}

FED_TEST(SchemaCompareDictionaryPresence) {
  bool matched = true;
  auto diff = Diff({Node(0, "c")}, {Node(0, "c", 0, true)}, matched);
  Check(!matched, "gaining a dictionary does not match");
  CheckEq(diff, "arrived dictionary-encoded but a plain field was expected", "dictionary gained");
  diff = Diff({Node(0, "c", 0, true)}, {Node(0, "c")}, matched);
  Check(!matched, "losing a dictionary does not match");
  CheckEq(diff, "arrived as a plain field but a dictionary-encoded one was expected", "dictionary lost");
}

FED_TEST(SchemaCompareNodeKind) {
  bool matched = true;
  auto value = FederationArrowFieldKind::DICTIONARY_VALUE;
  auto diff = Diff({Node(0, "+s", 1), Node(1, "u")}, {Node(0, "+s", 1), Node(1, "u", 0, false, value)}, matched);
  Check(!matched, "a dictionary value in a child's place does not match");
  CheckEq(diff, "a nested field at depth 1 arrived as a dictionary value where a regular child field was expected",
          "kind: dictionary value arrived");
  diff = Diff({Node(0, "u", 0, false, value)}, {Node(0, "u")}, matched);
  Check(!matched, "a regular child in a dictionary value's place does not match");
  CheckEq(diff, "arrived as a regular child field where a dictionary value was expected", "kind: child arrived");
}

FED_TEST(SchemaCompareDepthChange) {
  bool matched = true;
  auto diff = Diff({Node(0, "+s", 1), Node(1, "i")}, {Node(0, "+s", 1), Node(2, "i")}, matched);
  Check(!matched, "a moved node does not match");
  CheckEq(diff, "its nested field layout changed", "depth diff");
}

FED_TEST(SchemaCompareLengthChange) {
  bool matched = true;
  auto diff = Diff({Node(0, "+l", 1), Node(1, "i")}, {Node(0, "+l", 1)}, matched);
  Check(!matched, "a truncated tree does not match");
  CheckEq(diff, "its nested field layout changed, with a field count of 1 arriving where 2 was expected",
          "length diff");
}

FED_TEST(SchemaCompareCachedColumns) {
  std::vector<Tree> cached{{Node(0, "i")}, {Node(0, "u")}};
  std::string reason;
  Check(FederationCachedSchemaStillMatches(cached, cached, {"a", "b"}, reason), "same columns still match");
  CheckEq(reason, "", "no reason on a match");

  Check(!FederationCachedSchemaStillMatches(cached, {{Node(0, "i")}}, {"a"}, reason), "a dropped column refuses");
  CheckEq(reason, "the cached schema has a column count of 2 and 1 arrived", "column count reason");

  Check(!FederationCachedSchemaStillMatches(cached, {{Node(0, "i")}, {Node(0, "l")}}, {"a", "b"}, reason),
        "a retyped column refuses");
  CheckEq(reason, "column 1 'b' arrived encoded as 'l' but 'u' was expected", "retype reason names the column");

  Check(!FederationCachedSchemaStillMatches(cached, {{Node(0, "i")}, {Node(0, "l")}}, {"a"}, reason),
        "a retyped column with no arrived name still refuses");
  CheckEq(reason, "column 1 '' arrived encoded as 'l' but 'u' was expected", "missing name renders empty");
}

FED_TEST(SchemaCompareTypeDetailsChange) {
  auto spelled = [](int depth, const std::string& format, const std::string& details) {
    auto node = Node(depth, format);
    node.type_details = details;
    return node;
  };
  bool matched = true;
  auto diff = Diff({spelled(0, "u", "UUID")}, {spelled(0, "u", "VARCHAR")}, matched);
  Check(!matched, "a changed spelling behind the same format does not match");
  CheckEq(diff, "arrived with type details 'VARCHAR' but 'UUID' were expected", "the diff names both spellings");
  diff = Diff({spelled(0, "+s", "STRUCT(a UUID)"), spelled(1, "u", "UUID")},
              {spelled(0, "+s", "STRUCT(a UUID)"), spelled(1, "u", "VARCHAR")}, matched);
  Check(!matched, "a changed nested spelling does not match");
  CheckEq(diff, "a nested field at depth 1 arrived with type details 'VARCHAR' but 'UUID' were expected",
          "the nested diff names the depth");
  diff = Diff({spelled(0, "u", "UUID")}, {spelled(0, "u", "UUID")}, matched);
  Check(matched, "the same spelling matches");
  diff = Diff({spelled(0, "u", "UUID")}, {spelled(0, "u", "uuid")}, matched);
  Check(matched, "a spelling differing only in letter case matches, as the merge's duplicate rule treats it");
  diff = Diff({spelled(0, "u", "UUID")}, {spelled(0, "l", "BIGINT")}, matched);
  CheckEq(diff, "arrived encoded as 'l' but 'u' was expected", "the format is compared before the spelling");
  diff = Diff({spelled(0, "+s", "STRUCT(a INTEGER)"), spelled(1, "i", "INTEGER")},
              {spelled(0, "+s", "STRUCT(a BIGINT)"), spelled(1, "l", "BIGINT")}, matched);
  CheckEq(diff, "a nested field at depth 1 arrived encoded as 'l' but 'i' was expected",
          "every shape check of the whole tree runs before any spelling, so a nested retype keeps its message although "
          "the parent's spelling changed too");
  std::string reason;
  Check(!FederationCachedSchemaStillMatches({{spelled(0, "u", "UUID")}}, {{spelled(0, "u", "VARCHAR")}}, {"u"}, reason),
        "a respelled cached column refuses");
  CheckEq(reason, "column 0 'u' arrived with type details 'VARCHAR' but 'UUID' were expected",
          "the reason names the column and both spellings");
  Check(FederationArrowFieldsMatch({spelled(0, "u", "UUID")}, {spelled(0, "u", "")}, diff) &&
            FederationArrowFieldsMatch({spelled(0, "u", "")}, {spelled(0, "u", "UUID")}, diff),
        "a side without a spelling is compared by shape alone, as before the spelling check");
}

FED_TEST(SchemaCompareShownSpellingStopsAtACodePointBoundary) {
  const std::string ascii(MAX_TYPE_DETAILS_BYTES + 5, 'a');
  CheckEq(FederationShownSpelling(ascii), ascii.substr(0, MAX_TYPE_DETAILS_BYTES),
          "an ASCII spelling is cut at the cap");
  const std::string straddling = std::string(MAX_TYPE_DETAILS_BYTES - 1, 'a') + "\xC3\xA9x";
  CheckEq(FederationShownSpelling(straddling), std::string(MAX_TYPE_DETAILS_BYTES - 1, 'a'),
          "a code point straddling the cap is left out whole");
  CheckEq(FederationShownSpelling("UUID"), "UUID", "a spelling under the cap is unchanged");
  CheckEq(FederationShownSpelling(std::string(MAX_TYPE_DETAILS_BYTES + 1, '\x80')), "",
          "continuation bytes only back off to nothing rather than looping");
  auto wide = Node(0, "u");
  wide.type_details = std::string(1 << 20, 'w');
  auto narrow = Node(0, "u");
  narrow.type_details = "VARCHAR";
  std::string reason;
  Check(!FederationCachedSchemaStillMatches({{narrow}}, {{wide}}, {"w"}, reason), "a respelled column refuses");
  Check(reason.size() < 2 * MAX_TYPE_DETAILS_BYTES,
        "the refusal clips the spellings it quotes: " + std::to_string(reason.size()));
}

FED_TEST(SchemaCompareCanonicalBooleanStorageIsEquivalent) {
  auto plain = Node(1, "b");
  plain.name = "flag";
  plain.type_details = "BOOLEAN";
  auto byte = plain;
  byte.format = "c";
  byte.has_extension_name = true;
  byte.extension_name = "arrow.bool8";
  byte.has_extension_metadata = true;
  std::string diff;
  for (bool reverse : {false, true}) {
    const Tree cached{Node(0, "+s", 1), reverse ? byte : plain};
    const Tree arrived{Node(0, "+s", 1), reverse ? plain : byte};
    Check(FederationArrowFieldsMatch(cached, arrived, diff), "nested canonical Boolean encodings match both ways");
  }
  byte.has_extension_metadata = false;
  Check(FederationArrowFieldsMatch({plain}, {byte}, diff), "absent serialized parameters are empty");
  byte.type_details = "TINYINT";
  Check(!FederationArrowFieldsMatch({plain}, {byte}, diff), "Boolean storage does not hide a logical type change");
}

FED_TEST(SchemaCompareBooleanEquivalenceRejectsOtherEncodings) {
  auto plain = Node(0, "b");
  auto canonical = Node(0, "c");
  canonical.has_extension_name = true;
  canonical.extension_name = "arrow.bool8";
  canonical.has_extension_metadata = true;
  std::vector<FederationArrowField> invalid;
  invalid.push_back(Node(0, "c"));
  auto changed = canonical;
  changed.extension_name = "custom.bool8";
  invalid.push_back(changed);
  changed = canonical;
  changed.extension_metadata = "{}";
  invalid.push_back(changed);
  changed = canonical;
  changed.format = "s";
  invalid.push_back(changed);
  changed = canonical;
  changed.has_dictionary = true;
  invalid.push_back(changed);
  changed = canonical;
  changed.n_children = 1;
  invalid.push_back(changed);
  for (const auto& field : invalid) {
    std::string diff;
    Check(!FederationArrowFieldsMatch({plain}, {field}, diff) && !FederationArrowFieldsMatch({field}, {plain}, diff),
          "a noncanonical field cannot substitute for Boolean");
  }
  std::string diff;
  Check(!FederationArrowFieldsMatch({canonical}, {Node(0, "c")}, diff),
        "dropping the extension marker changes the logical type despite identical storage");
}
