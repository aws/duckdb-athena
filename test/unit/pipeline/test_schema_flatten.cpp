// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "arrow_output.hpp"
#include "source/type_registry.hpp"
#include "transport/arrow_ipc/arrow_type_recovery.hpp"
#include "transport/arrow_ipc/ipc_pipeline.hpp"
#include "unit.hpp"

using namespace duckdb;
using fedtest::Check;
using fedtest::CheckEq;

namespace {

void BuildStructWithDictionaryChild(ArrowSchema& schema) {
  ArrowSchemaInit(&schema);
  Check(ArrowSchemaSetTypeStruct(&schema, 2) == NANOARROW_OK, "struct root");
  Check(ArrowSchemaSetType(schema.children[0], NANOARROW_TYPE_INT32) == NANOARROW_OK, "plain child type");
  Check(ArrowSchemaSetName(schema.children[0], "x") == NANOARROW_OK, "plain child name");
  Check(ArrowSchemaSetType(schema.children[1], NANOARROW_TYPE_INT32) == NANOARROW_OK, "index child type");
  Check(ArrowSchemaSetName(schema.children[1], "y") == NANOARROW_OK, "index child name");
  Check(ArrowSchemaAllocateDictionary(schema.children[1]) == NANOARROW_OK, "dictionary slot");
  Check(ArrowSchemaInitFromType(schema.children[1]->dictionary, NANOARROW_TYPE_STRING) == NANOARROW_OK,
        "dictionary value type");
}

void CheckNode(const FederationArrowField& node, int depth, FederationArrowFieldKind kind, const std::string& format,
               int n_children, bool has_dictionary, const std::string& label) {
  Check(node.depth == depth, label + ": depth " + std::to_string(node.depth));
  Check(node.kind == kind, label + ": kind");
  CheckEq(node.format, format, label + ": format");
  Check(node.n_children == n_children, label + ": children " + std::to_string(node.n_children));
  Check(node.has_dictionary == has_dictionary, label + ": dictionary flag");
}

}  // namespace

FED_TEST(FlattenFieldWalksDictionaryAndChildrenInPreOrder) {
  pipetest::OwnedSchema owned;
  BuildStructWithDictionaryChild(owned.schema);
  auto flat = FlattenField(owned.schema);
  Check(flat.size() == 4, "four nodes: " + std::to_string(flat.size()));
  CheckNode(flat[0], 0, FederationArrowFieldKind::CHILD, "+s", 2, false, "struct root");
  CheckNode(flat[1], 1, FederationArrowFieldKind::CHILD, "i", 0, false, "plain child");
  CheckNode(flat[2], 1, FederationArrowFieldKind::CHILD, "i", 0, true, "dictionary index child");
  CheckNode(flat[3], 2, FederationArrowFieldKind::DICTIONARY_VALUE, "u", 0, false, "dictionary value");
  CheckEq(flat[0].name, "", "the top-level node carries no name (checked by the caller)");
  CheckEq(flat[1].name, "x", "a child carries its name");
  CheckEq(flat[2].name, "y", "the dictionary index child carries its name");
}

FED_TEST(FlattenTopLevelColumnsOneTreePerColumn) {
  pipetest::OwnedSchema owned;
  BuildStructWithDictionaryChild(owned.schema);
  auto columns = FlattenTopLevelColumns(owned.schema);
  Check(columns.size() == 2, "two columns");
  Check(columns[0].size() == 1, "plain column is one node");
  CheckNode(columns[0][0], 0, FederationArrowFieldKind::CHILD, "i", 0, false, "column 0");
  CheckEq(columns[0][0].name, "", "a named column's top-level node still carries no name");
  Check(columns[1].size() == 2, "dictionary column carries its value subtree");
  CheckNode(columns[1][0], 0, FederationArrowFieldKind::CHILD, "i", 0, true, "column 1");
  CheckNode(columns[1][1], 1, FederationArrowFieldKind::DICTIONARY_VALUE, "u", 0, false, "column 1 value");

  std::string reason;
  Check(FederationCachedSchemaStillMatches(columns, FlattenTopLevelColumns(owned.schema), {"x", "y"}, reason),
        "a schema matches its own flattening");
  auto retyped = columns;
  retyped[1][1].format = "i";
  Check(!FederationCachedSchemaStillMatches(columns, retyped, {"x", "y"}, reason),
        "a retyped dictionary value is a mismatch");
  Check(reason.find("column 1 'y'") != std::string::npos, "the mismatch names the column: " + reason);
}

FED_TEST(FlattenFieldCarriesTheTypeDetailsSpelling) {
  pipetest::OwnedSchema owned;
  BuildStructWithDictionaryChild(owned.schema);
  Check(AppendArrowFieldMetadata(*owned.schema.children[0], {{ATHENA_TYPE_DETAILS_KEY, "INTEGER"}}) == NANOARROW_OK,
        "spelling attached");
  auto columns = FlattenTopLevelColumns(owned.schema);
  CheckEq(columns[0][0].type_details, "INTEGER", "a column carries its spelling");
  CheckEq(columns[1][0].type_details, "", "a column without the key carries none");
  auto respelled = columns;
  respelled[0][0].type_details = "UUID";
  std::string reason;
  Check(!FederationCachedSchemaStillMatches(columns, respelled, {"x", "y"}, reason),
        "a respelled column is a mismatch");
  CheckEq(reason, "column 0 'x' arrived with type details 'UUID' but 'INTEGER' were expected",
          "the mismatch names the column and both spellings");
}

FED_TEST(FlattenFieldPreservesBooleanExtensionMetadata) {
  pipetest::OwnedSchema owned;
  BuildStructWithDictionaryChild(owned.schema);
  auto& field = *owned.schema.children[0];
  Check(ArrowSchemaSetType(&field, NANOARROW_TYPE_INT8) == NANOARROW_OK, "signed byte storage");
  Check(AppendArrowFieldMetadata(field, {{"ARROW:extension:name", "arrow.bool8"}, {"ARROW:extension:metadata", ""}}) ==
            NANOARROW_OK,
        "canonical Boolean metadata");
  auto columns = FlattenTopLevelColumns(owned.schema);
  Check(columns[0][0].has_extension_name && columns[0][0].has_extension_metadata,
        "present empty metadata is distinguished from an absent key");
  CheckEq(columns[0][0].extension_name, "arrow.bool8", "the exact extension name survives flattening");
  CheckEq(columns[0][0].extension_metadata, "", "the canonical parameters are empty");
  Check(!columns[1][0].has_extension_name && !columns[1][0].has_extension_metadata, "an untagged field stays untagged");
  const std::string parameters("x\0y", 3);
  ArrowBuffer metadata;
  Check(ArrowMetadataBuilderInit(&metadata, nullptr) == NANOARROW_OK, "metadata buffer");
  ArrowStringView binary{parameters.data(), static_cast<int64_t>(parameters.size())};
  Check(ArrowMetadataBuilderAppend(&metadata, ArrowCharView("ARROW:extension:metadata"), binary) == NANOARROW_OK,
        "binary serialized parameters");
  Check(ArrowSchemaSetMetadata(owned.schema.children[1], reinterpret_cast<const char*>(metadata.data)) == NANOARROW_OK,
        "length-delimited metadata attached");
  ArrowBufferReset(&metadata);
  columns = FlattenTopLevelColumns(owned.schema);
  CheckEq(columns[1][0].extension_metadata, parameters, "embedded zero bytes cannot hide nonempty parameters");
}
