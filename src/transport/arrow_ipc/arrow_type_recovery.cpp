// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "transport/arrow_ipc/arrow_type_recovery.hpp"

#include <algorithm>

#include "diagnostics/failure.hpp"
#include "diagnostics/log.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_transaction.hpp"
#include "duckdb/common/arrow/arrow_type_extension.hpp"
#include "duckdb/common/arrow/arrow_wrapper.hpp"
#include "duckdb/common/arrow/schema_metadata.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception/conversion_exception.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/type_visitor.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/simplified_token.hpp"
#include "engine/catalog.hpp"
#include "engine/register.hpp"
#include "engine/scan.hpp"
#include "engine/type_recovery.hpp"
#include "nanoarrow/nanoarrow.h"
#include "nanoarrow/nanoarrow_ipc.h"
#include "settings/settings.hpp"
#include "source/type_registry.hpp"
#include "transport/arrow_ipc/arrow_result.hpp"
#include "transport/arrow_ipc/fragment_stream.hpp"
#include "transport/arrow_ipc/ipc_pipeline.hpp"
#include "transport/arrow_ipc/schema_cache_key.hpp"
#include "transport/arrow_ipc/schema_compare.hpp"
#include "transport/arrow_ipc/stream_result.hpp"
#include "transport/chunk_queue.hpp"
#include "transport/http_stream.hpp"

namespace duckdb {

namespace {

const char* FEDERATION_ARROW_VENDOR_() { return FedNames().arrow_vendor.c_str(); }
const char* FEDERATION_ARROW_TEXT_TYPE_() { return FedNames().arrow_text_type.c_str(); }
const char* FEDERATION_DECLARED_TYPE_KEY_() { return FedNames().declared_type_key.c_str(); }
const char* FEDERATION_TYPE_DETAILS_KEY_() { return FedNames().type_details_key.c_str(); }
#define FEDERATION_ARROW_VENDOR FEDERATION_ARROW_VENDOR_()
#define FEDERATION_ARROW_TEXT_TYPE FEDERATION_ARROW_TEXT_TYPE_()
#define FEDERATION_DECLARED_TYPE_KEY FEDERATION_DECLARED_TYPE_KEY_()
#define FEDERATION_TYPE_DETAILS_KEY FEDERATION_TYPE_DETAILS_KEY_()

LogicalType BuiltinTypeFromSpelling(ClientContext& context, const string& spelled) {
  auto bound = FederationBindTypeSpelling(context, spelled);
  if (TypeVisitor::Contains(bound, LogicalTypeId::ANY) || TypeVisitor::Contains(bound, LogicalTypeId::UNBOUND)) {
    throw InvalidInputException("'%s' names a type DuckDB does not have built in", spelled);
  }
  return bound;
}

struct FederationTextType {
  static unique_ptr<ArrowType> GetType(ClientContext& context, const ArrowSchema& schema,
                                       const ArrowSchemaMetadata& schema_metadata) {
    const auto declared_text = schema_metadata.GetOption(FEDERATION_DECLARED_TYPE_KEY);
    if (declared_text.empty()) {
      throw FederationError<InvalidInputException>(
          FederationOperation::RESULT,
          "an Arrow field is tagged %s/%s but carries no '%s' metadata that names its type", FEDERATION_ARROW_VENDOR,
          FEDERATION_ARROW_TEXT_TYPE, FEDERATION_DECLARED_TYPE_KEY);
    }
    LogicalType declared;
    string why;
    if (!TryBindSpelling(context, declared_text, declared, why)) {
      throw FederationError<InvalidInputException>(
          FederationOperation::RESULT, "cannot resolve the declared type '%s' in an Arrow field's %s metadata: %s",
          FederationShownSpelling(declared_text), FEDERATION_DECLARED_TYPE_KEY, why);
    }
    if (AthenaDecisionsOf(declared.id()).recovery != AthenaTypeRecovery::TEXT) {
      throw FederationError<InvalidInputException>(
          FederationOperation::RESULT, "%s is not a type this extension reads from its text form", declared.ToString());
    }
    const string format = schema.format ? schema.format : "";
    if (format == "u") {
      return make_uniq<ArrowType>(declared, make_uniq<ArrowStringInfo>(ArrowVariableSizeType::NORMAL));
    }
    if (format == "U") {
      return make_uniq<ArrowType>(declared, make_uniq<ArrowStringInfo>(ArrowVariableSizeType::SUPER_SIZE));
    }
    if (format == "vu") {
      return make_uniq<ArrowType>(declared, make_uniq<ArrowStringInfo>(ArrowVariableSizeType::VIEW));
    }
    throw FederationError<InvalidInputException>(
        FederationOperation::RESULT,
        "Arrow format '%s' is not a string type and cannot be read as %s from its text form", format,
        declared.ToString());
  }

  static void ArrowToDuck(ClientContext& context, Vector& source, Vector& result, idx_t count) {
    if (count == 0) {
      return;
    }
    if (result.GetVectorType() == VectorType::FLAT_VECTOR) {
      FlatVector::ValidityMutable(source).Copy(FlatVector::Validity(result), count);
    }
    try {
      VectorOperations::Cast(context, source, result, count, true);
    } catch (std::exception& ex) {
      throw FederationError<ConversionException>(
          FederationOperation::RESULT, "a value sent as text is not a valid %s, the type declared for its column: %s",
          result.GetType().ToString(), FederationRethrowFatal(ex).RawMessage());
    }
  }

  static void PopulateSchema(DuckDBArrowSchemaHolder&, ArrowSchema&, const LogicalType& type, ClientContext&,
                             const ArrowTypeExtension&) {
    throw FederationError<InternalException>(
        FederationOperation::RESULT,
        "the %s/%s Arrow extension type is read-only, so %s must be exported through DuckDB's own Arrow "
        "type",
        FEDERATION_ARROW_VENDOR, FEDERATION_ARROW_TEXT_TYPE, type.ToString());
  }
};

struct TypeRecoveryPlan {
  const char* format = nullptr;
  const char* vendor_name = "DuckDB";
  string type_name;
  string declared_type;
};

bool TextFormPlan(const LogicalType& declared, const string& arrived_format, TypeRecoveryPlan& plan) {
  if (arrived_format != "u" && arrived_format != "U" && arrived_format != "vu") {
    return false;
  }
  auto declared_type = declared.ToString();
  if (declared_type.size() > MAX_TYPE_DETAILS_BYTES) {
    return false;
  }
  plan.format = nullptr;
  plan.vendor_name = FEDERATION_ARROW_VENDOR;
  plan.type_name = FEDERATION_ARROW_TEXT_TYPE;
  plan.declared_type = std::move(declared_type);
  return true;
}

bool PlanTypeRecovery(const LogicalType& declared, const ArrowSchema& arrived, TypeRecoveryPlan& plan) {
  if (!arrived.format) {
    return false;
  }
  if (arrived.dictionary) {
    return false;
  }
  const string arrived_format(arrived.format);
  plan.type_name = StringUtil::Lower(LogicalTypeIdToString(declared.id()));
  switch (AthenaDecisionsOf(declared.id()).recovery) {
    case AthenaTypeRecovery::DECIMAL128:
      if (arrived_format == "d:38,0") {
        plan.format = "w:16";
      } else if (arrived_format == "w:16") {
        plan.format = nullptr;
      } else {
        return false;
      }
      return true;
    case AthenaTypeRecovery::BIT_BYTES:
      if (arrived_format != "z") {
        return false;
      }
      plan.format = nullptr;
      return true;
    case AthenaTypeRecovery::TEXT:
      return TextFormRecoverable(declared) && TextFormPlan(declared, arrived_format, plan);
    case AthenaTypeRecovery::NONE:
      return false;
  }
  return false;
}

bool AlreadyTagged(const ArrowSchema& field) {
  if (!field.metadata) {
    return false;
  }
  ArrowStringView key = ArrowCharView("ARROW:extension:name");
  ArrowStringView value = ArrowCharView(nullptr);
  return ArrowMetadataGetValue(field.metadata, key, &value) == NANOARROW_OK && value.data;
}

struct TypeRecoverySite {
  ArrowSchema* field;
  const LogicalType* declared;
  bool unname = false;
};

void CollectTypeRecoverySites(const LogicalType& declared, ArrowSchema& arrived, vector<TypeRecoverySite>& sites);

bool ChildrenArrive(const ArrowSchema& arrived, idx_t count) {
  if (arrived.n_children != NumericCast<int64_t>(count) || !arrived.children) {
    return false;
  }
  for (idx_t i = 0; i < count; i++) {
    if (!arrived.children[i]) {
      return false;
    }
  }
  return true;
}

void CollectChildSites(const child_list_t<LogicalType>& children, ArrowSchema& arrived,
                       vector<TypeRecoverySite>& sites) {
  for (idx_t i = 0; i < children.size(); i++) {
    CollectTypeRecoverySites(children[i].second, *arrived.children[i], sites);
  }
}

void CollectStructSites(const child_list_t<LogicalType>& children, ArrowSchema& arrived,
                        vector<TypeRecoverySite>& sites) {
  if (!ChildrenArrive(arrived, children.size())) {
    return;
  }
  for (idx_t i = 0; i < children.size(); i++) {
    const auto* child = arrived.children[i];
    if (!child->name || !StringUtil::CIEquals(child->name, children[i].first.GetIdentifierName())) {
      return;
    }
  }
  CollectChildSites(children, arrived, sites);
}

void CollectTupleSites(const LogicalType& declared, ArrowSchema& arrived, vector<TypeRecoverySite>& sites) {
  const auto& children = StructType::GetChildTypes(declared);
  if (!ChildrenArrive(arrived, children.size())) {
    return;
  }
  for (idx_t i = 0; i < children.size(); i++) {
    const auto* name = arrived.children[i]->name;
    if (!name || *name) {
      sites.push_back(TypeRecoverySite{&arrived, &declared, true});
      break;
    }
  }
  CollectChildSites(children, arrived, sites);
}

ArrowSchema* OnlyChild(ArrowSchema& arrived) { return ChildrenArrive(arrived, 1) ? arrived.children[0] : nullptr; }

void CollectMapSites(const LogicalType& declared, ArrowSchema& arrived, vector<TypeRecoverySite>& sites) {
  auto* entries = OnlyChild(arrived);
  if (!entries || !entries->format || string(entries->format) != "+s" || !ChildrenArrive(*entries, 2) ||
      AlreadyTagged(*entries)) {
    return;
  }
  CollectTypeRecoverySites(MapType::KeyType(declared), *entries->children[0], sites);
  CollectTypeRecoverySites(MapType::ValueType(declared), *entries->children[1], sites);
}

void CollectUnionSites(const LogicalType& declared, ArrowSchema& arrived, vector<TypeRecoverySite>& sites) {
  const auto members = UnionType::GetMemberCount(declared);
  if (!ChildrenArrive(arrived, members)) {
    return;
  }
  for (idx_t i = 0; i < members; i++) {
    CollectTypeRecoverySites(UnionType::GetMemberType(declared, i), *arrived.children[i], sites);
  }
}

void CollectTypeRecoverySites(const LogicalType& declared, ArrowSchema& arrived, vector<TypeRecoverySite>& sites) {
  if (!arrived.format || AlreadyTagged(arrived)) {
    return;
  }
  TypeRecoveryPlan plan;
  if (PlanTypeRecovery(declared, arrived, plan)) {
    sites.push_back(TypeRecoverySite{&arrived, &declared});
    return;
  }
  const string format(arrived.format);
  switch (declared.id()) {
    case LogicalTypeId::LIST:
      if (format == "+l" || format == "+L" || format == "+vl" || format == "+vL") {
        if (auto* child = OnlyChild(arrived)) {
          CollectTypeRecoverySites(ListType::GetChildType(declared), *child, sites);
        }
      }
      return;
    case LogicalTypeId::ARRAY:
      if (format.rfind("+w:", 0) == 0) {
        if (auto* child = OnlyChild(arrived)) {
          CollectTypeRecoverySites(ArrayType::GetChildType(declared), *child, sites);
        }
      }
      return;
    case LogicalTypeId::STRUCT:
      if (format == "+s") {
        CollectStructSites(StructType::GetChildTypes(declared), arrived, sites);
      }
      return;
    case LogicalTypeId::TUPLE:
      if (format == "+s") {
        CollectTupleSites(declared, arrived, sites);
      }
      return;
    case LogicalTypeId::MAP:
      if (format == "+m") {
        CollectMapSites(declared, arrived, sites);
      }
      return;
    case LogicalTypeId::UNION:
      if (format.rfind("+us:", 0) == 0 || format.rfind("+ud:", 0) == 0) {
        CollectUnionSites(declared, arrived, sites);
      }
      return;
    default:
      return;
  }
}

const char* FieldLabel(const ArrowSchema& field) { return field.name ? field.name : "(unnamed)"; }

IOException CouldNotRestate(const ArrowSchema& field) {
  return FederationError<IOException>(FederationOperation::RESULT, "could not restate the Arrow type of column '%s'",
                                      FieldLabel(field));
}

void UnnameTupleChildren(ArrowSchema& field) {
  for (int64_t i = 0; i < field.n_children; i++) {
    if (ArrowSchemaSetName(field.children[i], "") != NANOARROW_OK) {
      throw CouldNotRestate(field);
    }
  }
}

void RecoverFieldType(ArrowSchema& field, const LogicalType& declared) {
  TypeRecoveryPlan plan;
  if (!PlanTypeRecovery(declared, field, plan)) {
    throw FederationError<InternalException>(
        FederationOperation::RESULT,
        "Arrow field '%s' was counted as readable under its declared type, but its Arrow type no longer "
        "allows that",
        FieldLabel(field));
  }
  if (plan.format && ArrowSchemaSetFormat(&field, plan.format) != NANOARROW_OK) {
    throw CouldNotRestate(field);
  }

  const string extension_metadata =
      string("{\"type_name\":\"") + plan.type_name + "\",\"vendor_name\":\"" + plan.vendor_name + "\"}";
  ArrowBuffer metadata;
  bool ok = ArrowMetadataBuilderInit(&metadata, field.metadata) == NANOARROW_OK &&
            ArrowMetadataBuilderAppend(&metadata, ArrowCharView("ARROW:extension:name"),
                                       ArrowCharView("arrow.opaque")) == NANOARROW_OK &&
            ArrowMetadataBuilderAppend(&metadata, ArrowCharView("ARROW:extension:metadata"),
                                       ArrowCharView(extension_metadata.c_str())) == NANOARROW_OK;
  if (ok && !plan.declared_type.empty()) {
    ArrowStringView declared_view{plan.declared_type.data(), NumericCast<int64_t>(plan.declared_type.size())};
    ok = ArrowMetadataBuilderAppend(&metadata, ArrowCharView(FEDERATION_DECLARED_TYPE_KEY), declared_view) ==
         NANOARROW_OK;
  }
  if (!ok || ArrowSchemaSetMetadata(&field, reinterpret_cast<const char*>(metadata.data)) != NANOARROW_OK) {
    ArrowBufferReset(&metadata);
    throw FederationError<IOException>(FederationOperation::RESULT, "could not tag the Arrow type of column '%s'",
                                       FieldLabel(field));
  }
  ArrowBufferReset(&metadata);
}

struct TypeDetailsMerge {
  ClientContext& context;
  const case_insensitive_map_t<LogicalType>& declared;
  case_insensitive_map_t<string> spelling_by_name;
  case_insensitive_map_t<LogicalType> merged;

  void Column(const ArrowSchema& child) {
    const string spelled = AthenaTypeDetailsOf(child);
    if (declared.count(child.name)) {
      if (!spelled.empty()) {
        FEDERATION_LOG_TRACE(
            context, FederationMessage(FederationOperation::RESULT, "type details: declared type takes precedence"));
      }
      return;
    }
    if (spelled.empty()) {
      throw FederationError<InvalidInputException>(FederationOperation::RESULT,
                                                   "column '%s' arrived without the %s metadata that names its type",
                                                   child.name, FEDERATION_TYPE_DETAILS_KEY);
    }
    const auto seen = spelling_by_name.find(child.name);
    if (seen != spelling_by_name.end()) {
      if (!StringUtil::CIEquals(seen->second, spelled)) {
        FEDERATION_LOG_TRACE(context, FederationMessage(FederationOperation::RESULT,
                                                        "type details: conflicting spellings keep the physical type"));
        merged.erase(child.name);
      }
      return;
    }
    spelling_by_name[child.name] = spelled;
    LogicalType bound;
    string why;
    if (TryBindSpelling(context, spelled, bound, why)) {
      merged.emplace(child.name, std::move(bound));
    } else {
      FEDERATION_LOG_TRACE(context, FederationMessage(FederationOperation::RESULT,
                                                      "type details: unresolved spelling keeps the physical type"));
    }
  }
};

}

bool TryBindSpelling(ClientContext& context, const string& spelled, LogicalType& bound, string& why) {
  try {
    if (spelled.size() > MAX_TYPE_DETAILS_BYTES) {
      throw InvalidInputException("a type spelling of %llu bytes is over the %llu byte cap",
                                  static_cast<unsigned long long>(spelled.size()),
                                  static_cast<unsigned long long>(MAX_TYPE_DETAILS_BYTES));
    }
    bound = BuiltinTypeFromSpelling(context, spelled);
    return true;
  } catch (std::exception& ex) {
    why = FederationRethrowFatal(ex).RawMessage();
    return false;
  }
}

void RegisterFederationArrowExtensions(DBConfig& config) {
  ArrowExtensionMetadata info(ArrowExtensionMetadata::ARROW_EXTENSION_NON_CANONICAL, FEDERATION_ARROW_VENDOR,
                              FEDERATION_ARROW_TEXT_TYPE, "u");
  if (config.HasArrowExtension(info)) {
    return;
  }
  auto data = make_shared_ptr<ArrowTypeExtensionData>(LogicalType::UUID, LogicalType::VARCHAR);
  config.RegisterArrowExtension(ArrowTypeExtension(FEDERATION_ARROW_VENDOR, FEDERATION_ARROW_TEXT_TYPE,
                                                   &FederationTextType::PopulateSchema, &FederationTextType::GetType,
                                                   std::move(data), &FederationTextType::ArrowToDuck, nullptr));
}

static vector<TypeRecoverySite> TypeRecoverySitesFor(ArrowSchema& schema,
                                                     const case_insensitive_map_t<LogicalType>& declared) {
  vector<TypeRecoverySite> sites;
  for (int64_t i = 0; i < schema.n_children; i++) {
    auto* child = schema.children[i];
    if (!child || !child->name) {
      continue;
    }
    auto entry = declared.find(string(child->name));
    if (entry == declared.end()) {
      continue;
    }
    CollectTypeRecoverySites(entry->second, *child, sites);
  }
  return sites;
}

static bool TryDeepCopySchema(const ArrowSchema& from, ArrowSchema& to) {
  return ArrowSchemaDeepCopy(&from, &to) == NANOARROW_OK;
}

void FederationDeepCopySchema(const ArrowSchema& from, ArrowSchema& to, const char* out_of_memory) {
  if (!TryDeepCopySchema(from, to)) {
    throw FederationError<IOException>(FederationOperation::RESULT, out_of_memory);
  }
}

idx_t RecoverUntaggedColumnTypes(ArrowSchema& schema, const case_insensitive_map_t<LogicalType>& declared) {
  if (declared.empty() || schema.n_children <= 0 || !schema.children) {
    return 0;
  }

  const auto needed = TypeRecoverySitesFor(schema, declared).size();
  if (needed == 0) {
    return 0;
  }

  ArrowSchema owned;
  if (!TryDeepCopySchema(schema, owned)) {
    throw FederationError<IOException>(FederationOperation::RESULT,
                                       "out of memory copying the Arrow schema to restate %llu columns",
                                       static_cast<unsigned long long>(needed));
  }

  idx_t recovered = 0;
  try {
    for (const auto& site : TypeRecoverySitesFor(owned, declared)) {
      if (site.unname) {
        UnnameTupleChildren(*site.field);
      } else {
        RecoverFieldType(*site.field, *site.declared);
      }
      recovered++;
    }
  } catch (...) {
    ArrowSchemaRelease(&owned);
    throw;
  }

  if (schema.release) {
    schema.release(&schema);
  }
  schema = owned;
  return recovered;
}

int AppendArrowFieldMetadata(ArrowSchema& field, const std::vector<std::pair<string, string>>& pairs) {
  ArrowBuffer metadata;
  int code = ArrowMetadataBuilderInit(&metadata, field.metadata);
  for (auto kv = pairs.begin(); code == NANOARROW_OK && kv != pairs.end(); ++kv) {
    code = ArrowMetadataBuilderAppend(&metadata, ArrowCharView(kv->first.c_str()), ArrowCharView(kv->second.c_str()));
  }
  if (code == NANOARROW_OK) {
    code = ArrowSchemaSetMetadata(&field, reinterpret_cast<const char*>(metadata.data));
  }
  ArrowBufferReset(&metadata);
  return code;
}

string AthenaTypeDetailsOf(const ArrowSchema& field) {
  return field.metadata ? ArrowSchemaMetadata(field.metadata).GetOption(FEDERATION_TYPE_DETAILS_KEY) : "";
}

case_insensitive_map_t<LogicalType> DeclaredWithSourceTypeDetails(ClientContext& context, const ArrowSchema& schema,
                                                                  const case_insensitive_map_t<LogicalType>& declared) {
  if (FedNames().type_details_key.empty()) {
    return declared;
  }
  TypeDetailsMerge merge{context, declared, {}, declared};
  for (int64_t i = 0; schema.children && i < schema.n_children; i++) {
    const auto* child = schema.children[i];
    if (child && child->name && !AlreadyTagged(*child)) {
      merge.Column(*child);
    }
  }
  return merge.merged;
}

}
