// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "source/row_scan.hpp"

#include <numeric>

#include "aws/athena_client.hpp"
#include "diagnostics/failure.hpp"
#include "diagnostics/log.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/exception/conversion_exception.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/list_vector.hpp"
#include "duckdb/common/vector/string_vector.hpp"
#include "duckdb/common/vector/struct_vector.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/error_manager.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include "engine/catalog.hpp"
#include "engine/engine_compat.hpp"
#include "engine/register.hpp"
#include "engine/scan.hpp"

namespace duckdb {

namespace {

class AthenaPendingRowScans;

struct AthenaRowScanRegistration {
  AthenaRowScanRegistration(weak_ptr<AthenaPendingRowScans> owner_p, AthenaRowScanRequest request_p,
                            optional_ptr<TableCatalogEntry> table_p)
      : owner(std::move(owner_p)), request(std::move(request_p)), table(table_p) {}
  ~AthenaRowScanRegistration();

  weak_ptr<AthenaPendingRowScans> owner;
  AthenaRowScanRequest request;
  optional_ptr<TableCatalogEntry> table;
  idx_t handle = 0;
};

struct AthenaRowScanBindData : TableFunctionData {
  explicit AthenaRowScanBindData(shared_ptr<AthenaRowScanRegistration> scan_p) : scan(std::move(scan_p)) {
    narrowing.narrows = scan->request.narrows;
    if (!scan->request.blocked.empty()) {
      narrowing.filters_decided = true;
      narrowing.blocked = scan->request.blocked;
    }
  }
  bool SupportStatementCache() const override { return false; }
  shared_ptr<AthenaRowScanRegistration> scan;
  FederationScanNarrowing narrowing;
};

struct AthenaRowScanGlobalState : GlobalTableFunctionState {
  unique_ptr<AthenaRowCursor> cursor;
  vector<idx_t> projected;
  vector<idx_t> cells;
  DataChunk text;
  vector<AthenaRowCell> row;
  bool exhausted = false;

  idx_t MaxThreads() const override { return 1; }
};

class AthenaPendingRowScans : public ClientContextState {
 public:
  static string StateKey() { return FedNames().results_state_key + "_row_scans"; }

  void Add(const shared_ptr<AthenaRowScanRegistration>& scan, bool pending) {
    lock_guard<mutex> guard(lock_);
    scan->handle = ++next_handle_;
    scans_[scan->handle] = scan;
    if (pending) {
      pending_.push_back(scan);
    }
  }

  void Remove(idx_t handle) {
    lock_guard<mutex> guard(lock_);
    scans_.erase(handle);
  }

  unique_ptr<FunctionData> BindData(idx_t handle) {
    shared_ptr<AthenaRowScanRegistration> scan;
    {
      lock_guard<mutex> guard(lock_);
      auto entry = scans_.find(handle);
      if (entry != scans_.end()) {
        scan = entry->second.lock();
      }
    }
    if (!scan) {
      throw FederationError<InvalidInputException>(
          FederationOperation::SCAN,
          "the CSV result behind this scan was released when the query that planned it ended. Plan the "
          "query again before executing it.");
    }
    return make_uniq<AthenaRowScanBindData>(std::move(scan));
  }

  void QueryEnd() override {
    vector<shared_ptr<AthenaRowScanRegistration>> released;
    {
      lock_guard<mutex> guard(lock_);
      scans_.clear();
      released.swap(pending_);
    }
  }

 private:
  mutex lock_;
  idx_t next_handle_ = 0;
  unordered_map<idx_t, weak_ptr<AthenaRowScanRegistration>> scans_;
  vector<shared_ptr<AthenaRowScanRegistration>> pending_;
};

AthenaRowScanRegistration::~AthenaRowScanRegistration() {
  if (auto held = owner.lock()) {
    held->Remove(handle);
  }
}

shared_ptr<AthenaPendingRowScans> PendingRowScans(ClientContext& context) {
  return context.registered_state->GetOrCreate<AthenaPendingRowScans>(AthenaPendingRowScans::StateKey());
}

shared_ptr<AthenaRowScanRegistration> RegisterRowScan(ClientContext& context, AthenaRowScanRequest request,
                                                      optional_ptr<TableCatalogEntry> table, bool pending) {
  auto owner = PendingRowScans(context);
  auto scan = make_shared_ptr<AthenaRowScanRegistration>(owner, std::move(request), table);
  owner->Add(scan, pending);
  return scan;
}

unique_ptr<NodeStatistics> AthenaRowScanCardinality(ClientContext&, const FunctionData* bind_data) {
  const auto& estimated = bind_data->Cast<AthenaRowScanBindData>().scan->request.estimated_rows;
  return estimated.IsValid() ? make_uniq<NodeStatistics>(estimated.GetIndex()) : make_uniq<NodeStatistics>();
}

unique_ptr<FunctionData> AthenaRowScanBind(ClientContext& context, TableFunctionBindInput& input,
                                           vector<LogicalType>& return_types, vector<Identifier>& names) {
  auto bind_data = PendingRowScans(context)->BindData(UBigIntValue::Get(input.inputs[0]));
  for (auto& column : bind_data->Cast<AthenaRowScanBindData>().scan->request.columns) {
    names.push_back(Identifier(column.name));
    return_types.push_back(column.type);
  }
  return bind_data;
}

void AthenaRowScanSerialize(Serializer& serializer, const optional_ptr<FunctionData> bind_data,
                            const FederationBoundTableFunction&) {
  if (!bind_data) {
    throw FederationError<InternalException>(FederationOperation::SCAN,
                                             "a CSV scan cannot be serialized without its bind data");
  }
  serializer.WriteProperty(100, "handle", bind_data->Cast<AthenaRowScanBindData>().scan->handle);
}

unique_ptr<FunctionData> AthenaRowScanDeserialize(Deserializer& deserializer, FederationBoundTableFunction&) {
  const auto handle = deserializer.ReadProperty<idx_t>(100, "handle");
  auto bind_data = PendingRowScans(deserializer.Get<ClientContext&>())->BindData(handle);
  auto& narrowing = bind_data->Cast<AthenaRowScanBindData>().narrowing;
  narrowing.filters_decided = true;
  if (narrowing.blocked.empty()) {
    narrowing.blocked = "this copy of the plan takes no filter";
  }
  return bind_data;
}

unique_ptr<GlobalTableFunctionState> AthenaRowScanInitGlobal(ClientContext& context, TableFunctionInitInput& input) {
  auto& bind_data = input.bind_data->Cast<AthenaRowScanBindData>();
  auto state = make_uniq<AthenaRowScanGlobalState>();
  vector<LogicalType> text_types;
  for (const auto column_id : input.column_ids) {
    if (column_id >= bind_data.scan->request.columns.size()) {
      throw FederationError<InternalException>(FederationOperation::SCAN,
                                               "a CSV scan was asked for column %llu of a %llu-column result",
                                               static_cast<unsigned long long>(column_id),
                                               static_cast<unsigned long long>(bind_data.scan->request.columns.size()));
    }
    state->projected.push_back(column_id);
    text_types.push_back(LogicalType::VARCHAR);
  }
  if (!text_types.empty()) {
    state->text.Initialize(Allocator::Get(context), text_types);
  }
  const auto& request = bind_data.scan->request;
  state->cursor = request.open(context, state->projected, bind_data.narrowing);
  if (request.narrows) {
    state->row.resize(state->projected.size());
    state->cells.resize(state->projected.size());
    std::iota(state->cells.begin(), state->cells.end(), 0);
    return std::move(state);
  }
  state->row.resize(request.columns.size());
  state->cells = state->projected;
  vector<bool> wanted(request.columns.size(), false);
  for (const auto column_id : state->projected) {
    wanted[column_id] = true;
  }
  state->cursor->Project(std::move(wanted));
  return std::move(state);
}

LogicalType TypeWithTextLeaves(const LogicalType& type) {
  switch (type.id()) {
    case LogicalTypeId::LIST:
      return LogicalType::LIST(TypeWithTextLeaves(ListType::GetChildType(type)));
    case LogicalTypeId::MAP:
      return LogicalType::MAP(TypeWithTextLeaves(MapType::KeyType(type)), TypeWithTextLeaves(MapType::ValueType(type)));
    case LogicalTypeId::STRUCT: {
      child_list_t<LogicalType> fields;
      for (const auto& field : StructType::GetChildTypes(type)) {
        fields.emplace_back(field.first, TypeWithTextLeaves(field.second));
      }
      return LogicalType::STRUCT(std::move(fields));
    }
    default:
      return LogicalType::VARCHAR;
  }
}

bool HasNull(const Vector& values, idx_t count) {
  UnifiedVectorFormat rows;
  values.ToUnifiedFormat(rows);
  if (rows.validity.CannotHaveNull()) {
    return false;
  }
  for (idx_t row = 0; row < count; row++) {
    if (!rows.validity.RowIsValid(rows.sel->get_index(row))) {
      return true;
    }
  }
  return false;
}

}

bool HasNullInside(const Vector& values, idx_t count) {
  switch (values.GetType().InternalType()) {
    case PhysicalType::LIST: {
      const auto& child = ListVector::GetChild(values);
      const idx_t size = ListVector::GetListSize(values);
      return HasNull(child, size) || HasNullInside(child, size);
    }
    case PhysicalType::STRUCT: {
      UnifiedVectorFormat rows;
      values.ToUnifiedFormat(rows);
      for (auto& field : StructVector::GetEntries(values)) {
        UnifiedVectorFormat cells;
        field.ToUnifiedFormat(cells);
        if (!cells.validity.CannotHaveNull()) {
          for (idx_t row = 0; row < count; row++) {
            if (rows.validity.RowIsValid(rows.sel->get_index(row)) &&
                !cells.validity.RowIsValid(cells.sel->get_index(row))) {
              return true;
            }
          }
        }
        if (HasNullInside(field, count)) {
          return true;
        }
      }
      return false;
    }
    default:
      return false;
  }
}

namespace {

bool FirstNulledByCast(const Vector& text, const Vector& cast, idx_t count, string& cell) {
  switch (text.GetType().InternalType()) {
    case PhysicalType::LIST:
      if (FirstNulledByCast(ListVector::GetChild(text), ListVector::GetChild(cast),
                            MinValue(ListVector::GetListSize(text), ListVector::GetListSize(cast)), cell)) {
        return true;
      }
      break;
    case PhysicalType::STRUCT: {
      auto& text_fields = StructVector::GetEntries(text);
      auto& cast_fields = StructVector::GetEntries(cast);
      for (idx_t field = 0; field < text_fields.size(); field++) {
        if (FirstNulledByCast(text_fields[field], cast_fields[field], count, cell)) {
          return true;
        }
      }
      break;
    }
    default:
      break;
  }
  UnifiedVectorFormat text_rows;
  UnifiedVectorFormat cast_rows;
  text.ToUnifiedFormat(text_rows);
  cast.ToUnifiedFormat(cast_rows);
  if (cast_rows.validity.CannotHaveNull()) {
    return false;
  }
  for (idx_t row = 0; row < count; row++) {
    if (text_rows.validity.RowIsValid(text_rows.sel->get_index(row)) &&
        !cast_rows.validity.RowIsValid(cast_rows.sel->get_index(row))) {
      cell = text.GetValue(row).ToString();
      return true;
    }
  }
  return false;
}

bool TryCastCatchingInvalidInput(ClientContext& context, Vector& source, Vector& result, idx_t count, string& error) {
  try {
    return VectorOperations::TryCast(context, source, result, count, &error);
  } catch (std::exception& ex) {
    const auto raw = FederationRethrowUnless(ex, ExceptionType::INVALID_INPUT).RawMessage();
    if (error.empty()) {
      error = raw;
    }
    return false;
  }
}

void CastStagedColumns(ClientContext& context, const AthenaRowScanBindData& bind_data, AthenaRowScanGlobalState& state,
                       idx_t count, DataChunk& output) {
  state.text.SetChildCardinality(count);
  for (idx_t out = 0; out < state.projected.size(); out++) {
    const auto& column = bind_data.scan->request.columns[state.projected[out]];
    auto& text = state.text.data[out];
    auto& cast = output.data[out];
    string error;
    const bool converted = TryCastCatchingInvalidInput(context, text, cast, count, error);
    string cell;
    bool nulled = false;
    if (column.type.IsNested() && HasNullInside(cast, count)) {
      FEDERATION_LOG(
          context,
          FederationMessage(FederationOperation::SCAN,
                            "column \"%s\" is parsed again because its cast output holds a NULL inside a value"),
          column.name);
      Vector parsed(TypeWithTextLeaves(column.type));
      string parse_error;
      TryCastCatchingInvalidInput(context, text, parsed, count, parse_error);
      nulled = FirstNulledByCast(parsed, cast, count, cell);
    }
    nulled = nulled || FirstNulledByCast(text, cast, count, cell);
    if (converted && !nulled) {
      continue;
    }
    throw FederationError<ConversionException>(
        FederationOperation::RESULT, "column \"%s\" could not be read as %s: %s%s%s", column.name,
        column.type.ToString(), error.empty() ? string("the engine's cast gave no reason") : error,
        nulled ? ", value \"" + AthenaTextPreview(cell) + "\"" : string(),
        bind_data.scan->request.catalog_read ? ". " + FederationSchemaChangedRemedy() : string());
  }
}

void AthenaRowScanExecute(ClientContext& context, TableFunctionInput& input, DataChunk& output) {
  auto& bind_data = input.bind_data->Cast<AthenaRowScanBindData>();
  auto& state = input.global_state->Cast<AthenaRowScanGlobalState>();
  if (state.exhausted) {
    output.SetChildCardinality(0);
    return;
  }
  const idx_t width = state.projected.size();
  if (width) {
    state.text.Reset();
  }
  idx_t count = 0;
  while (count < STANDARD_VECTOR_SIZE && state.cursor->Next(context, state.row)) {
    for (idx_t out = 0; out < width; out++) {
      const auto& cell = state.row[state.cells[out]];
      auto& text = state.text.data[out];
      if (cell.is_null) {
        FlatVector::SetNull(text, count, true);
      } else if (!Value::StringIsValid(cell.value)) {
        throw ErrorManager::InvalidUnicodeError(cell.value, "value construction");
      } else {
        FlatVector::GetDataMutable<string_t>(text)[count] = StringVector::AddString(text, cell.value);
      }
    }
    count++;
  }
  state.exhausted = count < STANDARD_VECTOR_SIZE;
  if (width) {
    CastStagedColumns(context, bind_data, state, count, output);
  }
  output.SetChildCardinality(count);
}

}

string AthenaTextPreview(const string& text) {
  if (text.size() <= ATHENA_TEXT_PREVIEW_BYTES) {
    return text;
  }
  idx_t cut = ATHENA_TEXT_PREVIEW_BYTES;
  while (cut > 0 && (static_cast<unsigned char>(text[cut]) & 0xC0) == 0x80) {
    cut--;
  }
  return text.substr(0, cut) + "...";
}

string AthenaRowScanFunctionName() { return FedNames().artifact + "_rows_scan"; }

static optional_ptr<TableCatalogEntry> AthenaRowScanTable(optional_ptr<const FunctionData> bind_data) {
  return bind_data ? bind_data->Cast<AthenaRowScanBindData>().scan->table : nullptr;
}

static InsertionOrderPreservingMap<string> AthenaRowScanToString(TableFunctionToStringInput& input) {
  InsertionOrderPreservingMap<string> result;
  result["Function"] = StringUtil::Upper(AthenaRowScanFunctionName());
  if (!input.bind_data) {
    return result;
  }
  const auto& data = input.bind_data->Cast<AthenaRowScanBindData>();
  const auto& request = data.scan->request;
  const auto& narrowing = data.narrowing;
  if (request.narrows && (narrowing.conjuncts.empty() || narrowing.conjuncts_may_not_fit)) {
    const bool certain = narrowing.filters_decided && narrowing.conjuncts.empty();
    result["Athena scan"] = FederationWholeReadNote(request.relation, request.estimated_rows, certain,
                                                    FederationScanWholeReason(&narrowing, false));
  }
  return result;
}

#if !defined(FEDERATION_DUCKDB_TABLE_ENTRY_HOOK)
static BindInfo AthenaRowScanGetBindInfo(optional_ptr<FunctionData> bind_data) {
  auto table = AthenaRowScanTable(bind_data.get());
  return table ? BindInfo(*table) : BindInfo(ScanType::EXTERNAL);
}
#endif

TableFunction AthenaRowScanFunction() {
  TableFunction function(Identifier(AthenaRowScanFunctionName()), {LogicalType::UBIGINT}, AthenaRowScanExecute,
                         AthenaRowScanBind, AthenaRowScanInitGlobal);
  function.projection_pushdown = true;
  function.cardinality = AthenaRowScanCardinality;
  function.to_string = AthenaRowScanToString;
  function.SetSerializeCallback(AthenaRowScanSerialize);
  function.SetDeserializeCallback(AthenaRowScanDeserialize);
#if defined(FEDERATION_DUCKDB_TABLE_ENTRY_HOOK)
  function.get_table_entry = AthenaRowScanTable;
#else
  function.get_bind_info = AthenaRowScanGetBindInfo;
#endif
  return function;
}

void AthenaRowScanPushdownFilters(ClientContext& context, LogicalGet& get, FunctionData* bind_data,
                                  vector<unique_ptr<Expression>>& filters) {
  auto* data = dynamic_cast<AthenaRowScanBindData*>(bind_data);
  if (!data || !data->scan->table || !data->scan->request.narrows) {
    return;
  }
  auto& catalog = data->scan->table->ParentCatalog().Cast<FederationCatalog>();
  const FederationTableRead read{data->scan->request.from, {}};
  data->narrowing.blocked = data->scan->request.blocked;
  FederationCollectScanConjuncts(context, get, catalog, read, data->scan->request.local_only,
                                 FEDERATION_MAX_QUERY_BYTES, filters, data->narrowing);
}

void RegisterAthenaRowScanFunction(ExtensionLoader& loader) { loader.RegisterFunction(AthenaRowScanFunction()); }

unique_ptr<FunctionData> MakeAthenaRowScanBindData(ClientContext& context, AthenaRowScanRequest request,
                                                   optional_ptr<TableCatalogEntry> table) {
  return make_uniq<AthenaRowScanBindData>(RegisterRowScan(context, std::move(request), table, false));
}

unique_ptr<TableRef> MakeAthenaRowScanRef(ClientContext& context, AthenaRowScanRequest request) {
  const auto handle = RegisterRowScan(context, std::move(request), nullptr, true)->handle;
  vector<unique_ptr<ParsedExpression>> args;
  args.push_back(ConstantExpression::FromValue(Value::UBIGINT(handle)));
  auto function = make_uniq<FunctionExpression>(
      QualifiedName(Identifier(SYSTEM_CATALOG), Identifier(DEFAULT_SCHEMA), Identifier(AthenaRowScanFunctionName())),
      std::move(args));
  auto ref = make_uniq<TableFunctionRef>();
  ref->function = std::move(function);
  return std::move(ref);
}

}
