// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "engine/system_scan.hpp"

#if defined(FEDERATION_DUCKDB_SYSTEM_SCANNER_DATA)
#include "duckdb/function/table/system_catalog_scanner.hpp"
#endif

#include <algorithm>

#include "diagnostics/failure.hpp"
#include "diagnostics/log.hpp"
#include "duckdb/catalog/catalog_entry/schema_catalog_entry.hpp"
#include "duckdb/catalog/catalog_search_path.hpp"
#include "duckdb/catalog/default/default_schemas.hpp"
#include "duckdb/catalog/entry_lookup_info.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/main/database_manager.hpp"
#include "duckdb/optimizer/optimizer_extension.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_comparison_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression/bound_parameter_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "engine/catalog.hpp"
#include "engine/engine_compat.hpp"

namespace duckdb {

namespace {

struct Conjunct {
  unique_ptr<Expression> expression;
  bool needs_schema = false;
};

#if defined(FEDERATION_DUCKDB_SYSTEM_SCANNER_DATA)
using SystemScanData = SystemCatalogScannerData;
#else
using SystemScanData = TableFunctionData;
#endif

struct PrunedSystemScan : SystemScanData {
  table_function_init_global_t init = nullptr;
  string function_name;
  vector<string> names;
  vector<Conjunct> conjuncts;
  unique_ptr<Expression> pinned;
  bool pinned_lowered = false;
  unique_ptr<Expression> pinned_table;
  bool pinned_table_lowered = false;
  unique_ptr<Expression> pinned_oid;
  bool search_path = false;
  bool schema_filtered = false;

  unique_ptr<FunctionData> Copy() const override {
    auto copy = make_uniq<PrunedSystemScan>();
#if defined(FEDERATION_DUCKDB_SYSTEM_SCANNER_DATA)
    static_cast<SystemCatalogScannerData&>(*copy) = *this;
#endif
    copy->init = init;
    copy->function_name = function_name;
    copy->names = names;
    for (const auto& conjunct : conjuncts) {
      copy->conjuncts.push_back({conjunct.expression->Copy(), conjunct.needs_schema});
    }
    copy->pinned = pinned ? pinned->Copy() : nullptr;
    copy->pinned_lowered = pinned_lowered;
    copy->pinned_table = pinned_table ? pinned_table->Copy() : nullptr;
    copy->pinned_table_lowered = pinned_table_lowered;
    copy->pinned_oid = pinned_oid ? pinned_oid->Copy() : nullptr;
    copy->search_path = search_path;
    copy->schema_filtered = schema_filtered;
    return std::move(copy);
  }
  bool Equals(const FunctionData& other) const override { return false; }
};

Value IdentityValue(const string& column, Catalog& catalog, optional_ptr<SchemaCatalogEntry> schema) {
  if (column == "database_name") {
    return Value(catalog.GetName());
  }
  if (column == "database_oid") {
    return Value::BIGINT(NumericCast<int64_t>(catalog.GetOid()));
  }
  if (!schema) {
    return Value();
  }
  return column == "schema_name" ? Value(schema->name) : Value::BIGINT(NumericCast<int64_t>(schema->oid));
}

bool IdentityColumn(const string& name) {
  return name == "database_name" || name == "database_oid" || name == "schema_name" || name == "schema_oid";
}

vector<string> BindingNames(const LogicalGet& get) {
  vector<string> names;
  for (const auto& column : get.GetColumnIds()) {
    const auto index = column.GetPrimaryIndex();
    names.push_back(index < get.names.size() ? get.names[index].GetIdentifierName() : string());
  }
  return names;
}

bool OnlyIdentityColumns(const Expression& expr, TableIndex table_index, const vector<string>& names, bool& any,
                         bool& schema) {
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
    const auto& ref = expr.Cast<BoundColumnRefExpression>();
    if (ref.Binding().table_index != table_index || ref.Depth() != 0 || ref.Binding().column_index >= names.size() ||
        !IdentityColumn(names[ref.Binding().column_index])) {
      return false;
    }
    any = true;
    schema = schema || StringUtil::StartsWith(names[ref.Binding().column_index], "schema_");
    return true;
  }
  if (expr.GetExpressionClass() == ExpressionClass::BOUND_SUBQUERY) {
    return false;
  }
  bool ok = true;
  ExpressionIterator::EnumerateChildren(
      expr, [&](const Expression& child) { ok = ok && OnlyIdentityColumns(child, table_index, names, any, schema); });
  return ok;
}

unique_ptr<Expression> PinnedSide(const Expression& conjunct, const vector<string>& names, const string& column,
                                  bool integral, bool& lowered) {
  lowered = false;
  if (!BoundComparisonExpression::IsComparison(conjunct) ||
      conjunct.GetExpressionType() != ExpressionType::COMPARE_EQUAL) {
    return nullptr;
  }
  auto& comparison = conjunct.Cast<BoundFunctionExpression>();
  const Expression* sides[] = {&BoundComparisonExpression::Left(comparison),
                               &BoundComparisonExpression::Right(comparison)};
  for (idx_t i = 0; i < 2; i++) {
    auto ref = sides[i];
    lowered = false;
    if (ref->GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
      auto& function = ref->Cast<BoundFunctionExpression>();
      if (function.Function().GetName() != "lower" || function.GetChildren().size() != 1) {
        continue;
      }
      ref = function.GetChildren()[0].get();
      lowered = true;
    }
    const auto side = sides[1 - i]->GetExpressionClass();
    const auto& type = sides[1 - i]->GetReturnType();
    if (ref->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF ||
        ref->Cast<BoundColumnRefExpression>().Binding().column_index >= names.size() ||
        names[ref->Cast<BoundColumnRefExpression>().Binding().column_index] != column ||
        (side != ExpressionClass::BOUND_CONSTANT && side != ExpressionClass::BOUND_PARAMETER) ||
        (integral ? !type.IsIntegral() : type.id() != LogicalTypeId::VARCHAR)) {
      continue;
    }
    return sides[1 - i]->Copy();
  }
  return nullptr;
}

Value BoundValue(const Expression& pinned) {
  return pinned.GetExpressionClass() == ExpressionClass::BOUND_PARAMETER
             ? pinned.Cast<BoundParameterExpression>().ParameterData()->GetValue()
             : pinned.Cast<BoundConstantExpression>().GetValue();
}

optional<string> PinnedValue(const Expression& pinned, bool lowered) {
  const auto value = BoundValue(pinned);
  if (value.IsNull() || value.type().id() != LogicalTypeId::VARCHAR) {
    return nullopt;
  }
  const auto& name = StringValue::Get(value);
  if (lowered && std::any_of(name.begin(), name.end(), [](char c) { return static_cast<unsigned char>(c) >= 0x80; })) {
    return nullopt;
  }
  return name;
}

optional<idx_t> PinnedOid(const Expression& pinned) {
  const auto value = BoundValue(pinned);
  if (value.IsNull() || !value.type().IsIntegral()) {
    return nullopt;
  }
  const auto bigint = value.DefaultTryCastAs(LogicalType::BIGINT);
  if (!bigint || bigint->GetValue<int64_t>() < 0) {
    return nullopt;
  }
  return NumericCast<idx_t>(bigint->GetValue<int64_t>());
}

bool NamesACatalog(const PrunedSystemScan& data) {
  return std::any_of(data.conjuncts.begin(), data.conjuncts.end(), [&](const Conjunct& conjunct) {
    bool lowered = false;
    return PinnedSide(*conjunct.expression, data.names, "database_name", false, lowered) ||
           PinnedSide(*conjunct.expression, data.names, "database_oid", true, lowered);
  });
}

optional_ptr<SchemaCatalogEntry> PinnedSchema(ClientContext& context, const PrunedSystemScan& data,
                                              FederationCatalog& catalog, const optional<string>& name,
                                              const optional<idx_t>& oid) {
  if (oid) {
    return catalog.SchemaWithOid(context, *oid, !NamesACatalog(data));
  }
  if (!name) {
    return nullptr;
  }
  return NamesACatalog(data) ? catalog.ResolveNamedSchema(context, *name)
                             : catalog.ResolveNamedSchemaForScan(context, *name);
}

void BindNamespace(unique_ptr<Expression>& expr, const vector<string>& names, Catalog& catalog,
                   optional_ptr<SchemaCatalogEntry> schema) {
  if (expr->GetExpressionClass() == ExpressionClass::BOUND_COLUMN_REF) {
    expr = make_uniq<BoundConstantExpression>(
        IdentityValue(names[expr->Cast<BoundColumnRefExpression>().Binding().column_index], catalog, schema));
    return;
  }
  if (expr->GetExpressionClass() == ExpressionClass::BOUND_PARAMETER) {
    expr = make_uniq<BoundConstantExpression>(expr->Cast<BoundParameterExpression>().ParameterData()->GetValue());
    return;
  }
  ExpressionIterator::EnumerateChildren(
      *expr, [&](unique_ptr<Expression>& child) { BindNamespace(child, names, catalog, schema); });
}

bool Accepts(ClientContext& context, const PrunedSystemScan& data, Catalog& catalog,
             optional_ptr<SchemaCatalogEntry> schema) {
  for (const auto& conjunct : data.conjuncts) {
    if (conjunct.needs_schema && !schema) {
      continue;
    }
    auto bound = conjunct.expression->Copy();
    BindNamespace(bound, data.names, catalog, schema);
    Value result;
    if (!bound->IsFoldable() || !ExpressionExecutor::TryEvaluateScalar(context, *bound, result)) {
      continue;
    }
    if (result.IsNull() || !BooleanValue::Get(result.DefaultCastAs(LogicalType::BOOLEAN))) {
      return false;
    }
  }
  return true;
}

struct PinnedNamespace {
  optional<string> name;
  optional<idx_t> oid;
  bool Lookup() const { return name && FederationSchemaNameLookable(*name); }
};

void AcceptSearchPathNamespaces(ClientContext& context, FederationCatalog& catalog,
                                const std::function<bool(FederationCatalog&, SchemaCatalogEntry&)>& consider,
                                bool skip_refused) {
  const auto& own_name = catalog.GetName().GetIdentifierName();
  for (const auto& entry : ClientData::Get(context).catalog_search_path->Get()) {
    const auto catalog_name = entry.GetCatalog().GetIdentifierName().empty()
                                  ? DatabaseManager::GetDefaultDatabase(context).GetIdentifierName()
                                  : entry.GetCatalog().GetIdentifierName();
    const auto& schema_name = entry.GetSchema().GetIdentifierName();
    if (!StringUtil::CIEquals(catalog_name, own_name) || !FederationSchemaNameLookable(schema_name)) {
      continue;
    }
    auto schema = skip_refused ? catalog.ResolveNamedSchemaForScan(context, schema_name)
                               : catalog.ResolveNamedSchema(context, schema_name);
    if (schema) {
      consider(catalog, *schema);
    }
  }
}

void AcceptCatalogNamespaces(ClientContext& context, const PrunedSystemScan& data, FederationCatalog& catalog,
                             const PinnedNamespace& pinned,
                             const std::function<bool(FederationCatalog&, SchemaCatalogEntry&)>& consider) {
  if (data.schema_filtered) {
    catalog.NoteFilteredScan(context);
  }
  const bool lookup = data.function_name != "duckdb_schemas" && pinned.Lookup();
  const bool lazy = data.function_name != "duckdb_schemas" && (catalog.LazyListing() || !catalog.ListingComplete());
  if (lazy && (pinned.oid || lookup)) {
    if (auto schema = PinnedSchema(context, data, catalog, lookup ? pinned.name : nullopt, pinned.oid)) {
      consider(catalog, *schema);
    }
    return;
  }
  if (lazy && (pinned.name || data.pinned_oid)) {
    return;
  }
  if (lazy && data.search_path) {
    AcceptSearchPathNamespaces(context, catalog, consider, !NamesACatalog(data));
    return;
  }
  bool listed = false;
  catalog.ScanSchemas(
      context, [&](SchemaCatalogEntry& entry) { listed = consider(catalog, entry) || listed; }, !NamesACatalog(data));
  if (listed || !lookup) {
    return;
  }
  CatalogTransaction transaction(catalog, context);
  EntryLookupInfo info(CatalogType::SCHEMA_ENTRY, QualifiedName(Identifier(*pinned.name)));
  if (auto entry = catalog.LookupSchema(transaction, info, OnEntryNotFound::RETURN_NULL)) {
    consider(catalog, *entry);
  }
}

vector<reference<SchemaCatalogEntry>> AcceptedNamespaces(ClientContext& context, const PrunedSystemScan& data) {
  vector<reference<SchemaCatalogEntry>> accepted;
  idx_t candidates = 0;
  const auto consider = [&](FederationCatalog& catalog, SchemaCatalogEntry& entry) {
    if (std::any_of(accepted.begin(), accepted.end(),
                    [&](reference<SchemaCatalogEntry> held) { return &held.get() == &entry; })) {
      return true;
    }
    candidates++;
    if (Accepts(context, data, catalog, entry)) {
      accepted.push_back(entry);
      return true;
    }
    return false;
  };
  const PinnedNamespace pinned{data.pinned ? PinnedValue(*data.pinned, data.pinned_lowered) : nullopt,
                               data.pinned_oid ? PinnedOid(*data.pinned_oid) : nullopt};
  for (auto& attached : DatabaseManager::Get(context).GetDatabases(context)) {
    auto* catalog = dynamic_cast<FederationCatalog*>(&attached->GetCatalog());
    if (catalog && attached->GetVisibility() != AttachVisibility::HIDDEN && Accepts(context, data, *catalog, nullptr)) {
      AcceptCatalogNamespaces(context, data, *catalog, pinned, consider);
    }
  }
  FEDERATION_LOG(
      context,
      FederationMessage(FederationOperation::NONE, "a %s scan lists %llu of the %llu Athena namespaces considered"),
      data.function_name, static_cast<unsigned long long>(accepted.size()),
      static_cast<unsigned long long>(candidates));
  return accepted;
}

unique_ptr<GlobalTableFunctionState> PrunedSystemScanInit(ClientContext& context, TableFunctionInitInput& input) {
  auto& data = input.bind_data->Cast<PrunedSystemScan>();
  const auto accepted = AcceptedNamespaces(context, data);
  FederationSchemaScanScope scope(accepted);
  const auto table = data.pinned_table && (data.pinned || data.pinned_oid)
                         ? PinnedValue(*data.pinned_table, data.pinned_table_lowered)
                         : nullopt;
  if (table && !table->empty() && table->size() <= 255) {
    FederationTableScanScope one_table(*table);
    return data.init(context, input);
  }
  return data.init(context, input);
}

void PinConjunct(const Expression& expression, TableIndex table_index, PrunedSystemScan& data) {
  bool any = false;
  bool schema = false;
  bool lowered = false;
  for (const char* column : {"table_name", "view_name"}) {
    if (!data.pinned_table) {
      data.pinned_table = PinnedSide(expression, data.names, column, false, lowered);
      data.pinned_table_lowered = lowered;
    }
  }
  if (!OnlyIdentityColumns(expression, table_index, data.names, any, schema) || !any) {
    return;
  }
  if (!data.pinned) {
    data.pinned = PinnedSide(expression, data.names, "schema_name", false, lowered);
    data.pinned_lowered = lowered;
  }
  if (!data.pinned_oid) {
    data.pinned_oid = PinnedSide(expression, data.names, "schema_oid", true, lowered);
  }
  data.schema_filtered = data.schema_filtered || schema;
  data.search_path =
      data.search_path || (expression.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION &&
                           expression.Cast<BoundFunctionExpression>().Function().GetName() == "in_search_path");
  data.conjuncts.push_back({expression.Copy(), schema});
}

void PruneSystemScan(ClientContext& context, optional_ptr<LogicalFilter> filter, LogicalGet& get,
                     TableIndex table_index, vector<string> names) {
  const auto function_name = FederationTableFunctionName(get.function);
  if ((function_name != "duckdb_tables" && function_name != "duckdb_views" && function_name != "duckdb_columns" &&
       function_name != "duckdb_constraints" && function_name != "duckdb_triggers" &&
       function_name != "duckdb_schemas") ||
      get.function.init_global == PrunedSystemScanInit) {
    return;
  }
#if defined(FEDERATION_DUCKDB_SYSTEM_SCANNER_DATA)
  const bool native_scanner = get.bind_data && dynamic_cast<SystemCatalogScannerData*>(get.bind_data.get());
  if (get.bind_data && !native_scanner) {
    return;
  }
#else
  constexpr bool native_scanner = false;
  if (get.bind_data) {
    return;
  }
#endif
  auto data = make_uniq<PrunedSystemScan>();
  data->function_name = function_name;
  data->names = std::move(names);
  if (filter) {
    for (auto& expression : filter->expressions) {
      PinConjunct(*expression, table_index, *data);
    }
  }
#if defined(FEDERATION_DUCKDB_SYSTEM_SCANNER_DATA)
  if (get.bind_data) {
    static_cast<SystemCatalogScannerData&>(*data) = get.bind_data->Cast<SystemCatalogScannerData>();
    for (auto& pushed : get.table_filters) {
      const auto& column = get.GetColumnIndex(pushed.GetIndex());
      if (!column.HasPrimaryIndex() || column.IsVirtualColumn() || column.GetPrimaryIndex() >= get.names.size()) {
        continue;
      }
      const auto& name = get.names[column.GetPrimaryIndex()].GetIdentifierName();
      const auto index = data->names.size();
      data->names.push_back(name);
      BoundColumnRefExpression ref(get.GetColumnType(column), ColumnBinding(table_index, ProjectionIndex(index)));
      vector<unique_ptr<Expression>> expressions;
      expressions.push_back(pushed.Filter().ToExpression(ref));
      LogicalFilter::SplitPredicates(expressions);
      for (auto& expression : expressions) {
        PinConjunct(*expression, table_index, *data);
      }
    }
  }
#endif
  if (data->conjuncts.empty() && !native_scanner) {
    return;
  }
  data->init = get.function.init_global;
  get.function.init_global = PrunedSystemScanInit;
  get.bind_data = std::move(data);
}

bool ProjectedNames(const LogicalProjection& projection, const LogicalGet& get, vector<string>& names) {
  const auto scanned = BindingNames(get);
  for (const auto& expression : projection.expressions) {
    if (expression->GetExpressionClass() != ExpressionClass::BOUND_COLUMN_REF) {
      return false;
    }
    const auto& binding = expression->Cast<BoundColumnRefExpression>().Binding();
    if (binding.table_index != get.table_index || binding.column_index >= scanned.size()) {
      return false;
    }
    names.push_back(scanned[binding.column_index]);
  }
  return true;
}

void PruneSystemScans(ClientContext& context, LogicalOperator& op) {
  if (op.type == LogicalOperatorType::LOGICAL_FILTER && op.children.size() == 1) {
    auto& child = *op.children[0];
    if (child.type == LogicalOperatorType::LOGICAL_GET) {
      auto& get = child.Cast<LogicalGet>();
      PruneSystemScan(context, op.Cast<LogicalFilter>(), get, get.table_index, BindingNames(get));
    } else if (child.type == LogicalOperatorType::LOGICAL_PROJECTION && child.children.size() == 1 &&
               child.children[0]->type == LogicalOperatorType::LOGICAL_GET) {
      auto& projection = child.Cast<LogicalProjection>();
      auto& get = child.children[0]->Cast<LogicalGet>();
      vector<string> names;
      if (ProjectedNames(projection, get, names)) {
        PruneSystemScan(context, op.Cast<LogicalFilter>(), get, projection.table_index, std::move(names));
      }
    }
  }
#if defined(FEDERATION_DUCKDB_SYSTEM_SCANNER_DATA)
  if (op.type == LogicalOperatorType::LOGICAL_GET) {
    auto& get = op.Cast<LogicalGet>();
    PruneSystemScan(context, nullptr, get, get.table_index, BindingNames(get));
  }
#endif
  for (auto& child : op.children) {
    PruneSystemScans(context, *child);
  }
}

void PruneSystemScansOptimizer(OptimizerExtensionInput& input, unique_ptr<LogicalOperator>& plan) {
  if (plan) {
    PruneSystemScans(input.context, *plan);
  }
}

}

void FederationRegisterSystemScanPruning(DBConfig& config) {
  OptimizerExtension pruning;
  pruning.optimize_function = PruneSystemScansOptimizer;
  OptimizerExtension::Register(config, pruning);
}

}
