// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "diagnostics/failure.hpp"
#include "duckdb.hpp"
#include "duckdb/common/file_opener.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/function/table/arrow.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"

namespace duckdb {

using federation_stream_produce_t = unique_ptr<ArrowArrayStreamWrapper> (*)(uintptr_t factory_handle,
                                                                            ArrowStreamParameters& parameters);
using federation_stream_get_schema_t = void (*)(ArrowArrayStream* factory_handle, ArrowSchema& schema);

struct FederationScanNarrowing {
  bool narrows = false;
  bool unnarrowed = false;
  bool filters_decided = false;
  bool local_filter_kept = false;
  bool oversize_dropped = false;
  bool conjuncts_may_not_fit = false;
  vector<string> conjuncts;
  vector<string> local_columns;
  string blocked;
};

inline string FederationWholeReadNote(const string& from, optional_idx rows, bool certain, const string& why) {
  const string listed = rows.IsValid()
                            ? StringUtil::Format("%llu rows", static_cast<unsigned long long>(rows.GetIndex()))
                            : "no row count";
  return StringUtil::Format("%s %s (Glue lists %s): the statement did not ship whole and %s", from,
                            certain ? "is read whole" : "may be read whole", listed, why);
}

inline string FederationScanWholeReason(const FederationScanNarrowing* narrowing, bool at_open) {
  if (!narrowing || !narrowing->narrows) {
    return narrowing && narrowing->unnarrowed ? "this scan takes no projection or filter"
                                              : "this copy of the plan takes no projection or filter";
  }
  if (!narrowing->filters_decided) {
    return "no optimizer has planned a filter for this table";
  }
  if (!narrowing->blocked.empty()) {
    return narrowing->blocked;
  }
  string reason;
  if (!narrowing->local_columns.empty()) {
    reason = "its filters on " + StringUtil::Join(narrowing->local_columns, ", ") + " stay local";
  } else if (narrowing->local_filter_kept) {
    reason = "a filter on this table stays local";
  }
  const string others = reason.empty() ? "its filters" : " and its other filters";
  const bool pending = !at_open && !narrowing->conjuncts.empty();
  if (narrowing->oversize_dropped && pending) {
    reason += reason.empty() ? "some of its filters exceed the statement size limit and the rest may"
                             : " and some of its other filters exceed the statement size limit and the rest may";
  } else if (narrowing->oversize_dropped || (at_open && !narrowing->conjuncts.empty())) {
    reason += others + " exceed the statement size limit";
  } else if (pending) {
    reason += others + " may exceed the statement size limit";
  }
  return reason.empty() ? "no filter on this table travels" : reason;
}

unique_ptr<ArrowArrayStreamWrapper> FederationProduceRead(uintptr_t handle, const FederationScanNarrowing& narrowing,
                                                          ArrowStreamParameters& parameters);

#if defined(FEDERATION_DUCKDB_ARROW_SCAN_FACTORY)
class FederationArrowScanFactory : public ArrowScanFactory {
 public:
  FederationArrowScanFactory(federation_stream_produce_t produce, federation_stream_get_schema_t get_schema,
                             uintptr_t handle)
      : produce_(produce), get_schema_(get_schema), handle_(handle) {}

  void GetSchema(ArrowSchema& schema) override { get_schema_(reinterpret_cast<ArrowArrayStream*>(handle_), schema); }

  unique_ptr<ArrowArrayStreamWrapper> ProduceStream(ArrowStreamParameters& parameters) override {
    return FederationProduceRead(handle_, narrowing, parameters);
  }

  uintptr_t Handle() const { return handle_; }

  federation_stream_produce_t Producer() const { return produce_; }

  FederationScanNarrowing narrowing;

 private:
  federation_stream_produce_t produce_;
  federation_stream_get_schema_t get_schema_;
  uintptr_t handle_;
};
#endif

struct FederationArrowScanData : public ArrowScanFunctionData {
#if defined(FEDERATION_DUCKDB_ARROW_SCAN_FACTORY)
  FederationArrowScanData(federation_stream_produce_t produce, federation_stream_get_schema_t get_schema,
                          uintptr_t handle)
      : ArrowScanFunctionData(make_shared_ptr<FederationArrowScanFactory>(produce, get_schema, handle)) {}
#else
  FederationArrowScanData(federation_stream_produce_t produce, federation_stream_get_schema_t, uintptr_t handle)
      : ArrowScanFunctionData(produce, handle) {}
#endif
};

#if defined(FEDERATION_DUCKDB_ARROW_SCAN_FACTORY)
inline FederationArrowScanFactory& FederationArrowScanFactoryOf(const ArrowScanFunctionData& data) {
  auto* factory = dynamic_cast<FederationArrowScanFactory*>(data.factory.get());
  if (!factory) {
    throw FederationError<InternalException>(FederationOperation::SCAN,
                                             "this remote scan's bind data carries no stream factory");
  }
  return *factory;
}
#endif

inline uintptr_t FederationArrowScanHandle(const ArrowScanFunctionData& data) {
#if defined(FEDERATION_DUCKDB_ARROW_SCAN_FACTORY)
  return FederationArrowScanFactoryOf(data).Handle();
#else
  return data.stream_factory_ptr;
#endif
}

inline federation_stream_produce_t FederationArrowScanProducer(const ArrowScanFunctionData& data) {
#if defined(FEDERATION_DUCKDB_ARROW_SCAN_FACTORY)
  return FederationArrowScanFactoryOf(data).Producer();
#else
  return data.scanner_producer;
#endif
}

inline FederationScanNarrowing* FederationArrowScanNarrowingOf(const ArrowScanFunctionData& data) {
#if defined(FEDERATION_DUCKDB_ARROW_SCAN_FACTORY)
  return &FederationArrowScanFactoryOf(data).narrowing;
#else
  return nullptr;
#endif
}

inline unique_ptr<TableFunctionRef> FederationScanRef(const string& function_name, federation_stream_produce_t produce,
                                                      federation_stream_get_schema_t get_schema, uintptr_t handle) {
  auto ref = make_uniq<TableFunctionRef>();
  vector<unique_ptr<ParsedExpression>> args;
#if defined(FEDERATION_DUCKDB_ARROW_SCAN_FACTORY)
  ref->bind_info = make_shared_ptr<FederationArrowScanFactory>(produce, get_schema, handle);
#else
  args.push_back(ConstantExpression::FromValue(Value::POINTER(handle)));
  args.push_back(ConstantExpression::FromValue(Value::POINTER(CastPointerToValue(reinterpret_cast<void*>(produce)))));
  args.push_back(
      ConstantExpression::FromValue(Value::POINTER(CastPointerToValue(reinterpret_cast<void*>(get_schema)))));
#endif
  ref->function = make_uniq<FunctionExpression>(Identifier(function_name), std::move(args));
  return ref;
}

#if defined(FEDERATION_DUCKDB_BOUND_TABLE_FUNCTION)
using FederationBoundTableFunction = BoundTableFunction;
inline string FederationTableFunctionName(const FederationBoundTableFunction& function) {
  return function.GetDefinition()->name.GetIdentifierName();
}
#else
using FederationBoundTableFunction = TableFunction;
inline string FederationTableFunctionName(const FederationBoundTableFunction& function) { return function.name; }
#endif

inline Parser FederationBuiltinParser() {
#if defined(FEDERATION_DUCKDB_PARSER_BUILTIN)
  return Parser::GetBuiltinParser();
#else
  return Parser();
#endif
}

inline Parser FederationParserFor(ClientContext& context) {
#if defined(FEDERATION_DUCKDB_PARSER_CONTEXT)
  return Parser(context);
#else
  return Parser(context.GetParserOptions());
#endif
}

static constexpr idx_t FEDERATION_TYPE_SPELLING_DEPTH = 64;

inline LogicalType FederationBindTypeSpelling(ClientContext& context, const string& spelled) {
#if defined(FEDERATION_DUCKDB_PARSER_OPTIONS_BUILTIN)
  (void)context;
  auto options = ParserOptions::Builtin();
#else
  auto options = context.GetParserOptions();
#endif
#if defined(FEDERATION_DUCKDB_HEAP_BASED_PARSER)
  options.heap_based_parser = true;
#endif
  options.max_expression_depth = FEDERATION_TYPE_SPELLING_DEPTH;
  const string column = "dummy " + spelled;
#if defined(FEDERATION_DUCKDB_STATIC_PARSE_COLUMN_LIST)
  auto columns = Parser::ParseColumnList(column, options);
#else
  auto columns = Parser(options).ParseColumnList(column);
#endif
  if (columns.LogicalColumnCount() != 1) {
    throw InvalidInputException("'%s' describes more than one column", spelled);
  }
  return UnboundType::TryDefaultBind(columns.GetColumn(LogicalIndex(0)).Type());
}

inline unique_ptr<SelectStatement> FederationParseSelect(const string& sql) {
#if defined(FEDERATION_DUCKDB_PARSESELECT_TAKES_PARSER)
  auto parser = FederationBuiltinParser();
  return CreateViewInfo::ParseSelect(parser, sql);
#else
  return CreateViewInfo::ParseSelect(sql);
#endif
}

inline const string& FederationOpenerInfoPath(const FileOpenerInfo& info) {
#if defined(FEDERATION_DUCKDB_FILE_OPENER_INFO_FILE)
  return info.file.path;
#else
  return info.file_path;
#endif
}
}  // namespace duckdb
