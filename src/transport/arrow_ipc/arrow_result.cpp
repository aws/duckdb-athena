// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "transport/arrow_ipc/arrow_result.hpp"

#include <algorithm>
#include <numeric>

#include "diagnostics/failure.hpp"
#include "diagnostics/log.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/catalog/catalog_transaction.hpp"
#include "duckdb/common/arrow/arrow_converter.hpp"
#include "duckdb/common/arrow/arrow_type_extension.hpp"
#include "duckdb/common/arrow/arrow_wrapper.hpp"
#include "duckdb/common/arrow/schema_metadata.hpp"
#include "duckdb/common/exception/conversion_exception.hpp"
#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/sql_identifier.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/main/config.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "engine/catalog.hpp"
#include "engine/register.hpp"
#include "engine/scan.hpp"
#include "engine/type_recovery.hpp"
#include "nanoarrow/nanoarrow.h"
#include "settings/settings.hpp"
#include "source/type_registry.hpp"
#include "transport/arrow_ipc/arrow_type_recovery.hpp"
#include "transport/arrow_ipc/fragment_stream.hpp"
#include "transport/arrow_ipc/ipc_pipeline.hpp"
#include "transport/arrow_ipc/schema_cache_key.hpp"
#include "transport/arrow_ipc/schema_compare.hpp"
#include "transport/arrow_ipc/stream_result.hpp"
#include "transport/chunk_queue.hpp"
#include "transport/http_stream.hpp"

namespace duckdb {

namespace {

constexpr const char* SCHEMA_COPY_OUT_OF_MEMORY = "out of memory copying the arrived Arrow schema";

constexpr const char* SCHEMA_CACHE_OUT_OF_MEMORY = "out of memory caching an Arrow schema";

constexpr idx_t MAX_DECODE_THREADS = 64;

constexpr idx_t MIN_BUDGET_BYTES = 64ULL * 1024;

class HandleRegistry {
 public:
  static HandleRegistry& Get() {
    static HandleRegistry registry;
    return registry;
  }

  idx_t Add(FederationStreamResult* result) {
    lock_guard<mutex> guard(lock_);
    const idx_t handle = ++next_handle_;
    live_[handle] = Entry{result};
    return handle;
  }

  void Remove(idx_t handle) {
    lock_guard<mutex> guard(lock_);
    live_.erase(handle);
  }

  FederationStreamResult* Lookup(idx_t handle) {
    lock_guard<mutex> guard(lock_);
    auto entry = live_.find(handle);
    return entry == live_.end() ? nullptr : entry->second.result;
  }

  void SetRowEstimate(idx_t handle, idx_t rows) {
    lock_guard<mutex> guard(lock_);
    auto entry = live_.find(handle);
    if (entry != live_.end()) {
      entry->second.estimated_rows = rows;
    }
  }

  optional_idx RowEstimate(idx_t handle) {
    lock_guard<mutex> guard(lock_);
    auto entry = live_.find(handle);
    if (entry == live_.end()) {
      return optional_idx();
    }
    return entry->second.estimated_rows;
  }

 private:
  struct Entry {
    FederationStreamResult* result;
    optional_idx estimated_rows;
  };

  mutex lock_;
  idx_t next_handle_ = 0;
  unordered_map<idx_t, Entry> live_;
};

vector<string> TopLevelNames(const ArrowSchema& schema) {
  vector<string> names;
  const auto n = NumericCast<idx_t>(schema.n_children);
  names.reserve(n);
  for (idx_t i = 0; i < n; i++) {
    const auto* child = schema.children ? schema.children[i] : nullptr;
    names.emplace_back(child && child->name ? child->name : "");
  }
  return names;
}

FederationStreamResult& LookupResult(uintptr_t handle) {
  auto* result = HandleRegistry::Get().Lookup(NumericCast<idx_t>(handle));
  if (!result) {
    throw FederationError<InvalidInputException>(
        FederationOperation::SCAN,
        "the pushed fragment behind this scan was released when the query that planned it ended. Plan the "
        "query again before executing it.");
  }
  return *result;
}

string WholeReadNote(const FederationStreamResult& result, const FederationScanNarrowing* narrowing, bool certain,
                     bool at_open) {
  return FederationWholeReadNote(result.TableFrom(), HandleRegistry::Get().RowEstimate(result.Handle()), certain,
                                 FederationScanWholeReason(narrowing, at_open));
}

}

static void RecoverTypesOrRelease(ArrowSchema& schema, const case_insensitive_map_t<LogicalType>& declared) {
  try {
    RecoverUntaggedColumnTypes(schema, declared);
  } catch (...) {
    schema.release(&schema);
    throw;
  }
}

static vector<pair<string, string>> ColumnsFromSchema(ArrowSchema& schema) {
  vector<pair<string, string>> columns;
  if (schema.n_children > 0 && schema.children) {
    columns.reserve(NumericCast<idx_t>(schema.n_children));
    for (int64_t i = 0; i < schema.n_children; i++) {
      const auto* child = schema.children[i];
      string name = child && child->name ? string(child->name) : string();
      string marker;
      if (child && child->metadata) {
        ArrowStringView key = ArrowCharView("ARROW:extension:name");
        ArrowStringView value = ArrowCharView(nullptr);
        if (ArrowMetadataGetValue(child->metadata, key, &value) == NANOARROW_OK && value.data) {
          marker.assign(value.data, NumericCast<idx_t>(value.size_bytes));
          if (marker.empty()) {
            marker = "arrow.extension";
          }
        }
      }
      columns.emplace_back(std::move(name), std::move(marker));
    }
  }
  if (schema.release) {
    schema.release(&schema);
  }
  return columns;
}

namespace {

struct StreamGuardPrivate {
  ArrowArrayStream inner;
  FederationHttpStream* http;
  string error;
};

int StreamGuardGetSchema(ArrowArrayStream* stream, ArrowSchema* out) {
  auto* priv = static_cast<StreamGuardPrivate*>(stream->private_data);
  const int code = priv->inner.get_schema(&priv->inner, out);
  if (code != NANOARROW_OK) {
    priv->http->RethrowInterrupt();
  }
  return code;
}

int StreamGuardFail(StreamGuardPrivate& priv, const std::exception& ex) {
  priv.http->RethrowInterrupt();
  FederationRethrowFatal(ex);
  priv.error = UnwrapSerializedException(ex.what());
  return EIO;
}

int StreamGuardGetNext(ArrowArrayStream* stream, ArrowArray* out) {
  auto* priv = static_cast<StreamGuardPrivate*>(stream->private_data);
  int code;
  try {
    code = priv->inner.get_next(&priv->inner, out);
  } catch (std::exception& ex) {
    return StreamGuardFail(*priv, ex);
  }
  if (code != NANOARROW_OK) {
    priv->http->RethrowInterrupt();
    return code;
  }
  if (out->release) {
    return NANOARROW_OK;
  }
  try {
    priv->http->VerifyComplete();
  } catch (std::exception& ex) {
    return StreamGuardFail(*priv, ex);
  }
  return NANOARROW_OK;
}

const char* StreamGuardGetLastError(ArrowArrayStream* stream) {
  auto* priv = static_cast<StreamGuardPrivate*>(stream->private_data);
  if (!priv->error.empty()) {
    return priv->error.c_str();
  }
  return priv->inner.get_last_error(&priv->inner);
}

void StreamGuardRelease(ArrowArrayStream* stream) {
  auto* priv = static_cast<StreamGuardPrivate*>(stream->private_data);
  if (priv->inner.release) {
    priv->inner.release(&priv->inner);
  }
  delete priv;
  stream->private_data = nullptr;
  stream->release = nullptr;
}

}

void FederationWrapWithCompletenessGuard(ArrowArrayStream& inner, FederationHttpStream& http, ArrowArrayStream& out) {
  auto* priv = new StreamGuardPrivate{};
  priv->inner = inner;
  priv->http = &http;
  inner.release = nullptr;
  out.private_data = priv;
  out.get_schema = &StreamGuardGetSchema;
  out.get_next = &StreamGuardGetNext;
  out.get_last_error = &StreamGuardGetLastError;
  out.release = &StreamGuardRelease;
}

string FederationSelectColumns(const FederationTableRead& read, const vector<string>& names) {
  vector<string> items;
  for (const auto& name : names) {
    const auto quoted = SQLIdentifier::ToString(name);
    items.push_back(read.text_columns.count(name) ? "CAST(" + quoted + " AS VARCHAR) AS " + quoted : quoted);
  }
  return "SELECT " + StringUtil::Join(items, ", ") + " FROM " + read.from;
}

string FederationSelectWhole(const FederationTableRead& read, const vector<string>& all_names) {
  return read.text_columns.empty() ? "SELECT * FROM " + read.from : FederationSelectColumns(read, all_names);
}

FederationStreamResult::FederationStreamResult(ClientContext& context, string endpoint, string sql,
                                               idx_t queue_max_bytes, string transaction_id,
                                               string identity_fingerprint)
    : context_(&context),
      sql_(std::move(sql)),
      queue_max_bytes_(queue_max_bytes),
      endpoint_(std::move(endpoint)),
      transaction_id_(std::move(transaction_id)),
      identity_fingerprint_(std::move(identity_fingerprint)) {
  handle_ = HandleRegistry::Get().Add(this);
}

FederationStreamResult::~FederationStreamResult() {
  if (handle_) {
    HandleRegistry::Get().Remove(handle_);
  }
  if (arrived_.release) {
    ArrowSchemaRelease(&arrived_);
  }
}

void FederationStreamResult::SetTableRead(FederationTableRead read) {
  table_read_ = make_uniq<FederationTableRead>(std::move(read));
}

idx_t FederationStreamResult::PlannedColumnCountLocked() {
  if (HasDeclaredSchema()) {
    return planned_names_.size();
  }
  EnsureArrivedLocked();
  return NumericCast<idx_t>(arrived_.n_children);
}

FederationScanRead FederationStreamResult::ProjectedRead(const ArrowProjectedColumns& projection) {
  vector<pair<idx_t, idx_t>> positions(projection.filter_to_col.begin(), projection.filter_to_col.end());
  std::sort(positions.begin(), positions.end());
  if (positions.empty()) {
    throw FederationError<InvalidInputException>(FederationOperation::SCAN,
                                                 "a table read was opened for a plan that asks it for no column");
  }
  bool identity;
  {
    lock_guard<mutex> guard(schema_lock_);
    identity = positions.size() == PlannedColumnCountLocked();
  }
  FederationScanRead read;
  vector<string> names;
  for (idx_t i = 0; i < positions.size(); i++) {
    identity = identity && positions[i].second == i;
    names.push_back(projection.columns[i]);
    read.wire.push_back(positions[i].second);
  }
  read.head = identity ? FederationSelectWhole(*table_read_, names) : FederationSelectColumns(*table_read_, names);
  if (identity) {
    read.wire.clear();
  }
  return read;
}

static const string WHERE_SEPARATOR = " WHERE ";
static const string AND_SEPARATOR = " AND ";

vector<bool> FederationBudgetConjuncts(ClientContext& context, idx_t head_size, const vector<string>& conjuncts,
                                       idx_t limit, bool log) {
  vector<idx_t> by_size(conjuncts.size());
  std::iota(by_size.begin(), by_size.end(), 0);
  std::stable_sort(by_size.begin(), by_size.end(),
                   [&](idx_t a, idx_t b) { return conjuncts[a].size() < conjuncts[b].size(); });
  vector<bool> admitted(conjuncts.size(), false);
  idx_t used = head_size + WHERE_SEPARATOR.size();
  idx_t kept = 0;
  for (const auto i : by_size) {
    const idx_t cost = conjuncts[i].size() + (kept ? AND_SEPARATOR.size() : 0);
    if (limit == 0 || used + cost <= limit) {
      admitted[i] = true;
      used += cost;
      kept++;
    } else if (log) {
      FEDERATION_LOG(context,
                     FederationMessage(
                         FederationOperation::QUERY,
                         "pushdown declined on a table read by the statement size limit: %llu bytes would exceed %llu"),
                     static_cast<unsigned long long>(used + cost), static_cast<unsigned long long>(limit));
    }
  }
  return admitted;
}

string FederationBudgetedWhere(ClientContext& context, idx_t limit, const string& head,
                               const vector<string>& conjuncts) {
  const auto admitted = FederationBudgetConjuncts(context, head.size(), conjuncts, limit, true);
  vector<string> where;
  for (idx_t i = 0; i < conjuncts.size(); i++) {
    if (admitted[i]) {
      where.push_back(conjuncts[i]);
    }
  }
  return where.empty() ? string() : WHERE_SEPARATOR + StringUtil::Join(where, AND_SEPARATOR);
}

FederationScanRead FederationStreamResult::RenderRead(const ArrowProjectedColumns& projection,
                                                      const vector<string>& conjuncts) {
  auto read = ProjectedRead(projection);
  read.sql = read.head + FederationBudgetedWhere(*context_, StatementByteLimit(), read.head, conjuncts);
  return read;
}

unique_ptr<ArrowSchemaWrapper> FederationStreamResult::ExpectedArrivalLocked(const vector<idx_t>& wire) {
  EnsureArrivedLocked();
  constexpr const char* OUT_OF_MEMORY = "out of memory narrowing the arrived Arrow schema";
  auto expected = make_uniq<ArrowSchemaWrapper>();
  auto& schema = expected->arrow_schema;
  if (wire.empty()) {
    FederationDeepCopySchema(arrived_, schema, OUT_OF_MEMORY);
    return expected;
  }
  for (const auto index : wire) {
    if (index >= NumericCast<idx_t>(arrived_.n_children)) {
      throw FederationError<IOException>(
          FederationOperation::RESULT,
          "the plan asks this table read for column %llu, but the schema Athena described has %llu. If "
          "the table changed since the catalog read it, %s",
          static_cast<unsigned long long>(index), static_cast<unsigned long long>(arrived_.n_children),
          FEDERATION_CLEAR_CACHE_REMEDY);
    }
  }
  ArrowSchemaInit(&schema);
  if (ArrowSchemaSetType(&schema, NANOARROW_TYPE_STRUCT) != NANOARROW_OK ||
      ArrowSchemaAllocateChildren(&schema, NumericCast<int64_t>(wire.size())) != NANOARROW_OK) {
    throw FederationError<IOException>(FederationOperation::RESULT, OUT_OF_MEMORY);
  }
  for (idx_t j = 0; j < wire.size(); j++) {
    FederationDeepCopySchema(*arrived_.children[wire[j]], *schema.children[j], OUT_OF_MEMORY);
  }
  return expected;
}

idx_t FederationStreamResult::DecodeThreads() {
  return FederationBoundedUIntSetting(context_, FederationSettingName::DECODE_THREADS,
                                      FederationIpcPipeline::DEFAULT_DECODE_THREADS, MAX_DECODE_THREADS);
}

idx_t FederationStreamResult::DecodeBudgetBytes() {
  const auto asked = FederationUIntSetting(context_, FederationSettingName::STREAM_BUFFER_BYTES,
                                           FederationIpcPipeline::DEFAULT_BUDGET_BYTES);
  return MaxValue<idx_t>(asked, MIN_BUDGET_BYTES);
}

string FederationStreamResult::CacheKey() const {
  return FederationSchemaCacheKey(endpoint_, identity_fingerprint_, transaction_id_, sql_);
}

void FederationStreamResult::EnsureArrivedLocked() {
  if (!arrived_ready_) {
    auto& held = FederationArrowResults::Of(*context_);
    const auto key = CacheKey();
    held.SetSchemaCacheEntries(FederationUIntSetting(context_, FederationSettingName::SCHEMA_CACHE_ENTRIES,
                                                     FederationArrowResults::DEFAULT_SCHEMA_CACHE_ENTRIES));
    if (held.TryGetSchema(key, arrived_, &cached_registry_spelled_)) {
      arrived_ready_ = true;
      schema_from_cache_ = true;
    } else {
      DiscoverResultSchemaLocked(held, key);
    }
  }
}

const case_insensitive_map_t<LogicalType>& FederationStreamResult::TypedLocked() {
  EnsureArrivedLocked();
  if (!typed_ready_) {
    try {
      typed_ = DeclaredWithSourceTypeDetails(*context_, arrived_, declared_);
    } catch (...) {
      FederationArrowResults::Of(*context_).ForgetSchema(CacheKey());
      throw;
    }
    typed_ready_ = true;
  }
  return typed_;
}

void FederationStreamResult::DiscoverResultSchemaLocked(FederationArrowResults& held, const string& key) {
  auto stream = OpenFragmentStream(true, sql_);
  FederationDeepCopySchema(stream->Schema(), arrived_, SCHEMA_COPY_OUT_OF_MEMORY);
  arrived_ready_ = true;
  held.PublishSchema(key, arrived_, std::move(stream));
  held.CheckArrivedNames(key, sql_, TopLevelNames(arrived_));
}

void FederationStreamResult::CopyArrivedSchema(ArrowSchema& out) {
  lock_guard<mutex> guard(schema_lock_);
  CopyArrivedLocked(out);
}

void FederationStreamResult::CopyArrivedLocked(ArrowSchema& out) {
  EnsureArrivedLocked();
  FederationDeepCopySchema(arrived_, out, SCHEMA_COPY_OUT_OF_MEMORY);
}

const char* FederationStreamResult::ForgetStaleCacheEntryLocked() {
  if (!schema_from_cache_) {
    return "";
  }
  FederationArrowResults::Of(*context_).ForgetSchema(CacheKey());
  return " The cached schema has been dropped. Run the query again.";
}

void FederationStreamResult::VerifyArrivalTypeDetails(const ArrowSchema& got) {
  lock_guard<mutex> guard(schema_lock_);
  DeclaredWithSourceTypeDetails(*context_, got, declared_);
}

namespace {

std::vector<std::vector<FederationArrowField>> WithoutSpellings(
    std::vector<std::vector<FederationArrowField>> columns) {
  for (auto& column : columns) {
    for (auto& node : column) {
      node.type_details.clear();
    }
  }
  return columns;
}

}

void FederationStreamResult::VerifyArrivedNames(const ArrowSchema& got, const string& request_sql) {
  FederationArrowResults::Of(*context_).CheckArrivedNames(CacheKey(), request_sql, TopLevelNames(got));
}

void FederationStreamResult::VerifyCachedSchemaAgainstArrival(const ArrowSchema& got, const vector<idx_t>& wire) {
  lock_guard<mutex> guard(schema_lock_);
  EnsureArrivedLocked();
  if (!schema_from_cache_) {
    return;
  }
  std::string reason;
  const auto expected = ExpectedArrivalLocked(wire);
  const auto cached = cached_registry_spelled_ ? WithoutSpellings(FlattenTopLevelColumns(expected->arrow_schema))
                                               : FlattenTopLevelColumns(expected->arrow_schema);
  if (FederationCachedSchemaStillMatches(cached, FlattenTopLevelColumns(got), TopLevelNames(got), reason)) {
    return;
  }
  throw FederationError<IOException>(FederationOperation::RESULT,
                                     "the fragment's result schema changed since it was cached: %s.%s", reason,
                                     ForgetStaleCacheEntryLocked());
}

void FederationStreamResult::GetSchema(ArrowArrayStream* factory, ArrowSchema& schema) {
  auto& result = LookupResult(reinterpret_cast<uintptr_t>(factory));
  lock_guard<mutex> guard(result.schema_lock_);
  if (result.HasDeclaredSchema()) {
    auto properties = result.context_->GetClientProperties();
    properties.arrow_lossless_conversion = true;
    ArrowConverter::ToArrowSchema(&schema, result.planned_types_, result.planned_names_, properties);
    return;
  }
  const auto& typed = result.TypedLocked();
  result.CopyArrivedLocked(schema);
  RecoverTypesOrRelease(schema, typed);
}

void FederationStreamResult::SetDeclaredTypes(case_insensitive_map_t<LogicalType> declared) {
  lock_guard<mutex> guard(schema_lock_);
  declared_ = std::move(declared);
  typed_ready_ = false;
}

namespace {

bool HasKnownNestedArrowType(const LogicalType& type);

bool HasKnownArrowType(const LogicalType& type) {
  if (!type.GetAlias().empty()) {
    return false;
  }
  switch (type.id()) {
    case LogicalTypeId::LIST:
      return HasKnownNestedArrowType(ListType::GetChildType(type));
    case LogicalTypeId::STRUCT:
      for (const auto& child : StructType::GetChildTypes(type)) {
        if (!HasKnownNestedArrowType(child.second)) {
          return false;
        }
      }
      return true;
    case LogicalTypeId::MAP:
      return HasKnownNestedArrowType(MapType::KeyType(type)) && HasKnownNestedArrowType(MapType::ValueType(type));
    default:
      return AthenaDecisionsOf(type.id()).known_arrow_type;
  }
}

bool HasKnownNestedArrowType(const LogicalType& type) {
  return type.id() != LogicalTypeId::TIMESTAMP && HasKnownArrowType(type);
}

}

bool FederationStreamResult::TrySetDeclaredSchema(const vector<string>& names, const vector<LogicalType>& types,
                                                  vector<FederationPlannedOrigin> origins, vector<bool> fixed_names) {
  if (!SupportsDeclaredSchema() || types.empty() || names.size() != types.size() ||
      (!fixed_names.empty() && fixed_names.size() != types.size())) {
    return false;
  }
  for (idx_t i = 0; i < types.size(); i++) {
    if (names[i].empty() || !HasKnownArrowType(types[i])) {
      return false;
    }
  }
  planned_names_ = names;
  planned_types_ = types;
  planned_origins_ = std::move(origins);
  planned_fixed_names_ = std::move(fixed_names);
  return true;
}

void FederationStreamResult::ResolveExecutionSchema(ArrowSchema& schema) {
  const auto typed = DeclaredWithSourceTypeDetails(*context_, schema, declared_);
  RecoverTypesOrRelease(schema, typed);
}

const vector<pair<string, string>>& FederationStreamResult::ArrivedColumns() {
  lock_guard<mutex> guard(names_lock_);
  if (!names_cached_) {
    ArrowSchema schema;
    GetSchema(reinterpret_cast<ArrowArrayStream*>(handle_), schema);
    arrived_columns_ = ColumnsFromSchema(schema);
    names_cached_ = true;
  }
  return arrived_columns_;
}

unique_ptr<ArrowArrayStreamWrapper> FederationProduceRead(uintptr_t handle, const FederationScanNarrowing& narrowing,
                                                          ArrowStreamParameters& parameters) {
  return FederationStreamResult::ProduceRead(handle, &narrowing, parameters);
}

unique_ptr<ArrowArrayStreamWrapper> FederationStreamResult::Produce(uintptr_t handle,
                                                                    ArrowStreamParameters& parameters) {
  return ProduceRead(handle, nullptr, parameters);
}

unique_ptr<ArrowArrayStreamWrapper> FederationStreamResult::ProduceRead(uintptr_t handle,
                                                                        const FederationScanNarrowing* narrowing,
                                                                        ArrowStreamParameters& parameters) {
  auto& result = LookupResult(handle);
  const auto read = result.ReadFor(narrowing, parameters);
  auto& held = FederationArrowResults::Of(*result.context_);
  bool opened_here = true;
  auto fragment = result.StreamFor(held, read.sql, opened_here);
  if (result.OpenedByTableScan() && read.sql == read.head) {
    FEDERATION_LOG_INFO(*result.context_, FederationMessage(FederationOperation::SCAN, "%s"),
                        WholeReadNote(result, narrowing, true, true));
  }
  auto* raw = fragment.get();
  held.Retain(std::move(fragment));

  ArrowArrayStream decoded;
  try {
    raw->Adopt(decoded);
  } catch (std::exception&) {
    raw->Http().RethrowInterrupt();
    throw;
  }
  try {
    if (!result.HasDeclaredSchema()) {
      const auto& arrived = raw->Schema();
      result.VerifyArrival(arrived, read);
      if (opened_here) {
        result.VerifyArrivalTypeDetails(arrived);
      }
    }
  } catch (...) {
    if (decoded.release) {
      decoded.release(&decoded);
    }
    throw;
  }

  auto wrapper = make_uniq<ArrowArrayStreamWrapper>();
  FederationWrapWithCompletenessGuard(decoded, raw->Http(), wrapper->arrow_array_stream);
  return wrapper;
}

unique_ptr<FederationFragmentStream> FederationStreamResult::StreamFor(FederationArrowResults& held, const string& sql,
                                                                       bool& opened_here) {
  if (!rereads_) {
    auto taken = table_read_ ? nullptr : held.TakeStream(CacheKey());
    opened_here = !taken;
    return taken ? std::move(taken) : OpenFragmentStream(false, sql);
  }
  if (auto reopen = AwaitOrClaimReopen()) {
    opened_here = true;
    auto request = reopen();
    FEDERATION_LOG(
        *context_,
        FederationMessage(FederationOperation::QUERY, "a further scan of one athena_query call reads %s again"),
        request.label);
    return make_uniq<FederationFragmentStream>(*context_, std::move(request), queue_max_bytes_, DecodeThreads(),
                                               DecodeBudgetBytes(), false);
  }
  unique_ptr<FederationFragmentStream> stream;
  try {
    stream = held.TakeStream(CacheKey());
    opened_here = !stream;
    if (!stream) {
      stream = OpenFragmentStream(false, sql);
    }
    PublishReopen(stream->Reopen());
  } catch (...) {
    PublishReopen(nullptr);
    throw;
  }
  return stream;
}

std::function<FederationSignedGetRequest()> FederationStreamResult::AwaitOrClaimReopen() {
  unique_lock<mutex> guard(reopen_lock_);
  while (opening_) {
    FederationThrowIfInterrupted(context_);
    reopen_ready_.wait_for(guard, REOPEN_WAIT_SLICE);
  }
  if (!reopen_) {
    opening_ = true;
  }
  return reopen_;
}

void FederationStreamResult::PublishReopen(std::function<FederationSignedGetRequest()> reopen) {
  {
    lock_guard<mutex> guard(reopen_lock_);
    reopen_ = std::move(reopen);
    opening_ = false;
  }
  reopen_ready_.notify_all();
}

FederationScanRead FederationStreamResult::ReadFor(const FederationScanNarrowing* narrowing,
                                                   ArrowStreamParameters& parameters) {
  if (table_read_ && narrowing && narrowing->narrows) {
    return RenderRead(parameters.projected_columns, narrowing->conjuncts);
  }
  FederationScanRead read;
  read.head = sql_;
  read.sql = sql_;
  return read;
}

void FederationStreamResult::VerifyArrival(const ArrowSchema& got, const FederationScanRead& read) {
  VerifyArrivedNames(got, read.head);
  VerifyCachedSchemaAgainstArrival(got, read.wire);
  VerifyBoundSchemaAgainstArrival(got, read.wire);
}

const string& FederationArrowResults::StateKey() { return FedNames().results_state_key; }

FederationArrowResults& FederationArrowResults::Of(ClientContext& context) {
  return *context.registered_state->GetOrCreate<FederationArrowResults>(StateKey());
}

FederationStreamResult* FederationArrowResults::AddStream(unique_ptr<FederationStreamResult> result) {
  lock_guard<mutex> guard(lock_);
  auto* raw = result.get();
  streams_.push_back(std::move(result));
  return raw;
}

RebindQueryInfo FederationArrowResults::OnRebindPreparedStatement(ClientContext&, BindPreparedStatementCallbackInfo&,
                                                                  RebindQueryInfo) {
  return RebindQueryInfo::ATTEMPT_TO_REBIND;
}

struct FederationArrowResults::KnownFragment {
  ArrowSchema schema{};
  bool registry_spelled = false;
  unique_ptr<FederationFragmentStream> stream;
  bool forgotten = false;
  idx_t stamp = 0;
  string arrival_sql;
  vector<string> arrival_names;

  ~KnownFragment() {
    stream.reset();
    if (schema.release) {
      ArrowSchemaRelease(&schema);
    }
  }
};

FederationArrowResults::FederationArrowResults() = default;

FederationArrowResults::~FederationArrowResults() = default;

bool FederationArrowResults::TryGetSchema(const string& key, ArrowSchema& out, bool* registry_spelled) {
  lock_guard<mutex> guard(lock_);
  auto entry = known_.find(key);
  if (entry == known_.end() || entry->second->forgotten || !entry->second->schema.release) {
    return false;
  }
  entry->second->stamp = ++cache_clock_;
  FederationDeepCopySchema(entry->second->schema, out, "out of memory copying a cached Arrow schema");
  if (registry_spelled) {
    *registry_spelled = entry->second->registry_spelled;
  }
  return true;
}

void FederationArrowResults::PublishSchema(const string& key, const ArrowSchema& schema,
                                           unique_ptr<FederationFragmentStream> stream, bool registry_spelled) {
  auto entry = make_uniq<KnownFragment>();
  FederationDeepCopySchema(schema, entry->schema, SCHEMA_CACHE_OUT_OF_MEMORY);
  entry->registry_spelled = registry_spelled;
  entry->stream = std::move(stream);
  lock_guard<mutex> guard(lock_);
  entry->stamp = ++cache_clock_;
  known_[key] = std::move(entry);
  EvictLocked(key);
}

void FederationArrowResults::RefreshSchema(const string& key, const ArrowSchema& schema) {
  lock_guard<mutex> guard(lock_);
  auto entry = known_.find(key);
  if (entry == known_.end()) {
    return;
  }
  ArrowSchema copy;
  FederationDeepCopySchema(schema, copy, SCHEMA_CACHE_OUT_OF_MEMORY);
  if (entry->second->schema.release) {
    ArrowSchemaRelease(&entry->second->schema);
  }
  entry->second->schema = copy;
  entry->second->registry_spelled = false;
  entry->second->stamp = ++cache_clock_;
}

void FederationArrowResults::SetSchemaCacheEntries(idx_t max_entries) {
  lock_guard<mutex> guard(lock_);
  cache_max_entries_ = max_entries;
}

void FederationArrowResults::ClearSchemaCache() {
  lock_guard<mutex> guard(lock_);
  ForgetLocked([](const string&) { return true; });
}

void FederationArrowResults::ClearSchemaCacheForEndpoint(const string& endpoint) {
  const auto prefix = endpoint + "\n";
  lock_guard<mutex> guard(lock_);
  ForgetLocked([&](const string& key) { return key.compare(0, prefix.size(), prefix) == 0; });
}

void FederationArrowResults::ForgetLocked(const std::function<bool(const string&)>& matches) {
  for (auto it = known_.begin(); it != known_.end();) {
    if (!matches(it->first)) {
      ++it;
    } else if (it->second->stream) {
      it->second->forgotten = true;
      ++it;
    } else {
      it = known_.erase(it);
    }
  }
}

void FederationArrowResults::ForgetSchema(const string& key) {
  lock_guard<mutex> guard(lock_);
  known_.erase(key);
}

void FederationArrowResults::EvictLocked(const string& keep) {
  if (cache_max_entries_ == 0) {
    return;
  }
  while (known_.size() > cache_max_entries_) {
    auto victim = known_.end();
    for (auto it = known_.begin(); it != known_.end(); ++it) {
      if (it->second->stream || it->first == keep) {
        continue;
      }
      if (victim == known_.end() || it->second->stamp < victim->second->stamp) {
        victim = it;
      }
    }
    if (victim == known_.end()) {
      return;
    }
    known_.erase(victim);
  }
}

void FederationArrowResults::CheckArrivedNames(const string& key, const string& request_sql,
                                               const vector<string>& names) {
  string mismatch;
  {
    lock_guard<mutex> guard(lock_);
    auto entry = known_.find(key);
    if (entry == known_.end()) {
      return;
    }
    auto& fragment = *entry->second;
    fragment.stamp = ++cache_clock_;
    if (fragment.arrival_sql != request_sql) {
      fragment.arrival_sql = request_sql;
      fragment.arrival_names = names;
      return;
    }
    if (fragment.arrival_names == names) {
      return;
    }
    if (fragment.arrival_names.size() != names.size()) {
      mismatch =
          StringUtil::Format("Athena now returns %llu columns where the last read of the same request returned %llu.",
                             static_cast<unsigned long long>(names.size()),
                             static_cast<unsigned long long>(fragment.arrival_names.size()));
    } else {
      for (idx_t i = 0; i < names.size(); i++) {
        if (names[i] != fragment.arrival_names[i]) {
          mismatch = StringUtil::Format(
              "Column %llu now arrives as '%s' where the last read of the same "
              "request returned '%s'.",
              static_cast<unsigned long long>(i), names[i], fragment.arrival_names[i]);
          break;
        }
      }
    }
    known_.erase(entry);
  }
  throw FederationError<IOException>(
      FederationOperation::RESULT,
      "the columns Athena returns changed since this query was planned: %s Run the query again.", mismatch);
}

unique_ptr<FederationFragmentStream> FederationArrowResults::TakeStream(const string& key) {
  lock_guard<mutex> guard(lock_);
  auto entry = known_.find(key);
  if (entry == known_.end()) {
    return nullptr;
  }
  return std::move(entry->second->stream);
}

void FederationArrowResults::Retain(unique_ptr<FederationFragmentStream> stream) {
  lock_guard<mutex> guard(lock_);
  retained_.push_back(std::move(stream));
}

void FederationArrowResults::QueryEnd() {
  lock_guard<mutex> guard(lock_);
  retained_.clear();
  for (auto it = known_.begin(); it != known_.end();) {
    it->second->stream.reset();
    it = it->second->forgotten ? known_.erase(it) : std::next(it);
  }
  if (cache_max_entries_ == 0) {
    known_.clear();
  } else {
    EvictLocked("");
  }
  streams_.clear();
}

void SetFederationScanRowEstimate(idx_t handle, idx_t rows) { HandleRegistry::Get().SetRowEstimate(handle, rows); }

optional_ptr<TableCatalogEntry> FederationTableScanTable(optional_ptr<const FunctionData> bind_data) {
  auto* table_scan = dynamic_cast<const FederationTableScanFunctionData*>(bind_data.get());
  if (!table_scan) {
    return nullptr;
  }
  return &table_scan->table.get();
}

#if defined(FEDERATION_DUCKDB_TABLE_ENTRY_HOOK)
void FederationSetTableScanHook(TableFunction& function) { function.get_table_entry = FederationTableScanTable; }
#else
static BindInfo FederationTableScanGetBindInfo(const optional_ptr<FunctionData> bind_data) {
  auto table = FederationTableScanTable(bind_data.get());
  return table ? BindInfo(*table) : BindInfo(ScanType::EXTERNAL);
}

void FederationSetTableScanHook(TableFunction& function) { function.get_bind_info = FederationTableScanGetBindInfo; }
#endif

InsertionOrderPreservingMap<string> FederationArrowScanToString(TableFunctionToStringInput& input) {
  InsertionOrderPreservingMap<string> result;
  result["Function"] = StringUtil::Upper(FedNames().arrow_scan);
  auto* scan = dynamic_cast<const ArrowScanFunctionData*>(input.bind_data.get());
  if (!scan) {
    return result;
  }
  auto* held = HandleRegistry::Get().Lookup(NumericCast<idx_t>(FederationArrowScanHandle(*scan)));
  const auto* narrowing = FederationArrowScanNarrowingOf(*scan);
  const bool narrows = narrowing && narrowing->narrows;
  if (!held || !held->OpenedByTableScan() ||
      (narrows && !narrowing->conjuncts.empty() && !narrowing->conjuncts_may_not_fit)) {
    return result;
  }
  const bool certain = !narrows || (narrowing->filters_decided && narrowing->conjuncts.empty());
  result["Athena scan"] = WholeReadNote(*held, narrowing, certain, false);
  return result;
}

unique_ptr<NodeStatistics> FederationArrowScanCardinality(ClientContext& context, const FunctionData* bind_data) {
  if (!bind_data) {
    return make_uniq<NodeStatistics>();
  }
  const auto& arrow_data = bind_data->Cast<ArrowScanFunctionData>();
  const auto estimate = HandleRegistry::Get().RowEstimate(NumericCast<idx_t>(FederationArrowScanHandle(arrow_data)));
  if (!estimate.IsValid()) {
    return make_uniq<NodeStatistics>();
  }
  return make_uniq<NodeStatistics>(estimate.GetIndex());
}

void FederationArrowScanSerialize(Serializer& serializer, const optional_ptr<FunctionData> bind_data,
                                  const FederationBoundTableFunction&) {
  if (!bind_data) {
    throw FederationError<InternalException>(FederationOperation::SCAN,
                                             "a remote scan cannot be serialized without its bind data");
  }
  auto& data = bind_data->Cast<ArrowScanFunctionData>();
  serializer.WriteProperty(100, "handle", NumericCast<uint64_t>(FederationArrowScanHandle(data)));
}

unique_ptr<FunctionData> FederationArrowScanDeserialize(Deserializer& deserializer, FederationBoundTableFunction&) {
  const auto handle = deserializer.ReadProperty<uint64_t>(100, "handle");
  auto& context = deserializer.Get<ClientContext&>();

  auto data = make_uniq<FederationArrowScanData>(&FederationStreamResult::Produce, &FederationStreamResult::GetSchema,
                                                 NumericCast<uintptr_t>(handle));
  FederationStreamResult::GetSchema(reinterpret_cast<ArrowArrayStream*>(NumericCast<uintptr_t>(handle)),
                                    data->schema_root.arrow_schema);
  ArrowTableFunction::PopulateArrowTableSchema(context, data->arrow_table, data->schema_root.arrow_schema);
  data->all_types = data->arrow_table.GetTypes();
  data->projection_pushdown_enabled = false;
  return std::move(data);
}

namespace {

struct FederationExecutingScan : public GlobalTableFunctionState {
  unique_ptr<FederationArrowScanData> data;
  unique_ptr<GlobalTableFunctionState> state;
  vector<idx_t> wire;
  vector<LogicalType> arrived_types;
  vector<string> arrived_names;
  mutex decide_lock;
  atomic<bool> decided{false};
  vector<idx_t> casts;
  vector<bool> adopted;

  idx_t MaxThreads() const override { return state->MaxThreads(); }
};

vector<idx_t> PlannedWire(const ArrowScanFunctionData& planned, const TableFunctionInitInput& input) {
  vector<idx_t> wire;
  const auto* narrowing = FederationArrowScanNarrowingOf(planned);
  if (narrowing && narrowing->narrows) {
    for (const auto column_id : input.column_ids) {
      if (!IsVirtualColumn(column_id)) {
        wire.push_back(column_id);
      }
    }
  } else {
    for (idx_t i = 0; i < planned.all_types.size(); i++) {
      wire.push_back(i);
    }
  }
  return wire;
}

void RefuseUnplannedColumn(const FederationStreamResult& result, idx_t position, const string& arrived_name,
                           const LogicalType& arrived_type, const string& planned_name,
                           const LogicalType& planned_type) {
  const char* fragment_remedy =
      result.OpenedByTableScan() ? ""
                                 : " Otherwise CAST the expression to the planned type or run the statement after SET "
                                   "disabled_optimizers = 'remote_pushdown'.";
  throw FederationError<IOException>(
      FederationOperation::RESULT, "schema column %llu is '%s' %s, but the scan was planned with '%s' %s. %s%s",
      static_cast<unsigned long long>(position), arrived_name, arrived_type.ToString(), planned_name,
      planned_type.ToString(), FEDERATION_CLEAR_CACHE_REMEDY, fragment_remedy);
}

void RefuseUnplannedNames(const FederationStreamResult& result, ArrowScanFunctionData& planned,
                          ArrowScanFunctionData& actual, const vector<idx_t>& wire) {
  if (wire.size() != actual.all_types.size()) {
    throw FederationError<IOException>(FederationOperation::RESULT,
                                       "the result has %llu columns, but the scan was planned with %llu. %s",
                                       static_cast<unsigned long long>(actual.all_types.size()),
                                       static_cast<unsigned long long>(wire.size()), FEDERATION_CLEAR_CACHE_REMEDY);
  }
  const auto& expected_names = planned.arrow_table.GetNames();
  const auto& actual_names = actual.arrow_table.GetNames();
  for (idx_t i = 0; i < wire.size(); i++) {
    if (result.PlannedNameIsFixed(wire[i]) && !StringUtil::CIEquals(expected_names[wire[i]], actual_names[i])) {
      RefuseUnplannedColumn(result, i, actual_names[i], actual.all_types[i], expected_names[wire[i]],
                            planned.all_types[wire[i]]);
    }
  }
}

vector<idx_t> ArrivalsToCast(const FederationStreamResult& result, ArrowScanFunctionData& planned,
                             const FederationExecutingScan& executing, const DataChunk& output) {
  if (output.ColumnCount() != executing.arrived_types.size()) {
    throw FederationError<IOException>(
        FederationOperation::RESULT, "the result has %llu columns, but the scan was planned with %llu. %s",
        static_cast<unsigned long long>(executing.arrived_types.size()),
        static_cast<unsigned long long>(output.ColumnCount()), FEDERATION_CLEAR_CACHE_REMEDY);
  }
  vector<idx_t> casts;
  for (idx_t i = 0; i < output.ColumnCount(); i++) {
    const auto& was = output.data[i].GetType();
    const auto& now = executing.arrived_types[i];
    if (was == now) {
      continue;
    }
    if (!FederationIntegerTypeDiffers(was, now)) {
      RefuseUnplannedColumn(result, i, executing.arrived_names[i], now,
                            planned.arrow_table.GetNames()[executing.wire[i]], was);
    }
    casts.push_back(i);
  }
  return casts;
}

struct EntryAdoption {
  vector<idx_t> widened;
  vector<LogicalType> arrived;
};

vector<bool> AdoptArrivedIntegers(ClientContext& context, const FederationStreamResult& result,
                                  const FederationExecutingScan& executing) {
  const auto& origins = result.PlannedOrigins();
  vector<bool> adopted(executing.arrived_types.size(), false);
  unordered_map<FederationTableCatalogEntry*, EntryAdoption> adoptions;
  for (const auto i : executing.casts) {
    const auto p = executing.wire[i];
    auto origin = p < origins.size() ? origins[p] : FederationPlannedOrigin();
    auto* entry = dynamic_cast<FederationTableCatalogEntry*>(origin.table.get());
    if (!entry) {
      continue;
    }
    auto& adoption = adoptions[entry];
    const auto& columns = entry->GetColumns();
    if (adoption.arrived.empty()) {
      for (const auto& column : columns.Logical()) {
        adoption.arrived.push_back(column.Type());
      }
    }
    if (origin.column >= adoption.arrived.size() ||
        !StringUtil::CIEquals(columns.GetColumn(LogicalIndex(origin.column)).Name().GetIdentifierName(), origin.name)) {
      continue;
    }
    adoption.widened.push_back(origin.column);
    adoption.arrived[origin.column] = executing.arrived_types[i];
    adopted[i] = true;
  }
  for (auto& adoption : adoptions) {
    adoption.first->AdoptArrivedTypes(context, adoption.second.widened, adoption.second.arrived);
  }
  return adopted;
}

void CastArrival(ClientContext& context, const FederationExecutingScan& executing, DataChunk& arrival,
                 DataChunk& output) {
  output.SetChildCardinality(arrival.size());
  idx_t next = 0;
  for (idx_t i = 0; i < output.ColumnCount(); i++) {
    if (next == executing.casts.size() || executing.casts[next] != i) {
      output.data[i].Reference(arrival.data[i]);
      continue;
    }
    next++;
    string why;
    if (!VectorOperations::TryCast(context, arrival.data[i], output.data[i], arrival.size(), &why)) {
      const auto arrived = arrival.data[i].GetType().ToString();
      throw FederationError<ConversionException>(
          FederationOperation::RESULT,
          "column '%s' arrives as %s but the scan was planned with %s, and a value does not fit the "
          "planned type: %s. %s",
          executing.arrived_names[i], arrived, output.data[i].GetType().ToString(), why,
          executing.adopted[i]
              ? StringUtil::Format("The catalog now declares the column as %s; run the query again.", arrived)
              : string(FEDERATION_CLEAR_CACHE_REMEDY));
    }
  }
}

unique_ptr<GlobalTableFunctionState> InitFederationScan(ClientContext& context, TableFunctionInitInput& input) {
  auto& planned = input.bind_data->CastNoConst<ArrowScanFunctionData>();
  auto& result = LookupResult(FederationArrowScanHandle(planned));
  auto executing = make_uniq<FederationExecutingScan>();
  executing->state = ArrowTableFunction::ArrowScanInitGlobal(context, input);
  executing->wire = PlannedWire(planned, input);
  if (!input.projection_ids.empty()) {
    throw FederationError<NotImplementedException>(FederationOperation::SCAN,
                                                   "a remote scan does not prune filter columns");
  }
  executing->data = make_uniq<FederationArrowScanData>(&FederationStreamResult::Produce,
                                                       &FederationStreamResult::GetSchema, result.Handle());
  auto& actual = *executing->data;
  executing->state->Cast<ArrowScanGlobalState>().stream->GetSchema(actual.schema_root);
  result.ResolveExecutionSchema(actual.schema_root.arrow_schema);
  ArrowTableFunction::PopulateArrowTableSchema(context, actual.arrow_table, actual.schema_root.arrow_schema);
  actual.all_types = actual.arrow_table.GetTypes();
  actual.projection_pushdown_enabled = false;
  RefuseUnplannedNames(result, planned, actual, executing->wire);
  for (idx_t i = 0; i < executing->wire.size(); i++) {
    const auto& was = planned.all_types[executing->wire[i]];
    const auto& now = actual.all_types[i];
    if (was != now && (!result.HasDeclaredSchema() || !FederationIntegerTypeDiffers(was, now))) {
      RefuseUnplannedColumn(result, i, actual.arrow_table.GetNames()[i], now,
                            planned.arrow_table.GetNames()[executing->wire[i]], was);
    }
  }
  executing->arrived_types = actual.all_types;
  executing->arrived_names = actual.arrow_table.GetNames();
  return std::move(executing);
}

void DecideCasts(ClientContext& context, FederationExecutingScan& executing, ArrowScanFunctionData& planned,
                 const DataChunk& output) {
  lock_guard<mutex> guard(executing.decide_lock);
  if (executing.decided.load(std::memory_order_acquire)) {
    return;
  }
  auto& result = LookupResult(FederationArrowScanHandle(planned));
  executing.casts = ArrivalsToCast(result, planned, executing, output);
  if (!executing.casts.empty()) {
    executing.adopted = AdoptArrivedIntegers(context, result, executing);
  }
  executing.decided.store(true, std::memory_order_release);
}

unique_ptr<LocalTableFunctionState> InitFederationScanLocal(ExecutionContext& context, TableFunctionInitInput& input,
                                                            GlobalTableFunctionState* state) {
  auto& executing = state->Cast<FederationExecutingScan>();
  auto forwarded = input;
  if (executing.data) {
    forwarded.bind_data = executing.data.get();
  }
  return ArrowTableFunction::ArrowScanInitLocal(context, forwarded, executing.state.get());
}

void ScanFederation(ClientContext& context, TableFunctionInput& input, DataChunk& output) {
  auto& executing = input.global_state->Cast<FederationExecutingScan>();
  auto& planned = input.bind_data->CastNoConst<ArrowScanFunctionData>();
  if (!executing.decided.load(std::memory_order_acquire)) {
    DecideCasts(context, executing, planned, output);
  }
  TableFunctionInput forwarded(executing.data ? executing.data.get() : &planned, input.local_state,
                               executing.state.get());
  if (executing.casts.empty()) {
    ArrowTableFunction::ArrowScanFunction(context, forwarded, output);
    return;
  }
  if (!input.local_state) {
    return;
  }
  auto& arrival = input.local_state->Cast<ArrowScanLocalState>().all_columns;
  if (arrival.ColumnCount() == 0) {
    arrival.Initialize(Allocator::Get(context), executing.arrived_types);
  }
  arrival.Reset();
  ArrowTableFunction::ArrowScanFunction(context, forwarded, arrival);
  CastArrival(context, executing, arrival, output);
}

}

FederationStreamResult& FederationStreamResultOf(uintptr_t handle) { return LookupResult(handle); }

void RegisterFederationArrowScan(ExtensionLoader& loader) {
  auto& db = loader.GetDatabaseInstance();
  auto transaction = CatalogTransaction::GetSystemTransaction(db);
  auto& system_catalog = Catalog::GetSystemCatalog(db);
  auto& schema = system_catalog.GetSchema(transaction, DEFAULT_SCHEMA);

  auto borrow = [&](const char* name) {
    auto borrowed = schema.GetEntry(transaction, CatalogType::TABLE_FUNCTION_ENTRY, name);
    if (!borrowed) {
      throw FederationError<InternalException>(
          FederationOperation::SCAN,
          "this DuckDB build registers no %s, so a remote scan has no table function to build on", name);
    }
    return TableFunction(*borrowed->Cast<TableFunctionCatalogEntry>().functions.GetFunctionByOffset(0));
  };

  auto scan = borrow("arrow_scan_dumb");
  scan.name = Identifier(FedNames().arrow_scan);
  scan.init_global = InitFederationScan;
  scan.init_local = InitFederationScanLocal;
  scan.function = ScanFederation;
  scan.cardinality = FederationArrowScanCardinality;
  scan.to_string = FederationArrowScanToString;
  scan.SetSerializeCallback(FederationArrowScanSerialize);
  scan.SetDeserializeCallback(FederationArrowScanDeserialize);
  loader.RegisterFunction(std::move(scan));
}

unique_ptr<TableRef> MakeArrowIpcStreamScanRef(ClientContext& context, unique_ptr<FederationStreamResult> result,
                                               const case_insensitive_map_t<LogicalType>& declared,
                                               optional_idx estimated_rows) {
  result->SetDeclaredTypes(declared);
  auto* held = FederationArrowResults::Of(context).AddStream(std::move(result));
  if (estimated_rows.IsValid()) {
    SetFederationScanRowEstimate(held->Handle(), estimated_rows.GetIndex());
  }

  auto table_ref = FederationScanRef(FedNames().arrow_scan, &FederationStreamResult::Produce,
                                     &FederationStreamResult::GetSchema, held->Handle());

  if (declared.empty()) {
    return std::move(table_ref);
  }
  return ApplyTypeRecovery(std::move(table_ref), held->ArrivedColumns(), declared);
}

}
