// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "source/athena_stream.hpp"

#include "diagnostics/failure.hpp"
#include "diagnostics/log.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/client_context_state.hpp"
#include "duckdb/main/query_result.hpp"
#include "engine/catalog.hpp"
#include "engine/register.hpp"
#include "engine/write.hpp"
#include "nanoarrow/nanoarrow.h"
#include "settings/settings.hpp"
#include "source/result_source.hpp"
#include "transport/arrow_ipc/arrow_type_recovery.hpp"
#include "transport/arrow_ipc/fragment_stream.hpp"
#include "transport/arrow_ipc/ipc_pipeline.hpp"
#include "transport/arrow_ipc/schema_compare.hpp"
#include "transport/chunk_queue.hpp"
#include "transport/http_stream.hpp"
#include "transport/service_error.hpp"

namespace duckdb {

unique_ptr<FederationFragmentStream> AthenaStreamResult::OpenFragmentStream(bool schema_only, const string& sql) {
  FEDERATION_LOG(*context_, FederationMessage(FederationOperation::QUERY, "%s streamed to %s [%s], %llu SQL bytes"),
                 OpenedByTableScan() ? "table scan" : "fragment", config_.region.c_str(),
                 FederationAthenaQueryContextLabel(config_).c_str(), static_cast<unsigned long long>(sql.size()));
  FederationAthenaExecution execution;
  FederationAthenaSubmitAndWait(*context_, config_, sql, engine_version_, &execution, parameters_);
  auto request = FederationAthenaResultStreamRequest(*context_, config_, execution);
  auto stream = make_uniq<FederationFragmentStream>(*context_, std::move(request), queue_max_bytes_, DecodeThreads(),
                                                    DecodeBudgetBytes(), schema_only);
  stream->SetReopen([context = &*context_, config = config_, execution] {
    return FederationAthenaResultStreamRequest(*context, config, execution);
  });
  return stream;
}

void AthenaStreamResult::DiscoverResultSchemaLocked(FederationArrowResults& held, const string& key) {
  if (metadata_sql_.empty()) {
    FederationStreamResult::DiscoverResultSchemaLocked(held, key);
    return;
  }
  auto stream = OpenFragmentStream(true, metadata_sql_);
  FederationDeepCopySchema(stream->Schema(), arrived_, "out of memory copying the metadata schema");
  arrived_ready_ = true;
  held.PublishSchema(key, arrived_, nullptr);
}

void AthenaStreamResult::VerifyCachedSchemaAgainstArrival(const ArrowSchema& got, const vector<idx_t>& wire) {
  if (metadata_sql_.empty()) {
    FederationStreamResult::VerifyCachedSchemaAgainstArrival(got, wire);
    return;
  }
  lock_guard<mutex> guard(schema_lock_);
  EnsureArrivedLocked();
  auto normalized_columns = [](const ArrowSchema& schema, vector<string>& names) {
    auto columns = FlattenTopLevelColumns(schema);
    for (idx_t i = 0; i < columns.size(); i++) {
      const auto* child = schema.children ? schema.children[i] : nullptr;
      names.emplace_back(child && child->name ? child->name : "");
    }
    QueryResult::DeduplicateColumns(names);
    for (idx_t i = 0; i < columns.size(); i++) {
      if (!columns[i].empty()) {
        columns[i][0].name = names[i];
      }
    }
    return columns;
  };
  vector<string> cached_names;
  vector<string> arrived_names;
  const auto expected = ExpectedArrivalLocked(wire);
  const auto cached = normalized_columns(expected->arrow_schema, cached_names);
  const auto arriving = normalized_columns(got, arrived_names);
  std::string reason;
  if (!FederationCachedSchemaStillMatches(cached, arriving, arrived_names, reason)) {
    FederationArrowResults::Of(*context_).ForgetSchema(CacheKey());
    throw FederationError<IOException>(FederationOperation::RESULT,
                                       "the result differs from its metadata schema: %s. Run the query again.", reason);
  }
}

void AthenaStreamResult::VerifyBoundSchemaAgainstArrival(const ArrowSchema& got, const vector<idx_t>& wire) {
  lock_guard<mutex> guard(schema_lock_);
  const auto narrowed = ExpectedArrivalLocked(wire);
  const auto& expected = narrowed->arrow_schema;
  const auto want_arity = NumericCast<idx_t>(expected.n_children);
  const auto have_arity = NumericCast<idx_t>(got.n_children);
  if (want_arity != have_arity) {
    throw FederationError<IOException>(
        FederationOperation::RESULT,
        "the fragment was planned with %llu columns but %llu arrived on its result stream.%s",
        static_cast<unsigned long long>(want_arity), static_cast<unsigned long long>(have_arity),
        ForgetStaleCacheEntryLocked());
  }
  for (idx_t i = 0; i < want_arity; i++) {
    const auto* want = expected.children[i];
    const auto* have = got.children[i];
    const string want_format = want && want->format ? want->format : "";
    const string have_format = have && have->format ? have->format : "";
    std::string diff;
    if (want_format != have_format &&
        (!want || !have || !FederationArrowFieldsMatch(FlattenField(*want), FlattenField(*have), diff))) {
      throw FederationError<IOException>(
          FederationOperation::RESULT,
          "column %llu '%s' of the fragment arrived encoded as '%s' but was planned as '%s'.%s",
          static_cast<unsigned long long>(i), have && have->name ? have->name : "", have_format, want_format,
          ForgetStaleCacheEntryLocked());
    }
  }
}

namespace {

class AthenaStreamCountRowCursor final : public AthenaRowCursor {
 public:
  AthenaStreamCountRowCursor(ClientContext& context, const FederationAthenaConfig& config,
                             const FederationAthenaExecution& execution)
      : execution_id_(execution.id),
        stream_(context, FederationAthenaResultStreamRequest(context, config, execution),
                FederationFragmentStream::BIND_QUEUE_MAX_BYTES, 1, FederationIpcPipeline::DEFAULT_BUDGET_BYTES, false) {
    try {
      Open();
    } catch (std::exception&) {
      stream_.Http().RethrowInterrupt();
      throw;
    }
  }

  ~AthenaStreamCountRowCursor() override {
    ArrowArrayViewReset(&view_);
    if (batch_.release) {
      batch_.release(&batch_);
    }
  }

  bool Next(ClientContext&, vector<AthenaRowCell>& row) override {
    while (next_row_ >= NumericCast<idx_t>(view_.length)) {
      if (batch_.release) {
        batch_.release(&batch_);
      }
      try {
        stream_.NextBatch(batch_);
        if (!batch_.release) {
          stream_.Http().VerifyComplete();
          return false;
        }
      } catch (std::exception& ex) {
        stream_.Http().RethrowInterrupt();
        FederationRethrowFatal(ex);
        throw FederationError<IOException>(FederationOperation::RESULT,
                                           "the stream of execution %s failed while its %s row was read: %s",
                                           execution_id_, FEDERATION_WRITE_COUNT_COLUMN, FederationNestedMessage(ex));
      }
      ArrowError error{};
      if (batch_.n_children != 1 || ArrowArrayViewSetArray(&view_, batch_.children[0], &error) != NANOARROW_OK) {
        throw FederationError<IOException>(
            FederationOperation::RESULT,
            "a batch of the stream of execution %s does not carry its %s column as described: %s", execution_id_,
            FEDERATION_WRITE_COUNT_COLUMN, batch_.n_children == 1 ? error.message : "");
      }
      next_row_ = 0;
    }
    const auto at = NumericCast<int64_t>(next_row_++);
    const bool is_null = ArrowArrayViewIsNull(&view_, at) != 0;
    row = {AthenaRowCell{is_null ? string() : to_string(ArrowArrayViewGetIntUnsafe(&view_, at)), is_null}};
    return true;
  }

 private:
  void Open() {
    const auto& schema = stream_.Schema();
    auto* column = schema.n_children == 1 ? schema.children[0] : nullptr;
    const string name = column && column->name ? column->name : "";
    const string format = column && column->format ? column->format : "";
    if (!column || !StringUtil::CIEquals(name, FEDERATION_WRITE_COUNT_COLUMN) || format != "l" || column->dictionary) {
      throw FederationError<IOException>(
          FederationOperation::RESULT,
          "execution %s was bound as one %s BIGINT column, the shape of a write, but its stream carries "
          "%s",
          execution_id_, FEDERATION_WRITE_COUNT_COLUMN,
          column
              ? "column '" + name + "' encoded as '" + format + "'" + (column->dictionary ? " with a dictionary" : "")
              : to_string(schema.n_children) + " columns");
    }
    ArrowError error{};
    if (ArrowArrayViewInitFromSchema(&view_, column, &error) != NANOARROW_OK) {
      ArrowArrayViewReset(&view_);
      throw FederationError<IOException>(FederationOperation::RESULT,
                                         "the %s column of execution %s cannot be read: %s",
                                         FEDERATION_WRITE_COUNT_COLUMN, execution_id_, error.message);
    }
  }

  const string execution_id_;
  FederationFragmentStream stream_;
  ArrowArray batch_{};
  ArrowArrayView view_{};
  idx_t next_row_ = 0;
};

}

unique_ptr<AthenaRowCursor> FederationAthenaOpenStreamCountCursor(ClientContext& context,
                                                                  const FederationAthenaConfig& config,
                                                                  const FederationAthenaExecution& execution) {
  FEDERATION_LOG(
      context, FederationMessage(FederationOperation::RESULT, "execution %s: reading its %s row off the result stream"),
      execution.id, FEDERATION_WRITE_COUNT_COLUMN);
  return make_uniq<AthenaStreamCountRowCursor>(context, config, execution);
}

}
