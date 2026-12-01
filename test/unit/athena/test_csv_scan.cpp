// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <memory>

#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/relation.hpp"
#include "duckdb/parser/tableref/table_function_ref.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "engine/engine_compat.hpp"
#include "fixture.hpp"
#include "source/row_scan.hpp"
#include "unit.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

class OneRowCursor : public AthenaRowCursor {
 public:
  explicit OneRowCursor(int value) : value_(value) {}

  bool Next(ClientContext&, vector<AthenaRowCell>& row) override {
    if (finished_) {
      return false;
    }
    row[0] = AthenaRowCell{std::to_string(value_), false};
    finished_ = true;
    return true;
  }

 private:
  int value_;
  bool finished_ = false;
};

AthenaRowScanRequest TrackedRequest(const std::shared_ptr<int>& lifetime) {
  AthenaRowScanRequest request;
  request.columns = {{"value", LogicalType::BIGINT}};
  request.estimated_rows = optional_idx(1);
  request.open = [lifetime](ClientContext&, const vector<idx_t>&, const FederationScanNarrowing&) {
    return make_uniq<OneRowCursor>(*lifetime);
  };
  return request;
}

unique_ptr<MemoryStream> SerializeScan(optional_ptr<FunctionData> data) {
  auto bytes = make_uniq<MemoryStream>();
  BinarySerializer serializer(*bytes);
  auto function = AthenaRowScanFunction();
  FederationBoundTableFunction bound(function);
  serializer.Begin();
  function.serialize(serializer, data, bound);
  serializer.End();
  return bytes;
}

unique_ptr<FunctionData> DeserializeScan(FedTestDB& t, MemoryStream& bytes) {
  bytes.Rewind();
  auto function = AthenaRowScanFunction();
  FederationBoundTableFunction bound(function);
  BinaryDeserializer deserializer(bytes);
  deserializer.Set<ClientContext&>(t.Context());
  deserializer.Begin();
  auto data = function.deserialize(deserializer, bound);
  deserializer.End();
  return data;
}

string ReadScan(FedTestDB& t, const FunctionData& data) {
  auto function = AthenaRowScanFunction();
  TableFunctionInitInput init(&data, vector<column_t>{0}, {}, nullptr);
  auto global = function.init_global(t.Context(), init);
  TableFunctionInput input(&data, nullptr, global.get());
  DataChunk output;
  output.Initialize(Allocator::Get(t.Context()), {LogicalType::BIGINT});
  function.function(t.Context(), input, output);
  Check(output.size() == 1, "the deserialized scan returns its row");
  return output.size() == 1 ? output.GetValue(0, 0).ToString() : string();
}

struct TrackedScanInfo : TableFunctionInfo {
  std::vector<std::weak_ptr<int>> requests;
};

unique_ptr<FunctionData> BindTrackedScan(ClientContext& context, TableFunctionBindInput& input,
                                         vector<LogicalType>& types, vector<Identifier>& names) {
  auto lifetime = std::make_shared<int>(41);
  input.info->Cast<TrackedScanInfo>().requests.push_back(lifetime);
  types.push_back(LogicalType::BIGINT);
  names.emplace_back("value");
  return MakeAthenaRowScanBindData(context, TrackedRequest(lifetime));
}

shared_ptr<TrackedScanInfo> InstallTrackedScan(FedTestDB& t) {
  auto base = AthenaRowScanFunction();
  TableFunction function(Identifier("tracked_csv_scan"), {}, base.function, BindTrackedScan, base.init_global);
  function.projection_pushdown = true;
  function.cardinality = base.cardinality;
  function.SetSerializeCallback(base.serialize);
  function.SetDeserializeCallback(base.deserialize);
  auto info = make_shared_ptr<TrackedScanInfo>();
  function.function_info = info;
  ExtensionLoader loader(t.Instance(), "athena");
  loader.RegisterFunction(std::move(function));
  return info;
}

void CheckReleased(const TrackedScanInfo& info, const string& operation) {
  Check(!info.requests.empty(), operation + " bound a row scan");
  for (const auto& request : info.requests) {
    Check(request.expired(), operation + " released its discarded request before another query");
  }
}

}

FED_TEST(CsvScanCopiesKeepTheRequestUntilTheirLastOwner) {
  FedTestDB t;
  t.Query("CREATE TABLE local_t (value BIGINT)");
  auto lifetime = std::make_shared<int>(41);
  std::weak_ptr<int> weak = lifetime;
  unique_ptr<FunctionData> original;
  optional_ptr<TableCatalogEntry> table;
  t.InTransaction([&](ClientContext& context) {
    table = &Catalog::GetEntry<TableCatalogEntry>(
        context, QualifiedName(Identifier("memory"), Identifier(DEFAULT_SCHEMA), Identifier("local_t")));
    original = MakeAthenaRowScanBindData(context, TrackedRequest(lifetime), table);
  });
  lifetime.reset();
  auto bytes = SerializeScan(original.get());
  auto copy = DeserializeScan(t, *bytes);
  original.reset();
  Check(!weak.expired(), "a copied scan owns the request after the original is discarded");
  auto function = AthenaRowScanFunction();
  auto estimate = function.cardinality(t.Context(), copy.get());
  Check(estimate->has_estimated_cardinality && estimate->estimated_cardinality == 1,
        "deserialization preserves the row estimate");
#if defined(FEDERATION_DUCKDB_TABLE_ENTRY_HOOK)
  Check(function.get_table_entry(copy.get()).get() == table.get(), "deserialization preserves the catalog entry");
#endif
  CheckEq(ReadScan(t, *copy), "41", "a copied scan still opens the original request");
  auto second = DeserializeScan(t, *SerializeScan(copy.get()));
  copy.reset();
  CheckEq(ReadScan(t, *second), "41", "a second copy survives both earlier bind-data owners");
  second.reset();
  Check(weak.expired(), "the last bind-data owner releases the request without QueryEnd");
  CheckThrows([&] { DeserializeScan(t, *bytes); }, "Plan the query again",
              "serialized bytes cannot resurrect a released registration");
}

FED_TEST(CsvScanDeserializeRejectsExpiredAndUnknownHandles) {
  FedTestDB t;
  auto lifetime = std::make_shared<int>(41);
  std::weak_ptr<int> weak = lifetime;
  auto data = MakeAthenaRowScanBindData(t.Context(), TrackedRequest(lifetime));
  lifetime.reset();
  auto bytes = SerializeScan(data.get());
  CheckEq(ReadScan(t, *DeserializeScan(t, *bytes)), "41", "the handle is valid before QueryEnd");
  t.Query("SELECT 1");
  CheckThrows([&] { DeserializeScan(t, *bytes); }, "Plan the query again",
              "QueryEnd invalidates serialized handles even while old bind data remains alive");
  Check(!weak.expired(), "query cleanup does not destroy an outstanding bind-data owner's request");
  data.reset();
  Check(weak.expired(), "destroying old bind data after QueryEnd releases the request");
  MemoryStream unknown;
  BinarySerializer serializer(unknown);
  serializer.Begin();
  serializer.WriteProperty<idx_t>(100, "handle", NumericLimits<idx_t>::Maximum());
  serializer.End();
  CheckThrows([&] { DeserializeScan(t, unknown); }, "Plan the query again", "an unknown handle is rejected");
  CheckThrows([&] { SerializeScan(nullptr); }, "without its bind data", "missing bind data cannot serialize");
}

FED_TEST(CsvScanBindDataCanOutliveItsContext) {
  std::weak_ptr<int> weak;
  unique_ptr<FunctionData> data;
  {
    FedTestDB t;
    auto lifetime = std::make_shared<int>(41);
    weak = lifetime;
    data = MakeAthenaRowScanBindData(t.Context(), TrackedRequest(lifetime));
  }
  Check(!weak.expired(), "bind data retains its request after context teardown");
  data.reset();
  Check(weak.expired(), "late bind-data destruction releases the request without accessing a destroyed registry");
}

FED_TEST(CsvPendingScanRefKeepsItsRequestUntilTheQueryEnds) {
  FedTestDB t;
  auto lifetime = std::make_shared<int>(41);
  std::weak_ptr<int> weak = lifetime;
  auto ref = MakeAthenaRowScanRef(t.Context(), TrackedRequest(lifetime));
  const auto sql = "SELECT value FROM " + ref->ToString();
  ref.reset();
  lifetime.reset();
  Check(!weak.expired(), "the pending reference owns its request before binding");
  CheckEq(t.Scalar(sql), "41", "binding consumes the pending request through the row scan");
  Check(weak.expired(), "QueryEnd releases the pending reference without a registry cycle");
  CheckThrows([&] { t.Query(sql); }, "Plan the query again", "a completed pending scan cannot be bound again");
}

FED_TEST(CsvScanRelationBindingReleasesDiscardedRequests) {
  FedTestDB t;
  auto info = InstallTrackedScan(t);
  for (idx_t i = 0; i < 8; i++) {
    auto relation = t.con.RelationFromQuery("SELECT value FROM tracked_csv_scan()");
    Check(relation->Columns().size() == 1, "relation binding returns the row scan's column");
    relation.reset();
    CheckReleased(*info, "RelationFromQuery");
  }
}

FED_TEST(CsvScanExtractedPlanCopiesReleaseDiscardedRequests) {
  FedTestDB t;
  auto info = InstallTrackedScan(t);
  auto plan = t.Context().ExtractPlan("SELECT value FROM tracked_csv_scan()");
  unique_ptr<LogicalOperator> copy;
  t.InTransaction([&](ClientContext& context) { copy = plan->Copy(context); });
  plan.reset();
  Check(!info->requests.back().expired(), "an extracted plan copy retains its request after the original is discarded");
  unique_ptr<LogicalOperator> second;
  t.InTransaction([&](ClientContext& context) { second = copy->Copy(context); });
  copy.reset();
  second.reset();
  CheckReleased(*info, "ExtractPlan and logical plan copies");
}
