// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "arrow_helpers.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/catalog/catalog_entry/table_function_catalog_entry.hpp"
#include "duckdb/common/serializer/binary_deserializer.hpp"
#include "duckdb/common/serializer/binary_serializer.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"
#include "duckdb/main/client_data.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"

using fedtest::ArrowIpcFromQuery;
using fedtest::BareStreamResult;
using fedtest::Check;
using fedtest::CheckEq;
using fedtest::CheckThrows;
using fedtest::FedTestDB;
using fedtest::PublishSchemaFor;
using fedtest::RegisterBytesRef;
using fedtest::RegisterRef;
using fedtest::SignedGetStreamResult;

using namespace duckdb;

namespace {

TableFunction ScanFunction(FedTestDB& t, const string& name) {
  TableFunction function;
  t.InTransaction([&](ClientContext& context) {
    auto& entry = Catalog::GetEntry<TableFunctionCatalogEntry>(
        context, QualifiedName(Identifier(SYSTEM_CATALOG), Identifier(DEFAULT_SCHEMA), Identifier(name)));
    function = *entry.functions.GetFunctionByOffset(0);
  });
  return function;
}

FederationArrowScanData StreamBindData(idx_t handle) {
  return FederationArrowScanData(&FederationStreamResult::Produce, &FederationStreamResult::GetSchema,
                                 static_cast<uintptr_t>(handle));
}

//! Serialize `data` through `function`'s callback and read it back.
unique_ptr<FunctionData> RoundTrip(FedTestDB& t, TableFunction& function, optional_ptr<FunctionData> data) {
  MemoryStream stream;
  BinarySerializer serializer(stream);
  serializer.Begin();
  FederationBoundTableFunction bound(function);
  function.serialize(serializer, data, bound);
  serializer.End();
  stream.Rewind();
  unique_ptr<FunctionData> out;
  t.InTransaction([&](ClientContext& context) {
    BinaryDeserializer deserializer(stream);
    deserializer.Set<ClientContext&>(context);
    deserializer.Begin();
    out = function.deserialize(deserializer, bound);
    deserializer.End();
  });
  return out;
}

}  // namespace

FED_TEST(ScanFunctionsAreRegistered) {
  FedTestDB t;
  auto rows = t.Rows("SELECT function_name FROM duckdb_functions() WHERE function_name LIKE '" + FedNames().artifact +
                     "_arrow_scan%' ORDER BY 1");
  Check(rows == duckdb::vector<string>({FedNames().arrow_scan}), "the scan name is in the catalog");
  auto plain = ScanFunction(t, FedNames().arrow_scan);
  Check(plain.cardinality == &FederationArrowScanCardinality, "plain scan carries our cardinality");
  Check(plain.HasSerializationCallbacks(), "it serializes");
}

FED_TEST(ScanCardinalityFollowsTheHandle) {
  FedTestDB t;
  auto none = FederationArrowScanCardinality(t.Context(), nullptr);
  Check(!none->has_estimated_cardinality, "no bind data, no estimate");

  idx_t stale = 0;
  {
    BareStreamResult result(t.Context(), "http://127.0.0.1:1", "SELECT 1", 1 << 20);
    auto data = StreamBindData(result.Handle());
    Check(!FederationArrowScanCardinality(t.Context(), &data)->has_estimated_cardinality,
          "a handle nobody estimated reports none");
    SetFederationScanRowEstimate(result.Handle(), 777);
    auto estimate = FederationArrowScanCardinality(t.Context(), &data);
    Check(estimate->has_estimated_cardinality && estimate->estimated_cardinality == 777, "the recorded estimate");
    stale = result.Handle();
  }
  SetFederationScanRowEstimate(stale, 5);
  auto data = StreamBindData(stale);
  Check(!FederationArrowScanCardinality(t.Context(), &data)->has_estimated_cardinality,
        "a released handle reports no estimate, and setting one on it is ignored");
}

FED_TEST(ScanBindInfoNamesTheTableOnlyForATableScan) {
  FedTestDB t;
  t.Query("CREATE TABLE local_t (a INTEGER NOT NULL)");
  Check(!FederationTableScanTable(nullptr), "no bind data names no table");

  BareStreamResult result(t.Context(), "http://127.0.0.1:1", "SELECT 1", 1 << 20);
  auto fragment = StreamBindData(result.Handle());
  Check(!FederationTableScanTable(&fragment), "a fragment's bind data names no table");

  t.InTransaction([&](ClientContext& context) {
    auto& table = Catalog::GetEntry<TableCatalogEntry>(
        context, QualifiedName(Identifier("memory"), Identifier(DEFAULT_SCHEMA), Identifier("local_t")));
    FederationTableScanFunctionData data(&FederationStreamResult::Produce, &FederationStreamResult::GetSchema,
                                         result.Handle(), table);
    Check(FederationTableScanTable(&data).get() == &table, "a whole-table scan names its entry");
  });
}

FED_TEST(ScanDeserializeOfAReleasedHandleSaysSo) {
  FedTestDB t;
  auto function = ScanFunction(t, FedNames().arrow_scan);
  idx_t stale = 0;
  {
    BareStreamResult result(t.Context(), "http://127.0.0.1:1", "SELECT 1", 1 << 20);
    stale = result.Handle();
  }
  auto data = StreamBindData(stale);
  CheckThrows([&] { RoundTrip(t, function, &data); }, "was released when the query that planned it ended",
              "a plan deserialized after its result is gone");
}

FED_TEST(ScanSerializeRoundTripsAStreamedHandle) {
  FedTestDB t;
  auto function = ScanFunction(t, FedNames().arrow_scan);
  BareStreamResult result(t.Context(), "athena://test", "SELECT * FROM t", 1 << 20);
  PublishSchemaFor(t, result, "SELECT 1::INTEGER AS id");
  auto data = StreamBindData(result.Handle());
  auto copy = RoundTrip(t, function, &data);
  auto& arrow = copy->Cast<ArrowScanFunctionData>();
  Check(FederationArrowScanHandle(arrow) == result.Handle(), "the handle survives the round trip");
  Check(arrow.all_types.size() == 1 && arrow.all_types[0] == LogicalType::INTEGER,
        "a streamed handle deserializes over its bound schema");
  Check(FederationArrowScanProducer(arrow) == &FederationStreamResult::Produce, "and picks the streamed producer");
  Check(!arrow.projection_pushdown_enabled, "a deserialized copy decodes the whole arrival positionally");
  Check(!function.projection_pushdown && !function.filter_pushdown && !function.filter_prune,
        "the registered scan keeps arrow_scan_dumb's flags, so a copied plan outputs every column and reads whole");

  CheckThrows([&] { RoundTrip(t, function, nullptr); }, "cannot be serialized without its bind data",
              "serializing without bind data");
}

FED_TEST(ScanCteReferencedTwiceDeepCopiesThePlan) {
  FedTestDB t;
  RegisterBytesRef(t, "fedref_cte", ArrowIpcFromQuery(t.con, "SELECT range AS i FROM range(10)"));
  CheckEq(t.Scalar("WITH c AS (SELECT * FROM fedref_cte) SELECT count(*) FROM c a JOIN c b USING (i)"), "10",
          "a CTE over a remote scan referenced twice answers");
  CheckEq(t.Scalar("WITH c AS MATERIALIZED (SELECT * FROM fedref_cte) SELECT sum(a.i) FROM c a, c b"), "450",
          "and so does a materialized one");
}

FED_TEST(ScanOfAReleasedHandleThroughSql) {
  FedTestDB t;
  auto captured = std::make_shared<idx_t>(0);
  auto bytes = ArrowIpcFromQuery(t.con, "SELECT 1 AS a");
  RegisterRef(t, "fedref_capture", [captured, bytes, &t](ClientContext& context) {
    auto ref = MakeArrowIpcStreamScanRef(context, make_uniq<SignedGetStreamResult>(t, bytes), {});
    *captured = fedtest::FirstHandleOf(*ref);
    return ref;
  });
  auto& handle = *captured;
  CheckEq(t.Scalar("SELECT a FROM fedref_capture"), "1", "the live scan answers");
  Check(handle != 0, "the plan carried a handle");
  RegisterRef(t, "fedref_stale", [handle](ClientContext&) -> unique_ptr<TableRef> {
    return FederationScanRef(FedNames().arrow_scan, &FederationStreamResult::Produce,
                             &FederationStreamResult::GetSchema, static_cast<uintptr_t>(handle));
  });
  CheckThrows([&] { t.Query("SELECT * FROM fedref_stale"); }, "Plan the query again before executing it",
              "the handle is gone once its query ended");
}
