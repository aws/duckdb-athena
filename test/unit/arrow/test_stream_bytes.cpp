// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <cstdint>
#include <cstring>
#include <memory>
#include <vector>

#include "arrow_helpers.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/types/uhugeint.hpp"
#include "nanoarrow/nanoarrow.h"

using namespace duckdb;
using fedtest::ArrowIpcFromQuery;
using fedtest::BareStreamResult;
using fedtest::Check;
using fedtest::CheckEq;
using fedtest::CheckThrows;
using fedtest::Contains;
using fedtest::FedTestDB;
using fedtest::Joined;
using fedtest::MetadataValue;
using fedtest::RegisterBytesRef;
using fedtest::SchemaOfBytes;
using fedtest::SignedGetStreamResult;
using fedtest::TransportLogging;
using fedtest::TransportLogLines;

namespace {

using Declared = case_insensitive_map_t<LogicalType>;

string UhugeintMax() { return Uhugeint::ToString(NumericLimits<uhugeint_t>::Maximum()); }

string TwoToThe127() { return Uhugeint::ToString(uhugeint_t(1ULL << 63, 0)); }

string TwoUhugeintRows(const string& columns) {
  return "SELECT " + columns + " FROM (VALUES ('" + UhugeintMax() + "'::UHUGEINT), ('" + TwoToThe127() +
         "'::UHUGEINT)) v(u)";
}

}  // namespace

FED_TEST(StreamEmptyBodyRefused) {
  FedTestDB t;
  RegisterBytesRef(t, "fedref_empty", "");
  auto error = t.QueryError("SELECT * FROM fedref_empty");
  Check(Contains(error, "Arrow IPC stream is empty"), "an empty body is refused, not read as no rows: " + error);
}

FED_TEST(StreamReleasedHandleSaysSo) {
  FedTestDB t;
  idx_t stale = 0;
  {
    BareStreamResult result(t.Context(), "http://127.0.0.1:1", "SELECT 1", 1 << 20);
    stale = result.Handle();
  }
  ArrowStreamParameters parameters;
  parameters.filters = nullptr;
  CheckThrows([&] { FederationStreamResult::Produce(stale, parameters); }, "was released when the query that planned",
              "Produce over a destroyed result");
  CheckThrows(
      [&] {
        ArrowSchema schema;
        FederationStreamResult::GetSchema(reinterpret_cast<ArrowArrayStream*>(static_cast<uintptr_t>(stale)), schema);
      },
      "was released when the query that planned it ended", "GetSchema over a destroyed result");
}

FED_TEST(StreamScanReturnsRowsAndTypes) {
  FedTestDB t;
  auto bytes = ArrowIpcFromQuery(t.con,
                                 "SELECT range::INTEGER AS i, 'v' || range AS s, "
                                 "CASE WHEN range % 2 = 0 THEN NULL ELSE range * 1.25 END::DECIMAL(10,2) AS d, "
                                 "TIMESTAMP '2024-01-02 03:04:05' + INTERVAL (range) SECOND AS ts, "
                                 "[range, range + 1] AS l, {'k': range, 'n': NULL::VARCHAR} AS st, "
                                 "MAP {'a': range} AS mp, '\\x01\\x02'::BLOB AS bl FROM range(3)");
  RegisterBytesRef(t, "fedref_rows", bytes);
  auto rows = t.Rows("SELECT * FROM fedref_rows ORDER BY i");
  CheckEq(to_string(rows.size()), "3", "three rows");
  if (rows.size() == 3) {
    CheckEq(rows[0], "0|v0|NULL|2024-01-02 03:04:05|[0, 1]|{'k': 0, 'n': NULL}|{a=0}|\\x01\\x02", "row 0");
    CheckEq(rows[1], "1|v1|1.25|2024-01-02 03:04:06|[1, 2]|{'k': 1, 'n': NULL}|{a=1}|\\x01\\x02", "row 1");
  }
  auto types = t.Rows("SELECT typeof(i), typeof(d), typeof(ts), typeof(l), typeof(mp) FROM fedref_rows LIMIT 1");
  CheckEq(types.at(0), "INTEGER|DECIMAL(10,2)|TIMESTAMP|BIGINT[]|MAP(VARCHAR, BIGINT)", "declared Arrow types");
}

FED_TEST(StreamScanReadsManyBatches) {
  FedTestDB t;
  RegisterBytesRef(t, "fedref_many", ArrowIpcFromQuery(t.con, "SELECT range AS i FROM range(5000)"));
  CheckEq(t.Scalar("SELECT count(*) || ':' || sum(i) FROM fedref_many"), "5000:12497500", "every batch arrives");
  CheckEq(t.Scalar("SELECT count(*) FROM fedref_many a JOIN fedref_many b USING (i)"), "5000",
          "two scans of the same bytes in one query");
}

FED_TEST(StreamScanDecodesSeriallyThenOnWorkersAfterASetBetweenStatements) {
  FedTestDB t;
  TransportLogging(t);
  RegisterBytesRef(t, "fedref_threads", ArrowIpcFromQuery(t.con, "SELECT range AS i FROM range(5000)"));
  t.Query("SET athena_decode_threads = 1");
  CheckEq(t.Scalar("SELECT count(*) || ':' || sum(i) FROM fedref_threads"), "5000:12497500",
          "the serial decode path returns every row");
  t.Query("SET athena_decode_threads = 4");
  CheckEq(t.Scalar("SELECT count(*) || ':' || sum(i) FROM fedref_threads"), "5000:12497500",
          "the worker decode path returns every row after the SET");
  t.Query("SET enable_logging = false");
  Check(!TransportLogLines(t, "[fedipc] closing: threads=1 ").empty(),
        "the first scan ran a one-thread pipeline, the serial path");
  Check(!TransportLogLines(t, "[fedipc] closing: threads=4 ").empty(),
        "the second scan ran a four-thread pipeline, the worker path, after the SET");
}

FED_TEST(StreamGarbageBytesRefusedAtThePrefix) {
  FedTestDB t;
  RegisterBytesRef(t, "fedref_garbage", "this is not an Arrow IPC stream at all");
  auto error = t.QueryError("SELECT * FROM fedref_garbage");
  Check(Contains(error, "Arrow IPC") && Contains(error, "prefix"),
        "garbage is refused at the framing prefix: " + error);
}

FED_TEST(StreamTruncatedSchemaFails) {
  FedTestDB t;
  auto bytes = ArrowIpcFromQuery(t.con, "SELECT 1 AS a");
  RegisterBytesRef(t, "fedref_trunc", bytes.substr(0, 10));
  auto error = t.QueryError("SELECT * FROM fedref_trunc");
  Check(Contains(error, "byte header but only") && Contains(error, "incomplete"),
        "a stream cut inside its schema header is refused as incomplete: " + error);
}

FED_TEST(StreamTruncatedBatchFailsAtScan) {
  FedTestDB t;
  auto schema_only = ArrowIpcFromQuery(t.con, "SELECT 1 AS a WHERE false");
  auto bytes = ArrowIpcFromQuery(t.con, "SELECT range AS a FROM range(100)");
  const auto inside_the_first_batch = schema_only.size() + 20;
  RegisterBytesRef(t, "fedref_cut", bytes.substr(0, inside_the_first_batch));
  auto error = t.QueryError("SELECT * FROM fedref_cut");
  Check(Contains(error, "get_next") && Contains(error, "incomplete"),
        "a batch cut short fails at scan as incomplete rather than returning short: " + error);
}

FED_TEST(StreamLegacyPrefixWithoutContinuationRefused) {
  FedTestDB t;
  auto bytes = ArrowIpcFromQuery(t.con, "SELECT 7 AS a");
  Check(static_cast<unsigned char>(bytes[0]) == 0xFF, "modern framing starts with the continuation marker");
  const auto without_the_continuation_marker = bytes.substr(4);
  RegisterBytesRef(t, "fedref_legacy", without_the_continuation_marker);
  auto error = t.QueryError("SELECT * FROM fedref_legacy");
  Check(Contains(error, "pre-1.0 four-byte message prefix"),
        "legacy framing is refused, and the error names it: " + error);
}

FED_TEST(StreamSchemaOnlyBodyIsEmptyResult) {
  FedTestDB t;
  RegisterBytesRef(t, "fedref_none", ArrowIpcFromQuery(t.con, "SELECT 1::INTEGER AS a, 'x' AS b WHERE false"));
  CheckEq(t.Scalar("SELECT count(*) FROM fedref_none"), "0", "a schema with no batches is zero rows");
  CheckEq(t.Scalar("SELECT typeof(b) FROM (SELECT * FROM fedref_none UNION ALL SELECT 2, 'y')"), "VARCHAR",
          "and still binds its columns");
}

FED_TEST(StreamDeclaredHugeintExtremes) {
  FedTestDB t;
  auto bytes = ArrowIpcFromQuery(t.con,
                                 "SELECT * FROM (VALUES "
                                 "('-170141183460469231731687303715884105728'::HUGEINT), "
                                 "('170141183460469231731687303715884105727'::HUGEINT), (NULL)) v(h)");
  RegisterBytesRef(t, "fedref_huge", bytes, Declared{{"h", LogicalType::HUGEINT}});
  auto rows = t.Rows("SELECT h, typeof(h) FROM fedref_huge");
  Check(rows == vector<string>({"-170141183460469231731687303715884105728|HUGEINT",
                                "170141183460469231731687303715884105727|HUGEINT", "NULL|HUGEINT"}),
        "HUGEINT min/max survive the type restatement exactly");

  RegisterBytesRef(t, "fedref_raw", bytes);
  CheckEq(t.Scalar("SELECT typeof(h) FROM fedref_raw LIMIT 1"), "HUGEINT",
          "without a declared type the writer's ATHENA:type_details spelling types it");
}

FED_TEST(StreamDeclaredTextAndBitTypes) {
  FedTestDB t;
  auto bytes = ArrowIpcFromQuery(t.con,
                                 "SELECT * FROM (VALUES "
                                 "('a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::UUID, '101'::BIT, 'ok', "
                                 "'12:34:56+05:30'), (NULL, NULL, NULL, NULL)) v(u, b, m, tz)");
  Declared declared{{"u", LogicalType::UUID}, {"b", LogicalType::BIT}, {"tz", LogicalType::TIME_TZ}};
  Vector members(LogicalType::VARCHAR, 2);
  members.SetValue(0, Value("sad"));
  members.SetValue(1, Value("ok"));
  declared["m"] = LogicalType::ENUM(members, 2);
  RegisterBytesRef(t, "fedref_text", bytes, declared);
  auto rows = t.Rows("SELECT u, typeof(u), b, typeof(b), m, typeof(m), tz, typeof(tz) FROM fedref_text");
  CheckEq(to_string(rows.size()), "2", "two rows");
  if (rows.size() == 2) {
    CheckEq(rows[0],
            "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11|UUID|101|BIT|ok|ENUM('sad', 'ok')|12:34:56+05:30|TIME WITH TIME ZONE",
            "text-form and BIT columns read back as declared");
    CheckEq(rows[1], "NULL|UUID|NULL|BIT|NULL|ENUM('sad', 'ok')|NULL|TIME WITH TIME ZONE",
            "NULLs survive the text conversion");
  }
}

FED_TEST(StreamDeclaredEnumOverTheSpellingCapKeepsThePhysicalText) {
  FedTestDB t;
  auto bytes = ArrowIpcFromQuery(t.con, "SELECT 'member_0000' AS m");
  const idx_t count = 400;
  Vector members(LogicalType::VARCHAR, count);
  for (idx_t i = 0; i < count; i++) {
    members.SetValue(i, Value(StringUtil::Format("member_%04llu", static_cast<unsigned long long>(i))));
  }
  Declared declared{{"m", LogicalType::ENUM(members, count)}};
  Check(declared.at("m").ToString().size() > MAX_TYPE_DETAILS_BYTES, "the declared spelling is over the cap");
  RegisterBytesRef(t, "fedref_wide_enum", bytes, declared);
  auto row = t.Rows("SELECT m, typeof(m) FROM fedref_wide_enum").at(0);
  Check(row.rfind("member_0000|ENUM('member_0000'", 0) == 0,
        "a declared ENUM whose spelling is over the cap is left to the type-recovery cast instead of a text tag the "
        "reader would refuse: " +
            row.substr(0, 60));
}

FED_TEST(StreamDeclaredTextRejectsInvalidValue) {
  FedTestDB t;
  auto bytes = ArrowIpcFromQuery(t.con, "SELECT 'not-a-uuid' AS u");
  RegisterBytesRef(t, "fedref_badtext", bytes, Declared{{"u", LogicalType::UUID}});
  auto error = t.QueryError("SELECT * FROM fedref_badtext");
  Check(Contains(error, "a value sent as text is not a valid UUID"), "invalid text is refused: " + error);
}

FED_TEST(StreamDeclaredNestedHugeint) {
  FedTestDB t;
  auto bytes = ArrowIpcFromQuery(t.con,
                                 "SELECT MAP {'k': '170141183460469231731687303715884105727'::HUGEINT} AS mp, "
                                 "['-5'::HUGEINT] AS l, {'a': '7'::HUGEINT} AS st");
  child_list_t<LogicalType> fields{{"a", LogicalType::HUGEINT}};
  Declared declared{{"mp", LogicalType::MAP(LogicalType::VARCHAR, LogicalType::HUGEINT)},
                    {"l", LogicalType::LIST(LogicalType::HUGEINT)},
                    {"st", LogicalType::STRUCT(fields)}};
  RegisterBytesRef(t, "fedref_nested", bytes, declared);
  auto rows = t.Rows("SELECT mp, typeof(mp), l, typeof(l), st, typeof(st) FROM fedref_nested");
  CheckEq(rows.at(0),
          "{k=170141183460469231731687303715884105727}|MAP(VARCHAR, HUGEINT)|[-5]|HUGEINT[]|{'a': 7}|STRUCT(a HUGEINT)",
          "nested HUGEINT leaves are restated inside MAP, LIST and STRUCT");
}

FED_TEST(StreamTaggedFieldsAreNotRecovered) {
  FedTestDB t;
  t.Query("SET arrow_lossless_conversion = true");
  auto bytes = ArrowIpcFromQuery(t.con, "SELECT '1'::HUGEINT AS h, 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::UUID AS u");
  t.Query("SET arrow_lossless_conversion = false");
  SignedGetStreamResult result(t, bytes);
  auto columns = result.ArrivedColumns();
  Check(columns.size() == 2 && !columns[0].second.empty() && !columns[1].second.empty(),
        "lossless export tags both fields: [" + (columns.empty() ? string() : columns[0].second) + "]");
  RegisterBytesRef(t, "fedref_tagged", bytes, Declared{{"h", LogicalType::HUGEINT}, {"u", LogicalType::UUID}});
  CheckEq(t.Rows("SELECT h, typeof(h), typeof(u) FROM fedref_tagged").at(0), "1|HUGEINT|UUID",
          "tagged fields are restored by arrow_scan itself");
}

FED_TEST(StreamWriterTaggedUhugeintReadsExact) {
  FedTestDB t;
  t.Query("SET arrow_lossless_conversion = true");
  auto bytes = ArrowIpcFromQuery(t.con, TwoUhugeintRows("u, [u] AS lu"));
  t.Query("SET arrow_lossless_conversion = false");
  auto arrived = SchemaOfBytes(bytes);
  CheckEq(MetadataValue(*arrived.children[0], "ARROW:extension:name") + "|" +
              MetadataValue(*arrived.children[1]->children[0], "ARROW:extension:name"),
          "arrow.opaque|arrow.opaque",
          "the lossless export tags the field and the list item as the Athena writer does");
  SignedGetStreamResult result(t, bytes);
  ArrowSchemaWrapper bound;
  FederationStreamResult::GetSchema(reinterpret_cast<ArrowArrayStream*>(result.Handle()), bound.arrow_schema);
  const auto same_bytes = [](const ArrowSchema& a, const ArrowSchema& b) {
    const auto size = ArrowMetadataSizeOf(a.metadata);
    return size == ArrowMetadataSizeOf(b.metadata) &&
           std::memcmp(a.metadata, b.metadata, NumericCast<size_t>(size)) == 0;
  };
  Check(same_bytes(*arrived.children[0], *bound.arrow_schema.children[0]) &&
            same_bytes(*arrived.children[1]->children[0], *bound.arrow_schema.children[1]->children[0]),
        "the schema the scan binds carries both tagged fields' metadata byte for byte as they arrived");
  arrived.release(&arrived);
  RegisterBytesRef(t, "fedref_tagged_uh", bytes);
  const auto read = [](const string& ref) {
    return "SELECT typeof(u), u, typeof(lu), lu[1] FROM " + ref + " ORDER BY u";
  };
  const string want = "UHUGEINT|" + TwoToThe127() + "|UHUGEINT[]|" + TwoToThe127() + ";UHUGEINT|" + UhugeintMax() +
                      "|UHUGEINT[]|" + UhugeintMax();
  CheckEq(Joined(t.Rows(read("fedref_tagged_uh"))), want,
          "both values past the signed range read exact, top level and list item");
  t.Query("PREPARE tagged_uh AS " + read("fedref_tagged_uh"));
  CheckEq(Joined(t.Rows("EXECUTE tagged_uh")) + ";" + Joined(t.Rows("EXECUTE tagged_uh")), want + ";" + want,
          "the same read through PREPARE and EXECUTE twice still reads exact");
  RegisterBytesRef(t, "fedref_tagged_uh_declared", bytes,
                   Declared{{"u", LogicalType::UHUGEINT}, {"lu", LogicalType::LIST(LogicalType::UHUGEINT)}});
  CheckEq(Joined(t.Rows(read("fedref_tagged_uh_declared"))), want,
          "a catalog-declared UHUGEINT over the tagged wire reads the same through the type-recovery pass");
}

FED_TEST(StreamUhugeintOverDecimal128IsRestatedExact) {
  FedTestDB t;
  auto bytes = ArrowIpcFromQuery(t.con, TwoUhugeintRows("u"));
  auto arrived = SchemaOfBytes(bytes);
  CheckEq(string(arrived.children[0]->format), "d:38,0",
          "without lossless conversion the engine sends UHUGEINT as decimal128(38,0), the pre-flip wire shape");
  arrived.release(&arrived);
  RegisterBytesRef(t, "fedref_declared_uh", bytes, Declared{{"u", LogicalType::UHUGEINT}});
  RegisterBytesRef(t, "fedref_spelled_uh", bytes);
  const string want = "UHUGEINT|" + TwoToThe127() + ";UHUGEINT|" + UhugeintMax();
  CheckEq(Joined(t.Rows("SELECT typeof(u), u FROM fedref_declared_uh ORDER BY u")), want,
          "a catalog UHUGEINT restates decimal128(38,0) as fixed-size binary and both values read exact");
  CheckEq(Joined(t.Rows("SELECT typeof(u), u FROM fedref_spelled_uh ORDER BY u")), want,
          "the writer's UHUGEINT spelling restates the same way");
}

FED_TEST(StreamEstimateBecomesCardinality) {
  FedTestDB t;
  auto bytes = ArrowIpcFromQuery(t.con, "SELECT range AS i FROM range(3)");
  RegisterBytesRef(t, "fedref_est", bytes, Declared(), optional_idx(12345));
  auto plan = t.Rows("EXPLAIN SELECT * FROM fedref_est");
  string text;
  for (auto& line : plan) {
    text += line;
  }
  Check(Contains(text, "12,345 rows"), "the row estimate shows in the plan: " + text);
  RegisterBytesRef(t, "fedref_noest", bytes);
  CheckEq(t.Scalar("SELECT count(*) FROM fedref_noest"), "3", "no estimate still scans");
}

namespace {

struct ValidationView {
  ArrowArrayView view;
  explicit ValidationView(::ArrowType type) {
    ArrowArrayViewInitFromType(&view, type);
    view.null_count = 0;
  }
  ~ValidationView() { ArrowArrayViewReset(&view); }
};

template <class T, ::ArrowType type>
void CheckUnalignedNumeric(T value) {
  for (size_t displacement = 0; displacement < 8; ++displacement) {
    ValidationView owner(type);
    auto& view = owner.view;
    if (view.storage_type != type) {
      Check(false, "numeric view uses the requested storage type");
      return;
    }
    std::vector<uint8_t> storage(displacement + sizeof(T) * 2);
    std::memcpy(storage.data() + displacement + sizeof(T), &value, sizeof(T));
    view.offset = 1;
    view.length = 1;
    view.buffer_views[1].data.as_uint8 = storage.data() + displacement;
    view.buffer_views[1].size_bytes = sizeof(T) * 2;
    Check(ArrowArrayViewGetIntUnsafe(&view, 0) == 42, "signed getter handles a sliced unaligned value");
    Check(ArrowArrayViewGetUIntUnsafe(&view, 0) == 42, "unsigned getter handles a sliced unaligned value");
    Check(ArrowArrayViewGetDoubleUnsafe(&view, 0) == 42.0, "double getter handles a sliced unaligned value");
  }
}

template <class T>
void CheckUnalignedOffsets(::ArrowType text_type, ::ArrowType list_type) {
  for (size_t displacement = 0; displacement < 8; ++displacement) {
    std::vector<uint8_t> storage(displacement + sizeof(T) * 3);
    const T offsets[] = {0, 3, 7};
    std::memcpy(storage.data() + displacement, offsets, sizeof(offsets));
    ValidationView text(text_type);
    if (text.view.storage_type != text_type) {
      Check(false, "offset view uses the requested storage type");
      return;
    }
    text.view.offset = 1;
    text.view.length = 1;
    text.view.buffer_views[1].data.as_uint8 = storage.data() + displacement;
    text.view.buffer_views[1].size_bytes = sizeof(offsets);
    text.view.buffer_views[2].data.as_char = "abcdefg";
    text.view.buffer_views[2].size_bytes = 7;
    auto string = ArrowArrayViewGetStringUnsafe(&text.view, 0);
    auto bytes = ArrowArrayViewGetBytesUnsafe(&text.view, 0);
    Check(string.size_bytes == 4 && std::memcmp(string.data, "defg", 4) == 0,
          "string getter handles sliced unaligned offsets");
    Check(bytes.size_bytes == 4 && std::memcmp(bytes.data.data, "defg", 4) == 0,
          "bytes getter handles sliced unaligned offsets");
    ValidationView list(list_type);
    list.view.buffer_views[1] = text.view.buffer_views[1];
    Check(ArrowArrayViewListChildOffset(&list.view, 1) == 3, "list offset getter handles unaligned offsets");
  }
}

}

FED_TEST(NanoarrowEmptyArraysDoNotReadPartialOffsets) {
  for (auto type : {NANOARROW_TYPE_STRING, NANOARROW_TYPE_BINARY, NANOARROW_TYPE_LARGE_STRING,
                    NANOARROW_TYPE_LARGE_BINARY, NANOARROW_TYPE_LIST, NANOARROW_TYPE_MAP, NANOARROW_TYPE_LARGE_LIST}) {
    const size_t width =
        type == NANOARROW_TYPE_LARGE_STRING || type == NANOARROW_TYPE_LARGE_BINARY || type == NANOARROW_TYPE_LARGE_LIST
            ? 8
            : 4;
    for (size_t size = 0; size <= width; ++size) {
      ValidationView owner(type);
      auto& view = owner.view;
      if (type == NANOARROW_TYPE_LIST || type == NANOARROW_TYPE_MAP || type == NANOARROW_TYPE_LARGE_LIST) {
        Check(ArrowArrayViewAllocateChildren(&view, 1) == NANOARROW_OK, "allocate empty list child");
        ArrowArrayViewInitFromType(view.children[0], NANOARROW_TYPE_INT32);
        view.children[0]->null_count = 0;
      }
      std::unique_ptr<uint8_t[]> bytes(size ? new uint8_t[size]() : nullptr);
      view.buffer_views[1].data.as_uint8 = bytes.get();
      view.buffer_views[1].size_bytes = static_cast<int64_t>(size);
      ArrowError error = {};
      Check(ArrowArrayViewValidate(&view, NANOARROW_VALIDATION_LEVEL_FULL, &error) == NANOARROW_OK,
            "zero-length arrays accept empty, partial, and complete zero offsets without reading past allocation");
    }
  }
}

FED_TEST(NanoarrowOffsetBoundsRetainValidAndInvalidControls) {
  ValidationView owner(NANOARROW_TYPE_STRING);
  int32_t offsets[] = {0, 3};
  owner.view.length = 1;
  owner.view.buffer_views[1].data.as_int32 = offsets;
  owner.view.buffer_views[1].size_bytes = sizeof(offsets);
  owner.view.buffer_views[2].data.as_char = "abc";
  owner.view.buffer_views[2].size_bytes = 3;
  ArrowError error = {};
  Check(ArrowArrayViewValidate(&owner.view, NANOARROW_VALIDATION_LEVEL_FULL, &error) == NANOARROW_OK,
        "complete nonempty string offsets validate");
  owner.view.buffer_views[1].size_bytes = sizeof(int32_t) - 1;
  Check(ArrowArrayViewValidate(&owner.view, NANOARROW_VALIDATION_LEVEL_FULL, &error) != NANOARROW_OK,
        "nonempty array refuses short offsets");
  owner.view.buffer_views[1].size_bytes = sizeof(offsets);
  offsets[0] = -1;
  Check(ArrowArrayViewValidate(&owner.view, NANOARROW_VALIDATION_LEVEL_FULL, &error) != NANOARROW_OK,
        "complete negative first offset is still refused");
}

FED_TEST(NanoarrowGettersReadUnalignedSlicedValues) {
  CheckUnalignedNumeric<int16_t, NANOARROW_TYPE_INT16>(42);
  CheckUnalignedNumeric<uint16_t, NANOARROW_TYPE_UINT16>(42);
  CheckUnalignedNumeric<int32_t, NANOARROW_TYPE_INT32>(42);
  CheckUnalignedNumeric<uint32_t, NANOARROW_TYPE_UINT32>(42);
  CheckUnalignedNumeric<int64_t, NANOARROW_TYPE_INT64>(42);
  CheckUnalignedNumeric<uint64_t, NANOARROW_TYPE_UINT64>(42);
  CheckUnalignedNumeric<float, NANOARROW_TYPE_FLOAT>(42.0F);
  CheckUnalignedNumeric<double, NANOARROW_TYPE_DOUBLE>(42.0);
  CheckUnalignedNumeric<uint16_t, NANOARROW_TYPE_HALF_FLOAT>(0x5140);
  CheckUnalignedOffsets<int32_t>(NANOARROW_TYPE_STRING, NANOARROW_TYPE_LIST);
  CheckUnalignedOffsets<int64_t>(NANOARROW_TYPE_LARGE_STRING, NANOARROW_TYPE_LARGE_LIST);
  for (size_t displacement = 0; displacement < 8; ++displacement) {
    ValidationView owner(NANOARROW_TYPE_DENSE_UNION);
    std::vector<uint8_t> storage(displacement + sizeof(int32_t) * 2);
    const int32_t offset = 7;
    std::memcpy(storage.data() + displacement + sizeof(int32_t), &offset, sizeof(offset));
    owner.view.offset = 1;
    owner.view.buffer_views[1].data.as_uint8 = storage.data() + displacement;
    Check(ArrowArrayViewUnionChildOffset(&owner.view, 0) == 7, "dense union getter handles unaligned offsets");
  }
}

FED_TEST(NanoarrowBinaryViewGettersKeepInlineAndExternalStorage) {
  for (size_t displacement = 0; displacement < 8; ++displacement) {
    for (bool external : {false, true}) {
      ValidationView owner(NANOARROW_TYPE_STRING_VIEW);
      std::vector<uint8_t> storage(displacement + sizeof(ArrowBinaryView) * 2);
      ArrowBinaryView value = {};
      const void* buffers[] = {"_abcdefghijklm"};
      if (external) {
        value.ref.size = 13;
        value.ref.buffer_index = 0;
        value.ref.offset = 1;
        owner.view.variadic_buffers = buffers;
      } else {
        value.inlined.size = 3;
        std::memcpy(value.inlined.data, "abc", 3);
      }
      std::memcpy(storage.data() + displacement + sizeof(value), &value, sizeof(value));
      owner.view.offset = 1;
      owner.view.buffer_views[1].data.as_uint8 = storage.data() + displacement;
      auto bytes = ArrowArrayViewGetBytesUnsafe(&owner.view, 0);
      auto text = ArrowArrayViewGetStringUnsafe(&owner.view, 0);
      const int64_t size = external ? 13 : 3;
      Check(bytes.size_bytes == size && std::memcmp(bytes.data.data, "abcdefghijklm", size) == 0,
            "binary view bytes refer to the original inline or external storage");
      Check(text.size_bytes == size && std::memcmp(text.data, "abcdefghijklm", size) == 0,
            "binary view string refers to the original inline or external storage");
    }
  }
}
