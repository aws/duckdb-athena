// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "ipc_builder.hpp"
#include "mock_athena.hpp"

using namespace fedtest;
using std::string;

namespace {

FieldSpec BooleanField(bool byte) {
  FieldSpec field{
      "value", byte ? NANOARROW_TYPE_INT8 : NANOARROW_TYPE_BOOL, false, {}, {{"ATHENA:type_details", "BOOLEAN"}}};
  if (byte) {
    field.metadata.emplace_back("ARROW:extension:name", "arrow.bool8");
    field.metadata.emplace_back("ARROW:extension:metadata", "");
  }
  return field;
}

duckdb::vector<FieldSpec> BooleanColumns(bool byte, bool nested) {
  auto value = BooleanField(byte);
  if (nested) {
    value.name = "flag";
    value =
        FieldSpec{"value", NANOARROW_TYPE_STRUCT, false, {value}, {{"ATHENA:type_details", "STRUCT(flag BOOLEAN)"}}};
  }
  return {value, FieldSpec{"after", NANOARROW_TYPE_INT32, false, {}, {{"ATHENA:type_details", "INTEGER"}}}};
}

string BooleanStream(bool byte, bool nested, bool empty) {
  const string schema = SchemaMessageOf(BooleanColumns(byte, nested));
  if (empty) {
    return schema + Eos();
  }
  Int64Pairs nodes;
  duckdb::vector<string> buffers;
  if (nested) {
    nodes.emplace_back(5, 0);
    buffers.emplace_back();
  }
  nodes.emplace_back(5, 1);
  buffers.emplace_back("\x1b", 1);
  buffers.push_back(byte ? string("\x00\x01\x00\x02\x80", 5) : string("\x1a", 1));
  nodes.emplace_back(5, 0);
  buffers.emplace_back();
  buffers.push_back(Bytes<int32_t>(10) + Bytes<int32_t>(20) + Bytes<int32_t>(30) + Bytes<int32_t>(40) +
                    Bytes<int32_t>(50));
  return schema + EncodedRecordBatch(5, nodes, buffers, BodyEncoding::PLAIN) + Eos();
}

struct BooleanFixture {
  BooleanFixture(bool metadata_byte, bool nested) : athena(t) {
    athena.AddTable("sample",
                    Table("items", {{"value", nested ? "struct<flag:boolean>" : "boolean"}, {"after", "int"}}),
                    nested ? "SELECT {'flag': true} AS value, 10 AS after" : "SELECT true AS value, 10 AS after");
    FastPolling(t);
    AttachAthena(t);
    const auto metadata = BooleanStream(metadata_byte, nested, true);
    payload = BooleanStream(!metadata_byte, nested, false);
    athena.rewrite_stream = [this, metadata](const string& sql, const string&) {
      return Contains(sql, "\n) LIMIT 0") ? metadata : payload;
    };
  }

  string Query(bool nested) const {
    return string("SELECT ") + (nested ? "value.flag" : "value") +
           ", after FROM athena_query('ath', 'SELECT value, after FROM sample.items')";
  }

  FedTestDB t;
  MockAthena athena;
  string payload;
};

}

FED_TEST(BooleanStorageMetadataAndDataDecodeBothDirections) {
  for (bool metadata_byte : {false, true}) {
    for (bool nested : {false, true}) {
      BooleanFixture f(metadata_byte, nested);
      const auto query = f.Query(nested);
      f.t.Query("PREPARE bools AS " + query);
      Check(f.athena.Submissions().size() == 1, "preparation obtains only the metadata schema");
      for (bool data_byte : {!metadata_byte, metadata_byte, !metadata_byte}) {
        f.payload = BooleanStream(data_byte, nested, false);
        CheckEq(Joined(f.t.Rows("EXECUTE bools")), "false|10;true|20;NULL|30;true|40;true|50",
                "prepared execution decodes actual Boolean buffers, nulls and nonzero signed bytes");
      }
      f.payload = BooleanStream(!metadata_byte, nested, true);
      Check(f.t.Rows("EXECUTE bools").empty(), "an empty result retains the planned Boolean type");
      Check(f.athena.Submissions().size() == 5, "cache reuse submits only one data query per execution");
      f.payload = BooleanStream(!metadata_byte, nested, false);
      CheckEq(Joined(f.t.Rows("SELECT after, " + string(nested ? "value.flag" : "value") +
                              " FROM athena_query('ath', 'SELECT value, after FROM sample.items')")),
              "10|false;20|true;30|NULL;40|true;50|true", "reordered projection preserves neighboring columns");
    }
  }
}

FED_TEST(BooleanStorageMetadataRefusesNoncanonicalArrivals) {
  duckdb::vector<FieldSpec> invalid;
  auto field = BooleanField(true);
  field.metadata = {{"ATHENA:type_details", "BOOLEAN"}};
  invalid.push_back(field);
  field = BooleanField(true);
  field.metadata[1].second = "custom.bool8";
  invalid.push_back(field);
  field = BooleanField(true);
  field.metadata[2].second = "{}";
  invalid.push_back(field);
  field = BooleanField(true);
  field.type = NANOARROW_TYPE_INT16;
  invalid.push_back(field);
  field = BooleanField(false);
  field.name = "renamed";
  invalid.push_back(field);
  for (const auto& arrived : invalid) {
    BooleanFixture f(false, false);
    f.t.Query("PREPARE bools AS " + f.Query(false));
    auto fields = BooleanColumns(false, false);
    fields[0] = arrived;
    f.payload = SchemaMessageOf(fields) + Eos();
    auto result = f.t.con.Query("EXECUTE bools");
    Check(result->HasError(), "a noncanonical or renamed field is refused even when no rows arrive");
  }
}
