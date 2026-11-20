// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

// Definitions for arrow_helpers.hpp.

#include "arrow_helpers.hpp"

#include "duckdb/function/replacement_scan.hpp"
#include "duckdb/main/config.hpp"
#include "nanoarrow/nanoarrow_ipc.h"

using namespace duckdb;
using std::string;

namespace fedtest {

namespace {

//! The factories of one database, carried as its replacement scan's data.
struct RefFactories : public ReplacementScanData {
  std::map<string, RefFactory> factories;
};

unique_ptr<TableRef> FedRefReplacement(ClientContext& context, ReplacementScanInput& input,
                                       optional_ptr<ReplacementScanData> data) {
  auto& factories = data->Cast<RefFactories>().factories;
  auto entry = factories.find(input.table_name);
  if (entry == factories.end()) {
    return nullptr;
  }
  return entry->second(context);
}

const char* const SIGNED_GET_URL = "https://fedtest.invalid/stream";

}  // namespace

SignedGetStreamResult::SignedGetStreamResult(FedTestDB& t, const string& bytes, const string& sql)
    : FederationStreamResult(t.Context(), SIGNED_GET_URL, sql, 1 << 20) {
  t.http->SetHandler([bytes](const RecordedRequest&) {
    FakeResponse response;
    response.body = bytes;
    response.headers.emplace_back("Content-Length", std::to_string(bytes.size()));
    return response;
  });
}

unique_ptr<FederationFragmentStream> SignedGetStreamResult::OpenFragmentStream(bool schema_only, const string&) {
  FederationSignedGetRequest request;
  request.url = SIGNED_GET_URL;
  request.label = "the synthetic result stream";
  request.params = UnpinnedParams(*context_, request.url);
  return make_uniq<FederationFragmentStream>(*context_, std::move(request), queue_max_bytes_, DecodeThreads(),
                                             DecodeBudgetBytes(), schema_only);
}

ArrowSchema SchemaOfBytes(const string& bytes) {
  ArrowBuffer buffer;
  ArrowBufferInit(&buffer);
  if (ArrowBufferAppend(&buffer, bytes.data(), NumericCast<int64_t>(bytes.size())) != NANOARROW_OK) {
    ArrowBufferReset(&buffer);
    throw std::runtime_error("SchemaOfBytes: out of memory copying the IPC bytes");
  }
  ArrowIpcInputStream input;
  if (ArrowIpcInputStreamInitBuffer(&input, &buffer) != NANOARROW_OK) {
    ArrowBufferReset(&buffer);
    throw std::runtime_error("SchemaOfBytes: could not open the IPC bytes");
  }
  ArrowArrayStream stream;
  if (ArrowIpcArrayStreamReaderInit(&stream, &input, nullptr) != NANOARROW_OK) {
    input.release(&input);
    throw std::runtime_error("SchemaOfBytes: could not initialise the IPC reader");
  }
  ArrowSchema schema;
  const int code = stream.get_schema(&stream, &schema);
  const string error = code == NANOARROW_OK ? string() : string(stream.get_last_error(&stream));
  ArrowArrayStreamRelease(&stream);
  if (code != NANOARROW_OK) {
    throw std::runtime_error("SchemaOfBytes: " + error);
  }
  return schema;
}

ArrowSchema SchemaOfQuery(FedTestDB& t, const string& sql) { return SchemaOfBytes(ArrowIpcFromQuery(t.con, sql)); }

string MetadataValue(const ArrowSchema& field, const string& key) {
  if (!field.metadata) {
    return string();
  }
  ArrowStringView value = ArrowCharView(nullptr);
  ArrowMetadataGetValue(field.metadata, ArrowCharView(key.c_str()), &value);
  return value.data ? string(value.data, static_cast<size_t>(value.size_bytes)) : string();
}

void PublishSchemaFor(FedTestDB& t, BareStreamResult& result, const string& sql) {
  auto schema = SchemaOfQuery(t, sql);
  t.Context()
      .registered_state->GetOrCreate<FederationArrowResults>(FederationArrowResults::StateKey())
      ->PublishSchema(result.CacheKey(), schema, nullptr);
  schema.release(&schema);
}

void RegisterRef(FedTestDB& t, const string& name, RefFactory factory) {
  if (!t.ref_scan_data) {
    auto data = make_uniq<RefFactories>();
    t.ref_scan_data = data.get();
    duckdb::DBConfig::GetConfig(t.Instance()).replacement_scans.emplace_back(&FedRefReplacement, std::move(data));
  }
  t.ref_scan_data->Cast<RefFactories>().factories[name] = std::move(factory);
}

void RegisterBytesRef(FedTestDB& t, const string& name, const string& bytes,
                      case_insensitive_map_t<LogicalType> declared, optional_idx rows) {
  RegisterRef(t, name, [&t, name, bytes, declared, rows](duckdb::ClientContext& context) {
    return duckdb::MakeArrowIpcStreamScanRef(
        context, make_uniq<SignedGetStreamResult>(t, bytes, "SELECT '" + name + "'"), declared, rows);
  });
}

idx_t FirstHandleOf(duckdb::TableRef& ref) {
  if (ref.type != TableReferenceType::TABLE_FUNCTION) {
    return 0;
  }
#if defined(FEDERATION_DUCKDB_ARROW_SCAN_FACTORY)
  auto* factory = dynamic_cast<FederationArrowScanFactory*>(ref.Cast<TableFunctionRef>().bind_info.get());
  return factory ? NumericCast<idx_t>(factory->Handle()) : 0;
#else
  auto text = ref.ToString();
  auto pos = text.find('(');
  if (pos == string::npos) {
    return 0;
  }
  try {
    return static_cast<idx_t>(std::stoull(text.substr(pos + 1), nullptr, 0));
  } catch (std::exception&) {
    return 0;
  }
#endif
}

}  // namespace fedtest
