// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "aws/glue_client.hpp"

#include "aws/athena_client.hpp"
#include "aws/credentials.hpp"
#include "aws/endpoint_validation.hpp"
#include "aws/json_document.hpp"
#include "aws/sigv4.hpp"
#include "diagnostics/failure.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/main/database.hpp"
#include "engine/catalog.hpp"
#include "settings/attach_options.hpp"
#include "source/type_registry.hpp"
#include "transport/http_transport.hpp"
#include "yyjson.hpp"

namespace duckdb {

void FederationGlueTypeToDuckDB(FederationGlueColumn& column) {
  const auto resolved = AthenaResolveTypeSpelling(column.glue_type);
  column.mapped = resolved.recognized;
  column.ambiguous = resolved.ambiguous;
  if (column.mapped) {
    column.type = resolved.type;
  }
}

string FederationGlueDefaultEndpoint(const string& region) { return "https://glue." + region + ".amazonaws.com"; }

namespace {

string GlueCall(ClientContext& context, const string& region, const string& endpoint, const string& operation,
                const string& body, FederationCredentialProvider& credentials) {
  auto capability = FederationHttpCapabilities(*context.db);
  if (!capability.tls || !capability.post) {
    throw FederationError<InvalidConfigurationException>(
        FederationOperation::GLUE,
        "could not reach Glue at %s: the installed HTTP client '%s' supplies neither TLS nor POST. Run "
        "LOAD httpfs first.",
        endpoint, capability.util_name);
  }

  const FederationCaCertFileSnapshot ca_cert_file(context);
  const auto sent = FederationSendSigned(context, credentials, [&](const FederationAwsCredentials& signer) {
    return FederationSignedJsonRpc(context, endpoint, GLUE_SERVICE, region, "AWSGlue." + operation, body, signer,
                                   nullptr, FederationTransportRetries::DUCKDB, &ca_cert_file);
  });
  return FederationJsonRpcBody(context, GLUE_SERVICE, operation, region, endpoint, sent);
}

}

vector<string> FederationGlueGetCatalogs(ClientContext& context, const string& region, const string& endpoint,
                                         const string& parent_catalog_id, FederationCredentialProvider& credentials) {
  constexpr idx_t MAX_GLUE_CATALOG_PAGES = 1000;
  vector<string> names;
  string next_token;
  for (idx_t page = 0; page < MAX_GLUE_CATALOG_PAGES; page++) {
    string body = "{\"ParentCatalogId\":\"" + FederationCatalog::JsonEscape(parent_catalog_id) + "\"";
    if (!next_token.empty()) {
      body += ",\"NextToken\":\"" + FederationCatalog::JsonEscape(next_token) + "\"";
    }
    body += "}";
    const auto response = GlueCall(context, region, endpoint, "GetCatalogs", body, credentials);
    JsonDocument doc(response, "glue:GetCatalogs");
    auto* list = duckdb_yyjson::yyjson_obj_get(doc.root, "CatalogList");
    if (list && duckdb_yyjson::yyjson_is_arr(list)) {
      size_t idx, max;
      duckdb_yyjson::yyjson_val* entry;
      yyjson_arr_foreach(list, idx, max, entry) {
        if (!duckdb_yyjson::yyjson_is_obj(entry)) {
          continue;
        }

        auto name = ReadString(entry, "Name");
        if (!name.empty()) {
          names.push_back(std::move(name));
        }
      }
    }
    next_token = ReadString(doc.root, "NextToken");
    if (next_token.empty()) {
      return names;
    }
  }
  throw FederationError<IOException>(
      FederationOperation::GLUE,
      "glue:GetCatalogs at %s was still returning a NextToken after %llu pages under parent '%s', so "
      "paging stopped",
      endpoint, static_cast<unsigned long long>(MAX_GLUE_CATALOG_PAGES), parent_catalog_id);
}

}
