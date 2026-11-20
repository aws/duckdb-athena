// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "source/remote_source.hpp"

#include <mutex>

#include "diagnostics/failure.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/parser/sql_statement.hpp"

namespace duckdb {

namespace {

struct RegisteredSource {
  string kind;
  std::function<bool(const string&)> claims;
  FedRemoteSourceFactory factory;
};

struct SourceRegistry {
  static SourceRegistry& Get() {
    static SourceRegistry registry;
    return registry;
  }
  std::mutex lock;
  vector<RegisteredSource> sources;
};

}

void FedRegisterRemoteSource(string kind, std::function<bool(const string&)> claims, FedRemoteSourceFactory factory) {
  auto& registry = SourceRegistry::Get();
  std::lock_guard<std::mutex> guard(registry.lock);
  for (auto& existing : registry.sources) {
    if (existing.kind == kind) {
      return;
    }
  }
  registry.sources.push_back(RegisteredSource{std::move(kind), std::move(claims), std::move(factory)});
}

unique_ptr<TableRef> FedRemoteSource::ShipStatement(ClientContext&, const string& catalog_name, const string&, bool,
                                                    FederationStatementResult, const FederationDdlTable&) const {
  throw FederationError<NotImplementedException>(
      FederationOperation::QUERY, "catalog \"%s\" is a %s source and cannot run a statement", catalog_name, Kind());
}

FederationExecuteOutcome FedRemoteSource::ExecuteStatement(optional_ptr<ClientContext>, const string&,
                                                           const string&) const {
  FederationExecuteOutcome outcome;
  outcome.error = StringUtil::Format("a %s source has no verb for running a statement", Kind());
  return outcome;
}

string FedRemoteSource::RenderFragment(const QueryNode& node) const { return node.ToString(); }

string FedRemoteSource::RenderStatement(const SQLStatement& statement) const { return statement.ToString(); }

TableFunction FedRemoteSource::ProvideTableScan(ClientContext&, const string&, const string&, TableCatalogEntry&,
                                                unique_ptr<FunctionData>&, optional_ptr<const BoundAtClause>) {
  throw FederationError<InternalException>(FederationOperation::SCAN, "this source declares no table scan of its own");
}

unique_ptr<FedRemoteSource> FedCreateRemoteSource(FederationCatalog& catalog, const string& endpoint,
                                                  optional_ptr<ClientContext> context,
                                                  optional_ptr<const unordered_map<string, Value>> options) {
  auto& registry = SourceRegistry::Get();
  vector<RegisteredSource> sources;
  {
    std::lock_guard<std::mutex> guard(registry.lock);
    sources = registry.sources;
  }
  optional_ptr<RegisteredSource> catch_all;
  for (auto& source : sources) {
    if (!source.claims(endpoint)) {
      continue;
    }
    if (source.claims("")) {
      catch_all = &source;
      continue;
    }
    return source.factory(catalog, endpoint, context, options);
  }
  if (catch_all) {
    return catch_all->factory(catalog, endpoint, context, options);
  }
  throw FederationError<InvalidInputException>(FederationOperation::ATTACH,
                                               "the path '%s' is not an athena:// path. Spell it athena://<region> or "
                                               "athena://<region>/<workgroup>.",
                                               endpoint);
}

}
