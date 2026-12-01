// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "duckdb/catalog/catalog_entry.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/parser/qualified_name.hpp"

namespace duckdb {
class ClientContext;
class FederationCatalog;
class QueryNode;
class SQLStatement;

string NameTheDatabaseRemedy(const Identifier& catalog_name, const Identifier& table_name);

CatalogType DdlEntryKind(const SQLStatement& statement);

optional_ptr<QualifiedName> DdlQualifiedName(SQLStatement& statement);

void SplitRemoteCatalogNames(const FederationCatalog& catalog, QueryNode& node,
                             optional_ptr<ClientContext> context = nullptr, bool refuse_dotted_database = true);

void SplitRemoteCatalogNames(const FederationCatalog& catalog, SQLStatement& statement,
                             optional_ptr<ClientContext> context = nullptr);

void ResolveRemoteTableNames(const FederationCatalog& catalog, ClientContext& context, QueryNode& node,
                             bool qualify_catalog = false);

QualifiedName TableShadowedByCte(const FederationCatalog& catalog, const QueryNode& node);

string RemoteNameRefusal(const FederationCatalog& catalog, const QueryNode& node);

string WholeRowRefusal(const FederationCatalog& catalog, const QueryNode& node);

}
