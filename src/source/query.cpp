// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "source/query.hpp"

#include "aws/athena_client.hpp"
#include "diagnostics/failure.hpp"
#include "duckdb/catalog/catalog.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/function/table_function.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/parser/literal.hpp"
#include "engine/catalog.hpp"
#include "engine/write.hpp"
#include "settings/attach_options.hpp"
#include "source/athena_source.hpp"
#include "source/result_source.hpp"

namespace duckdb {

namespace {

constexpr idx_t ATHENA_EXECUTION_PARAMETER_MAX_CHARS = 1024;

[[noreturn]] void RefuseNotAnAthenaCatalog(const char* function, const string& catalog_name, const string& found) {
  throw FederationError<BinderException>(
      FederationOperation::QUERY,
      "%s's first argument \"%s\" is %s, not an attached Athena catalog. ATTACH one with "
      "ATTACH 'athena://<region>' AS <alias> (TYPE athena) and pass <alias>.",
      function, catalog_name, found);
}

[[noreturn]] void RefuseParameter(idx_t position, const string& why) {
  throw FederationError<BinderException>(
      FederationOperation::QUERY,
      "athena_query parameter %llu %s. Cast it in SQL to BOOLEAN, TINYINT, SMALLINT, INTEGER, BIGINT, "
      "FLOAT, DOUBLE, DECIMAL, VARCHAR, BLOB, DATE, TIME, TIMESTAMP, TIMESTAMP WITH TIME ZONE or an array of these, "
      "within %llu code points.",
      static_cast<unsigned long long>(position), why,
      static_cast<unsigned long long>(ATHENA_EXECUTION_PARAMETER_MAX_CHARS));
}

bool ScalarParameterType(const LogicalType& type) {
  if (!type.GetAlias().empty()) {
    return false;
  }
  switch (type.id()) {
    case LogicalTypeId::SQLNULL:
    case LogicalTypeId::BOOLEAN:
    case LogicalTypeId::TINYINT:
    case LogicalTypeId::SMALLINT:
    case LogicalTypeId::INTEGER:
    case LogicalTypeId::BIGINT:
    case LogicalTypeId::FLOAT:
    case LogicalTypeId::DOUBLE:
    case LogicalTypeId::DECIMAL:
    case LogicalTypeId::VARCHAR:
    case LogicalTypeId::BLOB:
    case LogicalTypeId::DATE:
    case LogicalTypeId::TIME:
    case LogicalTypeId::TIMESTAMP:
    case LogicalTypeId::TIMESTAMP_TZ:
      return true;
    default:
      return false;
  }
}

void RefuseUnsendable(idx_t position, const Value& value) {
  if (value.IsNull()) {
    return;
  }
  const auto& type = value.type();
  bool supported = ScalarParameterType(type);
  if (type.GetAlias().empty() && (type.id() == LogicalTypeId::LIST || type.id() == LogicalTypeId::ARRAY)) {
    supported = ScalarParameterType(type.id() == LogicalTypeId::LIST ? ListType::GetChildType(type)
                                                                     : ArrayType::GetChildType(type));
  }
  if (type.id() == LogicalTypeId::DATE) {
    supported = supported && Value::IsFinite(value.GetValueUnsafe<date_t>());
  } else if (type.id() == LogicalTypeId::TIMESTAMP || type.id() == LogicalTypeId::TIMESTAMP_TZ) {
    supported = supported && Value::IsFinite(value.GetValueUnsafe<timestamp_t>());
  }
  if (!supported) {
    RefuseParameter(position, "is " + type.ToString() + " " + value.ToString());
  }
  if (type.id() == LogicalTypeId::VARCHAR && StringValue::Get(value).find('\0') != string::npos) {
    RefuseParameter(position, "holds a NUL character");
  }
}

string ParameterLiteral(const Value& value, idx_t position) {
  RefuseUnsendable(position, value);
  if (value.IsNull()) {
    return Literal::Null().ToString();
  }
  switch (value.type().id()) {
    case LogicalTypeId::BOOLEAN:
      return Literal::Boolean(BooleanValue::Get(value)).ToString();
    case LogicalTypeId::VARCHAR:
      return Literal::String(StringValue::Get(value)).ToString();
    case LogicalTypeId::BLOB: {
      const char* digits = "0123456789abcdef";
      string literal = "BLOB '";
      for (unsigned char byte : StringValue::Get(value)) {
        literal += "\\x";
        literal += digits[byte >> 4];
        literal += digits[byte & 15];
      }
      return literal + "'";
    }
    case LogicalTypeId::LIST:
    case LogicalTypeId::ARRAY: {
      const auto& elements =
          value.type().id() == LogicalTypeId::LIST ? ListValue::GetChildren(value) : ArrayValue::GetChildren(value);
      vector<string> literals;
      for (const auto& element : elements) {
        literals.push_back(ParameterLiteral(element, position));
      }
      auto literal = "[" + StringUtil::Join(literals, ", ") + "]";
      const auto& child = value.type().id() == LogicalTypeId::LIST ? ListType::GetChildType(value.type())
                                                                   : ArrayType::GetChildType(value.type());
      if (child.id() != LogicalTypeId::SQLNULL) {
        literal = "CAST(" + literal + " AS " + value.type().ToString() + ")";
      }
      return literal;
    }
    default:
      break;
  }
  auto text = value.ToString();
  if (value.type().id() == LogicalTypeId::FLOAT || value.type().id() == LogicalTypeId::DOUBLE) {
    if (text == "inf") {
      text = "Infinity";
    } else if (text == "-inf") {
      text = "-Infinity";
    } else if (text == "nan") {
      text = "NaN";
    }
  }
  return "CAST(" + Literal::String(text).ToString() + " AS " + value.type().ToString() + ")";
}

idx_t CodePoints(const string& text) {
  idx_t count = 0;
  for (unsigned char c : text) {
    count += (c & 0xC0) != 0x80;
  }
  return count;
}

vector<string> ExecutionParameters(const vector<Value>& inputs) {
  vector<string> rendered;
  for (idx_t i = 2; i < inputs.size(); i++) {
    rendered.push_back(ParameterLiteral(inputs[i], i - 1));
    const auto chars = CodePoints(rendered.back());
    if (chars > ATHENA_EXECUTION_PARAMETER_MAX_CHARS) {
      RefuseParameter(i - 1, StringUtil::Format("renders to %llu code points", static_cast<unsigned long long>(chars)));
    }
  }
  return rendered;
}

struct EngineReads {
  bool engine_version_3;
  bool duckdb;
};

EngineReads ReadsUnderEachEngine(ClientContext& context, const string& sql, const char* purpose) {
  return {FederationAthenaSelectsOnly(context, AthenaEngineVersion::V3, sql, purpose),
          FederationAthenaSelectsOnly(context, AthenaEngineVersion::V4, sql, purpose)};
}

bool ReadsUnderBothEngines(ClientContext& context, const string& sql) {
  const auto reads = ReadsUnderEachEngine(context, sql, "the clear decision");
  return reads.engine_version_3 && reads.duckdb;
}

void RequireReadOnlyUnderBothEngines(ClientContext& context, const string& catalog_name, const string& sql) {
  const auto reads = ReadsUnderEachEngine(context, sql, "the read-only check");
  if (reads.engine_version_3 != reads.duckdb) {
    throw FederationError<BinderException>(
        FederationOperation::QUERY,
        "catalog \"%s\" is attached read-only, and this statement reads as nothing but SELECTs under "
        "only one of %s, where a block comment ends at the first */, and %s, where block comments nest. Rewrite it so "
        "both engines read the same statement, avoiding nested or unterminated block comments and comment markers "
        "inside DuckDB-only quoting.",
        catalog_name, string(ATHENA_ENGINE_VERSION_3), string(ATHENA_ENGINE_DUCKDB));
  }
  if (!reads.duckdb) {
    throw FederationError<BinderException>(
        FederationOperation::QUERY,
        "catalog \"%s\" is attached read-only, and this statement is not one DuckDB can parse as nothing "
        "but SELECTs. Re-attach without READ_ONLY to run it.",
        catalog_name);
  }
}

struct PassthroughStatement {
  string catalog_name;
  string sql;
};

PassthroughStatement PassthroughArguments(const char* function, const vector<Value>& inputs) {
  if (inputs[0].IsNull() || inputs[1].IsNull()) {
    throw FederationError<BinderException>(FederationOperation::QUERY, "%s parameters cannot be NULL", function);
  }
  PassthroughStatement statement;
  statement.catalog_name = StringValue::Get(inputs[0].DefaultCastAs(LogicalType::VARCHAR));
  statement.sql = StringValue::Get(inputs[1].DefaultCastAs(LogicalType::VARCHAR));
  StringUtil::Trim(statement.sql);
  if (statement.sql.empty()) {
    throw FederationError<BinderException>(FederationOperation::QUERY, "%s was given an empty statement", function);
  }
  return statement;
}

FederationCatalog& AthenaCatalogFor(ClientContext& context, const char* function,
                                    const PassthroughStatement& statement) {
  auto& catalog = Catalog::GetCatalog(context, Identifier(statement.catalog_name));
  if (!StringUtil::CIEquals(catalog.GetCatalogType(), "athena")) {
    RefuseNotAnAthenaCatalog(function, statement.catalog_name, "a " + catalog.GetCatalogType() + " catalog");
  }
  auto& federation = catalog.Cast<FederationCatalog>();
  if (federation.SourceKind() != "athena") {
    RefuseNotAnAthenaCatalog(function, statement.catalog_name, "a " + federation.SourceKind() + " source");
  }
  if (federation.GetAttached().IsReadOnly()) {
    RequireReadOnlyUnderBothEngines(context, statement.catalog_name, statement.sql);
  }
  return federation;
}

AthenaRemoteSource& RequireAthenaSource(FederationCatalog& catalog, const char* refusal) {
  auto* source = dynamic_cast<AthenaRemoteSource*>(&catalog.Source());
  if (!source) {
    throw FederationError<BinderException>(FederationOperation::QUERY, refusal);
  }
  return *source;
}

unique_ptr<TableRef> AthenaQueryBindReplace(ClientContext& context, TableFunctionBindInput& input) {
  const auto statement = PassthroughArguments("athena_query", input.inputs);
  auto& federation = AthenaCatalogFor(context, "athena_query", statement);
  if (input.inputs.size() == 2) {
    return federation.ExecutePassthrough(context, statement.sql, {});
  }
  RequireAthenaSource(federation, "athena_query execution parameters need an Athena catalog");
  return federation.ExecutePassthrough(context, statement.sql, ExecutionParameters(input.inputs));
}

unique_ptr<TableRef> AthenaExecuteBindReplace(ClientContext& context, TableFunctionBindInput& input) {
  const auto statement = PassthroughArguments("athena_execute", input.inputs);
  auto& catalog = AthenaCatalogFor(context, "athena_execute", statement);
  auto& source = RequireAthenaSource(catalog, "athena_execute needs an Athena catalog");
  const bool clears = !catalog.GetAttached().IsReadOnly() && !ReadsUnderBothEngines(context, statement.sql);
  return source.RunStatement(context, statement.sql, FederationStatementResult::STATEMENT_COUNT,
                             clears ? catalog.GetName().GetIdentifierName() : string());
}

}

void RegisterFederationAthenaQueryFunction(ExtensionLoader& loader) {
  TableFunction athena_query("athena_query",
                             FunctionSignature()
                                 .AddPositionalOnly("catalog", LogicalType::VARCHAR)
                                 .AddPositionalOnly("sql", LogicalType::VARCHAR)
                                 .AddArgs("parameters", LogicalType::ANY),
                             nullptr, nullptr);
  athena_query.bind_replace = AthenaQueryBindReplace;
  loader.RegisterFunction(athena_query);
  TableFunction athena_execute("athena_execute",
                               FunctionSignature()
                                   .AddPositionalOnly("catalog", LogicalType::VARCHAR)
                                   .AddPositionalOnly("sql", LogicalType::VARCHAR),
                               nullptr, nullptr);
  athena_execute.bind_replace = AthenaExecuteBindReplace;
  loader.RegisterFunction(athena_execute);
}

}
