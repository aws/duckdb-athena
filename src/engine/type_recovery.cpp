// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "engine/type_recovery.hpp"

#include "duckdb/common/type_visitor.hpp"
#include "duckdb/parser/expression/cast_expression.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/expression/constant_expression.hpp"
#include "duckdb/parser/expression/function_expression.hpp"
#include "duckdb/parser/query_node/select_node.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "source/type_registry.hpp"

namespace duckdb {

namespace {

unique_ptr<ParsedExpression> Substr(unique_ptr<ParsedExpression> arg, int64_t start, int64_t len) {
  vector<unique_ptr<ParsedExpression>> args;
  args.push_back(std::move(arg));
  args.push_back(ConstantExpression::FromValue(Value::BIGINT(start)));
  args.push_back(ConstantExpression::FromValue(Value::BIGINT(len)));
  return make_uniq<FunctionExpression>("substr", std::move(args));
}

unique_ptr<ParsedExpression> SubstrFrom(unique_ptr<ParsedExpression> arg, unique_ptr<ParsedExpression> start) {
  vector<unique_ptr<ParsedExpression>> args;
  args.push_back(std::move(arg));
  args.push_back(std::move(start));
  return make_uniq<FunctionExpression>("substr", std::move(args));
}

unique_ptr<ParsedExpression> Add(unique_ptr<ParsedExpression> l, unique_ptr<ParsedExpression> r) {
  vector<unique_ptr<ParsedExpression>> args;
  args.push_back(std::move(l));
  args.push_back(std::move(r));
  return make_uniq<FunctionExpression>("+", std::move(args));
}

unique_ptr<ParsedExpression> Mul(unique_ptr<ParsedExpression> l, int64_t k) {
  vector<unique_ptr<ParsedExpression>> args;
  args.push_back(std::move(l));
  args.push_back(ConstantExpression::FromValue(Value::BIGINT(k)));
  return make_uniq<FunctionExpression>("*", std::move(args));
}

unique_ptr<ParsedExpression> RecoverBit(const string& column) {
  auto as_text = [&column]() -> unique_ptr<ParsedExpression> {
    return make_uniq<CastExpression>(
        LogicalType::VARCHAR,
        make_uniq<CastExpression>(LogicalType::BIT, make_uniq<ColumnRefExpression>(Identifier(column))));
  };

  auto bit_at = [&as_text](int64_t pos) -> unique_ptr<ParsedExpression> {
    return make_uniq<CastExpression>(LogicalType::INTEGER, Substr(as_text(), pos, 1));
  };
  auto padding = Add(Add(Mul(bit_at(6), 4), Mul(bit_at(7), 2)), bit_at(8));

  auto start = Add(ConstantExpression::FromValue(Value::BIGINT(9)), std::move(padding));
  return make_uniq<CastExpression>(LogicalType::BIT, SubstrFrom(as_text(), std::move(start)));
}

unique_ptr<ParsedExpression> RecoveryExpression(const string& column, const LogicalType& declared) {
  const auto recovery = AthenaDecisionsOf(declared.id()).recovery;
  if (recovery == AthenaTypeRecovery::BIT_BYTES) {
    return RecoverBit(column);
  }
  if (recovery != AthenaTypeRecovery::NONE || NeedsTextForm(declared)) {
    return make_uniq<CastExpression>(declared, make_uniq<ColumnRefExpression>(Identifier(column)));
  }
  return nullptr;
}

}  // namespace

const LogicalType* LookupDeclaredType(const string& arrived, const DeclaredTypeMap& declared) {
  const auto found = FindDeclaredName(arrived, declared);
  return found == declared.end() ? nullptr : &found->second;
}

bool NeedsTextForm(const LogicalType& type) {
  return TypeVisitor::Contains(type, [](const LogicalType& node) {
    return AthenaDecisionsOf(node.id()).text_request == AthenaTextRequest::EVERY_FRAGMENT;
  });
}

bool TextFormRecoverable(const LogicalType& type) {
  return AthenaDecisionsOf(type.id()).recovery == AthenaTypeRecovery::TEXT && type.GetAlias().empty();
}

bool IsRecoverableType(const LogicalType& type) {
  return TypeVisitor::Contains(
      type, [](const LogicalType& node) { return AthenaDecisionsOf(node.id()).recovery != AthenaTypeRecovery::NONE; });
}

namespace {

vector<unique_ptr<ParsedExpression>> BuildRecoveryProjection(const vector<pair<string, string>>& arrived,
                                                             const DeclaredTypeMap& declared) {
  vector<unique_ptr<ParsedExpression>> projection;
  projection.reserve(arrived.size());
  bool any_recovered = false;

  for (const auto& entry : arrived) {
    const auto& name = entry.first;
    unique_ptr<ParsedExpression> expr;
    const bool restored_by_extension = !entry.second.empty();
    if (!restored_by_extension) {
      if (const auto* declared_type = LookupDeclaredType(name, declared)) {
        expr = RecoveryExpression(name, *declared_type);
      }
    }
    if (expr) {
      any_recovered = true;
    } else {
      expr = make_uniq<ColumnRefExpression>(Identifier(name));
    }
    expr->SetAlias(Identifier(name));
    projection.push_back(std::move(expr));
  }

  if (!any_recovered) {
    return {};
  }
  return projection;
}

unique_ptr<TableRef> WrapInRecoverySubquery(unique_ptr<TableRef> scan,
                                            vector<unique_ptr<ParsedExpression>> projection) {
  auto select = make_uniq<SelectNode>();
  select->select_list = std::move(projection);
  select->from_table = std::move(scan);

  auto statement = make_uniq<SelectStatement>();
  statement->node = std::move(select);

  auto subquery = make_uniq<SubqueryRef>(std::move(statement));
  subquery->alias = "__fed_recovered";
  return std::move(subquery);
}

}  // namespace

unique_ptr<TableRef> ApplyTypeRecovery(unique_ptr<TableRef> scan, const vector<pair<string, string>>& arrived,
                                       const DeclaredTypeMap& declared) {
  if (declared.empty() || arrived.empty()) {
    return scan;
  }
  auto projection = BuildRecoveryProjection(arrived, declared);
  if (projection.empty()) {
    return scan;
  }
  return WrapInRecoverySubquery(std::move(scan), std::move(projection));
}

}  // namespace duckdb
