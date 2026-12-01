// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <exception>
#include <type_traits>

#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/to_string.hpp"
#include "duckdb/common/unordered_map.hpp"

namespace duckdb {

enum class FederationOperation : uint8_t {
  NONE,
  ATTACH,
  QUERY,
  SCAN,
  RESULT,
  WRITE,
  REQUEST,
  SECRET,
  GLUE,
  S3_TABLES,
  COUNT
};

constexpr const char* FEDERATION_OPERATION_KEY = "athena_operation";
constexpr const char* FEDERATION_DETAIL_KEY = "athena_detail";

const char* FederationLead(FederationOperation operation);

string FederationMessage(FederationOperation operation, const string& detail);

string UnwrapSerializedException(const string& raw);

struct FederationFailure {
  FederationOperation operation = FederationOperation::NONE;
  string detail;

  bool Empty() const { return detail.empty(); }
};

FederationFailure FederationNestedFailure(const std::exception& ex);

string FederationNestedMessage(const std::exception& ex);

template <class E>
auto FederationError(FederationOperation operation, unordered_map<string, string> extra_info, const string& detail) {
  extra_info[FEDERATION_OPERATION_KEY] = to_string(static_cast<uint8_t>(operation));
  extra_info[FEDERATION_DETAIL_KEY] = detail;
  if constexpr (std::is_constructible<E, const unordered_map<string, string>&, const string&>::value) {
    return E(extra_info, FederationMessage(operation, detail));
  } else {
    static_assert(!std::is_same<E, InternalException>::value && !std::is_base_of<FatalException, E>::value &&
                      !std::is_same<E, DataCorruptionException>::value && !std::is_same<E, InterruptException>::value &&
                      !std::is_same<E, OutOfMemoryException>::value,
                  "a class FederationRethrowFatal rethrows by type must keep its type");
    return Exception(extra_info, ErrorData(E(detail)).Type(), FederationMessage(operation, detail));
  }
}

template <class E>
auto FederationError(FederationOperation operation, const string& detail) {
  return FederationError<E>(operation, unordered_map<string, string>{}, detail);
}

template <class E, typename... ARGS>
auto FederationError(FederationOperation operation, const string& format, ARGS&&... args) {
  return FederationError<E>(operation, StringUtil::Format(format, std::forward<ARGS>(args)...));
}

template <class E>
auto FederationError(const FederationFailure& failure) {
  return FederationError<E>(failure.operation, failure.detail);
}

}
