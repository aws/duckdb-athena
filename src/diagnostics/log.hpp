// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <exception>
#include <new>

#include "diagnostics/failure.hpp"
#include "duckdb/common/assert.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/logging/log_type.hpp"
#include "duckdb/logging/logger.hpp"

namespace duckdb {

class ClientContext;
class DatabaseInstance;

class FederationLogType : public LogType {
 public:
  static constexpr LogLevel LEVEL = LogLevel::LOG_DEBUG;

  explicit FederationLogType(const string& name) : LogType(name, LEVEL) {}
};

void FedRegisterLogType(DatabaseInstance& db);

const char* FederationLogTypeName();

const char* FederationTransportLogTypeName();

optional_ptr<Logger> FederationLoggerFor(optional_ptr<ClientContext> context);

optional_ptr<Logger> FederationLoggerFor(DatabaseInstance& db);

optional_ptr<Logger> FederationLoggerFor(Logger* logger);

shared_ptr<Logger> FederationLoggerHandle(optional_ptr<ClientContext> context);

inline ErrorData FederationErrorData(const std::exception& caught) {
  try {
    ErrorData parsed(caught);
    return parsed.RawMessage().empty() ? ErrorData(parsed.Type(), caught.what()) : parsed;
  } catch (std::bad_alloc&) {
    throw;
  } catch (std::exception&) {
    auto fields = StringUtil::ParseJSONMap(caught.what(), true);
    return ErrorData(Exception::StringToExceptionType(fields["exception_type"]), caught.what());
  }
}

inline ErrorData FederationRethrowFatal(const std::exception& caught) {
  D_ASSERT(std::current_exception());
  if (dynamic_cast<const std::bad_alloc*>(&caught)) {
    throw;
  }
  auto error = FederationErrorData(caught);
  switch (error.Type()) {
    case ExceptionType::INTERNAL:
    case ExceptionType::FATAL:
    case ExceptionType::DATA_CORRUPTION:
    case ExceptionType::INTERRUPT:
    case ExceptionType::OUT_OF_MEMORY:
      throw;
    default:
      return error;
  }
}

inline ErrorData FederationRethrowUnless(const std::exception& caught, ExceptionType type) {
  D_ASSERT(std::current_exception());
  auto error = FederationErrorData(caught);
  if (error.Type() != type) {
    throw;
  }
  return error;
}

string FederationCapturedMessage(const std::exception_ptr& captured);

string FederationLogFailure(const std::exception& caught);

[[noreturn]] void FederationRethrowCaptured(const std::exception_ptr& captured);

void FederationSkipCaught(optional_ptr<ClientContext> context, const std::exception& caught, const string& skipped);

bool FederationLogWarning(ClientContext& context, const string& text);

#define FEDERATION_LOG_TO(SOURCE, TYPE, LEVEL, FLUSH, ...)                         \
  do {                                                                             \
    auto fed_logger_ = duckdb::FederationLoggerFor(SOURCE);                        \
    if (fed_logger_ && fed_logger_->ShouldLog(TYPE, LEVEL)) {                      \
      fed_logger_->WriteLog(TYPE, LEVEL, duckdb::StringUtil::Format(__VA_ARGS__)); \
      if (FLUSH) {                                                                 \
        fed_logger_->Flush();                                                      \
      }                                                                            \
    }                                                                              \
  } while (0)

#define FEDERATION_LOG(SOURCE, ...) \
  FEDERATION_LOG_TO(SOURCE, duckdb::FederationLogTypeName(), duckdb::LogLevel::LOG_DEBUG, false, __VA_ARGS__)

#define FEDERATION_LOG_TRACE(SOURCE, ...) \
  FEDERATION_LOG_TO(SOURCE, duckdb::FederationLogTypeName(), duckdb::LogLevel::LOG_TRACE, false, __VA_ARGS__)

#define FEDERATION_LOG_INFO(SOURCE, ...) \
  FEDERATION_LOG_TO(SOURCE, duckdb::FederationLogTypeName(), duckdb::LogLevel::LOG_INFO, false, __VA_ARGS__)

#define FEDERATION_LOG_WARNING(SOURCE, ...) \
  FEDERATION_LOG_TO(SOURCE, duckdb::FederationLogTypeName(), duckdb::LogLevel::LOG_WARNING, false, __VA_ARGS__)

#define FEDERATION_TRANSPORT_LOG_TO(SOURCE, LEVEL, FLUSH, ...)                                        \
  do {                                                                                                \
    try {                                                                                             \
      FEDERATION_LOG_TO(SOURCE, duckdb::FederationTransportLogTypeName(), LEVEL, FLUSH, __VA_ARGS__); \
    } catch (...) {                                                                                   \
    }                                                                                                 \
  } while (0)

#define FEDERATION_TRANSPORT_LOG(SOURCE, ...) \
  FEDERATION_TRANSPORT_LOG_TO(SOURCE, duckdb::LogLevel::LOG_DEBUG, false, __VA_ARGS__)

#define FEDERATION_TRANSPORT_LOG_TRACE(SOURCE, ...) \
  FEDERATION_TRANSPORT_LOG_TO(SOURCE, duckdb::LogLevel::LOG_TRACE, false, __VA_ARGS__)

#define FEDERATION_TRANSPORT_LOG_FINAL(SOURCE, ...) \
  FEDERATION_TRANSPORT_LOG_TO(SOURCE, duckdb::LogLevel::LOG_DEBUG, true, __VA_ARGS__)

}
