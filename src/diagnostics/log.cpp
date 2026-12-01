// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "diagnostics/log.hpp"

#include "diagnostics/failure.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/logging/log_manager.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/database.hpp"
#include "engine/register.hpp"

namespace duckdb {

namespace {

constexpr const char* READER_STOPPED_WITHOUT_WORDS = "the streaming reader stopped without a message";

}

void FedRegisterLogType(DatabaseInstance& db) {
  auto& manager = db.GetLogManager();
  for (const auto& name : {FedNames().log_type, FedNames().transport_log_type}) {
    if (!manager.LookupLogType(name)) {
      manager.RegisterLogType(make_uniq<FederationLogType>(name));
    }
  }
}

const char* FederationLogTypeName() { return FedNames().log_type.c_str(); }

bool FederationLogWarning(ClientContext& context, const string& text) {
  try {
    FEDERATION_LOG_WARNING(context, "%s", text);
  } catch (std::exception& ex) {
    FederationRethrowUnless(ex, ExceptionType::INVALID_INPUT);
    return true;
  }
  return false;
}

const char* FederationTransportLogTypeName() { return FedNames().transport_log_type.c_str(); }

optional_ptr<Logger> FederationLoggerFor(optional_ptr<ClientContext> context) {
  if (!context) {
    return nullptr;
  }
  return Logger::Get(*context);
}

optional_ptr<Logger> FederationLoggerFor(DatabaseInstance& db) { return Logger::Get(db); }

optional_ptr<Logger> FederationLoggerFor(Logger* logger) { return logger; }

shared_ptr<Logger> FederationLoggerHandle(optional_ptr<ClientContext> context) {
  return context ? context->logger : nullptr;
}

string FederationLogFailure(const std::exception& caught) {
  return Exception::ExceptionTypeToString(FederationErrorData(caught).Type()) + " error";
}

string FederationCapturedMessage(const std::exception_ptr& captured) {
  string message;
  try {
    if (captured) {
      std::rethrow_exception(captured);
    }
  } catch (std::exception& ex) {
    message = UnwrapSerializedException(ex.what());
  } catch (...) {
  }
  return message.empty() ? FederationMessage(FederationOperation::RESULT, READER_STOPPED_WITHOUT_WORDS) : message;
}

void FederationRethrowCaptured(const std::exception_ptr& captured) {
  try {
    if (captured) {
      std::rethrow_exception(captured);
    }
  } catch (Exception& ex) {
    FederationRethrowFatal(ex);
    const ErrorData error(ex);
    if (error.ExtraInfo().count(FEDERATION_DETAIL_KEY)) {
      throw FederationError<IOException>(FederationNestedFailure(ex));
    }
    if (!error.RawMessage().empty()) {
      throw IOException(error.RawMessage());
    }
  } catch (std::exception& ex) {
    FederationRethrowFatal(ex);
    if (ex.what()[0]) {
      throw IOException(ex.what());
    }
  } catch (...) {
  }
  throw FederationError<IOException>(FederationOperation::RESULT, READER_STOPPED_WITHOUT_WORDS);
}

void FederationSkipCaught(optional_ptr<ClientContext> context, const std::exception& caught, const string& skipped) {
  FederationRethrowFatal(caught);
  FEDERATION_LOG_TRACE(context, FederationMessage(FederationOperation::NONE, "skipped %s after a recoverable failure"),
                       skipped);
}

}
