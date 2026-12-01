// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <new>
#include <stdexcept>

#include "diagnostics/failure.hpp"
#include "diagnostics/log.hpp"
#include "duckdb/common/exception.hpp"
#include "fixture.hpp"
#include "unit.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

template <class Thrown>
bool TravelsOn(Thrown thrown) {
  try {
    try {
      throw thrown;
    } catch (std::exception& ex) {
      FederationRethrowFatal(ex);
    }
  } catch (std::exception&) {
    return true;
  }
  return false;
}

template <class Thrown>
string Outcome(Thrown thrown, ExceptionType type) {
  try {
    try {
      throw thrown;
    } catch (std::exception& ex) {
      FederationRethrowUnless(ex, type);
    }
  } catch (std::exception& ex) {
    return ex.what();
  }
  return "kept";
}

std::runtime_error ForeignImage(ExceptionType type, const string& message) {
  return std::runtime_error(Exception::ToJSON(type, message));
}

template <class Thrown>
void SkipInside(ClientContext& context, Thrown thrown, const string& skipped) {
  try {
    throw thrown;
  } catch (std::exception& ex) {
    FederationSkipCaught(&context, ex, skipped);
  }
}

}

FED_TEST(RethrowFatalKeepsTheEngineFaultsAndLeavesTheRestToTheCaller) {
  Check(TravelsOn(InternalException("fedtest: internal")), "an internal error travels on");
  Check(TravelsOn(FederationError<InternalException>(FederationOperation::SCAN, "fedtest: internal")),
        "an internal error built by the construction function keeps its class and travels on");
  Check(TravelsOn(FatalException("fedtest: fatal")), "a fatal error travels on");
  Check(TravelsOn(DataCorruptionException("fedtest: corrupt")), "a data corruption error travels on");
  Check(TravelsOn(InterruptException()), "an interrupt travels on");
  Check(TravelsOn(OutOfMemoryException("fedtest: out of memory")), "an out-of-memory error travels on");
  Check(TravelsOn(std::bad_alloc()), "a raw bad_alloc travels on");
  Check(!TravelsOn(InvalidInputException("fedtest: unbindable")), "an input error is the caller's to skip");
  Check(!TravelsOn(IOException("fedtest: unreachable")), "an IO error is the caller's to skip");
  Check(!TravelsOn(ParserException("fedtest: unparsable")), "a parser error is the caller's to skip");
  Check(!TravelsOn(std::runtime_error("fedtest: plain")), "a plain std exception is the caller's to skip");
  Check(TravelsOn(ForeignImage(ExceptionType::INTERRUPT, "fedtest: interrupt")) &&
            TravelsOn(ForeignImage(ExceptionType::INTERNAL, "fedtest: internal")) &&
            TravelsOn(ForeignImage(ExceptionType::OUT_OF_MEMORY, "fedtest: out of memory")),
        "an engine fault whose type identity did not cross the image boundary travels on by its serialized type");
  Check(!TravelsOn(ForeignImage(ExceptionType::IO, "fedtest: unreachable")),
        "an IO error from another image is still the caller's to skip");
  Check(TravelsOn(std::bad_array_new_length()), "a bad_alloc subclass travels on");
  Check(TravelsOn(std::runtime_error("{\"exception_type\":\"INTERNAL\",\"exception_message\":\"fedtest: "
                                     "internal\",\"stack_trace_pointers\":\"\"}")),
        "an internal error whose stack trace cannot be symbolised still travels on");
  Check(!TravelsOn(std::runtime_error("{fedtest: not the engine's JSON")),
        "a message that only starts like the engine's JSON is the caller's to skip, and is not replaced");
}

FED_TEST(RethrowUnlessKeepsOnlyTheNamedEngineErrorByItsSerializedType) {
  CheckEq(Outcome(InvalidInputException("fedtest: promoted warning"), ExceptionType::INVALID_INPUT), "kept",
          "the named engine error is kept");
  CheckEq(
      Outcome(ForeignImage(ExceptionType::INVALID_INPUT, "fedtest: promoted warning"), ExceptionType::INVALID_INPUT),
      "kept", "the named engine error is kept when its type identity did not cross the image boundary");
  CheckEq(Outcome(IOException("fedtest: unreachable"), ExceptionType::INVALID_INPUT),
          Exception::ToJSON(ExceptionType::IO, "fedtest: unreachable"), "another engine error travels on unchanged");
  CheckEq(Outcome(ForeignImage(ExceptionType::IO, "fedtest: unreachable"), ExceptionType::INVALID_INPUT),
          Exception::ToJSON(ExceptionType::IO, "fedtest: unreachable"),
          "another engine error from another image travels on unchanged");
  CheckEq(Outcome(std::runtime_error("fedtest: plain"), ExceptionType::INVALID_INPUT), "fedtest: plain",
          "a plain std exception travels on unchanged");
  CheckEq(Outcome(std::runtime_error("{fedtest: not the engine's JSON"), ExceptionType::INVALID_INPUT),
          "{fedtest: not the engine's JSON", "a message that only starts like the engine's JSON travels on unchanged");
  const std::bad_alloc allocation_failure;
  CheckEq(Outcome(allocation_failure, ExceptionType::IO), allocation_failure.what(),
          "an allocation failure travels on unchanged");
  CheckEq(Outcome(std::runtime_error("{}"), ExceptionType::INVALID_INPUT), "{}",
          "a serialized object without type or message travels on unchanged");
}

FED_TEST(ErrorDataReadsTheSerializedTypeAndKeepsTheTextWhenNoMessageIsSerialized) {
  const auto engine = FederationErrorData(IOException("fedtest: unreachable"));
  Check(engine.Type() == ExceptionType::IO && engine.RawMessage() == "fedtest: unreachable",
        "an engine error yields its serialized type and message");
  const auto typed_only = FederationErrorData(std::runtime_error("{\"exception_type\":\"IO\"}"));
  Check(typed_only.Type() == ExceptionType::IO &&
            typed_only.RawMessage() == UnwrapSerializedException("{\"exception_type\":\"IO\"}"),
        "a serialized object without a message keeps the raw text, as UnwrapSerializedException does");
  CheckEq(FederationErrorData(IOException("")).RawMessage(), Exception::ToJSON(ExceptionType::IO, ""),
          "an engine error with an empty message keeps its serialized text rather than nothing");
  Check(FederationErrorData(std::bad_alloc()).Type() == ExceptionType::OUT_OF_MEMORY,
        "the engine reads the allocation failure text as out of memory, which is what keeps it travelling on");
  const auto empty = FederationErrorData(std::runtime_error("{}"));
  Check(empty.Type() == ExceptionType::INVALID && empty.RawMessage() == "{}",
        "a serialized object without type or message is not an engine type and keeps the raw text");
  const auto plain = FederationErrorData(std::runtime_error("fedtest: plain"));
  Check(plain.Type() == ExceptionType::INVALID && plain.RawMessage() == "fedtest: plain",
        "plain text is not an engine type and keeps its text");
  const auto malformed = FederationErrorData(std::runtime_error("{fedtest: not the engine's JSON"));
  Check(malformed.Type() == ExceptionType::INVALID && malformed.RawMessage() == "{fedtest: not the engine's JSON",
        "malformed serialized text is not an engine type and keeps its text");
}

FED_TEST(SkipCaughtTracesTheOperationWithoutTheExceptionPayload) {
  FedTestDB t;
  t.Query("CALL enable_logging('athena', level := 'debug')");
  const string traced = "SELECT message FROM duckdb_logs WHERE message LIKE 'Athena: skipped %' ORDER BY timestamp";
  t.InTransaction([&](ClientContext& context) {
    SkipInside(context, InvalidInputException("private_sql_and_secret"), "resolving a declared type");
  });
  Check(t.Rows(traced).empty(), "recoverable skips require TRACE");
  t.Query("CALL enable_logging('athena')");
  t.Query("SET logging_level = 'trace'");
  t.InTransaction([&](ClientContext& context) {
    SkipInside(context, InvalidInputException("private_sql_and_secret"), "resolving a declared type");
  });
  auto lines = t.Rows(traced);
  Check(lines.size() == 1 && lines[0] == "Athena: skipped resolving a declared type after a recoverable failure",
        "the operation is traced without exception text");
  t.InTransaction([&](ClientContext& context) {
    CheckThrows([&] { SkipInside(context, InternalException("fedtest: internal"), "anything"); }, "fedtest: internal",
                "fatal errors are never skipped");
  });
  Check(t.Rows(traced).size() == 1, "fatal errors leave no skipped-operation log");
}
