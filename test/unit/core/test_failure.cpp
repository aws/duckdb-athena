// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <cctype>
#include <cstring>
#include <filesystem>

#include "diagnostics/failure.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception/conversion_exception.hpp"
#include "duckdb/common/exception/transaction_exception.hpp"
#include "duckdb/common/to_string.hpp"
#include "fixture.hpp"
#include "source_literals.hpp"
#include "unit.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

const string SOURCE_DIR = FED_UNIT_SOURCE_DIR;
const char* const LEAD_TABLE = "src/diagnostics/failure.cpp";
const char* const VENDORED = "src/third_party";

bool SpellsLead(const string& literal) {
  for (const auto& lead : FedLeads()) {
    if (literal.find(lead) != string::npos) {
      return true;
    }
  }
  const string word = "Athena";
  if (literal.compare(0, word.size(), word) != 0) {
    return false;
  }
  size_t at = word.size();
  if (at < literal.size() && literal[at] == ' ') {
    while (at < literal.size() &&
           (std::isalnum(static_cast<unsigned char>(literal[at])) || literal[at] == ' ' || literal[at] == '%')) {
      at++;
    }
  }
  return at < literal.size() && literal[at] == ':' &&
         (at + 1 == literal.size() ||
          (!std::isalnum(static_cast<unsigned char>(literal[at + 1])) && literal[at + 1] != '/'));
}

}

FED_TEST(EveryOperationHasItsOwnLead) {
  const char* const want[] = {
      "Athena: ",       "Athena ATTACH: ",  "Athena query: ",  "Athena scan: ", "Athena result: ",
      "Athena write: ", "Athena request: ", "Athena secret: ", "Athena Glue: ", "Athena S3 Tables: "};
  const auto count = static_cast<uint8_t>(FederationOperation::COUNT);
  Check(count == sizeof(want) / sizeof(want[0]), "one expected lead per operation");
  for (uint8_t at = 0; at < count; at++) {
    const auto operation = static_cast<FederationOperation>(at);
    CheckEq(FederationLead(operation), want[at], "lead " + to_string(at));
    CheckEq(FederationMessage(operation, "what failed"), string(want[at]) + "what failed", "message " + to_string(at));
  }
}

FED_TEST(ErrorCarriesTheLeadInTheMessageAndTheDetailBeside) {
  const ErrorData error(
      FederationError<IOException>(FederationOperation::RESULT, "execution %s ended %s", "qid-1", "FAILED"));
  Check(error.Type() == ExceptionType::IO, "the exception class is the caller's");
  CheckEq(error.RawMessage(), "Athena result: execution qid-1 ended FAILED", "the user-visible text leads once");
  CheckEq(error.ExtraInfo().at(FEDERATION_DETAIL_KEY), "execution qid-1 ended FAILED", "the detail travels beside it");
  const ErrorData plain(FederationError<IOException>(FederationOperation::NONE, "100% literal, no format"));
  CheckEq(plain.RawMessage(), "Athena: 100% literal, no format", "a detail without arguments is not formatted");
  const ErrorData cast(
      FederationError<ConversionException>(FederationOperation::RESULT, "value \"%s\" is not a date", "x"));
  Check(cast.Type() == ExceptionType::CONVERSION, "a class without an extra_info constructor keeps its type");
  CheckEq(cast.RawMessage(), "Athena result: value \"x\" is not a date", "and its text");
  CheckEq(cast.ExtraInfo().at(FEDERATION_DETAIL_KEY), "value \"x\" is not a date", "and still carries the detail");
  const ErrorData bound(
      FederationError<TransactionException>(FederationOperation::SECRET, "'%s' is bound elsewhere", "s"));
  Check(bound.Type() == ExceptionType::TRANSACTION, "TransactionException takes the same fallback and keeps its type");
  CheckEq(bound.ExtraInfo().at(FEDERATION_DETAIL_KEY), "'s' is bound elsewhere", "with its detail beside the message");
}

FED_TEST(WrappingAFailureReadsItsDetailAndNeverStripsALead) {
  const auto inner =
      FederationError<IOException>(FederationOperation::S3_TABLES, "S3Tables '%s' names no table bucket", "b");
  CheckEq(FederationNestedMessage(inner), "S3Tables 'b' names no table bucket",
          "the detail comes back without its lead");
  const auto nested = FederationNestedFailure(inner);
  Check(nested.operation == FederationOperation::S3_TABLES, "and the operation comes back with it");
  CheckEq(FederationMessage(FederationOperation::ATTACH, "could not attach: " + FederationNestedMessage(inner)),
          "Athena ATTACH: could not attach: S3Tables 'b' names no table bucket", "a wrapped failure leads once");
  CheckEq(FederationNestedMessage(std::runtime_error("plain words")), "plain words",
          "a foreign exception keeps its text");
  Check(FederationNestedFailure(std::runtime_error("plain words")).operation == FederationOperation::NONE,
        "and reports no operation");
  const FederationFailure failure{FederationOperation::REQUEST, "the source at x answered HTTP 503"};
  CheckEq(FederationMessage(failure.operation, failure.detail), "Athena request: the source at x answered HTTP 503",
          "a failure value prints its lead once");
  CheckEq(FederationNestedMessage(FederationError<IOException>(failure)), failure.detail,
          "and the exception built from it hands the detail back");
  for (const string number : {"99", "300", "07", "one", "", "7"}) {
    const unordered_map<string, string> keyed{{FEDERATION_OPERATION_KEY, number}, {FEDERATION_DETAIL_KEY, "d"}};
    const bool secret = number == "7";
    Check(FederationNestedFailure(IOException(keyed, "Athena: d")).operation ==
              (secret ? FederationOperation::SECRET : FederationOperation::NONE),
          "operation number '" + number + "' reads as " + (secret ? "its operation" : "none"));
  }
}

FED_TEST(SourceLiteralRunsJoinAcrossACommentAndEndAtACharacterLiteral) {
  const auto joined = SourceLiteralRuns("f(\"ab\" /* c */ \"d\");");
  Check(joined.size() == 1 && joined[0] == "abd", "a comment between two literals keeps one run: " + Joined(joined));
  const auto split = SourceLiteralRuns("\"ab\" 'x' \"cd\";");
  Check(split.size() == 2 && split[0] == "ab" && split[1] == "cd",
        "a character literal ends the run before it: " + Joined(split));
  const auto tail = SourceLiteralRuns("\"tail\"");
  Check(tail.size() == 1 && tail[0] == "tail", "a literal that ends the source is still a run: " + Joined(tail));
}

FED_TEST(SourceLiteralsOutsideTheLeadTableCarryNoLead) {
  size_t table_leads = 0;
  for (const auto& literal : SourceLiteralRuns(ReadSourceFile(SOURCE_DIR + "/" + LEAD_TABLE))) {
    table_leads += SpellsLead(literal) ? 1 : 0;
  }
  Check(table_leads == static_cast<size_t>(FederationOperation::COUNT),
        "the lead table's own literals read as leads: " + to_string(table_leads));
  vector<string> leads;
  size_t files = 0;
  for (const auto& entry : std::filesystem::recursive_directory_iterator(SOURCE_DIR + "/src")) {
    const auto relative = std::filesystem::relative(entry.path(), SOURCE_DIR).generic_string();
    const auto extension = entry.path().extension().string();
    if (!entry.is_regular_file() || (extension != ".cpp" && extension != ".hpp") || relative == LEAD_TABLE ||
        relative.compare(0, strlen(VENDORED), VENDORED) == 0) {
      continue;
    }
    files++;
    for (const auto& literal : SourceLiteralRuns(ReadSourceFile(entry.path().string()))) {
      if (SpellsLead(literal)) {
        leads.push_back(relative + ": " + literal.substr(0, 60));
      }
    }
  }
  Check(files > 50, "the sweep read the extension sources: " + to_string(files));
  Check(leads.empty(), to_string(leads.size()) + " literal(s) spell a lead outside the lead table:\n    " +
                           StringUtil::Join(leads, "\n    "));
}
