// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "source/csv_parser.hpp"

#include <cstring>
#include <string_view>

#include "diagnostics/failure.hpp"
#include "duckdb/common/exception.hpp"

namespace duckdb {

namespace {

enum class ParserState { START_STATE, END_STATE, QUOTE_STATE, PARSE_STATE };

struct CsvLineCursor {
  ParserState state = ParserState::START_STATE;
  size_t index = 0;
};

inline bool CheckColumnsBoundaryOrClean(size_t index, std::vector<AthenaCsvColumn>& columns) {
  if (index < columns.size()) {
    columns[index].column.clear();
    columns[index].is_data_set = false;
    return true;
  }
  return false;
}

bool StepCsvState(CsvLineCursor& cursor, char ch, std::vector<AthenaCsvColumn>& columns) {
  switch (cursor.state) {
    case ParserState::END_STATE:
    case ParserState::START_STATE:
      if (ch == ',') {
        return CheckColumnsBoundaryOrClean(++cursor.index, columns);
      }
      if (ch != '"') {
        return false;
      }
      cursor.state = ParserState::PARSE_STATE;
      return true;
    case ParserState::QUOTE_STATE:
      if (ch == ',') {
        cursor.state = ParserState::END_STATE;
        return CheckColumnsBoundaryOrClean(++cursor.index, columns);
      }
      if (ch != '"') {
        return false;
      }
      cursor.state = ParserState::PARSE_STATE;
      columns[cursor.index].column += ch;
      return true;
    case ParserState::PARSE_STATE:
      columns[cursor.index].is_data_set = true;
      if (ch == '"') {
        cursor.state = ParserState::QUOTE_STATE;
      } else {
        columns[cursor.index].column += ch;
      }
      return true;
    default:
      return false;
  }
}

}  // namespace

bool AthenaReadCsvPhysicalLine(std::istream& is, std::string& line) {
  return static_cast<bool>(std::getline(is, line));
}

bool AthenaParseCsvLine(std::istream& is, std::string& line, std::vector<AthenaCsvColumn>& columns) {
  if (columns.empty()) {
    return false;
  }
  CsvLineCursor cursor;
  CheckColumnsBoundaryOrClean(cursor.index, columns);
  for (size_t i = 0; i < line.size(); i++) {
    if (i + 1 == line.size() && line[i] == '\r' && cursor.state != ParserState::PARSE_STATE) {
      line.pop_back();
      break;
    }
    if (!StepCsvState(cursor, line[i], columns)) {
      return false;
    }
    if (i + 1 == line.size() && cursor.state == ParserState::PARSE_STATE) {
      std::string part_line;
      if (!AthenaReadCsvPhysicalLine(is, part_line)) {
        return false;
      }
      line.append("\n").append(part_line);
    }
  }
  return cursor.state != ParserState::PARSE_STATE && cursor.index + 1 == columns.size();
}

bool AthenaParseTabDelimitedLine(const std::string& record, std::vector<AthenaCsvColumn>& columns) {
  std::string_view current_line(record);
  if (!current_line.empty() && current_line.back() == '\r') {
    current_line.remove_suffix(1);
  }
  if (current_line.empty()) {
    if (columns.size() != 1) {
      return false;
    }
    columns[0].column.clear();
    columns[0].is_data_set = true;
    return true;
  }
  if (columns.empty()) {
    throw FederationError<InvalidInputException>(FederationOperation::RESULT,
                                                 "no columns initialized for tab-delimited parsing");
  }
  const size_t expected_column_count = columns.size();
  size_t columns_parsed = 0;
  const char* const line_start = current_line.data();
  const char* const line_end = line_start + current_line.size();
  const char* current_position = line_start;
  while (current_position <= line_end) {
    const char* next_tab =
        static_cast<const char*>(std::memchr(current_position, '\t', static_cast<size_t>(line_end - current_position)));
    const char* column_end = (next_tab != nullptr) ? next_tab : line_end;
    if (columns_parsed >= expected_column_count) {
      return false;
    }
    columns[columns_parsed].column.assign(current_position, column_end);
    columns[columns_parsed].is_data_set = true;
    columns_parsed++;
    if (next_tab != nullptr) {
      current_position = next_tab + 1;
    } else {
      break;
    }
  }
  return columns_parsed == expected_column_count;
}

}  // namespace duckdb
