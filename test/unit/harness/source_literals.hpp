// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <algorithm>
#include <cctype>
#include <fstream>
#include <sstream>
#include <string>
#include <vector>

#include "unit.hpp"

namespace fedtest {

inline std::string ReadSourceFile(const std::string& path) {
  std::ifstream in(path, std::ios::binary);
  Check(in.good(), "readable: " + path);
  std::stringstream buffer;
  buffer << in.rdbuf();
  std::string text = buffer.str();
  text.erase(std::remove(text.begin(), text.end(), '\r'), text.end());
  return text;
}

inline size_t CommentEnd(const std::string& source, size_t at) {
  const bool line = source[at + 1] == '/';
  const auto end = line ? source.find('\n', at) : source.find("*/", at + 2);
  return end == std::string::npos ? source.size() : end + (line ? 0 : 1);
}

inline size_t CharLiteralEnd(const std::string& source, size_t at) {
  for (at++; at < source.size() && source[at] != '\''; at++) {
    if (source[at] == '\\') {
      at++;
    }
  }
  return at;
}

inline size_t AppendStringLiteral(const std::string& source, size_t at, std::string& out) {
  for (at++; at < source.size() && source[at] != '"'; at++) {
    if (source[at] == '\\' && at + 1 < source.size()) {
      const char escaped = source[++at];
      out += escaped == 'n' ? '\n' : escaped == 't' ? '\t' : escaped;
    } else {
      out += source[at];
    }
  }
  return at;
}

inline std::vector<std::string> SourceLiteralRuns(const std::string& source) {
  std::vector<std::string> out;
  std::string pending;
  bool adjacent = false;
  for (size_t i = 0; i < source.size(); i++) {
    const char c = source[i];
    if (c == '/' && i + 1 < source.size() && (source[i + 1] == '/' || source[i + 1] == '*')) {
      i = CommentEnd(source, i);
    } else if (c == '\'' && !(i > 0 && std::isalnum(static_cast<unsigned char>(source[i - 1])))) {
      i = CharLiteralEnd(source, i);
      if (adjacent) {
        out.push_back(pending);
        pending.clear();
        adjacent = false;
      }
    } else if (c == '"') {
      i = AppendStringLiteral(source, i, pending);
      adjacent = true;
    } else if (adjacent && !std::isspace(static_cast<unsigned char>(c))) {
      out.push_back(pending);
      pending.clear();
      adjacent = false;
    }
  }
  if (adjacent) {
    out.push_back(pending);
  }
  return out;
}

}
