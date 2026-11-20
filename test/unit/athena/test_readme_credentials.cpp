// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <algorithm>
#include <cctype>
#include <chrono>
#include <filesystem>
#include <sstream>
#include <string>
#include <vector>

#include "mock_athena.hpp"
#include "source_literals.hpp"
#include "unit.hpp"

using namespace fedtest;
using std::string;
using std::vector;

namespace {

const string SOURCE_DIR = FED_UNIT_SOURCE_DIR;
const char* const QUOTED_SOURCES[] = {"src/aws/credentials.cpp", "src/aws/credentials.hpp",
                                      "src/settings/attach_options.cpp"};
constexpr size_t SMALL_SPAN = 64;
constexpr size_t SHORT_LITERAL = 24;

string Normalized(const string& text) {
  string out;
  bool space = false;
  for (unsigned char c : text) {
    if (std::isspace(c)) {
      space = true;
      continue;
    }
    if (space && !out.empty()) {
      out += ' ';
    }
    space = false;
    out += static_cast<char>(c);
  }
  return out;
}

bool StartsWith(const string& text, const string& prefix) { return text.compare(0, prefix.size(), prefix) == 0; }

bool EndsWith(const string& text, const string& suffix) {
  return text.size() >= suffix.size() && text.compare(text.size() - suffix.size(), suffix.size(), suffix) == 0;
}

vector<string> Literals(const string& source) {
  auto out = SourceLiteralRuns(source);
  for (auto& literal : out) {
    literal = Normalized(literal);
  }
  return out;
}

vector<string> Literals() {
  vector<string> out;
  for (auto file : QUOTED_SOURCES) {
    auto literals = Literals(ReadSourceFile(SOURCE_DIR + "/" + file));
    out.insert(out.end(), literals.begin(), literals.end());
  }
  return out;
}

vector<string> Segments(const string& literal) {
  vector<string> out(1);
  for (size_t i = 0; i < literal.size(); i++) {
    if (literal[i] == '%' && i + 1 < literal.size() && std::isalpha(static_cast<unsigned char>(literal[i + 1]))) {
      while (i + 1 < literal.size() && std::isalpha(static_cast<unsigned char>(literal[i + 1]))) {
        i++;
      }
      out.emplace_back();
    } else {
      out.back() += literal[i];
    }
  }
  return out;
}

bool SmallSpan(const string& span) {
  return span.size() <= SMALL_SPAN && span.find(". ") == string::npos && span.find(';') == string::npos;
}

bool SourceSpells(const vector<string>& literals, const string& quote, bool nested = false);

string WithoutLead(const string& quote) {
  for (const auto& lead : FedLeads()) {
    if (StartsWith(quote, lead)) {
      return quote.substr(lead.size());
    }
  }
  return quote;
}

bool Spells(const vector<string>& literals, const string& literal, const string& quote, bool nested) {
  const auto segments = Segments(literal);
  size_t fixed = 0;
  for (auto& segment : segments) {
    fixed += segment.size();
  }
  if (segments.size() == 1) {
    return fixed >= SHORT_LITERAL && quote == literal;
  }
  if (!StartsWith(quote, segments.front()) || !EndsWith(quote, segments.back())) {
    return false;
  }
  size_t at = segments.front().size();
  for (size_t i = 1; i < segments.size(); i++) {
    const auto found = i + 1 == segments.size() ? quote.size() - segments[i].size() : quote.find(segments[i], at);
    if (found == string::npos || found < at) {
      return false;
    }
    const auto span = quote.substr(at, found - at);
    const bool spelled = !nested && SourceSpells(literals, span, true);
    if (!spelled && (fixed < SHORT_LITERAL || !SmallSpan(span))) {
      return false;
    }
    at = found + segments[i].size();
  }
  return true;
}

bool SourceSpells(const vector<string>& literals, const string& quote, bool nested) {
  return std::any_of(literals.begin(), literals.end(),
                     [&](const string& literal) { return Spells(literals, literal, quote, nested); });
}

struct Fence {
  string language;
  string body;
  bool after_prose = false;
};

bool Paired(const vector<Fence>& fences, size_t i) {
  return i + 1 < fences.size() && fences[i].language == "sql" && fences[i + 1].language == "text" &&
         !fences[i + 1].after_prose;
}

vector<Fence> CredentialsFences(const string& readme) {
  vector<Fence> out;
  std::istringstream lines(readme);
  string line;
  bool inside = false;
  bool fenced = false;
  bool prose = false;
  while (std::getline(lines, line)) {
    if (!inside) {
      inside = line == "## Credentials";
      continue;
    }
    if (!fenced && StartsWith(line, "## ")) {
      break;
    }
    if (StartsWith(line, "```")) {
      fenced = !fenced;
      if (fenced) {
        out.push_back({line.substr(3), string(), prose});
        Check(out.back().language == "sql" || out.back().language == "text",
              "a fenced block of the Credentials section is sql or text: '" + out.back().language + "'");
        prose = false;
      }
      continue;
    }
    if (fenced) {
      out.back().body += line + "\n";
    } else if (!Normalized(line).empty()) {
      prose = true;
    }
  }
  Check(inside && !fenced, "README.md has a Credentials section with closed fences");
  return out;
}

vector<string> Statements(const string& block) {
  string sql;
  std::istringstream lines(block);
  string line;
  while (std::getline(lines, line)) {
    sql += line.substr(0, line.find("--")) + "\n";
  }
  vector<string> out;
  size_t at = 0;
  while (at <= sql.size()) {
    const auto end = sql.find(';', at);
    const auto statement = Normalized(sql.substr(at, end == string::npos ? string::npos : end - at));
    if (!statement.empty()) {
      out.push_back(statement);
    }
    if (end == string::npos) {
      break;
    }
    at = end + 1;
  }
  return out;
}

std::filesystem::path FreshDirectory() {
  const auto stamp = std::chrono::steady_clock::now().time_since_epoch().count();
  auto dir = std::filesystem::temp_directory_path() / ("fedtest-readme-secrets-" + std::to_string(stamp));
  std::filesystem::create_directories(dir);
  return dir;
}

FixtureOptions ExampleOptions(const std::filesystem::path& secrets) {
  FixtureOptions options;
  options.default_credentials = false;
  options.persistent_secret_dir = secrets.string();
  return options;
}

struct Example {
  std::filesystem::path secrets = FreshDirectory();
  FedTestDB t{ExampleOptions(secrets)};
  MockAthena athena{t};

  Example() { athena.workgroups["analytics"] = MockWorkGroup(); }
  ~Example() {
    std::error_code ignored;
    std::filesystem::remove_all(secrets, ignored);
  }

  string Error(const string& statement) {
    auto result = t.con.Query(statement);
    return result->HasError() ? result->GetError() : string();
  }

  string Readable(const string& error) const {
    auto text = error.substr(std::min(error.size(), error.find("Athena ")));
    return Normalized(text.substr(0, text.find("\nLINE ")));
  }
};

}

FED_TEST(ReadmeCredentialQuotesAreTheSourcesOwnWords) {
  const auto literals = Literals();
  const auto fences = CredentialsFences(ReadSourceFile(SOURCE_DIR + "/README.md"));
  size_t quotes = 0;
  for (size_t i = 0; i < fences.size(); i++) {
    if (fences[i].language != "text" || (i > 0 && Paired(fences, i - 1))) {
      continue;
    }
    quotes++;
    const auto quote = Normalized(fences[i].body);
    Check(SourceSpells(literals, WithoutLead(quote)), "quoted as the source spells it: " + quote);
  }
  Check(quotes > 0, "the Credentials section quotes texts no single connection can provoke");
}

FED_TEST(ReadmeCredentialRecipesAttach) {
  const auto literals = Literals();
  const auto fences = CredentialsFences(ReadSourceFile(SOURCE_DIR + "/README.md"));
  size_t recipes = 0;
  for (size_t i = 0; i < fences.size(); i++) {
    if (fences[i].language != "sql" || Paired(fences, i)) {
      continue;
    }
    recipes++;
    const auto statements = Statements(fences[i].body);
    const bool loads_extension = std::any_of(statements.begin(), statements.end(),
                                             [](const string& statement) { return StartsWith(statement, "LOAD "); });
    if (loads_extension) {
      for (auto& statement : statements) {
        Check(AnyContains(literals, statement),
              "a recipe the harness cannot run is spelled as the source spells it: " + statement);
      }
      continue;
    }
    Example example;
    bool attached = false;
    for (auto& statement : statements) {
      example.t.http->ClearRequests();
      const auto error = example.Error(statement);
      Check(error.empty(), statement + ": " + error);
      if (!StartsWith(statement, "ATTACH ")) {
        continue;
      }
      attached = true;
      const auto workgroups = example.t.http->RequestsFor("GetWorkGroup");
      Check(!workgroups.empty() && CredentialOf(workgroups.front()) == "...",
            "the recipe signs with the secret it created, whose key id the README spells '...': " + statement);
    }
    Check(attached, "the recipe attaches a catalog: " + Normalized(fences[i].body).substr(0, 80));
  }
  Check(recipes > 0, "the Credentials section carries ATTACH recipes");
}

FED_TEST(ReadmeCredentialRefusalsAreTheExtensionsOwnWords) {
  const auto fences = CredentialsFences(ReadSourceFile(SOURCE_DIR + "/README.md"));
  size_t refusals = 0;
  for (size_t i = 0; i + 1 < fences.size(); i++) {
    if (!Paired(fences, i)) {
      continue;
    }
    refusals++;
    const auto statements = Statements(fences[i].body);
    Example example;
    for (size_t s = 0; s + 1 < statements.size(); s++) {
      const auto error = example.Error(statements[s]);
      Check(error.empty(), statements[s] + ": " + error);
    }
    const auto error = example.Error(statements.back());
    Check(!error.empty(), "the last statement of a refusal example is refused: " + statements.back());
    CheckEq(example.Readable(error), Normalized(fences[i + 1].body),
            "refused in the README's words: " + statements.back());
  }
  Check(refusals > 0, "the Credentials section pairs refusal statements with their texts");
}
