// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "transport/arrow_ipc/schema_compare.hpp"

#include <algorithm>
#include <cctype>
#include <cstddef>

namespace duckdb {

namespace {

std::string FieldDiff(const FederationArrowField& a, const FederationArrowField& b) {
  if (a.name != b.name) {
    return "arrived as child field '" + b.name + "' where '" + a.name + "' was expected";
  }
  if (a.format != b.format) {
    return "arrived encoded as '" + b.format + "' but '" + a.format + "' was expected";
  }
  if (a.n_children != b.n_children) {
    return "arrived with a child count of " + std::to_string(b.n_children) + " where " + std::to_string(a.n_children) +
           " was expected";
  }
  if (a.has_dictionary != b.has_dictionary) {
    return b.has_dictionary ? "arrived dictionary-encoded but a plain field was expected"
                            : "arrived as a plain field but a dictionary-encoded one was expected";
  }
  if (a.kind != b.kind) {
    return b.kind == FederationArrowFieldKind::DICTIONARY_VALUE
               ? "arrived as a dictionary value where a regular child field was expected"
               : "arrived as a regular child field where a dictionary value was expected";
  }
  return "";
}

bool SameSpelling(const std::string& a, const std::string& b) {
  return a.size() == b.size() && std::equal(a.begin(), a.end(), b.begin(), [](unsigned char x, unsigned char y) {
           return std::tolower(x) == std::tolower(y);
         });
}

std::string AtDepth(const FederationArrowField& field, const std::string& d) {
  return field.depth > 0 ? "a nested field at depth " + std::to_string(field.depth) + " " + d : d;
}

}  // namespace

std::string FederationShownSpelling(const std::string& spelled) {
  std::size_t cut = std::min(spelled.size(), MAX_TYPE_DETAILS_BYTES);
  while (cut > 0 && cut < spelled.size() && (static_cast<unsigned char>(spelled[cut]) & 0xC0) == 0x80) {
    cut--;
  }
  return spelled.substr(0, cut);
}

bool FederationArrowFieldsMatch(const std::vector<FederationArrowField>& cached,
                                const std::vector<FederationArrowField>& arrived, std::string& diff) {
  const std::size_t common = std::min(cached.size(), arrived.size());
  for (std::size_t i = 0; i < common; i++) {
    if (cached[i].depth != arrived[i].depth) {
      diff = "its nested field layout changed";
      return false;
    }
    const std::string d = FieldDiff(cached[i], arrived[i]);
    if (!d.empty()) {
      diff = AtDepth(cached[i], d);
      return false;
    }
  }
  if (cached.size() != arrived.size()) {
    diff = "its nested field layout changed, with a field count of " + std::to_string(arrived.size()) +
           " arriving where " + std::to_string(cached.size()) + " was expected";
    return false;
  }
  for (std::size_t i = 0; i < common; i++) {
    if (!cached[i].type_details.empty() && !arrived[i].type_details.empty() &&
        !SameSpelling(cached[i].type_details, arrived[i].type_details)) {
      diff = AtDepth(cached[i], "arrived with type details '" + FederationShownSpelling(arrived[i].type_details) +
                                    "' but '" + FederationShownSpelling(cached[i].type_details) + "' were expected");
      return false;
    }
  }
  return true;
}

bool FederationCachedSchemaStillMatches(const std::vector<std::vector<FederationArrowField>>& cached,
                                        const std::vector<std::vector<FederationArrowField>>& arrived,
                                        const std::vector<std::string>& arrived_names, std::string& reason) {
  if (cached.size() != arrived.size()) {
    reason = "the cached schema has a column count of " + std::to_string(cached.size()) + " and " +
             std::to_string(arrived.size()) + " arrived";
    return false;
  }
  for (std::size_t i = 0; i < cached.size(); i++) {
    std::string diff;
    if (!FederationArrowFieldsMatch(cached[i], arrived[i], diff)) {
      const std::string name = i < arrived_names.size() ? arrived_names[i] : std::string();
      reason = "column " + std::to_string(i) + " '" + name + "' " + diff;
      return false;
    }
  }
  return true;
}

}  // namespace duckdb
