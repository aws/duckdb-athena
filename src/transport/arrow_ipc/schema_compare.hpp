// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <cstddef>
#include <string>
#include <vector>

namespace duckdb {

constexpr std::size_t MAX_TYPE_DETAILS_BYTES = 4 * 1024;

std::string FederationShownSpelling(const std::string& spelled);

enum class FederationArrowFieldKind { CHILD, DICTIONARY_VALUE };

struct FederationArrowField {
  int depth = 0;
  FederationArrowFieldKind kind = FederationArrowFieldKind::CHILD;
  std::string format;
  int n_children = 0;
  bool has_dictionary = false;
  std::string name;
  std::string type_details;
  std::string extension_name;
  std::string extension_metadata;
  bool has_extension_name = false;
  bool has_extension_metadata = false;
};

bool FederationArrowFieldsMatch(const std::vector<FederationArrowField>& cached,
                                const std::vector<FederationArrowField>& arrived, std::string& diff);

bool FederationCachedSchemaStillMatches(const std::vector<std::vector<FederationArrowField>>& cached,
                                        const std::vector<std::vector<FederationArrowField>>& arrived,
                                        const std::vector<std::string>& arrived_names, std::string& reason);

}  // namespace duckdb
