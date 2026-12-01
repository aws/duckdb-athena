// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "duckdb/common/string.hpp"

namespace duckdb {
class ExtensionLoader;

void FedSharedRegister(ExtensionLoader& loader, const string& artifact, const string& type_details_key = string());
void RegisterFederationParameterScan(ExtensionLoader& loader);

struct FedArtifactNames {
  string artifact;
  string arrow_scan;
  string arrow_vendor;
  string arrow_text_type;
  string declared_type_key;
  string type_details_key;
  string log_type;
  string transport_log_type;
  string results_state_key;
};

const FedArtifactNames& FedNames();

}  // namespace duckdb
