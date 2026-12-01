// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

namespace duckdb {
class ExtensionLoader;

void RegisterFederationAthenaClearCacheFunction(ExtensionLoader& loader);

}
