// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "fixture.hpp"

namespace fedtest {

inline FixtureOptions NoDefaultSecret() {
  FixtureOptions options;
  options.default_credentials = false;
  return options;
}

}
