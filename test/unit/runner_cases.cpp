// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <cstdlib>

#include "unit.hpp"

FED_TEST(RunnerAlpha) {
  fedtest::Check(std::getenv("FEDTEST_RUNNER_FAILURE") == nullptr, "selected failure propagates");
}
FED_TEST(RunnerBeta) { fedtest::Check(true, "beta runs"); }
FED_TEST(RunnerGamma) { fedtest::Check(true, "gamma runs"); }
FED_TEST(RunnerDelta) { fedtest::Check(true, "delta runs"); }
FED_TEST(RunnerEpsilon) { fedtest::Check(true, "epsilon runs"); }

FED_TEST_MAIN("runner_cases")
