// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <cstring>
#include <thread>

#include "aws/athena_client.hpp"
#include "fixture_options.hpp"
#include "mock_athena.hpp"
#include "settings/attach_options.hpp"
#include "settings/settings.hpp"
#include "source/profile.hpp"
#include "source/result_source.hpp"

using namespace fedtest;
using duckdb::FederationAthenaConfig;
using duckdb::idx_t;
using duckdb::Value;
using std::string;

namespace {

using OptionMap = duckdb::unordered_map<string, Value>;

FederationAthenaConfig Resolve(FedTestDB &t, const string &endpoint, const OptionMap *options = nullptr) {
  FederationAthenaConfig config;
  t.InTransaction([&](duckdb::ClientContext &context) {
    config = duckdb::FederationAthenaResolveConfig(&context, endpoint, options);
  });
  return config;
}

string ResolveError(FedTestDB &t, const string &endpoint, const OptionMap *options = nullptr) {
  try {
    Resolve(t, endpoint, options);
  } catch (std::exception &ex) {
    return ex.what();
  }
  return "(no error)";
}

FederationAthenaConfig ConfigFor(FedTestDB &t, const string &endpoint = "athena://us-east-1") {
  FastPolling(t);
  return Resolve(t, endpoint);
}

string SubmitAndWait(duckdb::ClientContext &context, const FederationAthenaConfig &config, const string &sql) {
  return duckdb::FederationAthenaSubmitAndWait(context, config, sql,
                                               duckdb::FederationAthenaEngineVersionFor(&context, config));
}

}

FED_TEST(AthenaIsEndpointMatchesSchemeCaseInsensitively) {
  Check(duckdb::FederationAthenaIsEndpoint("athena://us-east-1"), "athena:// is an Athena endpoint");
  Check(duckdb::FederationAthenaIsEndpoint("ATHENA://us-east-1/wg"), "the scheme ignores case");
  Check(!duckdb::FederationAthenaIsEndpoint("fed://localhost"), "fed:// is not");
  Check(!duckdb::FederationAthenaIsEndpoint("athena:/x"), "a malformed scheme is not");
  Check(duckdb::FederationAthenaIsEndpoint("arn:aws:athena"), "arn:aws:athena is");
  Check(duckdb::FederationAthenaIsEndpoint("ARN:AWS:ATHENA"), "the ARN ignores case");
  Check(duckdb::FederationAthenaIsEndpoint("arn:aws-cn:athena"),
        "an Athena ARN in another partition is claimed, so its refusal names the supported one");
  Check(duckdb::FederationAthenaIsEndpoint("arn:aws:athena:us-east-1:123456789012:workgroup/primary"),
        "a longer Athena ARN is claimed, so its refusal names the options");
  Check(!duckdb::FederationAthenaIsEndpoint("arn:aws:glue:us-east-1:123456789012:catalog"), "a Glue ARN is not");
  Check(!duckdb::FederationAthenaIsEndpoint("arn:aws:athenax"), "another service is not");
  Check(!duckdb::FederationAthenaIsEndpoint("arn:aws"), "a cut-off ARN is not");
  for (const auto *path : {" athena://us-east-1", "athena://us-east-1 ", "\tATHENA://", " arn:aws:athena ",
                           "\narn:aws:athena:us-east-1:123456789012:workgroup/wg\n"}) {
    Check(duckdb::FederationAthenaIsEndpoint(path),
          string("surrounding whitespace is ignored by the claim: [") + path + "]");
  }
  for (const auto *path : {"arn :aws:athena", "arn:aws: athena", "athena ://us-east-1", " fed://x", "x athena://"}) {
    Check(!duckdb::FederationAthenaIsEndpoint(path),
          string("whitespace inside the prefix is not claimed: [") + path + "]");
  }
}

FED_TEST(AthenaResolveConfigArnDefaults) {
  FedTestDB t;
  for (const auto *path : {"arn:aws:athena", "ARN:AWS:ATHENA",
                           "arn:aws:athena:::", "arn:aws:athena:", "arn:aws-us-gov:athena", " arn:aws:athena "}) {
    auto config = Resolve(t, path);
    CheckEq(config.region, "us-east-1", string(path) + ": the region of the signing secret");
    CheckEq(config.athena_endpoint, "https://athena.us-east-1.amazonaws.com", string(path) + ": regional endpoint");
    CheckEq(config.workgroup, "primary", string(path) + ": the primary workgroup");
    CheckEq(config.catalog, "AwsDataCatalog", string(path) + ": the default data catalog");
  }
}

FED_TEST(AthenaResolveConfigArnTakesOptions) {
  FedTestDB t;
  OptionMap options{{"Region", Value(" US-WEST-2 ")}, {"WorkGroup", Value("wg_a")}, {"Catalog", Value("other_cat")}};
  auto config = Resolve(t, "arn:aws:athena", &options);
  CheckEq(config.region, "us-west-2", "the Region option, trimmed and folded to lowercase");
  CheckEq(config.athena_endpoint, "https://athena.us-west-2.amazonaws.com", "its endpoint");
  CheckEq(config.workgroup, "wg_a", "the WorkGroup option");
  CheckEq(config.catalog, "other_cat", "the Catalog option");
  OptionMap workgroup_only{{"WorkGroup", Value("wg_b")}};
  config = Resolve(t, "arn:aws:athena", &workgroup_only);
  CheckEq(config.workgroup, "wg_b", "WorkGroup alone");
  CheckEq(config.region, "us-east-1", "with the region of the signing secret");
  OptionMap catalog_only{{"Catalog", Value("cat_b")}};
  CheckEq(Resolve(t, "arn:aws:athena", &catalog_only).catalog, "cat_b", "Catalog alone");
  OptionMap blank{{"Region", Value("  ")}};
  auto error = ResolveError(t, "arn:aws:athena", &blank);
  Check(Contains(error, "option Region is an empty string"), "a blank Region option is refused, not ignored: " + error);
  OptionMap padded{{"WorkGroup", Value(" wg_c ")},
                   {"Catalog", Value(" cat_c ")},
                   {"EngineVersion", Value(" DuckDB ")},
                   {"Database", Value(" db_c ")},
                   {"Schema", Value(" db_c ")}};
  config = Resolve(t, "arn:aws:athena", &padded);
  CheckEq(config.workgroup + "|" + config.catalog + "|" + config.engine_option + "|" + config.default_database,
          "wg_c|cat_c|DuckDB| db_c ",
          "WorkGroup, Catalog and EngineVersion are trimmed while both Database spellings preserve the name");
}

FED_TEST(AthenaResolveConfigArnTakesTheNamedSecretsRegion) {
  FedTestDB t;
  t.Query(
      "CREATE SECRET west (TYPE aws, KEY_ID 'AKIDEXAMPLE2', SECRET 'wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKE2', "
      "REGION 'eu-west-1')");
  OptionMap options{{"Secret", Value("west")}};
  CheckEq(Resolve(t, "arn:aws:athena", &options).region, "eu-west-1",
          "the region of the secret the Secret option names");
}

FED_TEST(AthenaResolveConfigWorkgroupArn) {
  FedTestDB t;
  auto config = Resolve(t, "arn:aws:athena:US-WEST-2:123456789012:workgroup/wg_a");
  CheckEq(config.region, "us-west-2", "the ARN's region, folded to lowercase");
  CheckEq(config.athena_endpoint, "https://athena.us-west-2.amazonaws.com", "its endpoint");
  CheckEq(config.workgroup, "wg_a", "the ARN's workgroup");
  CheckEq(config.catalog, "AwsDataCatalog", "the default data catalog");
  CheckEq(Resolve(t, "arn:aws:athena:eu-west-1:999999999999:workgroup/primary").region, "eu-west-1",
          "the account is not checked");
  for (const auto *region : {"us-gov-west-1", "us-gov-east-1"}) {
    config = Resolve(t, "arn:aws-us-gov:athena:" + string(region) + ":1:workgroup/wg_g");
    CheckEq(config.region + "|" + config.workgroup + "|" + config.athena_endpoint,
            string(region) + "|wg_g|https://athena." + region + ".amazonaws.com",
            "a GovCloud workgroup ARN is accepted and signs for its regional host");
  }
  CheckEq(Resolve(t, "arn:aws:athena:eu-west-1::workgroup/primary").workgroup, "primary", "nor required");
  CheckEq(Resolve(t, "ARN:AWS:ATHENA:us-east-1:1:Workgroup/wg_a ").workgroup, "wg_a",
          "the resource type ignores case like the rest of the ARN, and the name is trimmed");
  OptionMap agree{{"Region", Value("US-WEST-2")}, {"WorkGroup", Value("wg_a")}, {"Catalog", Value("other_cat")}};
  config = Resolve(t, "arn:aws:athena:us-west-2:123456789012:workgroup/wg_a", &agree);
  CheckEq(config.workgroup, "wg_a", "agreeing Region and WorkGroup options are accepted");
  CheckEq(config.catalog, "other_cat", "and Catalog stays an option");
  OptionMap other_region{{"Region", Value("us-east-1")}};
  auto error = ResolveError(t, "arn:aws:athena:us-west-2:123456789012:workgroup/wg_a", &other_region);
  Check(Contains(error, "names region 'us-west-2' and the option Region 'us-east-1' disagrees"),
        "a Region option disagreeing with the ARN is refused: " + error);
  for (const auto *other : {"wg_b", "WG_A"}) {
    OptionMap other_workgroup{{"WorkGroup", Value(other)}};
    error = ResolveError(t, "arn:aws:athena:us-west-2:123456789012:workgroup/wg_a", &other_workgroup);
    Check(Contains(error, "names workgroup 'wg_a' and the option WorkGroup '" + string(other) + "' disagrees"),
          string(other) + ": a WorkGroup option disagreeing with the ARN, in case too, is refused: " + error);
  }
}

FED_TEST(AthenaResolveConfigArnRefusesOtherForms) {
  FedTestDB t;
  for (const auto *path :
       {"arn:aws:athena:us-east-1", "arn:aws:athena::123456789012:", "arn:aws:athena:::datacatalog/AwsDataCatalog",
        "arn:aws:athena:us-east-1:123456789012:datacatalog/AwsDataCatalog",
        "arn:aws:athena::123456789012:workgroup/primary", "arn:aws:athena:us-east-1:1:workgroup/",
        "arn:aws:athena:us-east-1:1:workgroup/a/b", "arn:aws:athena:us-east-1:1:workgroup/a:b",
        "arn:aws:athena:us-east-1:1:workgroup/a,b", "arn:aws:athena:us-east-1:1:workgroup/ ",
        "arn:aws:athena:us-east-1:1:capacity-reservation/r"}) {
    auto error = ResolveError(t, path);
    Check(Contains(error, "is not an ARN this extension attaches") && Contains(error, "Spell it arn:aws:athena") &&
              Contains(error, "TYPE athena, Region '<region>', WorkGroup '<workgroup>'") &&
              Contains(error, "workgroup/<workgroup>"),
          string(path) + " is refused, naming the accepted forms: " + error);
  }
  for (const auto *path : {"arn:aws-cn:athena", "arn:aws-iso:athena:us-iso-east-1:1:workgroup/wg"}) {
    auto error = ResolveError(t, path);
    Check(Contains(error, "only the aws and aws-us-gov partitions") && !Contains(error, "Spell it"),
          string(path) + ": another partition is refused without a spelling to fake: " + error);
  }
}

FED_TEST(AthenaResolveConfigRefusesNoRegionAnywhere) {
  FedTestDB t;
  t.Query(
      "CREATE SECRET noregion (TYPE aws, KEY_ID 'AKIDEXAMPLE3', SECRET 'wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKE3')");
  OptionMap options{{"Secret", Value("noregion")}};
  for (const auto *path : {"arn:aws:athena", "athena://"}) {
    auto error = ResolveError(t, path, &options);
    Check(Contains(error, "names no region") && Contains(error, "Add Region '<region>'"),
          string(path) + " without any region is refused: " + error);
  }
  OptionMap with_region{{"Secret", Value("noregion")}, {"Region", Value("ap-northeast-1")}};
  CheckEq(Resolve(t, "arn:aws:athena", &with_region).region, "ap-northeast-1", "the Region option fills it in");
}

FED_TEST(AthenaResolveConfigDefaults) {
  FedTestDB t;
  auto config = Resolve(t, "athena://us-west-2");
  CheckEq(config.region, "us-west-2", "region from the path");
  CheckEq(config.athena_endpoint, "https://athena.us-west-2.amazonaws.com", "regional endpoint derived");
  CheckEq(config.catalog, "AwsDataCatalog", "default data catalog");
  CheckEq(config.workgroup, "primary", "default workgroup");
  CheckEq(config.default_database, "", "no default database");
  CheckEq(config.engine_version, "", "no engine version override");
}

FED_TEST(AthenaResolveConfigFoldsRegionCase) {
  FedTestDB t;
  auto config = Resolve(t, "athena://US-WEST-2");
  CheckEq(config.region, "us-west-2", "an uppercased path region folds to lowercase");
  CheckEq(config.athena_endpoint, "https://athena.us-west-2.amazonaws.com",
          "the derived endpoint uses the folded region");
}

FED_TEST(AthenaResolveConfigRefusesExtraPathSegments) {
  FedTestDB t;
  auto error = ResolveError(t, "athena://us-east-1/primary/extra");
  Check(Contains(error, "more than one path segment") && Contains(error, "takes only the workgroup") &&
            Contains(error, "athena://us-east-1/<workgroup>"),
        "a second segment after the workgroup is refused with the right spelling: " + error);
  error = ResolveError(t, "athena://us-east-1/primary/");
  Check(Contains(error, "takes only the workgroup"),
        "a trailing slash after the workgroup is the same refusal: " + error);
  error = ResolveError(t, "athena://us-east-1//wg");
  Check(Contains(error, "takes only the workgroup"), "an empty segment is the same refusal: " + error);
}

FED_TEST(AthenaPollAndTimeoutSettingsAreReadWithTheirBounds) {
  FedTestDB t;
  Check(duckdb::FederationAthenaPollMs(&t.Context()) == 200, "default poll interval");
  Check(duckdb::FederationAthenaTimeoutSeconds(&t.Context()) == 900, "default timeout");
  t.Query("SET athena_poll_ms = 25");
  t.Query("SET athena_timeout_seconds = 7");
  Check(duckdb::FederationAthenaPollMs(&t.Context()) == 25, "a non-zero poll interval is kept");
  Check(duckdb::FederationAthenaTimeoutSeconds(&t.Context()) == 7, "a non-zero timeout is kept");
  t.Query("SET athena_poll_ms = 0");
  t.Query("SET athena_timeout_seconds = 0");
  Check(duckdb::FederationAthenaPollMs(&t.Context()) == 200, "poll_ms 0 means the built-in default");
  Check(duckdb::FederationAthenaTimeoutSeconds(&t.Context()) == 900, "timeout 0 means the built-in default");
  t.Query("SET athena_timeout_seconds = 18446744073709551615");
  Check(duckdb::FederationAthenaTimeoutSeconds(&t.Context()) == 31536000,
        "a near-max timeout is clamped to one year instead of overflowing the deadline");
  t.Query("SET athena_timeout_seconds = 31536000");
  Check(duckdb::FederationAthenaTimeoutSeconds(&t.Context()) == 31536000, "the cap itself is kept");
  t.Query("SET athena_poll_ms = 18446744073709551615");
  Check(duckdb::FederationAthenaPollMs(&t.Context()) == 60000,
        "a near-max poll interval is clamped to one minute instead of wrapping chrono's milliseconds");
  t.Query("SET athena_poll_ms = 60000");
  Check(duckdb::FederationAthenaPollMs(&t.Context()) == 60000, "the interval cap itself is kept");
  Check(duckdb::FederationAthenaPollMs(nullptr) == 200 && duckdb::FederationAthenaTimeoutSeconds(nullptr) == 900,
        "without a context the defaults answer");
}

FED_TEST(AthenaResolveConfigPathOuterWhitespaceIsIgnored) {
  FedTestDB t;
  for (const auto *path : {"athena://eu-west-1/wg_a ", " arn:aws:athena:eu-west-1:123456789012:workgroup/wg_a "}) {
    auto config = Resolve(t, path);
    CheckEq(config.region, "eu-west-1", string(path) + ": the region, with the path's surrounding whitespace ignored");
    CheckEq(config.workgroup, "wg_a", string(path) + ": the workgroup, kept as written");
  }
  OptionMap region{{"Region", Value("us-west-2")}};
  CheckEq(Resolve(t, "athena://   ", &region).region, "us-west-2", "a padded athena:// names no region of its own");
}

FED_TEST(AthenaResolveConfigRefusesWhitespaceInsideThePath) {
  FedTestDB t;
  for (const auto *path :
       {"arn: aws :athena", "arn:AWS :athena",
        "arn:aws:athena: : :", "arn:aws:athena: us-east-1 :123456789012:workgroup/wg_a",
        "arn:aws:athena:us-east-1:1234 5678:workgroup/wg_a", "arn:aws:athena:us-east-1:123456789012:workgroup/ wg_a ",
        "arn:aws:athena:us-east-1:123456789012:workgroup/wg a", "athena:// us-east-1", "athena://us east 1",
        "athena://us-east-1/ wg_a ", "athena://us-east-1/wg a", "athena:// /wg_a", "athena://us-east-1\t/wg_a"}) {
    auto error = ResolveError(t, path);
    Check(
        Contains(error, "has whitespace inside it") && Contains(error, "arn:aws:athena:<region>:<account>:workgroup/"),
        string(path) + " is refused for the whitespace inside it, with the forms to use: " + error);
  }
}

FED_TEST(AthenaResolveConfigRefusesWhitespaceInsideOptions) {
  FedTestDB t;
  for (const auto *name : {"Region", "WorkGroup", "Catalog"}) {
    OptionMap options{{name, Value("a b")}};
    auto error = ResolveError(t, "athena://us-east-1", &options);
    Check(Contains(error, string("option ") + name + " 'a b' has whitespace inside it"),
          string(name) + " with whitespace inside is refused, named with its value: " + error);
  }
  t.Query(
      "CREATE SECRET \" spaced \" (TYPE aws, KEY_ID 'AKIDEXAMPLE5', SECRET 'wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKE5', "
      "REGION 'eu-west-2')");
  OptionMap padded{{"Region", Value(" us-west-2 ")}, {"WorkGroup", Value(" wg_a ")}, {"Catalog", Value(" cat_a ")}};
  auto config = Resolve(t, "arn:aws:athena", &padded);
  CheckEq(config.region + "|" + config.workgroup + "|" + config.catalog, "us-west-2|wg_a|cat_a",
          "surrounding whitespace of a trimmed option is still ignored");
  OptionMap spaced{{"Secret", Value(" spaced ")}};
  CheckEq(Resolve(t, "athena://", &spaced).region, "eu-west-2",
          "a Secret value with surrounding whitespace still names the secret spelled that way");
}

FED_TEST(AthenaResolveConfigRefusesRegionsThatAreNotRegions) {
  FedTestDB t;
  for (const auto *region : {"s3", "us-east-1.example.invalid", "us-east-1/../evil", "useast1", "us-east1", "us-east-",
                             "us-east-1a", "us--east-1", "1us-east-1", "-us-east-1"}) {
    const string value = region;
    OptionMap option{{"Region", Value(value)}};
    auto error = ResolveError(t, "arn:aws:athena", &option);
    Check(Contains(error, "the Region option names the region '" + value + "', which is not shaped like an AWS region"),
          value + " as the Region option is refused: " + error);
    error = ResolveError(t, "arn:aws:athena:" + value + ":123456789012:workgroup/wg_a");
    Check(Contains(error, "the ARN names the region '" + value + "', which is not shaped like an AWS region"),
          value + " inside a workgroup ARN is refused: " + error);
    if (value.find('/') == string::npos) {
      error = ResolveError(t, "athena://" + value);
      Check(Contains(error, "the path names the region '" + value + "', which is not shaped like an AWS region"),
            value + " after athena:// is refused: " + error);
    }
  }
  t.Query(
      "CREATE SECRET dotted (TYPE aws, KEY_ID 'AKIDEXAMPLE6', SECRET 'wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKE6', "
      "REGION 'us-east-1.example.invalid')");
  OptionMap dotted{{"Secret", Value("dotted")}};
  for (const auto *path : {"arn:aws:athena", "athena://"}) {
    auto error = ResolveError(t, path, &dotted);
    Check(Contains(error,
                   "the REGION of secret 'dotted' names the region 'us-east-1.example.invalid', which is not shaped "
                   "like an AWS region"),
          string(path) + " falling back to a secret whose REGION is no region is refused: " + error);
  }
  for (const auto *region : {"us-east-1", "US-GOV-WEST-1", "eusc-de-east-1", "ap-southeast-3", "us-isob-east-1"}) {
    OptionMap option{{"Region", Value(region)}};
    CheckEq(Resolve(t, "arn:aws:athena", &option).region, duckdb::StringUtil::Lower(region),
            string(region) + " reads like a region and is accepted in lowercase");
  }
}

FED_TEST(AthenaResolveConfigPathWithoutRegionAndDatabaseLists) {
  FedTestDB t;
  auto config = Resolve(t, "athena://");
  CheckEq(config.region, "us-east-1", "athena:// takes the signing secret's region");
  CheckEq(config.workgroup, "primary", "and the primary workgroup");
  OptionMap region{{"Region", Value("us-west-2")}};
  CheckEq(Resolve(t, "athena://", &region).region, "us-west-2", "or the Region option");
  config = Resolve(t, "athena:///wg");
  CheckEq(config.region, "us-east-1", "an empty region before a workgroup is no region");
  CheckEq(config.workgroup, "wg", "and the workgroup is kept");
  auto error = ResolveError(t, "athena://us-east-1/db_a,db_b");
  Check(Contains(error, "lists databases after the region") && Contains(error, "athena://us-east-1/<workgroup>"),
        "old comma list refused with the new spelling: " + error);
  error = ResolveError(t, "athena:///db_a,db_b");
  Check(Contains(error, "athena://<region>/<workgroup>"),
        "with no region in the path the spelling shows one: " + error);
  OptionMap hint{{"Region", Value("EU-WEST-1")}};
  error = ResolveError(t, "athena:///db_a,db_b", &hint);
  Check(Contains(error, "athena://eu-west-1/<workgroup>"), "or the Region option's: " + error);
}

FED_TEST(AthenaResolveConfigOptions) {
  FedTestDB t;
  OptionMap options{{"workgroup", Value("wg_opt")},
                    {"CATALOG", Value("other_cat")},
                    {"Schema", Value("sales")},
                    {"engineversion", Value("DuckDB")},
                    {"region", Value("US-EAST-1")}};
  auto config = Resolve(t, "athena://us-east-1", &options);
  CheckEq(config.workgroup, "wg_opt", "WorkGroup option, matched without regard to case");
  CheckEq(config.catalog, "other_cat", "Catalog option");
  CheckEq(config.default_database, "sales", "Schema is an alias of Database");
  CheckEq(config.engine_option, "DuckDB", "EngineVersion option, matched without regard to case");
}

FED_TEST(AthenaResolveConfigAliasesAgreeingAndDisagreeing) {
  FedTestDB t;
  OptionMap agree{{"Database", Value("sales")}, {"Schema", Value("SALES")}};
  CheckEq(Resolve(t, "athena://us-east-1", &agree).default_database, "sales",
          "two spellings that agree (ignoring case) resolve to the primary one");
  OptionMap disagree{{"Database", Value("sales")}, {"Schema", Value("hr")}};
  auto error = ResolveError(t, "athena://us-east-1", &disagree);
  Check(Contains(error, "Database 'sales' and Schema 'hr' are two spellings"), "disagreeing aliases refused: " + error);
  OptionMap region_other{{"Region", Value("us-west-2")}};
  error = ResolveError(t, "athena://us-east-1", &region_other);
  Check(Contains(error, "the path names region 'us-east-1' and the option Region 'us-west-2' disagrees"),
        "a Region option disagreeing with the path refused: " + error);
  OptionMap region_ok{{"Region", Value("us-east-1")}};
  CheckEq(Resolve(t, "athena://us-east-1", &region_ok).region, "us-east-1", "a Region option agreeing is accepted");
}

FED_TEST(AthenaResolveConfigWorkgroupPathAndOption) {
  FedTestDB t;
  OptionMap same{{"WorkGroup", Value("wg_a")}};
  CheckEq(Resolve(t, "athena://us-east-1/wg_a", &same).workgroup, "wg_a", "path and option agreeing is accepted");
  for (const auto *other : {"wg_b", "WG_A"}) {
    OptionMap option{{"WorkGroup", Value(other)}};
    auto error = ResolveError(t, "athena://us-east-1/wg_a", &option);
    Check(Contains(error, "the path names workgroup 'wg_a' and the option WorkGroup '" + string(other) + "' disagrees"),
          string(other) + ": path and option disagreeing, in letter case too, is refused: " + error);
  }
}

FED_TEST(AthenaResolveConfigUnknownOptionsListedSorted) {
  FedTestDB t;
  OptionMap options{{"workgrouop", Value("x")}, {"bogus", Value(1)}, {"Region", Value("us-east-1")}};
  auto error = ResolveError(t, "athena://", &options);
  Check(Contains(error, "unknown options: bogus, workgrouop") && Contains(error, "\"Invalid Input\""),
        "unknown options refused as invalid input, sorted, before the path is read: " + error);
  Check(Contains(error,
                 "An Athena ATTACH takes Region, WorkGroup, Catalog, S3Tables, Database, Schema, Secret, "
                 "EngineVersion, EncryptionOption, KmsKey, in any letter case."),
        "accepted names listed: " + error);
}

FED_TEST(AthenaResolveConfigEncryptionOptions) {
  FedTestDB t;
  CheckEq(Resolve(t, "athena://us-east-1").encryption_option, "", "no encryption option by default");
  OptionMap sse_s3{{"EncryptionOption", Value("sse_s3")}};
  auto config = Resolve(t, "athena://us-east-1", &sse_s3);
  CheckEq(config.encryption_option, "SSE_S3", "EncryptionOption is normalized to upper case");
  CheckEq(config.kms_key, "", "SSE_S3 carries no key");
  const string key = "arn:aws:kms:us-west-2:111122223333:key/1234abcd-12ab-34cd-56ef-1234567890ab";
  OptionMap sse_kms{{"EncryptionOption", Value("SSE_KMS")}, {"KmsKey", Value(key)}};
  config = Resolve(t, "athena://us-east-1", &sse_kms);
  CheckEq(config.encryption_option, "SSE_KMS", "SSE_KMS accepted with a key");
  CheckEq(config.kms_key, key, "the key is kept unchanged");
}

FED_TEST(AthenaResolveConfigEncryptionRefusals) {
  FedTestDB t;
  const string key = "arn:aws:kms:us-west-2:111122223333:key/1234abcd-12ab-34cd-56ef-1234567890ab";
  OptionMap kms_without_key{{"EncryptionOption", Value("SSE_KMS")}};
  auto error = ResolveError(t, "athena://us-east-1", &kms_without_key);
  Check(Contains(error, "needs a KmsKey"), "SSE_KMS without a KmsKey refused: " + error);
  OptionMap s3_with_key{{"EncryptionOption", Value("SSE_S3")}, {"KmsKey", Value(key)}};
  error = ResolveError(t, "athena://us-east-1", &s3_with_key);
  Check(Contains(error, "takes no KmsKey"), "SSE_S3 with a KmsKey refused rather than dropping the key: " + error);
  OptionMap key_alone{{"KmsKey", Value(key)}};
  error = ResolveError(t, "athena://us-east-1", &key_alone);
  Check(Contains(error, "is set without EncryptionOption"), "a KmsKey with no EncryptionOption refused: " + error);
  OptionMap cse{{"EncryptionOption", Value("CSE_KMS")}, {"KmsKey", Value("k")}};
  error = ResolveError(t, "athena://us-east-1", &cse);
  Check(Contains(error, "'CSE_KMS' is not supported") && Contains(error, "SSE_S3 or SSE_KMS"),
        "CSE_KMS refused naming the supported options: " + error);
}

FED_TEST(AthenaResolveConfigReadsSettings) {
  FedTestDB t;
  t.Query("SET athena_endpoint = 'https://athena-fips.us-east-1.amazonaws.com'");
  t.Query("SET athena_workgroup = 'wg_setting'");
  auto config = Resolve(t, "athena://us-east-1");
  CheckEq(config.athena_endpoint, "https://athena-fips.us-east-1.amazonaws.com", "endpoint setting");
  CheckEq(config.workgroup, "wg_setting", "workgroup setting used when the ATTACH names none");
  CheckEq(Resolve(t, "athena://us-east-1/wg_path").workgroup, "wg_path", "the path wins over the setting");
  OptionMap options{{"WorkGroup", Value("wg_opt")}};
  CheckEq(Resolve(t, "athena://us-east-1", &options).workgroup, "wg_opt", "the option wins over the setting");
}

FED_TEST(AthenaResolveConfigPinsTheOptionAndLeavesTheSettingToSubmission) {
  FedTestDB t;
  t.Query("SET athena_engine_version = 'Athena engine version 3'");
  CheckEq(Resolve(t, "athena://us-east-1").engine_option, "",
          "the setting is not folded into the catalog at ATTACH: every submission reads it");
  OptionMap options{{"EngineVersion", Value("DuckDB")}};
  CheckEq(Resolve(t, "athena://us-east-1", &options).engine_option, "DuckDB", "the option pins the catalog");
  OptionMap unknown{{"EngineVersion", Value("Athena engine version 27")}};
  Check(Contains(ResolveError(t, "athena://us-east-1", &unknown), "'DuckDB' and 'Athena engine version 3'"),
        "an option the extension does not know fails resolution naming both accepted names");
}

FED_TEST(AthenaSettingsRegisteredWithDefaults) {
  FedTestDB t;
  CheckEq(t.Scalar("SELECT current_setting('athena_workgroup')"), "primary", "workgroup default");
  CheckEq(t.Scalar("SELECT current_setting('athena_poll_ms')"), "200", "poll default");
  CheckEq(t.Scalar("SELECT current_setting('athena_timeout_seconds')"), "900", "timeout default");
  CheckEq(t.Scalar("SELECT current_setting('athena_endpoint')"), "", "endpoint default");
  CheckEq(t.Scalar("SELECT current_setting('athena_glue_endpoint')"), "", "glue endpoint default");
  CheckEq(t.Scalar("SELECT current_setting('athena_engine_version')"), "", "engine_version default sends no field");
}

FED_TEST(AthenaAttachSendsWorkgroupAndCatalogCalls) {
  FedTestDB t;
  MockAthena athena(t);
  athena.workgroups["wg_a"] = MockWorkGroup();
  athena.AddDatabase("sales");
  AttachAthena(t, "WORKGROUP 'wg_a'");
  auto wg = athena.Bodies("GetWorkGroup");
  Check(wg.size() == 1 && MockAthena::Field(wg[0], "WorkGroup") == "wg_a", "GetWorkGroup names the option's workgroup");
  auto dbs = athena.Bodies("ListDatabases");
  Check(dbs.size() == 1 && MockAthena::Field(dbs[0], "CatalogName") == "AwsDataCatalog" &&
            MockAthena::Field(dbs[0], "WorkGroup") == "wg_a",
        "ListDatabases names the catalog and the workgroup");
  auto cats = athena.Count("ListDataCatalogs");
  Check(cats == 0, "ListDataCatalogs is no longer called at ATTACH - a ListDatabases call validates the catalog");
  Check(athena.Count("ListTableMetadata") == 0, "no table is read at ATTACH");
  CheckEq(t.Scalar("SELECT type FROM duckdb_databases() WHERE database_name = 'ath'"), "athena",
          "the catalog type is athena");
}

FED_TEST(AthenaAttachRefusesUnknownOption) {
  FedTestDB t;
  MockAthena athena(t);
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, WorkGrouop 'audited')");
  Check(Contains(error, "Invalid Input Error: Athena ATTACH: unknown options: workgrouop"), "typo refused: " + error);
  Check(t.http->Requests().empty(), "refused before any request");
}

FED_TEST(AthenaAttachMissingWorkgroup) {
  FedTestDB t;
  MockAthena athena(t);
  auto error = t.QueryError("ATTACH 'athena://us-east-1/sales_db' AS ath (TYPE athena)");
  Check(Contains(error, "athena:GetWorkGroup") && Contains(error, "HTTP 400") &&
            Contains(error, "WorkGroup is not found: sales_db"),
        "Athena's error message for a missing workgroup: " + error);
  Check(athena.Count("ListDataCatalogs") == 0, "nothing listed after the workgroup was refused");
}

FED_TEST(AthenaAttachDisabledWorkgroup) {
  FedTestDB t;
  MockAthena athena(t);
  athena.workgroups["primary"].state = "disabled";
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena)");
  Check(Contains(error, "workgroup 'primary' in us-east-1 is DISABLED"), "disabled workgroup refused: " + error);
  Check(athena.Count("GetWorkGroup") == 1 && athena.Count("ListDataCatalogs") == 0 &&
            athena.Count("StartQueryExecution") == 0,
        "the refusal stops at GetWorkGroup, before any enumeration or submission");
}

FED_TEST(AthenaAttachOutputLocationRefusedBeforeAnyRequest) {
  FedTestDB t;
  MockAthena athena(t);
  for (const string spelling : {"OutputLocation", "S3OutputLocation", "outputlocation"}) {
    auto error =
        t.QueryError("ATTACH 'athena://us-east-1/sales_db' AS ath (TYPE athena, " + spelling + " 's3://mine/out/')");
    Check(Contains(error, "OutputLocation 's3://mine/out/' is set from SQL") && Contains(error, "another account") &&
              !Contains(error, "WorkGroup is not found"),
          spelling + " is refused as a client result location before the unknown workgroup is looked up: " + error);
    Check(t.http->Requests().empty(), spelling + " made no request");
  }
  Check(Contains(t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, OutputLocation)"), "another account"),
        "a bare OutputLocation flag is refused the same way, never asked for a string value");
  Check(Contains(t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, OutputLocation 's3://a/', "
                              "S3OutputLocation 's3://b/')"),
                 "another account"),
        "two disagreeing spellings are refused the same way, never asked to agree");
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, Bogus 'x', OutputLocation 's3://mine/')");
  Check(Contains(error, "another account") && !Contains(error, "unknown options"),
        "the client location is refused before any other option is read: " + error);
  AttachAthena(t);
  Check(athena.Count("GetWorkGroup") == 1 && athena.Submissions().empty(),
        "the same connection attaches once the option is dropped");
}

FED_TEST(AthenaAttachOutputLocationRefusedOnASecondConnectionLeavesTheFirstIntact) {
  AttachedWorkGroup f(true);
  duckdb::Connection second(f.t.db);
  auto refused = second.Query("ATTACH 'athena://us-east-1' AS other (TYPE athena, OutputLocation 's3://mine/')");
  Check(refused->HasError() && Contains(refused->GetError(), "another account"),
        "the second connection's client location is refused: " + refused->GetError());
  Check(f.athena.Count("GetWorkGroup") == 1, "the refusal added no GetWorkGroup to the first connection's one");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the first connection's catalog still answers");
  CheckEq(f.t.Scalar("SELECT count(*) FROM duckdb_databases() WHERE database_name = 'other'"), "0",
          "nothing was attached for the refused statement");
}

FED_TEST(AthenaOutputLocationHasNoPathBesidesTheAttachOption) {
  FedTestDB t;
  MockAthena athena(t);
  const string attach = "ATTACH 'athena://us-east-1' AS bad (TYPE athena, OutputLocation 's3://mine/')";
  for (const string &statement : {"PREPARE attach_it AS " + attach, string("EXECUTE attach_it"), "EXPLAIN " + attach}) {
    Check(t.con.Query(statement)->HasError() && t.http->Requests().empty(),
          statement + " fails without a request, so it is no path for a client location");
  }
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_databases() WHERE database_name = 'bad'"), "0", "nothing attached");
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_settings() WHERE name ILIKE 'athena%' AND "
                   "(name ILIKE '%output%' OR name ILIKE '%location%')"),
          "0", "no setting names a result location, so a SET before or between statements has no path to one");
  AttachAthena(t);
  Check(t.con.Query("SELECT * FROM athena_query('ath', 'SELECT 1', OutputLocation := 's3://mine/')")->HasError() &&
            athena.Submissions().empty(),
        "athena_query takes no result location and submits nothing");
}

FED_TEST(AthenaAttachRefusesAWorkgroupWithoutAResultHome) {
  FedTestDB t;
  MockAthena athena(t);
  auto &wg = athena.workgroups["primary"];
  wg.managed_results = false;
  wg.output_location.clear();
  for (const bool enforced : {false, true}) {
    wg.enforce_configuration = enforced;
    auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena)");
    Check(Contains(error, "workgroup 'primary' has no query result location") &&
              Contains(error, "No output location provided"),
          string(enforced ? "an enforcing" : "a non-enforcing") +
              " workgroup with neither managed results nor a location is refused at ATTACH: " + error);
  }
  Check(athena.Count("GetWorkGroup") == 2 && athena.Count("ListDatabases") == 0 && athena.Submissions().empty(),
        "each refusal stops at GetWorkGroup, before any enumeration or submission");
  athena.override_op["GetWorkGroup"] = FakeResponse::Json(
      "{\"WorkGroup\":{\"Name\":\"primary\",\"State\":\"ENABLED\",\"Configuration\":{\"EngineVersion\":"
      "{\"SelectedEngineVersion\":\"AUTO\",\"EffectiveEngineVersion\":\"DuckDB\"},\"ResultConfiguration\":{},"
      "\"EnforceWorkGroupConfiguration\":false}}}");
  Check(Contains(t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena)"), "has no query result location"),
        "the service's own shape of such a workgroup, an empty ResultConfiguration and no managed-results block, "
        "is refused the same way");
  athena.override_op.erase("GetWorkGroup");
  wg.output_location = "s3://results-bucket/prefix/";
  AttachAthena(t);
  Check(athena.Count("GetWorkGroup") == 4, "the workgroup attaches once an administrator gives it a location");
}

FED_TEST(AthenaAttachRefusesAWorkgroupWithoutAResultHomeNamedByTheSettingOrTheOption) {
  FedTestDB t;
  MockAthena athena(t);
  athena.workgroups["stranded"].managed_results = false;
  t.Query("SET athena_workgroup = 'stranded'");
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena)");
  Check(Contains(error, "workgroup 'stranded' has no query result location"),
        "the workgroup the setting names is checked like one named in the path: " + error);
  t.Query("RESET athena_workgroup");
  error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, WorkGroup 'stranded')");
  Check(Contains(error, "workgroup 'stranded' has no query result location"),
        "and so is the workgroup the WorkGroup option names: " + error);
  Check(athena.Count("GetWorkGroup") == 2 && athena.Count("ListDatabases") == 0,
        "nothing enumerated after either refusal");
}

FED_TEST(AthenaAttachRefusesAWorkgroupWithoutAResultHomeOnASecondConnection) {
  AttachedWorkGroup f(true, {}, "athena://us-east-1", "",
                      [](MockAthena &athena) { athena.workgroups["stranded"].managed_results = false; });
  duckdb::Connection second(f.t.db);
  auto refused = second.Query("ATTACH 'athena://us-east-1/stranded' AS other (TYPE athena)");
  Check(refused->HasError() && Contains(refused->GetError(), "workgroup 'stranded' has no query result location"),
        "the second connection's workgroup is refused: " + refused->GetError());
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the first connection's catalog still answers");
  CheckEq(f.t.Scalar("SELECT count(*) FROM duckdb_databases() WHERE database_name = 'other'"), "0",
          "nothing was attached for the refused statement");
}

FED_TEST(AthenaQueryUsesWorkgroupResultLocation) {
  AttachedWorkGroup f(false, {}, "athena://us-east-1", "",
                      [](MockAthena &athena) { athena.workgroups["primary"].output_location = "s3://wg-bucket/"; });
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the scan works");
  auto submissions = f.athena.Submissions();
  Check(!submissions.empty(), "a query was submitted");
  if (!submissions.empty()) {
    Check(!submissions[0].has_result_configuration,
          "no client ResultConfiguration key at all: the workgroup's location is used");
  }
}

FED_TEST(AthenaQueryEncryptionRidesOnEverySubmission) {
  AttachedWorkGroup f(false, {}, "athena://us-east-1", "EncryptionOption 'sse_s3'",
                      [](MockAthena &athena) { athena.workgroups["primary"].output_location = "s3://wg-bucket/"; });
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the scan works");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders WHERE id > 1"), "2", "a second scan works");
  auto submissions = f.athena.Submissions();
  Check(submissions.size() == 2, "two queries were submitted");
  for (auto &submission : submissions) {
    Check(submission.has_result_configuration && submission.result_configuration_keys == 1 &&
              submission.encryption_configuration_keys == 1 && submission.encryption_option == "SSE_S3",
          "ResultConfiguration carries EncryptionConfiguration {EncryptionOption: SSE_S3}, normalized, and nothing "
          "else");
    CheckEq(submission.output_location, "", "no client OutputLocation ever rides with the encryption block");
    CheckEq(submission.encryption_kms_key, "", "SSE_S3 sends no KmsKey");
  }
}

FED_TEST(AthenaQueryEncryptionKmsKeyRidesUnchanged) {
  const string key = "arn:aws:kms:us-west-2:111122223333:key/1234abcd-12ab-34cd-56ef-1234567890ab";
  AttachedWorkGroup f(false, {}, "athena://us-east-1", "EncryptionOption 'SSE_KMS', KmsKey '" + key + "'",
                      [](MockAthena &athena) { athena.workgroups["primary"].output_location = "s3://wg-bucket/"; });
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the scan works");
  auto submissions = f.athena.Submissions();
  Check(!submissions.empty(), "a query was submitted");
  if (!submissions.empty()) {
    Check(submissions[0].result_configuration_keys == 1 && submissions[0].encryption_configuration_keys == 2 &&
              submissions[0].encryption_option == "SSE_KMS" && submissions[0].encryption_kms_key == key,
          "the key rides as EncryptionConfiguration {EncryptionOption: SSE_KMS, KmsKey: <arn>} unchanged");
    CheckEq(submissions[0].output_location, "", "no client OutputLocation rides");
  }
}

FED_TEST(AthenaAttachEncryptionAgainstManagedResultsRefused) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, EncryptionOption 'SSE_S3')");
  Check(Contains(error, "EncryptionOption 'SSE_S3'") && Contains(error, "managed query results") &&
            Contains(error, "cannot be used with workgroup"),
        "encryption options refused at ATTACH on a managed-results workgroup: " + error);
  Check(athena.Submissions().empty(), "nothing submitted after the refusal");
}

FED_TEST(AthenaAttachEncryptionRefusalsBeforeAnyRequest) {
  FedTestDB t;
  MockAthena athena(t);
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, EncryptionOption 'SSE_KMS')");
  Check(Contains(error, "needs a KmsKey"), "SSE_KMS without a KmsKey refused at ATTACH: " + error);
  error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, KmsKey 'k')");
  Check(Contains(error, "is set without EncryptionOption"), "a KmsKey alone refused at ATTACH: " + error);
  Check(t.http->Requests().empty(), "refused before any request");
}

FED_TEST(AthenaAttachEncryptionAgainstEnforcedWorkgroupRefused) {
  FedTestDB t;
  MockAthena athena(t);
  athena.workgroups["primary"].managed_results = false;
  athena.workgroups["primary"].output_location = "s3://wg-bucket/";
  athena.workgroups["primary"].enforce_configuration = true;
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, EncryptionOption 'SSE_S3')");
  Check(Contains(error, "EncryptionOption 'SSE_S3'") && Contains(error, "enforces its own configuration"),
        "encryption refused at ATTACH when the workgroup overrides client settings: " + error);
  Check(athena.Submissions().empty(), "nothing submitted after the refusal");
}

FED_TEST(AthenaAttachEnforcedWorkgroupWithoutEncryptionWorks) {
  AttachedWorkGroup f(false, {}, "athena://us-east-1", "", [](MockAthena &athena) {
    athena.workgroups["primary"].output_location = "s3://wg-bucket/";
    athena.workgroups["primary"].enforce_configuration = true;
  });
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3",
          "an enforcing workgroup without client encryption attaches and reads");
}

FED_TEST(AthenaAttachCatalogMustBeListed) {
  FedTestDB t;
  MockAthena athena(t);
  athena.catalogs = {"AwsDataCatalog", "lake"};
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, Catalog 'nope')");
  Check(Contains(error, "could not read the databases of data catalog 'nope'"),
        "a catalog the ListDatabases call cannot read is refused at ATTACH: " + error);
  Check(Contains(error, "The data catalogs Athena lists are AwsDataCatalog, lake"),
        "and the refusal still names what Athena does list, from the error-path ListDataCatalogs: " + error);
  Check(FedPrefixCount(error) == 1, "the Athena prefix appears once, not doubled: " + error);
  Check(athena.Count("GetCatalogs") == 0, "an ATTACH that did not name S3Tables never calls Glue, even to describe");
}

FED_TEST(AthenaAttachOtherCatalogByOption) {
  FedTestDB t;
  MockAthena athena(t);
  athena.catalogs = {"AwsDataCatalog", "Lake"};
  athena.AddDatabase("raw", "lake");
  AttachAthena(t, "catalog 'lake'");
  auto dbs = athena.Bodies("ListDatabases");
  Check(dbs.size() == 1 && MockAthena::Field(dbs[0], "CatalogName") == "lake",
        "the Catalog option's value is what ListDatabases asks for");
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_schemas() WHERE database_name = 'ath' AND schema_name = 'raw'"), "1",
          "the catalog's database is a schema");
}

FED_TEST(AthenaAttachDefaultDatabase) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  athena.AddDatabase("other");
  FastPolling(t);
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, Database 'missing')");
  Check(Contains(error, "Database 'missing' is not a database of data catalog 'AwsDataCatalog' in us-east-1"),
        "an unknown default database refused at ATTACH: " + error);
  Check(!Contains(error, "other") && !Contains(error, "sales"), "the error omits available databases: " + error);
  athena.databases.clear();
  athena.databases["AwsDataCatalog"];
  error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, Database 'missing')");
  Check(Contains(error, "Database 'missing' is not a database of data catalog 'AwsDataCatalog' in us-east-1") &&
            !Contains(error, "Its databases are:"),
        "an unknown database is refused without an empty list: " + error);
  AddOrders(athena);
  AttachAthena(t, "Database 'sales'");
  CheckEq(t.Scalar("SELECT max(id) FROM ath.orders"), "3", "an unqualified name resolves in the default database");
}

FED_TEST(AthenaAttachEndpointSetting) {
  FedTestDB t;
  MockAthena athena(t);
  t.Query("SET athena_endpoint = 'https://athena-fips.us-east-1.amazonaws.com'");
  AttachAthena(t);
  auto requests = t.http->Requests();
  Check(!requests.empty() && Contains(requests[0].url, "https://athena-fips.us-east-1.amazonaws.com/"),
        "the endpoint setting is where requests go");
  t.Query("SET athena_endpoint = 'http://127.0.0.1:9000'");
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath2 (TYPE athena)");
  Check(Contains(error, "is not allowed by the athena_endpoint setting"),
        "a non-AWS endpoint refused before signing: " + error);
}

FED_TEST(AthenaAttachWithoutHttpfsClient) {
  FixtureOptions options;
  options.fake_http = false;
  FedTestDB t(options);
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena)");
  Check(Contains(error, "could not reach Athena at https://athena.us-east-1.amazonaws.com") &&
            Contains(error, "'" + duckdb::HTTPUtil::Get(t.Instance()).GetName() + "'"),
        "the built-in client is refused, and the error names it: " + error);
}

FED_TEST(AthenaAttachUnrecognisedHttpBackend) {
  FedTestDB t;
  MockAthena athena(t);
  t.http->name = "SomethingElse";
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena)");
  Check(Contains(error, "not a recognised httpfs backend"),
        "an unknown HTTP backend cannot carry a signature: " + error);
}

FED_TEST(AthenaRpcIsSignedJsonPost) {
  FedTestDB t;
  MockAthena athena(t);
  AttachAthena(t);
  auto requests = t.http->RequestsFor("GetWorkGroup");
  Check(requests.size() == 1, "one GetWorkGroup");
  if (!requests.empty()) {
    auto &r = requests[0];
    CheckEq(r.Header("X-Amz-Target"), "AmazonAthena.GetWorkGroup", "target header");
    Check(Contains(r.Header("Authorization"), "/us-east-1/athena/aws4_request"), "signed for athena in the region");
    Check(Contains(r.Header("Content-Type"), "application/x-amz-json-1.1"), "JSON 1.1 content type");
    idx_t content_types = 0;
    for (auto &header : r.headers) {
      content_types += duckdb::StringUtil::CIEquals(header.first, "Content-Type") ? 1 : 0;
    }
    Check(content_types == 1, "exactly one Content-Type field line on the wire: " + std::to_string(content_types));
    CheckEq(r.body, "{\"WorkGroup\":\"primary\"}", "GetWorkGroup body");
  }
}

FED_TEST(AthenaRpcTransportErrorAndBadBodies) {
  FedTestDB t;
  MockAthena athena(t);
  athena.override_op["GetWorkGroup"] = FakeResponse::TransportError("connection refused");
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena)");
  Check(Contains(error, "athena:GetWorkGroup to https://athena.us-east-1.amazonaws.com did not answer") &&
            Contains(error, "connection refused"),
        "a transport failure names the operation: " + error);
  athena.override_op["GetWorkGroup"] = FakeResponse::Json("not json");
  error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena)");
  Check(Contains(error, "athena:GetWorkGroup did not answer JSON"), "non-JSON refused: " + error);
  athena.override_op["GetWorkGroup"] = FakeResponse::Json("[1,2]");
  error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena)");
  Check(Contains(error, "answered JSON that is not an object"), "a JSON array refused: " + error);
  athena.override_op["GetWorkGroup"] = FakeResponse::Json("{\"WorkGroup\":\"primary\"}");
  error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena)");
  Check(Contains(error, "athena:GetWorkGroup for 'primary' answered no WorkGroup"),
        "a WorkGroup that is not an object refused: " + error);
}

FED_TEST(AthenaGetWorkGroupParsing) {
  FedTestDB t;
  MockAthena athena(t);
  athena.workgroups["primary"].effective_engine = "";
  athena.workgroups["primary"].selected_engine = "DuckDB";
  athena.workgroups["primary"].managed_results = false;
  athena.workgroups["primary"].output_location = "s3://wg/";
  auto config = ConfigFor(t);
  t.InTransaction([&](duckdb::ClientContext &context) {
    auto info = duckdb::FederationAthenaGetWorkGroup(context, config);
    CheckEq(info.name, "primary", "name");
    CheckEq(info.state, "ENABLED", "state");
    CheckEq(info.engine_version, "DuckDB", "selected version used when no effective one");
    Check(info.has_output_location, "output location seen");
    Check(!info.managed_results_enabled, "managed results off");
    Check(!info.enforce_configuration, "enforcement off when the response says false");
  });
  athena.workgroups["primary"].enforce_configuration = true;
  t.InTransaction([&](duckdb::ClientContext &context) {
    auto info = duckdb::FederationAthenaGetWorkGroup(context, config);
    Check(info.enforce_configuration, "EnforceWorkGroupConfiguration true is parsed");
  });
  athena.override_op["GetWorkGroup"] = FakeResponse::Json(
      "{\"WorkGroup\":{\"Name\":\"primary\",\"State\":\"ENABLED\",\"Configuration\":{"
      "\"EngineVersion\":\"x\",\"ResultConfiguration\":{},"
      "\"ManagedQueryResultsConfiguration\":{\"Enabled\":false}}}}");
  t.InTransaction([&](duckdb::ClientContext &context) {
    auto info = duckdb::FederationAthenaGetWorkGroup(context, config);
    CheckEq(info.engine_version, "", "a non-object EngineVersion reports none");
    Check(!info.has_output_location, "an empty ResultConfiguration has no output location");
    Check(!info.managed_results_enabled, "Enabled false");
  });
}

FED_TEST(AthenaMetadataPagination) {
  FedTestDB t;
  MockAthena athena(t);
  athena.page_size = 1;
  athena.catalogs = {"a_cat", "AwsDataCatalog", "z_cat"};
  AddOrders(athena);
  athena.AddDatabase("db2");
  athena.AddDatabase("db3");
  athena.AddTable("sales", Table("returns", {{"id", "bigint"}}), "SELECT 1::BIGINT AS id");
  athena.AddTable("sales", Table("refunds", {{"id", "bigint"}}), "SELECT 2::BIGINT AS id");
  AttachAthena(t);
  Check(athena.Count("ListDataCatalogs") == 0, "ListDataCatalogs is not called at ATTACH anymore");
  Check(athena.Count("ListDatabases") == 3, "three database pages followed");
  auto bodies = athena.Bodies("ListDatabases");
  Check(bodies.size() == 3 && MockAthena::Field(bodies[0], "NextToken").empty() &&
            MockAthena::Field(bodies[1], "NextToken") == MockAthena::Token(1) &&
            MockAthena::Field(bodies[2], "NextToken") == MockAthena::Token(2),
        "each page sends the previous page's NextToken");
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_schemas() WHERE database_name = 'ath' AND schema_name IN "
                   "('db2','db3','sales')"),
          "3", "every database on every page is a schema");
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_tables() WHERE database_name = 'ath' AND schema_name = 'sales'"), "3",
          "every table on every page is visible");
  Check(TablePagesOf(athena, "sales") == 3, "three table pages followed for sales");
}

FED_TEST(AthenaMetadataPaginationIsBounded) {
  FedTestDB t;
  MockAthena athena(t);
  athena.override_op["ListDatabases"] = FakeResponse::Json("{\"DatabaseList\":[],\"NextToken\":\"forever\"}");
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena)");
  Check(Contains(error,
                 "athena:ListDatabases at https://athena.us-east-1.amazonaws.com was still returning a "
                 "NextToken after 1000 pages"),
        "a token that never clears stops: " + error);
  Check(athena.Count("ListDatabases") == 1000, "exactly the bound of pages requested");
}

FED_TEST(AthenaMetadataToleratesOddEntries) {
  FedTestDB t;
  MockAthena athena(t);
  athena.override_op["ListDatabases"] =
      FakeResponse::Json("{\"DatabaseList\":[\"x\",{\"Name\":\"\"},{\"Name\":\"sales\"}]}");
  athena.AddDatabase("sales");
  AttachAthena(t);
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_schemas() WHERE database_name = 'ath' AND schema_name = 'sales'"), "1",
          "the one well-formed database ListDatabases returned is a schema");
  t.Query("DETACH ath");
  athena.override_op["ListDatabases"] = FakeResponse::Json("{\"DatabaseList\":null}");
  AttachAthena(t);
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_schemas() WHERE database_name = 'ath' AND schema_name <> 'main'"), "0",
          "a non-array database list reads as no databases");
}

FED_TEST(AthenaListTableMetadataShapes) {
  FedTestDB t;
  MockAthena athena(t);
  athena.AddDatabase("sales");
  athena.override_op["ListTableMetadata"] = FakeResponse::Json(
      "{\"TableMetadataList\":[7,"
      "{\"Name\":\"ice\",\"TableType\":\"EXTERNAL_TABLE\",\"Parameters\":{\"table_type\":\"ICEBERG\","
      "\"recordCount\":\"bad\",\"numRows\":\"42\"},\"Columns\":[{\"Name\":\"a\",\"Type\":\"int\"},5],"
      "\"PartitionKeys\":[{\"Name\":\"dt\",\"Type\":\"string\"}]},"
      "{\"Name\":\"plain\",\"Parameters\":{\"recordCount\":\"-1\"},\"Columns\":[{\"Name\":\"b\",\"Type\":\"string\"}]},"
      "{\"Name\":\"noparams\",\"Parameters\":\"x\",\"Columns\":{}},"
      "{\"Name\":\"both\",\"Parameters\":{\"recordCount\":\"10\",\"numRows\":\"20\"},"
      "\"Columns\":[{\"Name\":\"d\",\"Type\":\"int\"}]},"
      "{\"Name\":\"\",\"Columns\":[{\"Name\":\"c\",\"Type\":\"int\"}]}]}");
  auto config = ConfigFor(t);
  t.InTransaction([&](duckdb::ClientContext &context) {
    auto tables = duckdb::FederationAthenaListTableMetadata(context, config, "AwsDataCatalog", "sales");
    Check(tables.size() == 4, "named object entries only: " + std::to_string(tables.size()));
    if (tables.size() != 4) {
      return;
    }
    auto &ice = tables[0];
    CheckEq(ice.name, "ice", "first table");
    Check(ice.row_count.IsValid() && ice.row_count.GetIndex() == 42, "numRows used when recordCount does not parse");
    Check(ice.columns.size() == 2 && ice.columns[1].partition_key && ice.columns[1].name == "dt" &&
              !ice.columns[0].partition_key,
          "partition keys appended last");
    Check(!tables[1].row_count.IsValid(), "a negative count is no count");
    Check(tables[2].columns.empty() && !tables[2].row_count.IsValid(), "non-array Columns and non-object Parameters");
    Check(tables[3].row_count.IsValid() && tables[3].row_count.GetIndex() == 10,
          "recordCount wins over numRows when both parse");
  });
  athena.override_op["ListTableMetadata"] = FakeResponse::Json("{\"TableMetadataList\":{}}");
  t.InTransaction([&](duckdb::ClientContext &context) {
    Check(duckdb::FederationAthenaListTableMetadata(context, config, "AwsDataCatalog", "sales").empty(),
          "a non-array list reads as no tables");
  });
}

FED_TEST(AthenaSubmitRecordsWorkgroupAndFreshToken) {
  FedTestDB t;
  MockAthena athena(t);
  athena.running_polls = 3;
  auto config = ConfigFor(t);
  config.workgroup = "wg \"quoted\"";
  t.InTransaction([&](duckdb::ClientContext &context) {
    auto first = SubmitAndWait(context, config, "SELECT 'a\"b' AS x");
    auto second = SubmitAndWait(context, config, "SELECT 2");
    CheckEq(first, "qid-1", "the execution id is returned");
    CheckEq(second, "qid-2", "a second submission is a second execution");
  });
  auto submissions = athena.Submissions();
  Check(submissions.size() == 2, "two StartQueryExecution");
  if (submissions.size() == 2) {
    CheckEq(submissions[0].query, "SELECT 'a\"b' AS x", "QueryString is JSON-escaped and arrives intact");
    CheckEq(submissions[0].workgroup, "wg \"quoted\"", "WorkGroup is JSON-escaped");
    Check(submissions[0].token.size() == 32, "a 128-bit hex ClientRequestToken: " + submissions[0].token);
    Check(submissions[0].token != submissions[1].token, "a fresh token per submission");
    Check(!submissions[0].has_result_configuration && !submissions[1].has_result_configuration,
          "the submit body carries no ResultConfiguration key");
  }
  Check(athena.Count("GetQueryExecution") == 8, "QUEUED, RUNNING, RUNNING, then SUCCEEDED, for each of two");
  Check(athena.Stopped().empty(), "nothing stopped on success");
}

FED_TEST(AthenaSubmitEngineVersionRideMatrix) {
  FedTestDB t;
  MockAthena athena(t);
  auto config = ConfigFor(t);
  t.InTransaction([&](duckdb::ClientContext &context) {
    SubmitAndWait(context, config, "SELECT 1");
    config.engine_version = "DuckDB";
    SubmitAndWait(context, config, "SELECT 2");
    config.engine_version = "engine \"quoted\"";
    CheckThrows([&] { SubmitAndWait(context, config, "SELECT 3"); },
                "names no engine this extension knows. It knows 'DuckDB' and 'Athena engine version 3'",
                "a literal the extension does not know is refused before any request");
  });
  t.Query("SET athena_engine_version = 'Athena engine version 3'");
  t.InTransaction([&](duckdb::ClientContext &context) {
    config.engine_version.clear();
    SubmitAndWait(context, config, "SELECT 4");
    config.engine_version = "DuckDB";
    SubmitAndWait(context, config, "SELECT 5");
  });
  auto bodies = athena.Bodies("StartQueryExecution");
  Check(bodies.size() == 4, "four StartQueryExecution");
  if (bodies.size() == 4) {
    Check(!Contains(bodies[0], "EngineVersion"), "unset sends no EngineVersion field at all: " + bodies[0]);
    CheckEq(MockAthena::Field(bodies[1], "EngineVersion"), "DuckDB", "set, it rides as-is");
    CheckEq(MockAthena::Field(bodies[2], "EngineVersion"), "Athena engine version 3",
            "an unpinned catalog sends the setting's current value");
    CheckEq(MockAthena::Field(bodies[3], "EngineVersion"), "DuckDB", "a pinned catalog sends its pin over the setting");
  }
}

FED_TEST(AthenaSubmitReportsAcceptanceEvenWhenWaitingFails) {
  FedTestDB t;
  MockAthena athena(t);
  auto config = ConfigFor(t);
  duckdb::FederationAthenaExecution execution;
  t.InTransaction([&](duckdb::ClientContext &context) {
    auto submit = [&] {
      return duckdb::FederationAthenaSubmitAndWait(context, config, "SELECT 1", "DuckDB", &execution);
    };
    CheckEq(submit(), "qid-1", "a completed execution returns its id");
    CheckEq(execution.id, "qid-1", "and reports its execution facts");
    athena.override_op["GetQueryExecution"] =
        FakeResponse::Error(400, "AccessDeniedException", "completion status unavailable");
    CheckThrows(submit, "completion status unavailable", "polling fails after acceptance");
    CheckEq(execution.id, "qid-2", "the accepted id remains available after a polling failure");
    athena.override_op["StartQueryExecution"] =
        FakeResponse::Error(400, "InvalidRequestException", "statement refused");
    CheckThrows(submit, "statement refused", "a later submission is refused");
    Check(execution.id.empty() && execution.effective_engine_version.empty(),
          "a refused submission cannot retain an earlier execution's facts");
    athena.override_op.clear();
    const auto final_id = submit();
    CheckEq(final_id, execution.id, "a later successful submission reports fresh execution facts");
  });
}

FED_TEST(AthenaSubmitCarriesTheEngineBoundForTheStatement) {
  FedTestDB t;
  MockAthena athena(t);
  auto config = ConfigFor(t);
  t.Query("SET athena_engine_version = 'Athena engine version 3'");
  t.InTransaction([&](duckdb::ClientContext &context) {
    duckdb::FederationAthenaSubmitAndWait(context, config, "SELECT 1", "DuckDB");
    duckdb::FederationAthenaSubmitAndWait(context, config, "SELECT 2", "");
  });
  auto bodies = athena.Bodies("StartQueryExecution");
  Check(bodies.size() == 2 && MockAthena::Field(bodies[0], "EngineVersion") == "DuckDB" &&
            !Contains(bodies[1], "EngineVersion"),
        "the submission names the engine the statement was bound for, not the setting read at submission time");
}

FED_TEST(AthenaSubmitQueryExecutionContextMatrix) {
  FedTestDB t;
  MockAthena athena(t);
  athena.AddDatabase("sales");
  auto config = ConfigFor(t);
  t.InTransaction([&](duckdb::ClientContext &context) {
    SubmitAndWait(context, config, "SELECT 1");
    config.default_database = "sales";
    SubmitAndWait(context, config, "SELECT 2");
    config.catalog = "Glue \"East\"";
    SubmitAndWait(context, config, "SELECT 3");
    config.default_database = "lake.sales";
    config.query_context = duckdb::FederationAthenaQueryContext{"lake", "sales"};
    SubmitAndWait(context, config, "SELECT 4");
  });
  auto bodies = athena.Bodies("StartQueryExecution");
  Check(bodies.size() == 4, "four StartQueryExecution");
  if (bodies.size() == 4) {
    CheckEq(MockAthena::NestedField(bodies[0], "QueryExecutionContext", "Catalog"), "AwsDataCatalog",
            "the data catalog rides on every submission");
    Check(!Contains(bodies[0], "\"Database\""), "no Database field when the ATTACH named none: " + bodies[0]);
    CheckEq(MockAthena::NestedField(bodies[1], "QueryExecutionContext", "Database"), "sales",
            "the catalog's database rides as QueryExecutionContext.Database");
    CheckEq(MockAthena::NestedField(bodies[2], "QueryExecutionContext", "Catalog"), "Glue \"East\"",
            "the data catalog rides as typed, JSON-escaped");
    CheckEq(MockAthena::NestedField(bodies[2], "QueryExecutionContext", "Database"), "sales", "beside the database");
    CheckEq(MockAthena::NestedField(bodies[3], "QueryExecutionContext", "Catalog"), "lake",
            "a compound Database of another catalog rides as that catalog");
    CheckEq(MockAthena::NestedField(bodies[3], "QueryExecutionContext", "Database"), "sales", "and that database");
  }
}

FED_TEST(AthenaSubmissionScopeKeysTheCacheByEveryBodyField) {
  FedTestDB t;
  const auto config = ConfigFor(t);
  string base;
  t.InTransaction([&](duckdb::ClientContext &context) {
    base = duckdb::FederationAthenaSubmissionScope(context, config);
    CheckEq(duckdb::FederationAthenaSubmissionScope(context, config), base, "an equal config is the same scope");
    auto differs = [&](const char *field, std::function<void(FederationAthenaConfig &)> change) {
      auto other = config;
      change(other);
      Check(duckdb::FederationAthenaSubmissionScope(context, other) != base,
            string("another ") + field + " is another scope");
    };
    differs("data catalog", [](FederationAthenaConfig &c) { c.catalog = "lake"; });
    differs("database", [](FederationAthenaConfig &c) { c.default_database = "hr"; });
    differs("resolved catalog", [](FederationAthenaConfig &c) {
      c.query_context = duckdb::FederationAthenaQueryContext{"lake", c.default_database};
    });
    differs("resolved database", [](FederationAthenaConfig &c) {
      c.query_context = duckdb::FederationAthenaQueryContext{c.catalog, "hr"};
    });
    differs("workgroup", [](FederationAthenaConfig &c) { c.workgroup = "analytics"; });
    differs("engine", [](FederationAthenaConfig &c) { c.engine_version = "Athena engine version 3"; });
    differs("encryption", [](FederationAthenaConfig &c) { c.encryption_option = "SSE_S3"; });
    differs("KMS key", [](FederationAthenaConfig &c) { c.kms_key = "arn:aws:kms:us-east-1:111122223333:key/k"; });
    differs("endpoint setting", [](FederationAthenaConfig &c) { c.athena_endpoint = "https://athena.example.test"; });
  });
  t.Query("SET athena_engine_version = 'DuckDB'");
  t.InTransaction([&](duckdb::ClientContext &context) {
    Check(duckdb::FederationAthenaSubmissionScope(context, config) != base,
          "the engine the session setting names is another scope when the ATTACH names none");
  });
}

FED_TEST(AthenaSubmissionScopeKeepsFieldBoundariesApart) {
  FedTestDB t;
  const auto base = ConfigFor(t);
  const string wg = base.workgroup;
  const string db = base.default_database;
  auto with = [&](const string &catalog, const string &workgroup, const string &database) {
    auto c = base;
    c.catalog = catalog;
    c.workgroup = workgroup;
    c.default_database = database;
    return c;
  };
  t.InTransaction([&](duckdb::ClientContext &context) {
    auto apart = [&](const char *why, const FederationAthenaConfig &a, const FederationAthenaConfig &b) {
      Check(duckdb::FederationAthenaSubmissionScope(context, a) != duckdb::FederationAthenaSubmissionScope(context, b),
            string(why) + " are two scopes");
    };
    apart("names carrying the separator text of neighbouring fields",
          with("x", wg, "d|workgroup=" + wg + "|database=e"), with("x|workgroup=" + wg + "|database=d", wg, "e"));
    apart("a catalog ending in the workgroup separator against a workgroup starting with it",
          with("x|workgroup=" + wg, "v", db), with("x", wg + "|workgroup=v", db));
    apart("a bare separator moved across the boundary", with("a|b", "c", db), with("a", "b|c", db));
    apart("a boundary shifted with no separator at all", with("ab", "c", db), with("a", "bc", db));
  });
}

FED_TEST(AthenaSubmitEngineVersionRefusalReportsAthenasWords) {
  FedTestDB t;
  MockAthena athena(t);
  athena.override_op["StartQueryExecution"] = FakeResponse::Error(
      400, "InvalidRequestException", "The workgroup 'primary' does not support setting an engine version");
  auto config = ConfigFor(t);
  config.engine_version = "DuckDB";
  t.InTransaction([&](duckdb::ClientContext &context) {
    CheckThrows([&] { SubmitAndWait(context, config, "SELECT 1"); },
                "The workgroup 'primary' does not support setting an engine version",
                "the service's refusal of the field comes back as Athena's error message");
  });
  auto bodies = athena.Bodies("StartQueryExecution");
  Check(!bodies.empty() && MockAthena::Field(bodies[0], "EngineVersion") == "DuckDB",
        "the refused submission carried the field");
}

FED_TEST(AthenaFailedStateReasonIsReported) {
  AttachedWorkGroup f(true);
  f.athena.force_state = "FAILED";
  f.athena.force_reason = "SYNTAX_ERROR: line 1:8: Column 'nope' cannot be resolved";
  auto error = f.t.QueryError("SELECT * FROM ath.sales.orders");
  Check(Contains(error, "execution qid-1 ended FAILED: SYNTAX_ERROR: line 1:8: Column 'nope' cannot be resolved") &&
            !Contains(error, "AthenaError"),
        "Athena's own reason, unchanged, and nothing more without an AthenaError: " + error);
  f.athena.force_state = "CANCELLED";
  f.athena.force_reason = "";
  error = f.t.QueryError("SELECT * FROM ath.sales.orders");
  Check(Contains(error, "ended CANCELLED: no reason given"), "a CANCELLED without a reason: " + error);
}

FED_TEST(AthenaFailedStateCarriesAthenaError) {
  AttachedWorkGroup f(true);
  f.athena.force_state = "FAILED";
  f.athena.force_reason = "SYNTAX_ERROR: line 1:8: Column 'nope' cannot be resolved";
  f.athena.force_athena_error =
      "{\"ErrorCategory\":2,\"ErrorType\":1001,\"Retryable\":false,\"ErrorMessage\":\"line 1:8: Column 'nope' cannot "
      "be resolved\"}";
  auto error = f.t.QueryError("SELECT * FROM ath.sales.orders");
  Check(
      Contains(error,
               "execution qid-1 ended FAILED: SYNTAX_ERROR: line 1:8: Column 'nope' cannot be resolved"
               ", AthenaError ErrorType 1001, ErrorCategory 2") &&
          error.find("cannot be resolved") == error.rfind("cannot be resolved"),
      "the reason, ErrorType and ErrorCategory; an ErrorMessage the reason already contains is not repeated: " + error);
  f.athena.force_reason = "";
  error = f.t.QueryError("SELECT * FROM ath.sales.orders");
  Check(Contains(error,
                 "ended FAILED: line 1:8: Column 'nope' cannot be resolved, AthenaError ErrorType 1001, "
                 "ErrorCategory 2"),
        "without a StateChangeReason the ErrorMessage is the reason: " + error);
  f.athena.force_reason = "Something went wrong.";
  f.athena.force_athena_error =
      "{\"ErrorCategory\":2,\"ErrorType\":1301,\"Retryable\":false,\"ErrorMessage\":\"Something went wrong.\"}";
  error = f.t.QueryError("SELECT * FROM ath.sales.orders");
  Check(Contains(error, "ended FAILED: Something went wrong, AthenaError ErrorType 1301, ErrorCategory 2") &&
            !Contains(error, "ErrorMessage:"),
        "a reason ending in a period loses it before the fields, and an identical ErrorMessage is not repeated: " +
            error);
}

FED_TEST(AthenaFailedStateHandlesIncompleteErrorDetails) {
  AttachedWorkGroup f(true);
  f.athena.force_state = "FAILED";
  f.athena.force_reason = "Amazon Athena experienced a transient error";
  f.athena.force_athena_error =
      "{\"ErrorCategory\":1,\"ErrorType\":206,\"Retryable\":true,\"ErrorMessage\":\"the engine's error text\"}";
  auto error = f.t.QueryError("SELECT * FROM ath.sales.orders");
  Check(Contains(error,
                 "ended FAILED: Amazon Athena experienced a transient error, AthenaError ErrorType 206, "
                 "ErrorCategory 1, ErrorMessage: the engine's error text"),
        "an ErrorMessage the reason does not contain follows the fields: " + error);
  f.athena.force_athena_error = "{\"ErrorMessage\":\"only words\"}";
  error = f.t.QueryError("SELECT * FROM ath.sales.orders");
  Check(Contains(error,
                 "ended FAILED: Amazon Athena experienced a transient error, AthenaError ErrorType unknown, "
                 "ErrorCategory unknown, ErrorMessage: only words"),
        "absent integers print as unknown: " + error);
  f.athena.force_athena_error = "null";
  error = f.t.QueryError("SELECT * FROM ath.sales.orders");
  Check(Contains(error, "ended FAILED: Amazon Athena experienced a transient error") && !Contains(error, "AthenaError"),
        "an AthenaError that is not an object is ignored: " + error);
  f.athena.force_state = "CANCELLED";
  f.athena.force_reason = "";
  f.athena.force_athena_error =
      "{\"ErrorCategory\":3,\"ErrorType\":7,\"Retryable\":false,\"ErrorMessage\":\"cancelled from the console\"}";
  error = f.t.QueryError("SELECT * FROM ath.sales.orders");
  Check(Contains(error, "ended CANCELLED: cancelled from the console, AthenaError ErrorType 7, ErrorCategory 3"),
        "a CANCELLED execution carries the same detail: " + error);
}

static idx_t ExecutionQid(const string &error) {
  const auto at = error.find("execution qid-");
  return at == string::npos ? 0 : std::stoull(error.substr(at + strlen("execution qid-")));
}

static void CheckFailureExecution(const string &error, const string &tail, const string &what, idx_t &last_qid) {
  Check(Contains(error, tail) && error.find("cannot be resolved") == error.rfind("cannot be resolved"),
        what + " carries the fields once: " + error);
  const idx_t qid = ExecutionQid(error);
  Check(qid > last_qid, what + " names its own, newer execution: " + error);
  last_qid = qid;
}

FED_TEST(AthenaFailedTextAcrossTheStatementLifecycle) {
  AttachedWorkGroup f(true);
  f.athena.force_state = "FAILED";
  f.athena.force_reason = "SYNTAX_ERROR: line 1:8: Column 'nope' cannot be resolved";
  f.athena.force_athena_error =
      "{\"ErrorCategory\":2,\"ErrorType\":1006,\"Retryable\":false,\"ErrorMessage\":\"SYNTAX_ERROR: line 1:8: "
      "Column 'nope' cannot be resolved\"}";
  const string failed =
      "ended FAILED: SYNTAX_ERROR: line 1:8: Column 'nope' cannot be resolved, AthenaError ErrorType 1006, "
      "ErrorCategory 2";
  f.athena.running_polls = 2;
  idx_t last_qid = 0;
  CheckFailureExecution(f.t.QueryError("SELECT * FROM ath.sales.orders"), failed, "the whole-table scan", last_qid);
  CheckFailureExecution(
      f.t.QueryError("PREPARE failing AS SELECT * FROM athena_query('ath', 'SELECT nope FROM sales.orders')"), failed,
      "PREPARE, which binds and so submits the fragment,", last_qid);
  CheckFailureExecution(f.t.QueryError("DESCRIBE SELECT * FROM athena_query('ath', 'SELECT nope FROM sales.orders')"),
                        failed, "DESCRIBE", last_qid);
  f.t.Query("CALL enable_logging('athena')");
  f.t.Query("SET logging_level = 'trace'");
  CheckFailureExecution(f.t.QueryError("SELECT count(*) FROM athena_query('ath', 'SELECT nope FROM sales.orders')"),
                        failed, "athena_query after a SET", last_qid);
  f.athena.force_state = "CANCELLED";
  f.athena.force_reason = "";
  f.athena.force_athena_error =
      "{\"ErrorCategory\":3,\"ErrorType\":1011,\"Retryable\":false,\"ErrorMessage\":\"cancelled from the console\"}";
  CheckFailureExecution(f.t.QueryError("SELECT * FROM ath.sales.orders"),
                        "ended CANCELLED: cancelled from the console, AthenaError ErrorType 1011, ErrorCategory 3",
                        "a CANCELLED execution without a reason", last_qid);
  f.athena.force_state.clear();
  f.athena.force_athena_error.clear();
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the same scan reads once the engine succeeds");
}

static void CheckFailureWarned(FedTestDB &t, const string &error, idx_t expected, const string &tail,
                               const string &what) {
  const auto warnings = WarningLogLines(t);
  Check(warnings.size() == expected,
        what + " leaves " + std::to_string(expected) + " warning rows, got " + std::to_string(warnings.size()));
  const string row = warnings.empty() ? string() : warnings.back();
  CheckEq(row, "Athena query: execution qid-" + std::to_string(ExecutionQid(error)) + " did not succeed",
          what + " logs the execution ID without the service failure text");
  Check(Contains(error, "ended " + tail) && !Contains(row, tail),
        what + " returns the service failure text only to the caller: " + error);
}

FED_TEST(AthenaFailedExecutionWarnsOnceInTheLog) {
  AttachedWorkGroup f(true);
  f.t.Query("SET enable_logging = true");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "a SUCCEEDED execution reads");
  Check(WarningLogLines(f.t).empty(), "a SUCCEEDED execution writes no warning");
  f.athena.force_state = "FAILED";
  f.athena.force_reason = "SYNTAX_ERROR: line 1:8: Column 'nope' cannot be resolved";
  f.athena.force_athena_error =
      "{\"ErrorCategory\":2,\"ErrorType\":1001,\"Retryable\":false,\"ErrorMessage\":\"line 1:8: Column 'nope' cannot "
      "be resolved\"}";
  const string failed =
      "FAILED: SYNTAX_ERROR: line 1:8: Column 'nope' cannot be resolved, AthenaError ErrorType 1001, ErrorCategory 2";
  CheckFailureWarned(f.t, f.t.QueryError("SELECT * FROM ath.sales.orders"), 1, failed, "the whole-table scan");
  CheckFailureWarned(
      f.t, f.t.QueryError("PREPARE failing AS SELECT * FROM athena_query('ath', 'SELECT nope FROM sales.orders')"), 2,
      failed, "PREPARE, which binds and so submits the fragment,");
  CheckFailureWarned(f.t, f.t.QueryError("DESCRIBE SELECT * FROM athena_query('ath', 'SELECT nope FROM sales.orders')"),
                     3, failed, "DESCRIBE");
  f.athena.force_state = "CANCELLED";
  f.athena.force_reason = "";
  f.athena.force_athena_error =
      "{\"ErrorCategory\":3,\"ErrorType\":1011,\"Retryable\":false,\"ErrorMessage\":\"cancelled from the console\"}";
  CheckFailureWarned(f.t, f.t.QueryError("SELECT count(*) FROM athena_query('ath', 'SELECT 1')"), 4,
                     "CANCELLED: cancelled from the console, AthenaError ErrorType 1011, ErrorCategory 3",
                     "a CANCELLED execution");
  f.athena.force_state.clear();
  f.athena.force_athena_error.clear();
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the scan reads once the engine succeeds");
  CheckEq(std::to_string(WarningLogLines(f.t).size()), "4", "a SUCCEEDED execution after the failures adds no warning");
  CheckEq(f.t.Scalar("SELECT count(*) FROM duckdb_logs WHERE type = 'athena' AND log_level <> 'WARNING'"), "0",
          "at the default level the failures are the only athena rows, so a reader isolates them without the trace");
}

FED_TEST(AthenaFailedExecutionWarningFollowsWarningsAsErrorsAndLoggingOff) {
  AttachedWorkGroup f(true);
  f.t.Query("SET enable_logging = true");
  f.athena.force_state = "FAILED";
  f.athena.force_reason = "boom";
  for (int failures = 0; failures < 4; ++failures) {
    f.t.QueryError("SELECT * FROM ath.sales.orders");
  }
  f.t.Query("SET warnings_as_errors = true");
  const auto as_error = f.t.QueryError("SELECT * FROM ath.sales.orders");
  Check(Contains(as_error, "IO Error: Athena query: execution qid-") && Contains(as_error, "ended FAILED: boom") &&
            WarningLogLines(f.t).size() == 4,
        "with warnings as errors the engine stores no row and the statement keeps its own error: " + as_error);
  f.t.Query("SET warnings_as_errors = false");
  f.t.Query("SET enable_logging = false");
  Check(Contains(f.t.QueryError("SELECT * FROM ath.sales.orders"), "ended FAILED: boom"),
        "the statement's error is unchanged with logging off");
  CheckEq(std::to_string(WarningLogLines(f.t).size()), "4", "logging off records no warning");
}

FED_TEST(AthenaStoreErrorBecomesFailedExecution) {
  FedTestDB t;
  MockAthena athena(t);
  auto config = ConfigFor(t);
  t.InTransaction([&](duckdb::ClientContext &context) {
    CheckThrows([&] { SubmitAndWait(context, config, "SELECT * FROM no_such_table"); }, "ended FAILED: Catalog Error",
                "the engine's error is the FAILED reason");
  });
}

static void ArmCancelAt(FedTestDB &t, duckdb::ClientContext &context, bool deadline,
                        std::chrono::steady_clock::time_point fires) {
  if (deadline) {
    context.query_deadline = duckdb::optional_idx(
        static_cast<idx_t>(std::chrono::duration_cast<std::chrono::milliseconds>(fires.time_since_epoch()).count()));
    return;
  }
  t.clock->on_sleep = [&t, fires](TestClock::Duration) {
    if (t.clock->Now() >= fires) {
      t.con.Interrupt();
    }
  };
}

static void CheckPollWaitEndsWithinTheNap(FedTestDB &t, MockAthena &athena, bool deadline, int64_t after_ms,
                                          const string &poll_ms, idx_t min_polls, idx_t max_polls) {
  athena.never_finish = true;
  auto config = ConfigFor(t);
  t.Query("SET athena_poll_ms = " + poll_ms);
  t.Query("SET athena_timeout_seconds = " + std::to_string(after_ms / 1000 + 5));
  const string what = string(deadline ? "a deadline " : "a cancel ") + std::to_string(after_ms) +
                      " ms into the wait under athena_poll_ms = " + poll_ms;
  bool armed = false;
  std::chrono::steady_clock::time_point fires;
  t.InTransaction([&](duckdb::ClientContext &context) {
    athena.on_rpc = [&](const string &op, const RecordedRequest &) {
      if (op == "GetQueryExecution" && !armed) {
        armed = true;
        fires = t.clock->Now() + std::chrono::milliseconds(after_ms);
        ArmCancelAt(t, context, deadline, fires);
      }
    };
    CheckThrows([&] { SubmitAndWait(context, config, "SELECT 1"); },
                deadline ? "Query exceeded maximum execution time" : "Interrupted", what + " ends the wait");
    athena.on_rpc = nullptr;
    const auto late_ms = std::chrono::duration_cast<std::chrono::milliseconds>(t.clock->Now() - fires).count();
    context.query_deadline = duckdb::optional_idx();
    Check(armed && late_ms >= 0 && late_ms < 50, what + " is seen within the 50 ms nap, not at the end of the wait: " +
                                                     std::to_string(late_ms) + " ms after it fired");
    const auto sleeps = t.clock->Sleeps();
    Check(!sleeps.empty() && sleeps.back() == static_cast<int64_t>(duckdb::FEDERATION_RETRY_NAP_MS),
          what + " ends one 50 ms slice of the wait, not the whole wait: " +
              (sleeps.empty() ? string("no sleep") : std::to_string(sleeps.back()) + " ms"));
  });
  const auto polls = athena.Count("GetQueryExecution");
  Check(polls >= min_polls && polls <= max_polls,
        "the polls before the wait that " + what + " ended follow the schedule: " + std::to_string(polls));
  Check(athena.Stopped().size() == 1, "the abandoned execution is stopped");
}

FED_TEST(AthenaInterruptDuringThePollSleepEndsTheWaitWithinTheNap) {
  FedTestDB t;
  MockAthena athena(t);
  CheckPollWaitEndsWithinTheNap(t, athena, false, 100, "5000", 1, 5);
}

FED_TEST(AthenaQueryDeadlineDuringThePollSleepEndsTheWaitWithinTheNap) {
  FedTestDB t;
  MockAthena athena(t);
  CheckPollWaitEndsWithinTheNap(t, athena, true, 100, "5000", 1, 5);
}

FED_TEST(AthenaCancelDuringABackedOffPollWaitEndsWithinTheNap) {
  for (const bool deadline : {false, true}) {
    FedTestDB t;
    MockAthena athena(t);
    CheckPollWaitEndsWithinTheNap(t, athena, deadline, 11000, "200", 33, 33);
  }
}

FED_TEST(AthenaFailedStopIsTracedUnderTheDebugGate) {
  AttachedWorkGroup f(true, {"SET athena_poll_ms = 100"});
  f.t.Query("CALL enable_logging('athena')");
  f.t.Query("SET logging_level = 'trace'");
  f.t.Query("SET athena_timeout_seconds = 1");
  f.athena.never_finish = true;
  f.athena.override_op["StopQueryExecution"] =
      FakeResponse::Error(500, "InternalServerException", "fedtest: the stop could not be processed");
  const auto began = f.t.clock->Now();
  bool netted = false;
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
    if (op == "GetQueryExecution" && f.t.clock->Now() - began > std::chrono::seconds(30)) {
      netted = true;
      f.t.con.Interrupt();
    }
  };
  auto error = f.t.QueryError("SELECT * FROM ath.sales.orders");
  Check(!netted, "the timeout, the five stop attempts and the re-read all land inside the test's net");
  Check(Contains(error, "was still") && Contains(error, "has been stopped"),
        "the timeout is still the statement's error when the stop itself fails: " + error);
  auto lines =
      f.t.Rows("SELECT message FROM duckdb_logs WHERE message LIKE 'Athena: skipped stopping an Athena query%'");
  Check(lines.size() == 1 && lines[0] == "Athena: skipped stopping an Athena query after a recoverable failure",
        "the failed stop is traced once without service error text: " + (lines.empty() ? string("<none>") : lines[0]));
  f.athena.override_op.erase("StopQueryExecution");
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
    if (op == "StopQueryExecution") {
      throw duckdb::InternalException("fedtest: engine fault inside the stop");
    }
  };
  error = f.t.QueryError("SELECT * FROM ath.sales.orders");
  Check(Contains(error, "INTERNAL") && Contains(error, "fedtest: engine fault inside the stop"),
        "an engine fault inside the stop travels on in place of the timeout: " + error);
}

FED_TEST(AthenaTimeoutStopsTheQuery) {
  AttachedWorkGroup f(true, {"SET athena_poll_ms = 100"});
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "a statement under the default timeout");
  f.t.Query("SET athena_timeout_seconds = 1");
  f.t.Query("SET enable_logging = true");
  f.athena.never_finish = true;
  const auto began = f.t.clock->Now();
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
    if (op == "GetQueryExecution" && f.t.clock->Now() - began > std::chrono::seconds(4)) {
      f.t.con.Interrupt();
    }
  };
  auto error = f.t.QueryError("SELECT * FROM ath.sales.orders");
  const auto id = f.athena.Submissions().back().id;
  Check(Contains(error, "execution " + id + " was still") && Contains(error, "after 1 s and has been stopped") &&
            Contains(error, "athena_timeout_seconds"),
        "a SET between two statements bounds the next one, naming the setting: " + error);
  auto stopped = f.athena.Stopped();
  Check(stopped.size() == 1 && stopped[0] == id, "StopQueryExecution sent for the timed-out execution");
  Check(WarningLogLines(f.t).empty(), "a statement the extension stops itself writes no warning row");
}

FED_TEST(AthenaTimeoutStopsAtTheDeadlineInsideAndAfterTheHold) {
  struct Case {
    string poll_ms;
    string timeout_seconds;
    string gaps;
  };
  const Case cases[] = {{"300", "1", "20,40,80,160,300*2,100,0"},
                        {"200", "12", "20,40,80,160,200*24,400,800,1600,2000*2,100,0"}};
  for (const auto &c : cases) {
    FedTestDB t;
    MockAthena athena(t);
    athena.never_finish = true;
    auto config = ConfigFor(t);
    t.Query("SET athena_poll_ms = " + c.poll_ms);
    t.Query("SET athena_timeout_seconds = " + c.timeout_seconds);
    const string what = "a " + c.timeout_seconds + " s timeout under athena_poll_ms = " + c.poll_ms;
    t.InTransaction([&](duckdb::ClientContext &context) {
      CheckThrows([&] { SubmitAndWait(context, config, "SELECT 1"); },
                  "after " + c.timeout_seconds + " s and has been stopped", what + " fails the statement");
    });
    CheckEq(RunsOf(athena.PollGapsMs("qid-1")), c.gaps,
            what + ": the last wait is cut to the deadline, so the stop and its re-read land on it");
    Check(athena.Stopped().size() == 1 && athena.Stopped()[0] == "qid-1", what + ": the execution is stopped once");
  }
}

FED_TEST(AthenaPollSettingsDescribeTheHoldAndTheBackedOffWait) {
  FedTestDB t;
  auto described = [&](const string &name) {
    return t.Scalar("SELECT description FROM duckdb_settings() WHERE name = '" + name + "'");
  };
  const auto poll = described("athena_poll_ms");
  Check(Contains(poll, "for the first 5000 ms after Athena accepts a query: waits start at 20 ms") &&
            Contains(poll, "each wait doubles from the last one, staying between this value and 2000 ms"),
        "athena_poll_ms names the hold and the backed-off wait: " + poll);
  const auto timeout = described("athena_timeout_seconds");
  Check(Contains(timeout, "no wait between polls runs past it, so the stop is sent within one poll of it"),
        "athena_timeout_seconds says no wait runs past the deadline: " + timeout);
}

FED_TEST(AthenaTimeoutSurvivesFailingStop) {
  FedTestDB t;
  MockAthena athena(t);
  athena.never_finish = true;
  athena.override_op["StopQueryExecution"] = FakeResponse::Error(500, "InternalServerException", "stop broke");
  t.Query("SET athena_timeout_seconds = 1");
  auto config = ConfigFor(t);
  t.InTransaction([&](duckdb::ClientContext &context) {
    CheckThrows([&] { SubmitAndWait(context, config, "SELECT 1"); }, "has been stopped",
                "the timeout, not the stop failure, is what the caller sees");
  });
  Check(athena.Count("StopQueryExecution") == duckdb::FEDERATION_ATHENA_ATTEMPTS,
        "the stop was attempted the policy's attempts and then skipped");
}

FED_TEST(AthenaFailingPollStopsTheQuery) {
  FedTestDB t;
  MockAthena athena(t);
  auto config = ConfigFor(t);
  athena.override_op["GetQueryExecution"] = FakeResponse::Error(429, "ThrottlingException", "slow down");
  t.InTransaction([&](duckdb::ClientContext &context) {
    CheckThrows(
        [&] { SubmitAndWait(context, config, "SELECT 1"); },
        "after " + std::to_string(duckdb::FEDERATION_ATHENA_ATTEMPTS) + " attempts, last failure answered HTTP 429",
        "a poll throttled on every attempt reports that failure naming the attempts");
  });
  auto stopped = athena.Stopped();
  Check(stopped.size() == 1 && stopped[0] == "qid-1" &&
            athena.Count("GetQueryExecution") == duckdb::FEDERATION_ATHENA_ATTEMPTS,
        "the policy's attempts, then exactly one StopQueryExecution for the execution the failing poll abandoned");
  athena.override_op["GetQueryExecution"] = FakeResponse::TransportError("connection reset");
  t.InTransaction([&](duckdb::ClientContext &context) {
    CheckThrows([&] { SubmitAndWait(context, config, "SELECT 1"); }, "did not answer",
                "a poll unanswered on its send and its one resend reports that failure");
  });
  stopped = athena.Stopped();
  Check(stopped.size() == 2 && stopped[1] == "qid-2" &&
            athena.Count("GetQueryExecution") == duckdb::FEDERATION_ATHENA_ATTEMPTS + 2,
        "two unanswered polls, then exactly one StopQueryExecution for the execution they abandoned: " +
            std::to_string(athena.Count("GetQueryExecution")));
}

FED_TEST(AthenaUnreadablePollAnswerStopsTheQuery) {
  FedTestDB t;
  MockAthena athena(t);
  auto config = ConfigFor(t);
  athena.query_execution_body = "{\"QueryExecution\":{\"Status\":{}}}";
  t.InTransaction([&](duckdb::ClientContext &context) {
    CheckThrows([&] { SubmitAndWait(context, config, "SELECT 1"); }, "answered no Status.State",
                "a poll answer without a state is refused");
  });
  auto stopped = athena.Stopped();
  Check(stopped.size() == 1 && stopped[0] == "qid-1",
        "exactly one StopQueryExecution for the execution the stateless answer abandoned");
  athena.query_execution_body = "not json";
  t.InTransaction([&](duckdb::ClientContext &context) {
    CheckThrows([&] { SubmitAndWait(context, config, "SELECT 1"); }, "did not answer JSON",
                "an unparseable poll answer is refused");
  });
  stopped = athena.Stopped();
  Check(stopped.size() == 2 && stopped[1] == "qid-2",
        "exactly one StopQueryExecution for the execution the unparseable answer abandoned");
}

FED_TEST(AthenaTerminalStateSendsNoStop) {
  FedTestDB t;
  MockAthena athena(t);
  athena.force_state = "FAILED";
  athena.force_reason = "boom";
  auto config = ConfigFor(t);
  t.InTransaction([&](duckdb::ClientContext &context) {
    CheckThrows([&] { SubmitAndWait(context, config, "SELECT 1"); }, "ended FAILED: boom",
                "a FAILED execution reports Athena's reason");
  });
  Check(athena.Stopped().empty(), "no StopQueryExecution for an execution that reached a terminal state");
}

FED_TEST(AthenaCancelledStateSendsNoStop) {
  FedTestDB t;
  MockAthena athena(t);
  athena.force_state = "CANCELLED";
  athena.force_reason = "cancelled from the console";
  auto config = ConfigFor(t);
  t.InTransaction([&](duckdb::ClientContext &context) {
    CheckThrows([&] { SubmitAndWait(context, config, "SELECT 1"); }, "ended CANCELLED: cancelled from the console",
                "a CANCELLED execution reports Athena's reason");
  });
  Check(athena.Stopped().empty(), "no StopQueryExecution for an execution Athena already cancelled");
}

FED_TEST(AthenaQueryDeadlineStopsTheQuery) {
  FedTestDB t;
  MockAthena athena(t);
  athena.never_finish = true;
  auto config = ConfigFor(t);
  t.InTransaction([&](duckdb::ClientContext &context) {
    athena.on_rpc = [&](const string &operation, const RecordedRequest &) {
      if (operation == "StartQueryExecution") {
        context.query_deadline = duckdb::optional_idx(1);
      }
    };
    CheckThrows([&] { SubmitAndWait(context, config, "SELECT 1"); }, "Query exceeded maximum execution time",
                "the engine's max_execution_time ends the poll with core's own wording");
    context.query_deadline = duckdb::optional_idx();
  });
  Check(athena.Submissions().size() == 1, "the deadline expires after submission");
  auto stopped = athena.Stopped();
  Check(stopped.size() == 1 && stopped[0] == "qid-1",
        "exactly one StopQueryExecution for the execution the query deadline abandoned");
}

FED_TEST(AthenaStopWithEmptyIdSendsNothing) {
  FedTestDB t;
  MockAthena athena(t);
  auto config = ConfigFor(t);
  t.InTransaction([&](duckdb::ClientContext &context) { duckdb::FederationAthenaStop(context, config, ""); });
  Check(t.http->Requests().empty(), "no StopQueryExecution for an empty id");
}

FED_TEST(AthenaMalformedExecutionAnswers) {
  FedTestDB t;
  MockAthena athena(t);
  auto config = ConfigFor(t);
  athena.start_body = "{\"Other\":\"on-path zzz\"}";
  TraceLogging(t);
  t.InTransaction([&](duckdb::ClientContext &context) {
    string error;
    try {
      SubmitAndWait(context, config, "SELECT 1");
    } catch (std::exception &ex) {
      error = ex.what();
    }
    Check(Contains(error, "athena:StartQueryExecution answered without a QueryExecutionId in a ") &&
              Contains(error, "-byte answer") && !Contains(error, "zzz"),
          "no execution id: the answer is counted, not quoted: " + error);
  });
  Check(!AnyContains(t.Rows("SELECT message FROM duckdb_logs WHERE type = 'athena'"), "zzz") &&
            AnyContains(TraceLogLines(t),
                        "without a QueryExecutionId in a " + std::to_string(athena.start_body.size()) + "-byte answer"),
        "and TRACE reports the missing execution ID and byte count without the body: " + Joined(TraceLogLines(t)));
  athena.start_body.clear();
  athena.shape_start = [](FakeResponse &response, const MockSubmission &) {
    response = FakeResponse::Json("<html>proxy</html>", 404);
  };
  t.InTransaction([&](duckdb::ClientContext &context) {
    CheckThrows([&] { SubmitAndWait(context, config, "SELECT 1"); },
                "athena:StartQueryExecution to https://athena.us-east-1.amazonaws.com answered HTTP 404: " +
                    CountedAnswer(18, "HTML answer"),
                "a non-document answer on the RPC path is counted end to end");
  });
  Check(AnyContains(TraceLogLines(t),
                    "athena:StartQueryExecution to https://athena.us-east-1.amazonaws.com answered HTTP 404 with " +
                        CountedAnswer(18, "HTML answer")) &&
            !AnyContains(t.Rows("SELECT message FROM duckdb_logs WHERE type = 'athena'"), "proxy"),
        "and the RPC trace counts the answer without its content: " + Joined(TraceLogLines(t)));
  athena.shape_start = nullptr;
  athena.start_body = "{\"QueryExecutionId\":\"q-1/../other?x=1\"}";
  t.InTransaction([&](duckdb::ClientContext &context) {
    const auto before = athena.Submissions().size();
    CheckThrows([&] { SubmitAndWait(context, config, "SELECT 1"); },
                "athena:StartQueryExecution answered with a malformed QueryExecutionId in a ",
                "an execution id that is not one is refused before it steers a request");
    Check(athena.Count("GetQueryExecution") == 0 && athena.Submissions().size() == before + 1,
          "and no follow-up request carries it");
  });
  athena.start_body.clear();
  athena.query_execution_body = "{\"QueryExecution\":{\"Status\":{}}}";
  t.InTransaction([&](duckdb::ClientContext &context) {
    CheckThrows([&] { SubmitAndWait(context, config, "SELECT 1"); }, "answered no Status.State", "no state");
  });
  athena.query_execution_body = "{}";
  t.InTransaction([&](duckdb::ClientContext &context) {
    CheckThrows([&] { SubmitAndWait(context, config, "SELECT 1"); }, "answered no Status.State",
                "no QueryExecution at all");
  });
}

FED_TEST(AthenaResultStreamRequestIsSignedAndLabelled) {
  FedTestDB t;
  auto config = ConfigFor(t);
  t.InTransaction([&](duckdb::ClientContext &context) {
    duckdb::FederationAthenaExecution execution;
    execution.id = "qid-7";
    auto request = duckdb::FederationAthenaResultStreamRequest(context, config, execution);
    CheckEq(request.url, "https://athena.us-east-1.amazonaws.com/query-executions/qid-7/result-stream", "url");
    CheckEq(request.label, "the Athena result stream for query qid-7 at https://athena.us-east-1.amazonaws.com",
            "label");
    bool signed_request = false;
    for (auto &header : request.headers) {
      if (duckdb::StringUtil::CIEquals(header.first, "Authorization")) {
        signed_request = Contains(header.second, "AKIDEXAMPLE");
      }
    }
    Check(signed_request, "the request carries a SigV4 Authorization");
  });
}

FED_TEST(AthenaResolveConfigReadsTheSecretOption) {
  FedTestDB t;
  CheckEq(Resolve(t, "athena://us-east-1").secret_name, "", "no Secret option leaves the config's secret empty");
  for (const string name : {"cat_a", "athena identity", " athena identity ", "athena'identity", "athena\"identity"}) {
    OptionMap options{{"Secret", Value(name)}};
    CheckEq(Resolve(t, "athena://us-east-1", &options).secret_name, name, "the Secret option keeps the literal name");
  }
}

namespace {

std::vector<string> GetKeys(FedTestDB &t) {
  std::vector<string> keys;
  for (auto &request : t.http->Requests()) {
    if (request.type == duckdb::RequestType::GET_REQUEST) {
      keys.push_back(CredentialOf(request));
    }
  }
  return keys;
}

void CheckEveryRequestSignedWith(FedTestDB &t, const string &key, const string &what) {
  auto requests = t.http->Requests();
  Check(!requests.empty(), what + ": requests were sent");
  for (auto &request : requests) {
    CheckEq(CredentialOf(request), key, what + ": " + request.url);
  }
}

}

FED_TEST(AthenaAttachSecretOptionSignsWithTheNamedSecret) {
  for (const string name : {"cat_a", "athena identity", " athena identity ", "athena'identity", "athena\"identity"}) {
    FedTestDB t;
    MockAthena athena(t);
    AddOrders(athena);
    const auto identifier = duckdb::StringUtil::Replace(name, "\"", "\"\"");
    const auto literal = duckdb::StringUtil::Replace(name, "'", "''");
    t.Query("CREATE SECRET \"" + identifier + "\" (TYPE aws, KEY_ID 'KEYAAA', SECRET 'secret_a')");
    AttachAthena(t, "Secret '" + literal + "'");
    auto requests = t.http->RequestsFor("GetWorkGroup");
    Check(requests.size() == 1, "one GetWorkGroup at ATTACH");
    if (!requests.empty()) {
      CheckEq(CredentialOf(requests[0]), "KEYAAA", "the ATTACH's own RPCs sign with the named secret");
    }
  }
}

FED_TEST(AthenaAttachSecretOptionMissingSecretRefusedByName) {
  FedTestDB t;
  MockAthena athena(t);
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, Secret 'absent')");
  Check(Contains(error, "no secret named 'absent' is visible to this connection"),
        "the refusal names the missing secret: " + error);
  Check(t.http->Requests().empty(), "nothing was sent without a resolvable secret");
}

FED_TEST(AthenaTwoCatalogsSignWithTheirOwnSecrets) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  t.Query("CREATE SECRET cat_a (TYPE aws, KEY_ID 'KEYAAA', SECRET 'secret_a')");
  t.Query("CREATE SECRET cat_b (TYPE aws, KEY_ID 'KEYBBB', SECRET 'secret_b')");
  t.Query("ATTACH 'athena://us-east-1' AS ath_a (TYPE athena, Secret 'cat_a')");
  t.Query("ATTACH 'athena://us-east-1' AS ath_b (TYPE athena, Secret 'cat_b')");
  CheckEq(t.Scalar("SELECT count(*) FROM ath_a.sales.orders"), "3", "catalog A answers");
  CheckEq(t.Scalar("SELECT count(*) FROM ath_b.sales.orders"), "3", "catalog B answers");
  auto starts = t.http->RequestsFor("StartQueryExecution");
  Check(starts.size() == 2, "one data execution per catalog");
  if (starts.size() == 2) {
    CheckEq(CredentialOf(starts[0]), "KEYAAA", "catalog A signs with its own secret");
    CheckEq(CredentialOf(starts[1]), "KEYBBB", "catalog B signs with its own secret in the same session");
  }
  const auto get_keys = GetKeys(t);
  Check(get_keys.size() == 2, "two result-stream GETs");
  if (get_keys.size() == 2) {
    CheckEq(get_keys[0], "KEYAAA", "catalog A's data stream is signed with its own secret");
    CheckEq(get_keys[1], "KEYBBB", "catalog B's data stream is signed with its own secret");
  }
}

FED_TEST(AthenaSecretReResolvedPerRequest) {
  AttachedWorkGroup f(true, {"CREATE SECRET cat_a (TYPE aws, KEY_ID 'KEYAAA', SECRET 'secret_a')"},
                      "athena://us-east-1", "Secret 'cat_a'");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the first query answers");
  f.t.Query("DROP SECRET cat_a");
  auto error = f.t.QueryError("SELECT count(*) FROM ath.sales.orders");
  Check(Contains(error, "no secret named 'cat_a' is visible to this connection"),
        "a dropped secret fails the next request by name, without a re-ATTACH: " + error);
  f.t.Query("CREATE SECRET cat_a (TYPE aws, KEY_ID 'KEYCCC', SECRET 'secret_c')");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "a recreated secret answers again");
  auto starts = f.t.http->RequestsFor("StartQueryExecution");
  Check(starts.size() >= 2, "two executions reached the service");
  if (starts.size() >= 2) {
    CheckEq(CredentialOf(starts[0]), "KEYAAA", "the first execution signed with the original key");
    CheckEq(CredentialOf(starts.back()), "KEYCCC", "the recreated secret takes effect without a re-ATTACH");
  }
  const auto get_keys = GetKeys(f.t);
  CheckEq(get_keys.empty() ? string() : get_keys.back(), "KEYCCC",
          "the result-stream GET is signed with the re-resolved secret");
}

FED_TEST(AthenaCredentialErrorsNameTheSigningSecret) {
  FedTestDB t;
  MockAthena athena(t);
  t.Query("CREATE SECRET cat_a (TYPE aws, KEY_ID 'KEYAAA', SECRET 'secret_a', SESSION_TOKEN 'tok')");
  const string attach = "ATTACH 'athena://us-east-1' AS ath (TYPE athena, Secret 'cat_a')";

  athena.override_op["GetWorkGroup"] = FakeResponse::Error(403, "ExpiredTokenException", "token expired");
  auto error = t.QueryError(attach);
  Check(Contains(error,
                 "The request was signed with DuckDB secret 'cat_a', whose session token has expired. "
                 "Recreate the secret."),
        "an expired token names the secret and the cause: " + error);

  athena.override_op["GetWorkGroup"] = FakeResponse::Error(403, "InvalidSignatureException", "bad signature");
  error = t.QueryError(attach);
  Check(Contains(error, "signed with DuckDB secret 'cat_a', whose key the service rejected. Check its KEY_ID"),
        "a rejected signature names the secret and the keys to check: " + error);

  athena.override_op["GetWorkGroup"] = FakeResponse::Error(400, "UnrecognizedClientException", "bad token");
  error = t.QueryError(attach);
  Check(Contains(error,
                 "signed with DuckDB secret 'cat_a', whose key or session token the service does not "
                 "recognize. Recreate the secret."),
        "an unrecognized client at HTTP 400 names the secret: " + error);

  athena.override_op["GetWorkGroup"] = FakeResponse::Error(403, "AccessDeniedException", "not authorized");
  error = t.QueryError(attach);
  Check(Contains(error, "signed with DuckDB secret 'cat_a'."),
        "any other 403 still names the signer, without guessing a cause: " + error);

  athena.override_op["GetWorkGroup"] = FakeResponse::Error(400, "InvalidRequestException", "bad workgroup");
  error = t.QueryError(attach);
  Check(Contains(error, "answered HTTP 400") && !Contains(error, "signed with DuckDB secret"),
        "a non-credential error stays unlabelled: " + error);
}

FED_TEST(AthenaRegionScopedSignatureErrorNamesTheRegionNotTheKey) {
  FedTestDB t;
  MockAthena athena(t);
  t.Query("SET athena_endpoint = 'https://athena-fips.us-east-1.amazonaws.com'");
  athena.override_op["GetWorkGroup"] =
      FakeResponse::Error(400, "InvalidSignatureException", "Credential should be scoped to a valid region. ");
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena)");
  Check(Contains(error,
                 "athena:GetWorkGroup to https://athena-fips.us-east-1.amazonaws.com answered HTTP 400 "
                 "InvalidSignatureException: Credential should be scoped to a valid region.") &&
            Contains(error,
                     "signed with DuckDB secret 'fedtest_identity' for region 'us-east-1', but "
                     "https://athena-fips.us-east-1.amazonaws.com rejected the signature's region scope. "
                     "Check that the signing region and endpoint match.") &&
            !Contains(error, "does not serve") && !Contains(error, "KEY_ID"),
        "a region-scoped signature failure names the configured endpoint without claiming it serves another region: " +
            error);
  athena.override_op["GetWorkGroup"] =
      FakeResponse::Error(403, "AccessDeniedException", "not authorized; ExpiredToken is only a word in this message");
  error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena)");
  Check(Contains(error, "signed with DuckDB secret 'fedtest_identity'.") && !Contains(error, "has expired"),
        "the hint keys on the parsed error type, not on words in the message: " + error);
}

#if defined(NDEBUG)
FED_TEST(AthenaReleaseBuildRefusesTheEndpointEscape) {
  FedTestDB t;
  MockAthena athena(t);
  const string escape = string("SET ") + duckdb::FederationSettingName::ALLOW_UNLISTED_ENDPOINT + " = true";
  Check(Contains(t.QueryError(escape), "unrecognized configuration parameter"),
        "the escape is not a setting of the release artifact");
  duckdb::DBConfig::GetConfig(t.Instance())
      .AddExtensionOption(duckdb::FederationSettingName::ALLOW_UNLISTED_ENDPOINT, "fedtest",
                          duckdb::LogicalType::BOOLEAN, duckdb::Value::BOOLEAN(false));
  t.Query(escape);
  t.Query("SET athena_endpoint = 'https://athena.us-west-2.amazonaws.com'");
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena)");
  Check(Contains(error, "is not allowed by the athena_endpoint setting") && athena.Count("GetWorkGroup") == 0,
        "an endpoint outside the region's allowlist is refused before anything is signed: " + error);
}
#endif

FED_TEST(AthenaSessionSecretNamedInCredentialErrorsToo) {
  FedTestDB t;
  MockAthena athena(t);
  athena.override_op["GetWorkGroup"] = FakeResponse::Error(403, "SignatureDoesNotMatch", "bad signature");
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena)");
  Check(Contains(error, "signed with DuckDB secret 'fedtest_identity', whose key the service rejected"),
        "the session-global path names the secret that answered: " + error);
}

FED_TEST(AthenaStreamedReadCredentialErrorNamesTheSecret) {
  AttachedWorkGroup f(true, {"CREATE SECRET cat_a (TYPE aws, KEY_ID 'KEYAAA', SECRET 'secret_a')"},
                      "athena://us-east-1", "Secret 'cat_a'");
  f.athena.stream_status = 403;
  f.athena.stream_error_body = "{\"__type\":\"ExpiredTokenException\",\"Message\":\"token expired\"}";
  auto error = f.t.QueryError("SELECT * FROM ath.sales.orders");
  Check(Contains(error,
                 "Athena result: the stream of execution qid-1 could not be read: "
                 "athena:GetQueryResultStream to https://athena.us-east-1.amazonaws.com answered HTTP 403 "
                 "ExpiredTokenException: token expired, request id mock-stream-request. The request was signed with "
                 "DuckDB secret 'cat_a', whose session token has expired. Recreate the secret."),
        "the default streamed result read renders the one service line with the request id and the signer: " + error);
  Check(!Contains(error, "the source at") && !Contains(error, "__type"),
        "no raw body and no transport frame on the streamed line: " + error);
  f.athena.stream_error_body =
      "{\"__type\":\"AccessDeniedException\",\"Message\":\"not authorized; ExpiredToken is only a word here\"}";
  error = f.t.QueryError("SELECT * FROM ath.sales.orders");
  Check(Contains(error,
                 "answered HTTP 403 AccessDeniedException: not authorized; ExpiredToken is only a word here, request "
                 "id mock-stream-request. The request was signed with DuckDB secret 'cat_a'.") &&
            !Contains(error, "has expired"),
        "the streamed hint keys on the parsed type, not on words in the message: " + error);
}

FED_TEST(AthenaStreamedReadErrorBodyCutAtTheBoundSaysSo) {
  AttachedWorkGroup f(true);
  const auto bound = duckdb::FederationHttpStream::MAX_ERROR_BODY_BYTES;
  f.athena.stream_status = 500;
  f.athena.stream_error_body = string(bound + 100, 'z');
  auto error = f.t.QueryError("SELECT * FROM ath.sales.orders");
  const auto counted = CountedAnswer(bound) + ", body truncated at " + std::to_string(bound) + " bytes";
  Check(Contains(error, "answered HTTP 500: " + counted) && !Contains(error, "zzz") && error.size() < 600,
        "a stream error body that is no service error document is counted, not quoted: " + error.substr(0, 300));
  DebugLogging(f.t);
  f.t.QueryError("SELECT * FROM ath.sales.orders");
  Check(!AnyContains(f.t.Rows("SELECT message FROM duckdb_logs WHERE type = 'athena'"), "zzz"),
        "no debug row quotes the body either");
  f.t.Query("SET logging_level = 'trace'");
  f.t.QueryError("SELECT * FROM ath.sales.orders");
  Check(AnyContains(TraceLogLines(f.t), "with " + counted) && !AnyContains(TraceLogLines(f.t), "zzz"),
        "a trace row carries the byte count without the body: " + Joined(TraceLogLines(f.t)));
}

FED_TEST(AthenaStreamedReadWorksWithOnlyANamedSecret) {
  FedTestDB t(NoDefaultSecret());
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  t.Query("CREATE SECRET cat_a (TYPE s3, SCOPE 's3://private-bucket', KEY_ID 'KEYAAA', SECRET 'secret_a')");
  AttachAthena(t, "Secret 'cat_a'");
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3",
          "the default streamed read resolves the named secret everywhere, including the identity fingerprint");
  const auto get_keys = GetKeys(t);
  CheckEq(get_keys.empty() ? string() : get_keys.back(), "KEYAAA",
          "the streamed result GET is signed with the named secret");
}

FED_TEST(AthenaAttachRefusesTwoSessionSecretsByName) {
  FedTestDB t;
  MockAthena athena(t);
  t.Query("CREATE SECRET bogus (TYPE aws, KEY_ID 'BOGUSKEY', SECRET 'bogussecret')");
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena)");
  Check(Contains(error, "2 aws secrets could sign this request: 'bogus', 'fedtest_identity'") &&
            Contains(error, "Secret option"),
        "an ATTACH that names no Secret is refused while two secrets could sign it: " + error);
  Check(t.http->Requests().empty(), "nothing was sent while the signer is ambiguous");
  AttachAthena(t, "Secret 'fedtest_identity'");
  CheckEveryRequestSignedWith(t, "AKIDEXAMPLE", "naming the secret settles it");
}

FED_TEST(AthenaCatalogKeepsItsSecretWhenAnotherIsCreated) {
  AttachedWorkGroup f(true);
  f.t.Query("CREATE SECRET bogus (TYPE aws, KEY_ID 'BOGUSKEY', SECRET 'bogussecret')");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the catalog still answers");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders WHERE id > 1"), "2", "and again");
  Check(f.t.http->RequestsFor("StartQueryExecution").size() == 2,
        "one data execution per statement reached the service");
  CheckEveryRequestSignedWith(f.t, "AKIDEXAMPLE",
                              "a catalog attached with one secret keeps signing with it after a second is created");
}

FED_TEST(AthenaSecondCatalogNamesItsSecretWhileTheFirstKeepsItsOwn) {
  AttachedWorkGroup f(true);
  f.t.Query("CREATE SECRET bogus (TYPE aws, KEY_ID 'BOGUSKEY', SECRET 'bogussecret')");
  f.t.Query("ATTACH 'athena://us-east-1' AS other (TYPE athena, Secret 'bogus')");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the first catalog answers");
  CheckEq(f.t.Scalar("SELECT count(*) FROM other.sales.orders"), "3", "the second catalog answers");
  auto starts = f.t.http->RequestsFor("StartQueryExecution");
  Check(starts.size() == 2, "one data execution per catalog");
  if (starts.size() == 2) {
    CheckEq(CredentialOf(starts[0]), "AKIDEXAMPLE", "the first catalog signs with the secret it was attached with");
    CheckEq(CredentialOf(starts[1]), "BOGUSKEY", "the second signs with the secret it names");
  }
  const auto get_keys = GetKeys(f.t);
  Check(get_keys.size() == 2 && get_keys[0] == "AKIDEXAMPLE" && get_keys[1] == "BOGUSKEY",
        "each catalog's data stream is signed with its own secret");
}

FED_TEST(AthenaPreparedStatementExecutesWithTheCatalogsSecret) {
  AttachedWorkGroup f(true);
  f.t.Query("PREPARE p AS SELECT count(*) FROM ath.sales.orders");
  f.t.Query("CREATE SECRET bogus (TYPE aws, KEY_ID 'BOGUSKEY', SECRET 'bogussecret')");
  CheckEq(f.t.Scalar("EXECUTE p"), "3", "EXECUTE answers");
  CheckEq(f.t.Scalar("EXECUTE p"), "3", "and again");
  CheckEveryRequestSignedWith(f.t, "AKIDEXAMPLE", "a prepared statement signs with the catalog's secret");
}

FED_TEST(AthenaSetBetweenStatementsKeepsTheCatalogsSecret) {
  AttachedWorkGroup f(true);
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the first statement answers");
  f.t.Query("SET athena_poll_ms = 2");
  f.t.Query("CREATE SECRET bogus (TYPE aws, KEY_ID 'BOGUSKEY', SECRET 'bogussecret')");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the statement after the SET answers");
  CheckEveryRequestSignedWith(f.t, "AKIDEXAMPLE", "a SET between statements leaves the catalog's secret in place");
}

FED_TEST(AthenaSecretDroppedAfterAttachFailsUntilRecreatedUnderItsName) {
  AttachedWorkGroup f(true);
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the first statement answers");
  f.t.Query("DROP SECRET fedtest_identity");
  auto error = f.t.QueryError("SELECT count(*) FROM ath.sales.orders");
  Check(
      Contains(error,
               "signs with secret 'fedtest_identity' in memory storage, which no longer exists or is not yet visible"),
      "a dropped secret fails the next statement by name, without a re-ATTACH: " + error);
  f.t.Query("CREATE SECRET another (TYPE aws, KEY_ID 'ANOTHERKEY', SECRET 'anothersecret', REGION 'us-east-1')");
  Check(Contains(f.t.QueryError("SELECT count(*) FROM ath.sales.orders"), "no longer exists or is not yet visible"),
        "the catalog never follows a secret of another name");
  f.t.Query(
      "CREATE SECRET fedtest_identity (TYPE aws, KEY_ID 'ROTATEDKEY', SECRET 'rotatedsecret', REGION 'us-east-1')");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "recreated under its name, the secret signs again");
  f.t.Query("ATTACH OR REPLACE 'athena://us-east-1' AS ath (TYPE athena, Secret 'another')");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3",
          "ATTACH OR REPLACE naming a Secret moves the catalog");
  auto starts = f.t.http->RequestsFor("StartQueryExecution");
  Check(starts.size() == 3, "one data execution reached the service for each of the three reads");
  if (starts.size() == 3) {
    CheckEq(CredentialOf(starts[0]), "AKIDEXAMPLE", "the first signed with the secret the catalog was attached with");
    CheckEq(CredentialOf(starts[1]), "ROTATEDKEY", "the recreated secret's key signs the next, without a re-ATTACH");
    CheckEq(CredentialOf(starts[2]), "ANOTHERKEY", "the replaced catalog signs with the secret it names");
  }
}

FED_TEST(AthenaBoundSecretThatLosesItsKeysFailsByName) {
  AttachedWorkGroup f(true);
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the first statement answers");
  f.t.Query("CREATE OR REPLACE SECRET fedtest_identity (TYPE aws, REGION 'us-east-1')");
  auto error = f.t.QueryError("SELECT count(*) FROM ath.sales.orders");
  Check(Contains(error, "'fedtest_identity' has no key_id"),
        "a bound secret replaced without keys fails by name: " + error);
  f.t.Query(
      "CREATE OR REPLACE SECRET fedtest_identity (TYPE aws, KEY_ID 'FRESHKEY', SECRET 'fresh', REGION 'us-east-1')");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the statement answers again");
  auto starts = f.t.http->RequestsFor("StartQueryExecution");
  Check(starts.size() == 2 && CredentialOf(starts[1]) == "FRESHKEY",
        "the fresh keys sign the data execution without a re-ATTACH");
}

FED_TEST(AthenaBoundS3SecretKeptWhenAnAwsSecretAppears) {
  FedTestDB t(NoDefaultSecret());
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  t.Query("CREATE SECRET s3_only (TYPE s3, KEY_ID 'S3ONLYKEY', SECRET 's3secret', REGION 'us-east-1')");
  AttachAthena(t);
  t.Query("CREATE SECRET aws_later (TYPE aws, KEY_ID 'AWSLATERKEY', SECRET 'awssecret', REGION 'us-east-1')");
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the catalog answers");
  CheckEveryRequestSignedWith(t, "S3ONLYKEY", "a catalog bound to the only s3 secret keeps it when an aws one appears");
}

FED_TEST(AthenaExpiredSecretReplacedSignsTheNextStatement) {
  AttachedWorkGroup f(true);
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the first statement answers");
  f.athena.override_op["StartQueryExecution"] = FakeResponse::Error(403, "ExpiredTokenException", "token expired");
  auto error = f.t.QueryError("SELECT count(*) FROM ath.sales.orders");
  Check(Contains(error, "signed with DuckDB secret 'fedtest_identity', whose session token has expired"),
        "the expiry names the catalog's secret: " + error);
  f.athena.override_op.erase("StartQueryExecution");
  f.t.Query(
      "CREATE OR REPLACE SECRET fedtest_identity (TYPE aws, KEY_ID 'FRESHKEY', SECRET 'fresh', REGION 'us-east-1')");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the replaced secret answers without a re-ATTACH");
  auto starts = f.t.http->RequestsFor("StartQueryExecution");
  Check(!starts.empty() && CredentialOf(starts.back()) == "FRESHKEY", "the next statement signs with the fresh key");
}

FED_TEST(AthenaFileRouteSignsEveryReadWithTheCatalogsSecret) {
  AttachedWorkGroup f(false);
  f.t.Query("CREATE SECRET bogus (TYPE aws, KEY_ID 'BOGUSKEY', SECRET 'bogussecret')");
  CheckEq(f.t.Scalar("SELECT count(*) FROM athena_query('ath', 'SELECT id FROM sales.orders')"), "3",
          "the file route answers");
  Check(!f.athena.S3Gets().empty(), "the result object was read from S3");
  CheckEveryRequestSignedWith(f.t, "AKIDEXAMPLE", "the S3 object reads sign with the catalog's secret too");
}

FED_TEST(AthenaSecretChangesRolledBackLeaveTheCatalogOnItsSecret) {
  AttachedWorkGroup f(true);
  f.t.Query("BEGIN");
  f.t.Query("DROP SECRET fedtest_identity");
  f.t.Query("CREATE SECRET tmp (TYPE aws, KEY_ID 'TMPKEY', SECRET 'tmpsecret', REGION 'us-east-1')");
  Check(Contains(f.t.QueryError("SELECT count(*) FROM ath.sales.orders"), "no longer exists or is not yet visible"),
        "inside the transaction the catalog's secret is gone and no other is followed");
  f.t.Query("ROLLBACK");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "after the rollback the catalog answers");
  CheckEveryRequestSignedWith(f.t, "AKIDEXAMPLE", "the restored secret signs");
}

FED_TEST(AthenaSecondConnectionCannotChangeACatalogsSecret) {
  AttachedWorkGroup f(true);
  duckdb::Connection other(f.t.db);
  auto created = other.Query("CREATE SECRET bogus (TYPE aws, KEY_ID 'BOGUSKEY', SECRET 'bogussecret')");
  Check(!created->HasError(), "the second connection creates a secret: " + created->GetError());
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the first connection's statement answers");
  auto theirs = other.Query("SELECT count(*) FROM ath.sales.orders");
  Check(!theirs->HasError() && ValueAt(*theirs, 0, 0).ToString() == "3", "the second connection's statement answers");
  CheckEveryRequestSignedWith(f.t, "AKIDEXAMPLE", "both connections sign the shared catalog with its own secret");
  auto refused = other.Query("ATTACH 'athena://us-east-1' AS two (TYPE athena)");
  Check(refused->HasError() && Contains(refused->GetError(), "2 aws secrets could sign this request"),
        "a new unnamed ATTACH from the second connection is refused: " + refused->GetError());
}

FED_TEST(AthenaConnectionScopedSecretSignsForItsOwnConnectionOnly) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  {
    duckdb::Connection a(t.db);
    auto created = a.Query(
        "CREATE SECRET private IN connection (TYPE aws, KEY_ID 'PRIVATEKEY', SECRET 'privatesecret', REGION "
        "'us-east-1')");
    Check(!created->HasError(), "connection A creates a connection-scoped secret: " + created->GetError());
    auto attached = a.Query("ATTACH 'athena://us-east-1' AS ath (TYPE athena)");
    Check(!attached->HasError(), "connection A attaches without a Secret: " + attached->GetError());
    auto theirs = a.Query("SELECT count(*) FROM ath.sales.orders");
    Check(!theirs->HasError() && ValueAt(*theirs, 0, 0).ToString() == "3", "connection A reads: " + theirs->GetError());
    CheckEveryRequestSignedWith(t, "PRIVATEKEY", "A's ATTACH and A's statement sign with A's own secret");
    t.http->ClearRequests();
    CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3",
            "connection B reads the shared catalog while A is open");
    CheckEveryRequestSignedWith(t, "AKIDEXAMPLE", "B cannot see A's secret and signs with the session-wide one");
    t.http->ClearRequests();
    auto dropped = a.Query("DROP SECRET private");
    Check(!dropped->HasError(), "connection A drops its secret: " + dropped->GetError());
    theirs = a.Query("SELECT count(*) FROM ath.sales.orders");
    Check(!theirs->HasError() && ValueAt(*theirs, 0, 0).ToString() == "3",
          "connection A reads after the drop: " + theirs->GetError());
    CheckEveryRequestSignedWith(t, "AKIDEXAMPLE", "without its own secret A signs with the catalog's secret");
    t.http->ClearRequests();
  }
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "connection B reads it after A closed");
  CheckEveryRequestSignedWith(t, "AKIDEXAMPLE", "the catalog's secret is still the session-wide one");
}

FED_TEST(AthenaOnlyAConnectionScopedSecretSignsForTheConnectionThatHoldsIt) {
  FedTestDB t(NoDefaultSecret());
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  t.Query("CREATE SECRET private IN connection (TYPE aws, KEY_ID 'PRIVATEKEY', SECRET 'privatesecret')");
  AttachAthena(t);
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the creating connection reads");
  CheckEveryRequestSignedWith(t, "PRIVATEKEY", "the only secret this connection can see signs its requests");
  t.http->ClearRequests();
  duckdb::Connection other(t.db);
  auto theirs = other.Query("SELECT count(*) FROM ath.sales.orders");
  Check(theirs->HasError() && Contains(theirs->GetError(), "no AWS credentials are available") &&
            Contains(theirs->GetError(), "this connection sees no aws or s3 DuckDB secret"),
        "another connection sees no secret at all and is refused: " + theirs->GetError());
  Check(t.http->Requests().empty(), "nothing was sent for it");
  auto created = other.Query("CREATE SECRET shared (TYPE aws, KEY_ID 'SHAREDKEY', SECRET 'sharedsecret')");
  Check(!created->HasError(), "another connection creates a session-wide secret: " + created->GetError());
  theirs = other.Query("SELECT count(*) FROM ath.sales.orders");
  Check(!theirs->HasError() && ValueAt(*theirs, 0, 0).ToString() == "3",
        "the catalog binds the session-wide secret for it: " + theirs->GetError());
  CheckEveryRequestSignedWith(t, "SHAREDKEY", "the other connection signs with the session-wide secret");
  t.http->ClearRequests();
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the creating connection still reads");
  CheckEveryRequestSignedWith(t, "PRIVATEKEY", "and still signs with its own secret");
}

FED_TEST(AthenaNamedConnectionScopedSecretIsVisibleToItsConnectionOnly) {
  FedTestDB t(NoDefaultSecret());
  MockAthena athena(t);
  t.Query("CREATE SECRET private IN connection (TYPE aws, KEY_ID 'PRIVATEKEY', SECRET 'privatesecret')");
  AttachAthena(t, "Secret 'private'");
  CheckEveryRequestSignedWith(t, "PRIVATEKEY", "naming the connection-scoped secret signs with it here");
  duckdb::Connection other(t.db);
  auto theirs = other.Query("ATTACH 'athena://us-east-1' AS mine (TYPE athena, Secret 'private')");
  Check(theirs->HasError() && Contains(theirs->GetError(), "no secret named 'private' is visible to this connection"),
        "another connection cannot see it and fails by name: " + theirs->GetError());
}

FED_TEST(AthenaAConnectionsOwnUnusableSecretIsRefusedByName) {
  AttachedWorkGroup f(true);
  f.t.Query("CREATE SECRET own IN connection (TYPE aws, KEY_ID 'OWNKEY', REGION 'us-east-1')");
  f.t.http->ClearRequests();
  auto error = f.t.QueryError("SELECT count(*) FROM ath.sales.orders");
  Check(Contains(error, "'own' has a key_id but no secret"),
        "this connection's own secret cannot sign, so its request is refused, naming that secret, instead of signed "
        "with the "
        "catalog's secret: " +
            error);
  Check(f.t.http->Requests().empty(), "nothing was sent");
  duckdb::Connection other(f.t.db);
  auto theirs = other.Query("SELECT count(*) FROM ath.sales.orders");
  Check(!theirs->HasError() && ValueAt(*theirs, 0, 0).ToString() == "3",
        "another connection is not affected: " + theirs->GetError());
  CheckEveryRequestSignedWith(f.t, "AKIDEXAMPLE", "it signs with the catalog's secret");
  f.t.http->ClearRequests();
  f.t.Query("DROP SECRET own");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3",
          "dropped, this connection is back on the catalog's secret");
  CheckEveryRequestSignedWith(f.t, "AKIDEXAMPLE", "as every request shows");
}

FED_TEST(AthenaTwoConnectionScopedSecretsAreRefusedByName) {
  AttachedWorkGroup f(true);
  f.t.Query("CREATE SECRET p1 IN connection (TYPE aws, KEY_ID 'P1KEY', SECRET 'p1secret', REGION 'us-east-1')");
  f.t.Query("CREATE SECRET p2 IN connection (TYPE aws, KEY_ID 'P2KEY', SECRET 'p2secret', REGION 'us-east-1')");
  f.t.http->ClearRequests();
  auto error = f.t.QueryError("SELECT count(*) FROM ath.sales.orders");
  Check(Contains(error, "2 aws secrets could sign this request: 'p1', 'p2'") &&
            Contains(error, "Drop the ones you do not mean with DROP SECRET <name> FROM connection"),
        "two secrets of this connection are refused with their names and their own recipe: " + error);
  Check(f.t.http->Requests().empty(), "nothing was sent while the signer is ambiguous");
  duckdb::Connection other(f.t.db);
  auto theirs = other.Query("SELECT count(*) FROM ath.sales.orders");
  Check(!theirs->HasError() && ValueAt(*theirs, 0, 0).ToString() == "3",
        "another connection is not affected: " + theirs->GetError());
  CheckEveryRequestSignedWith(f.t, "AKIDEXAMPLE", "it signs with the catalog's secret");
  f.t.http->ClearRequests();
  f.t.Query("DROP SECRET p2");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "one secret left settles it");
  CheckEveryRequestSignedWith(f.t, "P1KEY", "the remaining one signs this connection's requests");
}

FED_TEST(AthenaNamedConnectionScopedSecretShadowedByAGlobalOneIsExplained) {
  FedTestDB t(NoDefaultSecret());
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  t.Query(
      "CREATE SECRET private IN connection (TYPE aws, KEY_ID 'PRIVATEKEY', SECRET 'privatesecret', REGION "
      "'us-east-1')");
  AttachAthena(t, "Secret 'private'");
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the creating connection reads");
  duckdb::Connection other(t.db);
  auto created =
      other.Query("CREATE SECRET private (TYPE aws, KEY_ID 'GLOBALKEY', SECRET 'globalsecret', REGION 'us-east-1')");
  Check(!created->HasError(),
        "another connection creates a session-wide secret of the same name: " + created->GetError());
  t.http->ClearRequests();
  auto error = t.QueryError("SELECT count(*) FROM ath.sales.orders");
  Check(Contains(error, "'private' exists in more than one secret storage") &&
            Contains(error, "DROP SECRET private FROM <storage>"),
        "the name now lives in two storages and the refusal says so in the extension's words: " + error);
  Check(t.http->Requests().empty(), "an ambiguous named secret sends no request");
  auto dropped = other.Query("DROP SECRET private");
  Check(!dropped->HasError(), "the other connection can remove its shared copy: " + dropped->GetError());
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "removing the shared copy restores the named secret");
  CheckEveryRequestSignedWith(t, "PRIVATEKEY", "the creating connection signs with its remaining named secret");
}

FED_TEST(AthenaConnectionScopedSecretCreatedAfterAttachSignsForItsConnection) {
  AttachedWorkGroup f(true);
  f.t.Query(
      "CREATE SECRET fedtest_identity IN connection (TYPE aws, KEY_ID 'PRIVATEKEY', SECRET 'x', REGION 'us-east-1')");
  f.t.http->ClearRequests();
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the catalog still answers");
  CheckEveryRequestSignedWith(f.t, "PRIVATEKEY", "this connection's own secret now signs its requests");
  f.t.http->ClearRequests();
  duckdb::Connection other(f.t.db);
  auto theirs = other.Query("SELECT count(*) FROM ath.sales.orders");
  Check(!theirs->HasError() && ValueAt(*theirs, 0, 0).ToString() == "3",
        "another connection reads: " + theirs->GetError());
  CheckEveryRequestSignedWith(f.t, "AKIDEXAMPLE", "the bound secret is re-read from its own storage for everyone else");
}

FED_TEST(AthenaAttachFromAConnectionWithItsOwnSecretStillBindsTheSingleSessionSecret) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  duckdb::Connection a(t.db);
  a.Query(
      "CREATE SECRET private IN connection (TYPE aws, KEY_ID 'PRIVATEKEY', SECRET 'privatesecret', REGION "
      "'us-east-1')");
  auto attached = a.Query("ATTACH 'athena://us-east-1' AS ath (TYPE athena)");
  Check(!attached->HasError(), "connection A attaches: " + attached->GetError());
  CheckEveryRequestSignedWith(t, "PRIVATEKEY", "A's ATTACH signs with A's own secret");
  t.Query("DROP SECRET fedtest_identity");
  t.Query("CREATE SECRET other (TYPE aws, KEY_ID 'OTHERKEY', SECRET 'othersecret', REGION 'us-east-1')");
  t.http->ClearRequests();
  auto error = t.QueryError("SELECT count(*) FROM ath.sales.orders");
  Check(Contains(error, "signs with secret 'fedtest_identity'") && Contains(error, "no longer exists"),
        "the catalog was bound at ATTACH to the session secret of that moment, not to one created later: " + error);
  Check(t.http->Requests().empty(), "nothing was sent for it");
  auto theirs = a.Query("SELECT count(*) FROM ath.sales.orders");
  Check(!theirs->HasError() && ValueAt(*theirs, 0, 0).ToString() == "3",
        "connection A still reads: " + theirs->GetError());
  CheckEveryRequestSignedWith(t, "PRIVATEKEY", "with its own secret");
}

FED_TEST(AthenaAttachFromAConnectionWithItsOwnSecretLeavesTwoSessionSecretsUnbound) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  t.Query("CREATE SECRET second (TYPE aws, KEY_ID 'SECONDKEY', SECRET 'secondsecret', REGION 'us-east-1')");
  duckdb::Connection a(t.db);
  a.Query(
      "CREATE SECRET private IN connection (TYPE aws, KEY_ID 'PRIVATEKEY', SECRET 'privatesecret', REGION "
      "'us-east-1')");
  auto attached = a.Query("ATTACH 'athena://us-east-1' AS ath (TYPE athena)");
  Check(!attached->HasError(), "connection A attaches although two session secrets exist: " + attached->GetError());
  CheckEveryRequestSignedWith(t, "PRIVATEKEY", "A's ATTACH signs with A's own secret");
  t.http->ClearRequests();
  auto error = t.QueryError("SELECT count(*) FROM ath.sales.orders");
  Check(Contains(error, "2 aws secrets could sign this request: 'fedtest_identity', 'second'"),
        "the next connection meets the unresolved ambiguity and is refused with the secret names: " + error);
  Check(t.http->Requests().empty(), "nothing was sent for it");
  t.Query("DROP SECRET second");
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "one session secret left binds the catalog");
  CheckEveryRequestSignedWith(t, "AKIDEXAMPLE", "and signs for it");
}

FED_TEST(AthenaAttachFromAConnectionWithItsOwnSecretDoesNotBindAKeyOnlySharedSecret) {
  FedTestDB t(NoDefaultSecret());
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  t.Query("CREATE SECRET broken (TYPE aws, KEY_ID 'BROKENKEY', REGION 'us-east-1')");
  duckdb::Connection a(t.db);
  a.Query(
      "CREATE SECRET private IN connection (TYPE aws, KEY_ID 'PRIVATEKEY', SECRET 'privatesecret', REGION "
      "'us-east-1')");
  auto attached = a.Query("ATTACH 'athena://us-east-1' AS ath (TYPE athena)");
  Check(!attached->HasError(), "connection A attaches with its own secret: " + attached->GetError());
  auto error = t.QueryError("SELECT count(*) FROM ath.sales.orders");
  Check(Contains(error, "no AWS credentials are available"),
        "the next connection finds no shared secret that can sign: " + error);
  t.Query("CREATE SECRET good (TYPE aws, KEY_ID 'GOODKEY', SECRET 'goodsecret', REGION 'us-east-1')");
  t.http->ClearRequests();
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3",
          "a usable shared secret binds the catalog; the key-only one beside it makes nothing ambiguous");
  CheckEveryRequestSignedWith(t, "GOODKEY", "nothing was pinned to the key-only secret");
}

FED_TEST(AthenaARefusedRequestBindsNothing) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  t.Query("CREATE SECRET second (TYPE aws, KEY_ID 'SECONDKEY', SECRET 'secondsecret', REGION 'us-east-1')");
  duckdb::Connection a(t.db);
  a.Query("CREATE SECRET p1 IN connection (TYPE aws, KEY_ID 'P1KEY', SECRET 'p1secret', REGION 'us-east-1')");
  auto attached = a.Query("ATTACH 'athena://us-east-1' AS ath (TYPE athena)");
  Check(!attached->HasError(),
        "connection A attaches beside two shared secrets, binding nothing: " + attached->GetError());
  t.Query("DROP SECRET second");
  a.Query("CREATE SECRET p2 IN connection (TYPE aws, KEY_ID 'P2KEY', SECRET 'p2secret', REGION 'us-east-1')");
  auto refused = a.Query("SELECT count(*) FROM ath.sales.orders");
  Check(refused->HasError() && Contains(refused->GetError(), "2 aws secrets could sign this request: 'p1', 'p2'"),
        "two own secrets refuse A's statement: " + refused->GetError());
  t.Query("DROP SECRET fedtest_identity");
  t.Query("CREATE SECRET other (TYPE aws, KEY_ID 'OTHERKEY', SECRET 'othersecret', REGION 'us-east-1')");
  t.http->ClearRequests();
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "connection B reads");
  CheckEveryRequestSignedWith(
      t, "OTHERKEY", "the refused statement pinned nothing; B's first request binds the shared secret of its moment");
}

FED_TEST(AthenaConnectionScopedS3SecretSignsForItsConnectionBesideASessionS3Secret) {
  FedTestDB t(NoDefaultSecret());
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  t.Query("CREATE SECRET s3_session (TYPE s3, KEY_ID 'S3SESSIONKEY', SECRET 'x', REGION 'us-east-1')");
  duckdb::Connection a(t.db);
  a.Query("CREATE SECRET own_s3 IN connection (TYPE s3, KEY_ID 'OWNS3KEY', SECRET 'y', REGION 'us-east-1')");
  auto attached = a.Query("ATTACH 'athena://us-east-1' AS ath (TYPE athena)");
  Check(!attached->HasError(), "connection A attaches: " + attached->GetError());
  auto theirs = a.Query("SELECT count(*) FROM ath.sales.orders");
  Check(!theirs->HasError() && ValueAt(*theirs, 0, 0).ToString() == "3", "connection A reads: " + theirs->GetError());
  CheckEveryRequestSignedWith(t, "OWNS3KEY", "A signs with its own s3 secret");
  t.http->ClearRequests();
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "connection B reads");
  CheckEveryRequestSignedWith(t, "S3SESSIONKEY", "B signs with the session s3 secret the catalog bound");
}

FED_TEST(AthenaConnectionScopedSecretRolledBackStopsSigning) {
  AttachedWorkGroup f(true);
  f.t.Query("BEGIN");
  f.t.Query(
      "CREATE SECRET private IN connection (TYPE aws, KEY_ID 'PRIVATEKEY', SECRET 'privatesecret', REGION "
      "'us-east-1')");
  f.t.http->ClearRequests();
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "inside the transaction the catalog answers");
  CheckEveryRequestSignedWith(f.t, "PRIVATEKEY", "signed with the secret created in the transaction");
  f.t.Query("ROLLBACK");
  f.t.http->ClearRequests();
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "after the rollback the catalog answers");
  CheckEveryRequestSignedWith(f.t, "AKIDEXAMPLE", "the rolled-back secret is gone and the bound one signs again");
}

FED_TEST(AthenaPreparedStatementSignsWithTheConnectionsOwnSecretWhileItExists) {
  AttachedWorkGroup f(true);
  f.t.Query("PREPARE p AS SELECT count(*) FROM ath.sales.orders");
  f.t.Query(
      "CREATE SECRET private IN connection (TYPE aws, KEY_ID 'PRIVATEKEY', SECRET 'privatesecret', REGION "
      "'us-east-1')");
  f.t.http->ClearRequests();
  CheckEq(f.t.Scalar("EXECUTE p"), "3", "EXECUTE answers");
  CheckEveryRequestSignedWith(f.t, "PRIVATEKEY", "EXECUTE signs with the connection's own secret");
  f.t.Query("DROP SECRET private");
  f.t.http->ClearRequests();
  CheckEq(f.t.Scalar("EXECUTE p"), "3", "EXECUTE answers after the drop");
  CheckEveryRequestSignedWith(f.t, "AKIDEXAMPLE", "and signs with the bound secret again");
}

FED_TEST(AthenaConnectionScopedSecretSignsWhileTheBoundSecretIsGone) {
  AttachedWorkGroup f(true);
  f.t.Query("DROP SECRET fedtest_identity");
  Check(Contains(f.t.QueryError("SELECT count(*) FROM ath.sales.orders"), "create one IN connection"),
        "the bound secret is gone and the refusal names the connection-scoped way out");
  f.t.Query(
      "CREATE SECRET private IN connection (TYPE aws, KEY_ID 'PRIVATEKEY', SECRET 'privatesecret', REGION "
      "'us-east-1')");
  f.t.http->ClearRequests();
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "this connection reads again");
  CheckEveryRequestSignedWith(f.t, "PRIVATEKEY", "signed with its own secret");
  duckdb::Connection other(f.t.db);
  auto theirs = other.Query("SELECT count(*) FROM ath.sales.orders");
  Check(theirs->HasError() && Contains(theirs->GetError(), "no longer exists"),
        "another connection still fails by the bound name: " + theirs->GetError());
}

FED_TEST(AthenaAttachRefusesTheConnectionStringAliasesBeforeAnyRequest) {
  FedTestDB t;
  MockAthena athena(t);
  for (string alias :
       {"AwsRegion", "S3OutputEncOption", "S3OutputEncKMSKey", "CredentialsProvider", "AuthenticationType"}) {
    auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, " + alias + " 'x')");
    Check(Contains(error, "unknown options: " + duckdb::StringUtil::Lower(alias) + ". An Athena ATTACH takes"),
          alias + " is refused as an unknown option: " + error);
  }
  Check(t.http->Requests().empty(), "nothing was sent");
}

FED_TEST(AthenaAttachRefusesKeysOnTheStatement) {
  FedTestDB t;
  MockAthena athena(t);
  for (string option :
       {"UID 'AKIAONSTATEMENT', PWD 'hunter2'", "User 'AKIAONSTATEMENT', Password 'hunter2'",
        "AccessKeyId 'AKIAONSTATEMENT', SecretAccessKey 'hunter2'", "SessionToken 'tok-on-statement'"}) {
    auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, " + option + ")");
    Check(Contains(error, "keys never go on the statement") && Contains(error, "CREATE SECRET"),
          "a key-bearing option is refused with the secret route: " + error);
    Check(!Contains(error, "hunter2") && !Contains(error, "tok-on-statement") && !Contains(error, "AKIAONSTATEMENT"),
          "the refusal never echoes the value: " + error);
  }
  Check(t.http->Requests().empty(), "nothing was sent");
}

FED_TEST(AthenaDetachAndReattachWithAnotherSecret) {
  AttachedWorkGroup f(true,
                      {"CREATE SECRET cat_p (TYPE aws, KEY_ID 'KEYPPP', SECRET 'secret_p')",
                       "CREATE SECRET cat_q (TYPE aws, KEY_ID 'KEYQQQ', SECRET 'secret_q')"},
                      "athena://us-east-1", "Secret 'cat_p'");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the first catalog answers");
  f.t.Query("DETACH ath");
  AttachAthena(f.t, "Secret 'cat_q'");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the re-attached catalog answers");
  auto starts = f.t.http->RequestsFor("StartQueryExecution");
  Check(starts.size() == 2, "one data execution before and after the re-ATTACH");
  if (starts.size() == 2) {
    CheckEq(CredentialOf(starts[0]), "KEYPPP", "before DETACH the first secret signed");
    CheckEq(CredentialOf(starts[1]), "KEYQQQ", "after re-ATTACH the second secret signs");
  }
}

namespace {

struct RotatingKnobs {
  ~RotatingKnobs() {
    rotating_secret_failures = 0;
    rotating_secret_keyless = 0;
    rotating_secret_faults = 0;
  }
};

FakeResponse ExpiredToken(int status = 400) {
  return FakeResponse::Error(status, "ExpiredTokenException", "The security token included in the request is expired");
}

FakeResponse SignatureExpired(const string &date) {
  auto response = FakeResponse::Error(403, "InvalidSignatureException",
                                      "Signature expired: 20260101T000000Z is now earlier than 20260101T000500Z "
                                      "(20260101T001000Z - 5 min.)");
  if (!date.empty()) {
    response.headers.emplace_back("Date", date);
  }
  return response;
}

string RotatingKey(FedTestDB &t, const string &name = "rot") { return SecretKeyId(t, name); }

duckdb::vector<string> KeysOf(FedTestDB &t, const string &url_part) {
  duckdb::vector<string> keys;
  for (auto &request : t.http->Requests()) {
    if (Contains(request.url, url_part)) {
      keys.push_back(CredentialOf(request));
    }
  }
  return keys;
}

}

FED_TEST(AthenaRpcRefreshesAnExpiredSecretOnce) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  CreateRotatingSecret(t);
  const auto before = RotatingKey(t);
  FailOnce(athena, "GetWorkGroup", ExpiredToken());
  AttachAthena(t, "Secret 'rot'");
  const auto after = RotatingKey(t);
  Check(before != after, "the expired secret was re-created from its refresh information: " + before + " -> " + after);
  auto calls = t.http->RequestsFor("GetWorkGroup");
  Check(calls.size() == 2, "the failed call was retried exactly once: " + std::to_string(calls.size()));
  CheckEq(CredentialOf(calls[0]), before, "the first attempt signed with the expired key");
  CheckEq(CredentialOf(calls[1]), after, "the retry signed with the refreshed key");
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_secrets() WHERE name = 'rot'"), "1", "the refresh replaced, not added");
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "later statements run");
  CheckEq(RotatingKey(t), after, "later statements sign with the refreshed key and refresh nothing more");
  for (auto &key : KeysOf(t, "athena.us-east-1")) {
    Check(key == before || key == after, "no request signed with anything but the two keys: " + key);
  }
  CheckEq(KeysOf(t, "athena.us-east-1").back(), after, "the last request signed with the refreshed key");
}

FED_TEST(AthenaRefreshOfTheBoundSecretIsNotAnIdentitySwap) {
  FedTestDB t(NoDefaultSecret());
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  t.Query("SET enable_logging = true");
  CreateRotatingSecret(t);
  const auto before = RotatingKey(t);
  AttachAthena(t);
  FailOnce(athena, "StartQueryExecution", ExpiredToken());
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the statement recovers through the refresh");
  Check(before != RotatingKey(t), "the bound secret was refreshed");
  CheckEq(t.Scalar("SELECT count(*) FROM duckdb_logs WHERE type = 'athena' AND log_level = 'WARNING'"), "0",
          "a refreshed key inside the bound secret is not reported as a swap");
}

FED_TEST(AthenaRpcRefreshFailureKeepsTheOriginalError) {
  FedTestDB t;
  MockAthena athena(t);
  CreateRotatingSecret(t);
  const auto before = RotatingKey(t);
  athena.override_op["GetWorkGroup"] = ExpiredToken();
  RotatingKnobs knobs;
  rotating_secret_failures = 1;
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, Secret 'rot')");
  Check(Contains(error, "athena:GetWorkGroup") && Contains(error, "answered HTTP 400") &&
            Contains(error, "signed with DuckDB secret 'rot', whose session token has expired"),
        "the original error is reported when the refresh fails: " + error);
  Check(t.http->RequestsFor("GetWorkGroup").size() == 1, "nothing was retried after the failed refresh");
  CheckEq(RotatingKey(t), before, "the secret is left as it was");
}

FED_TEST(AthenaRpcRefreshEngineFaultFailsTheStatementAsItself) {
  FedTestDB t;
  MockAthena athena(t);
  CreateRotatingSecret(t);
  athena.override_op["GetWorkGroup"] = ExpiredToken();
  RotatingKnobs knobs;
  rotating_secret_faults = 1;
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, Secret 'rot')");
  Check(
      Contains(error, "INTERNAL") && Contains(error, "fedtest: engine fault inside the secret provider") &&
          !Contains(error, "signed with DuckDB secret"),
      "an engine fault raised while the secret refreshes fails the statement as itself, not as the refusal: " + error);
  Check(t.http->RequestsFor("GetWorkGroup").size() == 1, "and nothing was retried");
}

FED_TEST(AthenaRpcDoesNotRetryWhenTheRefreshYieldsNoKeys) {
  FedTestDB t;
  MockAthena athena(t);
  CreateRotatingSecret(t);
  const auto before = RotatingKey(t);
  athena.override_op["GetWorkGroup"] = ExpiredToken();
  RotatingKnobs knobs;
  rotating_secret_keyless = 1;
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, Secret 'rot')");
  Check(Contains(error, "answered HTTP 400") &&
            Contains(error, "signed with DuckDB secret 'rot', whose session token has expired"),
        "a refresh that found no credentials leaves the original error standing: " + error);
  Check(t.http->RequestsFor("GetWorkGroup").size() == 1, "and nothing was retried without keys");
  CheckEq(RotatingKey(t), before, "the working material was not replaced by a keyless secret");
}

FED_TEST(AthenaDefaultChainRefreshesTheS3SecretItMatched) {
  FedTestDB t(NoDefaultSecret());
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  CreateRotatingSecret(t, "rot", "s3");
  const auto before = RotatingKey(t);
  FailOnce(athena, "GetWorkGroup", ExpiredToken());
  AttachAthena(t);
  const auto after = RotatingKey(t);
  auto calls = t.http->RequestsFor("GetWorkGroup");
  Check(before != after && calls.size() == 2 && CredentialOf(calls[0]) == before && CredentialOf(calls[1]) == after,
        "a session s3 secret the default chain matched is refreshed and the call retried once");
}

FED_TEST(AthenaRpcDoesNotRetryWithoutFreshMaterial) {
  FedTestDB t;
  MockAthena athena(t);
  t.Query("CREATE SECRET fixed (TYPE aws, KEY_ID 'KEYAAA', SECRET 'secret_a', SESSION_TOKEN 'tok')");
  t.Query("CREATE SECRET same (TYPE aws, KEY_ID 'KEYBBB', SECRET 'secret_b', SESSION_TOKEN 'tok', REFRESH 'auto')");
  athena.override_op["GetWorkGroup"] = ExpiredToken(403);
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, Secret 'fixed')");
  Check(Contains(error, "whose session token has expired"), "a secret without refresh information fails: " + error);
  Check(t.http->RequestsFor("GetWorkGroup").size() == 1, "and is not retried");
  t.http->ClearRequests();
  error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, Secret 'same')");
  Check(Contains(error, "whose session token has expired"), "a refresh that yields the same keys fails: " + error);
  Check(t.http->RequestsFor("GetWorkGroup").size() == 1, "and is not retried with the same material");
}

FED_TEST(AthenaStreamedReadRefreshesAnExpiredSecretOnce) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  CreateRotatingSecret(t);
  AttachAthena(t, "Secret 'rot'");
  const auto before = RotatingKey(t);
  athena.shape_stream = [](FakeResponse &response, idx_t nth) {
    if (nth == 1) {
      response = ExpiredToken();
    }
  };
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the streamed read recovers from an expired token");
  const auto after = RotatingKey(t);
  Check(before != after, "the secret was refreshed");
  auto keys = KeysOf(t, "/result-stream");
  Check(keys.size() == 2 && keys[0] == before && keys[1] == after,
        "the data GET was re-signed with the refreshed key and retried once: " + std::to_string(keys.size()));
  Check(athena.Submissions().size() == 1, "the data query was not resubmitted");
}

FED_TEST(AthenaStreamedReadRefreshEngineFaultFailsTheStatementAsItself) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  CreateRotatingSecret(t);
  AttachAthena(t, "Secret 'rot'");
  athena.shape_stream = [](FakeResponse &response, idx_t nth) {
    if (nth == 1) {
      response = ExpiredToken();
    }
  };
  RotatingKnobs knobs;
  rotating_secret_faults = 1;
  auto error = t.QueryError("SELECT count(*) FROM ath.sales.orders");
  Check(Contains(error, "INTERNAL") && Contains(error, "fedtest: engine fault inside the secret provider") &&
            !Contains(error, "signed with DuckDB secret"),
        "an engine fault raised while the stream's secret refreshes fails the statement as itself: " + error);
  Check(KeysOf(t, "/result-stream").size() == 1, "and the stream GET was not retried");
}

FED_TEST(AthenaStreamedReadRefreshesOnceThenReplaysWithTheRefreshedKey) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  CreateRotatingSecret(t);
  AttachAthena(t, "Secret 'rot'");
  const auto before = RotatingKey(t);
  athena.shape_stream = [](FakeResponse &response, idx_t nth) {
    if (nth == 1) {
      response = ExpiredToken();
    } else if (nth == 2) {
      response = FakeResponse::Error(503, "ServiceUnavailableException", "slow down");
    }
  };
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "a refresh and a throttle replay in one stream");
  const auto after = RotatingKey(t);
  auto keys = KeysOf(t, "/result-stream");
  Check(before != after && keys.size() == 3 && keys[0] == before && keys[1] == after && keys[2] == after,
        "the replay after the 503 signs with the refreshed key: " + std::to_string(keys.size()));
  Check(athena.Submissions().size() == 1, "the data query was not resubmitted");
}

FED_TEST(SecretRefreshIsSharedByCatalogsAndSurvivesReattach) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  CreateRotatingSecret(t);
  t.Query("ATTACH 'athena://us-east-1' AS a (TYPE athena, Secret 'rot')");
  t.Query("ATTACH 'athena://us-east-1' AS b (TYPE athena, Secret 'rot')");
  const auto before = RotatingKey(t);
  FailOnce(athena, "StartQueryExecution", ExpiredToken());
  CheckEq(t.Scalar("SELECT count(*) FROM a.sales.orders"), "3", "catalog a recovers");
  const auto after = RotatingKey(t);
  Check(before != after, "one refresh happened");
  t.http->ClearRequests();
  CheckEq(t.Scalar("SELECT count(*) FROM b.sales.orders"), "3", "catalog b runs");
  CheckEq(RotatingKey(t), after, "catalog b needed no refresh of its own");
  for (auto &key : KeysOf(t, "athena.us-east-1")) {
    CheckEq(key, after, "every request of catalog b signed with the key catalog a refreshed");
  }
  t.Query("DETACH a");
  t.http->ClearRequests();
  t.Query("ATTACH 'athena://us-east-1' AS a (TYPE athena, Secret 'rot')");
  CheckEq(KeysOf(t, "athena.us-east-1").front(), after, "a re-ATTACH signs with the refreshed key");
  CheckEq(RotatingKey(t), after, "and refreshes nothing");
}

FED_TEST(AthenaRpcCorrectsTheSigningClockFromTheServiceDate) {
  SigningClockReset clock;
  const auto server_date = HttpDate(600);
  AttachedWorkGroup f(true, {}, "athena://us-east-1", "",
                      [&](MockAthena &athena) { FailOnce(athena, "GetWorkGroup", SignatureExpired(server_date)); });
  auto calls = f.t.http->RequestsFor("GetWorkGroup");
  Check(calls.size() == 2, "the skewed call was retried exactly once: " + std::to_string(calls.size()));
  const auto first = HeaderSeconds(calls[0].Header("X-Amz-Date"));
  const auto second = HeaderSeconds(calls[1].Header("X-Amz-Date"));
  Check(std::abs(second - HeaderSeconds(server_date)) <= 60,
        "the retry was signed at the service's time: " + calls[1].Header("X-Amz-Date") + " vs " + server_date);
  Check(second - first >= 540, "the first attempt was signed at the local time");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "later statements run");
  auto starts = f.t.http->RequestsFor("StartQueryExecution");
  Check(starts.size() == 1 &&
            std::abs(HeaderSeconds(starts[0].Header("X-Amz-Date")) - HeaderSeconds(HttpDate(600))) <= 60,
        "the correction persists for the data execution");
  FailOnce(f.athena, "StartQueryExecution", SignatureExpired(HttpDate(0)));
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the clock follows the service back again");
  starts = f.t.http->RequestsFor("StartQueryExecution");
  Check(
      starts.size() == 3 && std::abs(HeaderSeconds(starts[2].Header("X-Amz-Date")) - HeaderSeconds(HttpDate(0))) <= 60,
      "the signing clock is back on the service's time");
}

FED_TEST(AthenaRpcReSignsAStaleSignatureWithoutSkew) {
  SigningClockReset clock;
  AttachedWorkGroup f(true, {}, "athena://us-east-1", "",
                      [](MockAthena &athena) { FailOnce(athena, "GetWorkGroup", SignatureExpired(HttpDate(0))); });
  Check(f.t.http->RequestsFor("GetWorkGroup").size() == 2,
        "a signature the service calls expired is signed again at the service's time and retried once, even when the "
        "clocks agree");
}

FED_TEST(AthenaRpcFollowsACompactAmzDateHeaderToo) {
  SigningClockReset clock;
  auto skewed = SignatureExpired(HttpDate(0));
  const auto server_seconds = HeaderSeconds(HttpDate(600));
  skewed.headers.emplace_back("x-amz-date", AmzDate(server_seconds));
  AttachedWorkGroup f(true, {}, "athena://us-east-1", "",
                      [&](MockAthena &athena) { FailOnce(athena, "GetWorkGroup", skewed); });
  auto calls = f.t.http->RequestsFor("GetWorkGroup");
  Check(calls.size() == 2, "a compact x-amz-date header is a service time too: " + std::to_string(calls.size()));
  Check(calls.size() == 2 && std::abs(HeaderSeconds(calls[1].Header("X-Amz-Date")) - server_seconds) <= 60,
        "the retry was signed at the time the x-amz-date header carried, which wins over the Date header");
}

FED_TEST(AthenaRpcSkewWithoutAServiceDateIsNotRetried) {
  SigningClockReset clock;
  FedTestDB t;
  MockAthena athena(t);
  athena.override_op["GetWorkGroup"] = SignatureExpired("");
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena)");
  Check(Contains(error, "answered HTTP 403") && Contains(error, "clock disagrees with the service's"),
        "without a Date header there is no clock to follow, so the error stands: " + error);
  Check(t.http->RequestsFor("GetWorkGroup").size() == 1, "and nothing was retried");
}

FED_TEST(SecretRefreshIsVisibleToASecondConnectionsPreparedQuery) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  CreateRotatingSecret(t);
  AttachAthena(t, "Secret 'rot'");
  duckdb::Connection second(t.db);
  auto prepared = second.Prepare("SELECT count(*) FROM ath.sales.orders");
  Check(!prepared->HasError(), "the second connection prepares its query");
  auto initial = prepared->Execute();
  Check(!initial->HasError(), "the second connection executes before refresh");
  const auto before = RotatingKey(t);
  FailOnce(athena, "StartQueryExecution", ExpiredToken());
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the first connection refreshes the shared secret");
  const auto after = RotatingKey(t);
  Check(before != after, "the first connection replaced the key");
  t.http->ClearRequests();
  auto refreshed = prepared->Execute();
  Check(!refreshed->HasError(), "the second connection reuses its prepared query after refresh");
  if (!refreshed->HasError()) {
    auto row = refreshed->Fetch();
    Check(row && row->size() == 1 && row->GetValue(0, 0).ToString() == "3", "the second connection returns its rows");
  }
  const auto keys = KeysOf(t, "athena.us-east-1");
  Check(!keys.empty(), "the prepared query makes signed requests after refresh");
  for (const auto &key : keys) {
    CheckEq(key, after, "the second connection signs with the refreshed key");
  }
  CheckEq(RotatingKey(t), after, "the second connection needs no additional refresh");
}

FED_TEST(DeferredStreamCountRefreshesTheCatalogSecret) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  CreateRotatingSecret(t);
  AttachAthena(t, "Secret 'rot'");
  const auto before = RotatingKey(t);
  athena.accept_writes = true;
  ExpectUpdateCountStatement(athena, "", "", "", DUCKDB_COUNT_RESULTS);
  duckdb::Connection generator(t.db);
  const auto bytes = ArrowIpcFromQuery(generator, "SELECT 4::BIGINT AS Count");
  athena.rewrite_stream = [bytes](const string &, const string &) { return bytes; };
  athena.shape_stream = [](FakeResponse &response, idx_t nth) {
    if (nth == 1) {
      response = ExpiredToken();
    }
  };
  CheckEq(t.Scalar(AthenaQueryOf(INSERT_SQL)), "4", "the deferred Count stream recovers from an expired secret");
  const auto after = RotatingKey(t);
  const auto keys = KeysOf(t, "/result-stream");
  Check(before != after && keys.size() == 2 && keys[0] == before && keys[1] == after,
        "the Count stream retries once with the refreshed key");
  Check(athena.Submissions().size() == 1, "refresh never resubmits the write");
}

FED_TEST(AthenaAttachProfileNameIsRefusedWithTheSecretRoute) {
  FedTestDB t;
  MockAthena athena(t);
  for (string option : {"ProfileName 'analytics'", "AwsProfile 'analytics'"}) {
    auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, " + option + ")");
    Check(
        Contains(error, "reads no AWS profile") &&
            Contains(error,
                     "LOAD aws; CREATE SECRET aws_identity (TYPE aws, PROVIDER credential_chain, PROFILE "
                     "'analytics', REFRESH 'auto');"),
        "a profile option is refused, and the error offers the aws extension's secret route: " + option + ": " + error);
  }
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena, ProfileName '')");
  Check(Contains(error, "option ProfileName \'\' is not supported") && Contains(error, "PROFILE '<name>'"),
        "an empty profile name is refused with the placeholder in the recipe: " + error);
  Check(t.http->Requests().empty(), "nothing was sent");
}

FED_TEST(AthenaAttachWithOnlyEnvironmentKeysIsRefused) {
  FedTestDB t(NoDefaultSecret());
  MockAthena athena(t);
  ScopedEnv key("AWS_ACCESS_KEY_ID", "ENVKEY");
  ScopedEnv secret("AWS_SECRET_ACCESS_KEY", "envsecret");
  auto error = t.QueryError("ATTACH 'athena://us-east-1' AS ath (TYPE athena)");
  Check(Contains(error, "no AWS credentials are available") && Contains(error, "LOAD aws;") &&
            !Contains(error, "export AWS_ACCESS_KEY_ID") && !Contains(error, "ENVKEY"),
        "exported keys never sign; the refusal points at the secret routes: " + error);
  Check(t.http->Requests().empty(), "nothing was sent");
}
