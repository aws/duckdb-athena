// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <algorithm>
#include <atomic>
#include <chrono>
#include <iterator>
#include <new>
#include <sstream>
#include <thread>

#include "aws/json_document.hpp"
#include "aws/s3_object.hpp"
#include "duckdb/common/error_data.hpp"
#include "duckdb/common/exception/conversion_exception.hpp"
#include "duckdb/common/random_engine.hpp"
#include "engine/catalog.hpp"
#include "mock_athena.hpp"
#include "settings/attach_options.hpp"
#include "settings/settings.hpp"
#include "sidecar_bytes.hpp"
#include "source/csv_parser.hpp"
#include "source/profile.hpp"
#include "source/query_results_page.hpp"
#include "source/result_source.hpp"
#include "source/row_cells.hpp"
#include "source/row_scan.hpp"
#include "source/s3_metadata.hpp"
#include "transport/chunk_queue.hpp"
#include "transport/http_stream.hpp"

using namespace fedtest;
using duckdb::AthenaCsvColumn;
using std::string;
using std::vector;

namespace {

const char SYNTHETIC_RESULT_CSV[] =
    "\"id\",\"name\",\"d\",\"dt\",\"ts\",\"b\"\n"
    "\"row-a\",\"alpha\",\"1.5\",\"2026-01-01\",\"2026-01-01 12:00:00\",\"true\"\n"
    "\"row-b\",\"beta\",\"-2.25\",\"2026-01-02\",\"2026-01-02 13:14:15\",\"false\"\n";

const uint64_t UNBOUNDED_VARCHAR_PRECISION = 2147483647;

const string SYNTHETIC_RESULT_METADATA_SIDECAR = Sidecar(
    "qid-1", "",
    {SidecarColumn("id", "varchar", UNBOUNDED_VARCHAR_PRECISION, 0),
     SidecarColumn("name", "varchar", UNBOUNDED_VARCHAR_PRECISION, 0), SidecarColumn("d", "double", 17, 0),
     SidecarColumn("dt", "date", 0, 0), SidecarColumn("ts", "timestamp", 3, 0), SidecarColumn("b", "boolean", 0, 0)});

const string SYNTHETIC_RESULT_METADATA_SIDECAR_WITH_LEADING_SCALARS =
    Sidecar("qid-2", BytesField('\x12', "") + VarintField('\x18', 0),
            {SidecarColumn("three", "integer", 10, 0), SidecarColumn("label", "varchar", 8, 0)});

const char NO_COLUMN_RESULTS[] =
    "{\"ResultSet\":{\"Rows\":[],\"ResultSetMetadata\":{\"ColumnInfo\":[]}},\"UpdateCount\":0}";
const char FIPS_ATHENA[] = "https://athena-fips.us-east-1.amazonaws.com";
const char VPC_ATHENA[] = "https://vpce-0123456789abcdef0.athena.us-east-1.vpce.amazonaws.com";
const char FIPS_S3[] = "https://s3-fips.us-east-1.amazonaws.com/results-bucket/prefix/";
const char STANDARD_S3[] = "https://s3.us-east-1.amazonaws.com/results-bucket/prefix/";
const char BLOCKS_OBJECT[] = "\"a\",\"b\"\r\n\"x\r\ny\",\"p\"\"q\"\r\n\"l\nm\",\r\n\"last\",\"z\"\r\n";

string Quoted(const string &sql) {
  string out = "'";
  for (char c : sql) {
    if (c == '\'') {
      out.push_back('\'');
    }
    out.push_back(c);
  }
  return out + "'";
}

string PreparedError(FedTestDB &t, const string &sql) {
  auto prepared = t.con.Query("PREPARE switched AS " + sql);
  if (prepared->HasError()) {
    return "PREPARE: " + prepared->GetError();
  }
  const auto error = "EXECUTE: " + t.QueryError("EXECUTE switched");
  t.Query("DEALLOCATE switched");
  return error;
}

struct DuckDbBucketFixture {
  explicit DuckDbBucketFixture(const string &path = "athena://us-east-1", const string &options = "") : athena(t) {
    WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, false);
    AddOrders(athena);
    FastPolling(t);
    AttachAthena(t, options, path);
  }
  FedTestDB t;
  MockAthena athena;
};

struct EndpointFixture {
  explicit EndpointFixture(const string &endpoint) : athena(t) {
    WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, false);
    AddOrders(athena);
    FastPolling(t);
    t.Query("SET athena_endpoint = '" + endpoint + "'");
    AttachAthena(t);
  }
  FedTestDB t;
  MockAthena athena;
};

void TypeTheNextFromTheSidecar(MockAthena &athena, const string &sidecar = SYNTHETIC_RESULT_METADATA_SIDECAR) {
  athena.csv_body = SYNTHETIC_RESULT_CSV;
  athena.override_op["GetQueryResults"] =
      FakeResponse::Error(500, "InternalServerException", "An internal server error occurred");
  for (size_t offset : {1, 2}) {
    athena.s3_objects["/results-bucket/prefix/qid-" + std::to_string(athena.Submissions().size() + offset) +
                      ".csv.metadata"] = sidecar;
  }
}

bool EveryS3GetStartsWith(MockAthena &athena, const string &prefix) {
  const auto gets = athena.S3Gets();
  if (gets.empty()) {
    return false;
  }
  for (const auto &url : gets) {
    if (url.rfind(prefix, 0) != 0) {
      return false;
    }
  }
  return true;
}

duckdb::FederationAthenaConfig StreamConfig() {
  duckdb::FederationAthenaConfig config;
  config.region = "us-east-1";
  config.credentials = duckdb::make_shared_ptr<duckdb::FederationCredentialProvider>(config.region, "");
  config.athena_endpoint = "https://athena.us-east-1.amazonaws.com";
  return config;
}

string ReadAll(duckdb::FederationS3ObjectStream &stream) {
  std::istream input(&stream);
  return string(std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>());
}

string WideCsv(duckdb::idx_t rows) {
  string csv = "\"x\",\"s\",\"d\"\n";
  for (duckdb::idx_t x = 1; x <= rows; x++) {
    csv += "\"" + std::to_string(x) + "\",\"" + std::to_string(x * 7) + "\",\"1.5\"\n";
  }
  return csv;
}

const char INSERT_TEXT[] = "INSERT INTO sales.orders VALUES (4, 'Initech', 40.00, DATE '2026-01-04')";

const duckdb::vector<MockColumnInfo> SELECT_COLUMNS = {{"id", "bigint", 19, 0},
                                                       {"name", "varchar", UNBOUNDED_VARCHAR_PRECISION, 0}};

const string V3_SELECT_WITHOUT_ROWS_RESULTS = MockAthena::QueryResultsJson(0, SELECT_COLUMNS, {});

const string SELECT_HEADER_ONLY_RESULTS = MockAthena::QueryResultsJson(0, SELECT_COLUMNS, {{"id", "name"}});

const string S3_GET = ": GetObject answered HTTP ";

const string S3_MOCK_REQUEST = ", request id mock-s3-request";

const string S3_DENIED_SIGNER = ". The request was signed with DuckDB secret 'fedtest_identity'.";

const string S3_DENIED = S3_GET + "403: AccessDenied: mock: AccessDenied" + S3_MOCK_REQUEST;

const string S3_DISABLED = S3_GET + "403: AllAccessDisabled: mock: AllAccessDisabled" + S3_MOCK_REQUEST;

void DisableS3Access(MockAthena &athena) {
  athena.shape_s3 = [](FakeResponse &response, const RecordedRequest &, duckdb::idx_t) {
    response = MockAthena::S3Error(403, "AllAccessDisabled");
  };
}

void CheckCountRow(duckdb::QueryResult &result, const string &value, const string &what) {
  auto chunk = result.Fetch();
  Check(result.GetNames().size() == 1 && result.GetNames()[0].GetIdentifierName() == "Count" &&
            result.GetTypes()[0] == duckdb::LogicalType::BIGINT && chunk && chunk->size() == 1 &&
            chunk->GetValue(0, 0).ToString() == value && !result.Fetch(),
        what);
}

struct BucketWriteFixture : DuckDbBucketFixture {
  BucketWriteFixture() {
    athena.accept_writes = true;
    athena.s3_status = 404;
  }
};

const FakeResponse SERVER_ERROR =
    FakeResponse::Error(500, "InternalServerException", "An internal server error occurred");

const FakeResponse RESULT_NOT_FOUND =
    FakeResponse::Json("{\"AthenaErrorCode\":\"RESULT_NOT_FOUND\",\"Message\":\"Could not find results\"}", 400);

template <class Fixture>
void InterruptOn(Fixture &f, const string &operation) {
  f.athena.on_rpc = [&f, operation](const string &op, const RecordedRequest &) {
    if (op == operation) {
      f.t.con.Interrupt();
    }
  };
}

vector<AthenaCsvColumn> Parse(const string &text, duckdb::idx_t width, bool &ok) {
  std::istringstream input(text);
  string line;
  std::getline(input, line);
  vector<AthenaCsvColumn> columns(width);
  ok = duckdb::AthenaParseCsvLine(input, line, columns);
  return columns;
}

string ColumnNames(FedTestDB &t, const string &sql) {
  auto result = t.Query(sql);
  vector<string> names;
  for (const auto &name : result->GetNames()) {
    names.push_back(name.GetIdentifierName());
  }
  return Joined(names);
}

}

FED_TEST(CsvParserFieldRules) {
  std::istringstream input("\"hex\",\"empty\",\"null\"\n\"00 ff\",\"\",\n");
  string line;
  std::getline(input, line);
  vector<AthenaCsvColumn> columns(3);
  Check(duckdb::AthenaParseCsvLine(input, line, columns), "the header line parses");
  CheckEq(columns[0].column, "hex", "first header field");
  CheckEq(columns[2].column, "null", "last header field");
  std::getline(input, line);
  Check(duckdb::AthenaParseCsvLine(input, line, columns), "the data line parses");
  CheckEq(columns[0].column, "00 ff", "hexadecimal bytes remain text during CSV parsing");
  Check(columns[1].is_data_set && columns[1].column.empty(), "a quoted empty field is an empty string, not NULL");
  Check(!columns[2].is_data_set && columns[2].column.empty(), "a bare empty field is NULL");

  bool ok = false;
  auto parsed = Parse("\"a\",\"line\nbreak\",\"c\"\n", 3, ok);
  Check(ok, "a quoted field spanning lines parses by pulling the next line");
  CheckEq(parsed[1].column, "line\nbreak", "the embedded newline is kept");
  CheckEq(parsed[2].column, "c", "the field after the break is read");

  parsed = Parse("\"\"\"\",\"a,\"\"b\"\",c\"\n", 2, ok);
  Check(ok, "doubled quotes parse");
  CheckEq(parsed[0].column, "\"", "a doubled quote is one quote");
  CheckEq(parsed[1].column, "a,\"b\",c", "delimiters and quotes inside a quoted field are data");
}

FED_TEST(CsvParserCarriageReturnRules) {
  bool ok = false;
  auto parsed = Parse("\"a\",\"x\r\ny\r\nz\"\r\n\"c\",\"d\"\r\n", 2, ok);
  Check(ok && parsed[1].column == "x\r\ny\r\nz",
        "a carriage return inside a quoted field that spans three physical lines is data, kept with its line feed");
  parsed = Parse("\"a\",\"b\"\r\n\"c\",\"d\"\r\n", 2, ok);
  Check(ok && parsed[1].column == "b", "the carriage return of a CRLF record terminator is not part of the last field");
  parsed = Parse("\"a\",\r\n", 2, ok);
  Check(ok && !parsed[1].is_data_set, "a bare NULL cell before a CRLF terminator stays NULL");
  vector<AthenaCsvColumn> two(2);
  Check(duckdb::AthenaParseTabDelimitedLine("k\tv\r", two) && two[1].column == "v",
        "a plain-text CRLF record keeps no carriage return in its last field");
}

FED_TEST(CsvParserRefusesLinesThatDoNotFillTheColumns) {
  bool ok = false;
  auto parsed = Parse(",,\n", 3, ok);
  Check(ok && !parsed[0].is_data_set && !parsed[1].is_data_set && !parsed[2].is_data_set,
        "a line of bare empties is a row of NULLs");

  Parse("\"a\",\"b\",\"c\"\n", 2, ok);
  Check(!ok, "more fields than columns is refused");
  Parse("\"a\"\n", 2, ok);
  Check(!ok,
        "fewer fields than columns is refused rather than leaving the trailing columns as the previous row left them");
  Parse("plain,\"b\"\n", 2, ok);
  Check(!ok, "an unquoted non-empty field is not the shape Athena writes");
  Parse("\"a\"x,\"b\"\n", 2, ok);
  Check(!ok, "a byte between a closing quote and the delimiter is refused, not dropped");
  Parse("\"unterminated\n", 1, ok);
  Check(!ok, "a quote left open at the end of the input is refused");
  parsed = Parse("\n", 1, ok);
  Check(ok && !parsed[0].is_data_set, "an empty line of a one-column result is its NULL row, as Athena writes NULL");
  Parse("x", 0, ok);
  Check(!ok, "a line cannot fill zero columns");
}

FED_TEST(CsvParserTabDelimitedRules) {
  vector<AthenaCsvColumn> tabbed(3);
  Check(duckdb::AthenaParseTabDelimitedLine("k\tv\tw", tabbed), "a tab-delimited line parses");
  CheckEq(tabbed[0].column + "|" + tabbed[1].column + "|" + tabbed[2].column, "k|v|w", "three tab fields");
  Check(tabbed[2].is_data_set, "tab fields are never NULL");
  Check(!duckdb::AthenaParseTabDelimitedLine("", tabbed), "an empty line is not a tab-delimited row of three columns");
  vector<AthenaCsvColumn> one(1);
  Check(duckdb::AthenaParseTabDelimitedLine("", one) && one[0].is_data_set && one[0].column.empty(),
        "an empty line of a one-column plain-text result is an empty row");
  Check(!duckdb::AthenaParseTabDelimitedLine("k\tv", tabbed), "too few tab fields is refused");
  Check(!duckdb::AthenaParseTabDelimitedLine("k\tv\tw\tx", tabbed), "too many tab fields is refused");
  vector<AthenaCsvColumn> none;
  CheckThrows([&] { duckdb::AthenaParseTabDelimitedLine("k", none); }, "no columns", "no columns to fill is refused");
}

FED_TEST(MetadataSidecarParser) {
  auto columns = duckdb::FederationParseAthenaMetadataSidecar(SYNTHETIC_RESULT_METADATA_SIDECAR);
  CheckEq(std::to_string(columns.size()), "6", "the six-column sidecar parses");
  CheckEq(columns[0].name + ":" + columns[0].athena_type, "id:varchar", "first column");
  CheckEq(Varint(UNBOUNDED_VARCHAR_PRECISION), string("\xff\xff\xff\xff\x07", 5),
          "the unbounded varchar precision is the five-byte varint ff ff ff ff 07");
  Check(columns[0].precision == 2147483647, "varchar precision is the engine's unbounded marker");
  CheckEq(columns[2].name + ":" + columns[2].athena_type, "d:double", "third column");
  Check(columns[2].precision == 17 && columns[2].scale == 0, "double precision 17");
  CheckEq(columns[3].athena_type, "date", "fourth column type");
  CheckEq(columns[4].athena_type, "timestamp", "fifth column type");
  Check(columns[4].precision == 3, "timestamp precision 3");
  CheckEq(columns[5].name + ":" + columns[5].athena_type, "b:boolean", "sixth column");
  CheckThrows([&] { duckdb::FederationParseAthenaMetadataSidecar(string("\x0a\x02q", 3)); }, "ends inside a field",
              "a truncated sidecar is refused");
  auto scalars = duckdb::FederationParseAthenaMetadataSidecar(SYNTHETIC_RESULT_METADATA_SIDECAR_WITH_LEADING_SCALARS);
  CheckEq(std::to_string(scalars.size()), "2", "the layout with two scalar fields before the columns parses");
  CheckEq(scalars[0].name + ":" + scalars[0].athena_type + ":" + std::to_string(scalars[0].precision),
          "three:integer:10", "its first column");
  CheckEq(scalars[1].name + ":" + scalars[1].athena_type + ":" + std::to_string(scalars[1].precision),
          "label:varchar:8", "its second column");
}

FED_TEST(MetadataSidecarParserSkipsFieldsItDoesNotRead) {
  CheckThrows(
      [&] {
        duckdb::FederationParseAthenaMetadataSidecar(
            string("\x0a\x01q\x13\x02"
                   "ab",
                   7));
      },
      "cannot be skipped", "a top-level field whose wire type cannot be skipped is refused");
  const string fixed_fields(
      "\x0a\x01q\x15\x01\x02\x03\x04\x19\x01\x02\x03\x04\x05\x06\x07\x08\x22\x0c\x22\x01"
      "a\x32\x07varchar",
      31);
  auto skipped = duckdb::FederationParseAthenaMetadataSidecar(fixed_fields);
  CheckEq(
      std::to_string(skipped.size()) + ":" + (skipped.empty() ? "" : skipped[0].name + ":" + skipped[0].athena_type),
      "1:a:varchar", "fixed32 and fixed64 top-level fields are skipped by their size");
  const string long_name(130, 'n');
  const string long_inner = "\x22" + string("\x82\x01", 2) + long_name + "\x32\x07varchar";
  const string long_sidecar = "\x22" + string("\x8e\x01", 2) + long_inner;
  auto described = duckdb::FederationParseAthenaMetadataSidecar(long_sidecar);
  Check(described.size() == 1 && described[0].name == long_name && described[0].athena_type == "varchar",
        "a column name of 130 bytes, whose length the sidecar spells as a two-byte varint, parses whole");
  auto future =
      duckdb::FederationParseAthenaMetadataSidecar(string("\x22\x11\x58\x01\x22\x01"
                                                          "a"
                                                          "\x32\x07varchar\x62\x01z",
                                                          19));
  Check(future.size() == 1 && future[0].name == "a" && future[0].athena_type == "varchar",
        "column fields this reader does not know are skipped by their wire type, as top-level ones are");
  CheckThrows([&] { duckdb::FederationParseAthenaMetadataSidecar(string("\x0a\x01q\x22\x02\x7b\x00", 7)); },
              "cannot be skipped", "a column field whose wire type cannot be skipped is refused");
}

FED_TEST(MetadataSidecarParserVarintRules) {
  auto wide =
      duckdb::FederationParseAthenaMetadataSidecar(string("\x22\x12\x48\x80\x01\x50\x80\x01\x22\x01"
                                                          "a"
                                                          "\x32\x07varchar",
                                                          20));
  Check(wide.size() == 1 && wide[0].name == "a" && wide[0].athena_type == "varchar",
        "the nullable and case-sensitivity fields are varints, so two-byte values do not shift the fields after them");
  auto high =
      duckdb::FederationParseAthenaMetadataSidecar(string("\x80\x01\x05\x22\x0f\x80\x01\x05\x22\x01"
                                                          "a"
                                                          "\x32\x07varchar",
                                                          20));
  Check(high.size() == 1 && high[0].name == "a" && high[0].athena_type == "varchar",
        "a field numbered 16 or higher carries a two-byte tag, skipped whole at the top level and inside a column");
  auto padded =
      duckdb::FederationParseAthenaMetadataSidecar(string("\x22\x0f\x38\x80\x00\x22\x01"
                                                          "a"
                                                          "\x32\x07varchar",
                                                          17));
  Check(padded.size() == 1 && padded[0].precision == 0,
        "a varint spelled with a redundant continuation byte decodes to its value, not to a garbage high bit");
  CheckThrows(
      [&] {
        duckdb::FederationParseAthenaMetadataSidecar(string("\x08\x80\x80\x80\x80\x80\x80\x80\x80\x80\x80\x80", 12));
      },
      "does not terminate", "a varint longer than ten bytes is refused instead of read short");
}

FED_TEST(ResultHeaderRowRule) {
  duckdb::FederationAthenaExecution execution;
  execution.output_location = "s3://b/p/q.csv";
  Check(duckdb::FederationAthenaResultHasHeaderRow(execution), "a .csv result file carries a header row");
  execution.output_location = "s3://b/p/q.txt";
  Check(!duckdb::FederationAthenaResultHasHeaderRow(execution), "a .txt result file carries none");
  execution.output_location.clear();
  execution.statement_type = "DML";
  execution.substatement_type = "SELECT";
  Check(duckdb::FederationAthenaResultHasHeaderRow(execution), "a DML result carries a header row");
  execution.statement_type = "UTILITY";
  Check(!duckdb::FederationAthenaResultHasHeaderRow(execution), "a UTILITY result carries none");
  execution.statement_type = "DDL";
  Check(!duckdb::FederationAthenaResultHasHeaderRow(execution), "a DDL result carries none");
  execution.statement_type = "DML";
  execution.substatement_type = "EXPLAIN";
  Check(duckdb::FederationAthenaResultHasHeaderRow(execution), "an EXPLAIN result carries one");
  execution.output_location = "s3://b/p/q.txt";
  Check(duckdb::FederationAthenaResultHasHeaderRow(execution),
        "a .txt EXPLAIN result carries its Query Plan header row, the one .txt shape that does");
  execution.output_location.clear();
  execution.substatement_type = "SHOW_TABLES";
  execution.statement_type = "UTILITY";
  execution.effective_engine_version = "DuckDB";
  Check(duckdb::FederationAthenaResultHasHeaderRow(execution),
        "a DuckDB result on managed storage carries a header row whatever the statement type, as GetQueryResults "
        "serves it");
  execution.effective_engine_version = "Athena engine version 3";
  Check(!duckdb::FederationAthenaResultHasHeaderRow(execution), "where engine version 3's utility result carries none");
}

FED_TEST(S3LocationParsing) {
  duckdb::FederationS3Location location;
  Check(duckdb::FederationParseS3Location("s3://bucket/prefix/qid.csv", location), "an s3 location parses");
  CheckEq(location.bucket + "|" + location.key, "bucket|prefix/qid.csv", "bucket and key split at the first slash");
  Check(!duckdb::FederationParseS3Location("https://bucket/key", location), "a non-s3 scheme is not a location");
  Check(!duckdb::FederationParseS3Location("s3://bucket", location), "a bucket with no key is not a location");
  Check(!duckdb::FederationParseS3Location("s3://bucket/", location), "a bucket with an empty key is not a location");
  Check(!duckdb::FederationParseS3Location("", location), "an empty location is not a location");
}

FED_TEST(CsvRouteCarriesTheAttachDatabase) {
  DuckDbBucketFixture f("athena://us-east-1", "Database 'sales'");
  f.t.Query("CALL enable_logging('athena')");
  CheckEq(f.t.Scalar("SELECT count(*) FROM athena_query('ath', 'SELECT * FROM orders')"), "3",
          "an unqualified name resolves through the ATTACH Database on the CSV result route");
  Check(f.athena.StreamGets().empty() && f.athena.S3Gets().size() == 1, "the rows came from the S3 result file");
  auto bodies = f.athena.Bodies("StartQueryExecution");
  Check(!bodies.empty() && MockAthena::NestedField(bodies[0], "QueryExecutionContext", "Database") == "sales",
        "the CSV route's submission carries the Database: " + (bodies.empty() ? string() : bodies[0]));
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders WHERE id = 1"), "1", "a table read on the CSV route");
  CheckEq(f.t.Scalar("SELECT count(*) FROM duckdb_logs WHERE message LIKE "
                     "'Athena query: % as csv to %[AwsDataCatalog.sales], % SQL bytes'"),
          f.t.Scalar("SELECT count(*) FROM duckdb_logs WHERE message LIKE 'Athena query: % as csv%'"),
          "every CSV-route log line names the catalog and database it was submitted under");
  Check(f.t.Scalar("SELECT count(*) FROM duckdb_logs WHERE message LIKE 'Athena query: % as csv%'") != "0",
        "and the route logged at all");
}

FED_TEST(CsvResultObjectIsReadFromThePartitionsS3Host) {
  DuckDbBucketFixture f("athena://cn-north-1");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "a China-partition catalog reads its CSV result");
  const auto gets = f.athena.S3Gets();
  Check(gets.size() == 1 && Contains(gets[0], "https://s3.cn-north-1.amazonaws.com.cn/results-bucket/prefix/"),
        "the result object is fetched from the partition's S3 host: " + (gets.empty() ? string() : gets[0]));
}

namespace {

const duckdb::idx_t RETRY_ATTEMPTS = duckdb::FEDERATION_S3_READ_ATTEMPTS;
const string ATTEMPTS_TEXT = std::to_string(RETRY_ATTEMPTS);
const uint64_t JITTER_SEED = 20261028;

const string OVERSTATED_BYTES = std::to_string(1 << 20);

const string SIX_COLUMNS =
    "SELECT 'x' AS id, 'y' AS name, 1.5::DOUBLE AS d, DATE '2026-01-01' AS dt, TIMESTAMP '2026-01-01 12:00:00' AS "
    "ts, true AS b";

void EnableAthenaLog(FedTestDB &t) { t.Query("CALL enable_logging('athena')"); }

const string FETCH_SETTING = duckdb::FederationSettingName::FETCH_SIZE;

void FetchSize(FedTestDB &t, duckdb::idx_t rows) { t.Query("SET " + FETCH_SETTING + " = " + std::to_string(rows)); }

string FirstBlockRange(duckdb::idx_t block) { return "bytes=0-" + std::to_string(block - 1); }

string FixedWidthCsv(duckdb::idx_t rows, duckdb::idx_t width) {
  const string prefix = "\"1\",\"";
  const string suffix = "\",\"1.5\"\n";
  const string record = prefix + string(width - prefix.size() - suffix.size(), 'a') + suffix;
  string csv = "\"x\",\"s\",\"d\"\n";
  csv.reserve(csv.size() + rows * width);
  for (duckdb::idx_t row = 0; row < rows; row++) {
    csv += record;
  }
  return csv;
}

const string COUNT_FIXED_CSV = "SELECT count(*) FROM athena_query('ath', 'SELECT 1 AS x, '''' AS s, 1.5 AS d')";

}

FED_TEST(CsvS3FailuresAreReportedNotWorkedAround) {
  DuckDbBucketFixture f;
  f.athena.s3_status = 404;
  auto error = f.t.QueryError(COUNT_ORDERS);
  Check(
      Contains(error, S3_GET + "404: NoSuchKey: mock: NoSuchKey" + S3_MOCK_REQUEST) && !Contains(error, "signed with"),
      "a missing object fails the statement naming the answer, without a signer: " + error);
  f.athena.s3_status = 301;
  error = f.t.QueryError(COUNT_ORDERS);
  Check(Contains(error, S3_GET + "301: PermanentRedirect: mock: PermanentRedirect") && !Contains(error, "attempts"),
        "a bucket homed in another region, which S3 answers with a redirect, is reported at once: " + error);
  f.athena.s3_status = 500;
  error = f.t.QueryError(COUNT_ORDERS);
  Check(Contains(error, "after " + ATTEMPTS_TEXT + " attempts, last failure" + S3_GET +
                            "500: InternalError: mock: InternalError" + S3_MOCK_REQUEST),
        "a server failure is retried and then reported with its type, message and request id: " + error);
  f.athena.s3_status = 200;
  f.athena.content_length = "omit";
  error = f.t.QueryError(COUNT_ORDERS);
  Check(
      Contains(error, "after " + ATTEMPTS_TEXT + " attempts") && Contains(error, "declared no readable Content-Length"),
      "an object without a confirmable size is retried and then refused: " + error);
  f.athena.content_length.clear();
  f.athena.s3_request_error = "connection reset by peer";
  error = f.t.QueryError(COUNT_ORDERS);
  Check(Contains(error, "cannot read the result object s3://results-bucket/prefix/qid-5.csv after " + ATTEMPTS_TEXT +
                            " attempts, last failure: s3:GetObject to https://s3.us-east-1.amazonaws.com did not "
                            "answer: connection reset by peer") &&
            !Contains(error, "signed with"),
        "an S3 GET that never answers is retried and reported with the transport's error and no signer: " + error);
  f.athena.s3_request_error.clear();
  Check(f.athena.S3Gets().size() == 2 + 3 * RETRY_ATTEMPTS && f.athena.StreamGets().empty(),
        "one attempt each for the missing and redirected object, " + ATTEMPTS_TEXT +
            " for each retried failure, and none to either result stream");
}

FED_TEST(CsvS3SignatureRefusalIsNotAFallback) {
  DuckDbBucketFixture f;
  f.athena.shape_s3 = [](FakeResponse &response, const RecordedRequest &, duckdb::idx_t) {
    response = MockAthena::S3Error(403, "SignatureDoesNotMatch");
  };
  const auto error = f.t.QueryError(COUNT_ORDERS);
  Check(Contains(error, "GetObject answered HTTP 403") && Contains(error, "SignatureDoesNotMatch") &&
            !Contains(error, "attempts"),
        "a 403 whose code is not AccessDenied is reported at once with S3's answer: " + error);
  Check(f.athena.S3Gets().size() == 1 && f.athena.StreamGets().empty(),
        "one attempt, and none to either result stream: only an AccessDenied on the result object falls back to "
        "GetQueryResults");
}

FED_TEST(CsvS3TransientFailureIsRetriedOnEveryPathIntoTheRead) {
  DuckDbBucketFixture f;
  EnableAthenaLog(f.t);
  f.athena.shape_s3 = [](FakeResponse &response, const RecordedRequest &, duckdb::idx_t nth) {
    if (nth % 2 == 1) {
      response = MockAthena::S3Error(503, "SlowDown");
    }
  };
  CheckEq(f.t.Scalar(COUNT_ORDERS), "3", "a pushed fragment: a 503 on the first GET is retried and the next read");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "a whole-table scan: the same");
  f.t.Query("PREPARE p AS SELECT count(*) FROM athena_query('ath', 'SELECT id FROM sales.orders')");
  CheckEq(f.t.Scalar("EXECUTE p"), "3", "a prepared statement: the same on its first EXECUTE");
  CheckEq(f.t.Scalar("EXECUTE p"), "3", "and on its second EXECUTE, with a fresh attempt count");
  Check(f.athena.S3Gets().size() == 8, "each of the four statements made exactly two attempts");
  const auto lines = RetryLogLines(f.t);
  Check(lines.size() == 4, "one retry line per statement: " + Joined(lines));
  for (const auto &line : lines) {
    Check(Contains(line, "cannot read the result object") && Contains(line, ", attempt 1 of " + ATTEMPTS_TEXT) &&
              Contains(line, "returned HTTP status 503") && !Contains(line, "SlowDown") &&
              Contains(line, "retrying in"),
          "the failed attempt is logged with its ordinal, status and delay, without service text: " + line);
  }
  duckdb::idx_t gets = 0;
  duckdb::idx_t rpcs = 0;
  for (const auto &request : f.t.http->Requests()) {
    if (request.type == duckdb::RequestType::GET_REQUEST) {
      gets++;
      Check(request.transport_retries == 0, "the S3 GET asks DuckDB for zero transport retries: the policy owns them");
    } else {
      rpcs++;
      Check(request.transport_retries == 0,
            "an Athena RPC asks DuckDB for zero transport retries: the policy owns them");
    }
  }
  Check(gets == 8 && rpcs > 0, "both request kinds were seen");
}

FED_TEST(CsvS3PersistentFailureFailsNamingTheAttempts) {
  DuckDbBucketFixture f;
  f.athena.s3_status = 503;
  const auto error = f.t.QueryError(COUNT_ORDERS);
  Check(Contains(error, "after " + ATTEMPTS_TEXT + " attempts") &&
            Contains(error, "last failure: GetObject answered HTTP 503") && Contains(error, "SlowDown"),
        "persistent 503s fail the statement naming the attempts and the last S3 answer: " + error);
  Check(f.athena.S3Gets().size() == RETRY_ATTEMPTS, "the policy's attempts and no more");
}

FED_TEST(CsvS3ReadSucceedsOnTheLastAttempt) {
  DuckDbBucketFixture f;
  f.athena.shape_s3 = [](FakeResponse &response, const RecordedRequest &, duckdb::idx_t nth) {
    if (nth < RETRY_ATTEMPTS) {
      response = MockAthena::S3Error(503, "SlowDown");
    }
  };
  CheckEq(f.t.Scalar(COUNT_ORDERS), "3", "a 503 on every attempt but the last still reads the result");
  Check(f.athena.S3Gets().size() == RETRY_ATTEMPTS, "exactly the policy's attempts were made");
  const auto ranges = f.athena.S3Ranges();
  Check(ranges.size() == RETRY_ATTEMPTS && std::equal(ranges.begin() + 1, ranges.end(), ranges.begin()),
        "every attempt asked the same range: " + Joined(ranges));
}

FED_TEST(CsvS3DeniedMissingOrRefusedRequestIsNotRetried) {
  DuckDbBucketFixture f;
  EnableAthenaLog(f.t);
  const vector<std::pair<int, string>> answers = {
      {400, "InvalidRequest"}, {401, "Unauthorized"}, {403, "SignatureDoesNotMatch"}, {404, "NoSuchKey"}};
  for (const auto &answer : answers) {
    const auto before = f.athena.S3Gets().size();
    f.athena.shape_s3 = [&](FakeResponse &response, const RecordedRequest &, duckdb::idx_t) {
      response = MockAthena::S3Error(answer.first, answer.second);
    };
    const auto error = f.t.QueryError(COUNT_ORDERS);
    Check(Contains(error, "GetObject answered HTTP " + std::to_string(answer.first)) &&
              Contains(error, answer.second) && !Contains(error, "attempts"),
          "HTTP " + std::to_string(answer.first) + " fails at once with the S3 answer: " + error);
    Check(f.athena.S3Gets().size() == before + 1, "HTTP " + std::to_string(answer.first) + " made exactly one attempt");
  }
  Check(RetryLogLines(f.t).empty(), "no retry was logged");
}

FED_TEST(CsvS3RequestTimeoutIsRetriedDespiteItsStatus) {
  DuckDbBucketFixture f;
  EnableAthenaLog(f.t);
  f.athena.shape_s3 = [](FakeResponse &response, const RecordedRequest &, duckdb::idx_t nth) {
    if (nth == 1) {
      response = MockAthena::S3Error(400, "RequestTimeout");
    }
  };
  CheckEq(f.t.Scalar(COUNT_ORDERS), "3", "S3's socket timeout, an HTTP 400 with the RequestTimeout code, is retried");
  const auto lines = RetryLogLines(f.t);
  Check(f.athena.S3Gets().size() == 2 && lines.size() == 1 && Contains(lines[0], "returned HTTP status 400") &&
            !Contains(lines[0], "RequestTimeout"),
        "the retried 400 is named without service text in the retry line: " + Joined(lines));
}

FED_TEST(CsvS3TruncatedBodyIsRetriedAndNamedWhenItPersists) {
  DuckDbBucketFixture f;
  EnableAthenaLog(f.t);
  f.athena.content_length = OVERSTATED_BYTES;
  f.athena.shape_s3 = [&](FakeResponse &, const RecordedRequest &, duckdb::idx_t) { f.athena.content_length.clear(); };
  CheckEq(f.t.Scalar("SELECT count(*) FROM athena_query('ath', 'SELECT id FROM sales.orders')"), "3",
          "a body shorter than its Content-Length is retried and the complete answer is read");
  Check(f.athena.S3Gets().size() == 2, "exactly two attempts were made");
  const auto lines = RetryLogLines(f.t);
  Check(lines.size() == 1 && Contains(lines[0], "cannot read the result object") &&
            Contains(lines[0], "returned HTTP status 206") && Contains(lines[0], ", attempt 1 of " + ATTEMPTS_TEXT),
        "the premature end logs the object, status and retry ordinal: " + Joined(lines));
  f.athena.shape_s3 = nullptr;
  f.athena.content_length = OVERSTATED_BYTES;
  const auto error = f.t.QueryError(COUNT_ORDERS);
  Check(Contains(error, "after " + ATTEMPTS_TEXT + " attempts, last failure: the block at byte 0 delivered") &&
            Contains(error, "against a declared " + OVERSTATED_BYTES) &&
            Contains(error, "truncated result cannot be told from a complete one"),
        "a body that stays short fails naming the attempts and the premature end: " + error);
  Check(f.athena.S3Gets().size() == 2 + RETRY_ATTEMPTS, "the policy's attempts more and no more");
}

FED_TEST(CsvS3RetryPolicyIsThreeAttemptsAndItsDelayIsTheSessionsSeededJitter) {
  Check(RETRY_ATTEMPTS == 3 && duckdb::FEDERATION_RETRY_BASE_MS == 1000 &&
            duckdb::FEDERATION_RETRY_CAP_MS == 2 * duckdb::FEDERATION_RETRY_BASE_MS,
        "the S3 read policy is three attempts, a wait of up to retry x 1000 ms");
  DuckDbBucketFixture f;
  EnableAthenaLog(f.t);
  duckdb::RandomEngine::Get(f.t.Context()).SetSeed(JITTER_SEED);
  duckdb::RandomEngine replica;
  replica.SetSeed(JITTER_SEED);
  f.athena.s3_status = 503;
  const auto started = f.t.clock->Now();
  f.t.QueryError(COUNT_ORDERS);
  const auto waited = std::chrono::duration_cast<std::chrono::milliseconds>(f.t.clock->Now() - started).count();
  const auto lines = RetryLogLines(f.t);
  Check(lines.size() == RETRY_ATTEMPTS - 1, "one retry line per wait: " + Joined(lines));
  long long expected_total = 0;
  for (duckdb::idx_t i = 0; i < lines.size(); i++) {
    const auto ceiling = (i + 1) * duckdb::FEDERATION_RETRY_BASE_MS;
    const auto expected = replica.NextRandomInteger64() % (ceiling + 1);
    expected_total += static_cast<long long>(expected);
    Check(Contains(lines[i], "retrying in " + std::to_string(expected) + " ms"),
          "retry " + std::to_string(i + 1) + " waited the session's seeded draw, at most " + std::to_string(ceiling) +
              " ms: " + lines[i]);
  }
  Check(waited >= expected_total, "the statement took at least the logged delays: " + std::to_string(waited) +
                                      " ms for " + std::to_string(expected_total));
}

FED_TEST(CsvS3RetryWaitsAtLeastTheRetryAfterHeader) {
  DuckDbBucketFixture f;
  EnableAthenaLog(f.t);
  duckdb::RandomEngine::Get(f.t.Context()).SetSeed(JITTER_SEED);
  duckdb::RandomEngine replica;
  replica.SetSeed(JITTER_SEED);
  const auto draw = replica.NextRandomInteger64() % (duckdb::FEDERATION_RETRY_BASE_MS + 1);
  const duckdb::idx_t asked_seconds = 3;
  Check(asked_seconds * 1000 > duckdb::FEDERATION_RETRY_CAP_MS &&
            asked_seconds * 1000 <= duckdb::FEDERATION_RETRY_AFTER_CAP_MS,
        "the asked wait lies above the jitter cap and within the Retry-After cap, so the policy must wait it whole");
  f.athena.shape_s3 = [&](FakeResponse &response, const RecordedRequest &, duckdb::idx_t nth) {
    if (nth == 1) {
      response = MockAthena::S3Error(503, "SlowDown");
      response.headers.emplace_back("Retry-After", std::to_string(asked_seconds));
    }
  };
  CheckEq(f.t.Scalar(COUNT_ORDERS), "3", "a throttled first attempt is retried after the asked wait");
  const auto lines = RetryLogLines(f.t);
  Check(
      lines.size() == 1 &&
          Contains(lines[0], "retrying in " + std::to_string(std::max<uint64_t>(draw, asked_seconds * 1000)) + " ms"),
      "the wait is the longer of the seeded draw and the Retry-After header, beyond the jitter cap: " + Joined(lines));
}

FED_TEST(CsvS3ThrottleIsTallied) {
  DuckDbBucketFixture f;
  f.athena.shape_s3 = [](FakeResponse &response, const RecordedRequest &, duckdb::idx_t nth) {
    if (nth == 1) {
      response = MockAthena::S3Error(429, "SlowDown");
    }
  };
  CheckEq(f.t.Scalar(COUNT_ORDERS), "3", "a throttled first block is retried");
  CheckEq(std::to_string(duckdb::FederationThrottleTally::Count(f.t.Context())), "1",
          "and the S3 throttle is tallied like an Athena one");
}

FED_TEST(CsvS3RetryLineOmitsServiceErrorContent) {
  DuckDbBucketFixture f;
  EnableAthenaLog(f.t);
  const string filler(2 * duckdb::FederationHttpStream::MAX_ERROR_BODY_BYTES, 'x');
  const auto oversized_error = [&](FakeResponse &response) {
    response = MockAthena::S3Error(503, "SlowDown");
    response.body =
        "<Error><Code>SlowDown</Code>\r\n\t<Message>\x01slow</Message>\n<Details>" + filler + "</Details></Error>";
    for (auto &header : response.headers) {
      if (duckdb::StringUtil::CIEquals(header.first, "Content-Length")) {
        header.second = std::to_string(response.body.size());
      }
    }
  };
  f.athena.shape_s3 = [&](FakeResponse &response, const RecordedRequest &, duckdb::idx_t nth) {
    if (nth == 1) {
      oversized_error(response);
    }
  };
  CheckEq(f.t.Scalar(COUNT_ORDERS), "3", "the oversized error body does not change the retry");
  const auto lines = RetryLogLines(f.t);
  const string line = lines.empty() ? string() : lines[0];
  Check(lines.size() == 1 && Contains(line, "returned HTTP status 503") && !Contains(line, "SlowDown") &&
            !Contains(line, "slow") && line.find('\n') == string::npos && line.find('\r') == string::npos &&
            line.find('\t') == string::npos && line.size() < filler.size(),
        "the retry line carries the status without service error content: " + std::to_string(line.size()) + " bytes");
  f.athena.shape_s3 = [&](FakeResponse &response, const RecordedRequest &, duckdb::idx_t) {
    oversized_error(response);
  };
  const auto error = f.t.QueryError(COUNT_ORDERS);
  Check(Contains(error, "after " + ATTEMPTS_TEXT + " attempts, last failure: GetObject answered HTTP 503: SlowDown") &&
            error.find('\r') == string::npos && error.size() < filler.size(),
        "the exhaustion error carries the same bounded, sanitized excerpt: " + std::to_string(error.size()) + " bytes");
}

FED_TEST(CsvS3DeniedAnswerWithRetryAfterWaitsNothing) {
  DuckDbBucketFixture f;
  EnableAthenaLog(f.t);
  f.athena.shape_s3 = [](FakeResponse &response, const RecordedRequest &, duckdb::idx_t) {
    response = MockAthena::S3Error(403, "SignatureDoesNotMatch");
    response.headers.emplace_back("Retry-After", "5");
  };
  const auto started = f.t.clock->Now();
  const auto error = f.t.QueryError(COUNT_ORDERS);
  const auto waited = std::chrono::duration_cast<std::chrono::milliseconds>(f.t.clock->Now() - started).count();
  Check(Contains(error, "GetObject answered HTTP 403") && f.athena.S3Gets().size() == 1 && RetryLogLines(f.t).empty() &&
            waited < 1000,
        "a denied answer fails at once whatever Retry-After it carries: " + std::to_string(waited) + " ms");
}

FED_TEST(CsvS3DeniedEmptyBodyStillNamesTheSigner) {
  DuckDbBucketFixture f;
  f.athena.shape_s3 = [](FakeResponse &response, const RecordedRequest &, duckdb::idx_t) {
    response = MockAthena::S3Error(403, "AccessDenied");
    response.body.clear();
    for (auto &header : response.headers) {
      if (duckdb::StringUtil::CIEquals(header.first, "Content-Length")) {
        header.second = "0";
      }
    }
  };
  const auto error = f.t.QueryError(COUNT_ORDERS);
  Check(Contains(error, ": GetObject answered HTTP 403: no diagnostic body" + S3_DENIED_SIGNER) &&
            f.athena.S3Gets().size() == 1,
        "a denial without a body still names the signer as its own sentence: " + error);
}

FED_TEST(CsvS3RetryLineOmitsAnEmptyBody) {
  DuckDbBucketFixture f;
  EnableAthenaLog(f.t);
  f.athena.shape_s3 = [](FakeResponse &response, const RecordedRequest &, duckdb::idx_t nth) {
    if (nth == 1) {
      response = MockAthena::S3Error(503, "SlowDown");
      response.body = " \r\n ";
      for (auto &header : response.headers) {
        if (duckdb::StringUtil::CIEquals(header.first, "Content-Length")) {
          header.second = std::to_string(response.body.size());
        }
      }
    }
  };
  CheckEq(f.t.Scalar(COUNT_ORDERS), "3", "a 503 without a diagnostic body is retried like any other");
  const auto lines = RetryLogLines(f.t);
  Check(lines.size() == 1 && Contains(lines[0], "returned HTTP status 503, attempt 1 of") &&
            !Contains(lines[0], "diagnostic body") && lines[0].find('\r') == string::npos &&
            lines[0].find('\n') == string::npos,
        "an empty answer body does not change the status-only retry diagnostic: " + Joined(lines));
}

FED_TEST(CsvSidecarRetryWaitStopsAtAnInterrupt) {
  DuckDbBucketFixture f;
  EnableAthenaLog(f.t);
  TypeTheNextFromTheSidecar(f.athena);
  duckdb::RandomEngine::Get(f.t.Context()).SetSeed(JITTER_SEED);
  bool cancel_on_sleep = false;
  f.t.clock->on_sleep = [&](TestClock::Duration) {
    if (cancel_on_sleep) {
      f.t.con.Interrupt();
    }
  };
  f.athena.shape_s3 = [&](FakeResponse &response, const RecordedRequest &request, duckdb::idx_t nth) {
    if (duckdb::StringUtil::EndsWith(request.path, ".metadata")) {
      response = MockAthena::S3Error(503, "SlowDown");
      if (nth == 2) {
        cancel_on_sleep = true;
      }
    }
  };
  const auto error = f.t.QueryError("SELECT name FROM athena_query('ath', " + Quoted(SIX_COLUMNS) + ")");
  Check(Contains(error, "nterrupt") && !Contains(error, "could not be read"),
        "a cancel during the sidecar's wait at bind is the interrupt, not wrapped: " + error);
  const auto gets = f.athena.S3Gets();
  duckdb::idx_t s3_retries = 0;
  for (const auto &line : RetryLogLines(f.t)) {
    s3_retries += Contains(line, "cannot read the result object s3://results-bucket/prefix/qid-1.csv.metadata") ? 1 : 0;
  }
  Check(gets.size() == 2 && Contains(gets[1], ".metadata") && s3_retries == 2,
        "the second wait had begun on the binder thread and no third attempt was made: " + Joined(gets));
}

FED_TEST(CsvS3BlockCountIsBlocksNotAttempts) {
  DuckDbBucketFixture f;
  EnableAthenaLog(f.t);
  f.athena.shape_s3 = [](FakeResponse &response, const RecordedRequest &, duckdb::idx_t nth) {
    if (nth == 1) {
      response = MockAthena::S3Error(503, "SlowDown");
    }
  };
  CheckEq(f.t.Scalar(COUNT_ORDERS), "3", "the retried block is read");
  const auto lines =
      f.t.Rows("SELECT message FROM duckdb_logs WHERE type = 'athena' AND message LIKE '%ranged blocks%'");
  Check(f.athena.S3Gets().size() == 2 && lines.size() == 1 && Contains(lines[0], "in 1 ranged blocks"),
        "two GETs read one block, and the read log counts blocks, not attempts: " + Joined(lines));
}

FED_TEST(CsvS3EmptyObjectAnswerAfterASizedAttemptIsRefused) {
  DuckDbBucketFixture f;
  size_t declared = 0;
  f.athena.shape_s3 = [&](FakeResponse &response, const RecordedRequest &, duckdb::idx_t nth) {
    if (nth == 1) {
      response.body.pop_back();
      declared = response.body.size() + 1;
      response.SetHeader("Content-Length", std::to_string(response.body.size()));
    } else {
      response = MockAthena::S3Error(416, "InvalidRange");
    }
  };
  const auto error = f.t.QueryError(COUNT_ORDERS);
  Check(Contains(error, "truncated or replaced while being read") && !Contains(error, "attempts") &&
            Contains(error, "where " + std::to_string(declared) + " bytes were declared") &&
            f.athena.S3Gets().size() == 2,
        "a 416 InvalidRange at byte 0 after an attempt that declared a size is not the empty object and names that "
        "size: " +
            error);
}

FED_TEST(CsvS3EveryBlockIsRetried) {
  DuckDbBucketFixture f;
  EnableAthenaLog(f.t);
  const string object(BLOCKS_OBJECT);
  f.athena.s3_objects["/results-bucket/prefix/blocks.csv"] = object;
  bool throttled = false;
  f.athena.shape_s3 = [&](FakeResponse &response, const RecordedRequest &request, duckdb::idx_t) {
    if (RangeOffset(request.Header("Range")) == 7 && !throttled) {
      throttled = true;
      response = MockAthena::S3Error(503, "SlowDown");
    }
  };
  f.t.InTransaction([&](duckdb::ClientContext &context) {
    duckdb::FederationS3ObjectStream stream(context, StreamConfig(),
                                            duckdb::FederationS3Location{"results-bucket", "prefix/blocks.csv"}, 7);
    CheckEq(ReadAll(stream), object, "a 503 on the second block is retried and the object is reproduced");
    const auto blocks = (object.size() + 6) / 7;
    Check(stream.Blocks() == blocks && f.athena.S3Gets().size() == blocks + 1,
          "one extra GET for the retried block, and the block count is blocks, not attempts");
  });
  const auto lines = RetryLogLines(f.t);
  Check(lines.size() == 1 && Contains(lines[0], "returned HTTP status 503"), "one retry line for the second block");
}

FED_TEST(CsvS3EveryBlockPassesTheTransportGate) {
  DuckDbBucketFixture f;
  auto &config = duckdb::DBConfig::GetConfig(f.t.Instance());
  config.AddExtensionOption("ca_cert_file", "fedtest", duckdb::LogicalType::VARCHAR, duckdb::Value(""));
  const string object(BLOCKS_OBJECT);
  f.athena.s3_objects["/results-bucket/prefix/blocks.csv"] = object;
  f.athena.shape_s3 = [&](FakeResponse &, const RecordedRequest &request, duckdb::idx_t) {
    if (RangeOffset(request.Header("Range")) == 0) {
      config.SetOptionByName("ca_cert_file", duckdb::Value("/nonexistent/fedtest/private-ca.pem"));
    }
  };
  f.t.InTransaction([&](duckdb::ClientContext &context) {
    duckdb::FederationS3ObjectStream stream(context, StreamConfig(),
                                            duckdb::FederationS3Location{"results-bucket", "prefix/blocks.csv"}, 7);
    CheckThrows([&] { ReadAll(stream); }, "ca_cert_file",
                "a trust anchor set after the first block refuses the second block before it is signed");
    Check(f.athena.S3Gets().size() == 1, "no further signed GET left after the refusal");
  });
}

FED_TEST(CsvS3BlockLongerThanAskedIsRefusedAtOnce) {
  DuckDbBucketFixture f;
  EnableAthenaLog(f.t);
  f.athena.shape_s3 = [](FakeResponse &response, const RecordedRequest &, duckdb::idx_t) {
    response.body += "extra";
    response.SetHeader("Content-Length", std::to_string(response.body.size()));
  };
  const auto error = f.t.QueryError(COUNT_ORDERS);
  Check(Contains(error, "were asked of a") && !Contains(error, "attempts") && f.athena.S3Gets().size() == 1 &&
            RetryLogLines(f.t).empty(),
        "a block carrying more bytes than its range asked is no premature end: refused after one attempt: " + error);
}

FED_TEST(CsvS3WholeObjectAnswerToARangeIsRefusedAtOnce) {
  DuckDbBucketFixture f;
  EnableAthenaLog(f.t);
  f.athena.shape_s3 = [](FakeResponse &response, const RecordedRequest &, duckdb::idx_t) {
    response.status = 200;
    response.RemoveHeader("Content-Range");
  };
  const auto error = f.t.QueryError(COUNT_ORDERS);
  Check(Contains(error, "where 206 was expected") && !Contains(error, "attempts") && f.athena.S3Gets().size() == 1 &&
            RetryLogLines(f.t).empty(),
        "a 200 to a ranged GET is refused after one attempt, never retried: " + error);
}

FED_TEST(CsvS3EveryAttemptIsSignedAfresh) {
  SigningClockReset clock;
  DuckDbBucketFixture f;
  f.athena.shape_s3 = [](FakeResponse &response, const RecordedRequest &, duckdb::idx_t nth) {
    if (nth == 1) {
      duckdb::FederationSetSigningClockOffset(duckdb::FederationSigningClockOffsetSeconds() + 2);
      response = MockAthena::S3Error(503, "SlowDown");
    }
  };
  CheckEq(f.t.Scalar(COUNT_ORDERS), "3", "the second attempt reads the object");
  vector<RecordedRequest> gets;
  for (const auto &request : f.t.http->Requests()) {
    if (request.type == duckdb::RequestType::GET_REQUEST) {
      gets.push_back(request);
    }
  }
  Check(gets.size() == 2 && gets[0].Header("X-Amz-Date") != gets[1].Header("X-Amz-Date") &&
            gets[0].Header("Authorization") != gets[1].Header("Authorization"),
        "advancing the signing clock makes the retry carry its own date and signature");
}

FED_TEST(CsvS3RetryKeepsTheStatementsViewOfAReplacedSecret) {
  FedTestDB t;
  MockAthena athena(t);
  WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, false);
  AddOrders(athena);
  FastPolling(t);
  t.Query("CREATE SECRET cat_p (TYPE aws, KEY_ID 'KEYPPP', SECRET 'secret_p')");
  AttachAthena(t, "Secret 'cat_p'");
  duckdb::Connection rotator(t.db);
  athena.shape_s3 = [&](FakeResponse &response, const RecordedRequest &, duckdb::idx_t nth) {
    if (nth == 1) {
      rotator.Query("CREATE OR REPLACE SECRET cat_p (TYPE aws, KEY_ID 'KEYQQQ', SECRET 'secret_q')");
      response = MockAthena::S3Error(503, "SlowDown");
    }
  };
  CheckEq(t.Scalar(COUNT_ORDERS), "3", "the retried read answers");
  vector<string> keys;
  for (const auto &request : t.http->Requests()) {
    if (request.type == duckdb::RequestType::GET_REQUEST) {
      keys.push_back(CredentialOf(request));
    }
  }
  Check(keys.size() == 2 && keys[0] == "KEYPPP" && keys[1] == "KEYPPP",
        "a secret another connection replaces while the statement runs is not seen by that statement's retry: " +
            Joined(keys));
  t.http->ClearRequests();
  CheckEq(t.Scalar(COUNT_ORDERS), "3", "the next statement answers");
  for (const auto &request : t.http->Requests()) {
    CheckEq(CredentialOf(request), "KEYQQQ", "the next statement signs with the replaced secret's keys");
  }
}

FED_TEST(CsvS3RetryWaitStopsAtAnInterrupt) {
  DuckDbBucketFixture f;
  EnableAthenaLog(f.t);
  duckdb::RandomEngine::Get(f.t.Context()).SetSeed(JITTER_SEED);
  bool cancel_on_sleep = false;
  f.t.clock->on_sleep = [&](TestClock::Duration) {
    if (cancel_on_sleep) {
      f.t.con.Interrupt();
    }
  };
  f.athena.shape_s3 = [&](FakeResponse &response, const RecordedRequest &, duckdb::idx_t nth) {
    response = MockAthena::S3Error(503, "SlowDown");
    if (nth == 2) {
      cancel_on_sleep = true;
    }
  };
  const auto error = f.t.QueryError(COUNT_ORDERS);
  Check(Contains(error, "nterrupt") && !Contains(error, "attempts"),
        "a cancel during the wait before the last attempt interrupts the statement: " + error);
  Check(f.athena.S3Gets().size() == 2 && RetryLogLines(f.t).size() == 2,
        "the second wait had begun, as its retry line shows, and no third attempt was made");
}

FED_TEST(CsvS3RetryWaitStopsAtAnInterruptWhateverThePollInterval) {
  DuckDbBucketFixture f;
  const string object(BLOCKS_OBJECT);
  f.athena.s3_objects["/results-bucket/prefix/blocks.csv"] = object;
  const duckdb::FederationS3Location location{"results-bucket", "prefix/blocks.csv"};
  f.athena.shape_s3 = [](FakeResponse &response, const RecordedRequest &, duckdb::idx_t nth) {
    if (nth == 1) {
      response = MockAthena::S3Error(503, "SlowDown");
      response.headers.emplace_back("Retry-After", "5");
    }
  };
  f.t.Query(string("SET ") + duckdb::FederationSettingName::POLL_MS + " = " +
            std::to_string(duckdb::FEDERATION_ATHENA_MAX_POLL_MS));
  f.t.clock->on_sleep = [&](TestClock::Duration) { f.t.con.Interrupt(); };
  const auto started = f.t.clock->Now();
  f.t.InTransaction([&](duckdb::ClientContext &context) {
    duckdb::FederationS3ObjectStream stream(context, StreamConfig(), location, 7);
    CheckThrows([&] { ReadAll(stream); }, "nterrupt", "a cancel during a Retry-After wait is the interrupt");
  });
  const auto waited = std::chrono::duration_cast<std::chrono::milliseconds>(f.t.clock->Now() - started).count();
  Check(waited == duckdb::FEDERATION_RETRY_NAP_MS && f.athena.S3Gets().size() == 1,
        "the cancel is felt within the fixed slice, not after the 5 s Retry-After or the 60 s poll interval: " +
            std::to_string(waited) + " ms");
}

FED_TEST(CsvS3RetryStopsAtAnInterrupt) {
  DuckDbBucketFixture f;
  EnableAthenaLog(f.t);
  f.athena.shape_s3 = [&](FakeResponse &response, const RecordedRequest &, duckdb::idx_t) {
    response = MockAthena::S3Error(503, "SlowDown");
    f.t.con.Interrupt();
  };
  auto error = f.t.QueryError(COUNT_ORDERS);
  Check(Contains(error, "nterrupt") && !Contains(error, "attempts"),
        "a cancel after a failed attempt interrupts the statement instead of retrying: " + error);
  Check(f.athena.S3Gets().size() == 1 && RetryLogLines(f.t).empty(), "no retry was attempted or logged");
  f.athena.shape_s3 = [&](FakeResponse &response, const RecordedRequest &, duckdb::idx_t nth) {
    response = MockAthena::S3Error(503, "SlowDown");
    if (nth == 1 + RETRY_ATTEMPTS) {
      f.t.con.Interrupt();
    }
  };
  error = f.t.QueryError(COUNT_ORDERS);
  Check(Contains(error, "nterrupt") && !Contains(error, "attempts"),
        "a cancel during the last attempt is the interrupt, not the exhaustion error: " + error);
  Check(f.athena.S3Gets().size() == 1 + RETRY_ATTEMPTS, "the last attempt was the last GET");
  f.athena.shape_s3 = [&](FakeResponse &response, const RecordedRequest &, duckdb::idx_t) {
    response = MockAthena::S3Error(403, "AccessDenied");
    f.t.con.Interrupt();
  };
  error = f.t.QueryError(COUNT_ORDERS);
  Check(Contains(error, "nterrupt") && !Contains(error, "HTTP 403"),
        "a cancel during an attempt that is denied is the interrupt, not the denial: " + error);
  Check(f.athena.S3Gets().size() == 2 + RETRY_ATTEMPTS, "one GET for the denied attempt");
}

FED_TEST(CsvSidecarRetryStopsAtAnInterruptWithoutRewrappingIt) {
  DuckDbBucketFixture f;
  TypeTheNextFromTheSidecar(f.athena);
  f.athena.shape_s3 = [&](FakeResponse &response, const RecordedRequest &request, duckdb::idx_t) {
    if (duckdb::StringUtil::EndsWith(request.path, ".metadata")) {
      response = MockAthena::S3Error(503, "SlowDown");
      f.t.con.Interrupt();
    }
  };
  const auto error = f.t.QueryError("SELECT name FROM athena_query('ath', " + Quoted(SIX_COLUMNS) + ")");
  Check(Contains(error, "nterrupt") && !Contains(error, "could not be read"),
        "a cancel during the sidecar's retry is the interrupt, not wrapped into the sidecar error: " + error);
  Check(f.athena.S3Gets().size() == 1, "one attempt was made");
}

FED_TEST(CsvSidecarAndResultReadsAreRetriedIndependently) {
  DuckDbBucketFixture f;
  TypeTheNextFromTheSidecar(f.athena);
  f.athena.shape_s3 = [](FakeResponse &response, const RecordedRequest &, duckdb::idx_t nth) {
    if (nth == 1 || nth == 3) {
      response = MockAthena::S3Error(503, "SlowDown");
    }
  };
  CheckEq(f.t.Scalar("SELECT typeof(d) FROM athena_query('ath', " + Quoted(SIX_COLUMNS) + ") LIMIT 1"), "DOUBLE",
          "the sidecar typed the result after its first GET failed, and the result object was read after its own");
  const auto gets = f.athena.S3Gets();
  Check(gets.size() == 4 && Contains(gets[0], ".metadata") && Contains(gets[1], ".metadata") &&
            !Contains(gets[2], ".metadata") && !Contains(gets[3], ".metadata"),
        "the sidecar retries, then the result object retries independently: " + Joined(gets));
}

FED_TEST(CsvS3AllocationFailureIsNotRetried) {
  DuckDbBucketFixture f;
  EnableAthenaLog(f.t);
  f.athena.shape_s3 = [](FakeResponse &, const RecordedRequest &, duckdb::idx_t) { throw std::bad_alloc(); };
  auto error = f.t.QueryError(COUNT_ORDERS);
  Check(Contains(error, "Out of Memory") || Contains(error, "Allocation failure") || Contains(error, "bad_alloc"),
        "an allocation failure while the body is read is reported as one: " + error);
  Check(f.athena.S3Gets().size() == 1 && RetryLogLines(f.t).empty() && !Contains(error, "attempts"),
        "and is never retried");
  f.athena.shape_s3 = [](FakeResponse &, const RecordedRequest &, duckdb::idx_t) {
    throw duckdb::OutOfMemoryException("fedtest: the buffer pool is full");
  };
  error = f.t.QueryError(COUNT_ORDERS);
  Check(Contains(error, "fedtest: the buffer pool is full") && !Contains(error, "attempts"),
        "DuckDB's own out-of-memory is reported as thrown, not retried as a transport failure: " + error);
  f.athena.shape_s3 = [](FakeResponse &, const RecordedRequest &, duckdb::idx_t) {
    throw duckdb::InterruptException();
  };
  error = f.t.QueryError(COUNT_ORDERS);
  Check(Contains(error, "INTERRUPT Error") && !Contains(error, "attempts"),
        "an interrupt raised under the GET stops the statement as a cancel, not retried: " + error);
  Check(f.athena.S3Gets().size() == 3 && RetryLogLines(f.t).empty(), "one GET for each, none retried or logged");
  f.athena.shape_s3 = [](FakeResponse &, const RecordedRequest &, duckdb::idx_t) {
    throw duckdb::InternalException("fedtest: internal");
  };
  error = f.t.QueryError(COUNT_ORDERS);
  Check(Contains(error, "fedtest: internal") && !Contains(error, "attempts") && f.athena.S3Gets().size() == 4,
        "an internal error under the GET keeps DuckDB's meaning and is not retried: " + error);
}

FED_TEST(CsvDeniedMetadataSidecarStaysTheWrappedError) {
  DuckDbBucketFixture f;
  f.athena.s3_status = 403;
  f.athena.override_op["GetQueryResults"] =
      FakeResponse::Error(500, "InternalServerException", "An internal server error occurred");
  auto error = f.t.QueryError(COUNT_ORDERS);
  Check(Contains(error, "athena:GetQueryResults to") &&
            Contains(error, ".csv.metadata" + S3_DENIED + S3_DENIED_SIGNER) && !Contains(error, "exception_type"),
        "a denied metadata sidecar stays the wrapped error, now one message: " + error);
  Check(f.athena.S3Gets().size() == 1, "and opens no stream, since the rows could not be typed");
}

FED_TEST(CsvScanCarriesTheRowEstimate) {
  FedTestDB t;
  duckdb::AthenaRowScanRequest request;
  request.columns = {duckdb::AthenaRowColumn{"id", duckdb::LogicalType::BIGINT}};
  request.estimated_rows = duckdb::optional_idx(7);
  auto estimated = duckdb::MakeAthenaRowScanBindData(t.Context(), request);
  auto function = duckdb::AthenaRowScanFunction();
  auto stats = function.cardinality(t.Context(), estimated.get());
  Check(stats && stats->has_estimated_cardinality && stats->estimated_cardinality == 7,
        "the planner sees the rows the catalog declared for the table, as it does for the Arrow scan");
  request.estimated_rows = duckdb::optional_idx();
  auto unknown = duckdb::MakeAthenaRowScanBindData(t.Context(), request);
  stats = function.cardinality(t.Context(), unknown.get());
  Check(stats && !stats->has_estimated_cardinality, "and no estimate when the catalog declares none");
  DuckDbBucketFixture f;
  NoPushdown(f.t);
  const auto plan = Joined(f.t.Rows("EXPLAIN SELECT * FROM ath.sales.orders"));
  Check(Contains(plan, "~3 ") && f.athena.Submissions().empty(),
        "the whole-table scan plans with the three rows the catalog declares, before any statement is submitted: " +
            plan);
}

FED_TEST(CsvScanSurvivesAPlanCopy) {
  DuckDbBucketFixture f;
  NoPushdown(f.t);
  const string shape =
      "WITH big AS (SELECT name FROM ath.sales.orders), l AS (SELECT name FROM ath.sales.orders WHERE name IS NOT "
      "NULL) SELECT b.name FROM big b JOIN l ON b.name = l.name WHERE b.name IN (SELECT name FROM l) ORDER BY 1 "
      "LIMIT 5";
  CheckEq(Joined(f.t.Rows(shape)), "ann;bob;cy",
          "a CTE joined and referenced in an IN subquery under a LIMIT: CTE inlining copies its plan through "
          "LogicalGet::Deserialize, and the copied CSV scan is rebuilt from its handle instead of being re-bound "
          "without parameters");
  CheckEq(Joined(f.t.Rows(shape)), "ann;bob;cy", "the same statement repeated answers again");
  const auto plan = Joined(f.t.Rows("EXPLAIN " + shape));
  duckdb::idx_t scans = 0;
  for (auto at = plan.find("ROWS_SCAN"); at != string::npos; at = plan.find("ROWS_SCAN", at + 1)) {
    scans++;
  }
  Check(scans >= 3, "EXPLAIN plans three CSV scans, so the CTE referenced twice was inlined and its scan copied: " +
                        std::to_string(scans));
  CheckEq(Joined(f.t.Rows("SELECT column_name FROM (DESCRIBE " + shape + ")")), "name", "DESCRIBE binds it");
  f.t.Query("PREPARE copied AS " + shape);
  CheckEq(Joined(f.t.Rows("EXECUTE copied")) + ";" + Joined(f.t.Rows("EXECUTE copied")), "ann;bob;cy;ann;bob;cy",
          "a prepared statement answers on its first EXECUTE and again on its second");
  CheckEq(Joined(f.t.Rows("WITH l AS (SELECT name FROM athena_query('ath', 'SELECT name FROM sales.orders')) SELECT "
                          "a.name FROM l a JOIN l b ON a.name = b.name WHERE a.name IN (SELECT name FROM l) ORDER BY 1 "
                          "LIMIT 5")),
          "ann;bob;cy",
          "a fragment scan bound from its handle is copied the same way inside a CTE referenced three times");
  DuckDbBucketFixture bucket;
  NoPushdown(bucket.t);
  CheckEq(Joined(bucket.t.Rows(shape)), "ann;bob;cy",
          "the same on the DuckDB customer-bucket route when the gate leaves the statement to run locally");
  const auto local = bucket.athena.Submissions().size();
  Pushdown(bucket.t);
  CheckEq(Joined(bucket.t.Rows(shape)), "ann;bob;cy", "and when the gate pushes the whole statement");
  CheckEq(std::to_string(local) + ";" + std::to_string(bucket.athena.Submissions().size() - local), "3;1",
          "the local plan submits one table scan per inlined reference, the pushed statement submits once");
}

FED_TEST(CsvCrlfBodiesParse) {
  DuckDbBucketFixture f;
  f.athena.csv_body = "\"id\",\"name\"\r\n\"1\",\"line\r\nbreak\"\r\n\"2\",\r\n";
  CheckEq(Joined(f.t.Rows("SELECT id, name, name IS NULL FROM athena_query('ath', 'SELECT id, name FROM "
                          "sales.orders') ORDER BY id")),
          "1|line\r\nbreak|false;2|NULL|true",
          "a CRLF file parses: the record terminators' carriage returns leave, the one inside the quoted field stays "
          "with its line feed, and a trailing bare NULL cell stays NULL");
  CheckEq(f.t.Scalar("SELECT strlen(name) FROM athena_query('ath', 'SELECT id, name FROM sales.orders') WHERE name IS "
                     "NOT NULL"),
          "11", "the field keeps all of its bytes");
}

FED_TEST(CsvCellThatIsNotUtf8IsRefused) {
  DuckDbBucketFixture f;
  f.athena.csv_body = "\"id\",\"name\"\n\"1\",\"bad\xff\"\n";
  const auto error = f.t.QueryError("SELECT name FROM athena_query('ath', 'SELECT id, name FROM sales.orders')");
  Check(Contains(error, "Invalid unicode") && Contains(error, "value construction"),
        "a VARCHAR cell whose bytes are not UTF-8 fails the statement with the engine's unicode error: " + error);
}

FED_TEST(CsvNullCellLeavesTheSameRowOfTheNextChunkValid) {
  DuckDbBucketFixture f;
  const size_t rows = STANDARD_VECTOR_SIZE + 16;
  string body = "\"id\",\"name\"\n";
  for (size_t row = 0; row < rows; row++) {
    body += "\"" + std::to_string(row) + "\"," + (row == 7 ? string() : "\"v" + std::to_string(row) + "\"") + "\n";
  }
  f.athena.csv_body = body;
  const string later = std::to_string(STANDARD_VECTOR_SIZE + 7);
  CheckEq(
      Joined(f.t.Rows("SELECT id, name FROM athena_query('ath', 'SELECT id, name FROM sales.orders') WHERE id IN (7, " +
                      later + ") ORDER BY id")),
      "7|NULL;" + later + "|v" + later, "a NULL cell in one chunk leaves the same row index of the next chunk valid");
  CheckEq(f.t.Scalar("SELECT count(*) FILTER (WHERE name IS NULL) || '/' || count(*) FROM athena_query('ath', 'SELECT "
                     "id, name FROM sales.orders')"),
          "1/" + std::to_string(rows), "and every other row of both chunks keeps its value");
}

FED_TEST(CsvPushedFragmentBindsTheCatalogsDeclaredTypes) {
  FedTestDB t;
  MockAthena athena(t);
  auto &wg = athena.workgroups["primary"];
  wg.managed_results = false;
  wg.output_location = "s3://results-bucket/prefix/";
  MockTable nested;
  nested.name = "nested";
  nested.columns = {{"id", "int"}, {"ai", "array<int>"}, {"s", "struct<a:int,b:string>"}};
  athena.AddTable("v4db", nested, "SELECT 1 AS id, [1, 2] AS ai, {'a': 1, 'b': 'x'} AS s");
  FastPolling(t);
  AttachAthena(t);
  auto pushed = t.Query("SELECT ai, s FROM ath.v4db.nested");
  CheckEq(pushed->GetTypes()[0].ToString() + "|" + pushed->GetTypes()[1].ToString(),
          "INTEGER[]|STRUCT(a INTEGER, b VARCHAR)",
          "a pushed fragment over a DuckDB table on a bucket binds the catalog's declared nested types");
  CheckEq(Joined(t.Rows("SELECT ai[2], s.b FROM (SELECT ai, s FROM ath.v4db.nested)")), "2|x",
          "and reads the CSV text into them");
  auto aliased = t.Query("SELECT ai AS first, len(ai) AS ai, s FROM ath.v4db.nested");
  CheckEq(aliased->GetTypes()[0].ToString() + "|" + aliased->GetTypes()[1].ToString() + "|" +
              aliased->GetTypes()[2].ToString(),
          "INTEGER[]|BIGINT|STRUCT(a INTEGER, b VARCHAR)",
          "a bare column keeps its declared type under an alias, and an expression that borrows a column's name is "
          "typed as the engine describes it, not as the column");
  auto star = t.Query("SELECT * FROM ath.v4db.nested");
  CheckEq(star->GetTypes()[1].ToString() + "|" + star->GetTypes()[2].ToString(),
          "INTEGER[]|STRUCT(a INTEGER, b VARCHAR)", "a bare star takes the table's declared types");
  auto passthrough = t.Query("SELECT ai, s FROM athena_query('ath', 'SELECT ai, s FROM v4db.nested')");
  CheckEq(passthrough->GetTypes()[0].ToString() + "|" + passthrough->GetTypes()[1].ToString(), "VARCHAR|VARCHAR",
          "athena_query, which declares nothing, keeps the text the engine wrote");
  t.Query("PREPARE p AS SELECT ai FROM ath.v4db.nested");
  CheckEq(t.Query("EXECUTE p")->GetTypes()[0].ToString(), "INTEGER[]",
          "an EXECUTE re-plans the fragment and binds the declared type again");
  CheckEq(t.Query("EXECUTE p")->GetTypes()[0].ToString(), "INTEGER[]", "and again on the next EXECUTE");
  Check(athena.StreamGets().empty(), "no result stream was opened");
}

FED_TEST(CsvPushedJoinResolvesDeclaredTypesOnlyWhereTheTablesAgree) {
  FedTestDB t;
  MockAthena athena(t);
  auto &wg = athena.workgroups["primary"];
  wg.managed_results = false;
  wg.output_location = "s3://results-bucket/prefix/";
  MockTable left;
  left.name = "left_t";
  left.columns = {{"id", "int"}, {"ai", "array<int>"}};
  athena.AddTable("v4db", left, "SELECT 1 AS id, [1, 2] AS ai");
  MockTable right;
  right.name = "right_t";
  right.columns = {{"id", "bigint"}, {"tags", "array<string>"}};
  athena.AddTable("v4db", right, "SELECT 1::BIGINT AS id, ['x'] AS tags");
  FastPolling(t);
  AttachAthena(t);
  auto joined = t.Query("SELECT ai, tags, id FROM ath.v4db.left_t JOIN ath.v4db.right_t USING (id)");
  CheckEq(joined->GetTypes()[0].ToString() + "|" + joined->GetTypes()[1].ToString() + "|" +
              joined->GetTypes()[2].ToString(),
          "INTEGER[]|VARCHAR[]|INTEGER",
          "across a join each table's own nested column binds its declared type, and a name the two tables declare "
          "with different types is typed as the engine describes it");
  Check(athena.Submissions().size() == 1, "the join ran as one pushed statement");
}

FED_TEST(CsvPushedQualifiedRefsResolveByRelationNotByLastName) {
  FedTestDB t;
  MockAthena athena(t);
  auto &wg = athena.workgroups["primary"];
  wg.managed_results = false;
  wg.output_location = "s3://results-bucket/prefix/";
  MockTable shadow;
  shadow.name = "shadow";
  shadow.columns = {{"id", "int"}, {"tags", "array<string>"}, {"s", "struct<tags:string>"}};
  athena.AddTable("v4db", shadow, "SELECT 1 AS id, ['x', 'y'] AS tags, {'tags': 'z'} AS s");
  FastPolling(t);
  AttachAthena(t);
  auto field = t.Query("SELECT s.tags FROM ath.v4db.shadow");
  CheckEq(
      field->GetTypes()[0].ToString() + ":" + t.Scalar("SELECT s.tags FROM ath.v4db.shadow"), "VARCHAR:z",
      "a struct field whose name is also a declared column is typed as the engine describes it, not as that column");
  auto qualified = t.Query("SELECT n.tags, n.id FROM ath.v4db.shadow n");
  CheckEq(qualified->GetTypes()[0].ToString() + "|" + qualified->GetTypes()[1].ToString(), "VARCHAR[]|INTEGER",
          "a column qualified by the relation's alias binds its declared type");
  auto renamed = t.Query("SELECT tags FROM ath.v4db.shadow AS x(tags, id, s)");
  CheckEq(renamed->GetTypes()[0].ToString() + ":" + t.Scalar("SELECT tags FROM ath.v4db.shadow AS x(tags, id, s)"),
          "INTEGER:1",
          "under column-name aliases that rename the table's columns nothing is declared, so the engine's description "
          "types the column");
}

FED_TEST(CsvPushedFragmentKeepsColumnInfoTypesWhenTheCountsDiffer) {
  DuckDbBucketFixture f;
  f.t.Query("CALL enable_logging('athena')");
  f.athena.override_metadata = true;
  f.athena.metadata = {{"id", "bigint"}, {"name", "varchar"}, {"extra", "varchar"}};
  CheckThrows([&] { f.t.Rows("SELECT id, name FROM ath.sales.orders"); }, "does not carry 3 quoted fields",
              "a result described wider than the fragment binds is refused at its header, not read by position");
  CheckEq(
      f.t.Scalar("SELECT count(*) FROM duckdb_logs WHERE message LIKE 'Athena result: execution qid-1: GetQueryResults "
                 "described 3 columns where the fragment binds 2%'"),
      "1", "and the disagreement is logged before the ColumnInfo types are kept");
}

FED_TEST(CsvResultObjectFollowsAFipsAthenaEndpoint) {
  EndpointFixture f(FIPS_ATHENA);
  CheckEq(f.t.Scalar("SELECT count(*) FROM athena_query('ath', 'SELECT id FROM sales.orders')"), "3",
          "athena_query reads through the FIPS S3 host");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders WHERE amount > 15"), "2",
          "a pushed fragment reads through it");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "a whole-table scan reads through it");
  TypeTheNextFromTheSidecar(f.athena);
  CheckEq(f.t.Scalar("SELECT count(*) FROM athena_query('ath', 'SELECT id FROM sales.orders')"), "2",
          "the sidecar is read through it too");
  Check(EveryS3GetStartsWith(f.athena, FIPS_S3) && f.athena.S3Gets().size() == 5,
        "every result object and the sidecar were fetched from s3-fips in the Athena endpoint's region: " +
            Joined(f.athena.S3Gets()));
  for (const auto &request : f.t.http->Requests()) {
    if (request.type == duckdb::RequestType::GET_REQUEST) {
      Check(Contains(request.url, "s3-fips.us-east-1") && Contains(request.Header("Authorization"), "/s3/"),
            "each GET is signed for s3 at the FIPS host");
    }
  }
  f.athena.override_op.erase("GetQueryResults");
  f.athena.csv_body.clear();
  f.t.Query("PREPARE p AS SELECT count(*) FROM athena_query('ath', 'SELECT id FROM sales.orders')");
  CheckEq(f.t.Scalar("EXECUTE p"), "3", "a prepared statement reads through the FIPS host");
  f.t.Query("SET athena_endpoint = 'https://athena.us-east-1.amazonaws.com'");
  CheckEq(f.t.Scalar("EXECUTE p"), "3", "and again after the setting changed");
  Check(EveryS3GetStartsWith(f.athena, FIPS_S3),
        "the catalog keeps the S3 host of the Athena endpoint it was attached with, as it keeps that endpoint");
  f.t.Query("ATTACH 'athena://us-east-1' AS plain (TYPE athena, READ_ONLY)");
  CheckEq(f.t.Scalar("SELECT count(*) FROM athena_query('plain', 'SELECT id FROM sales.orders')"), "3",
          "a catalog attached under the standard endpoint reads from the standard host");
  Check(f.athena.S3Gets().back().rfind(STANDARD_S3, 0) == 0, "the last GET went to s3.us-east-1");
}

FED_TEST(CsvFipsHostIsMatchedWithoutRegardToCase) {
  EndpointFixture f("https://ATHENA-FIPS.us-east-1.amazonaws.com");
  CheckEq(f.t.Scalar("SELECT count(*) FROM athena_query('ath', 'SELECT id FROM sales.orders')"), "3",
          "an upper-case FIPS Athena host reads its result");
  Check(EveryS3GetStartsWith(f.athena, FIPS_S3),
        "from the FIPS S3 host, as the allowlist matches the Athena host without regard to case: " +
            Joined(f.athena.S3Gets()));
}

FED_TEST(CsvDualStackAthenaEndpointReadsFromTheIpv4S3HostAndSaysSo) {
  EndpointFixture f("https://athena.us-east-1.api.aws");
  f.t.Query("CALL enable_logging('athena')");
  CheckEq(f.t.Scalar("SELECT count(*) FROM athena_query('ath', 'SELECT id FROM sales.orders')"), "3",
          "a catalog on a dual-stack Athena endpoint reads its result");
  Check(EveryS3GetStartsWith(f.athena, STANDARD_S3), "from the partition's IPv4 S3 host: " + Joined(f.athena.S3Gets()));
  CheckEq(f.t.Scalar("SELECT count(*) FROM duckdb_logs WHERE message LIKE '%dual-stack endpoint%'"), "1",
          "and says so in the log");
}

FED_TEST(CsvResultObjectKeepsTheStandardS3HostForAVpcAthenaEndpoint) {
  EndpointFixture f(VPC_ATHENA);
  f.t.Query("CALL enable_logging('athena')");
  CheckEq(f.t.Scalar("SELECT count(*) FROM athena_query('ath', 'SELECT id FROM sales.orders')"), "3",
          "a catalog on a VPC Athena endpoint reads its result");
  Check(EveryS3GetStartsWith(f.athena, STANDARD_S3),
        "from the partition's standard S3 host, since a VPC endpoint of Athena names no S3 endpoint: " +
            Joined(f.athena.S3Gets()));
  CheckEq(f.t.Scalar("SELECT count(*) FROM duckdb_logs WHERE message LIKE '%names no S3 endpoint%'"), "1",
          "and says so once per statement in the log");
}

FED_TEST(CsvEncryptedResultsOtherThanClientSideReadAsBefore) {
  DuckDbBucketFixture f;
  const string count = "SELECT count(*) FROM athena_query('ath', 'SELECT id FROM sales.orders')";
  EncryptResults(f.athena, "SSE_KMS", TEST_KMS_KEY);
  CheckEq(f.t.Scalar(count), "3", "an SSE_KMS result reads as before");
  EncryptResults(f.athena, "SSE_S3");
  CheckEq(f.t.Scalar(count), "3", "an SSE_S3 result reads as before");
  EncryptResults(f.athena, "");
  CheckEq(f.t.Scalar(count), "3", "a result reporting no EncryptionConfiguration reads as before");
  Check(f.athena.S3Gets().size() == 3, "each of the three read its result object");
  EncryptResults(f.athena, "CSE_KMS", TEST_KMS_KEY);
  f.t.Query("ATTACH 'athena://us-east-1' AS sse (TYPE athena, EncryptionOption 'SSE_S3')");
  CheckEq(f.t.Scalar("SELECT count(*) FROM athena_query('sse', 'SELECT id FROM sales.orders')"), "3",
          "on a workgroup that does not override client-side settings, ATTACH with EncryptionOption SSE_S3 overrides "
          "its CSE_KMS default and the result reads from S3: the remedy the failure line names");
  Check(f.athena.S3Gets().size() == 4 && f.athena.Submissions().back().encryption_option == "SSE_S3",
        "the submission carried the option and the object was read");
  f.athena.workgroups["primary"].enforce_configuration = true;
  CheckEq(f.t.Scalar("SELECT count(*) FROM athena_query('sse', 'SELECT id FROM sales.orders')"), "3",
          "once the workgroup overrides client-side settings, its CSE_KMS wins over the catalog's SSE_S3 and the "
          "result is read through GetQueryResults");
  Check(f.athena.Submissions().back().encryption_option == "SSE_S3" && f.athena.S3Gets().size() == 4,
        "the submission carried SSE_S3 and nothing more was read from S3");
  const auto attach =
      f.t.QueryError("ATTACH 'athena://us-east-1' AS cse (TYPE athena, EncryptionOption 'CSE_KMS', KmsKey 'k')");
  Check(Contains(attach, "CSE_KMS") && Contains(attach, "cannot be decrypted here") &&
            !Contains(attach, "never decrypted here"),
        "the ATTACH refusal no longer claims every result comes through the result stream: " + attach);
  f.athena.workgroups["primary"].enforce_configuration = false;
  f.athena.accept_writes = true;
  ExpectUpdateCountStatement(f.athena, "", "", ".csv", DUCKDB_COUNT_RESULTS);
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', '" + string(INSERT_SQL) + "')")), "4",
          "a DML on a client-side encrypted workgroup answers its count without reading an object");
  Check(f.athena.S3Gets().size() == 4, "and requested nothing more from S3");
}

FED_TEST(CsvDuckDbBucketFallbackReadsThroughGetQueryResults) {
  DuckDbBucketFixture f;
  f.t.Query("CALL enable_logging('athena')");
  EncryptResults(f.athena, "CSE_KMS", TEST_KMS_KEY);
  f.athena.csv_body = CIPHERTEXT;
  const string sql = "SELECT count(*) FROM ath.sales.orders WHERE amount > 15";
  CheckEq(f.t.Scalar(sql), "2", "a pushed fragment on a CSE_KMS DuckDB bucket workgroup reads through GetQueryResults");
  Check(Contains(f.athena.LastQuery(), "WHERE"), "the fragment was pushed to Athena first: " + f.athena.LastQuery());
  CheckRowsCameThroughGetQueryResults(f.athena, 0, 2, "CSE_KMS: the describe call and one page, no S3 GET");
  const auto taken = LogLines(f.t, "Athena result: execution qid-1: rows are read through GetQueryResults");
  Check(taken.size() == 1 &&
            Contains(taken[0],
                     "rows are read through GetQueryResults in pages of 1000 rows on "
                     "DuckDB") &&
            !Contains(taken[0], TEST_KMS_KEY),
        "the fallback log line names the transport without the encryption key: " + Joined(taken));
  EncryptResults(f.athena, "");
  f.athena.csv_body.clear();
  f.athena.s3_status = 403;
  CheckEq(f.t.Scalar(sql), "2", "a denied object on DuckDB reads through GetQueryResults too");
  CheckRowsCameThroughGetQueryResults(f.athena, 1, 4, "denied: one S3 GET, then the describe call and one page");
  const auto denied = LogLines(f.t, "Athena result: execution qid-2: rows are read through GetQueryResults");
  Check(denied.size() == 1 && Contains(denied[0], "rows are read through GetQueryResults in pages") &&
            !Contains(denied[0], S3_DENIED),
        "the denial's log line names GetQueryResults without service text: " + Joined(denied));
  const auto bodies = f.athena.Bodies("GetQueryResults");
  Check(bodies.size() == 4 && Contains(bodies[0], "\"MaxResults\":2") && Contains(bodies[1], "\"MaxResults\":1000") &&
            MockAthena::Field(bodies[1], "NextToken").empty() && Contains(bodies[2], "\"MaxResults\":2") &&
            MockAthena::Field(bodies[3], "NextToken").empty(),
        "the describe call reads the header and a first row and leaves no NextToken behind: each fallback asks its "
        "first page of 1000 rows without one");
}

FED_TEST(CsvDuckDbBucketFallbackAcrossTheStatementLifecycle) {
  DuckDbBucketFixture f;
  f.athena.s3_status = 403;
  const string scan = "SELECT id, name FROM ath.sales.orders ORDER BY id";
  CheckEq(Joined(f.t.Rows(scan)), ORDERS_BY_ID,
          "a whole-table scan whose object S3 denies reads through GetQueryResults on DuckDB");
  CheckEq(Joined(f.t.Rows(scan)), ORDERS_BY_ID, "and again, the second execution paging from its own first page");
  f.t.Query("PREPARE denied_scan AS " + scan);
  CheckEq(Joined(f.t.Rows("EXECUTE denied_scan")), ORDERS_BY_ID,
          "EXECUTE of the prepared scan reads its own execution through GetQueryResults");
  CheckEq(Joined(f.t.Rows("EXECUTE denied_scan")), ORDERS_BY_ID, "and the next EXECUTE the next");
  CheckEq(f.t.Scalar("SELECT count(*) FROM athena_query('ath', 'SELECT id FROM sales.orders')"), "3",
          "athena_query reads its denied object the same way");
  CheckRowsCameThroughGetQueryResults(f.athena, 5, 11,
                                      "five denied objects, each described then read in one page, plus the PREPARE's "
                                      "type query described");
  for (const auto &body : f.athena.Bodies("GetQueryResults")) {
    Check(MockAthena::Field(body, "NextToken").empty(), "every statement starts at its own first page: " + body);
  }
}

FED_TEST(CsvDuckDbBucketFallbackFollowsNextTokenAcrossPages) {
  DuckDbBucketFixture f;
  f.t.Query("CALL enable_logging('athena')");
  f.athena.s3_status = 403;
  f.athena.query_results_page_rows = 2;
  CheckEq(Joined(f.t.Rows("SELECT id, name FROM athena_query('ath', 'SELECT id, name FROM sales.orders ORDER BY id')")),
          ORDERS_BY_ID, "header row and three rows arrive across pages of two");
  const auto finished = LogLines(f.t, "Athena result: execution qid-1: read ");
  Check(
      finished.size() == 1 && Contains(finished[0], "read 4 row lines through GetQueryResults in 2 pages"),
      "the finish line counts the header and three rows across two pages and names the transport: " + Joined(finished));
  const auto bodies = f.athena.Bodies("GetQueryResults");
  Check(bodies.size() == 3 && MockAthena::Field(bodies[1], "NextToken").empty() &&
            MockAthena::Field(bodies[2], "NextToken") == MockAthena::Token(2),
        "the describe call, then page one without a token and page two with page one's token: " +
            std::to_string(bodies.size()));
  f.athena.query_results_page_rows = 0;
  f.athena.query_results_empty_pages = 2;
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3",
          "two empty pages that still hand out a NextToken are followed to the rows");
  CheckRowsCameThroughGetQueryResults(f.athena, 2, 7,
                                      "the second statement's describe call and three pages, two of them empty");
}

FED_TEST(CsvDuckDbBucketFallbackStopsAfterAThousandEmptyPages) {
  DuckDbBucketFixture f;
  f.t.Query("CALL enable_logging('athena')");
  f.athena.s3_status = 403;
  f.athena.query_results_empty_pages = 1001;
  const auto asked = f.athena.Count("GetQueryResults");
  const auto error = f.t.QueryError("SELECT count(*) FROM ath.sales.orders");
  Check(Contains(error, "1000 pages in a row were empty while still returning a NextToken, so the read stopped") &&
            f.athena.Count("GetQueryResults") == asked + 1 + 1000,
        "a thousand empty pages end the read instead of paging forever: " + error);
  f.athena.query_results_empty_pages = 0;
  f.athena.query_results_body = MockAthena::QueryResultsPage(
      {}, {{"id", "bigint", 19, 0}, {"name", "varchar", 2147483647, 0}}, MockAthena::Token(7));
  const auto before = f.athena.Count("GetQueryResults");
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
    if (op == "GetQueryResults" && f.athena.Count("GetQueryResults") >= before + 1002) {
      f.t.con.Interrupt();
    }
  };
  const auto repeated = f.t.QueryError("SELECT count(*) FROM ath.sales.orders");
  f.athena.on_rpc = nullptr;
  f.athena.query_results_body.clear();
  Check(Contains(repeated, "1000 pages in a row were empty while still returning a NextToken") &&
            f.athena.Count("GetQueryResults") == before + 1 + 1000,
        "an empty page that hands back the token it was asked with is followed as an empty page, up to the bound, as "
        "the stream does; only a page that carried rows is refused for repeating its token: " +
            repeated);
}

FED_TEST(RowCellsReleaseLargeCapacityBetweenRows) {
  const duckdb::idx_t width = 100;
  const duckdb::idx_t cell_bytes = 256 * 1024;
  duckdb::vector<duckdb::AthenaRowCell> row;
  size_t peak = 0;
  for (duckdb::idx_t turn = 0; turn < width; turn++) {
    duckdb::vector<string> cells(width);
    duckdb::vector<bool> nulls(width, true);
    cells[turn] = string(cell_bytes, 'x');
    nulls[turn] = false;
    duckdb::JsonDocument doc(MockAthena::JsonRow(cells, nulls), "test");
    duckdb::AthenaRowFromJsonData(duckdb_yyjson::yyjson_obj_get(doc.root, "data"), "varCharValue", width,
                                  "the test's rows", turn, row);
    Check(row.size() == width && row[turn].value.size() == cell_bytes && !row[turn].is_null &&
              row[(turn + 1) % width].is_null,
          "the large cell lands in its column and the others are NULL");
    size_t retained = 0;
    for (const auto &cell : row) {
      retained += cell.value.capacity();
    }
    peak = std::max(peak, retained);
  }
  Check(peak <= width * duckdb::ATHENA_ROW_CELL_RETAINED_BYTES + cell_bytes,
        "a large cell rotating through every column leaves at most 64 KiB per column behind plus the row in hand: " +
            std::to_string(peak) + " bytes retained at the peak against " +
            std::to_string(width * duckdb::ATHENA_ROW_CELL_RETAINED_BYTES + cell_bytes));
}

FED_TEST(QueryResultsPageParserOnTheWireShape) {
  const duckdb::vector<MockColumnInfo> columns = {{"a", "varchar", 0, 0}, {"b", "varchar", 0, 0}};
  const string wire =
      "{\"ResultSet\":{\"Rows\":[{\"Data\":[{\"VarCharValue\":\"a\"},{\"VarCharValue\":\"b\"}]},"
      "{\"Data\":[{\"VarCharValue\":\"1\"},{}]}],\"ResultSetMetadata\":{\"ColumnInfo\":[]}},"
      "\"NextToken\":\"AX9UVLabc+/==\",\"UpdateCount\":0}";
  auto page = duckdb::AthenaParseQueryResultsPage(wire, 2, false, "qid");
  Check(page.rows.size() == 2 && page.rows[0][0].value == "a" && page.rows[0][1].value == "b" &&
            page.rows[1][0].value == "1" && !page.rows[1][0].is_null && page.rows[1][1].is_null &&
            page.next_token == "AX9UVLabc+/==",
        "the header row and a data row are decoded, a datum without VarCharValue is NULL, the NextToken is kept as "
        "the service wrote it");
  page = duckdb::AthenaParseQueryResultsPage(MockAthena::QueryResultsPage({}, columns), 2, false, "qid");
  Check(page.rows.empty() && page.next_token.empty(), "a last page carries no rows and no token");
  CheckThrows([&] { duckdb::AthenaParseQueryResultsPage(wire, 3, false, "qid"); },
              "row 0 of the GetQueryResults pages of execution qid carries 2 values where 3 columns were "
              "described",
              "a row narrower than the described columns is refused, naming the row");
  CheckThrows(
      [&] { duckdb::AthenaParseQueryResultsPage(wire, 3, false, "qid", 2000); },
      "row 2000 of the GetQueryResults pages of execution qid carries 2 values where 3 columns were described",
      "the row is numbered from the first row of the whole result: the caller's offset plus its place in the page");
  CheckThrows(
      [&] {
        duckdb::AthenaParseQueryResultsPage(
            MockAthena::QueryResultsPage(
                {MockAthena::JsonRow({"a", "b"}, {}, false), MockAthena::JsonRow({"1"}, {}, false)}, columns),
            2, false, "qid", 2000);
      },
      "row 2001 of the GetQueryResults pages of execution qid carries 1 values where 2 columns were described",
      "both terms count: a bad second row of a page starting at row 2000 is row 2001");
}

FED_TEST(QueryResultsPageParserPlainTextRowsAndMalformedAnswers) {
  const duckdb::vector<MockColumnInfo> columns = {{"a", "varchar", 0, 0}, {"b", "varchar", 0, 0}};
  auto page = duckdb::AthenaParseQueryResultsPage(
      MockAthena::QueryResultsPage(
          {MockAthena::JsonRow({"k1\tv1"}, {}, false), MockAthena::JsonRow({"k2\tv2"}, {}, false)}, columns),
      2, true, "qid");
  Check(page.rows.size() == 2 && page.rows[0][0].value == "k1" && page.rows[0][1].value == "v1" &&
            page.rows[1][1].value == "v2",
        "a plain-text result's single datum per row is split on tabs, as the stream's is");
  page = duckdb::AthenaParseQueryResultsPage(
      MockAthena::QueryResultsPage({MockAthena::JsonRow({"k1", "v1"}, {}, false)}, columns), 2, true, "qid");
  Check(page.rows.size() == 1 && page.rows[0][0].value == "k1" && page.rows[0][1].value == "v1",
        "a plain-text page whose row already carries one datum per column is read as JSON cells");
  CheckThrows(
      [&] {
        duckdb::AthenaParseQueryResultsPage(
            MockAthena::QueryResultsPage({MockAthena::JsonRow({"k1\tv1\textra"}, {}, false)}, columns), 2, true, "qid");
      },
      "row 0 of the GetQueryResults pages of execution qid is not the tab-delimited text Athena writes",
      "a tab-joined datum with the wrong field count is refused, naming the row");
  CheckThrows([&] { duckdb::AthenaParseQueryResultsPage("{\"UpdateCount\":1}", 2, false, "qid"); },
              "carries no ResultSet.Rows", "an answer without rows is refused");
  CheckThrows(
      [&] {
        duckdb::AthenaParseQueryResultsPage(
            "{\"ResultSet\":{\"Rows\":[{\"Datum\":[]}],\"ResultSetMetadata\":{\"ColumnInfo\":[]}}}", 2, false, "qid");
      },
      "row 0 of the GetQueryResults pages of execution qid carries no Data",
      "a row without Data is refused, naming the row");
  CheckThrows([&] { duckdb::AthenaParseQueryResultsPage("not json", 2, false, "qid"); }, "did not answer JSON",
              "a body that is not JSON is refused");
}

FED_TEST(CsvDuckDbBucketFallbackInterruptBetweenPagesStopsTheRead) {
  DuckDbBucketFixture f;
  f.athena.s3_status = 403;
  f.athena.query_results_page_rows = 1;
  int result_calls = 0;
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
    if (op == "GetQueryResults" && ++result_calls == 3) {
      f.t.con.Interrupt();
    }
  };
  const string rows = "SELECT id, name FROM athena_query('ath', 'SELECT id, name FROM sales.orders ORDER BY id')";
  auto error = f.t.QueryError(rows);
  Check(Contains(error, "nterrupt") && f.athena.Count("GetQueryResults") == 3 && f.athena.Stopped().empty(),
        "a cancel during the second of four pages is honoured before the third is asked for, and the finished "
        "execution is not stopped: " +
            error);
  f.athena.on_rpc = nullptr;
  CheckEq(Joined(f.t.Rows(rows)), ORDERS_BY_ID, "the connection reads the next statement whole, four pages of one row");
  CheckRowsCameThroughGetQueryResults(f.athena, 2, 3 + 1 + 4,
                                      "the three calls before the cancel, then the describe call and four pages");
}

FED_TEST(CsvDuckDbBucketTextResultIsSplitOnTabsThroughGetQueryResults) {
  DuckDbBucketFixture f;
  f.athena.s3_status = 403;
  f.athena.result_extension = ".txt";
  f.athena.statement_type = "UTILITY";
  const duckdb::vector<MockColumnInfo> columns = {{"k", "varchar", 0, 0}, {"v", "varchar", 0, 0}};
  f.athena.query_results_body = MockAthena::QueryResultsPage(
      {MockAthena::JsonRow({"k1\tv1"}, {}, false), MockAthena::JsonRow({"k2\tv2"}, {}, false)}, columns);
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', 'SELECT ''k'' AS k, ''v'' AS v')")), "k1|v1;k2|v2",
          "a denied .txt result on DuckDB, which has no header row, is read through GetQueryResults and its "
          "single tab-joined datum is split into the described columns");
  CheckRowsCameThroughGetQueryResults(f.athena, 1, 2, "a header-less .txt result after a 403, described then paged");
}

FED_TEST(CsvDuckDbBucketFallbackHeaderRowMustNameTheDescribedColumns) {
  DuckDbBucketFixture f;
  f.athena.s3_status = 403;
  f.athena.override_metadata = true;
  f.athena.metadata = {{"id", "bigint", 19, 0}, {"label", "varchar", 2147483647, 0}};
  const auto error = f.t.QueryError("SELECT * FROM athena_query('ath', 'SELECT id, name FROM sales.orders')");
  Check(Contains(error, "names column 1 \"name\" where \"label\" was described"),
        "page one's header row is checked against the described names as the file's and the stream's are: " + error);
  CheckRowsCameThroughGetQueryResults(f.athena, 1, 2, "described, denied, then page one asked before the refusal");
}

FED_TEST(CsvDuckDbBucketFallbackNamesABadRowByItsPlaceInTheWholeResult) {
  DuckDbBucketFixture f;
  f.athena.s3_status = 403;
  f.athena.query_results_page_rows = 2;
  int result_calls = 0;
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
    if (op == "GetQueryResults" && ++result_calls == 3) {
      f.athena.query_results_body = MockAthena::QueryResultsPage(
          {MockAthena::JsonRow({"3"}, {}, false)}, {{"id", "bigint", 19, 0}, {"name", "varchar", 2147483647, 0}});
    }
  };
  const auto error = f.t.QueryError("SELECT * FROM athena_query('ath', 'SELECT id, name FROM sales.orders')");
  f.athena.on_rpc = nullptr;
  Check(Contains(error,
                 "row 2 of the GetQueryResults pages of execution qid-1 carries 1 values where 2 columns were "
                 "described"),
        "page one carried the header row and one data row, so the narrow row opening page two is row 2 of the whole "
        "result, numbered as the file's lines are: " +
            error);
  Check(result_calls == 3, "the describe call and two pages were asked");
}

FED_TEST(CsvFallbackKeepsTheEngineAPollReportedOnce) {
  DuckDbBucketFixture f;
  f.athena.effective_engine_override = "Athena engine version 3";
  f.athena.running_polls = 1;
  int polls = 0;
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &request) {
    if (op == "StartQueryExecution") {
      polls = 0;
      f.athena.query_execution_body.clear();
    }
    if (op == "GetQueryExecution" && ++polls == 2) {
      f.athena.query_execution_body =
          "{\"QueryExecution\":{\"Status\":{\"State\":\"SUCCEEDED\"},\"ResultConfiguration\":{\"OutputLocation\":"
          "\"s3://results-bucket/prefix/" +
          MockAthena::Field(request.body, "QueryExecutionId") + ".csv\"}}}";
    }
  };
  const auto error = f.t.QueryError("SELECT count(*) FROM athena_query('ath', 'SELECT id FROM sales.orders')");
  Check(Contains(error, "ran on 'Athena engine version 3'") && f.athena.S3Gets().empty(),
        "the first poll reported engine version 3 and the final poll omitted the engine: the reported engine stays, "
        "so the result is refused unread: " +
            error);
}

FED_TEST(CsvResultRunOnEngineVersion3IsRefusedAndArmsTheOverride) {
  DuckDbBucketFixture f;
  f.athena.effective_engine_override = "Athena engine version 3";
  const auto error = f.t.QueryError(COUNT_ORDERS);
  Check(Contains(error,
                 "execution qid-1 ran on 'Athena engine version 3' because workgroup 'primary' moved to that "
                 "engine after this catalog was attached to 'DuckDB'") &&
            Contains(error, "the result is not read") &&
            Contains(error, "names EngineVersion 'DuckDB' on every statement it submits"),
        "a statement the catalog submitted without an engine that Athena ran on engine version 3 is refused before "
        "its result is read, naming the workgroup move and the override that now arms: " +
            error);
  Check(f.athena.Submissions().size() == 1 && f.athena.Submissions()[0].engine_version.empty() &&
            f.athena.S3Gets().empty() && f.athena.Count("GetQueryResults") == 0,
        "the statement went out unnamed and nothing was read");
  f.athena.effective_engine_override.clear();
  CheckEq(f.t.Scalar(COUNT_ORDERS), "3", "the statement run again reads");
  Check(f.athena.Submissions().size() == 2 && f.athena.Submissions()[1].engine_version == "DuckDB" &&
            f.athena.S3Gets().size() == 1,
        "and every submission from then on names DuckDB, as a catalog attached on an engine version 3 "
        "workgroup does");
  const auto hidden = AthenaQueryOf(BehindNestedComments("INSERT INTO sales.orders (id) VALUES (9)"));
  Check(Contains(f.t.QueryError(hidden), "is not a read under both") && f.athena.Submissions().size() == 2,
        "the two-engine read guard follows the workgroup's engine from then on, as after a rediscovery");
}

FED_TEST(CsvFallbackTransportFollowsTheRoutedEngineWhenNoneIsReported) {
  DuckDbBucketFixture unreported;
  unreported.athena.query_execution_body =
      "{\"QueryExecution\":{\"Status\":{\"State\":\"SUCCEEDED\"},\"ResultConfiguration\":{\"OutputLocation\":"
      "\"s3://results-bucket/prefix/qid-1.csv\"}}}";
  unreported.athena.s3_status = 403;
  CheckEq(unreported.t.Scalar("SELECT count(*) FROM athena_query('ath', 'SELECT id FROM sales.orders')"), "3",
          "an execution reporting no engine falls back as the routed engine, DuckDB, does: through the pages");
  CheckRowsCameThroughGetQueryResults(unreported.athena, 1, 2, "the routed engine decides when none is reported");
}

FED_TEST(CsvDuckDbBucketFallbackFailureIsOneLine) {
  DuckDbBucketFixture f;
  f.athena.s3_status = 403;
  int result_calls = 0;
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
    if (op == "GetQueryResults" && ++result_calls == 2) {
      f.athena.override_op["GetQueryResults"] =
          FakeResponse::Error(400, "InvalidRequestException", "mock refusing the pages");
    }
  };
  auto error = f.t.QueryError("SELECT count(*) FROM ath.sales.orders");
  f.athena.on_rpc = nullptr;
  Check(
      Contains(error, "execution qid-1: S3 denied the result object s3://results-bucket/prefix/qid-1.csv" + S3_DENIED +
                          ", so its rows were requested through athena:GetQueryResults, which failed: "
                          "athena:GetQueryResults to https://athena.us-east-1.amazonaws.com answered HTTP 400 "
                          "InvalidRequestException: mock refusing the pages") &&
          FedPrefixCount(error) == 1,
      "a page failure is one line naming the denial, the route and the service's answer, prefixed once: " + error);
  f.athena.override_op.clear();
  EncryptResults(f.athena, "CSE_KMS", TEST_KMS_KEY);
  f.athena.query_results_body = MockAthena::QueryResultsPage({MockAthena::JsonRow({"id"}, {}, false)},
                                                             {{"id", "bigint", 19, 0}}, MockAthena::Token(7));
  error = f.t.QueryError("SELECT count(*) FROM ath.sales.orders");
  Check(Contains(error, "client-side encrypted") &&
            Contains(error,
                     "which failed: the GetQueryResults pages of execution qid-2 returned the NextToken "
                     "they were asked with, so the pages would never end. Change the workgroup's "
                     "result encryption"),
        "a repeated NextToken ends the read, and the remedy follows as its own sentence: " + error);
}

FED_TEST(CsvFallbackBinaryCellsDecodeAsTheWriterEngineRenders) {
  DuckDbBucketFixture duck;
  EncryptResults(duck.athena, "CSE_KMS", TEST_KMS_KEY);
  const string blob = "SELECT hex(b) FROM athena_query('ath', 'SELECT ''a\\x00\\xFFb''::BLOB AS b')";
  CheckEq(duck.t.Scalar(blob), "6100FF62",
          "a customer-bucket result read through GetQueryResults carries the file's text, so a DuckDB BLOB "
          "arrives as that engine's escapes and decodes as the file route decodes it");
  CheckRowsCameThroughGetQueryResults(duck.athena, 0, 2, "a DuckDB BLOB through the pages");
  EncryptResults(duck.athena, "");
  CheckEq(duck.t.Scalar(blob), "6100FF62", "the same column read from the S3 file decodes the same escapes");
}

FED_TEST(CsvManagedStorageTakesTheArrowRoute) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  AttachAthena(t);
  CheckEq(t.Scalar(COUNT_ORDERS), "3", "a DuckDB result on managed storage is read through the Arrow result stream");
  Check(athena.StreamGets().size() == 1 && athena.S3Gets().empty(),
        "its one execution reads that stream, so the CSV route is not asked for it");
}

FED_TEST(CsvFallbackFragmentScannedTwiceInOneStatement) {
  const string twice =
      "WITH q AS NOT MATERIALIZED (SELECT id FROM athena_query('ath', 'SELECT id FROM sales.orders')) SELECT count(*) "
      "FROM q a, q b";
  DuckDbBucketFixture paged;
  paged.athena.s3_status = 403;
  CheckEq(paged.t.Scalar(twice), "9", "one denied fragment scanned twice in one statement pages twice");
  Check(paged.athena.Submissions().size() == 1, "one execution shared by both scans");
  CheckRowsCameThroughGetQueryResults(paged.athena, 2, 3,
                                      "each scan opens its own cursor: the describe call, then a first page per scan");
  AttachedWorkGroup streamed(true);
  CheckEq(streamed.t.Scalar(twice), "9", "the same statement over the Arrow stream");
  Check(streamed.athena.Submissions().size() == 1 && streamed.athena.StreamGets().size() == 1,
        "the engine materializes the CTE, so one scan reads the one execution's stream for both references: " +
            std::to_string(streamed.athena.Submissions().size()) + " submissions, " +
            std::to_string(streamed.athena.StreamGets().size()) + " stream reads");
}

FED_TEST(CsvDuckDbBucketFallbackThrottledPageIsRetried) {
  DuckDbBucketFixture f;
  f.t.Query("CALL enable_logging('athena')");
  f.athena.s3_status = 403;
  const string statement = "SELECT count(*) FROM athena_query('ath', 'SELECT id FROM sales.orders')";
  CheckEq(f.t.Scalar(statement), "3", "the fallback read without a throttle");
  const auto untouched = f.athena.Count("GetQueryResults");
  f.t.http->ClearRequests();
  int result_calls = 0;
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
    if (op != "GetQueryResults") {
      return;
    }
    if (++result_calls == 2) {
      f.athena.SetOverride(op, FakeResponse::Error(400, "TooManyRequestsException", "Rate exceeded"));
    } else {
      f.athena.ClearOverride(op);
    }
  };
  CheckEq(f.t.Scalar(statement), "3", "a throttled call is sent again and the statement completes");
  f.athena.on_rpc = nullptr;
  Check(f.athena.Count("GetQueryResults") == untouched + 1 && RetryLogLines(f.t).size() == 1,
        "the untouched read's calls plus the one retry: " + std::to_string(f.athena.Count("GetQueryResults")) +
            " calls against " + std::to_string(untouched) + ", " + Joined(RetryLogLines(f.t)));
}

FED_TEST(CsvResultObjectIsReadWithASignedRangedGet) {
  DuckDbBucketFixture f;
  CheckEq(f.t.Scalar("SELECT count(*) FROM athena_query('ath', 'SELECT id FROM sales.orders')"), "3",
          "a small object reads in one ranged GET");
  const auto ranges = f.athena.S3Ranges();
  Check(ranges.size() == 1 && ranges[0] == "bytes=0-262143",
        "the GET asked for the first 256 KiB by Range: " + Joined(ranges));
  for (const auto &request : f.t.http->Requests()) {
    if (request.type == duckdb::RequestType::GET_REQUEST) {
      Check(Contains(request.Header("Authorization"), "range;"),
            "the Range header is signed: " + request.Header("Authorization"));
    }
  }
  int status = 0;
  f.athena.shape_s3 = [&](FakeResponse &response, const RecordedRequest &, duckdb::idx_t) { status = response.status; };
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "a whole-table scan reads the same way");
  Check(status == 206, "and S3 answered the range with 206");
}

FED_TEST(CsvFetchSizeAdaptsRangesAndIsReadForEachExecution) {
  DuckDbBucketFixture f;
  f.athena.csv_body = FixedWidthCsv(50000, 64);
  CheckEq(f.t.Scalar("SELECT value FROM duckdb_settings() WHERE name = '" + FETCH_SETTING + "'"), "0",
          "zero selects the default row target");
  f.t.Query("PREPARE p AS " + COUNT_FIXED_CSV);
  const struct {
    duckdb::idx_t rows;
    const char *second_range;
  } cases[] = {{0, "bytes=262144-902143"},
               {20000, "bytes=262144-1542143"},
               {1, "bytes=262144-524287"},
               {10000, "bytes=262144-902143"}};
  for (const auto &c : cases) {
    FetchSize(f.t, c.rows);
    const auto before = f.athena.S3Ranges().size();
    CheckEq(f.t.Scalar("EXECUTE p"), "50000", "every row arrives with target " + std::to_string(c.rows));
    const auto ranges = f.athena.S3Ranges();
    Check(ranges.size() > before + 1 && ranges[before] == "bytes=0-262143" && ranges[before + 1] == c.second_range,
          "each execution starts small and adapts to its row target: " + Joined(ranges));
  }
}

FED_TEST(CsvFetchSizeRejectsInvalidValuesAtSet) {
  DuckDbBucketFixture f;
  FetchSize(f.t, 1000000);
  CheckEq(f.t.Scalar("SELECT current_setting('" + FETCH_SETTING + "')"), "1000000", "the upper bound is accepted");
  for (const string value : {"1000001", "9223372036854775808", "18446744073709551615", "NULL"}) {
    const auto error = f.t.QueryError("SET " + FETCH_SETTING + " = " + value);
    Check(Contains(error, "from 0 to 1000000"), value + " is rejected: " + error);
  }
  Check(Contains(f.t.QueryError("SET " + FETCH_SETTING + " = -1"), "out of range"), "negative targets are rejected");
  CheckEq(f.t.Scalar("SELECT current_setting('" + FETCH_SETTING + "')"), "1000000",
          "failed assignments retain the previous setting");
}

FED_TEST(CsvAdaptiveRangesStopGrowingAtTenMebibytes) {
  DuckDbBucketFixture f;
  f.athena.csv_body = FixedWidthCsv(200000, 64);
  FetchSize(f.t, 1000000);
  CheckEq(f.t.Scalar(COUNT_FIXED_CSV), "200000", "the largest row target preserves every row");
  const auto ranges = f.athena.S3Ranges();
  Check(ranges.size() == 3 && ranges[0] == "bytes=0-262143" && ranges[1] == "bytes=262144-10747903" &&
            ranges[2] == "bytes=10747904-12800011",
        "the second range is capped at 10 MiB and the last at the remaining bytes: " + Joined(ranges));
}

FED_TEST(CsvAdaptiveRangesShrinkWhenRowsGetSmaller) {
  DuckDbBucketFixture f;
  f.athena.csv_body = FixedWidthCsv(4096, 64) + FixedWidthCsv(40000, 32).substr(12);
  CheckEq(f.t.Scalar(COUNT_FIXED_CSV), "44096", "changing row widths preserve all rows");
  const auto ranges = f.athena.S3Ranges();
  Check(ranges.size() >= 3 && ranges[0] == "bytes=0-262143" && ranges[1] == "bytes=262144-902143" &&
            ranges[2] == "bytes=902144-1222143",
        "the next range shrinks from 640000 to 320000 bytes when rows become half as wide: " + Joined(ranges));
}

FED_TEST(CsvFetchSizeDoesNotSizeMetadataSidecars) {
  DuckDbBucketFixture f;
  for (const auto rows : {1, 1000000}) {
    TypeTheNextFromTheSidecar(f.athena);
    FetchSize(f.t, rows);
    const auto before = f.athena.S3Ranges().size();
    CheckEq(f.t.Scalar("SELECT typeof(d) FROM athena_query('ath', " + Quoted(SIX_COLUMNS) + ") LIMIT 1"), "DOUBLE",
            "the metadata sidecar still types the result");
    const auto ranges = f.athena.S3Ranges();
    const auto gets = f.athena.S3Gets();
    Check(ranges.size() == before + 2 && Contains(gets[before], ".metadata") && ranges[before] == "bytes=0-67108863" &&
              !Contains(gets[before + 1], ".metadata") && ranges[before + 1] == "bytes=0-262143",
          "the row target controls neither metadata ranges nor the initial CSV range: " + Joined(ranges));
  }
}

FED_TEST(CsvMultibyteCharacterSplitAtTheInitialBlockBoundaryIsReadWhole) {
  DuckDbBucketFixture f;
  const duckdb::idx_t block = 262144;
  string csv = "\"x\",\"s\",\"d\"\n";
  const string filler = "\"1\",\"a\",\"1.5\"\n";
  while (csv.size() + filler.size() + 64 < block) {
    csv += filler;
  }
  const string lead = "\"2\",\"";
  const string s = string(block - 1 - csv.size() - lead.size(), 'a') + "\xE2\x82\xAC" + "z";
  csv += lead + s + "\",\"1.5\"\n";
  f.athena.csv_body = csv;
  CheckEq(f.t.Scalar("SELECT max(s) FROM athena_query('ath', 'SELECT 1 AS x, ''s'' AS s, 1.5 AS d')"), s,
          "a UTF-8 character split across blocks is returned whole");
  const auto ranges = f.athena.S3Ranges();
  Check(ranges.size() == 2 && ranges[0] == FirstBlockRange(block) &&
            ranges[1] == "bytes=" + std::to_string(block) + "-" + std::to_string(csv.size() - 1),
        "the boundary splits the character: " + Joined(ranges));
}

FED_TEST(CsvIncompleteMultilineRowDoublesTheNextRange) {
  DuckDbBucketFixture f;
  const string payload(2000000, '\n');
  f.athena.csv_body = "\"x\",\"s\",\"d\"\n\"1\",\"" + payload + "\",\"1.5\"\n";
  FetchSize(f.t, 1);
  CheckEq(f.t.Scalar("SELECT length(s) FROM athena_query('ath', 'SELECT 1 AS x, '''' AS s, 1.5 AS d')"), "2000000",
          "newlines inside a quoted field are not completed rows");
  const auto ranges = f.athena.S3Ranges();
  Check(ranges.size() == 4 && ranges[0] == "bytes=0-262143" && ranges[1] == "bytes=262144-524287" &&
            ranges[2] == "bytes=524288-1048575" && ranges[3] == "bytes=1048576-2000024",
        "after the header, blocks with no complete row grow from 256 to 512 KiB to 1 MiB: " + Joined(ranges));
}

FED_TEST(CsvAdaptiveRangeIsUnchangedWhenRetried) {
  DuckDbBucketFixture f;
  f.athena.csv_body = FixedWidthCsv(15000, 64);
  bool truncated = false;
  f.athena.shape_s3 = [&](FakeResponse &response, const RecordedRequest &request, duckdb::idx_t) {
    if (!truncated && request.Header("Range") == "bytes=262144-902143") {
      response.body.pop_back();
      truncated = true;
    }
  };
  CheckEq(f.t.Scalar(COUNT_FIXED_CSV), "15000", "a retried adaptive block neither duplicates nor loses rows");
  const auto ranges = f.athena.S3Ranges();
  Check(truncated && ranges.size() == 4 && ranges[0] == "bytes=0-262143" && ranges[1] == "bytes=262144-902143" &&
            ranges[2] == ranges[1] && ranges[3] == "bytes=902144-960011",
        "the incomplete block is retried in full before the next range is sized: " + Joined(ranges));
}

FED_TEST(CsvObjectStreamReadsInRangedBlocks) {
  DuckDbBucketFixture f;
  const string object(BLOCKS_OBJECT);
  f.athena.s3_objects["/results-bucket/prefix/blocks.csv"] = object;
  const duckdb::FederationS3Location location{"results-bucket", "prefix/blocks.csv"};
  for (duckdb::idx_t block = 1; block <= object.size() + 1; block++) {
    const auto before = f.athena.S3Gets().size();
    f.t.InTransaction([&](duckdb::ClientContext &context) {
      duckdb::FederationS3ObjectStream stream(context, StreamConfig(), location, block);
      CheckEq(ReadAll(stream), object, "blocks of " + std::to_string(block) + " bytes reproduce the object");
      const auto expected = (object.size() + block - 1) / block;
      Check(f.athena.S3Gets().size() - before == expected && stream.Blocks() == expected,
            std::to_string(expected) + " GETs for blocks of " + std::to_string(block));
    });
  }
  const auto ranges = f.athena.S3Ranges();
  Check(ranges.size() > 3 && ranges[0] == "bytes=0-0" && ranges[1] == "bytes=1-1",
        "each block asks for its own byte range: " + ranges[0] + ", " + ranges[1]);
  const auto before = f.athena.S3Gets().size();
  f.t.InTransaction([&](duckdb::ClientContext &context) {
    duckdb::FederationS3ObjectStream lazy(context, StreamConfig(), location, 7);
    std::istream input(&lazy);
    char first[10];
    input.read(first, 10);
    Check(string(first, 10) == object.substr(0, 10) && f.athena.S3Gets().size() - before == 2,
          "ten bytes cost two 7-byte blocks and no more: the object is fetched as it is consumed");
    f.athena.s3_objects["/results-bucket/prefix/empty.csv"] = "";
    duckdb::FederationS3ObjectStream empty(context, StreamConfig(),
                                           duckdb::FederationS3Location{"results-bucket", "prefix/empty.csv"}, 7);
    Check(ReadAll(empty).empty() && f.athena.S3Gets().size() - before == 3,
          "an empty object, which S3 answers with 416 to any range, reads as empty after one GET");
  });
}

FED_TEST(CsvObjectStreamStopsAfterTheConsumedBlock) {
  for (const bool interrupted : {false, true}) {
    DuckDbBucketFixture f;
    f.athena.s3_objects["/results-bucket/prefix/limited.csv"] = "a\nb\nc\n";
    f.t.InTransaction([&](duckdb::ClientContext &context) {
      duckdb::FederationS3ObjectStream stream(context, StreamConfig(),
                                              duckdb::FederationS3Location{"results-bucket", "prefix/limited.csv"}, 4);
      std::istream input(&stream);
      string row;
      std::getline(input, row);
      CheckEq(row, "a", "the header is in the first block");
      std::getline(input, row);
      CheckEq(row, "b", "the requested row is in the first block");
      stream.RecordRow();
      if (interrupted) {
        f.t.con.Interrupt();
      }
    });
    Check(f.athena.S3Gets().size() == 1, string(interrupted ? "an interrupted" : "an early-exit") +
                                             " reader is destroyed without fetching the unconsumed block");
  }
}

FED_TEST(CsvObjectStreamDenialIsTypedOnTheFirstBlockOnly) {
  DuckDbBucketFixture f;
  f.athena.s3_objects["/results-bucket/prefix/blocks.csv"] = BLOCKS_OBJECT;
  const duckdb::FederationS3Location location{"results-bucket", "prefix/blocks.csv"};
  auto typed_denial = [&](duckdb::idx_t denied_offset) {
    f.athena.shape_s3 = [denied_offset](FakeResponse &response, const RecordedRequest &request, duckdb::idx_t) {
      if (RangeOffset(request.Header("Range")) == denied_offset) {
        response = MockAthena::S3Error(403, "AccessDenied");
      }
    };
    bool typed = false;
    string error;
    f.t.InTransaction([&](duckdb::ClientContext &context) {
      duckdb::FederationS3ObjectStream stream(context, StreamConfig(), location, 7);
      try {
        ReadAll(stream);
      } catch (duckdb::FederationS3AccessDenied &) {
        typed = true;
      } catch (std::exception &ex) {
        error = ex.what();
      }
    });
    f.athena.shape_s3 = nullptr;
    return typed ? string("typed") : error;
  };
  CheckEq(typed_denial(0), "typed", "a denial on the first block is the typed exception the fallback catches at open");
  Check(Contains(typed_denial(7), "GetObject answered HTTP 403"),
        "a denial on a later block, after rows may have been handed out, is the plain S3 failure and not the "
        "typed exception, so the fallback is never attempted mid-read");
}

namespace {

struct RangedBlocksRead {
  DuckDbBucketFixture f;
  const string object = BLOCKS_OBJECT;
  const duckdb::FederationS3Location location{"results-bucket", "prefix/blocks.csv"};
  RangedBlocksRead() { f.athena.s3_objects["/results-bucket/prefix/blocks.csv"] = object; }
  void Refused(const string &failure, duckdb::idx_t gets, const string &why) {
    auto read = [&] {
      f.t.InTransaction([&](duckdb::ClientContext &context) {
        duckdb::FederationS3ObjectStream stream(context, StreamConfig(), location, 7);
        ReadAll(stream);
      });
    };
    const auto before = f.athena.S3Gets().size();
    CheckThrows(read, failure, why);
    Check(f.athena.S3Gets().size() == before + gets, why + ": " + std::to_string(gets) + " GETs in all");
  }
};

}

FED_TEST(CsvObjectStreamRefusesAnswersThatDoNotMatchTheRange) {
  RangedBlocksRead r;
  r.f.athena.shape_s3 = [](FakeResponse &response, const RecordedRequest &request, duckdb::idx_t) {
    if (RangeOffset(request.Header("Range")) == 7) {
      response = MockAthena::S3Error(416, "InvalidRange");
    }
  };
  r.Refused("truncated or replaced while being read", 2, "a later block that S3 no longer has fails at once");
  r.f.athena.shape_s3 = [](FakeResponse &response, const RecordedRequest &request, duckdb::idx_t) {
    if (RangeOffset(request.Header("Range")) == 0) {
      response = MockAthena::S3Error(416, "SomethingElse");
    }
  };
  r.Refused("GetObject answered HTTP 416", 1,
            "a 416 without S3's InvalidRange code is not taken for the empty object, so an intermediary's 416 "
            "cannot turn a result into zero rows");
  r.f.athena.shape_s3 = [&](FakeResponse &response, const RecordedRequest &request, duckdb::idx_t) {
    if (RangeOffset(request.Header("Range")) == 7) {
      response.SetHeader("Content-Range", "bytes 7-13/" + std::to_string(r.object.size() + 1));
    }
  };
  r.Refused("declared a", 2, "a block declaring another total than the first fails at once");
  r.f.athena.shape_s3 = [&](FakeResponse &response, const RecordedRequest &request, duckdb::idx_t) {
    if (RangeOffset(request.Header("Range")) == 7) {
      response.SetHeader("Content-Range", "bytes 0-6/" + std::to_string(r.object.size()));
    }
  };
  r.Refused("where bytes from 7", 2, "a block starting at another byte than asked is refused");
  r.f.athena.shape_s3 = [&](FakeResponse &response, const RecordedRequest &request, duckdb::idx_t) {
    if (RangeOffset(request.Header("Range")) == 7) {
      response.SetHeader("Content-Range", "bytes 0-6/" + std::to_string(r.object.size()) + "\x01junk");
    }
  };
  r.Refused("Content-Range 'bytes 0-6/" + std::to_string(r.object.size()) + "?junk'", 2,
            "the header is quoted with its control bytes replaced");
  r.f.athena.shape_s3 = [](FakeResponse &response, const RecordedRequest &request, duckdb::idx_t) {
    if (RangeOffset(request.Header("Range")) == 0) {
      response.status = 200;
      response.RemoveHeader("Content-Range");
    }
  };
  r.Refused("where 206 was expected", 1, "a 200 to a range request is not taken for the block");
}

FED_TEST(CsvObjectStreamRefusesBlocksShortOfTheirRangeAndS3Refusals) {
  RangedBlocksRead r;
  r.f.athena.shape_s3 = [](FakeResponse &response, const RecordedRequest &request, duckdb::idx_t) {
    if (RangeOffset(request.Header("Range")) == 7) {
      response.body.pop_back();
      response.SetHeader("Content-Length", std::to_string(response.body.size()));
    }
  };
  r.Refused("after " + ATTEMPTS_TEXT +
                " attempts, last failure: the block at byte 7 delivered 6 bytes where 7 were asked of a",
            1 + RETRY_ATTEMPTS,
            "a block short of its range is retried as a premature end and refused after the policy's attempts");
  r.f.athena.shape_s3 = nullptr;
  r.f.athena.content_length = "999";
  r.Refused(
      "after " + ATTEMPTS_TEXT + " attempts, last failure: the block at byte 0 delivered", RETRY_ATTEMPTS,
      "a block shorter than its Content-Length is retried as a premature end and refused after the policy's attempts");
  r.f.athena.content_length.clear();
  r.f.athena.s3_status = 403;
  r.Refused("GetObject answered HTTP 403", 1, "an S3 refusal is reported with its status");
}

FED_TEST(CsvInterruptBetweenBlocksStopsTheReadWithNoFurtherGet) {
  DuckDbBucketFixture f;
  f.athena.s3_objects["/results-bucket/prefix/blocks.csv"] = BLOCKS_OBJECT;
  f.athena.on_s3 = [&](const RecordedRequest &) {
    if (f.athena.S3Gets().size() == 1) {
      f.t.con.Interrupt();
    }
  };
  CheckThrows(
      [&] {
        f.t.InTransaction([&](duckdb::ClientContext &context) {
          duckdb::FederationS3ObjectStream stream(
              context, StreamConfig(), duckdb::FederationS3Location{"results-bucket", "prefix/blocks.csv"}, 7);
          ReadAll(stream);
        });
      },
      "nterrupt", "a cancel while a block is served stops the read");
  Check(f.athena.S3Gets().size() == 2, "the block being served arrived, the next one was never asked for");
}

FED_TEST(CsvInterruptDuringTheReadStopsTheRowsBeforeTheyAreParsed) {
  DuckDbBucketFixture f;
  f.athena.csv_body = WideCsv(1500) + "\"bad\n";
  f.athena.on_s3 = [&](const RecordedRequest &) { f.t.con.Interrupt(); };
  const string wide = "SELECT 1 AS x, ''s'' AS s, 1.5 AS d";
  auto error = f.t.QueryError("SELECT count(*) FROM athena_query('ath', '" + wide + "')");
  Check(Contains(error, "nterrupt") && !Contains(error, "not the CSV"),
        "athena_query: a cancel that lands while the first block is downloaded is observed before the first chunk is "
        "parsed, so the statement ends interrupted rather than with the parse error of the malformed tail: " +
            error);
  Check(f.athena.S3Gets().size() == 1, "one GET");
  f.athena.csv_body.clear();
  error = f.t.QueryError("SELECT count(*) FROM ath.sales.orders WHERE amount > 15");
  Check(Contains(error, "nterrupt") && f.athena.S3Gets().size() == 2, "a pushed fragment ends interrupted: " + error);
  error = f.t.QueryError("SELECT * FROM ath.sales.orders");
  Check(Contains(error, "nterrupt") && f.athena.S3Gets().size() == 3, "a whole-table scan ends interrupted: " + error);
  TypeTheNextFromTheSidecar(f.athena);
  error = f.t.QueryError("SELECT count(*) FROM athena_query('ath', 'SELECT id FROM sales.orders')");
  Check(Contains(error, "nterrupt") && !Contains(error, "IO Error") && f.athena.S3Gets().size() == 4 &&
            Contains(f.athena.S3Gets().back(), ".metadata"),
        "the sidecar: a cancel during its download stops the statement before the result object is asked for, and "
        "stays an interrupt: " +
            error);
}

FED_TEST(CsvInterruptAsTheSidecarIsOpenedStaysAnInterrupt) {
  DuckDbBucketFixture f;
  f.athena.override_metadata = true;
  InterruptOn(f, "GetQueryResults");
  auto error = f.t.QueryError("SELECT * FROM athena_query('ath', 'SELECT id FROM sales.orders')");
  Check(Contains(error, "nterrupt") && !Contains(error, "could not be read"),
        "a cancel that lands as the sidecar is opened ends the statement interrupted, not with an IO error naming the "
        "sidecar: " +
            error);
  Check(f.athena.S3Gets().empty(), "and the sidecar was never fetched");
}

FED_TEST(CsvPreparedFragmentRunsAnewOnEveryExecute) {
  DuckDbBucketFixture f;
  f.t.Query("PREPARE p AS SELECT hex(b) FROM athena_query('ath', 'SELECT ''\\x00\\xff''::BLOB AS b')");
  CheckEq(f.t.Scalar("EXECUTE p"), "00FF", "the first EXECUTE reads the escapes DuckDB writes for binary");
  f.t.Query("SET athena_engine_version = 'DuckDB'");
  CheckEq(f.t.Scalar("EXECUTE p"), "00FF", "the second EXECUTE, with the engine named, reads the same");
  auto submissions = f.athena.Submissions();
  Check(submissions.size() == 3 && submissions[1].engine_version.empty() && submissions[2].engine_version == "DuckDB",
        "PREPARE submits once to bind, and each EXECUTE submits the statement anew on the engine the setting names "
        "instead of re-reading the PREPARE-time result (" +
            std::to_string(submissions.size()) + " submissions)");
  auto gets = f.athena.S3Gets();
  Check(gets.size() == 2 && Contains(gets[0], "qid-2") && Contains(gets[1], "qid-3"),
        "and each EXECUTE read its own result object");
}

FED_TEST(CsvRouteFollowsTheEngineSettingPerSubmission) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  t.Query("CALL enable_logging('athena')");
  AttachAthena(t);
  const string sql = "SELECT count(*) FROM athena_query('ath', 'SELECT id FROM sales.orders')";
  CheckEq(t.Scalar(sql), "3", "DuckDB on managed storage reads the Arrow stream");
  t.Query("SET athena_engine_version = 'Athena engine version 3'");
  Check(Contains(t.QueryError(sql), "the catalog attached on DuckDB"),
        "the same catalog refuses the next statement while the setting names engine version 3");
  t.Query("RESET athena_engine_version");
  CheckEq(t.Scalar(sql), "3", "and the Arrow stream again after the reset");
  auto bodies = athena.Bodies("StartQueryExecution");
  Check(bodies.size() == 2 && !Contains(bodies[0], "EngineVersion") && !Contains(bodies[1], "EngineVersion"),
        "the first statement's execution, then the execution of the statement bound from its cached schema; neither "
        "carries the engine field and none is for the refused statement");
  Check(athena.StreamGets().size() == 2 && athena.S3Gets().empty(), "both executions use the Arrow result stream");
}

FED_TEST(CsvRoutePollsAtTheStatementsSetting) {
  DuckDbBucketFixture f;
  f.athena.running_polls = PollsToReachCeiling(100);
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "a whole-table read before the SET");
  f.t.Query("SET athena_poll_ms = 100");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the same read after it");
  Check(f.athena.S3Gets().size() == 2 && f.athena.StreamGets().empty(), "both statements read their result object");
  Check(f.athena.Submissions().size() == 2, "one execution per statement");
  const auto second = f.athena.Submissions().back().id;
  Check(
      f.athena.LastPollGapMs(second) >= 100,
      "the CSV route's statement polls at the setting a SET between two statements left: " + PacedAt(f.athena, second));
}

FED_TEST(CsvBindOnlyStatementNeverHandsItsExecutionAcrossAnEngineSwitch) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  AttachAthena(t);
  const string sql = "SELECT count(*) FROM athena_query('ath', 'SELECT id FROM sales.orders')";
  t.Query("EXPLAIN " + sql);
  Check(athena.Submissions().size() == 1 && athena.StreamGets().size() == 1 && athena.S3Gets().empty(),
        "EXPLAIN binds the fragment by opening one schema-only stream, reading no result rows");
  t.Query("SET athena_engine_version = 'Athena engine version 3'");
  Check(Contains(t.QueryError(sql), "the catalog attached on DuckDB") && athena.Submissions().size() == 1,
        "the same statement after the switch is refused before submission, leaving the bind's stream untouched");
  t.Query("RESET athena_engine_version");
  CheckEq(t.Scalar(sql), "3", "after the reset the identical statement answers on the Arrow stream");
  Check(athena.Submissions().size() == 2 && athena.StreamGets().size() == 2 && athena.StreamGets()[1] == "qid-2",
        "from an execution of its own (qid-2): a parked execution never outlives the statement that parked it");
}

FED_TEST(CsvDuckDbOnCustomerBucketKeepsTheFileRoute) {
  DuckDbBucketFixture f;
  f.t.Query("SET athena_engine_version = 'DuckDB'");
  CheckEq(f.t.Scalar("SELECT count(*) FROM athena_query('ath', 'SELECT id FROM sales.orders')"), "3",
          "a statement switched to DuckDB on a workgroup with its own bucket still reads the result file");
  Check(f.athena.S3Gets().size() == 1 && f.athena.StreamGets().empty(),
        "DuckDB with customer-bucket storage reads its S3 result object");
}

FED_TEST(CsvStorageSwitchedToManagedAfterAttachNamesTheReattach) {
  DuckDbBucketFixture f;
  const string sql = "SELECT count(*) FROM athena_query('ath', 'SELECT id FROM sales.orders')";
  CheckEq(f.t.Scalar(sql), "3", "a catalog attached while the workgroup wrote to its bucket reads the result file");
  f.t.Query("PREPARE early AS " + sql);
  auto &wg = f.athena.workgroups["primary"];
  wg.managed_results = true;
  wg.output_location.clear();
  const string advice = duckdb::FederationAthenaResultStorageChangedAdvice("primary", true);
  auto error = f.t.QueryError(sql);
  Check(Contains(error, "reports no S3 result location") && Contains(error, advice) &&
            Contains(error, duckdb::ATHENA_LOCATION_LOST_SINCE_ATTACH) &&
            Contains(error, "and has none now, so Athena keeps its results in managed storage"),
        "the file route names the storage switch and the remedy: " + error);
  error = PreparedError(f.t, "SELECT * FROM athena_query('ath', 'SELECT name FROM sales.orders')");
  Check(duckdb::StringUtil::StartsWith(error, "EXECUTE: ") && Contains(error, advice) &&
            f.athena.Submissions().size() == 5,
        "PREPARE binds from GetQueryResults and submits once; EXECUTE submits again and raises the advice at the "
        "scan: " +
            error);
  Check(f.athena.S3Gets().size() == 1 && f.athena.StreamGets().empty(),
        "nothing more was read before the catalog was re-attached");
  f.t.Query("DETACH ath");
  AttachAthena(f.t);
  CheckEq(f.t.Scalar(sql), "3", "after DETACH and ATTACH the statement reads the Arrow stream");
  CheckEq(f.t.Scalar("EXECUTE early"), "3",
          "and a statement prepared before the switch rebinds against the re-attached catalog");
  Check(f.athena.StreamGets().size() == 2, "both data reads use the result stream");
}

FED_TEST(CsvUnreportedEngineTakesTheRoutedEngineForTheAdvice) {
  DuckDbBucketFixture f;
  f.athena.query_execution_body = "{\"QueryExecution\":{\"Status\":{\"State\":\"SUCCEEDED\"}}}";
  auto error = f.t.QueryError("SELECT * FROM athena_query('ath', 'SELECT id FROM sales.orders')");
  Check(Contains(error, "ran on '' and reports no S3 result location") &&
            Contains(error, duckdb::FederationAthenaResultStorageChangedAdvice("primary", true)),
        "an execution reporting no engine gets the advice of the engine the statement was routed to: " + error);
}

FED_TEST(CsvUnparseableResultLocationIsQuotedNotBlamedOnAStorageSwitch) {
  DuckDbBucketFixture f;
  f.athena.query_execution_body =
      "{\"QueryExecution\":{\"Status\":{\"State\":\"SUCCEEDED\"},\"EngineVersion\":{\"EffectiveEngineVersion\":"
      "\"DuckDB\"},\"ResultConfiguration\":{\"OutputLocation\":\"https://results-bucket/prefix/qid-1.csv\"}}}";
  auto error = f.t.QueryError("SELECT * FROM athena_query('ath', 'SELECT id FROM sales.orders')");
  Check(Contains(error, "reports a result location this extension cannot parse") &&
            Contains(error, "'https://results-bucket/prefix/qid-1.csv' is not an s3://bucket/key location") &&
            !Contains(error, duckdb::ATHENA_REATTACH_REMEDY) && f.athena.S3Gets().empty(),
        "a reported location that is not s3:// is quoted and no storage switch is claimed: " + error);
}

FED_TEST(CsvStorageSwitchedToBucketAfterAttachNamesTheReattach) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  AttachAthena(t);
  const string sql = "SELECT count(*) FROM athena_query('ath', 'SELECT id FROM sales.orders')";
  CheckEq(t.Scalar(sql), "3", "a catalog attached while the workgroup used managed storage reads the Arrow stream");
  WorkGroupOn(athena, "DuckDB", false);
  const string advice = duckdb::FederationAthenaResultStorageChangedAdvice("primary", false);
  auto error = t.QueryError(sql);
  Check(Contains(error, "HTTP 400") && Contains(error, "." + advice) &&
            Contains(error, duckdb::ATHENA_NO_LOCATION_AT_ATTACH) &&
            Contains(error, "writes its results to one now, so the statement ran but its result cannot be read here"),
        "the streamed Arrow route names the storage switch and the remedy on the service's refusal: " + error);
  error = PreparedError(t, "SELECT * FROM athena_query('ath', 'SELECT id FROM sales.orders')");
  Check(
      duckdb::StringUtil::StartsWith(error, "EXECUTE: ") && Contains(error, advice) && athena.Submissions().size() == 3,
      "PREPARE of a statement whose schema is cached submits nothing; EXECUTE submits and raises the advice: " + error);
  error = PreparedError(t, "SELECT * FROM athena_query('ath', 'SELECT name FROM sales.orders')");
  Check(
      duckdb::StringUtil::StartsWith(error, "PREPARE: ") && Contains(error, advice) && athena.Submissions().size() == 4,
      "PREPARE of a statement with no cached schema runs it for its schema and raises the advice itself: " + error);
  Check(athena.S3Gets().empty(), "nothing was read from S3 before the catalog was re-attached");
  t.Query("DETACH ath");
  AttachAthena(t);
  CheckEq(t.Scalar(sql), "3", "after DETACH and ATTACH the statement reads the result file");
  Check(athena.S3Gets().size() == 1, "from S3");
}

FED_TEST(CsvStorageSwitchAdviceOnlyAccompaniesLocationRefusals) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  AttachAthena(t);
  const string sql = "SELECT count(*) FROM athena_query('ath', 'SELECT id FROM sales.orders')";
  athena.stream_status = 400;
  athena.stream_error_body = "{\"Message\":\"refused for another reason\"}";
  auto error = t.QueryError(sql);
  Check(Contains(error, "HTTP 400") && !Contains(error, duckdb::ATHENA_NO_LOCATION_AT_ATTACH),
        "a refusal of a managed execution, which reports no location, carries no switch advice: " + error);
  WorkGroupOn(athena, "DuckDB", false);
  const string advice = duckdb::FederationAthenaResultStorageChangedAdvice("primary", false);
  error = t.QueryError(sql);
  Check(Contains(error, "answered HTTP 400") && Contains(error, advice),
        "once the workgroup writes to a location, the same refusal carries the switch advice: " + error);
  athena.stream_status = 403;
  athena.stream_error_body = "{\"__type\":\"ExpiredTokenException\",\"Message\":\"token expired\"}";
  error = t.QueryError(sql);
  Check(Contains(error, "whose session token has expired") && !Contains(error, advice),
        "a credential failure on the switched catalog names the credential alone: " + error);
  athena.stream_status = 500;
  athena.stream_error_body = "{\"Message\":\"internal error\"}";
  error = t.QueryError(sql);
  Check(Contains(error, "HTTP 500") && !Contains(error, advice),
        "a failure other than the service's refusal is not blamed on the switch: " + error);
}

FED_TEST(CsvTextResultHasNoHeaderAndFallsBackToTabs) {
  DuckDbBucketFixture f;
  f.athena.result_extension = ".txt";
  f.athena.statement_type = "UTILITY";
  f.athena.csv_body = "k1\tv1\nk2\tv2\n";
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', 'SELECT ''k'' AS k, ''v'' AS v')")), "k1|v1;k2|v2",
          "a .txt result carries no header row and its tab-delimited lines are read");
  f.athena.csv_body = "\"a\tb\nc\td\n";
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', 'SELECT ''k'' AS k, ''v'' AS v')")), "\"a|b;c|d",
          "a plain-text line that happens to start with a quote is read as text, not swallowed by a CSV attempt");
  f.athena.csv_body = "k1\tv1\textra\n";
  auto error = f.t.QueryError("SELECT * FROM athena_query('ath', 'SELECT ''k'' AS k, ''v'' AS v')");
  Check(Contains(error, "is not the tab-delimited text Athena writes") && Contains(error, "execution qid-"),
        "a plain-text line with the wrong field count is refused naming the query, as a CSV line is: " + error);
  f.athena.csv_body = "Fragment 0\n\nFragment 1\n";
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', 'SELECT ''plan'' AS p')")), "Fragment 0;;Fragment 1",
          "an empty plain-text line of a one-column result is an empty row, as a plan's blank line");
}

FED_TEST(CsvExplainTextResultSkipsItsHeaderRow) {
  DuckDbBucketFixture f;
  f.athena.result_extension = ".txt";
  f.athena.substatement_type = "EXPLAIN";
  f.athena.csv_body = "Query Plan\nFragment 0 [SINGLE]\n    Output layout: [expr]\n";
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', 'SELECT ''plan'' AS QueryPlan')")),
          "Fragment 0 [SINGLE];    Output layout: [expr]",
          "an EXPLAIN .txt result skips its Query Plan header row and reads the plan lines as text");
}

FED_TEST(CsvMalformedLineIsRefused) {
  DuckDbBucketFixture f;
  f.athena.csv_body = "\"id\",\"name\"\n\"1\",\"ann\"\nbogus,\"x\"\n";
  auto error = f.t.QueryError("SELECT * FROM athena_query('ath', 'SELECT id, name FROM sales.orders')");
  Check(Contains(error, "not the CSV Athena writes"), "a line that is not quoted CSV is refused: " + error);
  f.athena.csv_body = "\"id\",\"name\"\n\"1\",\"ann\"\n\"2\",\"bob\",\"extra\"\n";
  error = f.t.QueryError("SELECT * FROM athena_query('ath', 'SELECT id, name FROM sales.orders')");
  Check(Contains(error, "not the CSV Athena writes"), "a CSV line with too many fields is refused: " + error);
  f.athena.csv_body = "\"id\"\n\"not a number\"\n";
  error = f.t.QueryError("SELECT * FROM athena_query('ath', 'SELECT id FROM sales.orders')");
  Check(Contains(error, "could not be read as BIGINT"), "a cell that does not cast names its column: " + error);
  f.athena.csv_body = "\"id\"\n\"1\"\nbogus\n";
  error = f.t.QueryError("SELECT * FROM athena_query('ath', 'SELECT id FROM sales.orders')");
  Check(Contains(error, "not the CSV Athena writes"),
        "an unquoted line of a one-column .csv result is refused, not read as a tab-delimited row: " + error);
  f.athena.s3_objects["/results-bucket/prefix/qid-" + std::to_string(f.athena.Submissions().size() + 1) + ".csv"] = "";
  error = f.t.QueryError("SELECT * FROM athena_query('ath', 'SELECT id FROM sales.orders')");
  Check(Contains(error, "is empty where a header row of 1 columns was expected"),
        "an empty result object is refused where a header row was due: " + error);
  f.athena.csv_body = "\"id\",\"name\"\n\"1\",\"ann\"\n\"2\"\n";
  error = f.t.QueryError("SELECT * FROM athena_query('ath', 'SELECT id, name FROM sales.orders')");
  Check(Contains(error, "not the CSV Athena writes"),
        "a short row is refused instead of repeating the previous row's trailing cells: " + error);
}

FED_TEST(CsvHeaderRowNamesDoNotOverrideMetadata) {
  DuckDbBucketFixture f;
  const string sql = "SELECT * FROM athena_query('ath', 'SELECT id, name FROM sales.orders')";
  f.athena.csv_body = "\"id\",\"label\"\n\"1\",\"ann\"\n";
  CheckEq(ColumnNames(f.t, sql), "id;name", "column names come from the result metadata");
  CheckEq(Joined(f.t.Rows(sql)), "1|ann", "cells are read by position when header names differ");
  f.athena.csv_body = "\"id\",\"name\",\"total\",\"day\"\n\"1\",\"ann\",\"1.00\",\"2026-01-01\"\n";
  NoPushdown(f.t);
  CheckEq(ColumnNames(f.t, "SELECT * FROM ath.sales.orders"), "id;name;amount;day",
          "a whole-table scan keeps the catalog's column names");
  CheckEq(std::to_string(f.t.Rows("SELECT * FROM ath.sales.orders").size()), "1",
          "a whole-table scan reads cells when header names differ");
}

FED_TEST(CsvHeaderRowConsumesOneCompleteRecord) {
  {
    FedTestDB t;
    MockAthena athena(t);
    WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, false);
    FastPolling(t);
    AttachAthena(t);
    const string sql = "SELECT * FROM athena_query('ath', 'SELECT 1 AS id, ''ann'' AS name')";
    athena.csv_body = "\"line\nbreak\",\"quoted\"\"label\"\r\n\"1\",\"ann\"\r\n\"2\",\"bob\"\r\n";
    CheckEq(ColumnNames(t, sql), "id;name", "multiline and escaped header labels do not rename columns");
    CheckEq(Joined(t.Rows(sql)), "1|ann;2|bob", "exactly one complete header record is consumed");
    athena.csv_body = "\"line\nbreak\",\"label\"\n";
    CheckEq(Joined(t.Rows(sql)), "", "a complete header without data is an empty result");
    for (const auto &header : {"id,name\n", "\"id\"\n", "\"id\",\"name\",\"extra\"\n", "\"unterminated"}) {
      athena.csv_body = header;
      const auto error = t.QueryError(sql);
      Check(Contains(error, "header row") && Contains(error, "quoted fields"),
            "a malformed or wrong-width header is refused: " + error);
    }
  }
}

FED_TEST(CsvBinaryStorageFollowsEngineAndBucket) {
  DuckDbBucketFixture f;
  CheckEq(f.t.Scalar("SELECT hex(b) FROM athena_query('ath', 'SELECT ''a\\x00\\xffb''::BLOB AS b')"), "6100FF62",
          "a customer-bucket result on the DuckDB engine is read from S3 as CSV with binary as DuckDB escapes");
  Check(f.athena.S3Gets().size() == 1 && f.athena.StreamGets().empty(),
        "the DuckDB customer-bucket route is the S3 object");
  CheckEq(Joined(f.t.Rows("SELECT name FROM ath.sales.orders WHERE id = 2")), "bob",
          "a statement on that workgroup is pushed in the DuckDB dialect and read from its result object");
  Check(f.athena.S3Gets().size() == 2 && Contains(f.athena.LastQuery(), "WHERE"),
        "the fragment carried the filter and its result came from S3: " + f.athena.LastQuery());
}

FED_TEST(CsvBlobSpellingTypesADuckDbBucketColumn) {
  DuckDbBucketFixture f;
  f.athena.override_metadata = true;
  MockColumnInfo blob;
  blob.name = "b";
  blob.type = "blob";
  f.athena.metadata = {blob};
  CheckEq(f.t.Scalar("SELECT typeof(b) || ':' || hex(b) FROM athena_query('ath', 'SELECT ''\\x00\\xff''::BLOB AS b')"),
          "BLOB:00FF", "the engine's own 'blob' spelling in ColumnInfo types the column BLOB and decodes its escapes");
}

FED_TEST(CsvDuckDbCatalogSwitchedToV3IsRefusedOnEveryPath) {
  FedTestDB t;
  MockAthena athena(t);
  auto &wg = athena.workgroups["primary"];
  wg.managed_results = false;
  wg.output_location = "s3://results-bucket/prefix/";
  MockTable tagged;
  tagged.name = "tagged";
  tagged.columns = {{"id", "int"}, {"tags", "array<string>"}};
  athena.AddTable("v4db", tagged, "SELECT 1 AS id, ['a,b', 'c'] AS tags");
  FastPolling(t);
  AttachAthena(t);
  CheckEq(t.Scalar("SELECT data_type FROM duckdb_columns() WHERE database_name = 'ath' AND column_name = 'tags'"),
          "VARCHAR[]", "a catalog attached to DuckDB declares the nested column as the engine returns it");
  CheckEq(t.Scalar("SELECT len(tags) FROM ath.v4db.tagged"), "2", "and reads it as a list from the bucket's CSV");
  t.Query("SET athena_engine_version = 'Athena engine version 3'");
  for (const string sql : {"SELECT tags FROM ath.v4db.tagged",
                           "SELECT typeof(tags) FROM athena_query('ath', 'SELECT tags FROM v4db.tagged')",
                           "SELECT CAST(id AS UHUGEINT) FROM ath.v4db.tagged"}) {
    Check(Contains(t.QueryError(sql), "the catalog attached on DuckDB"),
          "a pushed fragment, athena_query and a whole-table scan are refused before submission: " + sql);
  }
  Check(athena.Submissions().size() == 1, "nothing was submitted for the refused statements");
  t.Query("RESET athena_engine_version");
  CheckEq(t.Scalar("SELECT len(tags) FROM ath.v4db.tagged"), "2", "and the list reads again after the reset");
}

FED_TEST(CsvMixedRouteRefusesEveryStatement) {
  DuckDbBucketFixture f;
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders WHERE amount > 15"), "2",
          "a filter is pushed in the DuckDB dialect on the engine the catalog was attached to");
  f.t.Query("SET athena_engine_version = 'Athena engine version 3'");
  const auto before = f.athena.Submissions().size();
  for (const string sql :
       {"SELECT count(*) FROM ath.sales.orders WHERE amount > 15",
        "SELECT count(*) FROM ath.sales.orders WHERE CAST(id AS UHUGEINT) > 0",
        "SELECT count(*) FROM athena_query('ath', 'SELECT * FROM sales.orders WHERE amount > 15')"}) {
    const auto error = f.t.QueryError(sql);
    Check(Contains(error, "runs statements on DuckDB only, so the catalog attached on DuckDB") &&
              Contains(error, "RESET athena_engine_version"),
          "a pushed fragment, a whole-table read and athena_query alike are refused, naming the way out: " + error);
  }
  Check(f.athena.Submissions().size() == before, "and nothing was submitted for them");
}

FED_TEST(CsvEngineGuardFollowsTheSettingOnEveryPath) {
  DuckDbBucketFixture f;
  const string pushed = "SELECT count(*) FROM ath.sales.orders WHERE amount > 15";
  CheckEq(f.t.Scalar(pushed), "2", "setting unset: the fragment is pushed and runs on the workgroup's engine");
  f.t.Query("SET athena_engine_version = 'DuckDB'");
  CheckEq(f.t.Scalar(pushed), "2", "setting equal to the ATTACH engine: the fragment runs");
  f.t.Query("SET athena_engine_version = 'Athena engine version 3'");
  Check(Contains(f.t.QueryError(pushed), "the catalog attached on DuckDB"),
        "setting naming the other engine: the fragment is refused");
  f.t.Query("RESET athena_engine_version");
  CheckEq(f.t.Scalar(pushed), "2", "RESET between statements: the next fragment runs again");
  Check(f.athena.Submissions().size() == 3, "three submissions, none for the refused statement");
  f.t.Query("DETACH ath");
  AttachAthena(f.t, "EngineVersion 'DuckDB'");
  f.t.Query("SET athena_engine_version = 'Athena engine version 3'");
  CheckEq(f.t.Scalar(pushed), "2", "an EngineVersion option pins the catalog: the setting never reaches the guard");
  Check(f.athena.Submissions().size() == 4 && f.athena.Submissions().back().engine_version == "DuckDB",
        "and the pinned engine rides that submission");
}

FED_TEST(CsvEngineGuardAcrossTheStatementLifecycle) {
  DuckDbBucketFixture f;
  auto prepared = f.t.con.Prepare("SELECT count(*) FROM ath.sales.orders WHERE amount > 15");
  Check(!prepared->HasError(), "prepare: " + prepared->GetError());
  auto run = prepared->Execute();
  Check(!run->HasError() && run->Fetch()->GetValue(0, 0).ToString() == "2", "execute before the switch");
  f.t.Query("SET athena_engine_version = 'Athena engine version 3'");
  run = prepared->Execute();
  Check(run->HasError() && Contains(run->GetError(), "the catalog attached on DuckDB"),
        "execute after the switch re-plans the fragment and is refused: " + run->GetError());
  Check(Contains(f.t.QueryError("DESCRIBE SELECT name FROM ath.sales.orders WHERE id = 2"),
                 "the catalog attached on DuckDB"),
        "DESCRIBE binds the scan and is refused too");
  Check(Contains(f.t.QueryError("EXPLAIN SELECT name FROM ath.sales.orders WHERE id = 2"),
                 "the catalog attached on DuckDB"),
        "EXPLAIN plans the fragment and is refused");
  Check(
      Contains(f.t.QueryError("SELECT name FROM ath.sales.orders WHERE id = 2"), "the catalog attached on DuckDB") &&
          Contains(f.t.QueryError("SELECT name FROM ath.sales.orders WHERE id = 2"), "the catalog attached on DuckDB"),
      "the same statement repeated is refused each time");
  Check(Contains(f.t.QueryError("SELECT (SELECT count(*) FROM ath.sales.orders WHERE id > 1) + (SELECT count(*) FROM "
                                "ath.sales.orders WHERE id < 3)"),
                 "the catalog attached on DuckDB"),
        "two fragments of one statement: the first refusal ends the statement");
  Check(f.athena.Submissions().size() == 2,
        "only the PREPARE and the execute before the switch submitted anything, each planning the fragment anew");
  f.t.Query("RESET athena_engine_version");
  run = prepared->Execute();
  Check(!run->HasError() && run->Fetch()->GetValue(0, 0).ToString() == "2", "execute after the RESET runs again");
}

struct TypedTableFixture {
  TypedTableFixture(duckdb::vector<MockColumn> columns, const string &fill) : athena(t) {
    auto &wg = athena.workgroups["primary"];
    wg.managed_results = false;
    wg.output_location = "s3://results-bucket/prefix/";
    MockTable typed;
    typed.name = "typed";
    typed.columns = std::move(columns);
    athena.AddTable("v3db", typed, fill);
    FastPolling(t);
    AttachAthena(t);
  }
  string DeclaredTypes() { return DeclaredColumns(t, "typed"); }
  string Read(const string &expression) { return t.Scalar("SELECT " + expression + " FROM ath.v3db.typed"); }
  FedTestDB t;
  MockAthena athena;
};

FED_TEST(CsvGlueTimeColumnIsDeclaredTime) {
  TypedTableFixture f({{"id", "int"}, {"t", "time"}}, "SELECT 1 AS id, TIME '12:34:56.789' AS t");
  CheckEq(f.DeclaredTypes(), "id:INTEGER;t:TIME", "a Glue time column is declared TIME");
  CheckEq(f.Read("typeof(t) || ':' || t"), "TIME:12:34:56.789", "and the text the engine wrote is cast to a time");
}

FED_TEST(CsvGlueQualifiedIntervalAndVarbinaryColumnsAreTyped) {
  TypedTableFixture f({{"ym", "interval year to month"}, {"ds", "interval day to second"}, {"raw", "varbinary"}},
                      "SELECT INTERVAL 14 MONTH AS ym, INTERVAL 90 SECOND AS ds, '\\x61'::BLOB AS raw");
  CheckEq(f.DeclaredTypes(), "ym:INTERVAL;ds:INTERVAL;raw:BLOB",
          "Glue stores these spellings as written, so the registry keeps them and declares them typed");
  CheckEq(f.Read("typeof(ym) || ':' || ym || '|' || typeof(ds) || ':' || ds || '|' || typeof(raw)"),
          "INTERVAL:1 year 2 months|INTERVAL:00:01:30|BLOB", "and the cells are cast to those types");
}

FED_TEST(CsvGlueParameterisedTimeColumnsDropTheirPrecision) {
  TypedTableFixture f(
      {{"id", "int"}, {"t3", "time(3)"}, {"ts3", "timestamp(3)"}, {"tstz3", "timestamp(3) with time zone"}},
      "SELECT 1 AS id, TIME '12:34:56.789' AS t3, TIMESTAMP '2026-01-01 12:00:00.123' AS ts3, "
      "TIMESTAMPTZ '2026-01-01 12:00:00.123+00' AS tstz3");
  CheckEq(f.DeclaredTypes(), "id:INTEGER;t3:TIME;ts3:TIMESTAMP;tstz3:TIMESTAMP WITH TIME ZONE",
          "parameterised Glue time spellings follow their base row, their precision dropped");
  CheckEq(f.Read("typeof(t3) || ':' || t3 || '|' || typeof(ts3) || ':' || ts3 || '|' || typeof(tstz3)"),
          "TIME:12:34:56.789|TIMESTAMP:2026-01-01 12:00:00.123|TIMESTAMP WITH TIME ZONE",
          "and the cells are cast to those types");
}

FED_TEST(CsvDuckDbBucketZonedColumnInfoStaysTyped) {
  DuckDbBucketFixture f;
  f.athena.override_metadata = true;
  f.athena.metadata = {{"tstz", "TIMESTAMP WITH TIME ZONE"}, {"ttz", "TIME WITH TIME ZONE"}};
  f.athena.csv_body = "\"tstz\",\"ttz\"\n\"2026-01-01 12:00:00.123+00\",\"12:34:56.789+02\"\n";
  CheckEq(Joined(f.t.Rows("SELECT typeof(tstz), tstz, typeof(ttz), ttz FROM athena_query('ath', 'SELECT 1')")),
          "TIMESTAMP WITH TIME ZONE|2026-01-01 12:00:00.123+00|TIME WITH TIME ZONE|12:34:56.789+02",
          "the DuckDB bucket route keeps the zoned types it always declared");
}

FED_TEST(CsvDuckDbNestedResultMetadataPreservesNativeValues) {
  for (const bool sidecar : {false, true}) {
    DuckDbBucketFixture f;
    f.athena.override_metadata = true;
    f.athena.metadata = {{"s", "STRUCT(a BOOLEAN)"},
                         {"m", "MAP(VARCHAR, BOOLEAN[])"},
                         {"q", "STRUCT(\"MiXeD Field\" DECIMAL(4,2))"},
                         {"b", "BooLeAn"}};
    if (sidecar) {
      TypeTheNextFromTheSidecar(f.athena, Sidecar("q", "",
                                                  {SidecarColumn("s", "STRUCT(a BOOLEAN)", 0, 0),
                                                   SidecarColumn("m", "MAP(VARCHAR, BOOLEAN[])", 0, 0),
                                                   SidecarColumn("q", "STRUCT(\"MiXeD Field\" DECIMAL(4,2))", 0, 0),
                                                   SidecarColumn("b", "BooLeAn", 0, 0)}));
    }
    f.athena.csv_body =
        "\"s\",\"m\",\"q\",\"b\"\n\"{'a': true}\",\"{x=[false, NULL]}\",\"{'MiXeD Field': 1.25}\",\"false\"\n";
    CheckEq(
        Joined(f.t.Rows("SELECT typeof(s), s.a, typeof(m), m['x'][1], typeof(q), q.\"MiXeD Field\", typeof(b), b "
                        "FROM athena_query('ath', 'SELECT 1')")),
        "STRUCT(a BOOLEAN)|true|MAP(VARCHAR, BOOLEAN[])|false|STRUCT(\"MiXeD Field\" DECIMAL(4,2))|1.25|BOOLEAN|false",
        "native nested metadata preserves children, quoted names, decimal parameters, and scalar aliases");
  }
}

FED_TEST(CsvNestedMetadataFallbackStaysBounded) {
  DuckDbBucketFixture f;
  f.athena.override_metadata = true;
  f.athena.csv_body = "\"x\"\n\"opaque\"\n";
  vector<string> refused = {"STRUCT(a missing_type)",
                            "STRUCT(a ANY)",
                            "STRUCT(a BOOLEAN) DEFAULT NULL",
                            "STRUCT(a BOOLEAN) CHECK (true)",
                            "STRUCT(a BOOLEAN), extra INTEGER",
                            "STRUCT(a BOOLEAN",
                            "STRUCT(a VARIANT)",
                            "BOOLEAN[2]",
                            "DECIMAL"};
  string too_deep = "BOOLEAN";
  for (int i = 0; i < 65; i++) {
    too_deep += "[]";
  }
  refused.push_back(too_deep);
  for (const auto &spelling : refused) {
    f.athena.metadata = {{"x", spelling}};
    CheckEq(f.t.Scalar("SELECT typeof(x) FROM athena_query('ath', 'SELECT 1')"), "VARCHAR",
            "unsupported or malformed nested metadata keeps text: " + spelling);
  }
}

FED_TEST(CsvDuckDbBucketIntervalIsCastAsTheEngineWritesIt) {
  DuckDbBucketFixture f;
  f.athena.override_metadata = true;
  f.athena.metadata = {{"iv", "INTERVAL"}};
  f.athena.csv_body = "\"iv\"\n\"1 day 02:00:00\"\n\"-3 months\"\n";
  CheckEq(Joined(f.t.Rows("SELECT typeof(iv), iv FROM athena_query('ath', 'SELECT 1')")),
          "INTERVAL|1 day 02:00:00;INTERVAL|-3 months",
          "a DuckDB interval cell is cast as written, with no Trino rewrite");
}

FED_TEST(CsvUnknownColumnInfoLabelIsReadAsText) {
  DuckDbBucketFixture f;
  f.athena.override_metadata = true;
  f.athena.metadata = {{"x", "nosuchtype"}};
  f.athena.csv_body = "\"x\"\n\"abc\"\n";
  CheckEq(f.t.Scalar("SELECT typeof(x) || ':' || x FROM athena_query('ath', 'SELECT 1')"), "VARCHAR:abc",
          "a result column whose label the registry does not know is read as text");
}

FED_TEST(CsvIntervalPreparedStatementReadsTypedOnEveryExecute) {
  DuckDbBucketFixture f;
  f.athena.override_metadata = true;
  f.athena.metadata = {{"iv", "INTERVAL"}};
  f.athena.csv_body = "\"iv\"\n\"1 day 02:00:00\"\n";
  f.t.Query("PREPARE p AS SELECT typeof(iv) || ':' || iv FROM athena_query('ath', 'SELECT 1')");
  CheckEq(f.t.Scalar("EXECUTE p"), "INTERVAL:1 day 02:00:00", "a prepared interval result is typed");
  CheckEq(f.t.Scalar("EXECUTE p"), "INTERVAL:1 day 02:00:00", "and again on the next EXECUTE");
}

FED_TEST(CsvDuckDbBucketPrecisionLabelsAreTyped) {
  DuckDbBucketFixture f;
  f.athena.override_metadata = true;
  f.athena.metadata = {{"ts_s", "TIMESTAMP_S"},
                       {"ts_ms", "TIMESTAMP_MS"},
                       {"ts_ns", "TIMESTAMP_NS"},
                       {"t_ns", "TIME_NS"},
                       {"v", "VARIANT"}};
  f.athena.csv_body =
      "\"ts_s\",\"ts_ms\",\"ts_ns\",\"t_ns\",\"v\"\n\"2026-01-01 12:00:00\",\"2026-01-01 12:00:00.123\","
      "\"2026-01-01 12:00:00.123456789\",\"12:34:56.123456789\",\"1\"\n";
  CheckEq(Joined(f.t.Rows("SELECT typeof(ts_s), ts_s, typeof(ts_ms), ts_ms, typeof(ts_ns), ts_ns, typeof(t_ns), t_ns, "
                          "typeof(v), v FROM athena_query('ath', 'SELECT 1')")),
          "TIMESTAMP_S|2026-01-01 12:00:00|TIMESTAMP_MS|2026-01-01 12:00:00.123|TIMESTAMP_NS|2026-01-01 "
          "12:00:00.123456789|TIME_NS|12:34:56.123456789|VARCHAR|1",
          "the precision timestamp and time labels DuckDB writes on the CSV route are typed, and a VARIANT "
          "stays text");
}

FED_TEST(CsvDuckDbBucketUnmappedGlueColumnIsReadAsText) {
  FedTestDB t;
  MockAthena athena(t);
  WorkGroupOn(athena, "DuckDB", false);
  athena.AddTable("db", Table("odd", {{"a", "int"}, {"b", "no_such_hive_type"}}), "SELECT 1 AS a, 'x' AS b");
  FastPolling(t);
  AttachAthena(t);
  CheckEq(DeclaredColumns(t, "odd"), "a:INTEGER;b:VARCHAR",
          "on the CSV route a Glue column the registry cannot type is declared text, because the CSV cast keeps the "
          "declaration");
  CheckEq(Joined(t.Rows("SELECT * FROM ath.db.odd")), "1|x", "and the cell is read as text");
}

FED_TEST(CsvZonedColumnInfoIsTypedForTheRoutedEngineWhenNoneIsReported) {
  DuckDbBucketFixture f;
  f.athena.override_metadata = true;
  f.athena.metadata = {{"tstz", "timestamp with time zone"}};
  f.athena.query_execution_body =
      "{\"QueryExecution\":{\"QueryExecutionId\":\"unreported\",\"Status\":{\"State\":\"SUCCEEDED\"},"
      "\"ResultConfiguration\":{\"OutputLocation\":\"s3://results-bucket/prefix/unreported.csv\"}}}";
  f.athena.s3_objects["/results-bucket/prefix/unreported.csv"] = "\"tstz\"\n\"2026-01-01 12:00:00.123+00\"\n";
  CheckEq(f.t.Scalar("SELECT typeof(tstz) || ':' || tstz FROM athena_query('ath', 'SELECT 2')"),
          "TIMESTAMP WITH TIME ZONE:2026-01-01 12:00:00.123+00",
          "an execution the service reports without an engine is typed for the engine the statement was routed to");
}

FED_TEST(CsvSyntheticResultRowsUseDescribedTypes) {
  DuckDbBucketFixture f;
  f.athena.csv_body = SYNTHETIC_RESULT_CSV;
  const string sql =
      "SELECT 'x' AS id, 'y' AS name, 1.5::DOUBLE AS d, DATE '2026-01-01' AS dt, TIMESTAMP '2026-01-01 12:00:00' AS "
      "ts, "
      "true AS b";
  auto rows = f.t.Rows("SELECT name, d, dt, ts, b FROM athena_query('ath', " + Quoted(sql) + ")");
  CheckEq(std::to_string(rows.size()), "2", "the synthetic result file carries two rows");
  CheckEq(rows.empty() ? "" : rows[0], "alpha|1.5|2026-01-01|2026-01-01 12:00:00|true",
          "the first row uses the described column types");

  f.athena.override_op["GetQueryResults"] =
      FakeResponse::Error(500, "InternalServerException", "An internal server error occurred");
  for (int id : {2, 3}) {
    f.athena.s3_objects["/results-bucket/prefix/qid-" + std::to_string(id) + ".csv.metadata"] =
        SYNTHETIC_RESULT_METADATA_SIDECAR;
  }
  rows = f.t.Rows("SELECT name, d, dt, ts, b FROM athena_query('ath', " + Quoted(sql) + ")");
  CheckEq(std::to_string(rows.size()), "2", "when GetQueryResults fails the sidecar describes the columns");
  CheckEq(rows.size() == 2 ? rows[1] : "", "beta|-2.25|2026-01-02|2026-01-02 13:14:15|false",
          "and the rows are typed from it");
  CheckEq(f.t.Scalar("SELECT typeof(d) FROM athena_query('ath', " + Quoted(sql) + ") LIMIT 1"), "DOUBLE",
          "the sidecar's double column types the result");
  Check(f.athena.S3Gets().size() >= 4, "the sidecar was read from S3 next to the result file");
  f.athena.s3_objects.clear();
  auto error = f.t.QueryError("SELECT name FROM athena_query('ath', " + Quoted(sql) + ")");
  Check(Contains(error, S3_GET + "404: NoSuchKey") && Contains(error, "athena:GetQueryResults to"),
        "a missing sidecar is reported together with the GetQueryResults failure it stood in for: " + error);
  f.athena.override_op["GetQueryResults"] =
      FakeResponse::Json("{\"ResultSet\":{\"Rows\":[],\"ResultSetMetadata\":{\"ColumnInfo\":[]}},\"UpdateCount\":0}");
  error = f.t.QueryError("SELECT name FROM athena_query('ath', " + Quoted(sql) + ")");
  Check(Contains(error, ".csv.metadata" + S3_GET + "404: NoSuchKey"),
        "an empty description also falls to the sidecar, whose absence is then reported: " + error);
}

FED_TEST(CsvNestedFailuresCarryTheServicesWordsNotAnExceptionEnvelope) {
  DuckDbBucketFixture f;
  auto refusal = FakeResponse::Json(
      "{\"__type\":\"InvalidRequestException\",\"AthenaErrorCode\":\"INSUFFICIENT_PERMISSIONS\",\"ErrorCode\":"
      "\"INSUFFICIENT_PERMISSIONS\",\"Message\":\"You do not seem to have access to the S3 location of your query "
      "results.\"}",
      400);
  refusal.headers.emplace_back("x-amzn-RequestId", "req-results-1");
  f.athena.override_op["GetQueryResults"] = refusal;
  f.athena.s3_status = 403;
  auto error = f.t.QueryError("SELECT * FROM athena_query('ath', 'SELECT 1 AS one')");
  Check(!Contains(error, "exception_type") && !Contains(error, "exception_message"),
        "no serialized exception envelope inside the message: " + error);
  Check(Contains(error,
                 "athena:GetQueryResults to https://athena.us-east-1.amazonaws.com "
                 "answered HTTP 400 InvalidRequestException, AthenaErrorCode INSUFFICIENT_PERMISSIONS: You do not "
                 "seem to have access to the S3 location of your query results, request id req-results-1"),
        "the GetQueryResults failure is one line with the code and the service's words: " + error);
  Check(Contains(error,
                 "the result metadata sidecar for execution qid-1 could not be read either: cannot read the result "
                 "object s3://results-bucket/prefix/qid-1.csv.metadata" +
                     S3_GET + "403: AccessDenied: mock: AccessDenied" + S3_MOCK_REQUEST + S3_DENIED_SIGNER),
        "and the sidecar's S3 answer follows in the result-object error, naming the signer: " + error);
  Check(FedPrefixCount(error) == 1, "the prefix appears once: " + error);
}

FED_TEST(CsvServiceErrorTextAcrossTheStatementLifecycle) {
  DuckDbBucketFixture f;
  NoPushdown(f.t);
  DisableS3Access(f.athena);
  const string scan = "SELECT * FROM ath.sales.orders";
  auto error = f.t.QueryError(scan);
  const string denied = S3_DISABLED + S3_DENIED_SIGNER;
  Check(Contains(error, "cannot read the result object s3://results-bucket/prefix/qid-1.csv" + denied),
        "the whole-table scan reports the denied object on one line: " + error);
  f.t.Query("PREPARE denied_scan AS " + scan);
  error = f.t.QueryError("EXECUTE denied_scan");
  Check(Contains(error, "qid-2.csv" + denied), "EXECUTE of the prepared scan reports its own execution: " + error);
  error = f.t.QueryError("EXECUTE denied_scan");
  Check(Contains(error, "qid-3.csv" + denied), "and the next EXECUTE the next: " + error);
  error = f.t.QueryError("SELECT count(*) FROM athena_query('ath', 'SELECT id FROM sales.orders')");
  Check(Contains(error, "qid-4.csv" + denied) && !Contains(error, "exception_type"),
        "athena_query reports the same line when its object is read: " + error);
  f.athena.shape_s3 = nullptr;
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the same scan reads once S3 answers");
  f.athena.s3_request_error = "connection reset by peer";
  error = f.t.QueryError(scan);
  Check(Contains(error, "qid-6.csv after " + ATTEMPTS_TEXT +
                            " attempts, last failure: s3:GetObject to https://s3.us-east-1.amazonaws.com did not "
                            "answer: connection reset by peer") &&
            !Contains(error, "signed with"),
        "a transport failure is retried, then names no HTTP status, no type and no signer: " + error);
}

FED_TEST(CsvPushedServiceErrorTextCarriesBothFailures) {
  const string denied = S3_DISABLED + S3_DENIED_SIGNER;
  DuckDbBucketFixture g;
  DisableS3Access(g.athena);
  const string pushed = "SELECT count(*) FROM ath.sales.orders WHERE amount > 15";
  auto error = g.t.QueryError(pushed);
  Check(Contains(error, "cannot read the result object s3://results-bucket/prefix/qid-1.csv" + denied) &&
            !Contains(error, "exception_type") && Contains(g.athena.LastQuery(), "WHERE"),
        "a pushed fragment (the WHERE travelled) reports the denied object the same way: " + error);
  g.athena.override_op["GetQueryResults"] =
      FakeResponse::Error(400, "InvalidRequestException", "fedtest: results denied");
  error = g.t.QueryError(pushed);
  Check(Contains(error,
                 "athena:GetQueryResults to https://athena.us-east-1.amazonaws.com "
                 "answered HTTP 400 InvalidRequestException: fedtest: results denied, and the result metadata "
                 "sidecar for execution qid-2 could not be read either: cannot read "
                 "the result object s3://results-bucket/prefix/qid-2.csv.metadata" +
                     denied) &&
            !Contains(error, "exception_type"),
        "a pushed fragment's nested failure carries both lines: " + error);
}

FED_TEST(CsvEngineFaultWhileDescribingTheResultIsNotSwallowed) {
  DuckDbBucketFixture f;
  f.athena.on_rpc = [](const string &op, const RecordedRequest &) {
    if (op == "GetQueryResults") {
      throw duckdb::InternalException("fedtest: engine fault inside the client");
    }
  };
  auto error = f.t.QueryError("SELECT * FROM athena_query('ath', 'SELECT 1 AS one')");
  Check(Contains(error, "INTERNAL") && Contains(error, "fedtest: engine fault inside the client"),
        "an internal error raised while the result is described fails the statement as itself: " + error);
  Check(!Contains(error, "did not answer") && !Contains(error, "sidecar"),
        "it is neither reported as an unanswered request nor worked around: " + error);
  bool sidecar_read = false;
  for (const auto &url : f.athena.S3Gets()) {
    sidecar_read = sidecar_read || Contains(url, ".metadata");
  }
  Check(!sidecar_read, "the metadata sidecar was not consulted in its place");
}

FED_TEST(CsvResultWithoutLocationOrMetadataIsRefused) {
  DuckDbBucketFixture f;
  f.athena.query_execution_body =
      "{\"QueryExecution\":{\"Status\":{\"State\":\"SUCCEEDED\"},\"EngineVersion\":{\"EffectiveEngineVersion\":"
      "\"DuckDB\"}}}";
  f.athena.override_op["GetQueryResults"] =
      FakeResponse::Error(500, "InternalServerException", "An internal server error occurred");
  auto error = f.t.QueryError("SELECT * FROM athena_query('ath', 'SELECT id FROM sales.orders')");
  Check(Contains(error, "athena:GetQueryResults to") && Contains(error, "reports no S3 result location") &&
            f.athena.S3Gets().empty(),
        "an execution that reports no result location has nothing to type the rows from, and says which two "
        "sources failed: " +
            error);
  Check(Contains(error, duckdb::ATHENA_REATTACH_REMEDY) && !Contains(error, "Give the workgroup"),
        "and names the storage switch and the re-attach as the way out: " + error);
  f.athena.query_execution_body.clear();
  f.athena
      .s3_objects["/results-bucket/prefix/qid-" + std::to_string(f.athena.Submissions().size() + 1) + ".csv.metadata"] =
      "";
  error = f.t.QueryError("SELECT * FROM athena_query('ath', 'SELECT id FROM sales.orders')");
  Check(Contains(error, "neither athena:GetQueryResults nor the result metadata sidecar described any column"),
        "a sidecar that describes no column leaves nothing to type the rows from: " + error);
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
    if (op == "GetQueryResults") {
      f.t.con.Interrupt();
    }
  };
  error = f.t.QueryError("SELECT * FROM athena_query('ath', 'SELECT id FROM sales.orders')");
  Check(Contains(error, "nterrupt"),
        "a cancel during the failing metadata call is not turned into a sidecar read: " + error);
  f.athena.on_rpc = nullptr;
}

FED_TEST(CsvOneColumnNullRowIsAnEmptyLine) {
  DuckDbBucketFixture f;
  f.athena.csv_body = "\"v\"\n\"a\"\n\n\"\"\n";
  CheckEq(
      Joined(f.t.Rows("SELECT v IS NULL, length(v) FROM athena_query('ath', 'SELECT ''x'' AS v')")),
      "false|1;true|NULL;false|0",
      "a bare empty line is the NULL row and a quoted empty field the empty string, as the result file writes them");
}

FED_TEST(CsvStaleScanHandleIsRefused) {
  FedTestDB t;
  auto error = t.QueryError("SELECT * FROM athena_rows_scan(999::UBIGINT)");
  Check(Contains(error, "released when the query that planned it ended"),
        "a scan handle no planned statement holds is refused, and the error names it: " + error);
}

namespace {

void TenMoreWritesAnswerTheirCounts(BucketWriteFixture &f) {
  ExpectUpdateCountStatement(f.athena, "DML", "DELETE", ".csv", UpdateCountResults(0));
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', 'DELETE FROM sales.orders WHERE id = 99')")), "0",
          "a DELETE matching no row answers 0, not an empty result");
  ExpectUpdateCountStatement(f.athena, "DML", "UPDATE", ".csv", UpdateCountResults(2));
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', 'UPDATE sales.orders SET name = ''x'' WHERE id < 3')")),
          "2", "an UPDATE answers the rows it changed");
  ExpectUpdateCountStatement(f.athena, "DDL", "CREATE_TABLE_AS_SELECT", "", UpdateCountResults(1));
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', 'CREATE TABLE sales.copy AS SELECT * FROM sales.orders "
                          "WHERE id = 1')")),
          "1", "a CTAS answers the rows it wrote, the count the wire reports for that DDL");
  ExpectUpdateCountStatement(f.athena, "DDL", "DROP_TABLE", ".txt", DDL_RESULTS);
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', 'DROP TABLE sales.copy')")), "0",
          "a DDL whose GetQueryResults carries no UpdateCount and no column answers 0");
  ExpectUpdateCountStatement(f.athena, "DDL", "CREATE_DATABASE", ".txt", DDL_RESULTS);
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', 'CREATE DATABASE scratch')")), "0",
          "CREATE DATABASE returns zero through the DDL branch");
  ExpectUpdateCountStatement(f.athena, "DML", "UNLOAD", "", UpdateCountResults(3));
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', 'UNLOAD (SELECT * FROM sales.orders) TO "
                          "''s3://results-bucket/unload/'' WITH (format = ''PARQUET'')')")),
          "3", "an UNLOAD answers the rows it wrote");
  ExpectUpdateCountStatement(f.athena, "DDL", "MSCK_REPAIR", ".txt", UpdateCountResults(0));
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', 'MSCK REPAIR TABLE sales.orders')")), "0",
          "MSCK REPAIR returns zero without reading its report lines");
  ExpectUpdateCountStatement(f.athena, "UTILITY", "PREPARE", ".txt", UpdateCountResults(0));
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', 'PREPARE p FROM SELECT id FROM sales.orders')")), "0",
          "a PREPARE answers 0");
  ExpectUpdateCountStatement(f.athena, "UTILITY", "DEALLOCATE", ".txt", UpdateCountResults(0));
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', 'DEALLOCATE PREPARE p')")), "0", "a DEALLOCATE answers 0");
  ExpectUpdateCountStatement(f.athena, "DDL", "CREATE_TABLE_AS_SELECT", "", UpdateCountResults(0));
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', 'OPTIMIZE sales.orders REWRITE DATA USING BIN_PACK')")),
          "0", "an OPTIMIZE, which the service reports as a CTAS, answers the count it reports");
  Check(f.athena.S3Gets().empty() && f.athena.Submissions().size() == 11,
        "eleven statements submitted, none read a result object");
}

}

FED_TEST(CsvUpdateCountStatementsReturnTheCountWithoutReadingTheResultObject) {
  BucketWriteFixture f;
  f.t.Query("CALL enable_logging('athena')");
  ExpectUpdateCountStatement(f.athena, "DML", "INSERT", "", UpdateCountResults(4));
  auto result = f.t.Query("SELECT * FROM athena_query('ath', '" + string(INSERT_SQL) + "')");
  CheckEq(f.t.Scalar(
              "SELECT count(*) FROM duckdb_logs WHERE message = 'Athena query: execution qid-1, DML INSERT, reports an "
              "update count of 4, so its result is not read'"),
          "1", "the extension logs the count and that the object was skipped");
  CheckCountRow(*result, "4",
                "an INSERT answers one Count BIGINT row carrying the update count, the shape DuckDB writes for "
                "it on managed storage");
  Check(f.athena.S3Gets().empty(), "the result object was never read");
  Check(f.athena.Count("GetQueryResults") == 1 && Contains(f.athena.Bodies("GetQueryResults")[0], "\"MaxResults\":2"),
        "the count comes from one GetQueryResults call asking for the header and a first row");
  TenMoreWritesAnswerTheirCounts(f);
  ExpectUpdateCountStatement(f.athena, "DML", "VACUUM_TABLE", ".csv", UpdateCountResults(0));
  const auto results_before_vacuum = f.athena.Count("GetQueryResults");
  auto vacuum = f.t.Query("SELECT * FROM athena_query('ath', 'VACUUM sales.orders')");
  CheckCountRow(*vacuum, "0", "VACUUM returns the configured count without reading a result object");
  Check(f.athena.S3Gets().empty() && f.athena.Count("GetQueryResults") == results_before_vacuum + 1 &&
            f.athena.Submissions().size() == 12,
        "nothing is read from S3 and GetQueryResults is called exactly once for it; twelve statements submitted, none "
        "read a result object");
  f.athena.s3_status = 200;
  f.athena.csv_body = "\"rows\"\n\"0\"\n";
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', 'VACUUM sales.orders')")), "0",
          "an object written for a VACUUM, whatever its columns, is never read: the count is the answer");
  Check(f.athena.S3Gets().empty(), "so S3 was not asked for it");
}

FED_TEST(CsvUpdateCountOfWriteKindsTheExtensionHasNeverSeen) {
  BucketWriteFixture f;
  ExpectUpdateCountStatement(f.athena, "DML", "OPTIMIZE_REWRITE", ".csv", UpdateCountResults(0));
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', 'OPTIMIZE sales.orders REWRITE DATA USING BIN_PACK')")),
          "0", "a deferred OPTIMIZE returns its update count when the response reports an unrecognized statement kind");
  ExpectUpdateCountStatement(f.athena, "DML", "SOME_FUTURE_KIND", ".csv", UpdateCountResults(2));
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', 'DELETE FROM sales.orders WHERE id = 2')")), "2",
          "a write the service reports under a spelling this extension has never seen answers its count: the write "
          "verb decides that a count is the answer, the service's answer decides the value");
  Check(f.athena.S3Gets().empty(), "and neither read an object");
  f.athena.s3_status = 200;
  ExpectUpdateCountStatement(f.athena, "DML", "SELECT", ".csv", "");
  CheckEq(f.t.Scalar("SELECT count(*) FROM athena_query('ath', 'SELECT id FROM sales.orders')"), "3",
          "a SELECT still reads its rows");
  Check(f.athena.S3Gets().size() == 1, "from its result object");
}

FED_TEST(CsvUpdateCountNeedsGetQueryResults) {
  BucketWriteFixture f;
  ExpectUpdateCountStatement(f.athena, "DML", "INSERT", "", UpdateCountResults(4));
  f.athena.override_op["GetQueryResults"] = SERVER_ERROR;
  auto error = f.t.QueryError("SELECT * FROM athena_query('ath', '" + string(INSERT_SQL) + "')");
  Check(Contains(error,
                 "execution qid-1 ran, but athena:GetQueryResults could not describe its result: "
                 "athena:GetQueryResults to https://athena.us-east-1.amazonaws.com after " +
                     std::to_string(duckdb::FEDERATION_ATHENA_ATTEMPTS) +
                     " attempts, last failure answered HTTP 500 InternalServerException: An internal server error "
                     "occurred") &&
            !Contains(error, "exception_type") && f.athena.S3Gets().empty(),
        "an update count GetQueryResults cannot report fails the statement after the policy's attempts, naming the "
        "execution that ran and the service's words, with no sidecar read in its place: " +
            error);
}

namespace {

void InsertBindsRunNothing(BucketWriteFixture &f, const string &insert) {
  f.t.Query("CALL enable_logging('athena')");
  ExpectUpdateCountStatement(f.athena, "DML", "INSERT", "", UpdateCountResults(4));
  f.t.Query("ATTACH 'athena://us-east-1' AS ro (TYPE athena, READ_ONLY)");
  Check(Contains(f.t.QueryError("SELECT * FROM athena_query('ro', '" + string(INSERT_SQL) + "')"), "read-only") &&
            f.athena.Submissions().empty(),
        "on a read-only catalog athena_query refuses the INSERT before anything is submitted");
  auto prepared = f.t.con.Prepare(insert);
  Check(!prepared->HasError() && f.athena.Submissions().empty(),
        "PREPARE binds the statement without running it on Athena");
  auto run = prepared->Execute();
  Check(!run->HasError() && run->Fetch()->GetValue(0, 0).ToString() == "4" && f.athena.Submissions().size() == 1,
        "EXECUTE runs it once and answers the count");
  run = prepared->Execute();
  Check(!run->HasError() && run->Fetch()->GetValue(0, 0).ToString() == "4" && f.athena.Submissions().size() == 2,
        "a second EXECUTE runs it once more");
  CheckEq(Joined(f.t.Rows("SELECT column_name, column_type FROM (DESCRIBE " + insert + ")")), "Count|BIGINT",
          "DESCRIBE shows the Count BIGINT column");
  f.t.Query("EXPLAIN " + insert);
  auto commented =
      f.t.con.Prepare("SELECT * FROM athena_query('ath', '-- a note\n/* and another */ " + string(INSERT_SQL) + "')");
  Check(!commented->HasError() && f.athena.Submissions().size() == 2,
        "DESCRIBE, EXPLAIN and a PREPARE of the statement behind leading comments submit nothing");
  for (const char *text :
       {"insert into sales.orders VALUES (5, ''x'', 1.00, DATE ''2026-01-05'')", "UPDATE sales.orders SET name = ''x''",
        "DELETE FROM sales.orders WHERE id = 1",
        "MERGE INTO sales.orders t USING sales.orders s ON t.id = s.id WHEN MATCHED THEN DELETE",
        "UNLOAD (SELECT 1) TO ''s3://results-bucket/u/'' WITH (format = ''PARQUET'')",
        "CREATE TABLE sales.copy AS SELECT 1 AS id", "DROP TABLE sales.copy",
        "ALTER TABLE sales.orders ADD COLUMNS (w int)", "MSCK REPAIR TABLE sales.orders", "PREPARE p FROM SELECT 1",
        "DEALLOCATE PREPARE p", "OPTIMIZE sales.orders REWRITE DATA USING BIN_PACK", "VACUUM sales.orders",
        "WITH s AS (SELECT 2 AS id) INSERT INTO sales.orders SELECT id, ''w'', 1.00, DATE ''2026-01-06'' FROM s"}) {
    auto other = f.t.con.Prepare("SELECT * FROM athena_query('ath', '" + string(text) + "')");
    Check(!other->HasError() && f.athena.Submissions().size() == 2,
          string("a PREPARE of a write of another kind submits nothing: ") + text);
  }
}

}

FED_TEST(CsvUpdateCountAcrossTheStatementLifecycle) {
  BucketWriteFixture f;
  const string insert = "SELECT * FROM athena_query('ath', '" + string(INSERT_SQL) + "')";
  InsertBindsRunNothing(f, insert);
  CheckEq(f.t.Scalar("SELECT count(*) FROM duckdb_logs WHERE message LIKE 'Athena query: fragment %'"), "2",
          "only the two executions logged a fragment; the binds that ran nothing logged none");
  CheckEq(Joined(f.t.Rows(insert + " WHERE false")), "",
          "a scan the plan never opens runs nothing: a filter that is always false");
  Check(f.athena.Submissions().size() == 2, "so nothing was submitted for it");
  CheckEq(Joined(f.t.Rows(insert)) + ";" + Joined(f.t.Rows(insert)), "4;4", "the same statement twice answers twice");
  const string sub = "(SELECT Count FROM athena_query('ath', '" + string(INSERT_SQL) + "'))";
  CheckEq(f.t.Scalar("SELECT " + sub + " + " + sub), "8", "two athena_query references in one statement both answer");
  Check(f.athena.Submissions().size() == 6, "and each ran its own execution: six in all");
  const auto results_before_recursion = f.athena.Count("GetQueryResults");
  CheckEq(f.t.Scalar("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r, athena_query('ath', '" +
                     string(INSERT_SQL) + "') WHERE n < 3) SELECT max(n) FROM r"),
          "3", "a recursive query opens the scan on every iteration");
  Check(f.athena.Submissions().size() == 7, "and the write still ran once: a handle submits once and serves again");
  Check(f.athena.Count("GetQueryResults") > results_before_recursion + 1,
        "each open asks GetQueryResults once more for the count it serves");
  f.t.Query("CREATE VIEW writes AS " + insert);
  Check(f.athena.Submissions().size() == 7, "a view over the statement runs nothing at creation");
  CheckEq(Joined(f.t.Rows("SELECT * FROM writes")) + ";" + Joined(f.t.Rows("SELECT * FROM writes")), "4;4",
          "each read of the view runs it once");
  Check(f.athena.Submissions().size() == 9 && f.athena.S3Gets().empty(), "nine submissions, no result object read");
  f.t.Query("SET athena_engine_version = 'DuckDB'");
  CheckEq(Joined(f.t.Rows(insert)), "4", "after switching to DuckDB the count still comes from UpdateCount");
  Check(MockAthena::Field(f.athena.Bodies("StartQueryExecution").back(), "EngineVersion") == "DuckDB" &&
            f.athena.S3Gets().empty(),
        "the submission carried the switch and no object was read");
}

FED_TEST(CsvUpdateCountCancelAtEachStepOfTheWrite) {
  BucketWriteFixture f;
  ExpectUpdateCountStatement(f.athena, "DML", "INSERT", "", UpdateCountResults(4));
  const string insert = "SELECT * FROM athena_query('ath', '" + string(INSERT_SQL) + "')";
  const auto results_before = f.athena.Count("GetQueryResults");
  InterruptOn(f, "GetQueryResults");
  Check(Contains(f.t.QueryError(insert), "nterrupt") && f.athena.Count("GetQueryResults") == results_before + 1 &&
            f.athena.Stopped().empty(),
        "a cancel during the count's GetQueryResults ends the statement after that one call; the finished execution "
        "is not stopped");
  f.athena.override_op["GetQueryResults"] = SERVER_ERROR;
  auto error = f.t.QueryError(insert);
  Check(Contains(error, "nterrupt") && !Contains(error, "could not describe"),
        "a cancel during a failing GetQueryResults is reported as the cancel, not as the count failure: " + error);
  f.athena.on_rpc = nullptr;
  f.athena.override_op.erase("GetQueryResults");
  f.athena.running_polls = 2;
  InterruptOn(f, "GetQueryExecution");
  const auto results_before_poll = f.athena.Count("GetQueryResults");
  Check(Contains(f.t.QueryError(insert), "nterrupt") && f.athena.Stopped().size() == 1 &&
            f.athena.Stopped()[0] == f.athena.Submissions().back().id &&
            f.athena.Count("GetQueryResults") == results_before_poll,
        "a cancel while the write is still running stops that execution and reads no count");
  f.athena.on_rpc = nullptr;
  f.athena.running_polls = 0;
  const auto stopped_before = f.athena.Stopped().size();
  InterruptOn(f, "StartQueryExecution");
  Check(Contains(f.t.QueryError(insert), "nterrupt") && f.athena.Stopped().size() == stopped_before + 1 &&
            f.athena.Stopped().back() == f.athena.Submissions().back().id,
        "a cancel while the write is being submitted stops the execution it started");
  f.athena.on_rpc = nullptr;
}

FED_TEST(CsvUpdateCountOfADescribeAnExplainAnalyzeAndAFailingWrite) {
  BucketWriteFixture f;
  ExpectUpdateCountStatement(f.athena, "DML", "INSERT", "", UpdateCountResults(4));
  const string insert = "SELECT * FROM athena_query('ath', '" + string(INSERT_SQL) + "')";
  const auto before_reads = f.athena.Submissions().size();
  auto describe = f.t.con.Prepare("SELECT * FROM athena_query('ath', 'DESCRIBE sales.orders')");
  Check(!describe->HasError() && f.athena.Submissions().size() == before_reads + 1 &&
            f.athena.Count("GetPreparedStatement") == 0,
        "a DESCRIBE is no write: DuckDB parses it as a SELECT, so its PREPARE runs it at bind, asking nothing about "
        "prepared statements");
  auto analyze = f.t.con.Prepare("SELECT * FROM athena_query('ath', 'EXPLAIN ANALYZE " + string(INSERT_SQL) + "')");
  Check(analyze->HasError() && Contains(analyze->GetError(), "not submitted") &&
            f.athena.Submissions().size() == before_reads + 1,
        "EXPLAIN ANALYZE of a write is refused before executing the nested statement");
  f.athena.force_state = "FAILED";
  f.athena.force_reason = "GENERIC_INTERNAL_ERROR: the write failed";
  auto failing = f.t.con.Prepare(insert);
  Check(!failing->HasError() && f.athena.Submissions().size() == before_reads + 1,
        "PREPARE of a write Athena will fail still runs nothing");
  const auto results_before_failure = f.athena.Count("GetQueryResults");
  auto failed = failing->Execute();
  Check(failed->HasError() && Contains(failed->GetError(), "the write failed") &&
            f.athena.Count("GetQueryResults") == results_before_failure,
        "its EXECUTE reports Athena's failure reason at the scan, with no GetQueryResults call: " + failed->GetError());
  f.athena.force_state.clear();
  f.athena.force_reason.clear();
}

namespace {

void PushedFragmentsReadTheirObject(DuckDbBucketFixture &g) {
  g.athena.accept_writes = true;
  CheckEq(g.t.Scalar("SELECT count(*) FROM ath.sales.orders WHERE amount > 15"), "2",
          "a pushed fragment is a SELECT the classifier lets through");
  Check(g.athena.S3Gets().size() == 1, "and it reads its result object");
  for (const char *verb : {"INSERT", "EXECUTE", "VACUUM_TABLE"}) {
    g.athena.substatement_type = verb;
    CheckEq(g.t.Scalar("SELECT count(*) FROM ath.sales.orders WHERE amount > 15"), "2",
            string("a pushed fragment the service misreports as ") + verb +
                " still reads its object: the extension wrote that SELECT, so a count is never its answer");
  }
  Check(g.athena.S3Gets().size() == 4 && g.athena.Count("GetQueryResults") == 4,
        "from S3 each time, with GetQueryResults asked once per fragment, for the columns alone");
}

}

FED_TEST(CsvUpdateCountOnPushedAndUntypedPaths) {
  DuckDbBucketFixture g;
  PushedFragmentsReadTheirObject(g);
  g.athena.statement_type.clear();
  g.athena.substatement_type.clear();
  g.athena.query_results_body = DUCKDB_COUNT_RESULTS;
  g.athena.csv_body = "\"Count\"\n\"4\"\n";
  CheckEq(Joined(g.t.Rows("SELECT * FROM athena_query('ath', '" + string(INSERT_SQL) + "')")), "4",
          "an execution with no statement type reads its described Count column from the result object");
  Check(g.athena.S3Gets().size() == 5 && Contains(g.athena.S3Gets().back(), "/qid-5.csv") &&
            !Contains(g.athena.S3Gets().back(), ".metadata"),
        "read from the result object, not the sidecar");
  g.athena.s3_status = 404;
  auto error = g.t.QueryError("SELECT * FROM athena_query('ath', '" + string(INSERT_SQL) + "')");
  Check(Contains(error, "cannot read the result object") && Contains(error, "GetObject answered HTTP 404") &&
            g.athena.S3Gets().size() == 6,
        "a missing result object reports the GetObject failure: " + error);
  g.athena.query_results_body = DUCKDB_SUCCESS_RESULTS;
  g.athena.csv_body = "\"Success\"\n\"true\"\n";
  CheckEq(Joined(g.t.Rows("SELECT * FROM athena_query('ath', 'DROP TABLE sales.copy')")), "0",
          "an untyped DDL with a Success result returns UpdateCount without reading its result object");
  Check(g.athena.S3Gets().size() == 6, "without reading its object");
  g.athena.s3_status = 200;
  g.athena.query_results_body.clear();
  g.athena.override_metadata = true;
  g.athena.metadata = {{"Count", "bigint", 19, 0}};
  g.athena.csv_body = "\"Count\"\n";
  const auto gets_before_create = g.athena.S3Gets().size();
  CheckEq(Joined(g.t.Rows("SELECT * FROM athena_query('ath', 'CREATE TABLE sales.copy (id int)')")), "0",
          "an untyped CREATE TABLE whose Count result carries only its header answers the UpdateCount 0 the service "
          "reports, one Count 0 row, as the stream route answers it");
  Check(g.athena.S3Gets().size() == gets_before_create, "without reading its object");
}

FED_TEST(CsvUpdateCountOnUntypedPathsWhenGetQueryResultsFails) {
  DuckDbBucketFixture g;
  g.athena.accept_writes = true;
  g.athena.statement_type.clear();
  g.athena.substatement_type.clear();
  g.athena.query_results_body = DUCKDB_COUNT_RESULTS;
  g.athena.csv_body = "\"Count\"\n\"4\"\n";
  g.athena.override_op["GetQueryResults"] = SERVER_ERROR;
  CheckEq(Joined(g.t.Rows("SELECT * FROM athena_query('ath', '" + string(INSERT_SQL) + "')")), "4",
          "an untyped write whose GetQueryResults fails is still read through the declared Count column");
  Check(!Contains(g.athena.S3Gets().back(), ".metadata"), "from the object, with no sidecar read");
  g.athena.s3_status = 404;
  auto error = g.t.QueryError("SELECT * FROM athena_query('ath', '" + string(INSERT_SQL) + "')");
  Check(Contains(error, "reports no statement type") && Contains(error, "InternalServerException") &&
            Contains(error, "GetObject answered HTTP 404") && FedPrefixCount(error) == 1,
        "when GetQueryResults fails and the object is missing too, the failure says the write ran and names both: " +
            error);
  g.athena.s3_status = 200;
  for (const string value : {"true", "1"}) {
    g.athena.csv_body = "\"Success\"\n\"" + value + "\"\n";
    error = g.t.QueryError("SELECT * FROM athena_query('ath', 'DROP TABLE sales.copy')");
    Check(Contains(error, "reports no statement type") && Contains(error, "InternalServerException") &&
              Contains(error, "Success") && FedPrefixCount(error) == 1,
          "and when the object it falls back to is not a Count row either, the failure still says the write ran and "
          "names both: " +
              error);
  }
}

FED_TEST(CsvUpdateCountOfWritesWhoseEngineWroteACountRow) {
  DuckDbBucketFixture g;
  g.athena.accept_writes = true;
  g.athena.query_results_body = DUCKDB_COUNT_RESULTS;
  g.athena.csv_body = "\"Count\"\n\"4\"\n";
  g.athena.statement_type = "DML";
  g.athena.substatement_type = "INSERT";
  CheckEq(Joined(g.t.Rows("SELECT * FROM athena_query('ath', '" + string(INSERT_SQL) + "')")), "4",
          "a typed write whose engine wrote a Count row answers that row, read from the object, not the UpdateCount 0 "
          "DuckDB reports");
  Check(Contains(g.athena.S3Gets().back(), ".csv") && !Contains(g.athena.S3Gets().back(), ".metadata"),
        "read from the object");
  g.athena.statement_type.clear();
  g.athena.substatement_type.clear();
  g.athena.query_results_body.clear();
  g.athena.csv_body.clear();
  CheckEq(Joined(g.t.Rows("SELECT * FROM athena_query('ath', '" + string(INSERT_SQL) + "')")), "0",
          "an untyped write whose GetQueryResults describes no column answers the UpdateCount it reports");
  const auto gets_before_cancel = g.athena.S3Gets().size();
  InterruptOn(g, "GetQueryResults");
  Check(Contains(g.t.QueryError("SELECT * FROM athena_query('ath', '" + string(INSERT_SQL) + "')"), "nterrupt") &&
            g.athena.S3Gets().size() == gets_before_cancel,
        "a cancel during an untyped write's GetQueryResults ends the statement without reading its object");
  g.athena.on_rpc = nullptr;
}

FED_TEST(CsvEncryptedUntypedWriteReadsItsCountThroughGetQueryResults) {
  DuckDbBucketFixture f;
  f.athena.accept_writes = true;
  f.athena.statement_type.clear();
  f.athena.substatement_type.clear();
  EncryptResults(f.athena, "CSE_KMS", TEST_KMS_KEY);
  f.athena.query_results_body = DUCKDB_COUNT_RESULTS;
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', '" + string(INSERT_SQL) + "')")), "4",
          "an untyped write on DuckDB reads its encrypted Count row through GetQueryResults");
  CheckRowsCameThroughGetQueryResults(f.athena, 0, 2, "an encrypted untyped write: described, then one page");
}

namespace {

struct ResultlessWriteFixture : DuckDbBucketFixture {
  ResultlessWriteFixture() {
    athena.statement_type.clear();
    athena.substatement_type.clear();
    athena.accept_writes = true;
    athena.override_op["GetQueryResults"] = RESULT_NOT_FOUND;
    athena.s3_status = 403;
    athena.prepared_statements["ins"] = INSERT_TEXT;
  }
};

}

FED_TEST(CsvAthenaDuckDbBucketWriteWithoutAResultAnswersCountZero) {
  ResultlessWriteFixture g;
  duckdb::idx_t calls = 0;
  for (const char *write :
       {"CREATE TABLE sales.copy AS SELECT * FROM sales.orders", "CREATE TABLE sales.cols (id INTEGER, name VARCHAR)",
        INSERT_SQL, "DROP TABLE sales.copy", "PREPARE s AS SELECT ?::INTEGER AS answer", "DEALLOCATE s",
        "MSCK REPAIR TABLE sales.orders"}) {
    auto result = g.t.Query("SELECT * FROM athena_query('ath', '" + string(write) + "')");
    CheckCountRow(*result, "0", string("a bucket write with no readable result answers placeholder Count 0: ") + write);
    calls++;
    Check(g.athena.Count("GetQueryResults") == calls && g.athena.Submissions().size() == calls &&
              g.athena.Stopped().empty() && g.athena.S3Gets().empty(),
          string("the write executes once, asks for metadata once and does not read S3: ") + write);
  }
  auto error = g.t.QueryError("SELECT * FROM athena_query('ath', 'EXECUTE ins')");
  Check(Contains(error, "RESULT_NOT_FOUND") && g.athena.Count("GetPreparedStatement") == 1 && g.athena.S3Gets().empty(),
        "a remote EXECUTE requires result metadata to verify its mutable prepared definition: " + error);
}

FED_TEST(CsvBucketWriteWithoutAResultCancelsDefersAndStopsAtADeniedLookup) {
  ResultlessWriteFixture g;
  InterruptOn(g, "GetQueryResults");
  Check(Contains(g.t.QueryError("SELECT * FROM athena_query('ath', '" + string(INSERT_SQL) + "')"), "nterrupt") &&
            g.athena.S3Gets().empty() && g.athena.Stopped().empty(),
        "cancellation during metadata retrieval remains an interrupt, not Count 0");
  g.athena.on_rpc = nullptr;
  const auto submissions = g.athena.Submissions().size();
  auto prepared = g.t.con.Prepare("SELECT * FROM athena_query('ath', '" + string(INSERT_SQL) + "')");
  Check(!prepared->HasError() && g.athena.Submissions().size() == submissions,
        "local PREPARE binds the write without submitting it");
  auto run = prepared->Execute();
  CheckCountRow(*run, "0", "local execution submits the deferred write and answers Count 0");
  Check(g.athena.Submissions().size() == submissions + 1, "the deferred write executes once");
  g.athena.override_op["GetPreparedStatement"] = FakeResponse::Error(400, "AccessDeniedException", "access denied");
  const auto before_denied = g.athena.Submissions().size();
  const auto metadata_before_denied = g.athena.Count("GetQueryResults");
  auto error = g.t.QueryError("SELECT * FROM athena_query('ath', 'EXECUTE ins')");
  Check(Contains(error, "AccessDeniedException") && Contains(error, "not submitted") &&
            g.athena.Submissions().size() == before_denied &&
            g.athena.Count("GetQueryResults") == metadata_before_denied && g.athena.S3Gets().empty(),
        "denied prepared-statement lookup fails before submission or result retrieval: " + error);
}

FED_TEST(CsvBucketWriteWithoutAResultRecognizesTheMissingResultCodes) {
  ResultlessWriteFixture g;
  g.athena.s3_status = 404;
  auto error = g.t.QueryError("SELECT * FROM athena_query('ath', 'SELECT id FROM sales.orders')");
  Check(Contains(error, "RESULT_NOT_FOUND") && Contains(error, ".csv.metadata: GetObject answered HTTP 404"),
        "a SELECT with no result still reports both missing metadata sources: " + error);
  const auto gets = g.athena.S3Gets().size();
  g.athena.statement_type = "DML";
  g.athena.substatement_type = "INSERT";
  for (const char *body : {"{\"AthenaErrorCode\":\"RESULT_NOT_FOUND\",\"Message\":\"Could not find results\"}",
                           "{\"ErrorCode\":\"RESULT_NOT_FOUND\",\"Message\":\"Could not find results\"}",
                           " \n{ \"AthenaErrorCode\" : \"RESULT_NOT_FOUND\", \"ErrorCode\" : \"RESULT_NOT_FOUND\", "
                           "\"Message\" : \"Could not find results\" }\n"}) {
    g.athena.override_op["GetQueryResults"] = FakeResponse::Json(body, 400);
    auto result = g.t.Query("SELECT * FROM athena_query('ath', '" + string(INSERT_SQL) + "')");
    CheckCountRow(*result, "0",
                  "recognized missing-result codes answer zero even with statement metadata and whitespace");
  }
  g.athena.override_op.erase("GetQueryResults");
  g.athena.query_results_body = "{\"ResultSet\":{\"ResultSetMetadata\":null},\"UpdateCount\":null}";
  auto empty = g.t.Query("SELECT * FROM athena_query('ath', '" + string(INSERT_SQL) + "')");
  CheckCountRow(*empty, "0", "successful empty metadata retains its zero-count behavior");
  Check(g.athena.S3Gets().size() == gets, "neither missing nor empty write metadata reads S3");
}

FED_TEST(CsvMissingResultUsesResponseBeforeSigningDiagnostics) {
  DuckDbBucketFixture g;
  g.athena.accept_writes = true;
  g.athena.s3_status = 404;
  g.athena.prepared_statements["ins"] = INSERT_TEXT;
  g.athena.override_op["GetQueryResults"] = FakeResponse::Json(
      "{\"__type\":\"ExpiredTokenException\",\"AthenaErrorCode\":\"RESULT_NOT_FOUND\",\"Message\":\"Could not find "
      "results\"}",
      400);
  const auto error = g.t.QueryError("SELECT * FROM athena_query('ath', 'EXECUTE ins')");
  Check(Contains(error, "signed with DuckDB secret 'fedtest_identity'") && Contains(error, "session token has expired"),
        "the named fixture identity adds signing diagnostics to the reported metadata error: " + error);
  auto result = g.t.Query("SELECT * FROM athena_query('ath', '" + string(INSERT_SQL) + "')");
  CheckCountRow(*result, "0", "missing-result classification uses the response body before signing diagnostics");
  Check(g.athena.S3Gets().empty(), "the response body identifies the missing result without reading S3");
}

namespace {

const duckdb::vector<FakeResponse> UNRELATED_OR_MALFORMED_RESULT_ERRORS = {
    FakeResponse::Json("{\"AthenaErrorCode\":\"RESULT_NOT_FOUND\",\"Message\":\"KMS key is in invalid state.\"}", 400),
    FakeResponse::Json("{\"AthenaErrorCode\":\"RESULT_NOT_FOUND\",\"Message\":\"KMS key not found for this result.\"}",
                       400),
    FakeResponse::Error(500, "InternalServerException", "RESULT_NOT_FOUND"),
    FakeResponse::Error(403, "AccessDeniedException", "RESULT_NOT_FOUND"),
    FakeResponse::Json("{\"AthenaErrorCode\":\"RESULT_NOT_FOUND\",\"Message\":\"Could not find results\"}", 500),
    FakeResponse::Json("{\"AthenaErrorCode\":\"RESULT_NOT_FOUND\",\"Message\":\"Could not find results\"}", 403),
    FakeResponse::Json("{\"Message\":\"RESULT_NOT_FOUND\"}", 400),
    FakeResponse::Json("{\"Message\":\"Could not find results\"}", 400),
    FakeResponse::Error(
        400, "InvalidRequestException",
        "answered HTTP 400: {\"AthenaErrorCode\":\"RESULT_NOT_FOUND\",\"Message\":\"Could not find results\"}"),
    FakeResponse::Json(
        "{\"AthenaErrorCode\":\"RESULT_NOT_FOUND\",\"ErrorCode\":\"OTHER\",\"Message\":\"Could not find results\"}",
        400),
    FakeResponse::Json(
        "{\"AthenaErrorCode\":\"OTHER\",\"ErrorCode\":\"RESULT_NOT_FOUND\",\"Message\":\"Could not find results\"}",
        400),
    FakeResponse::Json(
        "{\"AthenaErrorCode\":null,\"ErrorCode\":\"RESULT_NOT_FOUND\",\"Message\":\"Could not find results\"}", 400),
    FakeResponse::Json("{\"AthenaErrorCode\":7,\"Message\":\"Could not find results\"}", 400),
    FakeResponse::Json("{\"AthenaErrorCode\":\"RESULT_NOT_FOUND\\u0000OTHER\",\"Message\":\"Could not find results\"}",
                       400),
    FakeResponse::Json("{\"AthenaErrorCode\":\"RESULT_NOT_FOUND\",\"Message\":\"Could not find results\"} trailing",
                       400),
    FakeResponse::Json("[{\"AthenaErrorCode\":\"RESULT_NOT_FOUND\",\"Message\":\"Could not find results\"}]", 400),
    FakeResponse::Json("{\"AthenaErrorCode\":\"RESULT_NOT_FOUND\",\"Message\":\"Could not find results\"", 400),
    FakeResponse::Json("{\"AthenaErrorCode\":\"RESULT_NOT_FOUND\"}", 400),
    FakeResponse::Json("{\"AthenaErrorCode\":\"RESULT_NOT_FOUND\",\"Message\":null}", 400),
    FakeResponse::Json("{\"AthenaErrorCode\":\"RESULT_NOT_FOUND\",\"Message\":7}", 400),
    FakeResponse::Json("{\"AthenaErrorCode\":\"RESULT_NOT_FOUND\",\"Message\":\"Other error\"}", 400),
    FakeResponse::Json("{\"AthenaErrorCode\":\"RESULT_NOT_FOUND\",\"Message\":\"Could not find results\\u0000OTHER\"}",
                       400)};

}

FED_TEST(CsvMissingResultFallbackRejectsOtherServiceErrors) {
  DuckDbBucketFixture g;
  g.athena.accept_writes = true;
  g.athena.statement_type = "DML";
  g.athena.substatement_type = "INSERT";
  for (const auto &response : UNRELATED_OR_MALFORMED_RESULT_ERRORS) {
    g.athena.override_op["GetQueryResults"] = response;
    const auto error = g.t.QueryError("SELECT * FROM athena_query('ath', '" + string(INSERT_SQL) + "')");
    Check(Contains(error, "could not describe its result") && g.athena.S3Gets().empty(),
          "an unrelated or malformed service error remains an error: " + response.body);
  }
}

FED_TEST(CsvMissingResultFallbackKeepsTheObjectCountAfterAnUnrelatedMetadataError) {
  DuckDbBucketFixture g;
  g.athena.accept_writes = true;
  g.athena.statement_type.clear();
  g.athena.substatement_type.clear();
  g.athena.override_op["GetQueryResults"] = FakeResponse::Error(500, "InternalServerException", "RESULT_NOT_FOUND");
  g.athena.csv_body = "\"Count\"\n\"7\"\n";
  auto fallback = g.t.Query("SELECT * FROM athena_query('ath', '" + string(INSERT_SQL) + "')");
  CheckCountRow(*fallback, "7", "an untyped write keeps reading its Count object after an unrelated metadata error");
  Check(g.athena.S3Gets().size() == 1, "the unrelated error uses the existing object fallback");
  g.athena.override_op["GetQueryResults"] = FakeResponse::Json(
      "{\"AthenaErrorCode\":\"RESULT_NOT_FOUND\",\"Message\":\"KMS key is in invalid state.\"}", 400);
  auto kms = g.t.Query("SELECT * FROM athena_query('ath', '" + string(INSERT_SQL) + "')");
  CheckCountRow(*kms, "7", "an untyped write keeps its object count when metadata retrieval reports a KMS failure");
  Check(g.athena.S3Gets().size() == 2, "the KMS error retains the existing object fallback");
}

FED_TEST(ArrowWriteMissingMetadataKeepsItsStreamCount) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  AttachAthena(t);
  athena.accept_writes = true;
  athena.statement_type.clear();
  athena.substatement_type.clear();
  athena.override_op["GetQueryResults"] = RESULT_NOT_FOUND;
  athena.rewrite_stream = [&](const string &, const string &) { return athena.StoreIpc("SELECT 7::BIGINT AS Count"); };
  auto result = t.Query("SELECT * FROM athena_query('ath', '" + string(INSERT_SQL) + "')");
  CheckCountRow(*result, "7", "missing metadata on the Arrow route preserves its nonzero stream count");
  Check(athena.Submissions().size() == 1 && athena.Count("GetQueryResults") == 1 && athena.StreamGets().size() == 1 &&
            athena.S3Gets().empty(),
        "the Arrow write executes once and reads its stream instead of synthesizing a bucket count");
}

FED_TEST(CsvReadKeepsItsRowsWhenTheServiceReportsAWrite) {
  BucketWriteFixture f;
  ExpectUpdateCountStatement(f.athena, "DDL", "CREATE_TABLE_AS_SELECT", ".csv",
                             MockAthena::QueryResultsJson(3, {{"id", "bigint", 19, 0}}, {{"id"}, {"7"}}));
  f.athena.s3_status = 200;
  f.athena.csv_body = "\"id\"\n\"7\"\n";
  const string query = "SELECT * FROM athena_query('ath', 'WITH q AS (SELECT 7 AS id) SELECT id FROM q')";
  auto result = f.t.Query(query);
  Check(result->GetNames().size() == 1 && result->GetNames()[0].GetIdentifierName() == "id" &&
            result->RowCount() == 1 && ValueAt(*result, 0, 0).ToString() == "7",
        "a recognized read preserves its result schema and rows instead of replacing them with UpdateCount");
  Check(f.athena.Count("GetQueryResults") == 1 && f.athena.S3Gets().size() == 1,
        "the execution describes its result once");
}

namespace {

struct PreparedWriteFixture : BucketWriteFixture {
  PreparedWriteFixture() {
    athena.prepared_statements = {
        {"pi", INSERT_TEXT},
        {"p@1:x", INSERT_TEXT},
        {"pc", "CREATE TABLE sales.copy WITH (table_type = 'ICEBERG') AS SELECT * FROM sales.orders"},
        {"pu", "UNLOAD (SELECT * FROM sales.orders) TO 's3://results-bucket/unload/' WITH (format = 'PARQUET')"},
        {"ps", "SELECT id, name FROM sales.orders WHERE id = ?"}};
  }
};

}

FED_TEST(CsvExecuteOfAPreparedStatementFollowsItsPreparedText) {
  PreparedWriteFixture f;
  ExpectUpdateCountStatement(f.athena, "UTILITY", "PREPARE", ".txt", UpdateCountResults(0));
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', 'PREPARE pi FROM " + string(INSERT_SQL) + "')")), "0",
          "PREPARE of an INSERT answers 0");
  Check(f.athena.Count("GetPreparedStatement") == 0, "without asking the service about any prepared statement");
  const auto results_after_prepare = f.athena.Count("GetQueryResults");
  ExpectUpdateCountStatement(f.athena, "DML", "EXECUTE", "", UpdateCountResults(1));
  auto handle = f.t.con.Prepare("SELECT * FROM athena_query('ath', 'EXECUTE pi')");
  Check(!handle->HasError() && f.athena.Submissions().size() == 1 && f.athena.Count("GetPreparedStatement") == 1 &&
            Contains(f.athena.Bodies("GetPreparedStatement").back(), "\"StatementName\":\"pi\"") &&
            Contains(f.athena.Bodies("GetPreparedStatement").back(), "\"WorkGroup\":\"primary\""),
        "binding an EXECUTE of a prepared statement asks athena:GetPreparedStatement for its text, by name in the "
        "catalog's workgroup, and an INSERT text submits nothing at bind");
  for (const char *spelling : {"execute pi;", "/* run it */ EXECUTE pi", "EXECUTE p@1:x USING 1"}) {
    const auto asked = f.athena.Count("GetPreparedStatement");
    auto other = f.t.con.Prepare("SELECT * FROM athena_query('ath', '" + string(spelling) + "')");
    Check(!other->HasError() && f.athena.Submissions().size() == 1 &&
              f.athena.Count("GetPreparedStatement") == asked + 1 &&
              Contains(f.athena.Bodies("GetPreparedStatement").back(),
                       string("\"StatementName\":\"") + (Contains(spelling, "@") ? "p@1:x" : "pi") + "\""),
          string("the name is read after the EXECUTE keyword whatever surrounds it, with the characters Athena allows "
                 "in it: ") +
              spelling);
  }
  auto run = handle->Execute();
  Check(!run->HasError() && f.athena.Submissions().size() == 2, "the EXECUTE runs at its first scan");
  CheckCountRow(*run, "1",
                "and returns the Count row: one Count BIGINT row carrying the update count the wire reports, the row "
                "it inserted");
  Check(f.athena.S3Gets().empty(),
        "nothing is read from S3: GetQueryResults returned no row, so engine version 3 wrote no result object");
  Check(f.athena.Count("GetQueryResults") == results_after_prepare + 1,
        "GetQueryResults is called exactly once for the EXECUTE, at the scan, asking for one row; its answer carries "
        "the count the scan serves");
}

FED_TEST(CsvExecuteOfAPreparedWriteAnswersItsCountWithoutAnObjectRead) {
  PreparedWriteFixture f;
  ExpectUpdateCountStatement(f.athena, "DML", "EXECUTE", "", UpdateCountResults(0));
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', 'EXECUTE pi')")), "0",
          "EXECUTE of a prepared write with UpdateCount zero returns zero without reading a result object");
  Check(f.athena.S3Gets().empty(), "still with no S3 request");
  for (const auto *kind : {"pc", "pu"}) {
    const auto submissions = f.athena.Submissions().size();
    ExpectUpdateCountStatement(f.athena, "DML", kind == string("pc") ? "CREATE_TABLE_AS_SELECT" : "UNLOAD", "",
                               UpdateCountResults(5));
    auto handle = f.t.con.Prepare("SELECT * FROM athena_query('ath', 'EXECUTE " + string(kind) + "')");
    Check(!handle->HasError() && f.athena.Submissions().size() == submissions,
          string("a prepared CTAS or UNLOAD is a write too: binding its EXECUTE submits nothing: ") + kind);
    CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', 'EXECUTE " + string(kind) + "')")), "5",
            string("and running it answers the count: ") + kind);
    Check(f.athena.Submissions().size() == submissions + 1 && f.athena.S3Gets().empty(),
          string("from one execution with no object read: ") + kind);
  }
}

FED_TEST(CsvExecuteOfAPreparedSelectIsRefusedAndACancelEndsADeferredExecute) {
  PreparedWriteFixture f;
  const auto submissions_before_select = f.athena.Submissions().size();
  auto handle = f.t.con.Prepare("SELECT * FROM athena_query('ath', 'EXECUTE ps USING 1')");
  Check(handle->HasError() && Contains(handle->GetError(), "row-returning EXECUTE") &&
            f.athena.Submissions().size() == submissions_before_select,
        "a prepared SELECT is refused because its mutable definition cannot fix the schema before execution");
  Check(Contains(f.t.QueryError("SELECT * FROM athena_query('ath', 'EXECUTE ps USING 99')"),
                 "Submit the SELECT text directly") &&
            f.athena.Submissions().size() == submissions_before_select,
        "the error explains how to run the SELECT without executing a mutable name during binding");
  ExpectUpdateCountStatement(f.athena, "DML", "EXECUTE", "", UpdateCountResults(1));
  const auto results_before = f.athena.Count("GetQueryResults");
  const auto gets_before = f.athena.S3Gets().size();
  InterruptOn(f, "GetQueryResults");
  Check(Contains(f.t.QueryError("SELECT * FROM athena_query('ath', 'EXECUTE pi')"), "nterrupt") &&
            f.athena.Count("GetQueryResults") == results_before + 1 && f.athena.S3Gets().size() == gets_before,
        "a cancel during a deferred EXECUTE's GetQueryResults ends the statement after that one call, with no count "
        "and no object read");
  f.athena.on_rpc = nullptr;
}

FED_TEST(CsvExecuteRefusesUnavailablePreparedText) {
  BucketWriteFixture f;
  const string execute = "SELECT * FROM athena_query('ath', 'EXECUTE pi')";
  for (const char *failure : {"AccessDeniedException", "ResourceNotFoundException", "InternalServerException"}) {
    f.athena.override_op["GetPreparedStatement"] = FakeResponse::Error(400, failure, "lookup failed");
    auto prepared = f.t.con.Prepare(execute);
    Check(prepared->HasError() && Contains(prepared->GetError(), failure) &&
              Contains(prepared->GetError(), "not submitted"),
          string(failure) + ": PREPARE preserves the lookup failure");
    for (const auto &sql : {execute, "DESCRIBE " + execute, "EXPLAIN " + execute, "CREATE VIEW denied AS " + execute,
                            execute + " WHERE false"}) {
      Check(Contains(f.t.QueryError(sql), failure), "each bind stops at the failed lookup");
    }
    Check(f.athena.Submissions().empty() && f.athena.Count("GetQueryResults") == 0 && f.athena.S3Gets().empty(),
          "a lookup failure never submits or reads results");
  }
}

namespace {

struct PreparedInsertFixture : BucketWriteFixture {
  PreparedInsertFixture() {
    athena.prepared_statements["pi"] = INSERT_TEXT;
    ExpectUpdateCountStatement(athena, "DML", "EXECUTE", "", UpdateCountResults(1));
  }
};

void ExecuteBindsReadThePreparedText(PreparedInsertFixture &f, const string &execute) {
  f.t.Query("ATTACH 'athena://us-east-1' AS ro (TYPE athena, READ_ONLY)");
  Check(Contains(f.t.QueryError("SELECT * FROM athena_query('ro', 'EXECUTE pi')"), "read-only") &&
            Contains(f.t.QueryError("SELECT * FROM athena_query('ro', 'VACUUM sales.orders')"), "read-only") &&
            f.athena.Submissions().empty() && f.athena.Count("GetPreparedStatement") == 0,
        "on a read-only catalog athena_query refuses an EXECUTE and a VACUUM before anything is submitted or asked");
  auto prepared = f.t.con.Prepare(execute);
  Check(!prepared->HasError() && f.athena.Submissions().empty() && f.athena.Count("GetPreparedStatement") == 1,
        "PREPARE of the statement runs nothing: one GetPreparedStatement read the prepared text, an INSERT, so the "
        "EXECUTE waits for the scan like the INSERT itself would");
  auto run = prepared->Execute();
  Check(!run->HasError() && run->Fetch()->GetValue(0, 0).ToString() == "1" && f.athena.Submissions().size() == 1,
        "EXECUTE runs it once and answers the count");
  run = prepared->Execute();
  Check(!run->HasError() && run->Fetch()->GetValue(0, 0).ToString() == "1" && f.athena.Submissions().size() == 2,
        "a second EXECUTE runs it again");
  CheckEq(Joined(f.t.Rows("SELECT column_name, column_type FROM (DESCRIBE " + execute + ")")), "Count|BIGINT",
          "DESCRIBE shows the Count BIGINT column");
  f.t.Query("EXPLAIN " + execute);
  Check(f.athena.Submissions().size() == 2, "DESCRIBE and EXPLAIN ran nothing");
  Check(f.athena.Count("GetPreparedStatement") == 5,
        "every bind asked once for the prepared text: the PREPARE, two EXECUTEs, DESCRIBE and EXPLAIN");
}

}

FED_TEST(CsvExecuteCountAcrossTheStatementLifecycle) {
  PreparedInsertFixture f;
  const string execute = "SELECT * FROM athena_query('ath', 'EXECUTE pi')";
  ExecuteBindsReadThePreparedText(f, execute);
  CheckEq(Joined(f.t.Rows(execute)) + ";" + Joined(f.t.Rows(execute)), "1;1", "the same statement twice answers twice");
  const string sub = "(SELECT Count FROM athena_query('ath', 'EXECUTE pi'))";
  CheckEq(f.t.Scalar("SELECT " + sub + " + " + sub), "2", "two athena_query references in one statement both answer");
  Check(f.athena.Submissions().size() == 6, "and each ran its own execution: six in all");
  CheckEq(Joined(f.t.Rows(execute + " WHERE false")), "",
          "a scan the plan never opens runs nothing: a filter that is always false");
  Check(f.athena.Submissions().size() == 6, "so nothing was submitted for it");
  const auto results_before_recursion = f.athena.Count("GetQueryResults");
  CheckEq(f.t.Scalar("WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r, athena_query('ath', 'EXECUTE "
                     "pi') WHERE n < 3) SELECT max(n) FROM r"),
          "3", "a recursive query opens the scan on every iteration");
  Check(f.athena.Submissions().size() == 7 && f.athena.Count("GetQueryResults") > results_before_recursion + 1,
        "the EXECUTE ran once, a handle submits once and serves again, and each open asked GetQueryResults for its "
        "count");
  f.t.Query("CREATE VIEW executes AS " + execute);
  Check(f.athena.Submissions().size() == 7, "a view over the statement runs nothing at creation");
  CheckEq(Joined(f.t.Rows("SELECT * FROM executes")) + ";" + Joined(f.t.Rows("SELECT * FROM executes")), "1;1",
          "and each read of the view runs it once");
  Check(f.athena.Submissions().size() == 9 && f.athena.S3Gets().empty(), "nine submissions, no object read");
}

FED_TEST(CsvExecuteCountFollowsTheEngineAndTheColumnsTheExecutionDescribes) {
  PreparedInsertFixture f;
  const string execute = "SELECT * FROM athena_query('ath', 'EXECUTE pi')";
  f.t.Query("SET athena_engine_version = 'DuckDB'");
  f.athena.query_results_body = DUCKDB_COUNT_RESULTS;
  f.athena.csv_body = "\"Count\"\n\"4\"\n";
  f.athena.s3_status = 200;
  CheckEq(Joined(f.t.Rows(execute)), "4",
          "switched to an engine that answers an EXECUTE with a Count row and writes it, the scan sees the row, so the "
          "object is read as described and the engine's own count is the answer, not UpdateCount");
  Check(MockAthena::Field(f.athena.Bodies("StartQueryExecution").back(), "EngineVersion") == "DuckDB" &&
            f.athena.S3Gets().size() == 1 && Contains(f.athena.S3Gets().back(), f.athena.Submissions().back().id),
        "the submission carried the switch and that one object was read");
  f.t.Query("RESET athena_engine_version");
  f.athena.csv_body.clear();
  f.athena.s3_status = 404;
  ExpectUpdateCountStatement(f.athena, "DML", "EXECUTE", ".csv", SELECT_HEADER_ONLY_RESULTS);
  auto error = f.t.QueryError(execute);
  Check(Contains(error, "EXECUTE that describes columns id, name where") &&
            Contains(error, "Bind the statement again") && f.athena.S3Gets().size() == 1,
        "an EXECUTE bound as a write whose execution returns rows under other columns, as if its prepared statement "
        "had been re-prepared as a SELECT between bind and scan, fails loudly instead of answering a count: the "
        "scan's shape was fixed at bind: " +
            error);
  ExpectUpdateCountStatement(f.athena, "DML", "EXECUTE", ".csv", V3_SELECT_WITHOUT_ROWS_RESULTS);
  Check(Contains(f.t.QueryError(execute), "EXECUTE that describes columns id, name where"),
        "and so does one answered with a SELECT's columns and no row at all");
  ExpectUpdateCountStatement(f.athena, "DML", "INSERT", ".csv",
                             MockAthena::QueryResultsJson(4, {{"id", "bigint", 19, 0}}, {{"id"}, {"7"}}));
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', '" + string(INSERT_SQL) + "')")), "4",
          "a write by its text whose execution carries rows under other columns still answers UpdateCount: the "
          "shape is fixed at bind and the text said write; only an EXECUTE can change kind underneath");
}

FED_TEST(CsvExecuteCountOfAFailingOrCancelledPreparedWrite) {
  PreparedInsertFixture f;
  const string execute = "SELECT * FROM athena_query('ath', 'EXECUTE pi')";
  f.athena.force_state = "FAILED";
  f.athena.force_reason = "GENERIC_INTERNAL_ERROR: the prepared write failed";
  auto failing = f.t.con.Prepare(execute);
  Check(!failing->HasError(), "PREPARE of a deferred EXECUTE Athena will fail still runs nothing");
  auto failed = failing->Execute();
  Check(failed->HasError() && Contains(failed->GetError(), "the prepared write failed"),
        "its EXECUTE reports Athena's failure reason at the scan: " + failed->GetError());
  f.athena.force_state.clear();
  f.athena.force_reason.clear();
  const auto stopped_before = f.athena.Stopped().size();
  InterruptOn(f, "StartQueryExecution");
  Check(Contains(f.t.QueryError(execute), "nterrupt") && f.athena.Stopped().size() == stopped_before + 1,
        "a cancel while the EXECUTE is being submitted stops the execution it started");
  const auto asked_before = f.athena.Count("GetPreparedStatement");
  const auto submissions_before_cancel = f.athena.Submissions().size();
  InterruptOn(f, "GetPreparedStatement");
  Check(Contains(f.t.QueryError(execute), "nterrupt") && f.athena.Count("GetPreparedStatement") == asked_before + 1 &&
            f.athena.Submissions().size() == submissions_before_cancel &&
            f.athena.Stopped().size() == stopped_before + 1,
        "a cancel during GetPreparedStatement ends the statement at bind, before anything is submitted");
  f.athena.on_rpc = nullptr;
}

const string INSTANT = "2024-01-02 03:04:05";
const string LATER = "2024-06-07 08:09:10";
const string INSTANT_IN_LOS_ANGELES = "2024-01-01 19:04:05-08";
const string LATER_IN_LOS_ANGELES = "2024-06-07 01:09:10-07";
const string ZONED_FILL = "SELECT * FROM (VALUES (1, TIMESTAMPTZ '" + INSTANT + "+00', TIMESTAMP '" + INSTANT +
                          "'), (2, TIMESTAMPTZ '" + LATER + "+00', TIMESTAMP '" + LATER +
                          "')) v(id, modstamp, created)";
const char ENGINE_DESCRIBED[] = "id|INTEGER;modstamp|TIMESTAMP WITH TIME ZONE;created|TIMESTAMP";
const char GLUE_DESCRIBED[] = "id|INTEGER;modstamp|TIMESTAMP;created|TIMESTAMP";

const duckdb::vector<MockColumn> ZONED_COLUMNS = {{"id", "int"}, {"modstamp", "timestamp"}, {"created", "timestamp"}};

FED_TEST(CsvFallbackKeepsTheEnginesZonedTimestampDeclaration) {
  {
    for (const bool encrypted : {false, true}) {
      TypedTableFixture f(ZONED_COLUMNS, ZONED_FILL);
      if (encrypted) {
        EncryptResults(f.athena, "CSE_KMS", TEST_KMS_KEY);
      } else {
        f.athena.s3_status = 403;
      }
      f.t.Query("SET disabled_optimizers = 'remote_pushdown'");
      CheckEq(f.t.Described("ath.v3db.typed"), ENGINE_DESCRIBED, "the fallback retains the engine's zoned declaration");
      CheckEq(Joined(f.t.Rows("SELECT id, modstamp, created FROM ath.v3db.typed ORDER BY id")),
              "1|" + INSTANT + "+00|" + INSTANT + ";2|" + LATER + "+00|" + LATER,
              "the fallback preserves both zoned and naive timestamps");
      CheckRowsCameThroughGetQueryResults(f.athena, encrypted ? 0 : 1, 2,
                                          "the table scan describes the result, then reads one page");
    }
  }
}

FED_TEST(CsvGlueTimestampColumnTheEngineTypesZonedIsDeclaredAsTheEngineDoes) {
  {
    const string engine = duckdb::ATHENA_ENGINE_DUCKDB;
    TypedTableFixture f(ZONED_COLUMNS, ZONED_FILL);
    CheckEq(f.DeclaredTypes(), "id:INTEGER;modstamp:TIMESTAMP;created:TIMESTAMP",
            engine + ": before any bind the catalog shows the Glue declaration");
    Check(f.athena.Submissions().empty(), engine + ": and no statement ran");
    f.t.Query("SET disabled_optimizers = 'remote_pushdown'");
    CheckEq(f.t.Described("ath.v3db.typed"), ENGINE_DESCRIBED,
            engine + ": DESCRIBE declares the column as the engine does");
    Check(f.athena.Submissions().size() == 1 && Contains(f.athena.LastQuery(), "WHERE 1 = 0") &&
              f.athena.S3Gets().empty(),
          engine + ": through one type query of the table, whose result object is never read: " + f.athena.LastQuery());
    CheckEq(f.DeclaredTypes(), "id:INTEGER;modstamp:TIMESTAMP WITH TIME ZONE;created:TIMESTAMP",
            engine + ": duckdb_columns shows the adopted type after the bind");
    CheckEq(Joined(f.t.Rows("SELECT id, modstamp, created FROM ath.v3db.typed ORDER BY id")),
            "1|" + INSTANT + "+00|" + INSTANT + ";2|" + LATER + "+00|" + LATER,
            engine + ": the CSV scan parses the zoned text as the instant and the naive text as declared");
    Check(f.athena.Submissions().size() == 2 && !Contains(f.athena.LastQuery(), "1 = 0"),
          engine + ": the scan ran its own statement after no second type query: " + f.athena.LastQuery());
    f.t.Query("DESCRIBE ath.v3db.typed");
    Check(f.athena.Submissions().size() == 2, engine + ": a later bind reads the adopted type without a type query");
  }
}

FED_TEST(CsvPushedFragmentTypesTheColumnAsTheEngineDoesBeforeAndAfterTheFirstBind) {
  TypedTableFixture f(ZONED_COLUMNS, ZONED_FILL);
  f.t.Query("CREATE TEMP TABLE early AS SELECT modstamp FROM ath.v3db.typed WHERE id = 1");
  CheckEq(f.t.Scalar("SELECT typeof(modstamp) || ':' || modstamp FROM early"),
          "TIMESTAMP WITH TIME ZONE:" + INSTANT + "+00",
          "before any bind of the scan a pushed fragment types the column from the engine's ColumnInfo");
  Check(f.athena.Submissions().size() == 1 && Contains(f.athena.LastQuery(), "WHERE"),
        "without a type query, since a pushed statement never binds the scan: " + f.athena.LastQuery());
  f.t.Query("CREATE TEMP TABLE loc AS SELECT 2 AS id");
  CheckEq(Joined(f.t.Rows("SELECT typeof(modstamp), modstamp FROM (SELECT modstamp FROM ath.v3db.typed WHERE id = 1 "
                          "UNION ALL SELECT a.modstamp FROM ath.v3db.typed a JOIN loc USING (id)) ORDER BY 2")),
          "TIMESTAMP WITH TIME ZONE|" + INSTANT + "+00;TIMESTAMP WITH TIME ZONE|" + LATER + "+00",
          "a pushed branch and a scanned branch of one statement agree on the type and the instants");
  const auto submissions = f.athena.Submissions();
  Check(submissions.size() == 4 && Contains(submissions[1].query, "(id = 1)") &&
            Contains(submissions[2].query, "WHERE 1 = 0") && !Contains(submissions[3].query, "WHERE"),
        "the pushed branch ran at the rewrite, then the scan's bind ran the type query, then the scan read the table");
  CheckEq(f.t.Described("ath.v3db.typed"), ENGINE_DESCRIBED, "the scan's bind adopted the declaration");
  f.t.Query("CREATE TEMP TABLE late AS SELECT modstamp FROM ath.v3db.typed WHERE id = 1");
  Check(f.athena.Submissions().size() == 5 && Contains(f.athena.LastQuery(), "WHERE"),
        "the next pushed fragment ran as such: " + f.athena.LastQuery());
  CheckEq(f.t.Scalar("SELECT typeof(modstamp) || ':' || modstamp FROM late"),
          "TIMESTAMP WITH TIME ZONE:" + INSTANT + "+00",
          "and its rows are typed from the engine's ColumnInfo, the same type the adopted declaration carries");
  if (f.t.con.Query("SET TimeZone = 'America/Los_Angeles'")->HasError()) {
    Check(true, "an engine without ICU has one session zone, so the UTC rendering is the only one");
    return;
  }
  CheckEq(Joined(f.t.Rows("SELECT CAST(modstamp AS VARCHAR) FROM (SELECT modstamp FROM ath.v3db.typed WHERE id = 1 "
                          "UNION ALL SELECT a.modstamp FROM ath.v3db.typed a JOIN loc USING (id)) ORDER BY 1")),
          INSTANT_IN_LOS_ANGELES + ";" + LATER_IN_LOS_ANGELES,
          "in a non-UTC session both branches render the same instants, which a naive branch could not");
}

FED_TEST(CsvTypeDiscoveryTypedFromTheMetadataSidecarAdoptsTheSame) {
  TypedTableFixture f(ZONED_COLUMNS, ZONED_FILL);
  TypeTheNextFromTheSidecar(f.athena, Sidecar("qid-1", "",
                                              {SidecarColumn("id", "integer", 10, 0),
                                               SidecarColumn("modstamp", "timestamp with time zone", 3, 0),
                                               SidecarColumn("created", "timestamp", 3, 0)}));
  CheckEq(f.t.Described("ath.v3db.typed"), ENGINE_DESCRIBED,
          "a type query typed from the result metadata sidecar adopts the zoned column too");
  Check(f.athena.S3Gets().size() == 1 && Contains(f.athena.S3Gets().back(), "qid-1.csv.metadata"),
        "after GetQueryResults failed the sidecar was read, and nothing else");
}

FED_TEST(CsvTypeDiscoveryFindingNaiveTimestampsKeepsTheGlueDeclarationAndRunsOnce) {
  TypedTableFixture f(
      ZONED_COLUMNS, "SELECT 1 AS id, TIMESTAMP '" + INSTANT + "' AS modstamp, TIMESTAMP '" + INSTANT + "' AS created");
  CheckEq(f.t.Described("ath.v3db.typed"), GLUE_DESCRIBED, "a naive arrival keeps the Glue declaration");
  Check(f.athena.Submissions().size() == 1 && Contains(f.athena.LastQuery(), "WHERE 1 = 0"),
        "after the one type query");
  f.t.Query("DESCRIBE ath.v3db.typed");
  f.t.Query("SET disabled_optimizers = 'remote_pushdown'");
  CheckEq(f.t.Scalar("SELECT modstamp FROM ath.v3db.typed"), INSTANT, "the scan reads the naive value");
  Check(f.athena.Submissions().size() == 2, "and the type query never repeats for a table it has typed");
}

FED_TEST(CsvZonedTimestampAcrossTheStatementLifecycle) {
  TypedTableFixture f(ZONED_COLUMNS, ZONED_FILL);
  f.t.Query("SET disabled_optimizers = 'remote_pushdown'");
  f.t.Query("PREPARE p AS SELECT max(modstamp) FROM ath.v3db.typed WHERE id > ?");
  Check(f.athena.Submissions().size() == 1 && Contains(f.athena.LastQuery(), "WHERE 1 = 0"),
        "PREPARE binds the scan, which runs the type query once: " + f.athena.LastQuery());
  CheckEq(f.t.Scalar("EXECUTE p(0)"), LATER + "+00", "EXECUTE over the adopted scan");
  CheckEq(f.t.Scalar("EXECUTE p(1)"), LATER + "+00", "EXECUTE again");
  Check(f.athena.Submissions().size() == 3 && !Contains(f.athena.LastQuery(), "1 = 0"),
        "each EXECUTE rebinds without a type query and reads the table once: " + f.athena.LastQuery());
  Check(!f.t.Rows("EXPLAIN SELECT modstamp FROM ath.v3db.typed").empty() && f.athena.Submissions().size() == 3,
        "EXPLAIN binds the adopted scan and submits nothing");
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.v3db.typed a JOIN ath.v3db.typed b USING (modstamp)"), "2",
          "two scans of one table in one statement");
  CheckEq(f.t.Scalar("SELECT min(modstamp) FROM ath.v3db.typed"), INSTANT + "+00", "the statement repeats");
  CheckEq(f.t.Described("ath.v3db.typed"), ENGINE_DESCRIBED, "DESCRIBE reads the adopted declaration");
  Check(f.athena.Submissions().size() == 6, "two reads for the join, one for the repeat, none for DESCRIBE");
  if (f.t.con.Query("SET TimeZone = 'America/Los_Angeles'")->HasError()) {
    Check(true, "an engine without ICU has one session zone, so the UTC rendering is the only one");
    return;
  }
  CheckEq(f.t.Scalar("SELECT CAST(min(modstamp) AS VARCHAR) FROM ath.v3db.typed"), INSTANT_IN_LOS_ANGELES,
          "a SET TimeZone between two statements reaches the next scan");
  f.t.Query("CREATE TEMP TABLE copied AS SELECT modstamp FROM ath.v3db.typed WHERE id = 1");
  CheckEq(f.t.Scalar("SELECT CAST(modstamp AS VARCHAR) FROM copied"), INSTANT_IN_LOS_ANGELES,
          "and a local copy of the rows renders the same wall clock");
  Check(
      f.athena.Submissions().size() == 8 && f.athena.Count("GetQueryResults") == 1,
      "the two statements after the SET read the table once each, and the type query described the table once in all");
}

FED_TEST(CsvEngineDriftDuringTimestampTypeDiscoveryRemainsRetryable) {
  TypedTableFixture f(ZONED_COLUMNS, ZONED_FILL);
  NoPushdown(f.t);
  f.athena.workgroups["primary"].effective_engine = duckdb::ATHENA_ENGINE_VERSION_3;
  const auto error = f.t.QueryError("DESCRIBE ath.v3db.typed");
  Check(Contains(error, "moved to that engine after this catalog was attached"),
        "the refused timestamp type query fails the bind instead of publishing the Glue declaration: " + error);
  Check(f.athena.Submissions().size() == 1 && f.athena.Count("GetQueryResults") == 0 && f.athena.S3Gets().empty(),
        "the refused type query reads neither metadata nor rows");
  CheckEq(f.t.Described("ath.v3db.typed"), ENGINE_DESCRIBED,
          "the next bind queries the selected engine and adopts its zoned declaration");
  const auto submissions = f.athena.Submissions();
  Check(submissions.size() == 2 && submissions[0].engine_version.empty() &&
            submissions[1].engine_version == duckdb::ATHENA_ENGINE_DUCKDB &&
            Contains(submissions[1].query, "WHERE 1 = 0"),
        "the first type query was unnamed and the retry explicitly names DuckDB");
  CheckEq(f.Read("typeof(modstamp) || ':' || modstamp"), "TIMESTAMP WITH TIME ZONE:" + INSTANT + "+00",
          "the recovered scan retains the timestamp's timezone type and value");
  Check(f.athena.Submissions().size() == 3 && f.athena.Count("GetQueryResults") == 1,
        "the data scan reuses the type the query recovered");
}

FED_TEST(CsvNamedEngineMismatchDuringTimestampTypeDiscoveryRemainsRetryable) {
  TypedTableFixture f(ZONED_COLUMNS, ZONED_FILL);
  NoPushdown(f.t);
  f.t.Query("SET SESSION athena_engine_version = 'DuckDB'");
  f.athena.effective_engine_override = duckdb::ATHENA_ENGINE_VERSION_3;
  for (int attempt = 0; attempt < 2; attempt++) {
    const auto error = f.t.QueryError("DESCRIBE ath.v3db.typed");
    Check(Contains(error, "so the result is not read although the statement has run"),
          "each mismatched type query fails without sealing the Glue declaration: " + error);
  }
  Check(f.athena.Submissions().size() == 2 && f.athena.Count("GetQueryResults") == 0 && f.athena.S3Gets().empty(),
        "each bind retries the type query and reads no refused result");
  f.athena.effective_engine_override.clear();
  CheckEq(f.t.Described("ath.v3db.typed"), ENGINE_DESCRIBED,
          "the first honoured type query recovers the zoned type without reattaching");
  CheckEq(f.Read("typeof(modstamp) || ':' || modstamp"), "TIMESTAMP WITH TIME ZONE:" + INSTANT + "+00",
          "the scan keeps the recovered type and value");
  Check(f.athena.Submissions().size() == 4 && f.athena.Count("GetQueryResults") == 1,
        "only the honoured type query reads metadata");
}

FED_TEST(CsvEnforcedEngineVersion3DuringTimestampTypeDiscoveryRemainsRetryable) {
  TypedTableFixture f(ZONED_COLUMNS, ZONED_FILL);
  NoPushdown(f.t);
  auto &workgroup = f.athena.workgroups["primary"];
  workgroup.effective_engine = duckdb::ATHENA_ENGINE_VERSION_3;
  Check(Contains(f.t.QueryError("DESCRIBE ath.v3db.typed"), "moved to that engine after this catalog was attached"),
        "the unnamed type query that ran on engine version 3 is refused and arms the override");
  workgroup.enforce_configuration = true;
  const auto refused = f.t.QueryError("DESCRIBE ath.v3db.typed");
  Check(Contains(refused, "is not supported for workgroups that enforce workgroup configuration") &&
            f.athena.Submissions().size() == 2 && f.athena.Count("GetQueryResults") == 0,
        "the named type query Athena refuses on the now enforcing workgroup fails the bind with Athena's error instead "
        "of "
        "sealing the Glue declaration: " +
            refused);
  workgroup.enforce_configuration = false;
  workgroup.effective_engine = duckdb::ATHENA_ENGINE_DUCKDB;
  CheckEq(f.t.Described("ath.v3db.typed"), ENGINE_DESCRIBED,
          "once the workgroup runs DuckDB again the next bind queries it and adopts the zoned declaration");
  CheckEq(f.Read("typeof(modstamp) || ':' || modstamp"), "TIMESTAMP WITH TIME ZONE:" + INSTANT + "+00",
          "and the scan keeps the recovered type");
}

FED_TEST(CsvExplicitEngineRejectionDuringTimestampTypeDiscoveryRemainsRetryable) {
  for (const string pin : {"ATTACH", "SESSION", "GLOBAL"}) {
    TypedTableFixture f(ZONED_COLUMNS, ZONED_FILL);
    NoPushdown(f.t);
    if (pin == "ATTACH") {
      f.t.Query("DETACH ath");
      AttachAthena(f.t, EngineOption(duckdb::ATHENA_ENGINE_DUCKDB));
    } else {
      f.t.Query("SET " + pin + " athena_engine_version = 'DuckDB'");
    }
    auto &workgroup = f.athena.workgroups["primary"];
    workgroup.effective_engine = duckdb::ATHENA_ENGINE_VERSION_3;
    workgroup.enforce_configuration = true;
    for (int attempt = 0; attempt < 2; attempt++) {
      const auto refused = f.t.QueryError("DESCRIBE ath.v3db.typed");
      Check(Contains(refused, "is not supported for workgroups that enforce workgroup configuration") &&
                !Contains(refused, "since this catalog selected"),
            pin + ": each explicit engine rejection fails the bind with the service's own message: " + refused);
    }
    Check(f.athena.Submissions().size() == 2 && f.athena.Count("GetQueryResults") == 0 && f.athena.S3Gets().empty(),
          pin + ": neither rejected type query reads metadata or rows");
    workgroup.effective_engine = duckdb::ATHENA_ENGINE_DUCKDB;
    CheckEq(f.t.Described("ath.v3db.typed"), ENGINE_DESCRIBED,
            pin + ": the accepted type query recovers the zoned declaration without reattaching");
    CheckEq(f.Read("typeof(modstamp) || ':' || modstamp"), "TIMESTAMP WITH TIME ZONE:" + INSTANT + "+00",
            pin + ": the scan retains the recovered timestamp type and value");
    Check(f.athena.Submissions().size() == 4 && f.athena.Count("GetQueryResults") == 1,
          pin + ": only the accepted type query reads metadata, and the scan reuses its declaration");
  }
}

FED_TEST(CsvUnsuccessfulEngineMismatchDuringTimestampTypeDiscoveryRemainsRetryable) {
  for (const string state : {"FAILED", "CANCELLED"}) {
    for (const bool named : {false, true}) {
      TypedTableFixture f(ZONED_COLUMNS, ZONED_FILL);
      NoPushdown(f.t);
      if (named) {
        f.t.Query("SET SESSION athena_engine_version = 'DuckDB'");
      }
      f.athena.workgroups["primary"].effective_engine = duckdb::ATHENA_ENGINE_VERSION_3;
      f.athena.effective_engine_override = duckdb::ATHENA_ENGINE_VERSION_3;
      f.athena.force_state = state;
      f.athena.force_reason = "synthetic type query failure";
      for (int attempt = 0; attempt < 2; attempt++) {
        const auto error = f.t.QueryError("DESCRIBE ath.v3db.typed");
        Check(Contains(error, "ended " + state + ": synthetic type query failure") &&
                  Contains(error, duckdb::ATHENA_ENGINE_VERSION_3) && Contains(error, duckdb::ATHENA_ENGINE_DUCKDB),
              "each mismatched type query fails the bind while retaining its state, reason and engine mismatch: " +
                  error);
      }
      const auto submissions = f.athena.Submissions();
      Check(submissions.size() == 2 &&
                submissions[0].engine_version == (named ? string(duckdb::ATHENA_ENGINE_DUCKDB) : string()) &&
                submissions[1].engine_version == duckdb::ATHENA_ENGINE_DUCKDB,
            "a failed unnamed submission arms the override, and a named mismatch retains its explicit selection");
      Check(f.athena.Count("GetQueryResults") == 0 && f.athena.S3Gets().empty(),
            "unsuccessful mismatched type queries read no metadata or rows");
      f.athena.effective_engine_override.clear();
      f.athena.force_state.clear();
      f.athena.force_reason.clear();
      CheckEq(f.t.Described("ath.v3db.typed"), ENGINE_DESCRIBED,
              "the honoured type query recovers the zoned declaration while the workgroup remains on engine version 3");
      CheckEq(f.Read("typeof(modstamp) || ':' || modstamp"), "TIMESTAMP WITH TIME ZONE:" + INSTANT + "+00",
              "the scan retains the recovered timestamp type and value");
      Check(f.athena.Submissions().size() == 4 && f.athena.Count("GetQueryResults") == 1 &&
                f.athena.Submissions().back().engine_version == duckdb::ATHENA_ENGINE_DUCKDB,
            "recovery runs the type query once, reuses the declaration, and keeps naming DuckDB");
    }
  }
}

FED_TEST(CsvTypeDiscoveryFailureKeepsTheGlueDeclarationForTheTable) {
  TypedTableFixture f(ZONED_COLUMNS, ZONED_FILL);
  f.athena.force_state = "FAILED";
  f.athena.force_reason = "HIVE_UNSUPPORTED_FORMAT: Unable to create input format";
  f.t.Query("SET disabled_optimizers = 'remote_pushdown'");
  CheckEq(f.t.Described("ath.v3db.typed"), GLUE_DESCRIBED,
          "DESCRIBE of a table the service cannot read binds from the Glue declaration after its type query failed");
  Check(f.athena.Submissions().size() == 1 && Contains(f.athena.LastQuery(), "WHERE 1 = 0"),
        "through the one type query: " + f.athena.LastQuery());
  Check(!f.t.con.Prepare("SELECT modstamp FROM ath.v3db.typed")->HasError() &&
            !f.t.Rows("EXPLAIN SELECT modstamp FROM ath.v3db.typed").empty() && f.athena.Submissions().size() == 1,
        "PREPARE and EXPLAIN bind the same way, and the failed type query is not repeated");
  const auto error = f.t.QueryError("SELECT modstamp FROM ath.v3db.typed");
  Check(Contains(error, "HIVE_UNSUPPORTED_FORMAT") && f.athena.Submissions().size() == 2 &&
            !Contains(f.athena.LastQuery(), "1 = 0"),
        "the scan runs its own statement and reports the service's error as before: " + error);
  f.athena.force_state.clear();
  f.athena.force_reason.clear();
  CheckEq(
      f.t.Described("ath.v3db.typed"), GLUE_DESCRIBED,
      "the table keeps the Glue declaration after the service recovers, so no statement sees a type the next corrects");
  Check(f.athena.Submissions().size() == 2, "and the failed type query is remembered rather than repeated");
  f.t.Query("DETACH ath");
  AttachAthena(f.t);
  CheckEq(f.t.Described("ath.v3db.typed"), ENGINE_DESCRIBED,
          "a re-attached catalog runs the type query again and adopts");
  Check(f.athena.Submissions().size() == 3 && Contains(f.athena.LastQuery(), "WHERE 1 = 0"), "through one type query");
}

FED_TEST(CsvTypeDiscoveryWaiterStopsWhenItsStatementIsCancelled) {
  TypedTableFixture f(ZONED_COLUMNS, ZONED_FILL);
  Gate type_query_started, release;
  f.athena.on_rpc = [&](const string &op, const RecordedRequest &) {
    if (op == "StartQueryExecution") {
      type_query_started.Release();
      release.Wait();
    }
  };
  string first_error;
  std::thread first([&] {
    auto result = f.t.con.Query("DESCRIBE ath.v3db.typed");
    first_error = result->HasError() ? result->GetError() : "";
  });
  type_query_started.Wait();
  duckdb::Connection second(f.t.db);
  bool stopped = false;
  f.t.clock->on_lock = [&](std::timed_mutex &) {
    stopped = true;
    second.Interrupt();
    return false;
  };
  auto result = second.Query("DESCRIBE ath.v3db.typed");
  const string second_error = result->HasError() ? result->GetError() : "no error";
  release.Release();
  first.join();
  f.athena.on_rpc = nullptr;
  Check(stopped && Contains(second_error, "nterrupt"),
        "a connection waiting for another's type query of the table stops when its statement is cancelled, while the "
        "query is still running: " +
            second_error);
  Check(first_error.empty() && f.athena.Submissions().size() == 1,
        "the querying connection's bind completes once the service answers, after the one type query: " + first_error);
  CheckEq(f.t.Described("ath.v3db.typed"), ENGINE_DESCRIBED, "and every connection reads the adopted declaration");
  Check(f.athena.Submissions().size() == 1, "without a second type query");
}

FED_TEST(CsvS3ReadSignsWithTheCatalogsProfile) {
  FedTestDB t;
  MockAthena athena(t);
  auto &wg = athena.workgroups["primary"];
  wg.effective_engine = "Athena engine version 3";
  wg.selected_engine = "Athena engine version 3";
  wg.managed_results = false;
  wg.output_location = "s3://results-bucket/prefix/";
  AddOrders(athena);
  FastPolling(t);
  t.Query("CREATE SECRET cat_p (TYPE aws, KEY_ID 'KEYPPP', SECRET 'secret_p')");
  AttachAthena(t, "Secret 'cat_p'");
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the V3 catalog answers through the S3 result file");
  Check(!athena.S3Gets().empty(), "the result object was read from S3");
  string s3_key = "(no S3 GET)";
  for (auto &request : t.http->Requests()) {
    if (request.type == duckdb::RequestType::GET_REQUEST && Contains(request.Header("Authorization"), "/s3/")) {
      s3_key = CredentialOf(request);
    }
  }
  CheckEq(s3_key, "KEYPPP", "the S3 ranged GET signs with the catalog's secret");
}

FED_TEST(CsvS3ReadRefreshesAnExpiredSecretOnce) {
  FedTestDB t;
  MockAthena athena(t);
  auto &wg = athena.workgroups["primary"];
  wg.effective_engine = "Athena engine version 3";
  wg.selected_engine = "Athena engine version 3";
  wg.managed_results = false;
  wg.output_location = "s3://results-bucket/prefix/";
  AddOrders(athena);
  FastPolling(t);
  CreateRotatingSecret(t);
  AttachAthena(t, "Secret 'rot'");
  const auto before = SecretKeyId(t);
  athena.shape_s3 = [](FakeResponse &response, const RecordedRequest &, idx_t nth) {
    if (nth == 1) {
      response = MockAthena::S3Error(400, "ExpiredToken");
    }
  };
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the S3 result read recovers from an expired token");
  const auto after = SecretKeyId(t);
  Check(before != after, "the secret was refreshed");
  duckdb::vector<string> keys;
  for (auto &request : t.http->Requests()) {
    if (request.type == duckdb::RequestType::GET_REQUEST && Contains(request.Header("Authorization"), "/s3/")) {
      keys.push_back(CredentialOf(request));
    }
  }
  Check(keys.size() == 2 && keys[0] == before && keys[1] == after,
        "the S3 GET was re-signed with the refreshed key and retried once: " + std::to_string(keys.size()));
}

FED_TEST(CsvS3ReadCorrectsTheSigningClockFromTheServiceDate) {
  SigningClockReset clock;
  DuckDbBucketFixture f;
  auto server_date = HttpDate(600);
  const auto when = HeaderSeconds(server_date);
  f.athena.shape_s3 = [&](FakeResponse &response, const RecordedRequest &, idx_t nth) {
    if (nth == 1) {
      response = MockAthena::S3Error(403, "RequestTimeTooSkewed");
      response.headers.emplace_back("Date", server_date);
    }
  };
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the S3 result read recovers from a clock skew");
  duckdb::vector<string> dates;
  for (auto &request : f.t.http->Requests()) {
    if (request.type == duckdb::RequestType::GET_REQUEST && Contains(request.Header("Authorization"), "/s3/")) {
      dates.push_back(request.Header("X-Amz-Date"));
    }
  }
  Check(dates.size() == 2, "the skewed GET was retried once: " + std::to_string(dates.size()));
  Check(std::abs(HeaderSeconds(dates[1]) - when) <= 60,
        "the retry was signed at the service's time: " + dates[1] + " vs " + server_date);

  server_date = HttpDate(0);
  f.athena.shape_s3 = [&](FakeResponse &response, const RecordedRequest &, idx_t nth) {
    if (nth == 3) {
      response = MockAthena::S3Error(403, "RequestTimeTooSkewed");
      response.headers.emplace_back("Date", server_date);
    }
  };
  CheckEq(f.t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "the clock follows the service back");
  Check(f.athena.S3Gets().size() == 4, "two GETs per read: " + std::to_string(f.athena.S3Gets().size()));
}

namespace {

duckdb::vector<string> S3SigningKeys(FedTestDB &t) {
  duckdb::vector<string> keys;
  for (auto &request : t.http->Requests()) {
    if (request.type == duckdb::RequestType::GET_REQUEST && Contains(request.Header("Authorization"), "/s3/")) {
      keys.push_back(CredentialOf(request));
    }
  }
  return keys;
}

}

FED_TEST(CsvS3ReadRefreshesOnceThenRetriesWithTheRefreshedKey) {
  FedTestDB t;
  MockAthena athena(t);
  WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, false);
  AddOrders(athena);
  FastPolling(t);
  CreateRotatingSecret(t);
  AttachAthena(t, "Secret 'rot'");
  EnableAthenaLog(t);
  const auto before = SecretKeyId(t);
  athena.shape_s3 = [](FakeResponse &response, const RecordedRequest &, idx_t nth) {
    if (nth == 1) {
      response = MockAthena::S3Error(400, "ExpiredToken");
    } else if (nth == 2) {
      response = MockAthena::S3Error(503, "SlowDown");
    }
  };
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3", "a refresh and a transient retry in one read");
  const auto after = SecretKeyId(t);
  const auto keys = S3SigningKeys(t);
  Check(before != after && keys.size() == 3 && keys[0] == before && keys[1] == after && keys[2] == after,
        "the refreshed key signs the re-send and the retry attempt after the 503, not only the next statement: " +
            Joined(keys));
  const auto lines = RetryLogLines(t);
  Check(lines.size() == 1 && Contains(lines[0], ", attempt 1 of ") && Contains(lines[0], "returned HTTP status 503"),
        "the refresh is not an attempt of the retry policy: " + Joined(lines));
}

FED_TEST(CsvS3InterruptDuringTheRecoverySendsNothingMore) {
  FedTestDB t;
  MockAthena athena(t);
  WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, false);
  AddOrders(athena);
  FastPolling(t);
  CreateRotatingSecret(t);
  AttachAthena(t, "Secret 'rot'");
  athena.shape_s3 = [&](FakeResponse &response, const RecordedRequest &, idx_t nth) {
    if (nth == 1) {
      t.con.Interrupt();
      response = MockAthena::S3Error(400, "ExpiredToken");
    }
  };
  const auto error = t.QueryError("SELECT count(*) FROM ath.sales.orders");
  Check(Contains(error, "nterrupt"), "a cancel during the recovery stops the statement: " + error);
  Check(athena.S3Gets().size() == 1, "and the re-signed GET was never sent: " + std::to_string(athena.S3Gets().size()));
}

FED_TEST(CsvS3ReadRefreshesOnAnInvalidAccessKeyId) {
  FedTestDB t;
  MockAthena athena(t);
  auto &wg = athena.workgroups["primary"];
  wg.effective_engine = "Athena engine version 3";
  wg.selected_engine = "Athena engine version 3";
  wg.managed_results = false;
  wg.output_location = "s3://results-bucket/prefix/";
  AddOrders(athena);
  FastPolling(t);
  CreateRotatingSecret(t);
  AttachAthena(t, "Secret 'rot'");
  athena.shape_s3 = [](FakeResponse &response, const RecordedRequest &, idx_t nth) {
    if (nth == 1) {
      response = MockAthena::S3Error(403, "InvalidAccessKeyId");
    }
  };
  CheckEq(t.Scalar("SELECT count(*) FROM ath.sales.orders"), "3",
          "a key S3 no longer knows (a rotated chain key) is refreshed like an expired token");
  Check(athena.S3Gets().size() == 2, "one retry: " + std::to_string(athena.S3Gets().size()));
}

FED_TEST(CsvDuplicateResultColumnNamesAreServedAsDuckDbNamesThem) {
  DuckDbBucketFixture f;
  const string sql = "SELECT * FROM athena_query('ath', 'SELECT 1 AS a, 2 AS a, 3 AS b')";
  CheckEq(ColumnNames(f.t, sql), "a;a_1;b", "a V3 result with two columns named a binds with the repeat numbered");
  CheckEq(Joined(f.t.Rows(sql)), "1|2|3", "both a columns arrive, in position");
  CheckEq(Joined(f.t.Rows("SELECT a_1 FROM athena_query('ath', 'SELECT 1 AS a, 2 AS a, 3 AS b')")), "2",
          "the numbered name is addressable");
  CheckEq(ColumnNames(f.t, "SELECT * FROM athena_query('ath', 'SELECT 1 AS a, 2 AS a, 3 AS a')"), "a;a_1;a_2",
          "a three-way duplicate numbers every repeat");
  CheckEq(ColumnNames(f.t, "SELECT * FROM athena_query('ath', 'SELECT 1 AS a, 2 AS a, 3 AS a_1')"), "a;a_1;a_1_1",
          "a described name that collides with a generated one is renamed as DuckDB renames it");
  CheckEq(ColumnNames(f.t, "SELECT * FROM athena_query('ath', 'SELECT 1 AS a, 2 AS a_1, 3 AS a')"), "a;a_1;a_2",
          "a described name that pre-empts the generated one pushes the repeat to the next number");
  CheckEq(ColumnNames(f.t, "SELECT * FROM athena_query('ath', 'SELECT 1 AS a, 2 AS \"A\"')"), "a;A_1",
          "names differing only in case are duplicates to the binder and keep their own spelling");
  Check(f.athena.StreamGets().empty(), "every statement took the file route");
  f.athena.csv_body = "\"a\",\"a\"\n\"1\",\"x\"\n";
  Check(Contains(f.t.QueryError("SELECT * FROM athena_query('ath', 'SELECT 1 AS a, 2 AS a')"),
                 "column \"a_1\" could not be read as INTEGER"),
        "a cell of the repeated column that does not cast is reported under the described name");
  f.athena.csv_body = "\"a\",\"a_1\"\n\"1\",\"2\"\n";
  CheckEq(ColumnNames(f.t, "SELECT * FROM athena_query('ath', 'SELECT 1 AS a, 2 AS b')"), "a;b",
          "numbered header labels do not override unique metadata names");
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', 'SELECT 1 AS a, 2 AS \"A\"')")), "1|2",
          "numbered header labels are discarded before reading the row");
  f.athena.csv_body = "\"a_1\",\"a\"\n\"1\",\"2\"\n";
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', 'SELECT 1 AS a, 2 AS a')")), "1|2",
          "reordered header labels do not reorder cells");
  f.athena.csv_body = "\"a\",\"a_1\",\"a_1\"\n\"1\",\"2\",\"3\"\n";
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', 'SELECT 1 AS a, 2 AS a, 3 AS a_1')")), "1|2|3",
          "mixed duplicate and numbered header labels do not affect positional reads");
  f.athena.csv_body = "\"a\",\"a_1\",\"c\"\n\"1\",\"2\",\"3\"\n";
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', 'SELECT 1 AS a, 2 AS a, 3 AS b')")), "1|2|3",
          "unrelated header labels do not affect positional reads");
}

FED_TEST(CsvDuckDbBucketDuplicateNamesAreReadByPosition) {
  DuckDbBucketFixture f;
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', 'SELECT 1 AS a, 2 AS a, 3 AS b')")), "1|2|3",
          "the numbered header is discarded before reading the row");
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', 'SELECT 1 AS a, 2 AS a, 3 AS a_1')")), "1|2|3",
          "generated-name collisions preserve cell positions");
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', 'SELECT 1 AS a, 2 AS a_1, 3 AS a')")), "1|2|3",
          "existing numbered names preserve cell positions");
  CheckEq(ColumnNames(f.t, "SELECT * FROM athena_query('ath', 'SELECT 1 AS a, 2 AS \"A\"')"), "a;A_1",
          "case-only duplicates are numbered at binding");
  Check(f.athena.StreamGets().empty() && !f.athena.S3Gets().empty(), "every statement took the file route");
  f.athena.csv_body = "\"a\",\"a_1\",\"a_1_1\"\n\"1\",\"2\",\"3\"\n";
  CheckEq(Joined(f.t.Rows("SELECT * FROM athena_query('ath', 'SELECT 1 AS a, 2 AS a, 3 AS a_1')")), "1|2|3",
          "the synthetic numbered header is accepted");
}

FED_TEST(CsvFallbackDuplicateNamesMatchTheNumberedHeaderOnThePages) {
  const string sql = "SELECT * FROM athena_query('ath', 'SELECT 1 AS a, 2 AS a, 3 AS b')";
  const string numbered = "SELECT * FROM athena_query('ath', 'SELECT 1 AS a, 2 AS a, 3 AS a_1')";
  DuckDbBucketFixture paged;
  paged.athena.s3_status = 403;
  CheckEq(ColumnNames(paged.t, sql), "a;a_1;b", "a denied result with a repeated name binds numbered");
  CheckEq(Joined(paged.t.Rows(sql)), "1|2|3",
          "the header the engine numbered passes the shared check through the pages");
  CheckEq(Joined(paged.t.Rows(numbered)), "1|2|3",
          "a header numbered a, a_1, a_1_1 matches the described names, numbered the same way, on the pages");
  CheckRowsCameThroughGetQueryResults(paged.athena, 3, 6, "three denied objects, each described then paged once");
}

FED_TEST(CsvWholeTableScanKeepsTheCatalogsColumnNames) {
  FedTestDB t;
  MockAthena athena(t);
  WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, false);
  MockTable numbered;
  numbered.name = "numbered";
  numbered.columns = {{"a", "int"}, {"a_1", "int"}};
  athena.AddTable("dupdb", numbered, "SELECT 1 AS a, 2 AS a_1");
  FastPolling(t);
  AttachAthena(t);
  NoPushdown(t);
  CheckEq(ColumnNames(t, "SELECT * FROM ath.dupdb.numbered"), "a;a_1",
          "a whole-table scan binds the catalog's names untouched");
  CheckEq(Joined(t.Rows("SELECT a_1, a FROM ath.dupdb.numbered")), "2|1", "and reads its cells by position");
}

FED_TEST(CsvWholeTableScanKeepsBoundColumnOrderAfterSchemaChanges) {
  {
    FedTestDB t;
    MockAthena athena(t);
    WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, false);
    MockTable pair;
    pair.name = "pair";
    pair.columns = {{"left value", "int"}, {"right\"value", "int"}, {"current_date", "int"}};
    athena.AddTable("dupdb", pair, "SELECT 1 AS \"left value\", 2 AS \"right\"\"value\", 3 AS \"current_date\"");
    FastPolling(t);
    AttachAthena(t);
    t.Query("SET disabled_optimizers = 'remote_pushdown'");
    const string sql = "SELECT \"left value\", \"right\"\"value\", \"current_date\" FROM ath.dupdb.pair";
    CheckEq(Joined(t.Rows(sql)), "1|2|3", "the initial scan binds the catalog's column order");
    CheckEq(athena.LastQuery(), "SELECT \"left value\", \"right\"\"value\", current_date FROM dupdb.pair",
            "bound column names travel quoted as the engine needs, as on the stream route");
    athena.Gen(
        "CREATE OR REPLACE TABLE dupdb.pair AS "
        "SELECT 3 AS \"current_date\", 2 AS \"right\"\"value\", 1 AS \"left value\"");
    CheckEq(Joined(t.Rows(sql)), "1|2|3", "a same-type schema reorder does not swap the bound values");
    athena.Gen(
        "CREATE OR REPLACE TABLE dupdb.pair AS "
        "SELECT 9 AS added, 3 AS \"current_date\", 2 AS \"right\"\"value\", 1 AS \"left value\"");
    CheckEq(Joined(t.Rows(sql)), "1|2|3", "new remote columns do not shift the bound values");
    const auto gets = athena.S3Gets().size();
    athena.Gen("ALTER TABLE dupdb.pair RENAME COLUMN \"right\"\"value\" TO renamed");
    const auto error = t.QueryError(sql);
    Check(Contains(error, "right\"value") && Contains(error, "not found"),
          "a missing bound column fails at execution: " + error);
    Check(athena.S3Gets().size() == gets, "no result object is read after the bound column disappears");
  }
}

FED_TEST(ArrowRouteDuplicateResultColumnNamesAreUnchanged) {
  FedTestDB t;
  MockAthena athena(t);
  AddOrders(athena);
  FastPolling(t);
  AttachAthena(t);
  const string sql = "SELECT * FROM athena_query('ath', 'SELECT 1 AS a, 2 AS a, 3 AS b')";
  CheckEq(ColumnNames(t, sql), "a;a_1;b", "the Arrow route numbers duplicates through DuckDB's arrow scan");
  CheckEq(Joined(t.Rows(sql)), "1|2|3", "both a columns arrive, in position");
  CheckEq(ColumnNames(t, "SELECT * FROM athena_query('ath', 'SELECT 1 AS a, 2 AS a, 3 AS a_1')"), "a;a_1;a_1_1",
          "the collision case renames the same way on the Arrow route");
  const string pushed = "SELECT id AS a, name AS a FROM ath.sales.orders WHERE id = 2";
  CheckEq(ColumnNames(t, pushed), "a;a_1", "a pushed fragment whose aliases repeat is numbered the same way");
  CheckEq(Joined(t.Rows(pushed)), "2|bob", "and its cells arrive in position");
  CheckEq(ColumnNames(t, "SELECT a.id, b.id FROM ath.sales.orders a JOIN ath.sales.orders b USING (id)"), "id;id_1",
          "a pushed join whose output repeats a name is numbered the same way");
  Check(athena.S3Gets().empty() && !athena.StreamGets().empty(), "the statements took the Arrow stream");
}

FED_TEST(CsvPushedFragmentWithDuplicateAliasesIsServed) {
  DuckDbBucketFixture f;
  const string sql = "SELECT id AS a, name AS a FROM ath.sales.orders WHERE id = 2";
  CheckEq(ColumnNames(f.t, sql), "a;a_1", "a pushed fragment whose aliases repeat binds with the repeat numbered");
  CheckEq(Joined(f.t.Rows(sql)), "2|bob", "and its cells arrive in position");
  const auto wire = f.athena.LastQuery();
  Check(Contains(wire, " AS a,") && Contains(wire, " AS a FROM"),
        "the repeated alias reached the wire as written: " + wire);
  Check(f.athena.StreamGets().empty() && !f.athena.S3Gets().empty(), "the fragment took the file route");
}

FED_TEST(CsvPushedJoinWithDuplicateOutputNamesIsServed) {
  DuckDbBucketFixture f;
  MockTable customers;
  customers.name = "customers";
  customers.columns = {{"id", "bigint"}, {"name", "string"}};
  f.athena.AddTable("sales", customers, "SELECT * FROM (VALUES (2::BIGINT, 'bo')) v(id, name)");
  const string join = "SELECT a.id, b.id FROM ath.sales.orders a JOIN ath.sales.orders b USING (id) WHERE a.id = 2";
  CheckEq(ColumnNames(f.t, join) + ":" + Joined(f.t.Rows(join)), "id;id_1:2|2",
          "a pushed join whose output repeats a name binds with the repeat numbered and serves both cells");
  CheckEq(ColumnNames(f.t, "SELECT * FROM ath.sales.orders a JOIN ath.sales.customers b USING (id)"),
          "id;name;amount;day;name_1", "SELECT * over two tables sharing a column numbers the repeat");
  CheckEq(ColumnNames(f.t, "SELECT * FROM ath.sales.orders a JOIN ath.sales.orders b ON a.id = b.id WHERE a.id = 2"),
          "id;name;amount;day;id_1;name_1;amount_1;day_1", "a self-join ON the key repeats every column");
  const string aliased = "SELECT a.id AS k, b.name AS k FROM ath.sales.orders a JOIN ath.sales.customers b USING (id)";
  CheckEq(ColumnNames(f.t, aliased) + ":" + Joined(f.t.Rows(aliased)), "k;k_1:2|bo",
          "explicit repeated aliases across a join are numbered and served in position");
  const auto submissions_before = f.athena.Submissions().size(), gets_before = f.athena.S3Gets().size();
  f.t.Query("PREPARE p AS " + join);
  CheckEq(ColumnNames(f.t, "EXECUTE p") + ":" + Joined(f.t.Rows("EXECUTE p")), "id;id_1:2|2",
          "an EXECUTE of the prepared join binds the same names, twice");
  Check(f.athena.Submissions().size() == submissions_before + 3 && f.athena.S3Gets().size() == gets_before + 2,
        "PREPARE submits the join without reading its result; each EXECUTE submits and reads once");
  const auto plan = Joined(f.t.Rows("EXPLAIN " + join));
  Check(Contains(plan, "id_1") && f.athena.Submissions().size() == submissions_before + 4 &&
            f.athena.S3Gets().size() == gets_before + 2,
        "EXPLAIN of the pushed join submits it once and plans the numbered names without reading a result object: " +
            plan);
  CheckEq(Joined(f.t.Rows("SELECT column_name FROM (DESCRIBE " + join + ")")),
          Joined(f.t.Rows("SELECT column_name FROM (DESCRIBE SELECT 1 AS id, 2 AS id)")),
          "DESCRIBE of the pushed join names its columns as DuckDB names a local duplicate projection");
  Check(f.athena.Submissions().size() == submissions_before + 4 && f.athena.S3Gets().size() == gets_before + 2,
        "DESCRIBE binds from the catalog and submits nothing");
  CheckEq(ColumnNames(f.t, join) + ":" + Joined(f.t.Rows(join)), "id;id_1:2|2",
          "the join executes again after DESCRIBE with the same names and cells");
  Check(f.athena.Submissions().size() == submissions_before + 6 && f.athena.S3Gets().size() == gets_before + 4,
        "each execution after DESCRIBE submits and reads once more");
  Check(f.athena.StreamGets().empty() && !f.athena.S3Gets().empty(), "every statement took the file route");
}

FED_TEST(CsvDuckDbBucketKeepsDuckDbCommentRulesAtBind) {
  DuckDbBucketFixture f;
  f.t.Query("SET athena_engine_version = '" + string(duckdb::ATHENA_ENGINE_DUCKDB) + "'");
  const string sql = AthenaQueryOf(BehindNestedComments(INSERT_SQL));
  auto prepared = f.t.con.Prepare(sql);
  Check(!prepared->HasError() && f.athena.Submissions().size() == 1,
        "DuckDB nests block comments as this DuckDB does, so the text is a SELECT to both and runs at bind");
  CheckEq(Joined(f.t.Rows(sql)), "1", "and answers the SELECT's row");
}

FED_TEST(CsvDuckDbBucketSwitchedToV3RefusesAWriteBehindNestedCommentsAtBind) {
  DuckDbBucketFixture f;
  f.athena.accept_writes = true;
  f.t.Query("SET athena_engine_version = '" + string(duckdb::ATHENA_ENGINE_VERSION_3) + "'");
  auto prepared = f.t.con.Prepare(AthenaQueryOf(BehindNestedComments(INSERT_SQL)));
  Check(prepared->HasError() && Contains(prepared->GetError(), "the catalog attached on DuckDB") &&
            f.athena.Submissions().empty(),
        "routed for engine version 3 by the setting, the text is refused at bind before any engine reads it: " +
            prepared->GetError());
}

namespace {

void CheckHiddenStatement(FedTestDB &t, MockAthena &athena, const string &hidden, const string &what) {
  const string query = "SELECT * FROM athena_query('ath', " + Quoted(hidden) + ")";
  CheckEq(t.Scalar(query), "1", what + ": nested comments leave the SELECT visible");
  CheckEq(athena.LastQuery(), hidden, what + ": the original text was submitted");
}

}

FED_TEST(CommentHiddenStatementsStaySelectsOnEveryRoute) {
  const std::pair<const char *, const char *> cases[] = {
      {"EXPLAIN ANALYZE INSERT INTO sales.orders (id) VALUES (9)", "takes one recognized read"},
      {"WITH changed AS (DELETE FROM sales.orders RETURNING id) SELECT * FROM changed", "takes one recognized read"},
      {"INSERT INTO sales.orders (id) VALUES (9) RETURNING id", "RETURNING is not supported"},
      {"COPY sales.orders TO 'output.csv' (RETURN_FILES)", "COPY was not submitted"},
      {"COPY sales.orders TO 'output.csv' (RETURN_STATS)", "COPY was not submitted"},
      {"EXECUTE reads", "row-returning EXECUTE"},
      {"EXECUTE empty", "takes one recognized read"},
      {"EXECUTE recursive", "takes one recognized read"},
      {"EXECUTE missing", "GetPreparedStatement"},
      {"SELECT 1; DELETE FROM sales.orders", "takes one recognized read"},
      {"SELECT 1; SELECT 2", "takes one recognized read"},
      {"CALL arbitrary_procedure()", "takes one recognized read"},
      {"SHOW COLUMNS FROM", "takes one recognized read"},
      {";", "takes one recognized read"}};
  for (const string route : {"duckdb_csv", "arrow"}) {
    FedTestDB t;
    MockAthena athena(t);
    WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, route == "arrow");
    AddOrders(athena);
    FastPolling(t);
    AttachAthena(t);
    t.Query("SET athena_engine_version = '" + string(duckdb::ATHENA_ENGINE_DUCKDB) + "'");
    athena.prepared_statements = {
        {"reads", "SELECT id FROM sales.orders"}, {"empty", ""}, {"recursive", "EXECUTE reads"}};
    for (const auto &item : cases) {
      CheckHiddenStatement(t, athena, BehindNestedComments(item.first), route + ": " + item.first);
    }
    Check(athena.Submissions().size() == std::size(cases) && athena.Count("GetPreparedStatement") == 0,
          route + ": every SELECT has one execution and no commented EXECUTE was looked up");
  }
}

FED_TEST(DeferredWritesCarryAndLogTheAttachContextOnBothRoutes) {
  for (const bool streamed : {false, true}) {
    FedTestDB t;
    MockAthena athena(t);
    WorkGroupOn(athena, duckdb::ATHENA_ENGINE_DUCKDB, streamed);
    AddOrders(athena);
    athena.accept_writes = true;
    ExpectUpdateCountStatement(athena, "", "", streamed ? "" : ".csv",
                               MockAthena::QueryResultsJson(0, {{"Count", "bigint", 19, 0}}, {{"Count"}, {"1"}}));
    AnswerCount(athena, 1);
    FastPolling(t);
    t.Query("CALL enable_logging('athena')");
    AttachAthena(t, "Database 'sales'");
    const string sql = "INSERT INTO orders (id) VALUES (7)";
    auto prepared = t.con.Prepare("SELECT * FROM athena_query('ath', " + Quoted(sql) + ")");
    Check(!prepared->HasError() && athena.Submissions().empty(), "preparing a contextual write submits nothing");
    if (prepared->HasError()) {
      continue;
    }
    auto result = prepared->Execute();
    CheckCountRow(*result, "1", "executing the contextual write returns its update count");
    const auto bodies = athena.Bodies("StartQueryExecution");
    Check(bodies.size() == 1 &&
              MockAthena::NestedField(bodies[0], "QueryExecutionContext", "Catalog") == "AwsDataCatalog" &&
              MockAthena::NestedField(bodies[0], "QueryExecutionContext", "Database") == "sales",
          "the deferred submission carries the ATTACH catalog and database");
    const auto lines = LogLines(t, streamed ? "Athena query: fragment streamed" : "Athena query: fragment");
    Check(lines.size() == 1 &&
              Contains(lines[0], "[AwsDataCatalog.sales], " + std::to_string(sql.size()) + " SQL bytes") &&
              !Contains(lines[0], "INSERT INTO orders"),
          "the deferred execution logs its catalog, database and SQL size without SQL text on each route");
  }
}

FED_TEST(CsvFailedTypeQueryAndScanEachWarnOnce) {
  TypedTableFixture f(ZONED_COLUMNS, ZONED_FILL);
  f.t.Query("SET enable_logging = true");
  f.athena.force_state = "FAILED";
  f.athena.force_reason = "GENERIC_INTERNAL_ERROR: the table cannot be read";
  f.t.Query("DESCRIBE ath.v3db.typed");
  const auto submissions = f.athena.Submissions();
  auto warnings = WarningLogLines(f.t);
  Check(submissions.size() == 1 && Contains(submissions[0].query, "WHERE 1 = 0") &&
            Contains(f.DeclaredTypes(), "modstamp:TIMESTAMP;"),
        "the bind survives its failed type query and keeps the Glue types: " + f.DeclaredTypes());
  Check(warnings.size() == 1 && warnings[0] == "Athena query: execution " + submissions[0].id + " did not succeed",
        "the survived type query still writes its own row without service text: " + Joined(warnings));
  const auto error = f.t.QueryError("SELECT * FROM ath.v3db.typed");
  warnings = WarningLogLines(f.t);
  Check(warnings.size() == 2 &&
            Contains(error, "Athena query: execution " + f.athena.Submissions()[1].id +
                                " ended FAILED: GENERIC_INTERNAL_ERROR: the table cannot be read") &&
            warnings[1] == "Athena query: execution " + f.athena.Submissions()[1].id + " did not succeed",
        "the failed read logs its execution without service text and preserves the detailed caller error: " +
            Joined(warnings));
}

FED_TEST(CsvPromotedTypeQueryFailureFailsTheBindUntilTheProbeSucceeds) {
  TypedTableFixture f(ZONED_COLUMNS, ZONED_FILL);
  f.t.Query("SET enable_logging = true");
  f.t.Query("SET warnings_as_errors = true");
  f.athena.force_state = "FAILED";
  f.athena.force_reason = "GENERIC_INTERNAL_ERROR: the table cannot be read";
  const auto error = f.t.QueryError("DESCRIBE ath.v3db.typed");
  Check(Contains(error, "IO Error: Athena query: execution ") &&
            Contains(error, "ended FAILED: GENERIC_INTERNAL_ERROR: the table cannot be read") &&
            !Contains(error, "Invalid Input") && WarningLogLines(f.t).empty() && f.athena.Submissions().size() == 1,
        "the promoted type query fails the bind with its own error and stores no row: " + error);
  f.athena.force_state.clear();
  Check(!f.t.con.Query("DESCRIBE ath.v3db.typed")->HasError() && f.athena.Submissions().size() == 2,
        "the next bind runs the type query again and succeeds");
  CheckEq(f.DeclaredTypes(), "id:INTEGER;modstamp:TIMESTAMP WITH TIME ZONE;created:TIMESTAMP",
          "the successful type query adopts the engine types");
}
