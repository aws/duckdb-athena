// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "aws/glue_client.hpp"
#include "fixture.hpp"
#include "fixture_options.hpp"
#include "unit.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

string Mapped(const string& glue_type) {
  FederationGlueColumn column;
  column.glue_type = glue_type;
  FederationGlueTypeToDuckDB(column);
  if (!column.mapped) {
    return "<unmapped>";
  }
  return column.type.ToString() + (column.ambiguous ? " (ambiguous)" : "");
}

void CheckMaps(const string& glue_type, const string& want) {
  CheckEq(Mapped(glue_type), want, "glue type [" + glue_type + "]");
}

void CheckUnmapped(const string& glue_type) {
  CheckEq(Mapped(glue_type), "<unmapped>", "glue type [" + glue_type + "] is not recognised");
}

void CheckAmbiguous(const string& glue_type, const string& want) {
  CheckEq(Mapped(glue_type), want + " (ambiguous)", "glue type [" + glue_type + "] names more than one engine type");
}

const string DEFAULT_ENDPOINT = FederationGlueDefaultEndpoint("us-east-1");

void CheckGlueRequest(const RecordedRequest& request, const string& operation, const string& body,
                      const string& region = "us-east-1", const string& endpoint = DEFAULT_ENDPOINT) {
  const string what = "glue:" + operation + " request: ";
  Check(request.type == RequestType::POST_REQUEST, what + "is a POST");
  CheckEq(request.url, endpoint + "/", what + "url is the endpoint's root path");
  CheckEq(request.Header("X-Amz-Target"), "AWSGlue." + operation, what + "X-Amz-Target");
  CheckEq(request.body, body, what + "body");
  CheckEq(request.Header("Content-Type"), "application/x-amz-json-1.1", what + "JSON-1.1 content type");
  idx_t content_types = 0;
  for (auto& header : request.headers) {
    content_types += StringUtil::CIEquals(header.first, "Content-Type") ? 1 : 0;
  }
  Check(content_types == 1, what + "exactly one Content-Type field line: " + to_string(content_types));
  const auto auth = request.Header("Authorization");
  Check(Contains(auth, "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/"), what + "SigV4 signed: " + auth);
  Check(Contains(auth, "/" + region + "/glue/aws4_request"),
        what + "signed for service glue in " + region + ": " + auth);
  Check(Contains(StringUtil::Lower(auth), "x-amz-target"), what + "X-Amz-Target is a signed header: " + auth);
  Check(!request.Header("X-Amz-Date").empty(), what + "carries X-Amz-Date");
}

duckdb::vector<string> GetCatalogs(FedTestDB& t, const string& secret = string()) {
  duckdb::vector<string> names;
  FederationCredentialProvider session("us-east-1", secret);
  t.InTransaction([&](ClientContext& context) {
    names = FederationGlueGetCatalogs(context, "us-east-1", DEFAULT_ENDPOINT, "s3tablescatalog", session);
  });
  return names;
}

}

FED_TEST(GlueTypePrimitives) {
  CheckMaps("boolean", "BOOLEAN");
  CheckMaps("tinyint", "TINYINT");
  CheckMaps("byte", "TINYINT");
  CheckMaps("smallint", "SMALLINT");
  CheckMaps("short", "SMALLINT");
  CheckMaps("int", "INTEGER");
  CheckMaps("integer", "INTEGER");
  CheckMaps("bigint", "BIGINT");
  CheckMaps("long", "BIGINT");
  CheckMaps("float", "FLOAT");
  CheckMaps("double", "DOUBLE");
  CheckMaps("double precision", "DOUBLE");
  CheckMaps("string", "VARCHAR");
  CheckMaps("binary", "BLOB");
  CheckMaps("varbinary", "BLOB");
  CheckMaps("date", "DATE");
  CheckMaps("timestamp", "TIMESTAMP");
  CheckMaps("decimal", "DECIMAL(10,0)");
  CheckMaps("numeric", "DECIMAL(10,0)");
}

FED_TEST(GlueTypeCaseAndWhitespace) {
  CheckMaps("INT", "INTEGER");
  CheckMaps("BigInt", "BIGINT");
  CheckMaps("  string  ", "VARCHAR");
  CheckMaps("\tboolean\n", "BOOLEAN");
  CheckMaps("DOUBLE PRECISION", "DOUBLE");
  CheckMaps("TIMESTAMP", "TIMESTAMP");
  CheckMaps(" Decimal ", "DECIMAL(10,0)");
}

FED_TEST(GlueTypeCharAndVarchar) {
  CheckMaps("char(10)", "VARCHAR");
  CheckMaps("varchar(255)", "VARCHAR");
  CheckMaps("VARCHAR(65535)", "VARCHAR");
  CheckMaps(" Char(1) ", "VARCHAR");
  CheckMaps("varchar", "VARCHAR");
  CheckUnmapped("varchar(abc");
  CheckUnmapped("varchar(abc)");
  CheckUnmapped("varchar()");
  CheckUnmapped("char(0)");
  CheckMaps("char", "VARCHAR");
}

FED_TEST(GlueTypeDecimalWithPrecision) {
  CheckMaps("decimal(12,2)", "DECIMAL(12,2)");
  CheckMaps("DECIMAL( 38 , 10 )", "DECIMAL(38,10)");
  CheckMaps("numeric(5,5)", "DECIMAL(5,5)");
  CheckMaps("decimal(1,0)", "DECIMAL(1,0)");
  CheckMaps("  decimal(18,4)  ", "DECIMAL(18,4)");
  CheckMaps("decimal(12)", "DECIMAL(12,0)");
  CheckMaps("numeric(7)", "DECIMAL(7,0)");
}

FED_TEST(GlueTypeDecimalMalformed) {
  CheckUnmapped("decimal(12,2,1)");
  CheckUnmapped("decimal()");
  CheckUnmapped("decimal(a,2)");
  CheckUnmapped("decimal(12,b)");
  CheckUnmapped("decimal(0,0)");
  CheckUnmapped("decimal(39,0)");
  CheckUnmapped("decimal(5,-1)");
  CheckUnmapped("decimal(5,6)");
  CheckUnmapped("decimal(12,2");
  CheckUnmapped("decimal(12,21");
  CheckUnmapped("decimal(12,2]");
  CheckUnmapped("numeric(12,2)x");
}

FED_TEST(GlueTypeArray) {
  CheckMaps("array<int>", "INTEGER[]");
  CheckMaps("ARRAY< string >", "VARCHAR[]");
  CheckMaps("array<array<bigint>>", "BIGINT[][]");
  CheckMaps("array<decimal(10,2)>", "DECIMAL(10,2)[]");
  CheckMaps("list<int>", "INTEGER[]");
  CheckMaps("list<list<varbyte>>", "BLOB[][]");
  CheckAmbiguous("list<string>", "VARCHAR[]");
  CheckAmbiguous("list<timestamp>", "TIMESTAMP[]");
  CheckAmbiguous("struct<a:int,tags:list<string>>", "STRUCT(a INTEGER, tags VARCHAR[])");
  CheckUnmapped("array<>");
  CheckUnmapped("array<uniontype<int,string>>");
  CheckUnmapped("array<int");
  CheckUnmapped("array<unknown>");
}

FED_TEST(GlueTypeMap) {
  CheckMaps("map<string,int>", "MAP(VARCHAR, INTEGER)");
  CheckMaps("MAP< string , array<int> >", "MAP(VARCHAR, INTEGER[])");
  CheckMaps("map<string,map<int,decimal(10,2)>>", "MAP(VARCHAR, MAP(INTEGER, DECIMAL(10,2)))");
  CheckUnmapped("map<string>");
  CheckUnmapped("map<string,int,int>");
  CheckUnmapped("map<foo,int>");
  CheckUnmapped("map<string,foo>");

  CheckUnmapped("map<string>,int>");
}

FED_TEST(GlueTypeStruct) {
  CheckMaps("struct<a:int,b:string>", "STRUCT(a INTEGER, b VARCHAR)");
  CheckMaps("STRUCT< a : int , b : struct<c:array<string>,d:decimal(10,2)> >",
            "STRUCT(a INTEGER, b STRUCT(c VARCHAR[], d DECIMAL(10,2)))");
  CheckMaps("struct<m:map<string,int>>", "STRUCT(m MAP(VARCHAR, INTEGER))");
  CheckMaps("array<struct<x:double>>", "STRUCT(x DOUBLE)[]");
  CheckMaps("struct<UserId:int>", "STRUCT(UserId INTEGER)");
  CheckUnmapped("struct<>");
  CheckUnmapped("struct<a int>");
  CheckUnmapped("struct<a:foo>");
  CheckUnmapped("struct<a:int,b>");
}

FED_TEST(GlueTypeUnmappable) {
  CheckUnmapped("");
  CheckUnmapped("   ");
  CheckUnmapped("uniontype<int,string>");
  CheckUnmapped("void");
  CheckUnmapped("<int>");
  CheckUnmapped("set<int>");
  CheckUnmapped("int>");
}

FED_TEST(GlueTypeV4EngineSpellings) {
  CheckMaps("timestamp with time zone", "TIMESTAMP WITH TIME ZONE");
  CheckMaps("timestamptz", "TIMESTAMP WITH TIME ZONE");
  CheckMaps("time", "TIME");
  CheckMaps("time with time zone", "TIME WITH TIME ZONE");
  CheckMaps("timetz", "TIME WITH TIME ZONE");
  CheckMaps("utinyint", "UTINYINT");
  CheckMaps("usmallint", "USMALLINT");
  CheckMaps("uinteger", "UINTEGER");
  CheckMaps("ubigint", "UBIGINT");
  CheckMaps("hugeint", "HUGEINT");
  CheckMaps("uhugeint", "UHUGEINT");
  CheckMaps("uuid", "UUID");
  CheckMaps("interval", "INTERVAL");
  CheckMaps("real", "FLOAT");
  CheckMaps("array<real>", "FLOAT[]");
}

FED_TEST(GlueTypeUnmappedLeavesResultAlone) {
  for (const char* glue_type : {"map<string,foo>", "decimal(99,1)", "list<nosuchtype>"}) {
    FederationGlueColumn column;
    column.glue_type = glue_type;
    column.type = LogicalType::HUGEINT;
    FederationGlueTypeToDuckDB(column);
    Check(!column.mapped && column.type == LogicalType::HUGEINT,
          string("[") + glue_type + "] is unmapped and the type is untouched: " + column.type.ToString());
  }
}

FED_TEST(GlueDefaultEndpoint) {
  CheckEq(FederationGlueDefaultEndpoint("us-east-1"), "https://glue.us-east-1.amazonaws.com", "us-east-1");
  CheckEq(FederationGlueDefaultEndpoint("cn-north-1"), "https://glue.cn-north-1.amazonaws.com", "cn-north-1");
  CheckEq(FederationGlueDefaultEndpoint(""), "https://glue..amazonaws.com", "an empty region is inserted as is");
}

FED_TEST(GlueGetCatalogsStopsAtThePageCap) {
  FedTestDB t;
  t.http->SetHandler([](const RecordedRequest&) {
    return FakeResponse::Json("{\"CatalogList\":[{\"Name\":\"goods\"}],\"NextToken\":\"again\"}");
  });
  string error;
  t.InTransaction([&](ClientContext& context) {
    FederationCredentialProvider session;
    try {
      FederationGlueGetCatalogs(context, "us-east-1", DEFAULT_ENDPOINT, "parent", session);
    } catch (std::exception& ex) {
      error = ex.what();
    }
  });
  const auto pages = t.http->RequestsFor("GetCatalogs").size();
  Check(pages > 1 && Contains(error, "still returning a NextToken after " + to_string(pages) +
                                         " pages under parent 'parent', so paging stopped"),
        "a NextToken that never clears stops the read after as many pages as it fetched: " + error);
}

FED_TEST(GlueCallRequiresCapableHttpClient) {
  FedTestDB t;
  t.http->name = "Built-In";
  CheckThrows([&]() { GetCatalogs(t); }, "supplies neither TLS nor POST", "DuckDB's built-in client is refused");
  Check(t.http->Requests().empty(), "nothing was sent");
}

FED_TEST(GlueCallRequiresRecognisedHttpBackend) {
  FedTestDB t;
  t.http->name = "SomethingElse";
  CheckThrows([&]() { GetCatalogs(t); }, "not a recognised httpfs backend", "unknown backend fails closed");
  Check(t.http->Requests().empty(), "nothing was sent");
}

FED_TEST(GlueGetCatalogsRequestShape) {
  FedTestDB t;
  t.http->SetHandler(
      [](const RecordedRequest&) { return FakeResponse::Json("{\"CatalogList\":[{\"Name\":\"goods\"}]}"); });
  auto names = GetCatalogs(t);
  Check(names.size() == 1 && names[0] == "goods", "the catalog names come back");
  auto requests = t.http->Requests();
  Check(requests.size() == 1, "one request");
  if (!requests.empty()) {
    CheckGlueRequest(requests[0], "GetCatalogs", "{\"ParentCatalogId\":\"s3tablescatalog\"}");
  }
}

FED_TEST(GlueGetCatalogsSkipsNonStringFields) {
  FedTestDB t;
  t.http->SetHandler([](const RecordedRequest&) {
    return FakeResponse::Json("{\"CatalogList\":[{\"Name\":7},{\"Name\":\"goods\"},3,{\"Id\":\"x\"}],\"NextToken\":5}");
  });
  auto names = GetCatalogs(t);
  Check(names.size() == 1 && names[0] == "goods", "a numeric or missing Name is skipped: " + to_string(names.size()));
  Check(t.http->Requests().size() == 1, "a numeric NextToken ends the read");
}

FED_TEST(GlueGetCatalogsReportsErrors) {
  FedTestDB t;
  auto call = [&]() { GetCatalogs(t); };
  t.http->SetHandler([](const RecordedRequest&) {
    return FakeResponse::Error(400, "AccessDeniedException", "fedtest: no glue for you");
  });
  CheckThrows(call, "glue:GetCatalogs to https://glue.us-east-1.amazonaws.com answered HTTP 400",
              "non-200 names the operation, endpoint and status");
  CheckThrows(call, "fedtest: no glue for you", "non-200 quotes Glue's body");
  TraceLogging(t);
  t.http->SetHandler([](const RecordedRequest&) { return FakeResponse::Json("<html>proxy</html>", 404); });
  CheckThrows(
      call,
      "glue:GetCatalogs to https://glue.us-east-1.amazonaws.com answered HTTP 404: " + CountedAnswer(18, "HTML answer"),
      "a non-document answer is counted, not quoted");
  Check(
      AnyContains(TraceLogLines(t), "glue:GetCatalogs to https://glue.us-east-1.amazonaws.com answered HTTP 404 with " +
                                        CountedAnswer(18, "HTML answer")) &&
          !AnyContains(TraceLogLines(t), "<html>proxy</html>"),
      "and the Glue trace counts the body without quoting it: " + Joined(TraceLogLines(t)));
  t.http->SetHandler([](const RecordedRequest&) { return FakeResponse::Json("<html>nope</html>"); });
  CheckThrows(call, "glue:GetCatalogs did not answer JSON", "a non-JSON body");
  t.http->SetHandler([](const RecordedRequest&) { return FakeResponse::Json("[1,2]"); });
  CheckThrows(call, "glue:GetCatalogs answered JSON that is not an object", "a JSON array body");
  t.http->SetHandler([](const RecordedRequest&) { return FakeResponse::TransportError("fedtest: reset by peer"); });
  CheckThrows(call, "did not answer: fedtest: reset by peer", "a transport error");
  t.Query("CREATE SECRET glue_a (TYPE aws, KEY_ID 'GLUEKEY', SECRET 'gluesecret', SESSION_TOKEN 'tok')");
  t.http->SetHandler(
      [](const RecordedRequest&) { return FakeResponse::Error(403, "ExpiredTokenException", "token expired"); });
  CheckThrows([&]() { GetCatalogs(t, "glue_a"); },
              "signed with DuckDB secret 'glue_a', whose session token has expired",
              "a credential error names the signing secret");
}

FED_TEST(GlueCallRefreshesAnExpiredSecretOnce) {
  FedTestDB t;
  t.Query("CREATE SECRET rot (TYPE aws, PROVIDER fedtest_rotating, REGION 'us-east-1')");
  const auto key_sql =
      "SELECT regexp_extract(secret_string, 'key_id=([^;]+)', 1) FROM duckdb_secrets() WHERE name = 'rot'";
  const auto before = t.Scalar(key_sql);
  auto calls = std::make_shared<int>(0);
  t.http->SetHandler([calls](const RecordedRequest&) {
    if ((*calls)++ == 0) {
      return FakeResponse::Error(400, "ExpiredTokenException", "The security token included in the request is expired");
    }
    return FakeResponse::Json("{\"CatalogList\":[{\"Name\":\"goods\"}]}");
  });
  Check(GetCatalogs(t, "rot").size() == 1, "the Glue call recovers from an expired token");
  const auto after = t.Scalar(key_sql);
  Check(before != after, "the secret was refreshed");
  auto requests = t.http->RequestsFor("GetCatalogs");
  auto key_of = [](const RecordedRequest& request) {
    const auto auth = request.Header("Authorization");
    const auto start = auth.find("Credential=") + string("Credential=").size();
    return auth.substr(start, auth.find('/', start) - start);
  };
  Check(requests.size() == 2 && key_of(requests[0]) == before && key_of(requests[1]) == after,
        "the call was re-signed with the refreshed key and retried once: " + to_string(requests.size()));
}

FED_TEST(GlueCallIsRefusedWithoutASecretWhateverTheEnvironmentHolds) {
  FedTestDB t(NoDefaultSecret());
  ScopedEnv key("AWS_ACCESS_KEY_ID", "ENVKEY");
  ScopedEnv secret("AWS_SECRET_ACCESS_KEY", "envsecret");
  t.http->SetHandler([](const RecordedRequest&) { return FakeResponse::Json("{\"CatalogList\":[]}"); });
  CheckThrows([&] { GetCatalogs(t); }, "no AWS credentials are available",
              "with no secret the Glue call is refused; exported keys are not read");
  Check(t.http->Requests().empty(), "nothing was sent");
}
