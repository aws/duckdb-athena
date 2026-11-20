// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <stdexcept>

#include "diagnostics/failure.hpp"
#include "duckdb/common/exception/binder_exception.hpp"
#include "transport/http_stream.hpp"
#include "transport/service_error.hpp"
#include "unit.hpp"

using namespace duckdb;
using namespace fedtest;

namespace {

const string ATHENA_ENDPOINT = "https://athena.us-east-1.amazonaws.com";
const string S3_ENDPOINT = "https://s3.us-east-1.amazonaws.com";
const string GLUE_ENDPOINT = "https://glue.us-east-1.amazonaws.com";
const string REGION = "us-east-1";
const string SECRET = "DuckDB secret 'mine'";
const string LABEL = " The request was signed with DuckDB secret 'mine'";

FederationHttpResult Answer(int status, const string& body, const string& request_id = "") {
  FederationHttpResult answer;
  answer.status = status;
  answer.body = body;
  answer.request_id = request_id;
  return answer;
}

FederationServiceError Athena(const string& operation, int status, const string& body, const string& request_id = "") {
  return FederationServiceErrorFrom("athena", operation, ATHENA_ENDPOINT, Answer(status, body, request_id));
}

FederationServiceError S3(int status, const string& body, const string& request_id = "") {
  return FederationServiceErrorFrom("s3", "GetObject", S3_ENDPOINT, Answer(status, body, request_id));
}

string AthenaHint(int status, const string& body, const string& endpoint = ATHENA_ENDPOINT) {
  return FederationServiceErrorFrom("athena", "GetWorkGroup", endpoint, Answer(status, body), SECRET, REGION).hint;
}

string S3Hint(int status, const string& body) {
  return FederationServiceErrorFrom("s3", "GetObject", S3_ENDPOINT, Answer(status, body), SECRET, REGION).hint;
}

string Json(const string& type, const string& message) {
  return "{\"__type\":\"" + type + "\",\"Message\":\"" + message + "\"}";
}

}

FED_TEST(ServiceErrorAthenaBodyRendersTypeCodeMessageAndRequestId) {
  const auto error = Athena("GetQueryResults", 400,
                            "{\"__type\":\"InvalidRequestException\",\"AthenaErrorCode\":\"INSUFFICIENT_PERMISSIONS\","
                            "\"ErrorCode\":\"INSUFFICIENT_PERMISSIONS\",\"Message\":\"You do not seem to have access "
                            "to the S3 location of your query results.\"}",
                            "req-athena-1");
  CheckEq(error.error_type, "InvalidRequestException", "the exception name");
  CheckEq(error.athena_error_code, "INSUFFICIENT_PERMISSIONS", "the Athena error code");
  CheckEq(error.Text(),
          "athena:GetQueryResults to https://athena.us-east-1.amazonaws.com answered HTTP 400 "
          "InvalidRequestException, AthenaErrorCode INSUFFICIENT_PERMISSIONS: You do not seem to have access to "
          "the S3 location of your query results, request id req-athena-1",
          "one line: operation, endpoint, status, type, code, the service's words, request id");
  Check(error.hint.empty(), "no secret named, no hint");
}

FED_TEST(ServiceErrorTypeNamespaceAndLowercaseMessageAreRead) {
  const auto error =
      Athena("GetWorkGroup", 400,
             "{\"__type\":\"org.example.service#InvalidSignatureException:http://example.invalid/schema/"
             "org.example.service/#frag\",\"message\":\"Credential should be scoped to a valid region. \"}");
  CheckEq(error.error_type, "InvalidSignatureException",
          "the namespace prefix and the URI suffix are stripped, whatever the suffix contains");
  CheckEq(error.message, "Credential should be scoped to a valid region.",
          "the lowercase message key is read and the service's trailing blank dropped");
  Check(error.request_id.empty() && !Contains(error.Text(), "request id"), "no request id, no request id clause");
}

FED_TEST(ServiceErrorS3XmlRendersCodeRequestIdAndHostId) {
  const auto denied =
      S3(403,
         "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>AccessDenied</Code><Message>User: "
         "arn:aws:sts::111122223333:assumed-role/Reader/session is not authorized to perform: s3:GetObject on "
         "resource: \"arn:aws:s3:::results-bucket/prefix/qid-1.csv\" with an explicit deny in a resource-based "
         "policy</Message><RequestId>REQ4S3XML</RequestId><HostId>host-id-1</HostId></Error>");
  CheckEq(denied.error_type, "AccessDenied", "the S3 Code is the error type");
  CheckEq(denied.request_id, "REQ4S3XML", "the RequestId element stands in for a missing header");
  CheckEq(denied.extended_request_id, "host-id-1", "the HostId is the extended request id");
  CheckEq(denied.Detail(),
          "AccessDenied: User: arn:aws:sts::111122223333:assumed-role/Reader/session is not authorized to perform: "
          "s3:GetObject on resource: \"arn:aws:s3:::results-bucket/prefix/qid-1.csv\" with an explicit deny in a "
          "resource-based policy, request id REQ4S3XML, extended request id host-id-1",
          "the detail for the result-object frame: Code, message, both ids");
  Check(Contains(denied.Text(), "answered HTTP 403 " + denied.Detail()), "the full line carries the same detail");
  const auto missing = S3(404,
                          "<Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message>"
                          "<RequestId>REQXML</RequestId></Error>",
                          "REQHEADER");
  CheckEq(missing.request_id, "REQHEADER", "the response header wins over the body's RequestId");
  CheckEq(missing.Detail(), "NoSuchKey: The specified key does not exist, request id REQHEADER", "no HostId clause");
  const auto moved = S3(301,
                        "<Error><Code>PermanentRedirect</Code><Message>The bucket you are attempting to access must be "
                        "addressed using the specified endpoint. Please send all future requests to this endpoint."
                        "</Message><Endpoint>results-bucket.s3.eu-west-1.amazonaws.com</Endpoint><Bucket>results-bucket"
                        "</Bucket><RequestId>REQ301</RequestId></Error>");
  CheckEq(moved.Detail(),
          "PermanentRedirect: The bucket you are attempting to access must be addressed using the specified "
          "endpoint. Please send all future requests to this endpoint, endpoint "
          "results-bucket.s3.eu-west-1.amazonaws.com, request id REQ301",
          "a redirect keeps the endpoint S3 names");
}

FED_TEST(ServiceErrorS3XmlEntitiesAreDecoded) {
  const auto denied =
      S3(403,
         "<Error><Code>AccessDenied</Code><Message>not authorized on resource: &quot;arn:aws:s3:::b/k&quot; "
         "&amp; friends &lt;here&gt; (it&apos;s denied)</Message><RequestId>REQ-ENT</RequestId></Error>");
  CheckEq(denied.message, "not authorized on resource: \"arn:aws:s3:::b/k\" & friends <here> (it's denied)",
          "the five named XML entities read as the characters S3 escaped");
  const auto plain = S3(404, "<Error><Code>NoSuchKey</Code><Message>a &lt;b&gt; c</Message></Error>");
  CheckEq(plain.Text(), "s3:GetObject to https://s3.us-east-1.amazonaws.com answered HTTP 404 NoSuchKey: a <b> c",
          "and the rendered line carries them decoded");
  const auto numeric = S3(403,
                          "<Error><Code>AccessDenied</Code><Message>bucket &#39;b&#x27; &#34;q&#X22; &#60;t&#62; "
                          "&amp;#39; &#999; &#xZZ; &#; a &amp; b; done</Message></Error>");
  CheckEq(numeric.message, "bucket 'b' \"q\" <t> &#39; &#999; &#xZZ; &#; a & b; done",
          "decimal and hex references to ASCII decode; an escaped reference, a code outside ASCII, a malformed "
          "reference and a bare ampersand stay as written");
}

FED_TEST(ServiceErrorEveryParsedFieldIsOneSanitizedLine) {
  const auto hostile = Athena("GetQueryExecution", 400,
                              "{\"__type\":\"Bad\\nType\\u001b[31m\",\"Message\":\"m\\nn\",\"AthenaErrorCode\":"
                              "\"X\\rY\"}",
                              "R\nQ");
  const auto text = hostile.Text();
  Check(text.find('\n') == string::npos && text.find('\r') == string::npos && text.find('\x1b') == string::npos,
        "a type, code, message or request id from the body cannot break the line or inject a control byte: " + text);
  Check(Contains(text, "Type") && Contains(text, ", AthenaErrorCode X") && Contains(text, ", request id R"),
        "and each field still reaches the line: " + text);
  const auto hint = FederationServiceErrorFrom("athena", "GetQueryExecution", ATHENA_ENDPOINT, Answer(403, ""),
                                               "DuckDB secret 'my\nsecret\x1b'", REGION)
                        .hint;
  Check(hint.find('\n') == string::npos && hint.find('\x1b') == string::npos && Contains(hint, "secret 'my secret?'"),
        "nor can the secret name the hint quotes: " + hint);
}

FED_TEST(ServiceErrorCodeWithoutTypeKeepsOneJoiner) {
  FederationHttpResult answer;
  answer.status = 500;
  answer.body = "{\"AthenaErrorCode\":\"INTERNAL_ERROR\",\"Message\":\"m\"}";
  const auto error =
      FederationServiceErrorFrom("athena", "StartQueryExecution", "https://athena.us-east-1.amazonaws.com", answer);
  CheckEq(error.Detail(), "AthenaErrorCode INTERNAL_ERROR: m", "the detail without a type");
  CheckEq(error.Text(),
          "athena:StartQueryExecution to https://athena.us-east-1.amazonaws.com answered HTTP 500 AthenaErrorCode "
          "INTERNAL_ERROR: m",
          "the line joins the code with a space, not a stray colon");
  CheckEq(S3(403, "<Error><Code>AccessDenied</Code></Error>").Text(),
          "s3:GetObject to https://s3.us-east-1.amazonaws.com answered HTTP 403 AccessDenied",
          "a type alone follows the status with one space");
}

FED_TEST(ServiceErrorCutJsonBodyStillYieldsTheTypeAndHint) {
  FederationHttpResult answer;
  answer.status = 400;
  answer.body = "{\"__type\":\"ExpiredTokenException\",\"Message\":\"The security token included in the req";
  answer.body_truncated = true;
  const auto error = FederationServiceErrorFrom("athena", "GetWorkGroup", ATHENA_ENDPOINT, answer, SECRET, REGION);
  CheckEq(error.error_type, "ExpiredTokenException", "the type is read off a JSON body the stream cut short");
  Check(Contains(error.message, "body truncated at"), "the message is the excerpt with its truncation note");
  Check(Contains(error.hint, "whose session token has expired"), "so the hint still keys on the type: " + error.hint);
  Check(FederationServiceErrorFrom("athena", "GetWorkGroup", ATHENA_ENDPOINT, Answer(500, "<html>__type</html>"))
            .error_type.empty(),
        "a body that is not JSON yields no type");
}

FED_TEST(ServiceErrorGlueBodyRendersTypeAndMessage) {
  const auto error = FederationServiceErrorFrom(
      "glue", "GetTables", GLUE_ENDPOINT,
      Answer(400, Json("EntityNotFoundException", "Database nosuchdb not found."), "req-glue-1"));
  CheckEq(error.Text(),
          "glue:GetTables to https://glue.us-east-1.amazonaws.com answered HTTP 400 EntityNotFoundException: "
          "Database nosuchdb not found, request id req-glue-1",
          "a Glue error: type, message, request id, no Athena code clause");
}

FED_TEST(ServiceErrorOtherBodiesDegradeToStatusAndExcerpt) {
  const string lead = "athena:StartQueryExecution to https://athena.us-east-1.amazonaws.com answered HTTP ";
  const auto html = Athena("StartQueryExecution", 502, "<html>\n<body>\r\n  Bad \x01Gateway\n</body></html>\n");
  Check(html.error_type.empty() && html.athena_error_code.empty(), "nothing parsed from HTML");
  CheckEq(html.Text(), lead + "502: <html> <body>    Bad ?Gateway </body></html>",
          "the body on one line after the status, control bytes scrubbed");
  const auto bound = FederationHttpStream::MAX_ERROR_BODY_BYTES;
  const auto bounded = Athena("StartQueryExecution", 500, string(bound + 100, 'x'));
  Check(bounded.message.size() < bound + 100 &&
            Contains(bounded.message, ", body truncated at " + std::to_string(bound) + " bytes"),
        "a long body is cut and says so: " + bounded.message.substr(bounded.message.size() - 60));
  CheckEq(Athena("StartQueryExecution", 500, "").Text(), lead + "500", "an empty body leaves the status alone");
  CheckEq(Athena("StartQueryExecution", 403, "{\"Message\":\"signature expired\"}").Text(),
          lead + "403: signature expired", "a message without a type is still the service's words");
  CheckEq(Athena("StartQueryExecution", 500, "[1,2]").Text(), lead + "500: [1,2]", "a JSON array is an excerpt");
  CheckEq(Athena("StartQueryExecution", 500, "{\"error\":\"x\"}").Text(), lead + "500: {\"error\":\"x\"}",
          "a JSON object of another shape is an excerpt");
  CheckEq(Athena("StartQueryExecution", 500, "{\"AthenaErrorCode\":\"INTERNAL_ERROR\"}").Text(),
          lead + "500: {\"AthenaErrorCode\":\"INTERNAL_ERROR\"}", "a code without a type or message is not committed");
  CheckEq(S3(301, "<Error><Endpoint>h</Endpoint></Error>").Detail(), "<Error><Endpoint>h</Endpoint></Error>",
          "an XML body without Code or Message is an excerpt too");
  const auto parsed = Athena("StartQueryExecution", 400, Json("InvalidRequestException", string(bound + 100, 'p')));
  Check(parsed.error_type == "InvalidRequestException" && parsed.message.size() < bound + 100 &&
            Contains(parsed.message, ", body truncated at " + std::to_string(bound) + " bytes"),
        "a parsed message beyond the bound is cut and says so like an excerpt: " +
            parsed.message.substr(parsed.message.size() - 60));
  const auto exact = Athena("StartQueryExecution", 500, string(bound, 'y'));
  Check(exact.message.size() == bound && !Contains(exact.message, "truncated"),
        "a body of exactly the bound is whole and not called truncated");
  auto cut = Answer(500, string(bound, 'c'));
  cut.body_truncated = true;
  Check(Contains(FederationServiceErrorFrom("athena", "GetQueryResultStream", ATHENA_ENDPOINT, cut).message,
                 ", body truncated at " + std::to_string(bound) + " bytes"),
        "a body the transport cut at the bound carries the note");
  const auto id_only = Athena("StartQueryExecution", 403, "", "req-only");
  CheckEq(id_only.Detail(), "request id req-only", "a request id without a type or message stands alone");
  CheckEq(id_only.Text(), lead + "403, request id req-only", "and joins the status without a colon");
  CheckEq(Athena("StartQueryExecution", 500, "{\"AthenaErrorCode\":\"INTERNAL_ERROR\",\"Message\":\"m\"}").Detail(),
          "AthenaErrorCode INTERNAL_ERROR: m", "a code without a type leads the detail without a blank");
  CheckEq(
      Athena("StartQueryExecution", 400, Json("InvalidRequestException", "line 1:5: bad\\nline 2:1: worse\\u001b end"))
          .message,
      "line 1:5: bad line 2:1: worse? end", "a service message stays on one line with its control bytes scrubbed");
}

FED_TEST(ServiceErrorTransportFailureSaysDidNotAnswer) {
  FederationHttpResult answer;
  answer.request_error = "connection reset by peer";
  const auto error = FederationServiceErrorFrom("glue", "GetDatabases", GLUE_ENDPOINT, answer, SECRET, REGION);
  CheckEq(error.Text(),
          "glue:GetDatabases to https://glue.us-east-1.amazonaws.com did not answer: connection reset by peer",
          "no status, the transport's words, no hint");
}

FED_TEST(ServiceErrorTargetIsRedacted) {
  const auto error = FederationServiceErrorFrom("s3", "GetObject",
                                                "https://user:pw@s3.us-east-1.amazonaws.com/b/k?X-Amz-Signature=abc",
                                                Answer(403, "<Error><Code>AccessDenied</Code></Error>"));
  Check(!Contains(error.Text(), "pw@") && !Contains(error.Text(), "abc") && Contains(error.Text(), "<redacted>"),
        "credentials in the target never reach the line: " + error.Text());
}

FED_TEST(SigningHintsKeyOnTheParsedType) {
  CheckEq(AthenaHint(403, Json("AccessDeniedException",
                               "User is not authorized to perform athena:GetWorkGroup; ExpiredToken and "
                               "InvalidSignatureException are only words here")),
          LABEL + ".", "a denial whose message merely mentions other codes gets the plain label");
  CheckEq(AthenaHint(400, Json("AccessDeniedException", "not authorized")), LABEL + ".",
          "a denial the JSON protocol answers with HTTP 400 is still labelled");
  CheckEq(S3Hint(400, "<Error><Code>ExpiredToken</Code><Message>The provided token has expired.</Message></Error>"),
          LABEL + ", whose session token has expired. Recreate the secret.", "S3's ExpiredToken code");
  CheckEq(AthenaHint(400, Json("ExpiredTokenException", "The security token included in the request is expired")),
          LABEL + ", whose session token has expired. Recreate the secret.", "Athena's ExpiredTokenException");
}

FED_TEST(SigningHintsDescribeSignatureRegionAndClock) {
  CheckEq(AthenaHint(403,
                     "{\"__type\":\"InvalidSignatureException\",\"message\":\"The request signature we "
                     "calculated does not match the signature you provided. Check your AWS Secret Access Key "
                     "and signing method.\"}"),
          LABEL + ", whose key the service rejected. Check its KEY_ID and SECRET.", "a mismatched signature");
  const auto region = AthenaHint(400,
                                 "{\"__type\":\"InvalidSignatureException\",\"message\":\"Credential should be "
                                 "scoped to a valid region. \"}",
                                 "https://athena.us-west-2.amazonaws.com");
  CheckEq(region,
          LABEL +
              " for region 'us-east-1', but https://athena.us-west-2.amazonaws.com rejected the signature's region "
              "scope. Check that the signing region and endpoint match.",
          "a region-scoped signature failure names the region and the endpoint, not the key");
  CheckEq(AthenaHint(403,
                     "{\"__type\":\"InvalidSignatureException\",\"message\":\"Signature expired: "
                     "synthetic timestamp is earlier than the permitted timestamp\"}"),
          LABEL + ", but this machine's clock disagrees with the service's. Correct the system time.",
          "an expired signature is a clock problem, not a key problem");
  CheckEq(S3Hint(403, "<Error><Code>RequestTimeTooSkewed</Code></Error>"),
          LABEL + ", but this machine's clock disagrees with the service's. Correct the system time.",
          "S3's skew code");
  CheckEq(AthenaHint(403,
                     "{\"__type\":\"InvalidSignatureException\",\"message\":\"Signature not yet current: "
                     "synthetic timestamp is still later than the permitted timestamp\"}"),
          LABEL + ", but this machine's clock disagrees with the service's. Correct the system time.",
          "a signature from the future is the same clock problem");
  CheckEq(S3Hint(403, "<Error><Code>RequestExpired</Code></Error>"),
          LABEL + ", but this machine's clock disagrees with the service's. Correct the system time.",
          "RequestExpired is a clock problem too");
  Check(AthenaHint(400, Json("InvalidRequestException", "column \"Signature expired\" not found")).empty(),
        "the expiry phrase counts only inside a signature failure");
}

FED_TEST(SigningHintsHandleUnknownKeysAndMissingIdentity) {
  CheckEq(S3Hint(403, "<Error><Code>InvalidAccessKeyId</Code></Error>"),
          LABEL + ", whose key or session token the service does not recognize. Recreate the secret.",
          "S3's unrecognized key id");
  CheckEq(AthenaHint(400, Json("UnrecognizedClientException", "bad token")),
          LABEL + ", whose key or session token the service does not recognize. Recreate the secret.",
          "Athena's unrecognized client");
  CheckEq(S3Hint(400, "<Error><Code>InvalidToken</Code></Error>"),
          LABEL + ", whose key or session token the service does not recognize. Recreate the secret.",
          "S3's invalid token, one of the refresh triggers");
  CheckEq(S3Hint(400, "<Error><Code>TokenRefreshRequired</Code></Error>"),
          LABEL + ", whose session token has expired. Recreate the secret.",
          "S3's token refresh required, the other refresh trigger");
  CheckEq(AthenaHint(403, "<html>forbidden</html>"), LABEL + ".", "a bare 403 still names the signer");
  Check(AthenaHint(400, Json("InvalidRequestException", "WorkGroup is not found")).empty(),
        "a non-credential 400 stays unlabelled");
  Check(FederationServiceErrorFrom("athena", "GetWorkGroup", ATHENA_ENDPOINT, Answer(403, ""), "", REGION).hint.empty(),
        "no secret, no hint");
}

FED_TEST(FollowedByInsertsOnlyTheMissingPeriod) {
  CheckEq(FederationFollowedBy("the read failed", " Try again."), "the read failed. Try again.",
          "a sentence without its period gets one before the next");
  CheckEq(FederationFollowedBy("the read failed.", " Try again."), "the read failed. Try again.",
          "a sentence with its period keeps one");
  CheckEq(FederationFollowedBy("the read failed", ""), "the read failed", "nothing follows, nothing is added");
}

FED_TEST(NestedMessageCarriesTheWordsNotTheEnvelope) {
  CheckEq(FederationNestedMessage(FederationError<IOException>(
              FederationOperation::REQUEST, "athena:GetQueryResults to x answered HTTP 400 Y: the words")),
          "athena:GetQueryResults to x answered HTTP 400 Y: the words", "the DuckDB envelope and the lead are gone");
  CheckEq(FederationNestedMessage(IOException("Athena request: spelled by hand, not by the construction function")),
          "Athena request: spelled by hand, not by the construction function",
          "a lead the construction function did not add is text, not a lead");
  CheckEq(FederationNestedMessage(std::runtime_error("plain")), "plain", "a plain exception keeps its own text");
  CheckEq(FederationNestedMessage(std::runtime_error("{not json")), "{not json",
          "a brace that opens no envelope is left alone, never a parse failure inside a catch block");
  CheckEq(
      FederationNestedMessage(FederationError<IOException>(FederationOperation::NONE, "line one\nline two\tend\x1b")),
      "line one\nline two\tend\x1b", "every byte of the words survives the envelope, control bytes included");
  CheckEq(FederationNestedMessage(IOException("Athena DuckDB: the engine declined the statement")),
          "Athena DuckDB: the engine declined the statement", "a lead that is not the extension's own stays whole");
  CheckEq(FederationNestedMessage(BinderException("Athena engine version 3: no such function")),
          "Athena engine version 3: no such function", "an engine name before a colon is not a lead either");
}
