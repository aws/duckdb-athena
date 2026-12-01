// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include <stdexcept>

#include "diagnostics/failure.hpp"
#include "diagnostics/log.hpp"
#include "duckdb/common/exception/binder_exception.hpp"
#include "fixture.hpp"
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

FED_TEST(ServiceErrorHeaderCodeFillsAMissingBodyType) {
  auto answer = Answer(400, "{\"Message\":\"Too many streams currently open for this account.\"}", "req-stream-1");
  answer.error_type = "TooManyRequestsException:http://example.invalid/coral/org.example.streaming/";
  auto error = FederationServiceErrorFrom("athena", "GetQueryResultStream", ATHENA_ENDPOINT, answer);
  CheckEq(error.error_type, "TooManyRequestsException", "the header's code, without its URI suffix, types the answer");
  CheckEq(error.Text(),
          "athena:GetQueryResultStream to https://athena.us-east-1.amazonaws.com answered HTTP 400 "
          "TooManyRequestsException: Too many streams currently open for this account, request id req-stream-1",
          "the code joins the service's words");
  answer.body = Json("InvalidRequestException", "bad request");
  error = FederationServiceErrorFrom("athena", "GetQueryResultStream", ATHENA_ENDPOINT, answer);
  CheckEq(error.error_type, "InvalidRequestException", "a body that names its type wins over the header");
  answer.body = "";
  answer.error_type = "\x01Thrott\nlingException";
  error = FederationServiceErrorFrom("athena", "GetQueryResultStream", ATHENA_ENDPOINT, answer);
  CheckEq(error.error_type, "?Thrott lingException", "a header code is sanitized like every parsed field");
  answer.error_type = string(2 * FederationHttpStream::MAX_ERROR_BODY_BYTES, 'x');
  error = FederationServiceErrorFrom("athena", "GetQueryResultStream", ATHENA_ENDPOINT, answer);
  Check(error.error_type.size() == FederationHttpStream::MAX_FIELD_BYTES,
        "a header code is cut at the field cap like every short field, got " + std::to_string(error.error_type.size()));
  answer.body = "<html><body>Service Unavailable</body></html>";
  answer.error_type = "ServiceUnavailableException";
  error = FederationServiceErrorFrom("athena", "GetQueryResultStream", ATHENA_ENDPOINT, answer);
  Check(error.error_type == "ServiceUnavailableException" &&
            error.message == CountedAnswer(answer.body.size(), "HTML answer"),
        "a header code types a body that is no document, which stays counted by its kind: " + error.Detail());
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
  Check(Contains(error.message, "error document whose message could not be read") &&
            Contains(error.message, "body truncated at"),
        "the message says the document was cut and carries the truncation note: " + error.message);
  FederationHttpResult cut_xml;
  cut_xml.status = 404;
  cut_xml.body = "<Error><Code>Big</Code><Message>" + string(FederationHttpStream::MAX_ERROR_BODY_BYTES, 'M');
  cut_xml.body_truncated = true;
  const auto xml = FederationServiceErrorFrom("athena", "GetQueryResultStream", ATHENA_ENDPOINT, cut_xml);
  Check(xml.error_type == "Big" && Contains(xml.message, "error document whose message could not be read") &&
            Contains(xml.message, "body truncated at"),
        "an XML document cut before its message closes says so instead of going silent: " + xml.Detail());
  cut_xml.body = "<Error><Code>Bi";
  Check(Contains(FederationServiceErrorFrom("athena", "GetQueryResultStream", ATHENA_ENDPOINT, cut_xml).message,
                 "error document whose message could not be read"),
        "and so does an Error document cut before its code closes");
  const auto unclosed = Athena("StartQueryExecution", 404, "<Error><Code>Op</Code><Message>never closed");
  Check(unclosed.error_type.empty() && Contains(unclosed.message, "error document whose message could not be read") &&
            !Contains(unclosed.message, "truncated"),
        "a whole document whose Message element never closes says so too: " + unclosed.Detail());
  const string malformed_body = "{\"__type\":\"X\" garbage}";
  const auto malformed = Athena("StartQueryExecution", 500, malformed_body);
  Check(malformed.error_type.empty() && malformed.message == CountedAnswer(malformed_body.size()),
        "a whole body that is not JSON lends no type, the transport never cuts an RPC answer: " + malformed.Detail());
  const string nested = "{\"error\":{\"__type\":\"Inner\",\"Message\":\"on-path text\"},\"detail\":\"x\"}";
  const auto outer = Athena("StartQueryExecution", 502, nested);
  Check(outer.error_type.empty() && outer.message == CountedAnswer(nested.size()),
        "a JSON body that parses but is no error document lends no nested type: " + outer.Detail());
  cut_xml.body = nested;
  const auto cut_nested = FederationServiceErrorFrom("athena", "GetQueryResultStream", ATHENA_ENDPOINT, cut_xml);
  Check(cut_nested.error_type.empty() && Contains(cut_nested.message, "that is not a service error document"),
        "nor does a cut body whose kept bytes parse as such an object: " + cut_nested.Detail());
  CheckEq(Athena("StartQueryExecution", 404, "<Error><Code>X</Code><MessageId>5</MessageId></Error>").Detail(), "X",
          "an element that merely starts with Message is no unread message");
  CheckEq(Athena("StartQueryExecution", 404, "<Error><Code>X</Code><Message></Message></Error>").Detail(), "X",
          "an empty but closed Message was read, so nothing is called unreadable");
  CheckEq(Athena("StartQueryExecution", 404, "<Error><Code>X</Code><Message/></Error>").Detail(), "X",
          "and so was a self-closed one");
  CheckEq(Athena("StartQueryExecution", 404, "<Error><Code>X</Code><Message lang=\"en\">on path</Message></Error>")
              .Detail(),
          "a 65-byte error document whose message could not be read",
          "a Message the reader cannot parse is counted, not dropped");
  for (const string& two : {string("<Error><Code>X</Code><Message/><Message lang=\"en\">on path</Message></Error>"),
                            string("<Error><Code>X<Message>Y</Code><Message lang=\"en\">on path</Message></Error>"),
                            string("<Error><Code>X</Code><Message lang=\"en\">on path</Message><Message></Error>")}) {
    const auto detail = Athena("StartQueryExecution", 404, two).Detail();
    Check(Contains(detail, "error document whose message could not be read") && !Contains(detail, "on path"),
          "a second opened Message element makes the document unreadable, never quoted: " + detail);
  }
  CheckEq(Athena("StartQueryExecution", 404, "{\"__type\":\"X\",\"Message\":\"\",\"note\":\"<Message here\"}").Detail(),
          "X", "nor is the tag inside a JSON string");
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

FED_TEST(ServiceErrorOtherBodiesDegradeToStatusAndCount) {
  const string lead = "athena:StartQueryExecution to https://athena.us-east-1.amazonaws.com answered HTTP ";
  const auto counted = [](const string& body) { return CountedAnswer(body.size()); };
  const string page = "<html>\n<body>\r\n  Bad \x01Gateway\n</body></html>\n";
  const auto html = Athena("StartQueryExecution", 502, page);
  Check(html.error_type.empty() && html.athena_error_code.empty(), "nothing parsed from HTML");
  CheckEq(html.Text(), lead + "502: " + CountedAnswer(page.size(), "HTML answer"),
          "an HTML body is counted and named by kind after the status, never quoted");
  CheckEq(Athena("StartQueryExecution", 503, " \r\n<!DOCTYPE html><p>blocked</p>").message,
          CountedAnswer(32, "HTML answer"), "a doctype after blanks counts as HTML too");
  const auto bound = FederationHttpStream::MAX_ERROR_BODY_BYTES;
  const string long_body(bound + 100, 'x');
  CheckEq(Athena("StartQueryExecution", 500, long_body).message,
          counted(long_body) + ", body truncated at " + std::to_string(bound) + " bytes",
          "a body beyond the bound says it was cut");
  const string blank_then_html = string(bound, ' ') + "<html>late</html>";
  CheckEq(Athena("StartQueryExecution", 500, blank_then_html).message,
          counted(blank_then_html) + ", body truncated at " + std::to_string(bound) + " bytes",
          "a body whose first bound is blank is still counted");
  auto cut_blank = Answer(500, string(bound, ' '));
  cut_blank.body_truncated = true;
  CheckEq(
      FederationServiceErrorFrom("athena", "GetWorkGroup", ATHENA_ENDPOINT, cut_blank, SECRET, REGION, nullptr).message,
      CountedAnswer(bound) + ", body truncated at " + std::to_string(bound) + " bytes",
      "a blank body the stream cut at the bound is still counted");
  FederationHttpResult silent;
  silent.request_error = string(9000, 'e');
  Check(FederationServiceErrorFrom("athena", "GetWorkGroup", ATHENA_ENDPOINT, silent, SECRET, REGION, nullptr)
                .message.size() == bound,
        "a transport error carried as the message is capped at the body bound");
  CheckEq(FederationSanitizeDiagnostic("a\xC2\x85"
                                       "b\xE2\x80\xA8"
                                       "c\xE2\x80\xA9"
                                       "d"),
          "a??b???c???d",
          "the C1 controls and the Unicode line and paragraph separators are replaced like other controls");
  CheckEq(Athena("StartQueryExecution", 500, "").Text(), lead + "500", "an empty body leaves the status alone");
  CheckEq(Athena("StartQueryExecution", 403, "{\"Message\":\"signature expired\"}").Text(),
          lead + "403: signature expired", "a message without a type is still the service's words");
  for (const string& other :
       {string("[1,2]"), string("{\"error\":\"x\"}"), string("{\"AthenaErrorCode\":\"INTERNAL_ERROR\"}")}) {
    CheckEq(Athena("StartQueryExecution", 500, other).Text(), lead + "500: " + counted(other),
            "a JSON body that is no service error document is counted: " + other);
  }
  const string endpoint_only = "<Error><Endpoint>h</Endpoint></Error>";
  CheckEq(S3(301, endpoint_only).Detail(), counted(endpoint_only),
          "an XML body without Code or Message is counted too");
  const string stray = "<html><body><h1>Proxy error</h1><Message>proxy text</Message></body></html>";
  CheckEq(Athena("StartQueryExecution", 404, stray).message, CountedAnswer(stray.size(), "HTML answer"),
          "a Message element outside an Error document is not the service's words");
  const auto prolog = S3(403,
                         "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>AccessDenied</Code>"
                         "<Message>Access Denied</Message></Error>");
  Check(prolog.error_type == "AccessDenied" && prolog.message == "Access Denied",
        "an Error document behind an XML prolog is read: " + prolog.Detail());
  const string empty_root = "<Error/><Error><Code>SC</Code><Message>on-path text</Message></Error>";
  CheckEq(Athena("StartQueryExecution", 404, empty_root).message, counted(empty_root),
          "a self-closed Error is no root, so elements after it are not the document's");
  const string outside = "<Error></Error><html><Message>on-path text</Message></html>";
  CheckEq(Athena("StartQueryExecution", 404, outside).message,
          "a " + to_string(outside.size()) + "-byte error document whose message could not be read",
          "nor are elements outside the root's content");
  const string error_page = "<ErrorPage><title>Proxy</title><Message>on-path text</Message></ErrorPage>";
  CheckEq(Athena("StartQueryExecution", 404, error_page).message, counted(error_page),
          "a root that merely starts with Error is not an Error document");
  CheckEq(S3(403, "<Error xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Code>X</Code><Message>m</Message></Error>")
              .Detail(),
          "X: m", "an Error root with attributes is one");
  const string entities = "&amp;&lt;x&gt; &#x41;&#66; && &bogus; &amp " + string(5000, '&') + "end";
  CheckEq(S3(503, "<Error><Code>SlowDown</Code><Message>" + entities + "</Message></Error>").message,
          "&<x> AB && &bogus; &amp " + string(5000, '&') + "end",
          "entities decode, anything else stays literal, a run of ampersands included");
}

FED_TEST(ServiceErrorBoundAndTruncationNotes) {
  const string lead = "athena:StartQueryExecution to https://athena.us-east-1.amazonaws.com answered HTTP ";
  const auto bound = FederationHttpStream::MAX_ERROR_BODY_BYTES;
  const auto counted = [](const string& body) { return CountedAnswer(body.size()); };
  const auto long_type = Athena("StartQueryExecution", 500, "{\"__type\":\"" + string(20000, 'a') + "\"}");
  CheckEq(std::to_string(long_type.error_type.size()), std::to_string(FederationHttpStream::MAX_FIELD_BYTES),
          "a document's error type is capped");
  CheckEq(std::to_string(Athena("StartQueryExecution", 500, "", string(600, 'q')).request_id.size()),
          std::to_string(FederationHttpStream::MAX_FIELD_BYTES), "and so is a request id header");
  const auto parsed = Athena("StartQueryExecution", 400, Json("InvalidRequestException", string(bound + 100, 'p')));
  Check(parsed.error_type == "InvalidRequestException" && parsed.message.size() < bound + 100 &&
            Contains(parsed.message, ", body truncated at " + std::to_string(bound) + " bytes"),
        "a parsed message beyond the bound is cut and says so like an excerpt: " +
            parsed.message.substr(parsed.message.size() - 60));
  const string exact_body(bound, 'y');
  CheckEq(Athena("StartQueryExecution", 500, exact_body).message, counted(exact_body),
          "a body of exactly the bound is not called truncated");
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

FED_TEST(ServiceErrorUnparsedBodyIsCountedWithoutLoggingContent) {
  FedTestDB t;
  DebugLogging(t);
  const string html = "<html>upstream request timeout</html>";
  const auto counted = CountedAnswer(html.size(), "HTML answer");
  const auto quiet = FederationServiceErrorFrom("athena", "GetWorkGroup", ATHENA_ENDPOINT, Answer(504, html), SECRET,
                                                REGION, FederationLoggerFor(&t.Context()));
  CheckEq(quiet.message, counted, "the message counts the body instead of quoting it");
  Check(!Contains(quiet.Text(), "upstream") && Contains(quiet.Text(), "answered HTTP 504: " + counted),
        "and the line carries the count: " + quiet.Text());
  Check(!AnyContains(t.Rows("SELECT message FROM duckdb_logs"), "upstream"), "no debug row quotes the body");
  t.Query("SET logging_level = 'trace'");
  FederationServiceErrorFrom("athena", "GetWorkGroup", ATHENA_ENDPOINT, Answer(504, html), SECRET, REGION,
                             FederationLoggerFor(&t.Context()));
  Check(AnyContains(TraceLogLines(t),
                    "athena:GetWorkGroup to " + ATHENA_ENDPOINT + " answered HTTP 504 with " + counted) &&
            !AnyContains(TraceLogLines(t), "upstream"),
        "a trace row carries the operation, status and byte count without body content: " + Joined(TraceLogLines(t)));
  CheckEq(FederationServiceErrorFrom("athena", "GetWorkGroup", ATHENA_ENDPOINT, Answer(500, "")).Text(),
          "athena:GetWorkGroup to " + ATHENA_ENDPOINT + " answered HTTP 500", "an empty body stays silent");
  CheckEq(FederationServiceErrorFrom("athena", "GetWorkGroup", ATHENA_ENDPOINT, Answer(500, " \r\n\t ")).Text(),
          "athena:GetWorkGroup to " + ATHENA_ENDPOINT + " answered HTTP 500", "and so does a body of only blanks");
  const string unclosed = "<Error><Code>Op</Code><Message>never closed";
  FederationServiceErrorFrom("athena", "GetWorkGroup", ATHENA_ENDPOINT, Answer(404, unclosed), SECRET, REGION,
                             FederationLoggerFor(&t.Context()));
  Check(AnyContains(TraceLogLines(t), "answered HTTP 404 with a " + std::to_string(unclosed.size()) +
                                          "-byte error document whose message could not be read") &&
            !AnyContains(TraceLogLines(t), "never closed"),
        "an unreadable document is counted without content at trace: " + Joined(TraceLogLines(t)));
  const string raw = string("<html>\xff\xfe") + "end</html>";
  FederationServiceErrorFrom("athena", "GetWorkGroup", ATHENA_ENDPOINT, Answer(502, raw), SECRET, REGION,
                             FederationLoggerFor(&t.Context()));
  Check(AnyContains(TraceLogLines(t), "answered HTTP 502 with " + CountedAnswer(raw.size(), "HTML answer")) &&
            !AnyContains(TraceLogLines(t), "end</html>"),
        "a body with invalid UTF-8 is counted without content: " + Joined(TraceLogLines(t)));
}

FED_TEST(ServiceErrorJsonDiagnosticFieldsRequireStrings) {
  for (const string field : {"__type", "AthenaErrorCode", "Message", "message"}) {
    for (const string value : {"{\"private\":\"nested-data\"}", "[\"nested-data\"]", "42", "true", "null"}) {
      const auto body = "{\"" + field + "\":" + value + "}";
      const auto error = Athena("GetWorkGroup", 503, body);
      Check(error.error_type.empty() && error.athena_error_code.empty() && error.message == CountedAnswer(body.size()),
            "a non-string " + field + " is not a service diagnostic: " + error.Detail());
    }
  }
  const auto typed = Athena("GetWorkGroup", 503,
                            "{\"__type\":\"Unavailable\",\"Message\":{\"private\":\"nested-data\"},"
                            "\"AthenaErrorCode\":[\"nested-code\"]}");
  Check(typed.error_type == "Unavailable" && typed.athena_error_code.empty() &&
            Contains(typed.message, "error document whose message could not be read") &&
            !Contains(typed.Detail(), "nested-"),
        "a string type survives an unreadable message without serializing other fields: " + typed.Detail());
  CheckEq(Athena("GetWorkGroup", 400, "{\"Message\":{},\"message\":\"ordinary diagnostic\"}").message,
          "ordinary diagnostic", "a valid lowercase string remains the fallback for an unreadable uppercase message");
  CheckEq(Athena("GetWorkGroup", 400, "{\"__type\":[],\"Message\":\"ordinary diagnostic\"}").Detail(),
          "ordinary diagnostic", "a valid message does not lend a non-string type");
  auto cut = Answer(503, "{\"details\":{\"__type\":\"nested-data\"},\"Message\":\"unfinished");
  cut.body_truncated = true;
  const auto nested = FederationServiceErrorFrom("athena", "GetQueryResultStream", ATHENA_ENDPOINT, cut);
  Check(nested.error_type.empty() && !Contains(nested.Detail(), "nested-data"),
        "a cut document does not lend a nested type: " + nested.Detail());
  cut.body = "{ \"__type\" : \"ExpiredTokenException\", \"Message\":\"unfinished";
  CheckEq(FederationServiceErrorFrom("athena", "GetQueryResultStream", ATHENA_ENDPOINT, cut).error_type,
          "ExpiredTokenException", "a complete top-level string type survives a cut document with whitespace");
  cut.body = "{\"__type\":\"Simple\\\"Type\",\"Message\":\"unfinished";
  CheckEq(FederationServiceErrorFrom("athena", "GetQueryResultStream", ATHENA_ENDPOINT, cut).error_type, "Simple\"Type",
          "a cut document's type uses JSON string decoding");
  cut.body = "{\"__type\":{\"private\":\"nested-data\"},\"Message\":\"unfinished";
  Check(FederationServiceErrorFrom("athena", "GetQueryResultStream", ATHENA_ENDPOINT, cut).error_type.empty(),
        "a cut document cannot lend a non-string top-level type");
}

FED_TEST(ServiceErrorXmlReadsFieldsOutsideAnnotationsOnly) {
  for (const string& body :
       {string("<Error><!-- <Code>hidden-code</Code><Message>hidden-data</Message>"
               "<RequestId>hidden-id</RequestId><HostId>hidden-host</HostId><Endpoint>hidden-endpoint</Endpoint>"
               " --></Error>"),
        string("<Error><![CDATA[<Code>hidden-code</Code><Message>hidden-data</Message>]]></Error>"),
        string("<Error><?note <Message>hidden-data</Message> ?></Error>"),
        string("<Error><Details><Message>hidden-data</Message></Details></Error>"),
        string("<Error / ><Message>hidden-data</Message></Error>"),
        string("<Error note=unquoted><Message>hidden-data</Message></Error>"),
        string("<Error a='one'b='two'><Message>hidden-data</Message></Error>"),
        string("<Error note='<Message>hidden-data</Message>'><Code>X</Code></Error>")}) {
    const auto error = S3(503, body);
    Check(error.error_type.empty() && error.request_id.empty() && error.extended_request_id.empty() &&
              !Contains(error.Detail(), "hidden-") && Contains(error.message, "-byte"),
          "markup outside actual diagnostic fields is counted: " + error.Detail());
  }
  const auto actual = S3(403,
                         "<?xml version=\"1.0\"?><!-- <Error><Message>hidden-data</Message></Error> -->"
                         "<Error xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">"
                         "<!-- <Code>hidden-code</Code><Message>hidden-data</Message> -->"
                         "<Code>AccessDenied</Code><Message>Access<!-- hidden-data --> denied</Message>"
                         "<RequestId>request-1</RequestId></Error>");
  CheckEq(actual.Detail(), "AccessDenied: Access denied, request id request-1",
          "real flat fields survive comments and the XML declaration");
  CheckEq(S3(403, "<Error><Code>AccessDenied</Code><Message><![CDATA[a & b]]></Message></Error>").message, "a & b",
          "CDATA inside an actual message is text");
  const auto cut = S3(503, "<Error><Code>Unavailable</Code><!-- <Message>hidden-data</Message>");
  Check(cut.error_type.empty() && Contains(cut.message, "whose message could not be read") &&
            !Contains(cut.Detail(), "hidden-data"),
        "an unfinished comment cannot lend a message: " + cut.Detail());
  const auto duplicate = S3(503, "<Error><Code>Unavailable</Code><Message>first</Message><Message>unfinished");
  Check(duplicate.error_type.empty() && Contains(duplicate.message, "whose message could not be read"),
        "an incomplete duplicate message invalidates the earlier field: " + duplicate.Detail());
  CheckEq(S3(503, "<Error><Message>ordinary diagnostic</Message></Error> \n<!-- end --><?done?>").message,
          "ordinary diagnostic", "whitespace and annotations after a closed root remain valid");
  auto bounded = Answer(503, "<Error><Code>Unavailable</Code><Message>ordinary diagnostic</Message>");
  bounded.body_truncated = true;
  CheckEq(FederationServiceErrorFrom("s3", "GetObject", S3_ENDPOINT, bounded).message, "ordinary diagnostic",
          "a complete message survives an explicitly truncated response");
  bounded.body_truncated = false;
  const auto incomplete = FederationServiceErrorFrom("s3", "GetObject", S3_ENDPOINT, bounded);
  Check(incomplete.error_type.empty() && !Contains(incomplete.message, "ordinary diagnostic") &&
            Contains(incomplete.message, "whose message could not be read"),
        "a complete response must close the error root before its message is used");
}

FED_TEST(ServiceErrorNonDiagnosticDataIsTraceOnlyOnTheRequestPath) {
  const string fields =
      "<Error><Code>nested-data-code</Code><Message>nested-data-message</Message>"
      "<RequestId>nested-data-request</RequestId><HostId>nested-data-host</HostId>"
      "<Endpoint>nested-data-endpoint</Endpoint>";
  for (const string& body : {string("{\"Message\":{\"private\":\"nested-data\"}}"),
                             string("<Error><!-- <Message>nested-data</Message> --></Error>"), fields + "<Broken",
                             fields, fields + "   ", fields + "</Error>trailing", fields + "</Error><Error/>",
                             fields + "</Error><!-- unfinished", fields + "</Error><![CDATA[trailing]]>"}) {
    for (const bool header : {false, true}) {
      FedTestDB t;
      DebugLogging(t);
      t.http->SetHandler([&](const RecordedRequest&) {
        auto response = FakeResponse::Json(body, 503);
        if (header) {
          response.headers.emplace_back("x-amzn-requestid", "header-request");
          response.headers.emplace_back("x-amzn-errortype", "HeaderError");
        }
        return response;
      });
      const auto error = t.QueryError("ATTACH 'athena://us-east-1/primary' AS checked (TYPE athena)");
      Check(Contains(error, to_string(body.size()) + "-byte") && !Contains(error, "nested-data"),
            "the public request path omits every field from an unreadable body: " + error);
      const auto logs = t.Rows("SELECT message FROM duckdb_logs WHERE type = 'athena'");
      Check(!AnyContains(logs, "nested-data"), "retry diagnostics omit every unreadable-body field at DEBUG");
      if (header) {
        Check(Contains(error, "header-request") && Contains(error, "HeaderError") &&
                  AnyContains(logs, "header-request") && !AnyContains(logs, "HeaderError"),
              "the caller retains header diagnostics while logs retain only the request ID");
      }
      t.Query("SET logging_level = 'trace'");
      t.QueryError("ATTACH 'athena://us-east-1/primary' AS checked (TYPE athena)");
      Check(!AnyContains(TraceLogLines(t), "nested-data") &&
                AnyContains(TraceLogLines(t), to_string(body.size()) + "-byte"),
            "TRACE retains the body byte count without its content");
    }
  }
}

FED_TEST(ServiceErrorCompleteAndTruncatedXmlRetainDiagnosticFields) {
  const string fields =
      "<Error><Code>ServiceError</Code><Message>ordinary diagnostic</Message>"
      "<RequestId>body-request</RequestId><HostId>body-host</HostId><Endpoint>service-endpoint</Endpoint>";
  for (const bool truncated : {false, true}) {
    auto answer = Answer(503, fields + (truncated ? "" : "</Error>"));
    answer.body_truncated = truncated;
    const auto parsed = FederationServiceErrorFrom("s3", "GetObject", S3_ENDPOINT, answer);
    CheckEq(parsed.Detail(),
            "ServiceError: ordinary diagnostic, endpoint service-endpoint, request id body-request, extended request "
            "id body-host",
            "a valid document or explicit truncation retains complete fields");
  }
  for (const bool header : {false, true}) {
    FedTestDB t;
    DebugLogging(t);
    t.http->SetHandler([&](const RecordedRequest&) {
      auto response = FakeResponse::Json(fields + "</Error>", 503);
      if (header) {
        response.headers.emplace_back("x-amzn-requestid", "header-request");
      }
      return response;
    });
    const auto error = t.QueryError("ATTACH 'athena://us-east-1/primary' AS checked (TYPE athena)");
    const auto logs = t.Rows("SELECT message FROM duckdb_logs WHERE type = 'athena'");
    for (const auto* field : {"ServiceError", "ordinary diagnostic", "body-host", "service-endpoint",
                              header ? "header-request" : "body-request"}) {
      Check(Contains(error, field), "valid diagnostic field survives the public request path");
    }
    Check(AnyContains(logs, "returned HTTP status 503") && !AnyContains(logs, "ordinary diagnostic") &&
              !AnyContains(logs, "ServiceError") && !AnyContains(logs, "body-host") &&
              !AnyContains(logs, "service-endpoint") && !AnyContains(logs, "body-request"),
          "retry logs keep the status without parsed service-body diagnostics");
    Check(Contains(error, "body-request") != header, "the HTTP request ID takes precedence over the XML field");
  }
}
