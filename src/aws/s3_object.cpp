// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#include "aws/s3_object.hpp"

#include <cstring>
#include <iterator>

#include "aws/athena_client.hpp"
#include "aws/credentials.hpp"
#include "aws/endpoint_validation.hpp"
#include "aws/sigv4.hpp"
#include "diagnostics/failure.hpp"
#include "diagnostics/log.hpp"
#include "duckdb/common/string_util.hpp"
#include "settings/settings.hpp"
#include "transport/http_stream.hpp"
#include "transport/service_error.hpp"

namespace duckdb {

namespace {

constexpr const char* S3_SCHEME = "s3://";
constexpr const char* S3_SERVICE = "s3";
constexpr int HTTP_PARTIAL_CONTENT = 206;
constexpr int HTTP_FORBIDDEN = 403;
constexpr int HTTP_RANGE_NOT_SATISFIABLE = 416;
constexpr const char* S3_ACCESS_DENIED_CODE = "AccessDenied";
constexpr const char* S3_INVALID_RANGE_CODE = "InvalidRange";
constexpr const char* S3_REQUEST_TIMEOUT_CODE = "RequestTimeout";
constexpr const char* S3_GET_OBJECT = "GetObject";
constexpr const char* S3_UNREADABLE = "cannot read the result object ";

string EndpointHost(const string& endpoint) {
  const auto scheme = endpoint.find("://");
  const auto host_start = scheme == string::npos ? 0 : scheme + 3;
  const auto host_end = endpoint.find_first_of("/:", host_start);
  return StringUtil::Lower(
      endpoint.substr(host_start, host_end == string::npos ? string::npos : host_end - host_start));
}

}

bool FederationParseS3Location(const string& location, FederationS3Location& parsed) {
  if (!StringUtil::StartsWith(location, S3_SCHEME)) {
    return false;
  }
  const auto rest = location.substr(strlen(S3_SCHEME));
  const auto slash = rest.find('/');
  if (slash == string::npos || slash == 0 || slash + 1 >= rest.size()) {
    return false;
  }
  parsed.bucket = rest.substr(0, slash);
  parsed.key = rest.substr(slash + 1);
  return true;
}

string FederationS3Endpoint(const FederationAthenaConfig& config, string& note) {
  const string suffix = StringUtil::StartsWith(config.region, "cn-") ? ".amazonaws.com.cn" : ".amazonaws.com";
  const auto host = EndpointHost(config.athena_endpoint);
  if (StringUtil::StartsWith(host, "athena-fips.")) {
    return "https://s3-fips." + config.region + suffix;
  }
  if (StringUtil::StartsWith(host, "vpce-")) {
    note = "the Athena endpoint " + config.athena_endpoint +
           " is a VPC endpoint, which names no S3 endpoint, so the object is read from the partition's S3 host";
  } else if (StringUtil::EndsWith(host, ".api.aws")) {
    note = "the Athena endpoint " + config.athena_endpoint +
           " is a dual-stack endpoint, so the object is read from the partition's IPv4 S3 host, the only S3 host this "
           "extension signs for";
  }
  return "https://s3." + config.region + suffix;
}

idx_t FederationAthenaFetchSize(ClientContext& context) {
  const auto rows = FederationUIntSetting(&context, FederationSettingName::FETCH_SIZE, 0);
  return rows == 0 ? FEDERATION_ATHENA_DEFAULT_FETCH_SIZE : rows;
}

FederationS3ObjectStream::FederationS3ObjectStream(ClientContext& context, const FederationAthenaConfig& config,
                                                   const FederationS3Location& location, idx_t block_bytes,
                                                   idx_t fetch_rows)
    : context_(context),
      config_(config),
      object_(S3_SCHEME + location.bucket + "/" + location.key),
      block_bytes_(block_bytes),
      fetch_rows_(fetch_rows) {
  string note;
  endpoint_ = FederationS3Endpoint(config, note);
  url_ = endpoint_ + "/" + FederationUriEncode(location.bucket, false) + "/" + FederationUriEncode(location.key, false);
  if (!note.empty()) {
    FEDERATION_LOG(context, FederationMessage(FederationOperation::RESULT, "object %s: %s"), object_, note);
  }
}

FederationHttpResult FederationS3ObjectStream::SignedGet(const string& range) {
  return FederationSendSigned(
             context_, *config_.credentials,
             [&](const FederationAwsCredentials& credentials) { return SignedGetOnce(credentials, range); })
      .answer;
}

FederationHttpResult FederationS3ObjectStream::SignedGetOnce(const FederationAwsCredentials& credentials,
                                                             const string& range) {
  if (!ca_cert_file_) {
    ca_cert_file_ = make_uniq<FederationCaCertFileSnapshot>(context_);
  }
  auto session = FederationRequireSignedSession(context_, endpoint_, url_, FederationAwsService::S3, config_.region,
                                                ca_cert_file_.get());
  FederationSignRequestInput to_sign;
  to_sign.method = "GET";
  to_sign.url = url_;
  to_sign.service = S3_SERVICE;
  to_sign.region = config_.region;
  to_sign.headers.emplace_back("Range", range);
  to_sign.headers.emplace_back("x-amz-content-sha256", FederationSha256Hex(*context_.db, to_sign.payload));
  source_ = credentials.source;
  return FederationHttpGet(
      &context_, url_,
      FederationSignedHeaders(*context_.db, FederationSignV4(*context_.db, credentials, to_sign).headers),
      FederationTransportRetries::NONE, std::move(session));
}

string FederationS3ObjectStream::Failure(const FederationHttpResult& answer,
                                         const FederationServiceError& error) const {
  if (!answer.HasAnswer()) {
    return ": " + error.Text();
  }
  const auto detail = error.Detail();
  return StringUtil::Format(": %s answered HTTP %d: %s", S3_GET_OBJECT, answer.status,
                            FederationFollowedBy(detail.empty() ? string("no diagnostic body") : detail, error.hint));
}

FederationRetryVerdict FederationS3ObjectStream::RangeVerdict(const FederationHttpResult& answer, int64_t total) const {
  auto verdict = FederationRetryClassification(answer);
  if (answer.HasAnswer() && answer.status / 100 == 2) {
    return verdict;
  }
  const auto error = FederationServiceErrorFrom(S3_SERVICE, S3_GET_OBJECT, endpoint_, answer, source_, config_.region,
                                                FederationLoggerFor(&context_));
  verdict.failure = Failure(answer, error);
  if (answer.status == HTTP_FORBIDDEN && offset_ == 0 && error.error_type == S3_ACCESS_DENIED_CODE) {
    FederationThrowIfInterrupted(&context_);
    throw FederationS3AccessDenied(
        FederationError<IOException>(FederationOperation::REQUEST, S3_UNREADABLE + object_ + verdict.failure),
        StringUtil::Format("S3 denied the result object %s: %s answered HTTP %d: %s", object_, S3_GET_OBJECT,
                           HTTP_FORBIDDEN, error.Detail()));
  }
  if (answer.status == HTTP_RANGE_NOT_SATISFIABLE && error.error_type == S3_INVALID_RANGE_CODE) {
    if (offset_ == 0 && total < 0) {
      verdict.failure.clear();
      return verdict;
    }
    verdict.failure = StringUtil::Format(
        ": the object has no byte %llu where %lld bytes were declared, so it was truncated or replaced while being "
        "read",
        static_cast<unsigned long long>(offset_), static_cast<long long>(total_ < 0 ? total : total_));
    verdict.retryable = false;
  }
  verdict.retryable = verdict.retryable || (answer.status == 400 && error.error_type == S3_REQUEST_TIMEOUT_CODE);
  return verdict;
}

FederationRetryVerdict FederationS3ObjectStream::ContentRangeVerdict(const FederationHttpResult& answer,
                                                                     int64_t& total) const {
  FederationRetryVerdict verdict;
  if (answer.status != HTTP_PARTIAL_CONTENT) {
    verdict.failure = StringUtil::Format(
        ": %s answered HTTP %d where %d was expected for the range from byte %llu, so the answer may be the whole "
        "object and is not taken for the block",
        S3_GET_OBJECT, answer.status, HTTP_PARTIAL_CONTENT, static_cast<unsigned long long>(offset_));
    return verdict;
  }
  int64_t start = -1;
  FederationParseContentRange(answer.content_range, start, total);
  if (total_ >= 0 && total >= 0 && total != total_) {
    verdict.failure = StringUtil::Format(
        ": the block at byte %llu declared a %lld-byte object where the first block declared %lld bytes, so it was "
        "truncated or replaced while being read",
        static_cast<unsigned long long>(offset_), static_cast<long long>(total), static_cast<long long>(total_));
  } else if (start != NumericCast<int64_t>(offset_) || total < 0) {
    verdict.failure =
        StringUtil::Format(": %s answered Content-Range '%s' where bytes from %llu of %s were asked", S3_GET_OBJECT,
                           FederationSanitizeField(answer.content_range), static_cast<unsigned long long>(offset_),
                           total_ < 0 ? string("an object of unknown size") : to_string(total_));
  }
  return verdict;
}

FederationRetryVerdict FederationS3ObjectStream::BlockVerdict(const FederationHttpResult& answer, idx_t asked,
                                                              int64_t& total) const {
  auto verdict = RangeVerdict(answer, total);
  if (!verdict.failure.empty() || answer.status == HTTP_RANGE_NOT_SATISFIABLE) {
    return verdict;
  }
  verdict = ContentRangeVerdict(answer, total);
  if (!verdict.failure.empty()) {
    return verdict;
  }
  const auto block = StringUtil::Format("the block at byte %llu", static_cast<unsigned long long>(offset_));
  const auto expected = MinValue<idx_t>(asked, NumericCast<idx_t>(total) - offset_);
  verdict.failure = FederationIncompleteBody(answer, block);
  verdict.retryable = !verdict.failure.empty();
  if (verdict.failure.empty() && answer.body.size() != expected) {
    verdict.failure = StringUtil::Format("%s delivered %llu bytes where %llu were asked of a %lld-byte object", block,
                                         static_cast<unsigned long long>(answer.body.size()),
                                         static_cast<unsigned long long>(expected), static_cast<long long>(total));
    verdict.retryable = answer.body.size() < expected;
  }
  if (!verdict.failure.empty()) {
    verdict.failure = ": " + verdict.failure;
  }
  return verdict;
}

void FederationS3ObjectStream::UpdateBlockSize() {
  if (fetch_rows_ == 0 || blocks_ == 0) {
    return;
  }
  const auto next = rows_in_block_ == 0 ? static_cast<double>(block_bytes_) * 2
                                        : static_cast<double>(block_bytes_) / rows_in_block_ * fetch_rows_;
  block_bytes_ = static_cast<idx_t>(
      MaxValue<double>(FEDERATION_S3_MIN_BLOCK_BYTES, MinValue<double>(next, FEDERATION_S3_MAX_BLOCK_BYTES)));
  rows_in_block_ = 0;
}

void FederationS3ObjectStream::FetchBlock() {
  UpdateBlockSize();
  const idx_t asked = total_ < 0 ? block_bytes_ : MinValue<idx_t>(block_bytes_, NumericCast<idx_t>(total_) - offset_);
  const auto range = StringUtil::Format("bytes=%llu-%llu", static_cast<unsigned long long>(offset_),
                                        static_cast<unsigned long long>(offset_ + asked - 1));
  setg(nullptr, nullptr, nullptr);
  string().swap(block_);
  int64_t total = -1;
  auto answer = FederationRetryRequest(
      context_, FederationTransientRetryPolicy(FEDERATION_S3_READ_ATTEMPTS), S3_UNREADABLE + object_, S3_GET_OBJECT,
      [&] { return SignedGet(range); },
      [&](const FederationHttpResult& candidate) { return BlockVerdict(candidate, asked, total); });
  blocks_++;
  if (answer.status == HTTP_RANGE_NOT_SATISFIABLE) {
    total_ = 0;
    return;
  }
  total_ = total;
  block_ = std::move(answer.body);
  offset_ += block_.size();
}

FederationS3ObjectStream::int_type FederationS3ObjectStream::underflow() {
  if (total_ >= 0 && offset_ >= NumericCast<idx_t>(total_)) {
    return traits_type::eof();
  }
  FetchBlock();
  if (block_.empty()) {
    return traits_type::eof();
  }
  setg(block_.data(), block_.data(), block_.data() + block_.size());
  return traits_type::to_int_type(*gptr());
}

string FederationS3GetObject(ClientContext& context, const FederationAthenaConfig& config,
                             const FederationS3Location& location) {
  FederationS3ObjectStream stream(context, config, location, FEDERATION_S3_METADATA_BLOCK_BYTES);
  return string(std::istreambuf_iterator<char>(&stream), std::istreambuf_iterator<char>());
}

}
