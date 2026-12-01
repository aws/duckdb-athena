// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <streambuf>

#include "aws/credentials.hpp"
#include "aws/sigv4.hpp"
#include "duckdb.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/main/client_context.hpp"
#include "settings/attach_options.hpp"
#include "transport/http_transport.hpp"

namespace duckdb {

struct FederationS3Location {
  string bucket;
  string key;
};

constexpr idx_t FEDERATION_S3_METADATA_BLOCK_BYTES = 64ULL * 1024 * 1024;
constexpr idx_t FEDERATION_S3_MIN_BLOCK_BYTES = 256ULL * 1024;
constexpr idx_t FEDERATION_S3_MAX_BLOCK_BYTES = 10ULL * 1024 * 1024;
constexpr idx_t FEDERATION_ATHENA_DEFAULT_FETCH_SIZE = 10000;
constexpr idx_t FEDERATION_ATHENA_MAX_FETCH_SIZE = 1000000;
constexpr idx_t FEDERATION_S3_READ_ATTEMPTS = 3;

bool FederationParseS3Location(const string& location, FederationS3Location& parsed);

idx_t FederationAthenaFetchSize(ClientContext& context);

string FederationS3Endpoint(const FederationAthenaConfig& config, string& note);

class FederationS3AccessDenied final : public IOException {
 public:
  FederationS3AccessDenied(IOException denial, string why) : IOException(std::move(denial)), why(std::move(why)) {}

  const string why;
};

struct FederationServiceError;

class FederationS3ObjectStream final : public std::streambuf {
 public:
  FederationS3ObjectStream(ClientContext& context, const FederationAthenaConfig& config,
                           const FederationS3Location& location, idx_t block_bytes, idx_t fetch_rows = 0);

  idx_t BytesRead() const { return offset_; }
  idx_t Blocks() const { return blocks_; }
  void RecordRow() { rows_in_block_++; }

 protected:
  int_type underflow() override;

 private:
  FederationHttpResult SignedGet(const string& range);
  FederationHttpResult SignedGetOnce(const FederationAwsCredentials& credentials, const string& range);
  string Failure(const FederationHttpResult& answer, const FederationServiceError& error) const;
  FederationRetryVerdict RangeVerdict(const FederationHttpResult& answer, int64_t total) const;
  FederationRetryVerdict ContentRangeVerdict(const FederationHttpResult& answer, int64_t& total) const;
  FederationRetryVerdict BlockVerdict(const FederationHttpResult& answer, idx_t asked, int64_t& total) const;
  void UpdateBlockSize();
  void FetchBlock();

  ClientContext& context_;
  const FederationAthenaConfig config_;
  const string object_;
  string endpoint_;
  string url_;
  string source_;
  unique_ptr<FederationCaCertFileSnapshot> ca_cert_file_;
  idx_t block_bytes_;
  const idx_t fetch_rows_;
  idx_t rows_in_block_ = 0;
  string block_;
  idx_t offset_ = 0;
  idx_t blocks_ = 0;
  int64_t total_ = -1;
};

string FederationS3GetObject(ClientContext& context, const FederationAthenaConfig& config,
                             const FederationS3Location& location);

}
