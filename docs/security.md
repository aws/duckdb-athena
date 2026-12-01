# Security and permissions

Report vulnerabilities through [SECURITY.md](../SECURITY.md).

## Permissions

Scope IAM access to the workgroup, catalogs, tables, result location, and encryption keys you use.

| Access | Required permissions |
|---|---|
| Run queries | `athena:GetWorkGroup`, `athena:StartQueryExecution`, `athena:GetQueryExecution`, `athena:StopQueryExecution` |
| Read results | `athena:GetQueryResults`; `athena:GetQueryResultStream` for managed results |
| Read catalog metadata | `athena:GetDatabase`, `athena:GetTableMetadata`, `athena:ListDatabases`, `athena:ListTableMetadata` |
| Read table data | Glue read permissions, S3 read permissions, and `kms:Decrypt` for encrypted data |
| Write table data | Additional Glue and S3 write permissions for the statements you run |

These permissions also apply to SQL submitted through `athena_query` and `athena_execute`.

### Scoped policy example

This example scopes Athena API permissions to one workgroup and one data catalog.
Replace the account ID, region, and resource names with your own. Glue metadata and table-data
access require additional permissions, described below.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "Workgroup",
      "Effect": "Allow",
      "Action": [
        "athena:GetWorkGroup",
        "athena:StartQueryExecution",
        "athena:GetQueryExecution",
        "athena:StopQueryExecution",
        "athena:GetQueryResults",
        "athena:GetQueryResultStream"
      ],
      "Resource": "arn:aws:athena:us-west-2:111122223333:workgroup/analytics"
    },
    {
      "Sid": "CatalogMetadata",
      "Effect": "Allow",
      "Action": [
        "athena:GetDatabase",
        "athena:GetTableMetadata",
        "athena:ListDatabases",
        "athena:ListTableMetadata"
      ],
      "Resource": "arn:aws:athena:us-west-2:111122223333:datacatalog/AwsDataCatalog"
    }
  ]
}
```

`athena:GetQueryResultStream` is needed for the DuckDB engine's managed result stream.
It is distinct from `athena:GetQueryResults`.
Remove it when using only S3 query results.

### S3 query results

For a workgroup that writes results to your S3 bucket, add these statements. Replace the bucket
and prefix with the workgroup's configured result location. Object access is limited to that
prefix; bucket-level checks and listing use the bucket ARN. Use a dedicated result bucket if
users must not list object names belonging to other workloads.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ResultObjects",
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:PutObject",
        "s3:AbortMultipartUpload",
        "s3:ListMultipartUploadParts"
      ],
      "Resource": "arn:aws:s3:::amzn-s3-demo-bucket/athena-results/*"
    },
    {
      "Sid": "ResultBucket",
      "Effect": "Allow",
      "Action": ["s3:GetBucketLocation", "s3:ListBucket"],
      "Resource": "arn:aws:s3:::amzn-s3-demo-bucket"
    }
  ]
}
```

The extension reads the result object and its metadata sidecar; Athena needs the write and
multipart-upload permissions to produce results. Managed query results do not need these S3
statements.

### Optional permissions

- **Catalog diagnostics:** `athena:ListDataCatalogs` is used only to suggest available catalogs
  after an eager catalog attachment fails. Normal queries do not require it. If needed, add a
  separate statement with `"Action": "athena:ListDataCatalogs"` and `"Resource": "*"`, because
  this action does not support resource-level permissions.
- **Prepared statements:** add `athena:GetPreparedStatement` to the workgroup statement only
  for `athena_query` calls that inspect an Athena `EXECUTE` statement. The Athena DuckDB engine
  does not currently execute Athena prepared statements. DuckDB's local `PREPARE` and `EXECUTE`
  do not require this permission.
- **Table reads:** grant `glue:GetDatabase`, `glue:GetDatabases`, `glue:GetTable`, `glue:GetTables`,
  `glue:GetPartition`, and `glue:GetPartitions` on the relevant Glue catalog, database, and
  table ARNs. Grant `s3:GetObject` on the table's data prefix and `s3:ListBucket` on its bucket.
  Add `kms:Decrypt` on the specific key for KMS-encrypted data.
- **Table writes:** add only the Glue and S3 write actions needed for the statements you run,
  scoped to the affected databases, tables, and data locations.
- **S3 Tables:** listing table buckets requires `glue:GetCatalogs` on
  `arn:aws:glue:us-west-2:111122223333:catalog` and
  `arn:aws:glue:us-west-2:111122223333:catalog/s3tablescatalog`.
  Queries also need the applicable S3 Tables permissions on the table bucket, Glue read
  permissions on its catalog/database/table resources, and Athena metadata permissions on
  `arn:aws:athena:us-west-2:111122223333:datacatalog/s3tablescatalog/<table-bucket>`.

For results encrypted with your KMS key, add this statement using your key ARN. Managed results
also require a key policy that allows Athena. Omit this statement when results do not use your
KMS key.

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "ResultKey",
      "Effect": "Allow",
      "Action": ["kms:Decrypt", "kms:GenerateDataKey"],
      "Resource": "arn:aws:kms:us-west-2:111122223333:key/1234abcd-12ab-34cd-56ef-1234567890ab"
    }
  ]
}
```

See the Athena guides for [Glue permissions](https://docs.aws.amazon.com/athena/latest/ug/fine-grained-access-to-glue-resources.html)
and [managed results](https://docs.aws.amazon.com/athena/latest/ug/managed-results.html).

Workgroup members with query-result permissions can read other results and SQL text in that
workgroup. Use separate workgroups for users who should not share that access.

## Data access

Athena runs SQL under the signing identity. The extension reads table data through Athena and
reads S3 result objects only from the workgroup's result location.

SQL that names S3 paths uses the identity's S3 permissions, not Glue table permissions.
Do not grant direct S3 access that bypasses your Lake Formation access model. Athena DuckDB does
not support Lake Formation registered tables unless hybrid access mode excludes that identity.

## TLS and credentials

Release builds use HTTPS and AWS Signature Version 4 for extension requests. They refuse redirects,
non-AWS endpoints, and disabled certificate verification. Proxy overrides must match the operator's
`http_proxy` or `HTTP_PROXY` environment variable.

Use `ca_cert_file` for a custom CA bundle. The installed HTTP/TLS backend controls support for
`CURL_CA_BUNDLE`, `SSL_CERT_FILE`, and `SSL_CERT_DIR`. Certificate-chain and hostname verification
remain required. Any CA trusted by the process is also trusted for AWS endpoints: a custom trust
anchor can therefore authorize certificates for those endpoints. Keep the CA configuration and
bundle contents stable during requests.

Credentials come from [DuckDB secrets](usage.md#credentials). Run only SQL and extensions that
the identity's owner trusts.

## Logging

Extension diagnostics record operations, execution IDs, status codes, counts, and resource
identifiers. They omit SQL statement text and service error bodies and messages, including at DEBUG and
TRACE. Identifiers and result paths can still reveal information about your resources. Restrict
access, use the lowest useful verbosity, and review logs before sharing. Service error details
remain available to the caller. Turning off extension logging does not disable DuckDB's own query
logging.

## Embedded hosts

- Use signed Release builds. Keep `allow_unsigned_extensions` off outside local development.
- After configuring secrets and loading extensions, set `lock_configuration = true`.
- Keep Athena endpoints and HTTP proxy/certificate settings out of `allowed_configs`.
- Control the process CA environment variables and bundle files before running untrusted SQL.
  `lock_configuration` protects SQL settings; it does not protect environment variables or files.
