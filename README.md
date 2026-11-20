# Athena DuckDB extension

`athena.duckdb_extension` attaches an Amazon Athena workgroup to a DuckDB 2.0 session as a catalog.
Athena is the AWS serverless SQL service over data in Amazon S3; the extension needs a workgroup on the
Athena DuckDB engine, which the User Guide's workgroups topic shows how to create. You write DuckDB SQL
over Athena tables: a statement that names only Athena tables runs on Athena and its result comes back
as an Arrow stream, or as a CSV result file read from the workgroup's result location; a statement
Athena cannot run reads the Athena tables it needs and runs locally. Writes addressed to the catalog (`INSERT`, `CREATE
TABLE ... AS`, `DROP TABLE` and the rest) are shipped to Athena as single statements and may read only
Athena tables, so stage local data in Amazon S3 first. The stock DuckDB 2.0 command line and client
libraries load it.

## Install

Register the AWS extension repository once per DuckDB installation, with the prefix and public keys
given in the [Amazon Athena User Guide](https://docs.aws.amazon.com/athena/latest/ug/) topic on
connecting with the DuckDB extension. DuckDB checks the download's signature against those keys, so no
unsigned mode is needed:

```sql
INSTALL httpfs; LOAD httpfs;
INSTALL aws; LOAD aws;
CREATE SECRET aws_identity (TYPE aws, PROVIDER credential_chain);
SET allow_extension_repositories = 'allowed';
CREATE EXTENSION REPOSITORY aws_analytics WITH PREFIX '<prefix>' USING PUBLIC KEYS '<active key>', '<standby key>';
INSTALL athena FROM aws_analytics;
```

Then, in every session (`FORCE INSTALL athena FROM aws_analytics` picks up a newer build later):

```sql
LOAD httpfs; LOAD aws;
LOAD athena FROM aws_analytics;
```

## Attach and query

```sql
CREATE OR REPLACE SECRET aws_identity (TYPE aws, PROVIDER credential_chain);
ATTACH 'athena://us-west-2/my-workgroup' AS ath (TYPE athena);
SELECT * FROM athena_query('ath', 'SHOW DATABASES');   -- SQL sent to Athena exactly as written
SELECT * FROM ath.my_database.my_table LIMIT 10;
-- the same SQL path, waited for, answering one Count row
CALL athena_execute('ath', $$CREATE TABLE my_database.t (id BIGINT)
  WITH (type = 'ICEBERG', location = 's3://my-bucket/t/')$$);
```

`athena_query` sends its text to Athena as written, and takes execution parameters after it:
`athena_query('ath', 'SELECT * FROM my_database.my_table WHERE id = ?', 42)` keeps the `?` in the text and
sends the value as an Athena execution parameter. A statement with a `?` or numbered `$1` marker and no value is
refused before anything is submitted, with the two ways out named in the message: pass each value as a further
argument, or, on an Athena DuckDB catalog, rewrite the statement as DuckDB SQL over `<alias>.<database>.<table>`
and PREPARE and EXECUTE it. A named `$name` marker is not bound from arguments and takes a rewrite to `?` or the
second way, and a PREPARE statement keeps its markers for the EXECUTE that binds them. Text DuckDB cannot parse is checked for a `?`
outside strings, comments and identifiers unless it starts with PREPARE or a quoted string in it ends in a
backslash-escaped quote; such text, and a `$1` marker in it, keep the service's own answer.

The path names the region and the workgroup (omit the workgroup for `primary`). Tables are addressed
as `<alias>.<database>.<table>`. The `Database` option on `ATTACH` selects the default database for
`<alias>.<table>`. After `USE <alias>.<database>`, both `<alias>.<table>` and a bare `<table>` resolve there,
and eligible queries over either form ship whole. Tables can be joined with
local data; the Athena side of such a statement
is read in full, and nothing stops a whole-table read of a very large table, so this join reads every
row of `customers`:

```sql
SELECT c.country, sum(f.units)
FROM read_parquet('forecast.parquet') f
JOIN ath.reference.customers c ON f.customer_id = c.customer_id
GROUP BY c.country;
```

Check such statements with `EXPLAIN`, which may itself run zero-row queries on Athena to learn the
columns of the tables involved, and runs an `athena_query` statement once in full to learn its columns.
Athena's per-query data usage control (`BytesScannedCutoffPerQuery`, the console's data
scanned limit) is accepted but not enforced on Athena DuckDB workgroups, which bill DPU time, so bound a
runaway statement by rate and duration instead: `max-dpu-count` in the workgroup's
`athena-execution-properties` configuration caps the DPUs it can use at once, the `athena_timeout_seconds`
setting (default 900) stops it from this side and fails the statement with `Athena query: execution <id>
was still <state> after <n> s and has been stopped`, unless the execution ended before the stop took effect, in
which case it keeps its final state, and Athena itself stops a DuckDB query after 7 hours.
A CloudWatch alarm on the metrics the workgroup publishes (`PublishCloudWatchMetricsEnabled`) can notify
you or disable the workgroup, but cancels nothing.

`SET athena_enable_remote_pushdown = false` before `ATTACH` makes that catalog read each Athena table on its own
and run its queries locally; a write or DDL statement still runs on Athena unless it contains a query, other than a
view body, that is not a `VALUES` list or a `SELECT` without `FROM`.
`SET athena_enable_filter_pushdown = false` sends per-table reads without their `WHERE` conjuncts.

The catalog lists its databases at `ATTACH` and reads a database's tables and column types when a statement
first names them. It reads the database listing again after a DDL statement written in DuckDB SQL against the
catalog, on the next statement when that DDL failed or was stopped (a DDL passed through `athena_query` does
not), and when a statement names a database the listing lacks.
A `CREATE TABLE` that declares TIME, UUID or TIMESTAMPTZ, including inside nested columns, or a CTAS, written against
the catalog also asks the engine for the column types of the Iceberg table it creates when Glue's column types contain
a string or timestamp. Glue carries an Iceberg TIME or UUID as a string and a TIMESTAMPTZ as a plain timestamp. That
costs the statement one zero-row query on either default result route; a Hive table, or an explicit `CREATE TABLE`
declaring none of those types, costs no query. Forcing `GetQueryResults` when Glue already declares a nested column on a managed-results table
prevents that type query; the DDL still succeeds with Glue types, and resetting the fetcher permits discovery at the next bind. An `ALTER TABLE` written against the catalog does the same for an Iceberg table the catalog
has already typed, if its schema is loaded and a column still awaits its type after the change, such as a new
TIME column or a renamed string column. If another connection relists the catalog during the type query, the
new listing's entry is probed again when needed. A `CREATE TABLE IF NOT EXISTS` with explicit column types keeps
the listing's known types without another query when those declarations agree. Conditional CTAS reads the
table's actual types because its SELECT may describe a different table than the cached entry. The types the
catalog learns from the engine, at a bind or
after such a DDL, survive the listing reads the catalog does on its own, after a DDL written against the catalog or
for a statement naming a database the listing lacks, as long as each column's Glue declaration is unchanged.
An `ALTER TABLE` discards the cached type of the column it changes, including both the source and destination
names of a column rename, even when Glue's declaration stays the same or the table's schema has not been loaded since the previous DDL;
`CALL athena_clear_cache();`, the listing read after an `athena_execute` statement, and the one after a catalog DDL
that failed or was stopped, drop them; the next statement that binds the table reads them again.
`athena_execute` waits for its statement and answers one `Count` row: the rows a write changed or wrote, as the
engine reports them, and 0 for any other statement. A workgroup whose results go to a customer S3 location publishes
no count, so every write answers 0 there. A read the selected engine recognizes runs to completion, but its result
is never read; a statement DuckDB does not parse as a plain write, a RETURNING clause or an EXECUTE for example,
answers the service's update count and never reads its result rows as counts. The call fails with Athena's own
reason when the statement fails, and a statement that ended before the stop at `athena_timeout_seconds` took effect
is reported by its final state. Once Athena has accepted a statement that engine version 3 and Athena DuckDB do not
both read as nothing but SELECTs, that catalog lists again on its next statement, so a table it created or dropped
shows there; a statement that failed, was cancelled, was stopped at the timeout or lost its completion status clears
too, since it may already have changed the catalog. A lost or unreadable submission response also clears the listing,
even without an execution ID; a local refusal or explicit service rejection leaves it intact.
Like `athena_query`, it runs outside DuckDB's transaction, so a
ROLLBACK undoes nothing it ran, and a statement that writes needs the Glue and S3 permissions the Permissions
section describes for writes.
After a table or column changes behind the catalog, or to list a database created since `ATTACH`,
`CALL athena_clear_cache();` (which returns no rows) makes every attached Athena catalog list its databases again
on its next statement, read a database's tables again when a statement next names them, and describe a pushed
query's result again the first time it runs. The call does not re-read the workgroup: a workgroup moved to another
engine since `ATTACH` is noticed when the next statement runs there, and `ATTACH` options such as `Database` are
read at `ATTACH` only.

`ATTACH` options such as `Catalog`, `Database`, `S3Tables`, `Secret`, `EncryptionOption`, `KmsKey` and
`READ_ONLY`, and the `athena_*` settings, are documented in the same User Guide topic and summarized
below.

## Settings and ATTACH options

### `athena_*` settings

| Setting | Default | What it does |
|---|---|---|
| `athena_endpoint` | region default | Athena endpoint to sign for (e.g. FIPS or VPC) |
| `athena_glue_endpoint` | region default | Glue endpoint used to list S3 Tables catalogs |
| `athena_workgroup` | `primary` | workgroup for catalogs whose ATTACH names none |
| `athena_poll_ms` | `200` | milliseconds between query-status polls |
| `athena_timeout_seconds` | `900` | seconds before a running statement is stopped |
| `athena_engine_version` | catalog's engine | engine named on each submission |
| `athena_fetch_size` | `0` (10000) | target rows per ranged S3 result fetch |
| `athena_result_fetcher` | `auto` | how a statement's result is read |
| `athena_enable_remote_pushdown` | `true` | ship eligible statements to Athena |
| `athena_enable_filter_pushdown` | `true` | send `WHERE` conjuncts with per-table reads |
| `athena_max_fragment_bytes` | 64 GiB | per-fragment wire-byte backstop; `0` disables |
| `athena_stream_stall_seconds` | `300` | seconds a fragment may receive nothing before abort |
| `athena_decode_threads` | `4` | threads decoding a fragment's Arrow IPC batches |
| `athena_stream_buffer_bytes` | 8 MiB | bytes one stream's decode pipeline may hold |
| `athena_schema_cache_entries` | `100` | fragment schemas a connection caches across statements |

### `ATTACH` options

| Option | Default | What it sets |
|---|---|---|
| `Region` | from path | AWS region; must match the `athena://` path |
| `WorkGroup` | path, else `athena_workgroup` | Athena workgroup the catalog submits to |
| `Catalog` | `AwsDataCatalog` | Glue data catalog the catalog reads |
| `Database` (or `Schema`) | none | default database for `<alias>.<table>` |
| `S3Tables` | `none` | table buckets to surface: `none`, `*`/`all`, or a list |
| `Secret` | auto-selected | DuckDB secret that signs requests |
| `EngineVersion` | catalog's engine | Athena engine; only `Athena DuckDB` is supported |
| `EncryptionOption` | workgroup default | result encryption: `SSE_S3` or `SSE_KMS` |
| `KmsKey` | none | KMS key id or ARN for `SSE_KMS` results |
| `READ_ONLY` | off | refuse non-SELECT `athena_query`/`athena_execute` |

## Credentials

Every request to Athena, Glue and S3 is signed with a DuckDB secret of TYPE `aws` (or `s3`) that
carries `KEY_ID` and `SECRET`, and `SESSION_TOKEN` for temporary keys. DuckDB secrets are the only
credential source: the extension resolves no profile, role or SSO session itself, and keys never go on
the `ATTACH` statement. The `aws` extension's `credential_chain` provider fills such a secret from the
environment, a named profile (`PROFILE 'name'`), SSO (`CHAIN 'sso'`), an assumed role or instance
metadata; the secret is a snapshot of what the chain found, and `REFRESH 'auto'` lets the catalog
recreate it when the service refuses its keys. `LOAD aws` alone is not enough: the default secrets it
registers carry no keys. See DuckDB's
[secrets manager](https://duckdb.org/docs/stable/configuration/secrets_manager) and
[aws extension](https://duckdb.org/docs/stable/core_extensions/aws) pages. An Athena catalog needs
`enable_external_access` on (the default), set before the database starts.

```sql
-- The environment, a named profile, SSO, a role or instance metadata: the aws extension fills the secret
LOAD aws;
CREATE SECRET aws_identity (TYPE aws, PROVIDER credential_chain, REFRESH 'auto');
```

```sql
-- Static keys or a temporary session, named on the ATTACH; a long-term key has no SESSION_TOKEN
CREATE SECRET aws_identity (TYPE aws, KEY_ID '...', SECRET '...', SESSION_TOKEN '...');
ATTACH 'athena://us-west-2/analytics' AS ath (TYPE athena, Secret 'aws_identity');
```

`Secret 'name'` names the secret at `ATTACH`. Without it the catalog signs with this connection's own
`aws` secret (`CREATE SECRET ... IN connection`), else with the one `aws` secret every connection can
see, else with an `s3` secret; two candidates that rank the same are refused until `Secret` names one.
The keys are read again for every request, so rotated keys are picked up. A key on the statement is
refused (the option is named as DuckDB hands it over, in lower case):

```sql
ATTACH 'athena://us-west-2/analytics' AS ath (TYPE athena, AccessKeyId 'AKIAIOSFODNN7EXAMPLE');
```

```text
Athena ATTACH: option accesskeyid is not accepted because keys never go on the statement, where they
would land in notebooks and logs. Run CREATE SECRET name (TYPE aws, KEY_ID '...', SECRET '...',
SESSION_TOKEN '...') and attach with Secret 'name'.
```

A catalog attached without `Secret` that starts signing with another access key writes one WARNING to
`duckdb_logs` (visible with `SET enable_logging = true`, log type `athena`):

```text
Athena secret: this catalog first signed with DuckDB secret 'aws_identity' in memory storage, and
DuckDB secret 'own' in connection storage of connection 2 now signs with a different access key id.
Name the signer in the Secret option of ATTACH OR REPLACE if that is not deliberate.
```

## Security

[SECURITY.md](SECURITY.md) says how to report a vulnerability.

Every request the extension sends is signed with AWS Signature Version 4 and goes over HTTPS, with
server certificate verification on and redirects not followed, to an AWS endpoint of the catalog's
region: Athena; Glue, only to list S3 Tables catalogs; and S3, only to read a query's result object and
its `.metadata` sidecar from the workgroup's own result location (a client-named output location is
refused). An endpoint setting that names anything but an https AWS service host, certificate
verification turned off (by the httpfs client's setting or a matching `http` secret's `VERIFY_SSL false`),
a client-set CA bundle (the `ca_cert_file` setting or a non-empty `CURL_CA_BUNDLE`, `SSL_CERT_FILE` or
`SSL_CERT_DIR` variable), and a proxy set from SQL, a secret or the hosting application that matches
neither of the operator's `http_proxy` and `HTTP_PROXY` environment variables are refused before
anything is signed.

Table data is read only through Athena statements run under the signing identity, so Athena's own
permissions apply; the extension never reads a table's S3 files. That holds for `athena_query`, which
sends your SQL to Athena as written, as much as for the statements the catalog builds: Athena runs each
one with the signing identity's own permissions, its Glue permissions for catalog tables and its S3
permissions for the result location and for the files the SQL names by S3 path, so neither reaches or
changes data that identity could not in Athena itself. A read or write by path (DuckDB's `read_parquet`
or `COPY TO`) is limited only by those S3 permissions, not by any table permission nor by an
`aws:CalledVia` condition, since it is a request made through Athena. Statements on tables whose S3
location is registered with AWS Lake Formation fail on the Athena DuckDB engine today (unless hybrid
access mode leaves that identity outside Lake Formation), so Lake Formation permissions neither widen nor
narrow this; for the same reason, do not give that identity direct S3 access to a location registered
with Lake Formation. A catalog attached `READ_ONLY` refuses `athena_query` and `athena_execute`
statements that are not plain SELECTs. The `athena_endpoint` and `athena_glue_endpoint`
settings only choose which Athena and Glue endpoints of the region are signed for, a FIPS or VPC endpoint
for example; result objects are read from the region's S3 endpoint (the FIPS one for a FIPS Athena
endpoint, the public one even for a VPC Athena endpoint), and every request still carries that identity's
own signature, so the settings widen nothing.

Credentials come only from DuckDB secrets, as the Credentials section describes. The request trace, the
SQL text sent to Athena and the text of statements the catalog declines to send, literals included, are
DEBUG entries of the `athena` log type (`CALL enable_logging('athena', level := 'debug')` turns them
on); the trace redacts the `Authorization`, `Proxy-Authorization`, `X-Amz-Security-Token` and `Cookie`
headers and the URL's query string, the separate `athena.transport` type carries only numeric transport
statistics, and a file log storage writes those entries, SQL text included, to disk.
Every execution whose status Athena reports as FAILED or CANCELLED also writes one
WARNING entry naming the execution id, the state and Athena's reason with its error fields, the text a
statement that fails on it throws. A table on the S3 file route that awaits engine types runs a
`WHERE 1 = 0` type query at bind, and a `CREATE TABLE`, CTAS or `ALTER TABLE` of such an Iceberg table written
against the catalog attempts its route's type query right after the DDL when the route supports the table's columns; when that query fails the
statement survives it with the Glue types and the entry is written all the same, while a statement the
extension stops itself, on a timeout or an interrupt, writes none. The entry passes the engine's default level, info, so `SET enable_logging = true`
keeps failures without the trace in an embedded host; the stock CLI, which logs at the warning level to
the console by default, shows it before the error, or before the result of a statement that survived its
type query. Athena's reason can name identifiers, data values and S3 objects. When Athena, Glue or S3 answers a
request with an error status, its error body becomes the statement's error text, after control
characters are replaced and the body is capped at a fixed length. With
`SET warnings_as_errors = true` the engine stores no entry and the statement keeps its own error, and a
statement whose type query's entry the engine promoted raises that query's error instead of surviving it with
the Glue types.

### Permissions

The extension itself calls Athena, Glue and S3 as the first paragraph says, and Athena runs each
statement under the same identity, so that identity also needs what Athena needs for the statement:
reading Glue Data Catalog tables takes `glue:GetDatabase`, `glue:GetDatabases`, `glue:GetTable`,
`glue:GetTables`, `glue:GetPartition` and `glue:GetPartitions` on the catalog, database and table ARNs
plus `s3:GetObject` and `s3:ListBucket` on the data locations, and writes take the Glue and S3 write
actions the Athena User Guide's
[identity and access management](https://docs.aws.amazon.com/athena/latest/ug/security-iam-athena.html)
topics list for `CREATE TABLE`, `INSERT` and `DROP TABLE`. Everyone allowed the Athena actions below on
a workgroup can read every query result in it, so give each group of users its own workgroup. This
policy allows the extension's calls and Athena's result writes for one workgroup, one data catalog and
one result location; add the statements for your tables, and replace the account id, region and names:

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
        "athena:GetQueryResultStream",
        "athena:GetPreparedStatement"
      ],
      "Resource": "arn:aws:athena:us-west-2:111122223333:workgroup/analytics"
    },
    {
      "Sid": "CatalogMetadata",
      "Effect": "Allow",
      "Action": ["athena:ListDatabases", "athena:ListTableMetadata"],
      "Resource": "arn:aws:athena:us-west-2:111122223333:datacatalog/AwsDataCatalog"
    },
    {
      "Sid": "CatalogList",
      "Effect": "Allow",
      "Action": "athena:ListDataCatalogs",
      "Resource": "*"
    },
    {
      "Sid": "S3TablesCatalogs",
      "Effect": "Allow",
      "Action": "glue:GetCatalogs",
      "Resource": [
        "arn:aws:glue:us-west-2:111122223333:catalog",
        "arn:aws:glue:us-west-2:111122223333:catalog/s3tablescatalog"
      ]
    },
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
    },
    {
      "Sid": "ResultKey",
      "Effect": "Allow",
      "Action": ["kms:Decrypt", "kms:GenerateDataKey"],
      "Resource": "arn:aws:kms:us-west-2:111122223333:key/1234abcd-12ab-34cd-56ef-1234567890ab"
    }
  ]
}
```

- `athena:ListDataCatalogs`, used only to name the catalogs Athena has when a catalog cannot be read
  at `ATTACH`, takes no resource, so its statement stays on `*` and can be left out; every other
  action is scoped. `athena:GetPreparedStatement` serves only an `athena_query` `EXECUTE` of a
  prepared statement, which the Athena DuckDB engine does not run today, so it can be left out too.
  `athena:GetQueryResultStream` is the Arrow result stream of a workgroup with managed query results,
  a separate action from `athena:GetQueryResults` and not the older `athena:GetQueryResultsStream`,
  which this engine does not serve and the extension never sends. Federated (Lambda) catalogs are not
  supported by the engine, so no Lambda permission applies.
- The Glue statement lists the table buckets under `s3tablescatalog` when `S3Tables` is `*` or `all`;
  with a named list it only improves the refusal of a bucket that does not exist. Querying a table in a
  table bucket also needs the `s3tables` read actions on the bucket, the Glue read actions on the
  `s3tablescatalog/<bucket>` catalog, database and table ARNs, and
  `datacatalog/s3tablescatalog/<bucket>` in the catalog statement, as the Athena User Guide's S3 Tables
  topic lists.
- The S3 statements matter only when the workgroup writes results to your bucket: `s3:GetObject` lets the
  result object and its `.metadata` sidecar be read, the rest is what Athena needs to write there, so
  keep them to the workgroup's prefix. A workgroup with managed query results needs none of them.
- The KMS statement is needed when results are encrypted with your KMS key, on your bucket (`SSE_KMS`) or
  as managed query results: the identity must be allowed to use the key, and for managed results the key
  policy must also allow Athena, as the
  [managed query results](https://docs.aws.amazon.com/athena/latest/ug/managed-results.html) topic shows.
  `EncryptionOption 'CSE_KMS'` is refused at `ATTACH`, and the extension decrypts nothing itself.

Builds without `NDEBUG` register a test-only endpoint escape that Release builds neither register nor
honor, so use a Release build for anything but tests. Two network activities the extension triggers are
DuckDB's own and outside these checks: downloading `httpfs` from DuckDB's extension repository when
autoinstall is on, and the `aws` extension's `credential_chain` refresh.

Keep DuckDB's `allow_unsigned_extensions` setting off (the default); turn it on only to load a build that
did not come from the signed repository, such as a local test build, as the Build from source section
says.

### Host requirements

The extension signs every statement in a session with that session's AWS identity, so the host decides
whose data a session can reach.

- Run only SQL and extensions the identity's owner trusts.
- After creating the session's secrets and loading its extensions, set `lock_configuration = true`, and
  keep the settings the checks above rely on — the `athena_endpoint` and `athena_glue_endpoint` settings
  and httpfs's proxy and certificate settings — out of any `allowed_configs` allowlist, so they cannot be
  relaxed from SQL afterwards.
- Leave `allow_unsigned_extensions` off in production.
- An application that hosts DuckDB sessions for its users should apply this lock itself, before any
  user SQL runs.

## Build from source

The extension is C++17 and needs CMake 3.15 or newer, GCC 12.4 or newer on Linux (Apple Clang on
macOS, MSVC on Windows) and a built DuckDB v2.0.0 source tree; Apache Arrow nanoarrow 0.9.0 is vendored
under `src/third_party/nanoarrow`, and there is no AWS SDK, the Signature Version 4 signer is
`src/aws/sigv4.cpp`. On Linux and macOS, build DuckDB v2.0.0 as a shared library first; the extension
resolves DuckDB's symbols from the host process at load time:

```bash
git clone --branch v2.0.0 --depth 1 https://github.com/duckdb/duckdb.git
cmake -S duckdb -B duckdb/build/shared -DCMAKE_BUILD_TYPE=Release -DBUILD_SHARED_LIBS=ON \
    -DBUILD_UNITTESTS=OFF
cmake --build duckdb/build/shared --parallel
cmake --build duckdb/build/shared --target duckdb_platform
```

`DUCKDB_SOURCE_DIR` is that checkout (`DUCKDB_BUILD_DIR` defaults to its `build/shared`) and
`DUCKDB_VERSION` the tag the engine's extension loader expects; `-DNANOARROW_SOURCE_DIR=<tree>` builds
another [nanoarrow](https://github.com/apache/arrow-nanoarrow) source tree in place of the vendored copy:

```bash
cmake -S . -B build-ext -DCMAKE_BUILD_TYPE=Release -DDUCKDB_SOURCE_DIR=$PWD/duckdb \
    -DDUCKDB_VERSION=v2.0.0 -DBUILD_TESTING=OFF
cmake --build build-ext --parallel
```

`build-ext/athena.duckdb_extension` carries DuckDB's metadata footer but no signature, so load it in a
database opened with `allow_unsigned_extensions` on (`duckdb/build/shared/duckdb -unsigned`) with
`LOAD '/path/to/build-ext/athena.duckdb_extension';`. Keep that setting for such tests only: a database
opened with it on skips the signature check for every extension it installs or loads, not only this one,
and it can only be turned on when the database opens. The tree is formatted with clang-format 15; a git
checkout build formats it in place when that version is on `PATH`, and `-DFEDERATION_FORMAT=CHECK` fails
on any difference instead.

## Tests

Configure with `-DBUILD_TESTING=ON` (CMake's default), build, then run `ctest --output-on-failure` in
`build-ext`. The test executables (one per area under `test/unit/`, three under `athena/test/`, and the
two security suites below) answer every signed request from a scripted HTTP client and need neither AWS
credentials nor network access. `-DCMAKE_BUILD_TYPE=Debug -DFEDERATION_COVERAGE=ON` (GCC, CMake 3.17 or
newer) adds a `coverage` target that fails below 90 percent line coverage of `src/`;
`-DFEDERATION_SANITIZE=ON` (Clang) adds sanitizers and the `test/fuzz/` harnesses (label `federation_fuzz`).

`test/security/run_tests.sh` compiles the security tests (the signed-transport allowlist, the cached
result schema check, the result-location refusal and the log redaction) with a plain C++17 compiler
(`CXX`, default `g++`) against the sources the extension links, needs no DuckDB tree, exits non-zero on
any failure, and ends with `test/integration/security/check_canaries.sh`, which parse-checks the live
canaries offline. Under CTest the same tests are `fed_security_tests` and `fed_log_redaction_tests`.

The live canaries under `test/integration/security/` are DuckDB
[sqllogictest](https://duckdb.org/docs/stable/dev/sqllogictest/intro) files that drive the loaded
extension against a real Athena workgroup, so no automated build runs them. They need DuckDB's
`unittest` runner (`test/unittest` in a DuckDB build configured with `-DBUILD_UNITTESTS=ON`), the
`athena`, `httpfs` and `aws` extensions in a local extension repository laid out as
`<repo>/v2.0.0/<platform>/<name>.duckdb_extension`, and AWS credentials the `aws` extension's
`credential_chain` provider can find; `--keep-home` keeps your home directory visible to it,
`--autoloading all` lets the runner install `athena` from the repository, `--require` turns a missing
extension into a failure, and the filter's wildcard must come last. Prefer a workgroup without
Athena-managed query results, so the result-location canary exercises its own refusal:

```bash
LOCAL_EXTENSION_REPO=<repo> ATHENA_IT=1 ATHENA_TEST_REGION=us-west-2 ATHENA_TEST_WORKGROUP=<workgroup> \
    unittest --test-dir . --keep-home --autoloading all --require athena --require httpfs --require aws \
    'test/integration/security/*'
```

The CA-variable refusal has no sqllogictest form: in a separate process export a non-empty
`SSL_CERT_FILE`, expect the refusal that names it, then unset it and expect the attach to recover.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). This project has adopted the
[Amazon Open Source Code of Conduct](CODE_OF_CONDUCT.md).

## License

Apache License 2.0; see [LICENSE](LICENSE). [NOTICE](NOTICE) and
[THIRD-PARTY-LICENSES](THIRD-PARTY-LICENSES) cover the third-party software the built extension contains.
