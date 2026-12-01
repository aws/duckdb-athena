# Usage

See the [README](../README.md) for installation and a first query.

## Installed versions

List installed extensions from the AWS repository:

```sql
SELECT extension_name, extension_version
FROM duckdb_extensions()
WHERE installed_from = 'aws.amazon.com';
```

## Install troubleshooting

- Syntax error near `.` during repository registration, or an install URL containing `/v2.0.0/`:
  upgrade to DuckDB 2.0.1.
- Repository already exists: skip registration or use
  `CREATE OR REPLACE EXTENSION REPOSITORY aws.amazon.com;`.
- Missing or invalid signature when installing or loading a URL or file: register the repository
  by host name and install with `INSTALL athena FROM aws.amazon.com;`.
- Extension not found when loading: use `LOAD athena FROM aws.amazon.com;`.

## Credentials

A secret is optional. To use a named AWS profile, create one before `ATTACH`:

```sql
CREATE OR REPLACE SECRET aws_identity (
    TYPE aws, PROVIDER credential_chain, PROFILE 'analytics', REFRESH 'auto'
);
```

Add `Secret 'aws_identity'` to the attach options. `REFRESH 'auto'` supports credential refresh in long
sessions. Access keys belong in secrets, never in `ATTACH` options.

See the [DuckDB AWS extension](https://duckdb.org/docs/stable/core_extensions/aws) for other providers.

## Attach options

Pass these options in the `ATTACH` statement shown in the README:

| Option | Purpose |
|---|---|
| `Region` | AWS region; defaults to the region in the path or signing secret |
| `WorkGroup` | Athena workgroup; defaults to `athena_workgroup` (`primary`) |
| `Catalog` | Data catalog; defaults to `AwsDataCatalog` |
| `Database` or `Schema` | Default database for `<alias>.<table>` |
| `Secret` | Name of the DuckDB secret used to sign requests |
| `S3Tables` | Table buckets to include: `none`, `*`/`all`, or a list |
| `EncryptionOption` | Result encryption: `SSE_S3` or `SSE_KMS` |
| `KmsKey` | KMS key ID or ARN for `SSE_KMS` results |
| `READ_ONLY` | Refuse writes, including non-SELECT `athena_query` and `athena_execute` calls |

## Queries

Address tables as `<alias>.<database>.<table>`. Use `USE <alias>.<database>` to select a default
database. Eligible queries run on Athena; other queries read the required tables and run locally.

`athena_query` sends SQL directly to Athena. Supply values for `?` placeholders as additional arguments:

```sql
SELECT * FROM athena_query('ath', 'SHOW SCHEMAS');
SELECT * FROM athena_query('ath', 'SELECT * FROM my_database.my_table WHERE id = ?', 42);
```

You can join Athena tables with local data:

```sql
SELECT c.country, sum(f.units)
FROM read_parquet('forecast.parquet') f
JOIN ath.reference.customers c ON f.customer_id = c.customer_id
GROUP BY c.country;
```

Local joins can read entire Athena tables. `EXPLAIN` shows the plan but may run metadata queries.
`EXPLAIN` of `athena_query` executes its SQL to discover the result columns.

## Writes

Use catalog-qualified SQL such as `INSERT`, `CREATE TABLE ... AS`, or `DROP TABLE`, or send a
statement directly with `athena_execute`:

```sql
CALL athena_execute('ath', $$CREATE TABLE my_database.t (id BIGINT)
  WITH (type = 'ICEBERG', location = 's3://my-bucket/t/')$$);
```

- Catalog writes can read only Athena tables. Stage local data in S3 first.
- Writes run outside DuckDB transactions. `ROLLBACK` cannot undo them.
- `EXPLAIN` does not run a write; `EXPLAIN ANALYZE` does.
- `athena_execute` waits for completion and returns a `Count` row. Writes return `0` when the
  workgroup stores results in your S3 bucket, where update counts are unavailable.

## Metadata

Metadata refreshes per transaction by default. To clear cached metadata for all attached catalogs:

```sql
CALL athena_clear_cache();
```

Call this after changing tables through `athena_query`. `athena_execute` invalidates the cache
automatically. To change attachment options, detach and attach the catalog again.

## Common settings

| Setting | Default | Purpose |
|---|---|---|
| `athena_timeout_seconds` | `900` | Stop a query after this many seconds |
| `athena_result_fetcher` | `auto` | Select how query results are read |
| `athena_enable_remote_pushdown` | `true` | Run eligible statements on Athena |
| `athena_enable_filter_pushdown` | `true` | Send filters with individual table reads |
| `athena_metadata_cache_scope` | `transaction` | Use `connection` to keep metadata across transactions |

Set pushdown options before `ATTACH`. A timeout requests cancellation; a query that has already
finished keeps its final result.

Athena DuckDB workgroups bill DPU time. Their per-query bytes-scanned limit is not enforced;
use query timeouts and workgroup DPU limits to control usage.
