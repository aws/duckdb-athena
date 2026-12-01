# Athena DuckDB extension

Query Amazon Athena from DuckDB. Attach an Athena workgroup as a catalog, query its tables with SQL,
and join the results with local data.

## Requirements

- Stock DuckDB 2.0.1.
- An Athena workgroup using the DuckDB engine.
- AWS credentials with access to the workgroup, catalog, data, and query results.
  See [permissions](docs/security.md#permissions).

## Install

Run once per DuckDB installation:

```sql
CREATE EXTENSION REPOSITORY aws.amazon.com;
INSTALL athena FROM aws.amazon.com;
```

DuckDB discovers the signing keys and installs dependencies automatically.
To update installed extensions, run `UPDATE EXTENSIONS;`, then restart the process running DuckDB.

See the [Athena User Guide](https://docs.aws.amazon.com/athena/latest/ug/) for Athena setup.

## Quick start

Run this in each session, using your region, workgroup, database, and table:

```sql
LOAD athena FROM aws.amazon.com;

ATTACH 'arn:aws:athena' AS ath (
    Region 'us-west-2', WorkGroup 'my-workgroup'
);

SELECT * FROM ath.my_database.my_table LIMIT 10;
```

The `aws` extension loads on first use and uses your default AWS credentials.
For an optional secret with automatic refresh, run this before `ATTACH`:

```sql
CREATE OR REPLACE SECRET aws_identity (
    TYPE aws, PROVIDER credential_chain, REFRESH 'auto'
);
```

Add `Secret 'aws_identity'` to the attach options. See [credentials](docs/usage.md#credentials)
for named profiles.

## Documentation

- [Usage and configuration](docs/usage.md)
- [Security and permissions](docs/security.md)
- [Building and testing](docs/development.md)

## Help

Use GitHub issues for questions, bugs, and feature requests.
Report vulnerabilities through [SECURITY.md](SECURITY.md).

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). This project has adopted the
[Amazon Open Source Code of Conduct](CODE_OF_CONDUCT.md).

## License

Apache License 2.0; see [LICENSE](LICENSE). [NOTICE](NOTICE) and
[THIRD-PARTY-LICENSES](THIRD-PARTY-LICENSES) cover the third-party software the built extension contains.
