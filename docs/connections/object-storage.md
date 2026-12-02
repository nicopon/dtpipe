# Object storage: S3 and Azure Blob

[← Connections](README.md) · [Documentation](../README.md)

```bash
dtpipe -i s3://bucket/events/2026-08-*.parquet --s3-region eu-west-1 -o events.csv
dtpipe -i sales.csv -o azure://reports/sales.parquet \
       --azure-connection-string "${{keyring://azure-conn}}"
dtpipe -i sales.parquet \
       -o az://my-workspace/MyLakehouse.Lakehouse/Files/LandingZone/sales/part-0.parquet \
       --azure-endpoint https://onelake.blob.fabric.microsoft.com
dtpipe -i sales.parquet \
       -o abfss://my-workspace@onelake.dfs.fabric.microsoft.com/MyLakehouse.Lakehouse/Files/LandingZone/sales/part-0.parquet
```

| Provider | Schemes | Options |
|:---|:---|:---|
| S3-compatible (AWS, MinIO, R2…) | `s3://`, `s3a://` | `--s3-endpoint`, `--s3-region`, `--s3-access-key`, `--s3-secret-key`, `--s3-session-token`, `--s3-url-style` |
| Azure Blob | `azure://`, `az://`, `abfss://` | `--azure-connection-string`, `--azure-account-name`, `--azure-account-key`, `--azure-sas`, `--azure-endpoint` |

- **S3 and Azure read and write like a local file** of the same extension: its types, refusals
  and options are those of the local adapters. A CSV column is text unless `--auto-column-types`
  or `--column-types` says otherwise, Parquet refuses what the local Parquet writer refuses, and
  the locations of a glob must share column names and types (see
  [File globs](../../REFERENCE.md#file-globs)).
- **Reads fetch byte ranges**, with no temporary download, and **glob** across folders:
  `s3://bucket/dt=*/part-*.parquet`, `az://container/dt=*/part-*.parquet`.
- **Writes replace the object**, committed once when the pipeline completes: a failed or cancelled
  run leaves the existing object as it was. `--strategy` is refused.
- **`abfss://` locations** accept an ABFS path as shown in Fabric properties
  (`abfss://<filesystem>@<host>/<path>`) on both read and write and translate the `dfs` host label
  to `blob` automatically. Do not pass `--azure-endpoint` with `abfss://`.
- **The format comes from the extension**: `.parquet`, `.csv`, `.tsv`, `.json`, `.jsonl`,
  `.ndjson`. Anything else is refused. A location also accepts the CLI flags and YAML
  `provider-options` of its format, such as `--csv-separator`, `--column-types` or `--path`.

## Credentials

Leave the credential options unset to use managed identity or `AZURE_*` variables on Azure, and
the AWS credential chain on S3: environment, shared config, web identity, SSO or instance role.
On Azure, `--azure-endpoint` applies in all non-connection-string modes on both read and write,
including OneLake with managed identity. Otherwise take secrets from the credential store:

```bash
dtpipe -i s3://bucket/in.parquet \
  --s3-access-key "${{keyring://s3-key}}" --s3-secret-key "${{keyring://s3-secret}}" \
  -o out.csv
```

A read and a write in the same pipeline can use different credentials.

`https://` and `gs://` have no provider: read them through DuckDB, with
`--duck-init "INSTALL httpfs; LOAD httpfs"` and a `read_parquet(…)` query. See
[DuckDB](duckdb.md).

## Pitfalls

- A folder named like `dt=2026-01-01` in a glob does not become a `dt` column.
- A `.json` object is read as JSON Lines, one object per line; a file holding one array is not read.
- A failure during the commit itself can leave the outcome unknown: check the object.
- An S3 write killed outright leaves an unfinished upload, which is billed: add a lifecycle rule
  to the bucket that removes incomplete multipart uploads.
- One S3 object holds at most about 78 GiB: split a larger output.
- Without `--s3-region` or `AWS_REGION`, S3 requests go to `us-east-1`.

---

See also: [Secrets](../guides/secrets.md) ·
[REFERENCE.md](../../REFERENCE.md#object-storage-s3-azure)
