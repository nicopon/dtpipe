# Apache Iceberg

[← Connections](README.md) · [Documentation](../README.md)

`iceberg:` reads and writes a table of an Iceberg catalog. The address is the table's name, and
`--iceberg-catalog` says where the catalog is:

```bash
dtpipe -i sales.parquet -o iceberg:shop.sales --iceberg-catalog ./lake     # creates it, then appends
dtpipe -i iceberg:shop.sales --iceberg-catalog ./lake -o sales.csv         # reads its current rows
dtpipe -i sales.parquet -o iceberg:shop.sales --iceberg-catalog ./lake --strategy Truncate
dtpipe -i sales.parquet -o iceberg:shop.sales --iceberg-catalog ./lake --strategy Upsert --key id
```

The last part of the name is the table, what comes before it is the namespace. The first run
creates both, with the source's columns. The prefix is always needed.

Iceberg support is **experimental**: its options and its behaviour may change between releases.

## Which catalog

| `--iceberg-catalog` | The table is |
|:---|:---|
| A directory, `./lake` | In `./lake/<namespace>/<table>`, the layout of a Hadoop catalog |
| `http://…` or `https://…` | Wherever the REST catalog of that address keeps it, in S3 or a compatible store, or in Azure Data Lake Storage |

A directory needs no server. Another engine reads the table by its path:

```bash
dtpipe -i duck::memory: --duck-init "INSTALL iceberg; LOAD iceberg" \
  --query "SELECT * FROM iceberg_scan('./lake/shop/sales')" -o sales.csv
```

## A REST catalog

```bash
dtpipe -i sales.parquet -o iceberg:shop.sales \
  --iceberg-catalog https://catalog.example.com/iceberg \
  --iceberg-warehouse lakehouse \
  --iceberg-credential "${{keyring://iceberg-client}}"
```

`--iceberg-credential` is an OAuth2 client, `<id>:<secret>`. The catalog exchanges it for a token,
or another server does when `--iceberg-oauth-uri` names it: the secret then goes to that server
only, whatever the catalog's configuration says. `--iceberg-token` gives a token directly. A catalog
that serves one warehouse needs no `--iceberg-warehouse`.

The catalog gives the table's location, and dtpipe reads and writes the files itself: in S3 or a
compatible store (`s3://`), or in [Azure Data Lake Storage](#a-table-in-azure) (`abfss://`). The
keys of the store come from the first of these that gives any:

1. **The options**: `--s3-access-key` and `--s3-secret-key`, as for `s3://`, or the `--azure-*`
   ones, as for `azure:`.
2. **The catalog**, when it hands out temporary keys: S3 keys, or a SAS for Azure. The command above
   needs no other option. dtpipe asks for new keys before the first ones end, so a run may last
   longer than they do.
3. **The credential chain** of AWS or of Azure: see [Credentials](object-storage.md#credentials).

A catalog that hands out keys also says how its store is reached. When the address it gives for an
S3 store is not the one your machine uses, `--s3-endpoint` replaces it and the keys stay the
catalog's.

A catalog may refuse to hand out keys to a client that lacks the right to the data: grant it the
right, or give the store's own keys. In a job, those go in the `s3` block:

```yaml
sales:
  input: sales.parquet
  output: iceberg:shop.sales
  provider-options:
    iceberg:
      catalog: http://catalog:8181
      warehouse: s3://lakehouse
      credential: ${{keyring://iceberg-client}}
      strategy: Upsert
      key: id
    s3:
      endpoint: http://store:8333
      access-key: ${{keyring://store-key}}
      secret-key: ${{keyring://store-secret}}
```

## A table in Azure

> **Writing to Azure is not validated.** It is tested on the Azurite emulator only, and no engine
> has read back a table dtpipe wrote to a real storage account. Check yours before you rely on it.

A location `abfss://<container>@<account>.dfs.core.windows.net/…` needs no option when the catalog
hands out a SAS for it. When it hands out none, or to use your own key, give the `--azure-*`
options, as for `azure:`: a connection string, a SAS token, or an account name and its key. With
neither, the default Azure credential chain signs for the account the location names.

```bash
dtpipe -i sales.parquet -o iceberg:shop.sales \
  --iceberg-catalog https://catalog.example.com/iceberg --iceberg-credential '${{keyring://iceberg-client}}' \
  --azure-account-name lake --azure-account-key '${{keyring://lake-key}}'
```

The location already says the endpoint, so `--azure-endpoint` is refused. A connection string says
its own, and one for another account than the location's is refused: the files would go where the
catalog does not look. In a job, these go in the `azure` block.

Whoever can change a table's properties can name another host in its location. So your SAS, your
key and your Azure identity are sent only to Azure's storage domains: the public cloud, the US
government's and China's, and OneLake. A store at any other host, such as an emulator, needs
`--azure-connection-string` with its `BlobEndpoint`.

A catalog that takes the tokens of Microsoft Entra needs no option of its own:
`--iceberg-oauth-uri https://login.microsoftonline.com/<tenant>/oauth2/v2.0/token`, the
application's identifier and secret in `--iceberg-credential`, and the scope the catalog expects in
`--iceberg-oauth-scope`. This is not tested against Entra, and a managed identity is not supported.

## Reading a table

```bash
dtpipe -i iceberg:shop.sales --iceberg-catalog ./lake -o sales.parquet
dtpipe -i iceberg:shop.sales --iceberg-catalog ./lake --iceberg-snapshot 1797979726760038 -o old.csv
```

A read gives the rows of the current snapshot, or of the one `--iceberg-snapshot` names. A row
another engine deleted through a delete file is not read. Reading writes nothing.

The table's schema decides each column's name and type. A column renamed, widened or added after a
file was written reads as the schema says, null where the file lacks it. A `timestamptz` reads as
an instant in UTC, a `timestamp` as a time with no zone.

## A run is one snapshot

The data files come first, and one commit names them at the very end, so a reader never sees part
of a run. A run that fails or is cancelled (exit `130`) before that commits nothing and deletes the
files it wrote. When it had to create the table, the table stays, empty.

A store that has stopped answering deletes nothing: an unfinished upload and data files may stay. No
snapshot names them, so no reader sees them. Give the bucket a lifecycle rule that removes
incomplete uploads, and remove the files with an engine, such as Spark's `remove_orphan_files`.

Two runs that append at once both succeed: the second one tries again after the first. An `Append`
fails when another writer changed the table's columns since the run read them, and any other
strategy fails when another writer committed at all. Run it again.

When the catalog's answer to the commit is lost or does not come, the run fails and says so. A run
cancelled during its commit says it too. Its files stay. Look at the table's snapshots before you
run it again: the rows may be there.

## Writing into an existing table

Every strategy but `Recreate` writes every column of the table, under the same names and types, in
any order. A column missing, added or of another type is refused before anything is written, each
one named. `--strategy Recreate` gives the table the source's columns, and keeps its history.

A partitioned table stays partitioned: each row goes to its partition. dtpipe creates tables
without partitions, and `Recreate` removes those of a table that has some.

## Upsert and Ignore

```bash
dtpipe -i customers.parquet -o iceberg:shop.customers --iceberg-catalog ./lake \
  --strategy Upsert --key customer_id
```

`Upsert` replaces the rows of the table whose key matches a row of the source and adds the others.
A key the table holds twice has both rows replaced by the one of the source. `Ignore` adds only the
rows whose key the table lacks. Both need `--key`.

The source's keys are held in memory, up to 512 MB; its rows are not, however wide they are. A null
key, a key the source gives twice, and a source with more keys than that stop the run, which commits
nothing. Split such a source into several runs on ranges of the key, or replace the table with
`Truncate`.

The table's files are read when their bounds may hold a key of the source. An `Upsert` writes again
each file that holds a replaced row. An `Ignore` writes again its own files, before it commits,
without the rows whose key the table holds: the more of them the source brings, the longer it takes.

## Reading the table with DuckDB

```sql
INSTALL iceberg; LOAD iceberg;
CREATE SECRET catalog (TYPE iceberg, CLIENT_ID '<id>', CLIENT_SECRET '<secret>',
    OAUTH2_SERVER_URI 'https://catalog.example.com/iceberg/v1/oauth/tokens',
    OAUTH2_SCOPE 'catalog');
ATTACH 'lakehouse' AS lake (TYPE iceberg, URI 'https://catalog.example.com/iceberg', SECRET catalog);
SELECT * FROM lake.shop.sales;
```

This reads the table through [its REST catalog](#a-rest-catalog). Give DuckDB the server and the
scope dtpipe uses: the server of `--iceberg-oauth-uri` when you set it, the catalog's own otherwise,
and the scope of `--iceberg-oauth-scope`, `catalog` by default. Where dtpipe takes
`--iceberg-token`, give the secret `TOKEN '<token>'` in place of the client.

The client needs the right to read the table in the catalog. A catalog that hands out temporary keys
gives them to DuckDB too, which then needs none of its own. For a catalog that hands out none,
create a `TYPE s3` secret with the store's keys and add `ACCESS_DELEGATION_MODE 'none'` to `ATTACH`.

DuckDB 2.0.1 reads from an S3-compatible store every column type a run writes, after each strategy.
It shows a `fixed(n)` column as `ICEBERG_FIXED(n)`.

## Reading the table with Spark

With Iceberg before 1.11, Spark's vectorized reads refuse the text and binary columns dtpipe writes.
A table dtpipe creates turns them off, through the property `read.parquet.vectorization.enabled`,
and Spark reads it with its default settings. From Iceberg 1.11 on, you can set the property to
`true`. A run into a table that lacks the property warns:

```sql
ALTER TABLE shop.sales SET TBLPROPERTIES ('read.parquet.vectorization.enabled' = 'false')
```

Spark reads no table that has a `time` column. pyiceberg and DuckDB read both.

## Pitfalls

- A `Recreate` of a partitioned table leaves its former partition layout in the metadata, and
  Microsoft Fabric converts no table that has two. For Fabric, drop the table and write it again.
- `--dry-run` refuses a column, an option, a key column or a table in the same words as the run,
  and creates nothing. The values of the key are judged by the run alone.
- A run creates the namespace it lacks. Some catalogs let no client create one: the run then fails
  and names it. Create it in the catalog, then run again.
- A table in Google Cloud Storage, or at an address other than `s3://` and `abfss://`, is refused.
- An 8 or 16-bit integer is stored as `int`, an unsigned 32-bit one as `long`.
- An unsigned 64-bit integer and a duration are refused, each with the cast that brings it to a type
  the table takes.
- A column of type `variant`, `geometry`, `geography` or `unknown` is refused, to read and to write.
- A run whose S3 store stops answering ends, but
  [after many minutes](../../REFERENCE.md#object-storage-s3-azure). A write cancelled with Ctrl-C
  waits too: [how long, and how to end it](../../REFERENCE.md#apache-iceberg).
- An S3-compatible store must support conditional writes (`If-None-Match: *`): data files are
  created with that header.
- Hooks (`--pre-exec` and the others) are refused: an Iceberg table runs no command.
- dtpipe neither compacts a table nor expires its snapshots: a run of a few rows adds a file.

---

Types, strategies and options: [REFERENCE.md](../../REFERENCE.md#apache-iceberg)
