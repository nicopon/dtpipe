---
paths:
  - "src/DtPipe.Adapters/**"
  - "src/DtPipe.Adapters.Shared/**"
  - "tests/DtPipe.Tests/**"
---

# Adapters

Rules of readers, writers and dialects. The root `CLAUDE.md` holds the rules every task needs.

## Validators CI never runs — run them before you push

`build.yml` runs every `tests/scripts/validate_*.sh` **except** the scripts that source
`lib/test_connections.sh` (they need a database), those that require `DTPIPE_RUNNER_IMAGE` (they
test the images of a checkout), `validate_vitals` and `validate_xml` (2.7 GB of scratch). Run that
set with the `dtpipe-prepush` skill, which derives it the same way. A new
validator declares a database need by sourcing that file; never add an exclusion list.
`readback_delta.sh`, `maintenance_delta.sh` and `readback_iceberg.sh` need a container engine and the network, which declare no
database, so their names keep them out of the `validate_*.sh` loop and `dtpipe-prepush` runs them by name.
A change to the pages of a Parquet file replays `readback_delta.sh --spark --pages V2` beside the default run.

**Run them before pushing any change to an adapter, a dialect, a type mapping or a cursor.** A green
CI says nothing about them. `[unchecked]`

## Connection selectors are invisible to providers

`ComponentSelector` is the **single authority** on `{component}[+{variant}]:`.
- `CanHandle` judges the raw string by **content** (extension, connection-string keywords), never by
  its own prefix.
- Route every site through `ComponentSelector`; never hand-roll `StartsWith(name + ":")`.
- A remote URI (`s3://…`) is never a selector.
- An internal channel is never a selector: a transport (`IInternalChannelCapable`) is registered
  apart from the reader and writer factories (`InternalChannelTransports`) and picked by capability
  for a typed endpoint, so no routing site sees its name.
- Variants reach providers as data (`IVariantAwareOptions`), never as text to re-parse.

`[CI: ComponentSelectorTests, RemoteUriClaimTests, LinearPipelineServiceTests — an internal channel
prefix]` `[unchecked: a site that bypasses the
selector]` Detail: `src/DtPipe.Adapters/CLAUDE.md`.

## One way to read DuckDB, one way to hand it Arrow

`duck:` and `--sql` both read through `DuckDbArrowResultReader`, and a column of Arrow enters DuckDB
through `DuckDbArrowColumn`. **Never reimplement the fetch loop or the hand-over in one consumer**: a
copy is a second P/Invoke surface onto the same library, and it drifts. Init SQL follows the same rule:
`DuckInitSqlRunner` (Core) is the single runner for reader, writer and processor. `[unchecked]` Detail:
`src/DtPipe.Adapters.Shared/CLAUDE.md`.

**A NULL from `duckdb_fetch_chunk` is not always the end of the rows.** It also answers a stream that
failed, so `DuckDbArrowResultReader` asks the result before ending: taken for the end, a query failing
mid-stream exits 0 with part of its rows. `[CI: ReadConformanceTests, DuckDBSqlProcessorTests,
validate_cancellation.sh]`

## A cancelled run stops what its source and its target run

**A call that can hold its thread where the token does not reach runs under `InterruptibleCall`
(`DtPipe.Adapters.Shared`), with the engine's own function as its one parameter.** DuckDB and SQLite run in the process
and watch no token; a server's driver watches it between two rows and reads the cells of a row synchronously. Passing the
token to the driver is not enough: such a run ignored Ctrl-C until its query ended. The helper sends the interruption
until the call returns and never after, since the next statement may be the rollback, and ends the call as a cancellation:
a driver spells one as a fault of its own, which ends the run with 1 instead of 130. Never catch a fault to explain it
without letting `OperationCanceledException` through. A base class holds the call for its adapters: `AdoColumnarReader`
and `BaseSqlDataWriter` take the function from `Interrupt`.
`[CI: CancelledQueryTests, InterruptibleCallTests, validate_cancellation.sh]`
`[local: validate_type_conformance.sh — ServerCancellationTests]` `[unchecked: a new native or synchronous call outside it]`

## A bound pushed to a SQL source reads the head of the unbounded read

**A dialect writes a scan's bound after the query's last clause, never around the query.**
`ISqlDialect.TryApplyPushdown` returns the first rows of the query, in its order and under its column names,
or declines: a derived table may rename a duplicate column and need not keep the inner order, so only T-SQL,
which has no trailing bound without an ORDER BY, bounds an unordered query with `TOP` over one, where it
refuses a duplicate name instead of renaming it. A reader that types a column off its rows (SQLite's NULL
probe) reads them from the query as written, never the bounded text. The query is read through `SqlScanner`,
the reading `SqlQueryGuard` shares, so a span the engines delimit differently declines the bound.
**The bound reaches the reader as a `SourceStatement`, never through its options**, and the reader runs the
bounded text first and the query as written when the source refuses it, on the connection it opened: a
refusal is never a second login nor a second `--duck-init`. The engine bounds the read again, so a declined
bound costs speed, never rows.
`[CI: SqlDialectPushdownTests, ScanPushdownEngineTests — names, types and order on SQLite and DuckDB]`
`[local: validate_type_conformance.sh — ServerScanPushdownTests: the head of the read and the bounded text
each server runs]`

## The conformance table

**A reader reads a cell into the value its column's type holds or refuses it naming the column; a writer
writes a column so that a third party reads it back, or its gate refuses it before the target exists.**
`tests/DtPipe.Tests/Unit/Conformance/` holds both faces for the adapters in the process, and answers
every server writer's gate; `Integration/Conformance/` holds the cells that need a server, played by
`validate_type_conformance.sh`. A cell known false names the lot that corrects it and turns red the
day it reads right, so a correction enters the gate with its lot. A new `ArrowTypeId` without a case
fails the table. A cell replaces a unit test of the same case, it does not add to it.
`[CI: ReadConformanceTests, WriteConformanceTests]` `[local: validate_type_conformance.sh, readback_delta.sh, maintenance_delta.sh,
readback_iceberg.sh]`

**A temporal value leaving a reader is never `DateTimeKind.Local`.** It would let the host's zone into
the data path, which the cell's spelling shows even on a host in UTC. A driver's kind is the adapter's
to correct, and a text is read through
`TemporalNormalization.TryParseWallClock` or `TryParseInstant`.
`[CI: ReadConformanceTests]` `[local: validate_temporal.sh]`

**A gate is the list of what its writer accepts.** `ColumnTypeRefusals.Collect` refuses every type
`ArrowTypeMap.HasValueReading` does not name, which is the switch of `GetValue`, so an Arrow type
nobody named is refused before the target rather than failed at its first value. Only a writer that
reads no value has no gate. The engine hands the gate each column's field, a column its source
declares text (`PipeColumnInfo.DeclaredTextKey`) as text, which every writer writes as JSON. A struct with two fields of one name, case ignored, has no reading: the gate refuses it from
the schema, rows or none, with that cause and no type instead (`ArrowTypeMap.SameNameFields`).
`[CI: WriteConformanceTests, ColumnTypeRefusalsTests]`

**A type has one Arrow form past its reader.** A reader that hands over Arrow it did not build passes its batches
through `CanonicalForm` (Core, `Infrastructure/Readers/`), which announces the form and brings each value into it whole or
refuses it by its column: the values of a dictionary, a timestamp, a time of day or a duration in microseconds, a decimal
on 128 bits. A reader that takes its schema from a file or a contract announces `CanonicalForm.Of` it. A reader that builds
its columns from a driver's values or a text builds that form, and refuses a value finer than the microsecond too
(`TemporalConsumers`, `TypedTextCell`), including
one the driver has already cut (`OracleReader`). Never add a case for an encoding to a step or a writer, nor a rule of one
reader: what one forgot failed or was cut there. `[CI: CanonicalFormTests, ReadConformanceTests, WriteConformanceTests]`
`[local: validate_type_conformance.sh]` `[unchecked: a new reader of Arrow that bypasses it]`

**A source publishes, once open, the schema of every batch it hands over, rows or none.** `Schema`, the fields of `Columns`
and the schema of each batch are one, so a contract taken over an emptied source is the one taken over its rows. A column's
nullability is what the source declares of its result, never what the values show. SQLite's driver describes the column of
the table instead, which an outer join fills with nulls whatever it declares, so that reader publishes every column nullable.
A glob publishes every column nullable too, at every depth, one file or many: its first file does not say what the next
holds (`ConcatenatedStreamReader`, local files and object stores alike).
**A type a source reads off its rows, and which no row gave, is marked as unseen** (`PipeColumnInfo.UnseenType`): the type
published is then a stand-in, and whoever compares two schemas judges that column by its name and its nullability alone. Only a
source that gave no row marks a column, so a contract taken with rows holds no mark and keeps its hash; a reader handed a schema
that carries marks reads its types off its rows. Never a guess of the type a table would have given.
An ADO reader publishes its columns through `AdoColumnarReader.Publish`, whose schema its batches carry: never the driver's
column schema. A reader that breaks the rule is corrected itself, never compensated in `ArrowTypeMapper` or in the contract.
`[CI: SourceSchemaTests, ConcatenatedStreamReaderTests]` `[local: validate_type_conformance.sh — ServerSourceSchemaTests]`
`[CI: ContractDiffTests, SchemaCompatibilityAnalyzerTests (the mark)]` `[unchecked: a type read off a first row that holds a
null, or off the first file of a glob; the mark past a SQL step]`

**A record read for a sample is a record of the run.** A source that can be read again is sampled on a stream of its own, an
inference asked of an open reader (`--dry-run`) included; standard input is read once, and the records the sample took are
kept, read into the types found, and handed on before the rest. Never sample on the stream of the run and drop what was
read: those rows are lost in code 0. `[CI: XmlSampleTests, JsonLStdinPathTests]` `[unchecked: a new text reader]`

**A name a record carries and the schema has no column for stops the run, naming it**, through `RecordShape` (`DtPipe.Adapters`,
`Common/`) for every reader whose records name their own fields (JSONL, XML), whether the schema comes from a sample or from a
declaration: dropped, the value is lost in code 0. `--column-types` alone projects, and a column it names that no record of the
sample has, while they hold a value it leaves out, is refused (`RecordShape.RequireColumnsAsync`): misspelled, it reads as null. A
field the records merely lack is not. `[CI: DeclaredColumnNamesTests]` **A name that differs from a column's by case
alone is that column**, since discovery merges the two, and a record that gives a value to both is refused, naming them; under a
schema that declares both, each name is the one spelled so. A reader looks a column up through `ColumnsByName`, never a dictionary
of its own that ignores case: the value is then read as the column's type and handed on under a name no column has. Never judge
the names in one reader.
`[CI: KeyCaseTests, XmlInferenceTests, JsonLInferredNestedTypesTests]` `[unchecked: a new reader of such a format that bypasses it]`

**A key one JSON object writes twice, each time with a value, stops the run by the record and its path**, at any depth, under a
contract or none: `RepeatedKeyException.Set` is the one place a JSONL object gives a key its value, since a dictionary keeps the
last and loses the other in code 0. A null does not count. What nobody reads passes: a key `--column-types` leaves out, which
`RecordShape.LeavesOut` tells before its value is read, and an object kept as its JSON text. Never have the parser refuse it
(`AllowDuplicateProperties`): it judges what is not read, and names no column.
`[CI: JsonLRepeatedKeyTests]` `[unchecked: a key of the path to the records, above the array --path names]`

**A column of a query's result has a name, or the reader refuses it at open**, all of them in one message with their ranks and
`AS` (`AdoColumnarReader`). Never make a name up for one, nor pass the empty one on: the contract then spells it one way with
rows and another without, and a JSON object holds two keys alike. `Apache.Arrow.Ado`, which knows no query, keeps its own fallback.
`[CI: SourceSchemaTests]` `[local: validate_type_conformance.sh — ServerSourceSchemaTests]` `[unchecked: a reader that builds
its columns outside AdoColumnarReader]`

**A writer that places a value by its column's name refuses several columns that go to one place**, through `SameNameColumns`
(`DtPipe.Adapters.Shared`): the first or the last one found took the place, and the others were lost in code 0. A file asks from its
`IColumnTypeGate`, names compared as spelled; a database from its `ITargetGate`, before a strategy empties the table, names compared
as the writer places them (`IsSameColumn`). A column the table lacks refuses nothing. A writer that places by rank (`csv:`,
`arrow:`) keeps them all and does not ask: never refuse the pair at the reader, which would break it. A row shown as an object
keyed by names (`preview-data`) refuses it as a file does.
`[CI: SameNameColumnsTests, McpQueryPassthroughTests]` `[unchecked: a server writer, whose gate is BaseSqlDataWriter's; a new writer
that places by name]`

**A decimal with no declared width creates what holds it**, `DecimalSpelling.Undeclared` of each
dialect: the keyword where it is exact and unbounded, else the width it travels at. Never fall back
on an engine's own default: a scale narrower than the value's rounds it, in code 0.
`[CI: WriteConformanceTests]` `[local: validate_type_conformance.sh, validate_declared_decimals.sh]`

**A decimal reads at the scale its column declares, and bare when it declares none.** `DecimalWidth`
(`Apache.Arrow.Serialization`, `Mapping/`) holds the rule and the column's limits: Arrow stores one scale
per column, so a value never keeps a scale of its own. `ArrowTypeMap.GetValue` reads the undeclared mark;
a reader that reads a decimal out of a text calls `TryRead`, which refuses what the column cannot hold.
**A `DateTimeOffset` leaving a reader is in UTC**, for the same reason. `[CI: ReadConformanceTests]`
`[local: validate_type_conformance.sh, validate_declared_decimals.sh]`

**A value its column would not keep exactly is refused, naming the record and the column, not rounded.** A database writer is
an `ITargetConversion`: `TargetConversion` (`DtPipe.Adapters.Shared`) gives, for each column of the target the source fills, a
reading of a batch's cells in that column's type, which the run and a sample both ask. It gives a reading and builds no array: a
driver takes values. A column of the target is one `Field`, which the writer's `ISchemaInspector` takes from `TargetField.Of`, and
beside it what no field says (`TargetColumnInfo`: `Decimals`, `FractionDigits`, `MaxBytes`, `TakesValues`). What one engine alone
does to a value of the column's type is that writer's `Keep` (the steps of a `datetime`, the years of a `YEAR`). Never judge a
value in a writer beside it: a sample would show as written what the run refuses. A column the target lacks is not written, on
every engine, and a table that has none of the source's is refused (`TargetConversion.RequireAColumn`).
`[CI: TargetConversionTests, WriteConformanceTests]` `[local: validate_type_conformance.sh — ServerConformanceTests]`

**Whether two types agree is that conversion's answer, never a comparison of their names.** `SchemaCompatibilityAnalyzer` asks
`ITargetConversion.Judge`, which reads it off the conversion the run uses (`ColumnConverterFactory.ConversionOf`). Compared by
type, a table a writer created refuses the same source at its second run: a date is a text there on SQLite. A writer that holds
a value in a form its column's type does not say answers for it there. A column the database fills (a default, an identity, a
generated column) says so in `TargetColumnInfo.IsFilledByDatabase`, and a writer names the columns it writes, on a bulk road too: a
null handed to a column the source lacks takes the place of its default.
`[CI: WriteConformanceTests, SchemaCompatibilityAnalyzerTests, DuckDbWriterColumnTests]` `[local: validate_type_conformance.sh —
ServerConformanceTests]`

**A writer without that conversion has `TargetColumnGuard` (engine) in front of it.** It judges a decimal against the scale of an
existing column's field, so its `ISchemaInspector` must report one. It judges a batch whose field is not the one
a created column was typed from (a `--merge` branch of another scale, width or unit) against that field,
for a writer that declares it types its columns so (`IHoldsDeclaredColumns`): by the value, unless the
field widens to the column's (`ArrowWidening`). A writer whose columns take any value of their type, or
that fixes them from its first batch and refuses any other, does not declare it.
`[CI: WriteConformanceTests, TargetColumnGuardTests]`
`[local: validate_type_conformance.sh]`

**A reader that walks a column reads it through `ArrowTypeMap.CompileValueReader`**, never a switch of
its own, so it reads each cell as `GetValue` does: `RecordBatchDataReader` compiles one per column, a
writer that walks a batch's records one per column of each batch. **A writer that reads a decimal cell of a batch reads it so
too**, never through `Decimal128Array.GetValue`, which rounds what a `decimal` cannot hold: the
PostgreSQL COPY compiles one per column.
`[CI: CompileValueReaderTests, WriteConformanceTests]` `[local: validate_type_conformance.sh]`

**A `DbDataReader` handed to a bulk loader serves every accessor**, since the driver picks the one it
calls: `GetBytes` and `GetChars` are bounded copies of what `GetValue` gives, never
`NotSupportedException`. The SQL Server writer leaves `SqlBulkCopy` streaming off, which would read a
MAX column through `GetStream` and `GetTextReader` and cast a value that is not text to a string.
`[CI: WriteConformanceTests]` `[local: validate_type_conformance.sh]`

## A table that does not exist is created

**No strategy means `Append`, and a database writer creates the missing table under every strategy, with its `--key`.** The one
dispatch is `BaseSqlDataWriter.ApplyWriteStrategyAsync`, off the name `GetWriteStrategy` gives: it names the strategies that empty
or drop the table and sends the rest, an absent `--strategy` included, through `ApplyAppendStrategyAsync`; `Upsert` and `Ignore`
resolve their keys after it (`ResolveKeysAsync`). DuckDB's writer, which the base does not hold, has its own. A dispatch that lists
`Append` as one more case leaves a null strategy with none, and the run fails at its first row on a table nobody created.
`[local: validate_upsert_dialect.sh — no strategy, Upsert and Ignore into a missing table, on every engine]`

## A table name reaches its table or is refused

**A name the connection cannot place is refused before the target is touched, in a sample too, and never taken for the literal
name of a table**: that wrote the rows into a table nobody named, in code 0. `QualifiedTableName.Split` is the one splitting, by
the quotes of the dialect; `BaseSqlDataWriter.PlaceRequestedTableAsync` places the parts for every server writer and SQLite, and an
engine says only whether it has schemas (`HasSchemas`) and its own database's name (`OwnDatabaseAsync`). Never split a `--table` in
a writer, and place it before asking the engine for it: SQL Server finds the table of another database and gives an identifier that
names another table in this one. DuckDB places a name itself: `src/DtPipe.Adapters/CLAUDE.md`.
`[CI: QualifiedTableNameTests, DuckDbWriterTableNameTests]` `[local: validate_type_conformance.sh — ServerTableNameTests]`

## A value a type cannot hold

**A value a reader or a writer cannot carry stops the run with `ColumnValueRefusedException`: where it
stands, the column, its type as the source spells it and the way out, never the value.** It never
reaches a person as a driver's or a builder's message, and no reader replaces it with another value.
The standalone Arrow libraries raise `ArrowValueException`, which the reader that called them turns
into that refusal. A text reads as a fractional number through `TextNumber`, for every text reader and
for the writers' converter: `NumberStyles.Number` alone reads `1,5` as 15. Inference chooses between a
`double` and a `decimal` there too, one rule for every text reader, judged off the text: a decimal has
already rounded a number past its own digits.

**A text reader decodes its input through `TextDecoding`** (`DtPipe.Adapters`, `Common/`), which refuses the bytes the
encoding does not decode, naming the line and `--encoding`. Never open a `StreamReader` over a source with an encoding of
the framework's: its decoder, and the one a byte order mark switches it to, hand on U+FFFD in code 0. A code page is named
there too, without registering its provider for the process. XML keeps the framework's reading of a UTF, whose decoder
refuses, and gives that refusal the same words; any other encoding a document declares goes through `TextDecoding`, since the
framework's reader replaces in silence what it does not decode.
`[CI: UndecodableTextTests]` `[unchecked: a new text reader that bypasses it]`

**A value reaches a column of another type by one conversion, on every path of a writer.**
`ColumnConverterFactory.Build` is the database writers' conversion, compiled by `TargetConversion` once per source type and
target column with what the column keeps (`ColumnKeeps`: precision, scale, digits of a second, read off its
field and its inspector). The column gives the value back or the run stops naming the column as its source spells it
(`BaseSqlDataWriter.SourceName`), its native type and the source's Arrow type (`ColumnSpelling`): a text reads by the readers' forms and only as what the column keeps, a double or a
float into an exact column at the digits it guarantees (15, 7) or its shortest spelling, any other number when it
converts back, a timestamp into a date at midnight, a value into a text column as `ValueText` spells it. `Build`
decides every pair, and one it does not name is refused, never left to a driver or a server that rounds in code 0.
A writer hands the cells of each column `JudgesValues` names to that delegate, so a step before the writer changes no
answer: every pair of different types, but an exact widening, which a driver converts whole. **A writer lists no pair
of its own**, neither to judge nor to exempt: a list kept beside the converter let what it forgot through, in code 0.
A time or a timestamp of the column's own type is judged as well where the column keeps fewer digits of a second than
the microsecond. A binary COPY carries the column's own type, so the PostgreSQL writer converts the widenings too.
A type its table does not name is taken for text, and the server says whether it reads one (`PostgreSqlColumns.TakesText`):
a column that does not takes no value, since a COPY reads the characters of a text as the bytes of a number, in code 0.
SQLite's columns hold an affinity and no type: its writer refuses only a text its affinity would round.
`[CI: ColumnConverterFactoryTests, ColumnConverterBinaryNumberTests, DuckDbWriterValueOverflowTests]`
`[local: validate_type_conformance.sh — ServerConformanceTests, with and without a step on the four servers]`

**Never set `Npgsql.DisableDateTimeInfinityConversions`**: it is an `AppContext` value of the process,
and these adapters are libraries. `PostgresTemporal` reads a temporal value off its binary form, which
is what tells `-infinity` from a real `0001-01-01`.
`[CI: ReadConformanceTests, WriteConformanceTests, PostgresTemporalTests]`
`[local: validate_type_conformance.sh]` `[unchecked: a new read path that lets a driver's fault through]`

## Adding an adapter

Full patterns: `EXTENDING.md`.
- A writer implements `IDataWriter`: it receives batches (`WriteRecordBatchAsync`), and reads a cell through its column's reading
  (`ArrowTypeMap.CompileValueReader`); a driver that takes records gets them from the batch inside the writer.
- A database writer extends `BaseSqlDataWriter`, whose `ConversionAsync` gives it the batches read as the target's columns
  (`TargetConversion`), and lists no pair of types itself. Its `ITypeMapper` answers a field with a native type and a native
  type with a field; it overrides `Holding` for what its engine alone does.
- Text readers implement `IColumnTypeInferenceCapable` for `--auto-column-types`, and their options, `TextSourceOptions`, carry
  the schema a branch declares (`IHasSchemaOverride`): the reader takes each type from it, at every depth it reads, and infers nothing.

`[unchecked]` Help attributes are a contract for models: `src/DtPipe.Adapters/CLAUDE.md`.
