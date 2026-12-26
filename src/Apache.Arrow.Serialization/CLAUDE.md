# Apache.Arrow.Serialization

Standalone library: no DtPipe dependency, nothing beyond `Apache.Arrow`.

```
Apache.Arrow.Serialization ← standalone
Apache.Arrow.Ado           ← uses ArrowTypeResult
DtPipe.Core                ← ArrowTypeMapper is a facade over ArrowTypeMap
```

`ArrowTypeMap` (`Mapping/ArrowTypeMap.cs`) is the canonical CLR↔Arrow map, in both directions. Read it
off the field (`GetClrTypeFromField`, `GetLogicalType`), never through a second switch: the dynamic
accessors and the XML reader each kept one, and the two disagreed with the map on a decimal, a zone and
a UUID. `[CI: LogicalTypeRoundTripTests]`

`CompileValueReader` is `GetValue` resolved once per column: the same switch, read once instead of per
cell, returning what `GetValue` returns for every index. Change the two together; a caller that walks a
column compiles, a caller that reads one cell calls `GetValue`. A decimal column past 28 digits refuses,
on both, a cell no `decimal` reads without loss or past its precision (`DecimalWidth.HoldsCell`):
Apache.Arrow's own reading rounds or truncates it. `ArrowDeserializer` reads through it, each column
bound to the property of its name, and so does a binder of `Apache.Arrow.Ado` that reads a cell through
`CanonicalCell`: neither keeps a reading of its own.
`[CI: CompileValueReaderTests — the conformance catalogue, linked from DtPipe.Tests, whole and sliced;
SerializationTests, ArrowBinderTests]`

`CompileAppender` (`ArrowAppender`) is the writing that mirrors it: a value `CompileValueReader` reads
appends back to the same value, one that widens without loss is written, any other is refused naming
the column. `HasAppender` names the types it writes; any other is refused when the column is compiled,
never at its first value. Both modes of `ArrowSerializer` write through it: an object's properties bind
to a schema's fields by name, each written at its field's type, and an enum enters as the integer it is
declared over.
`[CI: CompileAppenderTests — the conformance catalogue, through the appender and the serializer;
SerializationTests]`

`ArrowTypeEquality` says whether two types are one, at every depth, and a caller names what it leaves out as an
`ArrowTypeFacets`: whether a field describes an array (`DeclaredTypeGuard`), whether DuckDB reads cells alike under
another field (`DuckDbArrowColumn.ReadsAlike`), whether the files of a glob carry one type, whether a list's values move
without a rebuild (`--expand`), whether a batch's column goes into a Parquet file as it is. Never compare types in a switch of
your own, which forgets a unit, a scale or the element of a map. Every message names a type through
`ArrowTypeMap.Spell`, with its unit, zone and width, and what a list, a map or a struct holds: a text of its own names two
types alike in the refusal that opposes them. `ArrowTypeMap.DecimalShape` says whether a type is a decimal, at any storage, and
its precision and scale: never unfold the four decimal types to know. A contract's spelling is `ArrowSchemaSerializer`'s, and `contract diff` quotes it.
`[CI: ArrowTypeEqualityTests]` `[unchecked: a new switch over two types; a message with a type's bare name]`

`FixedSizeBinaryArrayBuilder` exists only in `Reflection/FixedSizeBinaryArrayBuilder.cs`; Core
consumes it by project reference. `ArrowSerializer.Serialize` is synchronous; `SerializeAsync` only
moves it to the thread pool. Its builders take no allocator: a batch it returns lives on the default one.

## Representation rules are named for themselves, not for Arrow

A database `BINARY(16)` column needs RFC 4122 byte order and a row-mode DB parameter needs the same
temporal rule, so each rule lives under its own name in `Mapping/` and the Arrow-facing spellings
delegate to it:

| Rule | Owner | Arrow-facing spelling |
|---|---|---|
| RFC 4122 big-endian byte order | `Rfc4122Guid.ToBigEndianBytes` / `FromBigEndianBytes` | `ArrowTypeMap.ToArrowUuidBytes` / `FromArrowUuidBytes` |
| Zone-less `DateTime` handling | `TemporalNormalization.ToOffset` / `ToWallClock` | called directly by `ArrowTypeMap.GetValue` and the readers |
| Text under a temporal column | `TemporalNormalization.TryParseWallClock` / `TryParseInstant` | called by the text readers and the writers' converters |
| A decimal's scale: declared, else bare; its integer digits, `10^(p−s)` | `DecimalWidth.TryRead` / `Bare` | read by `ArrowTypeMap.GetValue`, `ArrowAppender`, the ADO consumers and a reader that hands over a value with no batch |
| A span counted in a temporal column's unit, toward zero | `TemporalUnits.FromTicks` | called by the ADO consumers, which refuse what it would cut (`IsWhole`), and `ArrowAppender` |
| A stored time of day: from 0 to one day, excluded, in the field's unit, refused naming the column | `TemporalUnits.ReadTimeOfDay` | called by `ArrowTypeMap.GetValue` and `CompileValueReader`, and by any consumer that reads a time column itself |

**`TemporalNormalization` owns both directions; change them together.** A `DateTime` with
`Kind=Unspecified` is a wall clock with no zone. `new DateTimeOffset(dt)` and
`TimestampArray.Builder.Append(DateTime)` both resolve it against `TimeZoneInfo.Local`, which makes
the output depend on the machine's time zone.

`[CI: validate_core_boundary.sh — no new DateTimeOffset( outside the rule, no using DtPipe. here]`
`[local: validate_temporal.sh — the binary under two TZ values must produce identical output]`
