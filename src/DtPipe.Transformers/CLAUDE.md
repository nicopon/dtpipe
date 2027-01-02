# DtPipe.Transformers

Each transformer lives in its own subdirectory (`Row/Expand/`, `Arrow/Filter/`…) with a matching
sub-namespace.

- **A factory answers `IsDeclarative` for itself**: `true` only when its options say all the step does, so it evaluates no code and
  reads nothing but the rows it receives. A data node runs a brick's step on that word alone, beside data the coordinator never sees,
  so a step that gains a script or a file changes its answer in the same commit. `[CI: ProvidersCommandTests — a factory handed the
  JavaScript engine or the file resolver]` `[unchecked: a factory that reaches code or a file another way]`
- **A factory answers `null` for options that give its step nothing to do**, and both surfaces refuse the run
  (`TransformerPipelineBuilder`, `YamlTransformerBuilder`): a step that passes every row hands on, in code 0, what it was
  written to hide. `[CI: StepConformanceTests — every transformer of the catalogue, with no mapping]`
  `[unchecked: an option a step leaves aside]`
- **A columnar transformer that returns a new `RecordBatch` reusing any input column must wrap that
  column in `ArrowOwnership.RetainArray(...)`.** The engine disposes the input after the
  step; without the retain the output points at freed buffers. Returning the *same* reference is
  pass-through and needs nothing. A step that writes some columns and hands on the rest calls
  `ArrowColumnOperations.Rewrite`, which retains them; full ownership rules in
  `src/DtPipe.Core/CLAUDE.md`. `[unchecked]`
- A transformer that aggregates returns `null` from `TransformBatchAsync` for a batch it holds no
  finished row of, and hands on what it still holds from `FlushBatchAsync`. Sample mode observes the
  real run, so this is what `--dry-run` reports.
- **A JavaScript script keeps nothing from one call to the next.** `JsEngineProvider` freezes each
  engine's realm when it makes it (`JsRealmFreeze`): a write to a global, a built-in or a prototype
  throws, naming the write. The four JavaScript transformers run their scripts through `StepScripts`,
  which hands each one the view it moves from row to row; a view refuses to lose its extensibility and
  takes `Object.prototype` back at each move, and each window gets a new array over the views. Never give
  a script an object that outlives its call without closing it the same way: a script that kept a row would read the row the view moved to,
  in a batch its owner may have disposed. `[CI: JsRealmFreezeTests, JsKeptRowTests]`
- **A JavaScript engine runs in UTC** (`JsEngineProvider`): a zone-less timestamp crosses a script as the
  same wall clock on every host, and a script's `Date` methods read it in UTC. The host's zone would
  shift the value on the way back. `[local: EndToEndOutputTests under TZ=Europe/Paris]`
- **The text of a value has one source, `ValueText` (Core)**: a cell `--format` or `--mask` writes, and a date or a
  time of day a script compares or concatenates (`JsTemporalValue`, which `JsEngineProvider` hands over for them),
  the text the database writers write too. Never call `ToString()` on a cell: .NET spells a date month first and drops
  the seconds of a time. A `--fake` template writes the cells it reads by it too. A value a script returns under a text
  column keeps the ISO form of `ProducedValue`.
  `[CI: FormatDataTransformerTests, MaskDataTransformerTests, FilterDataTransformerTests, FakeDataTransformerTests]`
- **A cell crosses to a script and back in one place, `JsValueConversion`**: what a script receives, what it hands
  back, and the refusal of `undefined`, for the four JavaScript steps, both row views and the values Jint converts
  itself (a member of a struct, an element of a list). A value handed back as it came is the value received, and none
  becomes a JavaScript number that is not it: a new type goes there, never in a step or a view, where a lossy
  `JsNumber.Create` or `ToObject()` rounds in silence. `[CI: JsReceivedValueTests, JsColumnReaderTests]`
- **The rows a script returns are read in one place, `ScriptRows`**: `--expand` and `--window-script` stop the run on
  a result that is no array of row objects, and name once a key no column carries. A key that differs from a column's
  name by case alone is that column, and a row that sets both is refused: a cell is read by `ScriptRows.Cell`, never by
  the column's own name, which finds the old value a spread kept. A fast path matches names as they are spelled, so it
  never answers for a script this rule refuses. A wrapped .NET sequence is told by
  its wrapper (`IObjectWrapper`), never by `ToObject()`, which makes a plain object, a `Set` or a `Map` a sequence too:
  a step that skips what it cannot read loses its rows with exit code 0.
  `[CI: WindowDataTransformerTests, ExpandDataTransformerTests]`
- **A struct a script hands back takes the same reading at every depth, in one place, `ProducedValue.Struct`**: a key is the field
  spelled so, else the one that differs by case alone (`ColumnsByName`), and two keys of one field are refused. A value no field
  holds is refused by its path, where `ScriptRows` drops a key with a warning: `--expand-types` adds a column, and nothing adds a
  field. A field no key sets is null, and a null no field holds loses nothing. `[CI: ScriptStructTests]` `[unchecked: a write into
  a struct or a list read again from the row, which each read makes anew]`
- **A step names no Arrow type**: it reads a column through `ArrowTypeMap.CompileValueReader` and writes one through
  `ProducedColumn`, and a reader hands it one form per type (`CanonicalForm`), so it plans for no dictionary and no
  narrow decimal. Three places name types for speed alone, each a hot path: the seed keys (`StableHash.cs`), the cells a
  script computes on (`CompileJsReader`) and the generators of `--fake`, whose typed loops write what `ProducedColumn`
  would. `[CI: FakeSeedKeyTests, JsColumnReaderTests, FakeTypedColumnTests]` `[unchecked: a new list of types]`
- **A step that makes a value converts it to its column by `ProducedValue`**: one table for
  `--compute`, `--expand`, `--window-script` and `--fake`, through `ProducedColumn`. A text reads by
  the type hints' own readings (`TextNumber`, `TemporalNormalization`), never a copy of them.
  `[CI: ComputePathParityTests, FakeTypedColumnTests]`
- **A step hands on the field of a column it leaves alone.** A columnar step puts the input batch's
  field in its output schema, never one rebuilt from the column's CLR type, which knows no unit, zone
  or extension, and every step returns from `InitializeAsync` the `PipeColumnInfo` it received for
  such a column, so the columns it hands on describe the batches that follow it. A column the step writes
  takes a new `PipeColumnInfo` (`Rewritten`) whose field describes what it writes; a column a script
  writes keeps no width the source declared (`ProducedValue.Written`). `[CI: StepConformanceTests]`
- **A step that hides a column or vouches for it refuses, from `InitializeAsync`, one its input lacks** (`NamedColumns.RequireAll`:
  `--mask`, `--null`, `--drop`, `--not-null`), so it stops on no row as on many: passed over, the value leaves in clear in code 0. `--fake`
  and `--overwrite` write a column, so they create one that is missing.
  `[CI: MaskDataTransformerTests, NullDataTransformerTests, ProjectDataTransformerTests, NotNullDataTransformerTests, ExecuteYamlJobRealRunTests]`
  `[unchecked: a new step that hides a column]`
- **A step finds a column by its name through `StepColumns`**, which takes the one spelled so, else the one that differs by
  case alone, and refuses a name several columns bear; a row view refuses it when a script reads it. Never a dictionary of names
  or a first match in a step: it read or wrote one column of the pair and lost the other in code 0. A step that acts on
  every column of a name (`--drop`, `--mask`, `--null`, `--not-null`, `--overwrite`, the target of `--format` or `--fake`) walks the columns
  instead. A fast path that answers for a script reads no such name either.
  `[CI: SameNameColumnsTests]` `[unchecked: a new step that looks a column up by itself]`
- **A step that may write a null into a column announces it nullable**, from `InitializeAsync` and in its batches alike
  (`PipeColumnInfo.Nullable`), so a contract says the same over no row as over many, and never promises a value a step
  removed. A script may return null, whatever it reads: each column it can write is nullable, which for `--expand` and
  `--window-script` is every column of the row. Never read a script to spare a column: a rewrite that changes nothing of
  its result would change the contract. `--not-null` is how an author says a column holds none, and it is held to it on
  every batch.
  `[CI: StepConformanceTests]`
