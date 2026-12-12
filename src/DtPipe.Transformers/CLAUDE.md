# DtPipe.Transformers

Each transformer lives in its own subdirectory (`Row/Expand/`, `Arrow/Filter/`…) with a matching
sub-namespace.

- **A columnar transformer that returns a new `RecordBatch` reusing any input column must wrap that
  column in `ArrowOwnership.RetainArray(...)`.** The segment runner disposes the input after the
  chain; without the retain the output points at freed buffers. Returning the *same* reference is
  pass-through and needs nothing. `git grep RetainArray` shows the idiom; full ownership rules in
  `src/DtPipe.Core/CLAUDE.md`. `[unchecked]`
- A transformer that aggregates or expands emits through `TransformMany` + `Flush`, not `Transform`
  (`WindowDataTransformer.Transform` returns `null`). Sample mode observes the real run, so this is
  what `--dry-run` reports.
- **A JavaScript script keeps nothing from one call to the next.** `JsEngineProvider` freezes each
  engine's realm when it makes it (`JsRealmFreeze`): a write to a global, a built-in or a prototype
  throws, naming the write. The four JavaScript transformers hand every script the view they move from
  row to row; a view refuses to lose its extensibility and takes `Object.prototype` back at each move,
  and each window gets a new array over the views. Never give a script an object that outlives its
  call without closing it the same way: a script that kept a row would read the row the view moved to,
  in a batch its owner may have disposed. `[CI: JsRealmFreezeTests, JsKeptRowTests]`
- **A step that makes a value converts it to its column by `ProducedValue`**: one table for
  `--compute`, `--expand`, `--window-script` and `--fake`, on the Arrow path (`ProducedColumn`) and
  the row path alike. A text reads by the type hints' own readings (`TextNumber`,
  `TemporalNormalization`), never a copy of them. `[CI: ComputePathParityTests, FakeTypedColumnTests]`
- **A step hands on the field of a column it leaves alone.** A columnar step puts the input batch's
  field in its output schema, never one rebuilt from the column's CLR type, which knows no unit, zone
  or extension. A row step returns from `InitializeAsync` the same `PipeColumnInfo` instance it
  received for such a column: the bridge back to Arrow keeps the column's field by that identity
  (`RowOrigin`). A column the step writes takes a new `PipeColumnInfo` (`Rewritten`) whose field
  describes what it writes; a column a script writes keeps no width the source declared
  (`ProducedValue.WrittenField`). Its nullability stays the source's, and the batches declare it
  nullable when a script may return null. `[CI: StepConformanceTests]`
