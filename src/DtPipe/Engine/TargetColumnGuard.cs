using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using DtPipe.Core.Validation;

namespace DtPipe.Engine;

/// <summary>
/// Stands in front of a writer and refuses, naming the column, a value its target column would not keep exactly: a
/// decimal with more decimals than an existing column keeps, which every engine rounds to its scale or reports where a
/// bulk load does not listen; and a value of a batch whose field is not the one a column was created from (a branch of
/// <c>--merge</c> of another scale, width or unit), which the column would round, truncate or overflow. Either way the
/// run would end in code 0 with another value in the target. Whether a value fits is a question of the value, so the
/// guard reads the cell where the types alone do not answer; it converts nothing. One point in front of all writers,
/// where a check in each would be a copy per engine.
/// <para>
/// The column judged is the existing one the target reports, by its scale; or, for a target the run creates, the field
/// the writer is told and creates the column from (<see cref="IHoldsDeclaredColumns"/>). A batch whose field widens to
/// the column's (<see cref="ArrowWidening"/>), its own included, is not read, and a run with no decimal or timestamp
/// column to judge has no guard at all. A row carries no field: on rows, only a decimal the run's own description
/// declares finer than an existing column is read. The shape mirrors the writer's capabilities, which the engine routes by.
/// </para>
/// </summary>
internal static class TargetColumnGuard
{
    /// <summary>
    /// One column judged, and the field the run declares for it: the column the run created from that field, or the type
    /// and scale of the column that was there, with whether the declared field may bring a decimal that column does not keep.
    /// </summary>
    private sealed record Column(int Ordinal, string Name, Field Declared, string? ExistingType = null, int? ExistingScale = null, bool DescriptionFiner = false);

    /// <summary>
    /// <paramref name="effective"/>, the writer the run writes through, behind a guard, or itself when no column needs one.
    /// <paramref name="writer"/> is the writer it stands for, whose capability says what a created column holds. A report
    /// is null when the target was not inspected, which a writer that recreates its target and <c>--no-schema-validation</c>
    /// both ask for: the target is then the one the run declares.
    /// </summary>
    public static IDataWriter Wrap(IDataWriter effective, IDataWriter writer, SchemaCompatibilityReport? report, IReadOnlyList<PipeColumnInfo> columns)
    {
        var judged = report?.TargetInfo is { Exists: true } ? Existing(report, columns)
            : writer is IHoldsDeclaredColumns ? Created(columns)
            : [];
        if (judged.Length == 0) return effective;

        return effective switch
        {
            IColumnarDataWriter and IRowDataWriter => new EitherShape(effective, judged),
            IColumnarDataWriter columnar => new Columnar(columnar, judged),
            IRowDataWriter row when judged.Any(c => c.DescriptionFiner) => new Row(row, judged),
            _ => effective
        };
    }

    private static Column[] Existing(SchemaCompatibilityReport report, IReadOnlyList<PipeColumnInfo> columns)
    {
        var judged = new List<Column>();
        foreach (var match in report.Columns)
        {
            if (match is not { SourceColumn: { } source, TargetColumn: { Scale: int keeps and >= 0 } target }) continue;
            if ((Nullable.GetUnderlyingType(source.ClrType) ?? source.ClrType) != typeof(decimal)) continue;
            if (!IsExactNumber(target.InferredClrType)) continue;

            var ordinal = IndexOf(columns, source);
            if (ordinal < 0) continue;

            // The most decimals the description can bring: nothing to read on rows when the column keeps them all.
            var finer = WidthOf(columns[ordinal].Field).Scale > keeps;
            judged.Add(new Column(ordinal, source.Name, columns[ordinal].Field, target.NativeType, keeps, finer));
        }
        return judged.ToArray();
    }

    private static Column[] Created(IReadOnlyList<PipeColumnInfo> columns)
    {
        var judged = new List<Column>();
        for (var i = 0; i < columns.Count; i++)
        {
            var field = columns[i].Field;
            if (IsDecimal(field.DataType) || field.DataType is TimestampType)
                judged.Add(new Column(i, columns[i].Name, field));
        }
        return judged.ToArray();
    }

    private static int IndexOf(IReadOnlyList<PipeColumnInfo> columns, PipeColumnInfo column)
    {
        for (var i = 0; i < columns.Count; i++)
        {
            if (columns[i].Name == column.Name) return i;
        }
        return -1;
    }

    // A float column has no scale to round to, whatever its catalog reports for one.
    private static bool IsExactNumber(Type? type)
        => type == typeof(decimal) || type == typeof(long) || type == typeof(int) || type == typeof(short)
           || type == typeof(sbyte) || type == typeof(byte) || type == typeof(ushort) || type == typeof(uint)
           || type == typeof(ulong);

    private static bool IsDecimal(IArrowType type) => type is Decimal32Type or Decimal64Type or Decimal128Type or Decimal256Type;

    // The width a column of a decimal field holds: its own, a Decimal128's undeclared mark read as the default.
    private static DecimalWidth WidthOf(Field field) => field.DataType switch
    {
        Decimal32Type d => DecimalWidth.Of(d.Precision, d.Scale),
        Decimal64Type d => DecimalWidth.Of(d.Precision, d.Scale),
        _ => DecimalWidth.OfColumn(field)
    };

    private static string Spell(IArrowType type) => type switch
    {
        TimestampType t => string.IsNullOrEmpty(t.Timezone) ? $"timestamp[{Unit(t.Unit)}]" : $"timestamp[{Unit(t.Unit)}, {t.Timezone}]",
        Decimal32Type d => $"decimal({d.Precision}, {d.Scale})",
        Decimal64Type d => $"decimal({d.Precision}, {d.Scale})",
        _ => ArrowTypeMap.Spell(type)
    };

    private static string Unit(TimeUnit unit) => unit switch
    {
        TimeUnit.Second => "s",
        TimeUnit.Millisecond => "ms",
        TimeUnit.Microsecond => "us",
        _ => "ns"
    };

    /// <summary>
    /// What the cells of one column are read by, chosen for the field a batch brings and kept while the batches bring
    /// the same one: nothing when the field widens to the column's, else each value against the column.
    /// </summary>
    private sealed class Judgment(Column column)
    {
        private Field? _field;
        private Action<IArrowArray, long>? _read;

        public void Check(RecordBatch batch, long before)
        {
            var field = batch.Schema.GetFieldByIndex(column.Ordinal);
            if (!ReferenceEquals(field, _field))
            {
                _read = Choose(field);
                _field = field;
            }
            _read?.Invoke(batch.Column(column.Ordinal), before);
        }

        private Action<IArrowArray, long>? Choose(Field field)
        {
            if (column.ExistingScale is int keeps)
                return IsDecimal(field.DataType) && WidthOf(field).Scale > keeps
                    ? (cells, before) => Decimals(cells, field, before, value => DecimalWidth.Keeps(value, keeps), ExistingRefusal(column, field))
                    : null;

            var created = column.Declared;
            if (ArrowWidening.Widens(field.DataType, created.DataType)) return null;

            if (IsDecimal(field.DataType) && IsDecimal(created.DataType))
            {
                var width = WidthOf(created);
                return (cells, before) => Decimals(cells, field, before, value => width.TryRead(value, out _), CreatedRefusal(column, field));
            }

            if (field.DataType is TimestampType from && created.DataType is TimestampType to)
                return (cells, before) => Moments(cells, before, count => TemporalUnits.Holds(count, from.Unit, to.Unit), CreatedRefusal(column, field));

            return null;
        }

        // Read through the batch's field, so a cell no decimal holds is refused naming the column.
        private static void Decimals(IArrowArray cells, Field field, long before, Func<decimal, bool> kept, Func<long, Exception> refusal)
        {
            var read = ArrowTypeMap.CompileValueReader(cells, field);
            for (var r = 0; r < cells.Length; r++)
            {
                if (read(r) is decimal value && !kept(value)) throw refusal(before + r + 1);
            }
        }

        // The stored count, never a DateTime, which drops what lies below 100 ns before the question is asked.
        private static void Moments(IArrowArray cells, long before, Func<long, bool> kept, Func<long, Exception> refusal)
        {
            if (cells is not TimestampArray moments) return;
            for (var r = 0; r < moments.Length; r++)
            {
                if (moments.GetValue(r) is { } count && !kept(count)) throw refusal(before + r + 1);
            }
        }
    }

    private static Func<long, Exception> ExistingRefusal(Column column, Field field) => record => new ColumnValueRefusedException(
        $"Record {record}", column.Name, $"{Spell(field.DataType)} written to {column.ExistingType}",
        "holds a value with more decimals than the target column keeps",
        "Round it in a SQL step, or widen the target column.");

    private static Func<long, Exception> CreatedRefusal(Column column, Field field) => record => new ColumnValueRefusedException(
        $"Record {record}", column.Name, $"{Spell(field.DataType)} written to a column of {Spell(column.Declared.DataType)}",
        "holds a value the column does not keep exactly",
        "Cast the column to one type in each branch, in --sql or at the source.");

    private abstract class Guard : IDataWriter
    {
        private readonly IDataWriter _inner;
        private readonly Column[] _columns;
        private readonly Judgment[] _judgments;
        private long _checked;

        protected Guard(IDataWriter inner, Column[] columns)
        {
            _inner = inner;
            _columns = columns;
            _judgments = columns.Select(c => new Judgment(c)).ToArray();
        }

        protected void Check(IReadOnlyList<object?[]> rows)
        {
            for (var r = 0; r < rows.Count; r++)
            {
                foreach (var column in _columns)
                {
                    if (column is { DescriptionFiner: true, ExistingScale: int keeps } && rows[r][column.Ordinal] is decimal value
                        && !DecimalWidth.Keeps(value, keeps))
                        throw ExistingRefusal(column, column.Declared)(_checked + r + 1);
                }
            }
            _checked += rows.Count;
        }

        protected void Check(RecordBatch batch)
        {
            foreach (var judgment in _judgments) judgment.Check(batch, _checked);
            _checked += batch.Length;
        }

        public ValueTask InitializeAsync(IReadOnlyList<PipeColumnInfo> schema, CancellationToken ct = default) => _inner.InitializeAsync(schema, ct);

        public ValueTask CompleteAsync(CancellationToken ct = default) => _inner.CompleteAsync(ct);
        public ValueTask ExecuteCommandAsync(string command, CancellationToken ct = default) => _inner.ExecuteCommandAsync(command, ct);
        public ValueTask DisposeAsync() => _inner.DisposeAsync();

        // The batch is the guard's until the writer takes it: refused, nobody else disposes it.
        protected ValueTask WriteChecked(IColumnarDataWriter writer, RecordBatch batch, CancellationToken ct)
        {
            try { Check(batch); }
            catch { batch.Dispose(); throw; }
            return writer.WriteRecordBatchAsync(batch, ct);
        }

        protected ValueTask WriteChecked(IRowDataWriter writer, IReadOnlyList<object?[]> rows, CancellationToken ct)
        {
            Check(rows);
            return writer.WriteBatchAsync(rows, ct);
        }
    }

    private sealed class Row : Guard, IRowDataWriter
    {
        private readonly IRowDataWriter _writer;
        public Row(IRowDataWriter writer, Column[] columns) : base(writer, columns) => _writer = writer;
        public ValueTask WriteBatchAsync(IReadOnlyList<object?[]> rows, CancellationToken ct = default) => WriteChecked(_writer, rows, ct);
    }

    private sealed class Columnar : Guard, IColumnarDataWriter
    {
        private readonly IColumnarDataWriter _writer;
        public Columnar(IColumnarDataWriter writer, Column[] columns) : base(writer, columns) => _writer = writer;
        public ValueTask WriteRecordBatchAsync(RecordBatch batch, CancellationToken ct = default) => WriteChecked(_writer, batch, ct);
    }

    private sealed class EitherShape : Guard, IRowDataWriter, IColumnarDataWriter
    {
        private readonly IDataWriter _writer;
        public EitherShape(IDataWriter writer, Column[] columns) : base(writer, columns) => _writer = writer;
        public ValueTask WriteBatchAsync(IReadOnlyList<object?[]> rows, CancellationToken ct = default) => WriteChecked((IRowDataWriter)_writer, rows, ct);
        public ValueTask WriteRecordBatchAsync(RecordBatch batch, CancellationToken ct = default) => WriteChecked((IColumnarDataWriter)_writer, batch, ct);
    }
}
