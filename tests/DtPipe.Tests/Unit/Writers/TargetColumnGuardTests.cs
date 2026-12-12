using Apache.Arrow;
using Apache.Arrow.Serialization;
using Apache.Arrow.Types;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using DtPipe.Core.Validation;
using DtPipe.Engine;
using Xunit;

namespace DtPipe.Tests.Unit.Writers;

/// <summary>
/// The guard in front of every writer: a batch whose field is not the one its column was created from is judged by the
/// value against that column, and one whose field widens to it is not read; an existing column is judged by its scale.
/// The servers' writers are not replayed here: they are typed writers like these fakes, which the guard sees through
/// <see cref="IHoldsDeclaredColumns"/> and their shape only.
/// </summary>
public class TargetColumnGuardTests
{
    private static readonly Field Cents = new("d", new Decimal128Type(10, 2), true);
    private static readonly Field Micros = new("t", new TimestampType(TimeUnit.Microsecond, (string?)null), true);

    [Fact]
    public async Task A_Decimal_Finer_Than_The_Created_Column_Is_Refused_Naming_The_Column_And_Both_Types()
    {
        var writer = new TypedWriter();
        var guarded = Guard(writer, Cents);

        var refusal = await Assert.ThrowsAsync<ColumnValueRefusedException>(
            () => guarded.WriteRecordBatchAsync(Decimals(new Decimal128Type(10, 3), 1.125m)).AsTask());

        Assert.Equal("d", refusal.Column);
        Assert.Contains("decimal(10, 3) written to a column of decimal(10, 2)", refusal.Message);
        Assert.DoesNotContain("1.125", refusal.Message);
        Assert.Equal(0, writer.Rows);
    }

    [Fact]
    public async Task A_Value_The_Created_Column_Keeps_Exactly_Passes()
    {
        var writer = new TypedWriter();
        var guarded = Guard(writer, Cents);

        await guarded.WriteRecordBatchAsync(Decimals(new Decimal128Type(10, 3), 1.120m));

        Assert.Equal(1, writer.Rows);
    }

    [Fact]
    public async Task A_Decimal_Of_More_Integer_Digits_Than_The_Created_Column_Keeps_Is_Refused()
    {
        var writer = new TypedWriter();
        var guarded = Guard(writer, new Field("d", new Decimal128Type(10, 3), true));

        await guarded.WriteRecordBatchAsync(Decimals(new Decimal128Type(10, 2), 1.25m));
        await Assert.ThrowsAsync<ColumnValueRefusedException>(
            () => guarded.WriteRecordBatchAsync(Decimals(new Decimal128Type(10, 2), 99999999.99m)).AsTask());

        Assert.Equal(1, writer.Rows);
    }

    /// <summary>A record counts across the batches the writer was handed.</summary>
    [Fact]
    public async Task A_Refusal_Counts_The_Record_Across_Batches()
    {
        var guarded = Guard(new TypedWriter(), Cents);

        await guarded.WriteRecordBatchAsync(Decimals(new Decimal128Type(10, 2), 1.25m, 2.5m));
        var refusal = await Assert.ThrowsAsync<ColumnValueRefusedException>(
            () => guarded.WriteRecordBatchAsync(Decimals(new Decimal128Type(10, 3), 1.000m, 1.125m)).AsTask());

        Assert.Equal("Record 4", refusal.Where);
    }

    /// <summary>
    /// The count is read, never a DateTime: below 100 ns a DateTime has already dropped the digits the question is about.
    /// </summary>
    [Theory]
    [InlineData(1_704_164_645_123_456_789L, false)]
    [InlineData(1_704_164_645_123_456_001L, false)]
    [InlineData(1_704_164_645_123_456_000L, true)]
    public async Task A_Timestamp_Finer_Than_The_Created_Column_Passes_Only_With_Nothing_Below_Its_Unit(long nanoseconds, bool passes)
    {
        var writer = new TypedWriter();
        var guarded = Guard(writer, Micros);
        var batch = Moments(new TimestampType(TimeUnit.Nanosecond, (string?)null), nanoseconds);

        if (passes)
        {
            await guarded.WriteRecordBatchAsync(batch);
            Assert.Equal(1, writer.Rows);
            return;
        }

        var refusal = await Assert.ThrowsAsync<ColumnValueRefusedException>(() => guarded.WriteRecordBatchAsync(batch).AsTask());
        Assert.Equal("t", refusal.Column);
        Assert.Contains("timestamp[ns] written to a column of timestamp[us]", refusal.Message);
    }

    /// <summary>A zone is no part of a value, and a coarser unit widens: neither is read.</summary>
    [Fact]
    public async Task A_Batch_Whose_Field_Widens_To_The_Column_Passes_Unread()
    {
        var writer = new TypedWriter();
        var guarded = Guard(writer, Micros);

        await guarded.WriteRecordBatchAsync(Moments(new TimestampType(TimeUnit.Microsecond, "Europe/Paris"), 1_704_164_645_123_456L));
        await guarded.WriteRecordBatchAsync(Moments(new TimestampType(TimeUnit.Second, (string?)null), 1_704_164_645L));

        Assert.Equal(2, writer.Rows);
    }

    [Fact]
    public void A_Writer_Whose_Columns_Take_Any_Value_Of_Their_Type_Has_No_Guard()
    {
        var writer = new UntypedWriter();

        Assert.Same(writer, TargetColumnGuard.Wrap(writer, writer, null, [new PipeColumnInfo(Cents)]));
    }

    [Fact]
    public void A_Run_With_No_Decimal_Or_Timestamp_Column_Has_No_Guard()
    {
        var writer = new TypedWriter();

        Assert.Same(writer, TargetColumnGuard.Wrap(writer, writer, null, [new PipeColumnInfo(new Field("n", Int64Type.Default, true))]));
    }

    /// <summary>A row carries no field, so a created column is judged where batches reach it.</summary>
    [Fact]
    public void A_Row_Writer_Of_Created_Columns_Has_No_Guard()
    {
        var writer = new TypedRowWriter();

        Assert.Same(writer, TargetColumnGuard.Wrap(writer, writer, null, [new PipeColumnInfo(Cents)]));
    }

    [Fact]
    public async Task A_Batch_Finer_Than_An_Existing_Column_Is_Refused_Where_The_Description_Is_Not()
    {
        var writer = new TypedWriter();
        var columns = new[] { new PipeColumnInfo(Cents) };
        var guarded = (IColumnarDataWriter)TargetColumnGuard.Wrap(writer, writer, Existing(columns, 3), columns);
        await guarded.InitializeAsync(columns);

        await guarded.WriteRecordBatchAsync(Decimals(new Decimal128Type(10, 2), 1.25m));
        var refusal = await Assert.ThrowsAsync<ColumnValueRefusedException>(
            () => guarded.WriteRecordBatchAsync(Decimals(new Decimal128Type(10, 4), 1.1255m)).AsTask());

        Assert.Contains("decimal(10, 4) written to DECIMAL(10,3)", refusal.Message);
        Assert.Equal(1, writer.Rows);
    }

    /// <summary>A cell no decimal holds is refused under its column's name, read through the batch's field.</summary>
    [Fact]
    public async Task A_Cell_No_Decimal_Holds_Is_Refused_Naming_Its_Column()
    {
        var wide = new Field("v", new Decimal128Type(38, 18), true);
        var columns = new[] { new PipeColumnInfo(wide) };
        var writer = new TypedWriter();
        var guarded = (IColumnarDataWriter)TargetColumnGuard.Wrap(writer, writer, Existing(columns, 3), columns);
        await guarded.InitializeAsync(columns);

        var array = new Decimal128Array.Builder((Decimal128Type)wide.DataType).Append(System.Data.SqlTypes.SqlDecimal.Parse("123456789012.123456789012345678")).Build();
        var refusal = await Assert.ThrowsAsync<ArrowValueException>(
            () => guarded.WriteRecordBatchAsync(new RecordBatch(new Schema([wide], null), [array], 1)).AsTask());

        Assert.Equal("v", refusal.Column);
    }

    private static IColumnarDataWriter Guard(TypedWriter writer, Field column)
    {
        var guarded = TargetColumnGuard.Wrap(writer, writer, null, [new PipeColumnInfo(column)]);
        Assert.NotSame(writer, guarded);
        return (IColumnarDataWriter)guarded;
    }

    private static SchemaCompatibilityReport Existing(IReadOnlyList<PipeColumnInfo> columns, int scale)
        => SchemaCompatibilityAnalyzer.Analyze(columns, new TargetSchemaInfo(
            columns.Select(c => new TargetColumnInfo(c.Name, $"DECIMAL(10,{scale})", typeof(decimal), true, false, false, Precision: 10, Scale: scale)).ToList(),
            true, 1, null, null));

    private static RecordBatch Decimals(Decimal128Type type, params decimal[] values)
    {
        var builder = new Decimal128Array.Builder(type);
        foreach (var value in values) builder.Append(value);
        return new RecordBatch(new Schema([new Field("d", type, true)], null), [builder.Build()], values.Length);
    }

    private static RecordBatch Moments(TimestampType type, long count)
    {
        var array = new TimestampArray(new ArrayData(type, 1, 0, 0, [ArrowBuffer.Empty, new ArrowBuffer.Builder<long>().Append(count).Build()]));
        return new RecordBatch(new Schema([new Field("t", type, true)], null), [array], 1);
    }

    private class TypedWriter : IColumnarDataWriter, IHoldsDeclaredColumns
    {
        public int Rows { get; private set; }

        public ValueTask WriteRecordBatchAsync(RecordBatch batch, CancellationToken ct = default)
        {
            Rows += batch.Length;
            batch.Dispose();
            return ValueTask.CompletedTask;
        }

        public ValueTask InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask CompleteAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask ExecuteCommandAsync(string command, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class UntypedWriter : IColumnarDataWriter
    {
        public ValueTask WriteRecordBatchAsync(RecordBatch batch, CancellationToken ct = default) { batch.Dispose(); return ValueTask.CompletedTask; }
        public ValueTask InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask CompleteAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask ExecuteCommandAsync(string command, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class TypedRowWriter : IRowDataWriter, IHoldsDeclaredColumns
    {
        public ValueTask WriteBatchAsync(IReadOnlyList<object?[]> rows, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask CompleteAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask ExecuteCommandAsync(string command, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
