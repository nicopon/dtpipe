using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using DtPipe.Core.Cursor;
using DtPipe.Tests.Helpers;
using Xunit;
using Moq;
using Apache.Arrow;
using Apache.Arrow.Types;

namespace DtPipe.Tests.Unit.Cursor;

public class FakeDataWriter : IColumnarDataWriter
{
    public bool InitializeCalled { get; private set; }
    public bool WriteBatchCalled { get; private set; }
    public bool CompleteCalled { get; private set; }
    public bool DisposeCalled { get; private set; }

    public IReadOnlyList<PipeColumnInfo>? Columns { get; private set; }
    public List<object?[]> Batches { get; } = new();

    public ValueTask InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default)
    {
        InitializeCalled = true;
        Columns = columns;
        return ValueTask.CompletedTask;
    }

    public ValueTask WriteRecordBatchAsync(RecordBatch batch, CancellationToken ct = default)
    {
        using (batch)
        {
            WriteBatchCalled = true;
            Batches.AddRange(TestBatchBuilder.ToRows(batch));
        }
        return ValueTask.CompletedTask;
    }

    public ValueTask CompleteAsync(CancellationToken ct = default)
    {
        CompleteCalled = true;
        return ValueTask.CompletedTask;
    }

    public ValueTask ExecuteCommandAsync(string command, CancellationToken ct = default)
    {
        return ValueTask.CompletedTask;
    }

    public ValueTask DisposeAsync()
    {
        DisposeCalled = true;
        return ValueTask.CompletedTask;
    }
}

[Collection("console-serial")]
public class CursorTrackingDecoratorTests
{
    [Fact]
    public async Task InitializeAsync_ColumnExists_Succeeds()
    {
        var inner = new FakeDataWriter();
        var decorator = new CursorTrackingColumnarDecorator(inner, "updated_at");

        var columns = new List<PipeColumnInfo>
        {
            new PipeColumnInfo("id", typeof(int), false),
            new PipeColumnInfo("updated_at", typeof(DateTime), false)
        };

        await decorator.InitializeAsync(columns);

        Assert.True(inner.InitializeCalled);
        Assert.Null(decorator.TrackedMaxValue);
    }

    [Fact]
    public async Task InitializeAsync_ColumnMissing_Throws()
    {
        var inner = new FakeDataWriter();
        var decorator = new CursorTrackingColumnarDecorator(inner, "updated_at");

        var columns = new List<PipeColumnInfo>
        {
            new PipeColumnInfo("id", typeof(int), false)
        };

        await Assert.ThrowsAsync<InvalidOperationException>(() => decorator.InitializeAsync(columns).AsTask());
    }

    [Fact]
    public async Task InitializeAsync_ColumnCaseInsensitive_Succeeds()
    {
        var inner = new FakeDataWriter();
        var decorator = new CursorTrackingColumnarDecorator(inner, "updated_at");

        var columns = new List<PipeColumnInfo>
        {
            new PipeColumnInfo("id", typeof(int), false),
            new PipeColumnInfo("Updated_At", typeof(DateTime), false)
        };

        await decorator.InitializeAsync(columns);

        Assert.True(inner.InitializeCalled);
    }

    [Fact]
    public async Task WriteBatchAsync_TracksMaxDateTime()
    {
        var inner = new FakeDataWriter();
        var decorator = new CursorTrackingColumnarDecorator(inner, "updated_at");

        var columns = new List<PipeColumnInfo>
        {
            new PipeColumnInfo("id", typeof(int), false),
            new PipeColumnInfo("updated_at", typeof(DateTime), false)
        };

        await decorator.InitializeAsync(columns);

        var baseTime = new DateTime(2026, 6, 16, 12, 0, 0, DateTimeKind.Utc);

        var batch1 = new List<object?[]>
        {
            new object?[] { 1, baseTime },
            new object?[] { 2, baseTime.AddHours(2) }
        };

        var batch2 = new List<object?[]>
        {
            new object?[] { 3, baseTime.AddHours(1) },
            new object?[] { 4, baseTime.AddHours(5) }
        };

        await decorator.WriteRecordBatchAsync(BatchOf(inner, batch1));
        await decorator.WriteRecordBatchAsync(BatchOf(inner, batch2));

        var max = decorator.TrackedMaxValue;
        Assert.NotNull(max);
        Assert.Equal("updated_at", max.Column);
        Assert.Equal(CursorType.DateTime, max.Type);
        Assert.Equal(baseTime.AddHours(5).ToString("yyyy-MM-ddTHH:mm:ss.fff"), max.Value);
    }

    [Theory]
    [InlineData("2026-01-02T00:00:00.6543210", "2026-01-02T00:00:00.654321")]
    [InlineData("2026-01-02T00:00:00.6543217", "2026-01-02T00:00:00.6543217")]
    [InlineData("2026-01-02T00:00:00.6540000", "2026-01-02T00:00:00.654")]
    [InlineData("2026-01-02T00:00:01.0000000", "2026-01-02T00:00:01.000")]
    public async Task TrackedMaxValue_KeepsEveryDigitTheValueCarries(string seen, string kept)
    {
        var inner = new FakeDataWriter();
        var decorator = new CursorTrackingColumnarDecorator(inner, "updated_at");
        await decorator.InitializeAsync([new PipeColumnInfo(new Field("updated_at", new TimestampType(TimeUnit.Nanosecond, (string?)null), false))]);

        await decorator.WriteRecordBatchAsync(BatchOf(inner, [[DateTime.Parse(seen, System.Globalization.CultureInfo.InvariantCulture)]]));

        Assert.Equal(kept, decorator.TrackedMaxValue!.Value);
    }

    [Theory]
    [InlineData("")]
    [InlineData("en-US")]
    [InlineData("fr-FR")]
    public async Task TrackedMaxValue_RecordsADateAsIsoDate_WhateverTheCulture(string culture)
    {
        var inner = new FakeDataWriter();
        var decorator = new CursorTrackingColumnarDecorator(inner, "n");
        await decorator.InitializeAsync([new PipeColumnInfo("n", typeof(DateOnly), false)]);
        await decorator.WriteRecordBatchAsync(BatchOf(inner, [[new DateOnly(2024, 1, 2)], [new DateOnly(2023, 12, 31)]]));

        var saved = System.Globalization.CultureInfo.CurrentCulture;
        System.Globalization.CultureInfo.CurrentCulture = System.Globalization.CultureInfo.GetCultureInfo(culture);
        try
        {
            var max = decorator.TrackedMaxValue!;
            Assert.Equal("2024-01-02", max.Value);
            Assert.Equal(CursorType.DateTime, max.Type);
        }
        finally
        {
            System.Globalization.CultureInfo.CurrentCulture = saved;
        }
    }

    [Theory]
    [InlineData("")]
    [InlineData("fr-FR")]
    public async Task TrackedMaxValue_RecordsATimeWithItsSecondsAndFraction_WhateverTheCulture(string culture)
    {
        var inner = new FakeDataWriter();
        var decorator = new CursorTrackingColumnarDecorator(inner, "n");
        await decorator.InitializeAsync([new PipeColumnInfo("n", typeof(TimeOnly), false)]);
        await decorator.WriteRecordBatchAsync(BatchOf(inner, [[new TimeOnly(9, 30)], [new TimeOnly(13, 45, 10, 500)]]));

        var saved = System.Globalization.CultureInfo.CurrentCulture;
        System.Globalization.CultureInfo.CurrentCulture = System.Globalization.CultureInfo.GetCultureInfo(culture);
        try
        {
            var max = decorator.TrackedMaxValue!;
            Assert.Equal("13:45:10.500", max.Value);
            Assert.Equal(CursorType.String, max.Type);
        }
        finally
        {
            System.Globalization.CultureInfo.CurrentCulture = saved;
        }
    }

    [Fact]
    public async Task WriteBatchAsync_TracksMaxInt()
    {
        var inner = new FakeDataWriter();
        var decorator = new CursorTrackingColumnarDecorator(inner, "id");

        var columns = new List<PipeColumnInfo>
        {
            new PipeColumnInfo("id", typeof(int), false),
            new PipeColumnInfo("name", typeof(string), true)
        };

        await decorator.InitializeAsync(columns);

        var batch1 = new List<object?[]>
        {
            new object?[] { 10, "Alice" },
            new object?[] { 42, "Bob" }
        };

        var batch2 = new List<object?[]>
        {
            new object?[] { 5, "Charlie" }
        };

        await decorator.WriteRecordBatchAsync(BatchOf(inner, batch1));
        await decorator.WriteRecordBatchAsync(BatchOf(inner, batch2));

        var max = decorator.TrackedMaxValue;
        Assert.NotNull(max);
        Assert.Equal("id", max.Column);
        Assert.Equal(CursorType.Integer, max.Type);
        Assert.Equal("42", max.Value);
    }

    [Fact]
    public async Task WriteBatchAsync_IgnoresNullValues()
    {
        var inner = new FakeDataWriter();
        var decorator = new CursorTrackingColumnarDecorator(inner, "id");

        var columns = new List<PipeColumnInfo>
        {
            new PipeColumnInfo("id", typeof(int?), true)
        };

        await decorator.InitializeAsync(columns);

        var batch = new List<object?[]>
        {
            new object?[] { null },
            new object?[] { 10 },
            new object?[] { DBNull.Value }
        };

        await decorator.WriteRecordBatchAsync(BatchOf(inner, batch));

        var max = decorator.TrackedMaxValue;
        Assert.NotNull(max);
        Assert.Equal("10", max.Value);
    }

    [Fact]
    public async Task WriteBatchAsync_EmptyBatch_NoChange()
    {
        var inner = new FakeDataWriter();
        var decorator = new CursorTrackingColumnarDecorator(inner, "id");

        var columns = new List<PipeColumnInfo>
        {
            new PipeColumnInfo("id", typeof(int), false)
        };

        await decorator.InitializeAsync(columns);
        await decorator.WriteRecordBatchAsync(BatchOf(inner, new List<object?[]>()));

        Assert.Null(decorator.TrackedMaxValue);
    }

    [Fact]
    public async Task WriteBatchAsync_DelegatesToInner()
    {
        var inner = new FakeDataWriter();
        var decorator = new CursorTrackingColumnarDecorator(inner, "id");

        var columns = new List<PipeColumnInfo>
        {
            new PipeColumnInfo("id", typeof(int), false)
        };

        await decorator.InitializeAsync(columns);

        var batch = new List<object?[]>
        {
            new object?[] { 1 }
        };

        await decorator.WriteRecordBatchAsync(BatchOf(inner, batch));

        Assert.True(inner.WriteBatchCalled);
        Assert.Single(inner.Batches);
        Assert.Equal(1, inner.Batches[0][0]);
    }

    [Fact]
    public async Task CompleteAsync_DelegatesToInner()
    {
        var inner = new FakeDataWriter();
        var decorator = new CursorTrackingColumnarDecorator(inner, "id");

        await decorator.CompleteAsync();

        Assert.True(inner.CompleteCalled);
    }

    [Fact]
    public void TrackedMaxValue_IsNull_BeforeAnyWrite()
    {
        var inner = new FakeDataWriter();
        var decorator = new CursorTrackingColumnarDecorator(inner, "id");

        Assert.Null(decorator.TrackedMaxValue);
    }

    [Fact]
    public async Task ColumnarDecorator_TracksMaxFromArrowArray_WithoutRowMaterialization()
    {
        var schema = new Schema.Builder()
            .Field(f => f.Name("id").DataType(Int32Type.Default))
            .Field(f => f.Name("updated_at").DataType(new TimestampType(TimeUnit.Microsecond, "UTC")))
            .Build();

        var ids = new Int32Array.Builder().AppendRange(new[] { 1, 2, 3, 4, 5 }).Build();
        var dates = new TimestampArray.Builder(new TimestampType(TimeUnit.Microsecond, "UTC"))
            .Append(new DateTime(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc))
            .Append(new DateTime(2026, 7, 9, 0, 0, 0, DateTimeKind.Utc))
            .Append(new DateTime(2026, 3, 15, 0, 0, 0, DateTimeKind.Utc))
            .Append(new DateTime(2026, 6, 1, 0, 0, 0, DateTimeKind.Utc))
            .AppendNull()
            .Build();

        var batch = new RecordBatch(schema, new IArrowArray[] { ids, dates }, 5);

        var mockInner = new Mock<IColumnarDataWriter>();
        mockInner.Setup(w => w.WriteRecordBatchAsync(It.IsAny<RecordBatch>(), It.IsAny<CancellationToken>()))
                 .Returns(new ValueTask());

        var columns = new List<PipeColumnInfo>
        {
            new("id", typeof(int), false),
            new("updated_at", typeof(DateTime), true)
        };

        var decorator = new CursorTrackingColumnarDecorator(mockInner.Object, "updated_at");
        await decorator.InitializeAsync(columns);
        await decorator.WriteRecordBatchAsync(batch);

        var tracked = decorator.TrackedMaxValue;
        Assert.NotNull(tracked);
        Assert.Equal("updated_at", tracked.Column);
        Assert.Contains("2026-07-09", tracked.Value);

        mockInner.Verify(w => w.WriteRecordBatchAsync(batch, default), Times.Once);
    }

    // The rows as a batch of the columns the decorator was initialised with, which it handed its writer.
    private static RecordBatch BatchOf(FakeDataWriter inner, IReadOnlyList<object?[]> rows) => rows.ToRecordBatch(inner.Columns!);
}
