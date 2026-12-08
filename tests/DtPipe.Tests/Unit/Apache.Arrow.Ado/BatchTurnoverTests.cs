using System;
using System.Collections.Generic;
using System.Data;
using System.Linq;
using Apache.Arrow;
using Apache.Arrow.Ado;
using Apache.Arrow.Serialization.Mapping;
using Xunit;

namespace DtPipe.Tests.Unit.ApacheArrowAdo;

/// <summary>
/// <see cref="AdoToArrow"/> fills the same consumers batch after batch: a batch already handed over keeps
/// its values and its nulls while the next ones are read.
/// </summary>
public class BatchTurnoverTests
{
    [Fact]
    public void A_Batch_Keeps_Its_Values_Once_The_Next_Ones_Are_Read()
    {
        using var table = TableOfEveryDefaultConsumer(rows: 7);

        var whole = ReadAll(table, batchSize: 100);
        var inPairs = ReadAll(table, batchSize: 2);
        try
        {
            Assert.Single(whole);
            Assert.Equal([2, 2, 2, 1], inPairs.Select(b => b.Length));

            int row = 0;
            foreach (var batch in inPairs)
            {
                for (int i = 0; i < batch.Length; i++, row++)
                {
                    for (int c = 0; c < batch.ColumnCount; c++)
                    {
                        var field = batch.Schema.GetFieldByIndex(c);
                        Assert.Equal(
                            ArrowTypeMap.GetValue(whole[0].Column(c), row, field),
                            ArrowTypeMap.GetValue(batch.Column(c), i, field));
                    }
                }
            }
        }
        finally
        {
            foreach (var batch in whole.Concat(inPairs)) batch.Dispose();
        }
    }

    [Fact]
    public void A_Byte_Bound_Counts_Each_Batch_From_Zero()
    {
        using var table = new DataTable();
        table.Columns.Add("s", typeof(string));
        for (int i = 0; i < 6; i++) table.Rows.Add("0123456789");

        var config = new AdoToArrowConfigBuilder().SetTargetBatchSize(100).SetMaxBatchBytes(20).Build();
        using var reader = table.CreateDataReader();
        var batches = AdoToArrow.ReadToArrowBatches(reader, config).ToList();

        // Each row weighs 4 offset bytes and 10 payload bytes: the second row crosses 20 in every batch.
        Assert.Equal([2, 2, 2], batches.Select(b => b.Length));
        foreach (var batch in batches) batch.Dispose();
    }

    private static List<RecordBatch> ReadAll(DataTable table, int batchSize)
    {
        var config = new AdoToArrowConfigBuilder().SetTargetBatchSize(batchSize).Build();
        using var reader = table.CreateDataReader();
        return AdoToArrow.ReadToArrowBatches(reader, config).ToList();
    }

    /// <summary>One column per CLR type the default resolver gives a default consumer, nulls spread across batches.</summary>
    private static DataTable TableOfEveryDefaultConsumer(int rows)
    {
        var table = new DataTable();
        table.Columns.Add("b", typeof(bool));
        table.Columns.Add("i16", typeof(short));
        table.Columns.Add("i32", typeof(int));
        table.Columns.Add("i64", typeof(long));
        table.Columns.Add("f32", typeof(float));
        table.Columns.Add("f64", typeof(double));
        table.Columns.Add("dec", typeof(decimal));
        table.Columns.Add("s", typeof(string));
        table.Columns.Add("bin", typeof(byte[]));
        table.Columns.Add("ts", typeof(DateTime));
        table.Columns.Add("tstz", typeof(DateTimeOffset));
        table.Columns.Add("span", typeof(TimeSpan));

        var epoch = new DateTime(2024, 2, 29, 23, 59, 58, DateTimeKind.Unspecified);
        for (int r = 0; r < rows; r++)
        {
            var values = new object?[]
            {
                r % 2 == 0,
                (short)(r * 3 - 7),
                r * 1_000 - 3,
                (long)r << 40,
                r / 3f,
                r * 1.25,
                r * 10.125m,
                r % 2 == 0 ? new string('é', r) : $"row {r}",
                Enumerable.Range(0, r).Select(b => (byte)(b * 31)).ToArray(),
                epoch.AddSeconds(r * 3_601),
                new DateTimeOffset(epoch.AddMinutes(r * 61), TimeSpan.FromHours(r - 3)),
                TimeSpan.FromMilliseconds(r * 123_456),
            };
            // Each row holds a null in a different column, so every batch of two holds one where the last did not.
            values[(r * 5) % values.Length] = DBNull.Value;
            table.Rows.Add(values);
        }
        return table;
    }
}
