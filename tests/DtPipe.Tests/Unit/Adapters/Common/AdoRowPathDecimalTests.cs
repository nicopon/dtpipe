using System.Data;
using Apache.Arrow;
using Apache.Arrow.Ado;
using DtPipe.Adapters.Common;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.Common;

/// <summary>
/// The row path of an ADO reader (<see cref="AdoColumnarReader.ReadBatchesAsync"/>), which no pipeline of
/// the command line reaches and the MCP inspection reads, reads a declared decimal as its columnar path
/// does: at the column's scale, bare when it declares none, and refuses by column name what a batch refuses.
/// </summary>
public class AdoRowPathDecimalTests
{
    private static readonly PipeColumnInfo[] Declared =
    [
        new("price", typeof(decimal), true, Precision: 10, Scale: 2),
        new("ratio", typeof(decimal), true),
    ];

    [Fact]
    public async Task A_Declared_Decimal_Reads_At_Its_Scale_And_An_Undeclared_One_Bare_On_Both_Paths()
    {
        object[][] rows = [[1.5m, 1.50m], [12345678.99m, 0.000m]];

        var byRow = (await ReadRowsAsync(rows)).Select(r => r.Select(Spell).ToArray()).ToArray();
        var byBatch = await ReadColumnsAsync(rows);

        Assert.Equal([["1.50", "1.5"], ["12345678.99", "0"]], byRow);
        Assert.Equal(byRow, byBatch);
    }

    [Theory]
    [InlineData(1.234)]
    [InlineData(123456789.5)]
    public async Task A_Value_Past_The_Declared_Width_Is_Refused_By_Its_Column_On_The_Row_Path(double value)
    {
        var refusal = await Assert.ThrowsAsync<ColumnValueRefusedException>(() => ReadRowsAsync([[(decimal)value, 1m]]));

        Assert.Contains("'price'", refusal.Message);
        Assert.Contains("Record 1", refusal.Message);
    }

    private static string Spell(object? value) => value is decimal d ? d.ToString(System.Globalization.CultureInfo.InvariantCulture) : $"{value}";

    private static async Task<List<object?[]>> ReadRowsAsync(object[][] rows)
    {
        await using var reader = new ProbeReader(rows);
        await reader.OpenAsync();
        var read = new List<object?[]>();
        await foreach (var batch in reader.ReadBatchesAsync(10))
            read.AddRange(batch.ToArray());
        return read;
    }

    private static async Task<string[][]> ReadColumnsAsync(object[][] rows)
    {
        await using var reader = new ProbeReader(rows);
        await reader.OpenAsync();
        var read = new List<string[]>();
        await foreach (var batch in reader.ReadRecordBatchesAsync())
        {
            using (batch)
            {
                for (int row = 0; row < batch.Length; row++)
                    read.Add(Enumerable.Range(0, batch.ColumnCount)
                        .Select(c => Spell(ArrowTypeMapper.GetValueForField(batch.Column(c), batch.Schema.GetFieldByIndex(c), row)))
                        .ToArray());
            }
        }
        return [.. read];
    }

    // An ADO reader over an in-memory table, its columns declared as a source declares them.
    private sealed class ProbeReader(object[][] rows) : AdoColumnarReader
    {
        public override Task OpenAsync(CancellationToken ct = default)
        {
            var table = new DataTable();
            foreach (var column in Declared) table.Columns.Add(column.Name, typeof(decimal));
            foreach (var row in rows) table.Rows.Add(row);

            Reader = table.CreateDataReader();
            Columns = Declared;
            Schema = ArrowSchemaFactory.Create(Columns);
            Config = new AdoToArrowConfigBuilder().SetTypeResolver(DeclaredTypeResolver).SetTargetBatchSize(BatchSize).Build();
            return Task.CompletedTask;
        }
    }
}
