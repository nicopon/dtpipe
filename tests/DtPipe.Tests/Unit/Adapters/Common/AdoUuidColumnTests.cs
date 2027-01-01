using System.Data;
using DtPipe.Adapters.Common;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.Common;

/// <summary>A UUID column of an ADO reader is told by its published field, whatever the engine.</summary>
public class AdoUuidColumnTests
{
    [Fact]
    public async Task A_Uuid_Reads_As_Itself_And_A_Null_As_A_Null()
    {
        var id = Guid.NewGuid();

        Assert.Equal([id, null], await ReadAsync(id, DBNull.Value));
    }

    /// <summary>A value the column cannot hold is refused by its name: written as a null, it was lost in code 0.</summary>
    [Fact]
    public async Task A_Value_That_Is_No_Uuid_Is_Refused_Naming_The_Column()
    {
        var refusal = await Assert.ThrowsAsync<ColumnValueRefusedException>(() => ReadAsync(Guid.NewGuid(), "not a uuid"));

        Assert.Equal("id", refusal.Column);
    }

    private static async Task<object?[]> ReadAsync(params object[] values)
    {
        await using var reader = new ProbeReader(values);
        await reader.OpenAsync();
        var read = new List<object?>();
        await foreach (var batch in reader.ReadRecordBatchesAsync())
        {
            using (batch)
                for (var row = 0; row < batch.Length; row++) read.Add(ArrowRowConverter.ToRow(batch, row)[0]);
        }
        return [.. read];
    }

    private sealed class ProbeReader(object[] values) : AdoColumnarReader
    {
        public override Task OpenAsync(CancellationToken ct = default)
        {
            var table = new DataTable();
            table.Columns.Add("id", typeof(object));
            foreach (var value in values) table.Rows.Add(value);

            Reader = table.CreateDataReader();
            Columns = [new PipeColumnInfo("id", typeof(Guid), true)];
            Schema = ArrowSchemaFactory.Create(Columns);
            Config = DeclaredConversion();
            return Task.CompletedTask;
        }
    }
}
