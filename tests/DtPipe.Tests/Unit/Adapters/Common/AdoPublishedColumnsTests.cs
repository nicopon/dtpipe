using System.Data;
using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DtPipe.Adapters.Common;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.Common;

/// <summary>
/// The batches of an ADO reader carry the columns it publishes, by their rank, whatever its driver says of them: a decimal the source
/// declares a width for keeps it, and one that declares none keeps the default.
/// </summary>
public class AdoPublishedColumnsTests
{
    [Theory]
    [InlineData(18, 9)]
    [InlineData(10, 2)]
    [InlineData(38, 0)]
    [InlineData(38, 5)]
    public async Task A_Declared_Decimal_Keeps_Its_Width(int precision, int scale)
        => Assert.Equal((precision, scale), Shape(await TypeReadAsync(typeof(decimal), precision, scale)));

    [Theory]
    [InlineData(null, null)]
    [InlineData(null, 2)]
    [InlineData(10, null)]
    [InlineData(39, 2)]
    [InlineData(10, 11)]
    [InlineData(10, -1)]
    public async Task A_Decimal_Without_A_Usable_Declaration_Keeps_The_Default(int? precision, int? scale)
        => Assert.Equal(Shape(ArrowTypeMap.DefaultDecimalType), Shape(await TypeReadAsync(typeof(decimal), precision, scale)));

    [Fact]
    public async Task A_Column_Of_Another_Type_Is_Unaffected_By_A_Declared_Width()
        => Assert.IsType<Int64Type>(await TypeReadAsync(typeof(long), 10, 0));

    [Fact]
    public async Task Two_Columns_Of_One_Name_Each_Keep_Their_Own_Type()
    {
        var read = await ReadAsync(typeof(decimal),
            new PipeColumnInfo("a", typeof(decimal), true, Precision: 10, Scale: 2),
            new PipeColumnInfo("a", typeof(decimal), true));

        Assert.Equal([(10, 2), Shape(ArrowTypeMap.DefaultDecimalType)], read.FieldsList.Select(f => Shape(f.DataType)));
    }

    /// <summary>ODP.NET reports NUMBER(10,2) as a double; the reader publishes a decimal.</summary>
    [Fact]
    public async Task The_Published_Type_Wins_Over_The_Driver_One()
    {
        var read = await ReadAsync(typeof(double), new PipeColumnInfo("n", typeof(decimal), true, Precision: 10, Scale: 2));

        Assert.Equal((10, 2), Shape(read.GetFieldByIndex(0).DataType));
    }

    /// <summary>A column published as text (<see cref="object"/>) keeps its mark in its batches: a contract taken over rows is the one taken over none.</summary>
    [Fact]
    public async Task A_Column_Keeps_The_Marks_Of_Its_Published_Field()
        => Assert.True(PipeColumnInfo.IsDeclaredText((await ReadAsync(typeof(object), new PipeColumnInfo("v", typeof(object), true))).GetFieldByIndex(0)));

    private static (int Precision, int Scale) Shape(IArrowType type)
        => type is Decimal128Type d ? (d.Precision, d.Scale) : throw new InvalidOperationException(type.Name);

    private static async Task<IArrowType> TypeReadAsync(Type clr, int? precision, int? scale)
        => (await ReadAsync(clr, new PipeColumnInfo("c", clr, true, Precision: precision, Scale: scale))).GetFieldByIndex(0).DataType;

    // The schema of the batch a reader that publishes these columns hands over for a row of nulls, its driver giving each the type `driver`.
    private static async Task<Schema> ReadAsync(Type driver, params PipeColumnInfo[] published)
    {
        await using var reader = new ProbeReader(driver, published);
        await reader.OpenAsync();
        await foreach (var batch in reader.ReadRecordBatchesAsync())
            using (batch) return batch.Schema;
        throw new InvalidOperationException("The reader handed over no batch.");
    }

    private sealed class ProbeReader(Type driver, PipeColumnInfo[] published) : AdoColumnarReader
    {
        public override Task OpenAsync(CancellationToken ct = default)
        {
            var table = new DataTable();
            for (var i = 0; i < published.Length; i++) table.Columns.Add($"c{i}", driver);
            table.Rows.Add(table.NewRow());

            Reader = table.CreateDataReader();
            Publish(published);
            return Task.CompletedTask;
        }
    }
}
