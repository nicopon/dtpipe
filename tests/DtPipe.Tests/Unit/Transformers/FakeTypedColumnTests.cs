using System.Globalization;
using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Tests.Shared;
using DtPipe.Transformers.Arrow.Fake;
using Xunit;

namespace DtPipe.Tests.Unit.Transformers;

/// <summary>
/// <c>--fake</c> over a column that exists keeps the column's type: the generator's value is converted by the
/// table every step shares, or refused naming the column and the generator. Each cell compares the value under
/// the typed column with the same generator's value under a column of its own type, at the same seed and row,
/// so what is held is the conversion and not a number a generator may change.
/// </summary>
public class FakeTypedColumnTests
{
    private const int Rows = 64;

    public static TheoryData<string, Type, Type, Func<object, object>> Conversions() => new()
    {
        { "finance.amount", typeof(decimal), typeof(double), v => (double)(decimal)v },
        { "random.number", typeof(int), typeof(double), v => (double)(int)v },
        { "random.number", typeof(int), typeof(long), v => (long)(int)v },
        { "random.bool", typeof(bool), typeof(int), v => (bool)v ? 1 : 0 },
        { "address.latitude", typeof(double), typeof(decimal), v => decimal.Parse(((double)v).ToString("R", CultureInfo.InvariantCulture), NumberStyles.Float, CultureInfo.InvariantCulture) },
        // A text under a typed column reads as the column's type hint reads it.
        { "address.buildingnumber", typeof(string), typeof(int), v => int.Parse((string)v, CultureInfo.InvariantCulture) },
        // Under a text column, one invariant spelling.
        { "random.number", typeof(int), typeof(string), v => ((int)v).ToString(CultureInfo.InvariantCulture) },
        // An amount's text keeps its cents, which a decimal column with no declared scale reads without.
        { "finance.amount", typeof(decimal), typeof(string), v => ((decimal)v).ToString("F2", CultureInfo.InvariantCulture) },
        { "date.past", typeof(DateTime), typeof(string), v => ((DateTime)v).ToString("O", CultureInfo.InvariantCulture) },
        { "random.uuid", typeof(Guid), typeof(string), v => ((Guid)v).ToString("D") },
    };

    [Theory]
    [MemberData(nameof(Conversions))]
    public async Task A_Generator_Value_Takes_The_Type_Of_The_Column(string generator, Type native, Type column, Func<object, object> convert)
    {
        var own = await Generate(generator, native);
        var typed = await Generate(generator, column);

        Assert.Equal(own.Select(v => v is null ? null : convert(v)), typed);
    }

    [Fact]
    public async Task A_Template_Text_Under_An_Integer_Column_Reads_As_An_Integer()
    {
        var typed = await Generate("{Id}0", typeof(int));

        Assert.Equal(Enumerable.Range(0, Rows).Select(i => (object?)(i * 10)), typed);
    }

    public static TheoryData<string, Type, int?, int?> Refusals() => new()
    {
        // A boolean becomes 0 or 1 under an integer only.
        { "random.bool", typeof(double), null, null },
        // A UUID is no number: its sixteen bytes are not a decimal's.
        { "random.uuid", typeof(decimal), null, null },
        // Amounts carry cents: a column without decimals cannot hold them.
        { "finance.amount", typeof(decimal), 10, 0 },
        { "address.city", typeof(int), null, null },
        { "date.past", typeof(int), null, null },
    };

    [Theory]
    [MemberData(nameof(Refusals))]
    public async Task A_Value_The_Column_Cannot_Take_Is_Refused_Naming_The_Column_And_The_Generator(string generator, Type column, int? precision, int? scale)
    {
        var refusal = await Assert.ThrowsAsync<InvalidOperationException>(() => Generate(generator, column, precision, scale));

        Assert.Contains("column 'v'", refusal.Message);
        Assert.Contains($"\"v:{generator}\"", refusal.Message);
    }

    /// <summary>The cells <c>--fake "v:…"</c> writes over a column <c>v</c> of <paramref name="type"/>, beside an <c>Id</c> of 0, 1, …</summary>
    private static async Task<List<object?>> Generate(string mapping, Type type, int? precision = null, int? scale = null)
    {
        var columns = new List<PipeColumnInfo> { new("Id", typeof(int), false), new("v", type, true, Precision: precision, Scale: scale) };
        var transformer = new FakeDataTransformer(new FakeOptions { Fake = [$"v:{mapping}"], Seed = 1 });
        await transformer.InitializeAsync(columns);

        var schema = new Schema(columns.Select(c => ArrowTypeMapper.GetField(c.Name, c.ClrType, c.IsNullable, c.Precision, c.Scale)), null);
        var rows = Enumerable.Range(0, Rows).Select(i => (IReadOnlyList<object?>)new object?[] { i, null });
        using var batch = ArrowRowConverter.ToRecordBatch(schema, rows, Rows);
        using var output = await transformer.TransformBatchAsync(batch);

        ArrowBatchAssert.AssertBatchMatchesSchema(output!);
        var field = output!.Schema.GetFieldByName("v");
        var read = ArrowTypeMap.CompileValueReader(output.Column(output.Schema.GetFieldIndex("v")), field);
        return Enumerable.Range(0, output.Length).Select(i => read(i)).ToList();
    }
}
