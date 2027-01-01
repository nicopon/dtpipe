using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using AwesomeAssertions;
using DtPipe.Tests.Helpers;
using DtPipe.Tests.Unit.Conformance;
using Xunit;

namespace DtPipe.Tests.Unit.Core;

/// <summary>
/// The slice <c>--limit</c>, a plain unnest and the writers cut from a column: a view over the same buffers, which covers the cells it
/// names and stays readable once the array it was cut from is disposed.
/// </summary>
public class ArrowSliceTests
{
    [Fact]
    public void SliceShared_OfText_IsAViewThatOutlivesTheArrayItWasCutFrom()
    {
        // Multi-byte on purpose, with an empty string and a null: a wrong offset lands on the middle of a character or on a neighbour.
        var pool = new TrackingMemoryPool();
        var builder = new StringArray.Builder();
        foreach (var text in new[] { "café", null, "", "naïve 😀 日本語", "plain", "😀", "Ünï" })
        {
            if (text is null) builder.AppendNull();
            else builder.Append(text);
        }
        var source = builder.Build(pool);

        var slice = (StringArray)ArrowArrayFactory.SliceShared(source, 2, 4);
        source.Dispose();

        pool.ActiveAllocations.Should().BeGreaterThan(0, "the view still holds the buffers");
        Enumerable.Range(0, slice.Length).Select(i => slice.GetString(i)).Should().Equal("", "naïve 😀 日本語", "plain", "😀");

        slice.Dispose();
        pool.ActiveAllocations.Should().Be(0);
    }

    public static TheoryData<string> CatalogueCases()
    {
        var names = new TheoryData<string>();
        foreach (var @case in ArrowTypeCases.All) names.Add(@case.Name);
        return names;
    }

    /// <summary>Every Arrow type the catalogue holds, the ones no builder or reader names included.</summary>
    [Theory]
    [MemberData(nameof(CatalogueCases))]
    public void SliceShared_CoversTheCellsItNames_ForEveryType(string name)
    {
        var @case = ArrowTypeCases.Named(name);
        var source = @case.Build();
        bool readable = ArrowTypeMap.HasValueReading(source.Data.DataType);
        var expected = readable ? Describe(source, @case.Field) : [];
        var expectedNulls = Enumerable.Range(0, source.Length).Select(source.IsNull).ToArray();

        var whole = ArrowArrayFactory.SliceShared(source, 0, source.Length);
        var tail = ArrowArrayFactory.SliceShared(source, 1, source.Length - 1);
        source.Dispose();

        whole.Length.Should().Be(expectedNulls.Length);
        tail.Length.Should().Be(expectedNulls.Length - 1);
        Enumerable.Range(0, whole.Length).Select(whole.IsNull).Should().Equal(expectedNulls);
        Enumerable.Range(0, tail.Length).Select(tail.IsNull).Should().Equal(expectedNulls.Skip(1));
        if (readable)
        {
            Describe(whole, @case.Field).Should().Equal(expected);
            Describe(tail, @case.Field).Should().Equal(expected.Skip(1));
        }

        whole.Dispose();
        tail.Dispose();
    }

    private static readonly JsonSerializerOptions Json = new() { NumberHandling = System.Text.Json.Serialization.JsonNumberHandling.AllowNamedFloatingPointLiterals };

    private static string[] Describe(IArrowArray array, Field field)
    {
        var read = ArrowTypeMap.CompileValueReader(array, field);
        return Enumerable.Range(0, array.Length).Select(i =>
        {
            var value = read(i);
            try { return JsonSerializer.Serialize(value, Json); }
            catch (NotSupportedException) { return value?.ToString() ?? "null"; }
        }).ToArray();
    }
}
