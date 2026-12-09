using Apache.Arrow;
using Apache.Arrow.Types;
using AwesomeAssertions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Tests.Helpers;
using DtPipe.Tests.Shared;
using Xunit;

namespace DtPipe.Tests.Unit.Core;

/// <summary>
/// A dictionary decoded where a reader hands it over holds, at each row, the bytes its dictionary stores
/// at that row's index: nanoseconds and decimals wider than <see cref="decimal"/> included.
/// </summary>
public class ArrowDictionariesTests
{
    [Theory]
    [InlineData("timestamp[ns]")]
    [InlineData("decimal128(38,0)")]
    [InlineData("decimal256(76,0)")]
    public void Decode_GathersEachValueAsTheDictionaryStoresIt(string typeName)
    {
        var valueType = StoredValues.Named(typeName);
        var values = StoredValues.Column(valueType, 4);
        var indices = new Int32Array.Builder().Append(3).Append(0).AppendNull().Append(1).Append(0).Build();
        var schema = new Schema([new Field("v", new DictionaryType(Int32Type.Default, valueType, false), true)], null);
        var batch = new RecordBatch(schema, [new DictionaryArray((DictionaryType)schema.GetFieldByIndex(0).DataType, indices, values)], 5);
        string[] expected = [StoredValues.Stored(values, 3), StoredValues.Stored(values, 0), "null", StoredValues.Stored(values, 1), StoredValues.Stored(values, 0)];

        var decodedSchema = ArrowDictionaries.Decode(schema);
        using var decoded = ArrowDictionaries.Decode(batch, decodedSchema);

        decodedSchema.GetFieldByIndex(0).DataType.Should().BeSameAs(valueType);
        ArrowBatchAssert.AssertBatchMatchesSchema(decoded);
        Enumerable.Range(0, decoded.Length).Select(row => StoredValues.Stored(decoded.Column(0), row)).Should().Equal(expected);
    }

    /// <summary>
    /// What decides whether a dictionary is decoded is whether its values can be gathered, not whether a
    /// builder exists for them: half floats have no builder and are decoded, large strings are decoded,
    /// string views are not gathered and stay encoded.
    /// </summary>
    [Fact]
    public void Decode_DecodesTheDictionariesWhoseValuesCanBeGathered()
    {
        var halves = new DictionaryType(Int32Type.Default, HalfFloatType.Default, false);
        var largeText = new DictionaryType(Int32Type.Default, LargeStringType.Default, false);
        var viewText = new DictionaryType(Int32Type.Default, StringViewType.Default, false);
        var schema = new Schema([new Field("h", halves, true), new Field("t", largeText, true), new Field("v", viewText, true)], null);
        var batch = new RecordBatch(schema,
        [
            new DictionaryArray(halves, new Int32Array.Builder().Append(1).Append(0).Build(), new HalfFloatArray.Builder().Append((Half)1.5).Append((Half)(-2)).Build()),
            new DictionaryArray(largeText, new Int32Array.Builder().Append(1).Append(0).Build(), new LargeStringArray.Builder().Append("x").Append("y").Build()),
            new DictionaryArray(viewText, new Int32Array.Builder().Append(0).Append(0).Build(), new StringViewArray.Builder().Append("z").Build()),
        ], 2);

        var decodedSchema = ArrowDictionaries.Decode(schema);
        using var decoded = ArrowDictionaries.Decode(batch, decodedSchema);

        decodedSchema.GetFieldByIndex(0).DataType.Should().BeOfType<HalfFloatType>();
        decodedSchema.GetFieldByIndex(1).DataType.Should().BeOfType<LargeStringType>();
        decodedSchema.GetFieldByIndex(2).DataType.Should().BeSameAs(viewText);
        ArrowBatchAssert.AssertBatchMatchesSchema(decoded);
        ((HalfFloatArray)decoded.Column(0)).GetValue(0).Should().Be((Half)(-2));
        ((HalfFloatArray)decoded.Column(0)).GetValue(1).Should().Be((Half)1.5);
        Enumerable.Range(0, 2).Select(row => ((LargeStringArray)decoded.Column(1)).GetString(row)).Should().Equal("y", "x");
    }

    [Fact]
    public void Decode_HandsOnABatchThatOwnsWhatItHolds_ThePoolEndsAtZero()
    {
        var pool = new TrackingMemoryPool();
        var type = new DictionaryType(Int32Type.Default, StringType.Default, false);
        var schema = new Schema([new Field("id", Int32Type.Default, true), new Field("tag", type, true)], null);
        var batch = new RecordBatch(schema,
        [
            new Int32Array.Builder().Append(1).Append(2).Build(pool),
            new DictionaryArray(type, new Int32Array.Builder().Append(1).Append(0).Build(pool), new StringArray.Builder().Append("a").Append("b").Build(pool)),
        ], 2);

        var decoded = ArrowDictionaries.Decode(batch, ArrowDictionaries.Decode(schema));

        ((Int32Array)decoded.Column(0)).Values.ToArray().Should().Equal(1, 2);
        var tags = (StringArray)decoded.Column(1);
        Enumerable.Range(0, 2).Select(row => tags.GetString(row)).Should().Equal("b", "a");
        decoded.Dispose();
        pool.ActiveAllocations.Should().Be(0);
    }
}
