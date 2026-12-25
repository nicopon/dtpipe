using Apache.Arrow;
using Apache.Arrow.Types;
using DtPipe.Adapters.Shared.Infrastructure;
using DtPipe.Engine;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.Common;

/// <summary>
/// A struct two of whose fields share a name, case ignored, reads as a dictionary that keeps one of them:
/// every gate refuses it from the schema alone, rows or none, wherever it is nested, naming both fields and
/// offering no type instead, since a cast to text keeps the collision.
/// </summary>
public class ColumnTypeRefusalsTests
{
    private static readonly StructType Collision = new([new Field("a", Int32Type.Default, true), new Field("A", StringType.Default, true)]);

    public static TheoryData<string> Holders() => new() { "struct", "list of struct", "struct in struct", "map to struct" };

    private static IArrowType Holder(string name) => name switch
    {
        "struct" => Collision,
        "list of struct" => new ListType(new Field("item", Collision, true)),
        "struct in struct" => new StructType([new Field("inner", Collision, true)]),
        _ => new MapType(new Field("key", StringType.Default, false), new Field("value", Collision, true)),
    };

    [Theory]
    [MemberData(nameof(Holders))]
    public void A_Struct_With_Two_Fields_Of_One_Name_Case_Ignored_Is_Refused_From_The_Schema_With_Its_Cause(string holder)
    {
        // A writer that accepts every type with a reading: the refusal comes from the type alone.
        var refusals = ColumnTypeRefusals.Collect(new Schema([new Field("payload", Holder(holder), true)], null), _ => null);

        var refusal = Assert.Single(refusals);
        Assert.Equal("payload", refusal.Received.Name);
        Assert.Empty(refusal.Accepted);
        Assert.Equal("fields 'a' and 'A' have the same name, case ignored: rename one of them at the source", refusal.Cause);
    }

    [Fact]
    public void A_Struct_Whose_Fields_Differ_Beyond_Case_Is_Accepted()
    {
        var distinct = new StructType([new Field("a", Int32Type.Default, true), new Field("b", StringType.Default, true)]);

        Assert.Empty(ColumnTypeRefusals.Collect(new Schema([new Field("payload", distinct, true)], null), _ => null));
    }

    [Fact]
    public void The_Advice_Names_The_Cause_And_Offers_No_Cast()
    {
        var refusals = ColumnTypeRefusals.Collect(new Schema([new Field("payload", Collision, true)], null), _ => null);

        Assert.Equal(
            "The pg writer cannot write this column as it arrives, and nothing was written:" + Environment.NewLine +
            "  'payload': struct<a: int32, A: utf8>; fields 'a' and 'A' have the same name, case ignored: rename one of them at the source.",
            ColumnTypeAdvice.Compose("pg", refusals));
    }
}
