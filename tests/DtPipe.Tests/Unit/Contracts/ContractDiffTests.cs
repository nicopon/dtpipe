using Apache.Arrow;
using Apache.Arrow.Types;
using DtPipe.Contracts;
using DtPipe.Core.Models;
using Xunit;

namespace DtPipe.Tests.Unit.Contracts;

/// <summary>
/// The diff's rules, one test each.
///
/// <para>
/// It answers one question — <i>does the new contract still satisfy a consumer the old one
/// satisfied?</i> — and the question is not symmetric. Every case below fixes which side of the
/// asymmetry a change falls on, because getting one backwards is invisible: the command still
/// prints a table and still exits with a code, just the wrong one.
/// </para>
/// </summary>
public class ContractDiffTests
{
    private static Schema Of(params Field[] fields) => new(fields, null);

    private static Field F(string name, IArrowType type, bool nullable = true,
                           IReadOnlyDictionary<string, string>? metadata = null)
        => new(name, type, nullable, metadata);

    private static ContractChange Single(Schema before, Schema after)
        => Assert.Single(ContractDiff.Compare(before, after));

    // ── what a consumer survives ─────────────────────────────────────────────

    [Fact]
    public void An_Added_Column_Is_Not_Breaking()
    {
        var change = Single(
            Of(F("id", Int32Type.Default)),
            Of(F("id", Int32Type.Default), F("extra", StringType.Default)));

        Assert.Equal(ContractChangeKind.Added, change.Kind);
        Assert.False(change.Breaking);
        // The fact alone: a reader that accepts no difference shows this text too, where "a consumer ignores it" would be false.
        Assert.Equal("new, utf8", change.Detail);
    }

    [Fact]
    public void Reordering_Is_Not_A_Change_At_All()
    {
        var changes = ContractDiff.Compare(
            Of(F("a", Int32Type.Default), F("b", StringType.Default)),
            Of(F("b", StringType.Default), F("a", Int32Type.Default)));

        Assert.Empty(changes);
    }

    [Fact]
    public void A_Dictionary_Decoded_By_Its_Reader_Is_Not_A_Change()
    {
        var before = Of(F("e", new DictionaryType(Int32Type.Default, StringType.Default, false)));
        var after = Of(F("e", StringType.Default));

        Assert.Empty(ContractDiff.Compare(before, after));
    }

    [Fact]
    public void A_Column_That_Comes_To_Arrive_Dictionary_Encoded_Is_Not_A_Change()
    {
        var before = Of(F("e", StringType.Default));
        var after = Of(F("e", new DictionaryType(Int32Type.Default, StringType.Default, false)));

        Assert.Empty(ContractDiff.Compare(before, after));
    }

    [Fact]
    public void A_Widened_Number_Is_Not_Breaking()
    {
        var change = Single(Of(F("n", Int32Type.Default)), Of(F("n", Int64Type.Default)));

        Assert.Equal(ContractChangeKind.TypeWidened, change.Kind);
        Assert.False(change.Breaking);
    }

    [Theory]
    [InlineData("int8", "int32")]
    [InlineData("uint32", "int64")]
    [InlineData("int32", "int64")]
    [InlineData("int64", "decimal128:19:0")]
    [InlineData("float32", "float64")]
    public void A_Number_Every_Value_Of_Which_Fits_The_New_Type_Is_Widened(string was, string now)
    {
        var change = Single(Of(F("n", Type(was))), Of(F("n", Type(now))));

        Assert.Equal(ContractChangeKind.TypeWidened, change.Kind);
        Assert.False(change.Breaking);
    }

    [Theory]
    [InlineData("int64", "float32")]
    [InlineData("int64", "float64")]
    [InlineData("float64", "float32")]
    [InlineData("float64", "decimal128:10:2")]
    [InlineData("int64", "decimal128:10:2")]
    [InlineData("int32", "uint32")]
    public void A_Number_Some_Value_Of_Which_Does_Not_Fit_The_New_Type_Breaks(string was, string now)
    {
        var change = Single(Of(F("n", Type(was))), Of(F("n", Type(now))));

        Assert.Equal(ContractChangeKind.TypeChanged, change.Kind);
        Assert.True(change.Breaking);
    }

    private static IArrowType Type(string name) => name switch
    {
        "int8" => Int8Type.Default,
        "int32" => Int32Type.Default,
        "int64" => Int64Type.Default,
        "uint32" => UInt32Type.Default,
        "float32" => FloatType.Default,
        "float64" => DoubleType.Default,
        "decimal128:19:0" => new Decimal128Type(19, 0),
        "decimal128:10:2" => new Decimal128Type(10, 2),
        _ => throw new ArgumentOutOfRangeException(nameof(name), name, null)
    };

    [Fact]
    public void A_Producer_That_Stops_Sending_Null_Is_Not_Breaking()
    {
        var change = Single(
            Of(F("id", Int32Type.Default, nullable: true)),
            Of(F("id", Int32Type.Default, nullable: false)));

        Assert.Equal(ContractChangeKind.NullabilityTightened, change.Kind);
        Assert.False(change.Breaking);
    }

    // ── what a consumer does not survive ─────────────────────────────────────

    [Fact]
    public void A_Removed_Column_Is_Breaking()
    {
        var change = Single(
            Of(F("id", Int32Type.Default), F("gone", StringType.Default)),
            Of(F("id", Int32Type.Default)));

        Assert.Equal(ContractChangeKind.Removed, change.Kind);
        Assert.True(change.Breaking);
    }

    /// <summary>A rename is a removal plus an addition, and the diff does not guess otherwise.</summary>
    [Fact]
    public void A_Renamed_Column_Reads_As_Removed_Plus_Added()
    {
        var changes = ContractDiff.Compare(
            Of(F("customer_id", Int32Type.Default)),
            Of(F("client_id", Int32Type.Default)));

        Assert.Equal(2, changes.Count);
        Assert.Contains(changes, c => c.Kind == ContractChangeKind.Removed && c.Breaking);
        Assert.Contains(changes, c => c.Kind == ContractChangeKind.Added && !c.Breaking);
        Assert.False(ContractDiff.IsCompatible(changes));
    }

    [Fact]
    public void A_Narrowed_Type_Is_Breaking()
    {
        var change = Single(Of(F("n", Int64Type.Default)), Of(F("n", Int32Type.Default)));

        Assert.Equal(ContractChangeKind.TypeChanged, change.Kind);
        Assert.True(change.Breaking);
    }

    [Fact]
    public void A_Change_Of_Family_Is_Breaking()
    {
        var change = Single(Of(F("n", Int32Type.Default)), Of(F("n", StringType.Default)));

        Assert.Equal(ContractChangeKind.TypeChanged, change.Kind);
        Assert.True(change.Breaking);
    }

    [Fact]
    public void A_Producer_That_Starts_Sending_Null_Is_Breaking()
    {
        var change = Single(
            Of(F("id", Int32Type.Default, nullable: false)),
            Of(F("id", Int32Type.Default, nullable: true)));

        Assert.Equal(ContractChangeKind.NullabilityRelaxed, change.Kind);
        Assert.True(change.Breaking);
    }

    /// <summary>
    /// Both sides map to <c>decimal</c>, so the numeric lattice alone would call this compatible.
    /// </summary>
    [Fact]
    public void A_Reduced_Precision_Is_Breaking()
    {
        var change = Single(
            Of(F("amount", new Decimal128Type(38, 18))),
            Of(F("amount", new Decimal128Type(9, 2))));

        Assert.Equal(ContractChangeKind.PrecisionReduced, change.Kind);
        Assert.True(change.Breaking);
    }

    [Fact]
    public void A_Widened_Decimal_Is_Not_Breaking()
    {
        var change = Single(
            Of(F("amount", new Decimal128Type(9, 2))),
            Of(F("amount", new Decimal128Type(38, 18))));

        Assert.Equal(ContractChangeKind.TypeWidened, change.Kind);
        Assert.False(change.Breaking);
    }

    /// <summary>
    /// A timestamp's unit follows the widening rule: a finer unit holds every value of a coarser one, short of
    /// nanoseconds, whose range ends near 1677 and 2262.
    /// </summary>
    [Theory]
    [InlineData(TimeUnit.Second, TimeUnit.Microsecond, false)]
    [InlineData(TimeUnit.Microsecond, TimeUnit.Second, true)]
    [InlineData(TimeUnit.Microsecond, TimeUnit.Nanosecond, true)]
    public void A_Timestamp_Unit_Change_Breaks_Unless_The_New_Unit_Holds_Every_Value(TimeUnit before, TimeUnit after, bool breaking)
    {
        var change = Single(
            Of(F("at", new TimestampType(before, "UTC"))),
            Of(F("at", new TimestampType(after, "UTC"))));

        Assert.Equal(breaking ? ContractChangeKind.TypeChanged : ContractChangeKind.TypeWidened, change.Kind);
        Assert.Equal(breaking, change.Breaking);
    }

    /// <summary>
    /// Dropping the zone turns an instant into a wall clock. Both sides are still
    /// <c>timestamp</c>, so nothing but an explicit rule catches it.
    /// </summary>
    [Fact]
    public void Dropping_A_Timestamp_Zone_Is_Breaking()
    {
        var change = Single(
            Of(F("at", new TimestampType(TimeUnit.Microsecond, "UTC"))),
            Of(F("at", new TimestampType(TimeUnit.Microsecond, (string?)null))));

        Assert.Equal(ContractChangeKind.TimezoneChanged, change.Kind);
        Assert.True(change.Breaking);
    }

    /// <summary>
    /// Losing <c>arrow.uuid</c> leaves the same 16 bytes and a consumer that no longer gets a
    /// <c>Guid</c> — the storage is identical, which is exactly why this needs its own rule.
    /// </summary>
    [Fact]
    public void Dropping_An_Extension_Type_Is_Breaking()
    {
        var uuid = new Dictionary<string, string> { ["ARROW:extension:name"] = "arrow.uuid" };
        var changes = ContractDiff.Compare(
            Of(F("id", new FixedSizeBinaryType(16), metadata: uuid)),
            Of(F("id", new FixedSizeBinaryType(16))));

        var change = Assert.Single(changes);
        Assert.Equal(ContractChangeKind.ExtensionRemoved, change.Kind);
        Assert.True(change.Breaking);
    }

    // ── inside a nested type ─────────────────────────────────────────────────

    [Fact]
    public void A_Struct_Field_That_Disappears_Is_Breaking_And_Named_By_Its_Path()
    {
        var change = Single(
            Of(F("address", new StructType([F("city", StringType.Default), F("zip", StringType.Default)]))),
            Of(F("address", new StructType([F("city", StringType.Default)]))));

        Assert.Equal(("address.zip", ContractChangeKind.Removed, true), (change.Column, change.Kind, change.Breaking));
    }

    /// <summary>The element is compared by the widening rule of a column, and what each producer calls it is no change.</summary>
    [Fact]
    public void A_List_Element_That_Widens_Is_Not_Breaking_Whatever_Its_Name()
    {
        var change = Single(
            Of(F("tags", new ListType(F("item", Int32Type.Default)))),
            Of(F("tags", new ListType(F("element", Int64Type.Default)))));

        Assert.Equal(("tags[]", ContractChangeKind.TypeWidened, false), (change.Column, change.Kind, change.Breaking));
    }

    [Fact]
    public void Two_Structs_Of_The_Same_Fields_Are_Not_A_Change_Whatever_Their_Order()
    {
        Assert.Empty(ContractDiff.Compare(
            Of(F("a", new StructType([F("id", Int32Type.Default), F("ID", StringType.Default)]))),
            Of(F("a", new StructType([F("ID", StringType.Default), F("id", Int32Type.Default)])))));
    }

    // ── the verdict ──────────────────────────────────────────────────────────

    [Fact]
    public void An_Unchanged_Contract_Has_Nothing_To_Report()
    {
        var schema = Of(F("id", Int32Type.Default), F("label", StringType.Default));
        Assert.Empty(ContractDiff.Compare(schema, schema));
        Assert.True(ContractDiff.IsCompatible(ContractDiff.Compare(schema, schema)));
    }

    [Fact]
    public void One_Breaking_Change_Among_Harmless_Ones_Decides()
    {
        var changes = ContractDiff.Compare(
            Of(F("id", Int32Type.Default), F("gone", StringType.Default)),
            Of(F("id", Int64Type.Default), F("added", StringType.Default)));

        Assert.False(ContractDiff.IsCompatible(changes));
    }

    // ── a type no row gave ───────────────────────────────────────────────────

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void A_Type_Its_Source_Reads_Off_The_Rows_And_No_Row_Gave_Is_Not_Judged(bool emptied)
    {
        var filled = Of(F("n", Int64Type.Default), F("kept", StringType.Default));
        var empty = Of(PipeColumnInfo.UnseenType(F("n", BinaryType.Default)), F("kept", StringType.Default));

        Assert.Empty(emptied ? ContractDiff.Compare(filled, empty) : ContractDiff.Compare(empty, filled));
    }

    [Fact]
    public void A_Column_No_Row_Typed_Is_Still_Judged_By_Its_Name()
    {
        var change = Single(Of(PipeColumnInfo.UnseenType(F("n", BinaryType.Default))), Of(F("m", Int64Type.Default), F("n2", Int64Type.Default)),
            ContractChangeKind.Removed);

        Assert.Equal("n", change.Column);
        Assert.True(change.Breaking);
    }

    private static ContractChange Single(Schema before, Schema after, ContractChangeKind kind)
        => Assert.Single(ContractDiff.Compare(before, after), c => c.Kind == kind);
}
