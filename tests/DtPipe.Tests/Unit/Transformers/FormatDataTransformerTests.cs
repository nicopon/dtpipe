using DtPipe.Cli.Infrastructure;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Tests.Helpers;
using DtPipe.Transformers.Arrow.Format;
using Apache.Arrow;
using Apache.Arrow.Types;
using AwesomeAssertions;
using Xunit;

namespace DtPipe.Tests.Unit.Transformers;

public class FormatDataTransformerTests
{
    [Fact]
    public async Task Transform_ShouldSubstituteColumnReferences()
    {
        // Arrange
        var options = new FormatOptions { Format = new[] { "FULLNAME:{FIRST} {LAST}" } };
        var transformer = new FormatDataTransformer(options);
        var columns = new List<PipeColumnInfo>
        {
            new("FIRST", typeof(string), true),
            new("LAST", typeof(string), true),
            new("FULLNAME", typeof(string), true)
        };
        var rows = new List<object?[]> { new object?[] { "John", "Doe", "OldName" } };

        // Act
        await transformer.InitializeAsync(columns, TestContext.Current.CancellationToken);
        var result = rows.Select(r => StepRows.TransformOne(transformer, columns, r)).ToList();

        // Assert
        result[0]![2].Should().Be("John Doe");
    }

    [Fact]
    public async Task Transform_ShouldHandleChainedDependencies_TopologicalSort()
    {
        // Arrange
        // C depends on B, B depends on A
        var options = new FormatOptions
        {
            Format = new[]
            {
                "C:{B} Copied",
                "B:{A} Copied"
            }
        };
        var transformer = new FormatDataTransformer(options);
        var columns = new List<PipeColumnInfo>
        {
            new("A", typeof(string), true),
            new("B", typeof(string), true),
            new("C", typeof(string), true)
        };
        // Verify dependency order: B must be processed before C
        // Initial: A="Base", B="Old", C="Old"
        // Step 1 (B): B = "Base Copied"
        // Step 2 (C): C = "Base Copied Copied"
        var rows = new List<object?[]> { new object?[] { "Base", "Old", "Old" } };

        // Act
        await transformer.InitializeAsync(columns, TestContext.Current.CancellationToken);
        var result = rows.Select(r => StepRows.TransformOne(transformer, columns, r)).ToList();

        // Assert
        result[0]![1].Should().Be("Base Copied");
        result[0]![2].Should().Be("Base Copied Copied");
    }

    [Fact]
    public async Task Transform_ShouldFormatWithDirectCopy()
    {
        var options = new FormatOptions { Format = new[] { "COPY:{ORIGINAL}" } };
        var transformer = new FormatDataTransformer(options);
        var columns = new List<PipeColumnInfo>
        {
            new("ORIGINAL", typeof(string), true),
            new("COPY", typeof(string), true)
        };
        var rows = new List<object?[]> { new object?[] { "SourceData", "Old" } };

        await transformer.InitializeAsync(columns, TestContext.Current.CancellationToken);
        var result = rows.Select(r => StepRows.TransformOne(transformer, columns, r)).ToList();

        result[0]![1].Should().Be("SourceData");
    }

    [Fact]
    public async Task Transform_ShouldApplyFormatSpecifier_ForNumbers()
    {
        // Arrange: Use {COLUMN:format} syntax
        var options = new FormatOptions { Format = new[] { "PRICE_FMT:{PRICE:0.00}" } };
        var transformer = new FormatDataTransformer(options);
        var columns = new List<PipeColumnInfo>
        {
            new("PRICE", typeof(decimal), true),
            new("PRICE_FMT", typeof(string), true)
        };
        var rows = new List<object?[]> { new object?[] { 123.456m, "Old" } };

        // Act
        await transformer.InitializeAsync(columns, TestContext.Current.CancellationToken);
        var result = rows.Select(r => StepRows.TransformOne(transformer, columns, r)).ToList();

        // Assert: Should be formatted to 2 decimal places
        result[0]![1].Should().Be("123.46");
    }

    [Fact]
    public async Task Transform_ShouldApplyFormatSpecifier_ForDates()
    {
        // Arrange: Date formatting
        var options = new FormatOptions { Format = new[] { "DATE_FR:{DATE:dd/MM/yyyy}" } };
        var transformer = new FormatDataTransformer(options);
        var columns = new List<PipeColumnInfo>
        {
            new("DATE", typeof(DateTime), true),
            new("DATE_FR", typeof(string), true)
        };
        var rows = new List<object?[]> { new object?[] { new DateTime(2024, 1, 15), "Old" } };

        // Act
        await transformer.InitializeAsync(columns, TestContext.Current.CancellationToken);
        var result = rows.Select(r => StepRows.TransformOne(transformer, columns, r)).ToList();

        // Assert
        result[0]![1].Should().Be("15/01/2024");
    }

    [Fact]
    public async Task Transform_ShouldApplyFormatSpecifier_ForIntegerPadding()
    {
        // Arrange: Padding with zeros
        var options = new FormatOptions { Format = new[] { "CODE_PADDED:{CODE:D6}" } };
        var transformer = new FormatDataTransformer(options);
        var columns = new List<PipeColumnInfo>
        {
            new("CODE", typeof(int), true),
            new("CODE_PADDED", typeof(string), true)
        };
        var rows = new List<object?[]> { new object?[] { 42, "Old" } };

        // Act
        await transformer.InitializeAsync(columns, TestContext.Current.CancellationToken);
        var result = rows.Select(r => StepRows.TransformOne(transformer, columns, r)).ToList();

        // Assert: Should be "000042"
        result[0]![1].Should().Be("000042");
    }

    [Fact]
    public async Task Transform_ShouldCombineBothSyntaxes()
    {
        // Arrange: Mix {COLUMN:format} and {COLUMN}
        var options = new FormatOptions { Format = new[] { "LABEL:{PRICE:0.00}€ - {NAME}" } };
        var transformer = new FormatDataTransformer(options);
        var columns = new List<PipeColumnInfo>
        {
            new("PRICE", typeof(decimal), true),
            new("NAME", typeof(string), true),
            new("LABEL", typeof(string), true)
        };
        var rows = new List<object?[]> { new object?[] { 99.5m, "Product", "Old" } };

        // Act
        await transformer.InitializeAsync(columns, TestContext.Current.CancellationToken);
        var result = rows.Select(r => StepRows.TransformOne(transformer, columns, r)).ToList();

        // Assert
        result[0]![2].Should().Be("99.50€ - Product");
    }
    [Fact]
    public async Task Transform_ShouldSkipFormat_OnlyWhenAllSourceColumnsAreNull()
    {
        // Arrange
        // Template uses A and B. SkipNull set to true.
        var options = new FormatOptions
        {
            Format = new[] { "RESULT:{A}-{B}" },
            SkipNull = true
        };
        var transformer = new FormatDataTransformer(options);
        var columns = new List<PipeColumnInfo>
        {
            new("A", typeof(string), true),
            new("B", typeof(string), true),
            new("RESULT", typeof(string), true)
        };

        var rows = new List<object?[]>
        {
            new object?[] { null, null, "Old" },  // Case 1: Both null -> Skip (Result=Null)
            new object?[] { "ValA", null, "Old" },// Case 2: One present -> Format (Result="ValA-")
            new object?[] { null, "ValB", "Old" } // Case 3: Other present -> Format (Result="-ValB")
        };

        // Act
        await transformer.InitializeAsync(columns, TestContext.Current.CancellationToken);
        var result = rows.Select(r => StepRows.TransformOne(transformer, columns, r)).ToList();

        // Assert
        // Case 1: All sources are null -> Result set to NULL
        result[0]![2].Should().BeNull("All sources are null, so format is skipped and target is nulled");

        // Case 2: Mixed -> Formatted
        result[1]![2].Should().Be("ValA-");

        // Case 3: Mixed -> Formatted
        result[2]![2].Should().Be("-ValB");
    }

    [Fact]
    public async Task A_Date_A_Time_And_A_Timestamp_Are_Written_By_The_Text_Every_Step_Writes()
    {
        var transformer = new FormatDataTransformer(new FormatOptions { Format = ["R:{D}|{H}|{T}|{D:dd/MM/yyyy}"] });
        var columns = new List<PipeColumnInfo> { new("D", typeof(DateOnly), true), new("H", typeof(TimeOnly), true), new("T", typeof(DateTime), true), new("R", typeof(string), true) };

        await transformer.InitializeAsync(columns, TestContext.Current.CancellationToken);
        var row = StepRows.TransformOne(transformer, columns, [new DateOnly(2024, 3, 1), new TimeOnly(10, 11, 45), new DateTime(2024, 3, 1, 10, 11, 12), null]);

        row![3].Should().Be("2024-03-01|10:11:45|2024-03-01 10:11:12|01/03/2024");
    }

    public static TheoryData<string, string> ValuesWithNoTextForm() => new()
    {
        { "binary", "{C}" },
        { "binary", "{C:X}" },
        { "struct", "{C}" },
        { "struct", "{C:X}" },
        { "list", "{C}" },
        { "list", "{C:X}" },
    };

    // The column is declared as text for a struct: the engine refuses a struct column beside --format before
    // a value reaches a template, and the rule under test is the transformer's own.
    private static (Type Declared, object Value, IArrowArray Array) ValueWithNoTextForm(string kind)
    {
        switch (kind)
        {
            case "binary":
                return (typeof(byte[]), new byte[] { 1, 2 }, new BinaryArray.Builder().Append(new byte[] { 1, 2 }.AsSpan()).Build());
            case "list":
                var lists = new ListArray.Builder(Int32Type.Default);
                var items = (Int32Array.Builder)lists.ValueBuilder;
                lists.Append();
                items.Append(1).Append(2);
                return (ArrowTypeMapper.GetClrTypeFromField(new Field("C", new ListType(Int32Type.Default), true)),
                    new List<object?> { 1, 2 }, lists.Build());
            default:
                var structType = new StructType([new Field("a", Int32Type.Default, true)]);
                var child = new Int32Array.Builder().Append(1).Build();
                return (typeof(string), new Dictionary<string, object?> { ["a"] = 1 },
                    new StructArray(structType, 1, [child], ArrowBuffer.Empty));
        }
    }

    [Theory]
    [MemberData(nameof(ValuesWithNoTextForm))]
    public async Task Transform_ShouldRefuseAValueWithNoTextForm_ReadByAnotherColumn(string kind, string placeholder)
    {
        var (declared, value, array) = ValueWithNoTextForm(kind);
        var transformer = new FormatDataTransformer(new FormatOptions { Format = new[] { $"Z:x{placeholder}" } });
        var columns = new List<PipeColumnInfo> { new("C", declared, true), new("Z", typeof(string), true) };
        await transformer.InitializeAsync(columns, TestContext.Current.CancellationToken);
        var z = new StringArray.Builder().Append("Old").Build();
        var batch = new RecordBatch(new Schema([new Field("C", array.Data.DataType, true), new Field("Z", StringType.Default, true)], null), [array, z], 1);

        var act = async () => await transformer.TransformBatchAsync(batch);

        (await act.Should().ThrowAsync<InvalidCastException>()).Which.Message
            .Should().Contain("'Z'").And.Contain(placeholder).And.Contain(value.GetType().Name)
            .And.Contain("--compute").And.Contain("SQL");
    }

    [Theory]
    [MemberData(nameof(ValuesWithNoTextForm))]
    public async Task Transform_ShouldRefuseAValueWithNoTextForm_OnTheArrowPath(string kind, string placeholder)
    {
        var (declared, _, array) = ValueWithNoTextForm(kind);
        var transformer = new FormatDataTransformer(new FormatOptions { Format = new[] { $"C:x{placeholder}" } });
        await transformer.InitializeAsync(new List<PipeColumnInfo> { new("C", declared, true) }, TestContext.Current.CancellationToken);
        var batch = new RecordBatch(new Schema([new Field("C", array.Data.DataType, true)], null), [array], 1);

        var act = async () => await transformer.TransformBatchAsync(batch);

        (await act.Should().ThrowAsync<InvalidCastException>()).Which.Message
            .Should().Contain("'C'").And.Contain(placeholder).And.Contain("of type")
            .And.Contain("--compute").And.Contain("SQL");
    }

    [Fact]
    public async Task Transform_ShouldWriteNull_ForANullBinary()
    {
        var transformer = new FormatDataTransformer(new FormatOptions { Format = new[] { "Z:x{C}" } });
        var columns = new List<PipeColumnInfo> { new("C", typeof(byte[]), true), new("Z", typeof(string), true) };
        await transformer.InitializeAsync(columns, TestContext.Current.CancellationToken);

        StepRows.TransformOne(transformer, columns, new object?[] { null, "Old" })![1].Should().Be("x");
    }
}
