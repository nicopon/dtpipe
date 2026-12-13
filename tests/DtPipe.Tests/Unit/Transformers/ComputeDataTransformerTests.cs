using DtPipe.Core.Models;
using DtPipe.Tests.Helpers;
using DtPipe.Transformers.Services;
using DtPipe.Transformers.Row.Compute;
using AwesomeAssertions;
using Xunit;

namespace DtPipe.Tests.Unit.Transformers;

public class ComputeDataTransformerTests : IDisposable
{
    private readonly ComputeOptions _options;
    private readonly IJsEngineProvider _jsEngineProvider;

    public ComputeDataTransformerTests()
    {
        _options = new ComputeOptions();
        _jsEngineProvider = new JsEngineProvider();
    }

    public void Dispose()
    {
        _jsEngineProvider?.Dispose();
    }

    [Fact]
    public async Task Initialize_WithScript_PreparesProcessors()
    {
        // Arrange
        var options = new ComputeOptions
        {
            Compute = new[] { "Name:row.Name.substring(0,2)" }
        };
        var transformer = new ComputeDataTransformer(options, _jsEngineProvider);
        var columns = new List<PipeColumnInfo>
        {
            new("Name", typeof(string), false)
        };

        // Act
        var result = await transformer.InitializeAsync(columns);

        // Assert
        result.Should().BeEquivalentTo(columns);
    }

    [Fact]
    public async Task Transform_ModifiesValue_UsingScript()
    {
        // Arrange
        var options = new ComputeOptions
        {
            Compute = new[] { "Name:row.Name.toUpperCase()" }
        };
        var transformer = new ComputeDataTransformer(options, _jsEngineProvider);
        var columns = new List<PipeColumnInfo>
        {
            new("Id", typeof(int), false),
            new("Name", typeof(string), false)
        };

        await transformer.InitializeAsync(columns);
        var row = new object?[] { 1, "Alice" };

        // Act
        row = StepRows.TransformOne(transformer, columns, row)!;

        // Assert
        row[1].Should().Be("ALICE");
    }

    [Fact]
    public async Task Transform_SequentialExecution_MaintainsState_IfScriptAllows()
    {
        // Verify parallelism is safe with engine locking (handled by provider via ThreadLocal or new instance per thread)

        var options = new ComputeOptions
        {
            Compute = new[] { "Val:row.Val * 2" }
        };
        // Note: Transformer instance is shared across threads?
        // If parallelism happens, Transform is called concurrently.
        // JsEngineProvider uses ThreadLocal, so each thread gets its own engine.

        var transformer = new ComputeDataTransformer(options, _jsEngineProvider);
        var columns = new[] { new PipeColumnInfo("Val", typeof(int), false) };
        await transformer.InitializeAsync(columns);

        // Sequential execution
        for (int i = 0; i < 100; i++)
        {
            var row = new object?[] { i };
            row = StepRows.TransformOne(transformer, columns, row)!;
            ((int)row[0]!).Should().Be(i * 2);
        }
    }

    [Fact]
    public async Task Transform_Security_CannotAccessSystem()
    {
        // Require Jint to be in strict mode / sandbox
        var options = new ComputeOptions
        {
            Compute = new[] { "Val:System.IO.File.Exists('foo')" }
        };
        var transformer = new ComputeDataTransformer(options, _jsEngineProvider);
        var columns = new[] { new PipeColumnInfo("Val", typeof(string), false) };
        await transformer.InitializeAsync(columns);

        var row = new object?[] { "test" };

        // Act & Assert
        // Should throw Jint.Runtime.JavaScriptException or similar, or return undefined/error
        // Because System is not defined in Jint strict mode by default unless CLR allowed.

        var act = () => StepRows.TransformOne(transformer, columns, row);

        // Changed: ComputeDataTransformer now wraps execution errors in InvalidOperationException
        act.Should().Throw<InvalidOperationException>()
           .WithInnerException<Jint.Runtime.JavaScriptException>();
    }

    [Fact]
    public async Task SkipNull_Skips_A_Dictionary_Cell_Whose_Entry_Is_Null_On_Both_Paths()
    {
        var options = new ComputeOptions { Compute = new[] { "S:row.S === null ? 'RAN' : row.S + '!'" }, SkipNull = true };
        var columns = new[] { new PipeColumnInfo("S", typeof(string), true) };

        var onRows = new ComputeDataTransformer(options, _jsEngineProvider);
        await onRows.InitializeAsync(columns);
        var onBatches = new ComputeDataTransformer(options, _jsEngineProvider);
        await onBatches.InitializeAsync(columns);

        var dictionary = new Apache.Arrow.StringArray.Builder().Append("a").AppendNull().Build();
        var indices = new Apache.Arrow.Int32Array.Builder().Append(0).Append(1).Append(0).Build();
        var type = new Apache.Arrow.Types.DictionaryType(Apache.Arrow.Types.Int32Type.Default, Apache.Arrow.Types.StringType.Default, false);
        var column = new Apache.Arrow.DictionaryArray(type, indices, dictionary);
        var schema = new Apache.Arrow.Schema.Builder().Field(new Apache.Arrow.Field("S", type, true)).Build();
        using var batch = new Apache.Arrow.RecordBatch(schema, [column], 3);

        using var result = await onBatches.TransformBatchAsync(batch);

        var values = ((Apache.Arrow.StringArray)result!.Column(0));
        values.GetString(0).Should().Be("a!");
        values.IsNull(1).Should().BeTrue("a null entry of the dictionary is a null cell, which the script skips");
        values.GetString(2).Should().Be("a!");
        StepRows.TransformOne(onRows, columns, new object?[] { null })![0].Should().BeNull();
    }

    [Fact]
    public async Task SkipNull_Skips_Dictionary_Null_Indices_Out_Of_Range_And_Short_Circuits_NonNull_Dictionary()
    {
        var options = new ComputeOptions { Compute = new[] { "S:row.S === null ? 'RAN' : row.S + '!'" }, SkipNull = true };
        var columns = new[] { new PipeColumnInfo("S", typeof(string), true) };

        var transformer = new ComputeDataTransformer(options, _jsEngineProvider);
        await transformer.InitializeAsync(columns);

        // Null index + null dictionary entry + out-of-range Int64 index.
        var dictWithNull = new Apache.Arrow.StringArray.Builder().Append("a").AppendNull().Build();
        var indices64 = new Apache.Arrow.Int64Array.Builder().Append(0).AppendNull().Append(1).Append((long)int.MaxValue + 5).Build();
        var type64 = new Apache.Arrow.Types.DictionaryType(Apache.Arrow.Types.Int64Type.Default, Apache.Arrow.Types.StringType.Default, false);
        var col1 = new Apache.Arrow.DictionaryArray(type64, indices64, dictWithNull);
        using var batch1 = new Apache.Arrow.RecordBatch(new Apache.Arrow.Schema.Builder().Field(new Apache.Arrow.Field("S", type64, true)).Build(), [col1], 4);
        using var res1 = await transformer.TransformBatchAsync(batch1);
        var out1 = (Apache.Arrow.StringArray)res1!.Column(0);
        out1.GetString(0).Should().Be("a!");
        out1.IsNull(1).Should().BeTrue();
        out1.IsNull(2).Should().BeTrue();
        out1.IsNull(3).Should().BeTrue();

        // Zero-null dictionary short-circuits and transforms every row.
        var dictNoNull = new Apache.Arrow.StringArray.Builder().Append("x").Append("y").Build();
        var indicesNoNull = new Apache.Arrow.Int32Array.Builder().Append(0).Append(1).Build();
        var type32 = new Apache.Arrow.Types.DictionaryType(Apache.Arrow.Types.Int32Type.Default, Apache.Arrow.Types.StringType.Default, false);
        var col2 = new Apache.Arrow.DictionaryArray(type32, indicesNoNull, dictNoNull);
        using var batch2 = new Apache.Arrow.RecordBatch(new Apache.Arrow.Schema.Builder().Field(new Apache.Arrow.Field("S", type32, true)).Build(), [col2], 2);
        using var res2 = await transformer.TransformBatchAsync(batch2);
        var out2 = (Apache.Arrow.StringArray)res2!.Column(0);
        out2.GetString(0).Should().Be("x!");
        out2.GetString(1).Should().Be("y!");
    }

    [Fact]
    public async Task Transform_SkipNull_DoesNotExecuteScript()
    {
        // Arrange
        var options = new ComputeOptions
        {
            Compute = new[] { "Val:row.Val + '_processed'" },
            SkipNull = true
        };
        var transformer = new ComputeDataTransformer(options, _jsEngineProvider);
        var columns = new[] { new PipeColumnInfo("Val", typeof(string), true) };
        await transformer.InitializeAsync(columns);

        var row = new object?[] { null };

        // Act
        row = StepRows.TransformOne(transformer, columns, row)!;

        // Assert
        row[0].Should().BeNull(); // Should remain null

        // Safety check: if it ran, it would likely ideally throw or return "null_processed" (if Jint handles null as null value in JS)
        // Let's verify with non-null matches

        var row2 = new object?[] { "test" };
        row2 = StepRows.TransformOne(transformer, columns, row2)!;
        row2[0].Should().Be("test_processed");
    }

    [Fact]
    public async Task Transform_CanAccessOtherColumns_UsingRow()
    {
        // Arrange
        var options = new ComputeOptions
        {
            Compute = new[] { "FullName:return row.FirstName + ' ' + row.LastName;" }
        };
        var transformer = new ComputeDataTransformer(options, _jsEngineProvider);
        var columns = new List<PipeColumnInfo>
        {
            new("FirstName", typeof(string), false),
            new("LastName", typeof(string), false),
            new("FullName", typeof(string), false)
        };

        await transformer.InitializeAsync(columns);
        var row = new object?[] { "Alice", "Smith", "" };

        // Act
        row = StepRows.TransformOne(transformer, columns, row)!;

        // Assert
        row[2].Should().Be("Alice Smith");
    }

    [Fact]
    public async Task InitializeAsync_NewColumnName_AppearsInOutputSchema()
    {
        // Arrange — NUM_DBL does not exist in the input schema
        var options = new ComputeOptions
        {
            Compute = new[] { "NUM_DBL:row.NUM * 2" }
        };
        var transformer = new ComputeDataTransformer(options, _jsEngineProvider);
        var columns = new List<PipeColumnInfo>
        {
            new("NUM", typeof(int), false)
        };

        // Act
        var result = await transformer.InitializeAsync(columns);

        // Assert — schema must have grown
        result.Should().HaveCount(2);
        result.Should().Contain(c => c.Name == "NUM_DBL");
    }

    [Fact]
    public async Task Transform_NewVirtualColumn_IsPopulatedInExpandedRow()
    {
        // Arrange — NUM_DBL is a new virtual column not in the input schema
        var options = new ComputeOptions
        {
            Compute = new[] { "NUM_DBL:row.NUM * 2" }
        };
        var transformer = new ComputeDataTransformer(options, _jsEngineProvider);
        var columns = new List<PipeColumnInfo>
        {
            new("NUM", typeof(int), false)
        };

        await transformer.InitializeAsync(columns);
        var row = new object?[] { 42 };

        // Act
        var result = StepRows.TransformOne(transformer, columns, row);

        // Assert — row must be extended and new column must be computed
        result.Should().NotBeNull();
        result!.Should().HaveCount(2);
        // JS evaluates 42 * 2 = 84 (as double in JS)
        Convert.ToDouble(result[1]).Should().Be(84.0);
    }

    [Fact]
    public async Task Transform_MultipleNewColumns_AllPopulated()
    {
        // Arrange — both NUM_DBL and STR_UPPER are new virtual columns
        var options = new ComputeOptions
        {
            Compute = new[] { "NUM_DBL:row.NUM * 2", "STR_UPPER:row.STR.toUpperCase()" }
        };
        var transformer = new ComputeDataTransformer(options, _jsEngineProvider);
        var columns = new List<PipeColumnInfo>
        {
            new("NUM", typeof(int), false),
            new("STR", typeof(string), false)
        };

        await transformer.InitializeAsync(columns);
        var row = new object?[] { 10, "hello" };

        // Act
        var result = StepRows.TransformOne(transformer, columns, row);

        // Assert
        result.Should().NotBeNull();
        result!.Should().HaveCount(4);
        Convert.ToDouble(result[2]).Should().Be(20.0); // NUM_DBL
        result[3].Should().Be("HELLO");               // STR_UPPER
    }

    [Fact]
    public async Task InitializeAsync_TypeHint_AppliedToNewVirtualColumn()
    {
        // Arrange — NUM_DBL is new, with an explicit type hint
        var options = new ComputeOptions
        {
            Compute = new[] { "NUM_DBL:row.NUM * 2" },
            ComputeTypes = new Dictionary<string, string> { { "NUM_DBL", "double" } }
        };
        var transformer = new ComputeDataTransformer(options, _jsEngineProvider);
        var columns = new List<PipeColumnInfo>
        {
            new("NUM", typeof(int), false)
        };

        // Act
        var result = await transformer.InitializeAsync(columns);

        // Assert — NUM_DBL must have ClrType = double, not default string
        var newCol = result.Should().ContainSingle(c => c.Name == "NUM_DBL").Subject;
        newCol.ClrType.Should().Be(typeof(double));
    }

    [Fact]
    public async Task Transform_CanAccessColumns_UsingDictionarySyntax()
    {
        // Arrange: Handle columns with spaces using row["Col Name"]
        var options = new ComputeOptions
        {
            Compute = new[] { "Code:row['Product Code']" }
        };
        var transformer = new ComputeDataTransformer(options, _jsEngineProvider);
        var columns = new List<PipeColumnInfo>
        {
            new("Product Code", typeof(string), false),
            new("Code", typeof(string), false)
        };

        await transformer.InitializeAsync(columns);
        var row = new object?[] { "ABC-123", "" };

        // Act
        row = StepRows.TransformOne(transformer, columns, row)!;

        // Assert
        row[1].Should().Be("ABC-123");
    }

    [Fact]
    public async Task Initialize_DropsTheDeclaredWidthOfAColumnItRewrites()
    {
        // The script decides the values now, so a builder held to the source's scale would refuse
        // the third decimal digit this one produces.
        var options = new ComputeOptions { Compute = new[] { "Amount:row.Amount * 1.1" } };
        var transformer = new ComputeDataTransformer(options, _jsEngineProvider);
        var columns = new List<PipeColumnInfo>
        {
            new("Amount", typeof(decimal), false, Precision: 10, Scale: 2),
            new("Untouched", typeof(decimal), false, Precision: 10, Scale: 2)
        };

        var result = await transformer.InitializeAsync(columns);

        result[0].Precision.Should().BeNull();
        result[0].Scale.Should().BeNull();
        result[1].Precision.Should().Be(10, "a column no script writes keeps what its source declared");
        result[1].Scale.Should().Be(2);
    }

    private async Task<object?> RunOnce(string script)
    {
        var transformer = new ComputeDataTransformer(new ComputeOptions { Compute = new[] { script } }, _jsEngineProvider);
        var columns = new[] { new PipeColumnInfo("Id", typeof(int), false) };
        await transformer.InitializeAsync(columns);
        return StepRows.TransformOne(transformer, columns, new object?[] { 3 })![^1];
    }

    [Theory]
    [InlineData("X:row.Id + 4", 7L)]
    [InlineData("X:return row.Id + 4;", 7L)]
    [InlineData("X:row.Id + 4;", 7L)]
    [InlineData("X:(function(){ return 7; })()", 7L)]
    [InlineData("X:function(){ return 7; }()", 7L)]
    [InlineData("X:(() => row.Id * 2)()", 6L)]
    [InlineData("X:if (row.Id > 1) { return 'big'; } else { return 'small'; }", "big")]
    [InlineData("X:const a = row.Id; return a + 1;", 4L)]
    [InlineData("X:row.Id // a comment", 3L)]
    public async Task A_Body_Gives_Its_Value_Whatever_Its_Form(string script, object expected)
    {
        var value = await RunOnce(script);

        Convert.ToString(value).Should().Be(Convert.ToString(expected));
    }

    [Fact]
    public async Task An_Explicit_Null_Is_A_Value()
    {
        (await RunOnce("X:null")).Should().BeNull();
    }

    [Theory]
    [InlineData("X:undefined")]
    [InlineData("X:const a = row.Id;")]
    [InlineData("X:if (row.Id > 5) { return 1; }")]
    public async Task A_Script_Returning_Undefined_Is_An_Error_Naming_The_Column(string script)
    {
        var act = async () => await RunOnce(script);

        (await act.Should().ThrowAsync<InvalidOperationException>())
            .WithMessage("*column 'X'*returned undefined*");
    }

    [Fact]
    public async Task A_Syntax_Error_Is_Still_Refused_At_Initialisation()
    {
        var transformer = new ComputeDataTransformer(new ComputeOptions { Compute = new[] { "X:row.Id +" } }, _jsEngineProvider);

        var act = async () => await transformer.InitializeAsync(new[] { new PipeColumnInfo("Id", typeof(int), false) });

        await act.Should().ThrowAsync<Exception>();
    }
}
