using DtPipe.Core.Models;
using DtPipe.Tests.Helpers;
using DtPipe.Transformers.Services;
using DtPipe.Transformers.Row.Expand;
using Moq;
using Xunit;

namespace DtPipe.Tests.Unit.Transformers;

public class ExpandDataTransformerTests
{
    private readonly Mock<IJsEngineProvider> _jsProviderMock;
    private readonly JsEngineProvider _realJsProvider;

    public ExpandDataTransformerTests()
    {
        _jsProviderMock = new Mock<IJsEngineProvider>();
        _realJsProvider = new JsEngineProvider(); // Use real provider for tests to verify Jint logic
    }

    [Fact]
    public async Task InitializeAsync_ChangesNothingButTheNullabilityOfItsColumns()
    {
        // Arrange
        var options = new ExpandOptions { Expand = new[] { "return [row];" } };
        var transformer = new ExpandDataTransformer(options, _realJsProvider);
        var columns = new List<PipeColumnInfo> { new("Id", typeof(int), false), new("Name", typeof(string), true) };

        // Act
        var result = await transformer.InitializeAsync(columns);

        // Assert
        Assert.Equal(columns.Select(c => c.Nullable()), result);
    }

    [Fact]
    public async Task Transform_ShouldExpandSingleRowIntoMultiple()
    {
        // Arrange
        // Script returns array of 2 objects
        var script = "return [ { Id: 1, Name: 'A' }, { Id: 2, Name: 'B' } ];";
        var options = new ExpandOptions { Expand = new[] { script } };
        var transformer = new ExpandDataTransformer(options, _realJsProvider);

        var columns = new List<PipeColumnInfo> { new("Id", typeof(int), false), new("Name", typeof(string), true) };
        await transformer.InitializeAsync(columns);

        var inputRow = new object?[] { 1, "Original" };

        // Act
        var results = StepRows.Transform(transformer, columns, inputRow);

        // Assert
        Assert.Equal(2, results.Count);

        Assert.Equal(1d, Convert.ToDouble(results[0][0])); // Jint numbers are doubles
        Assert.Equal("A", results[0][1]);

        Assert.Equal(2d, Convert.ToDouble(results[1][0]));
        Assert.Equal("B", results[1][1]);
    }

    [Fact]
    public async Task Transform_ShouldUseInputRowValues()
    {
        // Arrange
        var script = "return [ { Id: row.Id, Name: row.Name + '_1' }, { Id: row.Id, Name: row.Name + '_2' } ];";
        var options = new ExpandOptions { Expand = new[] { script } };
        var transformer = new ExpandDataTransformer(options, _realJsProvider);

        var columns = new List<PipeColumnInfo> { new("Id", typeof(int), false), new("Name", typeof(string), true) };
        await transformer.InitializeAsync(columns);

        var inputRow = new object?[] { 10, "Base" };

        // Act
        var results = StepRows.Transform(transformer, columns, inputRow);

        // Assert
        Assert.Equal(2, results.Count);
        Assert.Equal("Base_1", results[0][1]);
        Assert.Equal("Base_2", results[1][1]);
    }

    // ── A result of the wrong shape ─────────────────────────────────────

    /// <summary>
    /// An array of plain values produced no rows at all, silently and with exit code 0: the whole
    /// source disappeared into a zero-byte file. A nested JSON array also arrives as a wrapped CLR
    /// collection rather than a JS array, so the refusal has to be about the element, which is what
    /// a reader of the file actually sees.
    /// </summary>
    [Fact]
    public async Task Transform_AnArrayOfPlainValues_IsRefused()
    {
        var transformer = await Ready("return ['a', 'b'];");

        var ex = Assert.Throws<InvalidOperationException>(() => StepRows.Transform(transformer, ReadyColumns, new object?[] { 1, "x" }));

        Assert.Contains("array of row objects", ex.Message);
        Assert.Contains("an element of the array is a string", ex.Message);
        Assert.Contains("--expand-types", ex.Message);
    }

    [Fact]
    public async Task Transform_AResultThatIsNotAnArray_IsRefused()
    {
        var transformer = await Ready("return 42;");

        var ex = Assert.Throws<InvalidOperationException>(() => StepRows.Transform(transformer, ReadyColumns, new object?[] { 1, "x" }));

        Assert.Contains("returned a number", ex.Message);
    }

    [Theory]
    [InlineData("({})")]
    [InlineData("new Set([row])")]
    [InlineData("new Map()")]
    public async Task Transform_AnObjectThatIsNoArray_IsRefused(string script)
    {
        var transformer = await Ready(script);

        var ex = Assert.Throws<InvalidOperationException>(() => StepRows.Transform(transformer, ReadyColumns, new object?[] { 1, "x" }));

        Assert.Contains("returned a single object", ex.Message);
    }

    /// <summary>
    /// The generated symbol ('__expand_80f14686…') and the Jint wrapper used to reach the user,
    /// who had no way to connect either to anything they had written.
    /// </summary>
    [Fact]
    public async Task Transform_AFailingExpression_Names_What_The_User_Wrote()
    {
        var transformer = await Ready("tags");

        var ex = Assert.Throws<InvalidOperationException>(() => StepRows.Transform(transformer, ReadyColumns, new object?[] { 1, "x" }));

        Assert.Contains("'tags'", ex.Message);
        Assert.DoesNotContain("__expand_", ex.Message);
        Assert.Contains("row.<column>", ex.Message);
    }

    // ── A column the expression creates ─────────────────────────────────

    /// <summary>
    /// InitializeAsync fixes the schema before the first row, so a key the expression invents has
    /// to be declared. Nothing fed ExpandTypes before — no flag, no YAML key — which is why the
    /// shipped example produced every column except the one it was written to show.
    /// </summary>
    [Fact]
    public async Task A_Declared_Column_Is_Appended_To_The_Schema_And_Filled()
    {
        var options = new ExpandOptions
        {
            Expand = new[] { "row.Tags.map(t => ({ ...row, Tag: t }))" },
            ExpandTypes = new(StringComparer.OrdinalIgnoreCase) { ["Tag"] = "string" }
        };
        var transformer = new ExpandDataTransformer(options, _realJsProvider);
        var columns = new List<PipeColumnInfo> { new("Id", typeof(int), false), new("Tags", typeof(List<string>), true) };

        var schema = await transformer.InitializeAsync(columns);

        Assert.Equal(new[] { "Id", "Tags", "Tag" }, schema.Select(c => c.Name));
        Assert.Equal(typeof(string), schema[2].ClrType);

        var results = StepRows.Transform(transformer, columns, new object?[] { 7, new List<string> { "a", "b" } });

        Assert.Equal(2, results.Count);
        Assert.Equal("a", results[0][2]);
        Assert.Equal("b", results[1][2]);
        Assert.Equal(7, Convert.ToInt32(results[0][0]));
    }

    [Fact]
    public async Task A_Later_Stage_Reads_A_Column_The_Previous_Stage_Declared()
    {
        var options = new ExpandOptions
        {
            Expand = new[] { "row.Tags.map(t => ({ ...row, Tag: t }))", "[{ ...row, Seen: row.Tag + '!' }]" },
            ExpandTypes = new(StringComparer.OrdinalIgnoreCase) { ["Tag"] = "string", ["Seen"] = "string" }
        };
        var transformer = new ExpandDataTransformer(options, _realJsProvider);
        var columns = new List<PipeColumnInfo> { new("Id", typeof(int), false), new("Tags", typeof(List<string>), true) };
        await transformer.InitializeAsync(columns);

        var results = StepRows.Transform(transformer, columns, new object?[] { 7, new List<string> { "a", "b" } });

        Assert.Equal(new object?[] { "a!", "b!" }, results.Select(r => r[^1]).ToArray());
    }

    /// <summary>A declaration naming an existing column retypes it rather than adding a second one.</summary>
    [Fact]
    public async Task A_Declaration_Naming_An_Existing_Column_Retypes_It()
    {
        var options = new ExpandOptions
        {
            Expand = new[] { "return [row];" },
            ExpandTypes = new(StringComparer.OrdinalIgnoreCase) { ["Id"] = "long" }
        };
        var transformer = new ExpandDataTransformer(options, _realJsProvider);

        var schema = await transformer.InitializeAsync(
            new List<PipeColumnInfo> { new("Id", typeof(int), false), new("Name", typeof(string), true) });

        Assert.Equal(2, schema.Count);
        Assert.Equal(typeof(long), schema[0].ClrType);
    }

    /// <summary>A name alone declares a string column — the common case needs no type.</summary>
    [Fact]
    public async Task A_Declaration_Without_A_Type_Is_A_String_Column()
    {
        var options = new ExpandOptions
        {
            Expand = new[] { "return [row];" },
            ExpandTypes = new(StringComparer.OrdinalIgnoreCase) { ["Tag"] = "" }
        };
        var transformer = new ExpandDataTransformer(options, _realJsProvider);

        var schema = await transformer.InitializeAsync(new List<PipeColumnInfo> { new("Id", typeof(int), false) });

        Assert.Equal(typeof(string), schema[1].ClrType);
    }

    /// <summary>An unresolved hint was dropped, leaving the column silently at its source type.</summary>
    [Fact]
    public async Task A_Declaration_With_An_Unknown_Type_Is_Refused()
    {
        var options = new ExpandOptions
        {
            Expand = new[] { "return [row];" },
            ExpandTypes = new(StringComparer.OrdinalIgnoreCase) { ["Tag"] = "banana" }
        };
        var transformer = new ExpandDataTransformer(options, _realJsProvider);

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
            await transformer.InitializeAsync(new List<PipeColumnInfo> { new("Id", typeof(int), false) }));

        Assert.Contains("'banana'", ex.Message);
        Assert.Contains("names no type", ex.Message);
        Assert.Contains("int32", ex.Message);
    }

    /// <summary>
    /// The vocabulary is the one `--column-types` uses. `int32` resolved there and named nothing
    /// here, two flags apart, and the difference was invisible: the column simply stayed a string.
    /// </summary>
    [Theory]
    [InlineData("int32", typeof(int))]
    [InlineData("int64", typeof(long))]
    [InlineData("text", typeof(string))]
    [InlineData("timestamp", typeof(DateTimeOffset))]
    public async Task A_Declaration_Accepts_The_Same_Spellings_As_Column_Types(string hint, Type expected)
    {
        var options = new ExpandOptions
        {
            Expand = new[] { "return [row];" },
            ExpandTypes = new(StringComparer.OrdinalIgnoreCase) { ["Tag"] = hint }
        };
        var transformer = new ExpandDataTransformer(options, _realJsProvider);

        var schema = await transformer.InitializeAsync(new List<PipeColumnInfo> { new("Id", typeof(int), false) });

        Assert.Equal(expected, schema[1].ClrType);
    }

    [Fact]
    public void MovesAsIs_Checks_Nullability_And_Compatibility()
    {
        var nullableInt = new Apache.Arrow.Field("x", Apache.Arrow.Types.Int32Type.Default, nullable: true);
        var nonNullInt = new Apache.Arrow.Field("x", Apache.Arrow.Types.Int32Type.Default, nullable: false);

        Assert.False(ExpandDataTransformer.MovesAsIs(nullableInt, nonNullInt));
        Assert.True(ExpandDataTransformer.MovesAsIs(nonNullInt, nullableInt));
        Assert.True(ExpandDataTransformer.MovesAsIs(nullableInt, nullableInt));
        Assert.True(ExpandDataTransformer.MovesAsIs(nonNullInt, nonNullInt));
    }

    [Theory]
    [InlineData("[{ ...row, Name: row.Name.nope }]")]
    [InlineData("[{ Id: row.Id }]")]
    public async Task An_Object_That_Leaves_A_Column_Undefined_Is_An_Error_Naming_The_Column(string script)
    {
        var transformer = await Ready(script);

        var refusal = Assert.Throws<InvalidOperationException>(() => StepRows.Transform(transformer, ReadyColumns, new object?[] { 1, "a" }));

        Assert.Contains("--expand returned undefined for column 'Name'", refusal.Message);
    }

    [Fact]
    public async Task An_Explicit_Null_Is_An_Empty_Value()
    {
        var transformer = await Ready("[{ ...row, Name: null }]");

        Assert.Equal([1, null], Assert.Single(StepRows.Transform(transformer, ReadyColumns, new object?[] { 1, "a" })));
    }

    /// <summary>The rule holds on the cell written: an expression may leave a column to a later one, and not for good.</summary>
    [Theory]
    [InlineData("[{ ...row, First: 'f', Last: 'l' }]", "f", "l")]
    [InlineData("[{ ...row, First: 'f' }]", "f", null)]
    public async Task A_Column_An_Expression_Leaves_Undefined_Is_For_A_Later_One_To_Set(string second, string first, string? last)
    {
        var transformer = new ExpandDataTransformer(
            new ExpandOptions
            {
                Expand = ["[{ Id: row.Id, Name: row.Name }]", second],
                ExpandTypes = new(StringComparer.OrdinalIgnoreCase) { ["First"] = "string", ["Last"] = "string" },
            },
            _realJsProvider);
        await transformer.InitializeAsync(ReadyColumns);

        if (last is null)
            Assert.Contains("column 'Last'", Assert.Throws<InvalidOperationException>(() => StepRows.Transform(transformer, ReadyColumns, new object?[] { 1, "a" })).Message);
        else
            Assert.Equal([1, "a", first, last], Assert.Single(StepRows.Transform(transformer, ReadyColumns, new object?[] { 1, "a" })));
    }

    /// <summary>The columnar path of a plain unnest runs no script, so it takes only what a script would have set.</summary>
    [Fact]
    public async Task A_Declared_Column_No_Expression_Sets_Is_Refused_On_A_Plain_Unnest_Too()
    {
        List<PipeColumnInfo> columns = [new("tags", typeof(List<string>), false)];
        var transformer = new ExpandDataTransformer(
            new ExpandOptions
            {
                Expand = ["row.tags.map(t => ({ ...row, tag: t }))"],
                ExpandTypes = new(StringComparer.OrdinalIgnoreCase) { ["tag"] = "string", ["other"] = "string" },
            },
            _realJsProvider);
        await transformer.InitializeAsync(columns);

        var refusal = Assert.Throws<InvalidOperationException>(() => StepRows.Transform(transformer, columns, new object?[] { new List<object?> { "a" } }));

        Assert.Contains("column 'other'", refusal.Message);
    }

    private static readonly List<PipeColumnInfo> ReadyColumns = [new("Id", typeof(int), false), new("Name", typeof(string), true)];

    private async Task<ExpandDataTransformer> Ready(string script)
    {
        var transformer = new ExpandDataTransformer(
            new ExpandOptions { Expand = new[] { script } }, _realJsProvider);
        await transformer.InitializeAsync(ReadyColumns);
        return transformer;
    }
}
