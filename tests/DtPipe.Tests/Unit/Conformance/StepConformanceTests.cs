using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Ipc;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DtPipe.Cli.Infrastructure;
using DtPipe.Cli.Pipeline;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using DtPipe.Core.Pipelines;
using DtPipe.Engine;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Moq;
using Xunit;

namespace DtPipe.Tests.Unit.Conformance;

/// <summary>
/// Every step of the catalogue on every type of the conformance catalogue, through the engine, alone and between two
/// templates that read another column: a batch a step hands on describes its arrays, the columns the steps hand on
/// describe that batch, and a column the step leaves alone comes out in the field and with the values it went in with. A
/// column the step rewrites is judged on its schema alone, or refused naming it.
/// </summary>
public sealed class StepConformanceTests
{
    private static readonly ServiceProvider Services = BuildServices();

    private static ServiceProvider BuildServices()
    {
        var services = new ServiceCollection();
        Program.ConfigureServices(services, includeMcpServer: false);
        return services.BuildServiceProvider();
    }

    private static IReadOnlyList<IDataTransformerFactory> Catalogue => Services.GetServices<IDataTransformerFactory>().ToList();

    /// <summary>
    /// How each step of the catalogue leaves the column <c>v</c> alone, and how it rewrites it where it can. A step that
    /// builds every row from a script's values rewrites every column, so it has no case that leaves one alone. A step
    /// that can write a NULL into a <c>v</c> that holds none says how, once per way.
    /// </summary>
    private sealed record Step(string[]? LeavesV, string[]? RewritesV, params string[][] NullsV);

    private static readonly IReadOnlyDictionary<string, Step> Steps = new Dictionary<string, Step>
    {
        ["fake"] = new(["--fake", "o:random.number"], ["--fake", "v:lorem.word"]),
        ["filter"] = new(["--filter", "row.o > 0"], null),
        ["format"] = new(["--format", "o:{o}"], ["--format", "v:{v}"], ["--format", "v:{o}", "--format-skip-null"]),
        ["mask"] = new(["--mask", "o:#"], ["--mask", "v:#"]),
        ["null"] = new(["--null", "o"], ["--null", "v"], ["--null", "v"]),
        ["not-null"] = new(["--not-null", "o"], ["--not-null", "v"]),
        ["overwrite"] = new(["--overwrite", "o:5"], ["--overwrite", "v:x"]),
        ["project"] = new(["--rename", "o:p"], ["--rename", "v:w"]),
        ["compute"] = new(["--compute", "x:'k'"], ["--compute", "v:row.v"], ["--compute", "v:null"]),
        ["expand"] = new(null, ["--expand", "[row]"],
            ["--expand", "[{...row, v: null}]"], ["--expand", "row.l.map(x => ({...row, v: x}))"]),
        ["window"] = new(null, ["--window-count", "2", "--window-script", "rows"],
            ["--window-count", "2", "--window-script", "rows.map(r => ({...r, v: null}))"]),
    };

    // A template that reads another column, one before the step and one after: the step runs between two steps that write
    // a column of every row from the cells of others.
    private static readonly string[] TemplateBefore = ["--format", "lbl:{o}"];
    private static readonly string[] TemplateAfter = ["--format", "lbl2:{lbl}"];

    public static TheoryData<string> CatalogueSteps()
    {
        var data = new TheoryData<string>();
        foreach (var factory in Catalogue) data.Add(factory.ComponentName);
        return data;
    }

    [Theory]
    [MemberData(nameof(CatalogueSteps))]
    public async Task A_Step_Hands_On_Batches_That_Describe_Their_Arrays_And_Leaves_A_Column_It_Does_Not_Touch_As_It_Was(string step)
    {
        Assert.True(Steps.TryGetValue(step, out var spec), $"Step '{step}' of the catalogue has no case in this table.");

        var failures = new List<string>();
        foreach (var typeCase in ArrowTypeCases.All)
        {
            foreach (var betweenTemplates in new[] { false, true })
            {
                var cell = $"{step} {(betweenTemplates ? "between templates" : "alone")} {typeCase.Name}";
                foreach (var (mode, args) in new[] { ("untouched", spec.LeavesV), ("rewritten", spec.RewritesV) })
                {
                    if (args is null) continue;
                    failures.AddRange(await JudgeAsync($"{cell} {mode}", typeCase, args, betweenTemplates, leavesV: mode == "untouched"));
                }
            }
        }

        Assert.True(failures.Count == 0, string.Join(Environment.NewLine, failures));
    }

    /// <summary>
    /// A step that writes a NULL into a column its source declares never null announces it nullable, before any row: the
    /// contract of a branch that read none is the one its rows would give, and neither promises a value that is missing.
    /// </summary>
    [Theory]
    [MemberData(nameof(CatalogueSteps))]
    public async Task A_Step_Announces_The_Nullability_Of_What_It_Hands_On(string step)
    {
        var spec = Steps[step];
        var failures = new List<string>();
        foreach (var args in new[] { spec.RewritesV }.OfType<string[]>().Concat(spec.NullsV))
        {
            using var input = NeverNullBatch();
            var (output, columns) = await RunAsync(input, args);
            var cell = string.Join(" ", args);
            foreach (var batch in output)
            {
                using (batch)
                {
                    failures.AddRange(Described(cell, columns, batch.Schema));
                    for (var i = 0; i < batch.ColumnCount; i++)
                        if (batch.Column(i).NullCount > 0 && !batch.Schema.GetFieldByIndex(i).IsNullable)
                            failures.Add($"{cell}: column '{batch.Schema.GetFieldByIndex(i).Name}' holds a NULL and is declared never null");
                    if (spec.NullsV.Contains(args) && batch.Column("v").NullCount == 0)
                        failures.Add($"{cell}: wrote no NULL into 'v', so the case proves nothing");
                }
            }
        }
        Assert.True(failures.Count == 0, string.Join(Environment.NewLine, failures));
    }

    /// <summary>
    /// A step hands on the spelling a source gave a column, whether it rewrites the column or renames it: a writer names the
    /// target's column by it, so a step that loses it has <c>mycol</c> created for a <c>"MyCol"</c>.
    /// </summary>
    [Theory]
    [MemberData(nameof(CatalogueSteps))]
    public async Task A_Step_Keeps_The_Spelling_Of_Every_Column_Of_Its_Source(string step)
    {
        var spec = Steps[step];
        var failures = new List<string>();
        foreach (var args in new[] { spec.LeavesV, spec.RewritesV }.OfType<string[]>())
        {
            IReadOnlyList<PipeColumnInfo> columns =
            [
                new("o", typeof(int), true, IsCaseSensitive: true, OriginalName: "first"),
                new("v", typeof(string), true, IsCaseSensitive: true, OriginalName: "second"),
            ];
            foreach (var transformer in new TransformerPipelineBuilder(Catalogue).Build(args))
            {
                columns = await PipelineExecutor.InitializeStepAsync(transformer, columns, TestContext.Current.CancellationToken);
                if (transformer is IAsyncDisposable disposable) await disposable.DisposeAsync();
            }

            foreach (var spelling in new[] { "first", "second" })
                if (columns.Count(column => column.IsCaseSensitive && column.OriginalName == spelling) != 1)
                    failures.Add($"{string.Join(" ", args)}: the spelling '{spelling}' is lost");
        }
        Assert.True(failures.Count == 0, string.Join(Environment.NewLine, failures));
    }

    /// <summary>A step given nothing to do would let every row out as it came, in code 0: no job file builds one.</summary>
    [Theory]
    [MemberData(nameof(CatalogueSteps))]
    public void A_Job_Step_Given_Nothing_To_Do_Is_Refused(string step)
    {
        var factory = Catalogue.Single(f => f.ComponentName == step);

        var refused = Assert.Throws<InvalidOperationException>(() => YamlTransformerBuilder.Build(factory, new TransformerConfig { Type = step }));

        Assert.Contains($"'{step}'", refused.Message);
        Assert.Contains("'mappings:'", refused.Message);
    }

    /// <summary>The same step on the command line: a flag that only refines it, or one whose value names nothing.</summary>
    [Theory]
    [InlineData("--mask-skip-null")]
    [InlineData("--fake-seed-column", "o")]
    [InlineData("--window-count", "2")]
    [InlineData("--compute-types", "o:int32")]
    [InlineData("--expand-types", "tag")]
    [InlineData("--drop", ",")]
    [InlineData("--project", "")]
    [InlineData("--not-null", "")]
    public void A_Flag_That_Gives_Its_Step_Nothing_To_Do_Is_Refused(params string[] args)
    {
        var refused = Assert.Throws<InvalidOperationException>(() => new TransformerPipelineBuilder(Catalogue).Build(args));

        Assert.StartsWith($"{args[0]} gives its step nothing to do", refused.Message);
    }

    /// <summary>An entry that does not say which column it writes, or with what, is refused: dropped, the column goes out as it came, in code 0.</summary>
    [Theory]
    [InlineData("--format", "v", "COLUMN:template")]
    [InlineData("--format", ":{o}", "COLUMN:template")]
    [InlineData("--compute", "v", "COLUMN:script")]
    [InlineData("--compute", ":row.o", "COLUMN:script")]
    [InlineData("--overwrite", "v", "COLUMN:value")]
    [InlineData("--overwrite", ":x", "COLUMN:value")]
    [InlineData("--fake", "v", "COLUMN:dataset.method")]
    [InlineData("--filter", " ", "row.")]
    public void An_Entry_That_Says_Half_Of_Its_Work_Is_Refused(string flag, string entry, string form)
    {
        var refused = Assert.Throws<InvalidOperationException>(() => new TransformerPipelineBuilder(Catalogue).Build([flag, entry]));

        Assert.Contains($"'{entry}'", refused.Message);
        Assert.Contains(form, refused.Message);
    }

    /// <summary>A step hands on what a source says of its schema as a whole: an Arrow file writes it back.</summary>
    [Theory]
    [MemberData(nameof(CatalogueSteps))]
    public async Task A_Step_Keeps_The_Metadata_Of_The_Schema(string step)
    {
        var spec = Steps[step];
        foreach (var args in new[] { spec.LeavesV, spec.RewritesV }.OfType<string[]>())
        {
            using var input = new RecordBatch(
                new Schema([new Field("o", Int32Type.Default, true), new Field("v", StringType.Default, true)], new Dictionary<string, string> { ["owner"] = "sales" }),
                [new Int32Array.Builder().Append(1).Append(2).Build(), new StringArray.Builder().Append("a").Append("b").Build()], 2);
            var (output, _) = await RunAsync(input, args);
            Assert.NotEmpty(output);
            foreach (var batch in output)
                using (batch)
                    Assert.Equal("sales", batch.Schema.Metadata?.GetValueOrDefault("owner"));
        }
    }

    /// <summary>A text <c>v</c> declared never null, beside a number and a list that each hold a NULL.</summary>
    private static RecordBatch NeverNullBatch()
    {
        var o = new Int32Array.Builder().AppendNull().Append(2).Build();
        var v = new StringArray.Builder().Append("a").Append("b").Build();
        var lists = new ListArray.Builder(StringType.Default);
        var items = (StringArray.Builder)lists.ValueBuilder;
        for (var row = 0; row < 2; row++)
        {
            lists.Append();
            items.Append("x").AppendNull();
        }
        var l = lists.Build();
        return new RecordBatch(new Schema([new Field("o", Int32Type.Default, true), new Field("v", StringType.Default, false), new Field("l", l.Data.DataType, true)], null), [o, v, l], 2);
    }

    private static async Task<IReadOnlyList<string>> JudgeAsync(string cell, ArrowTypeCase typeCase, string[] stepArgs, bool betweenTemplates, bool leavesV)
    {
        var input = InputBatch(typeCase);
        var args = betweenTemplates ? [.. TemplateBefore, .. stepArgs, .. TemplateAfter] : stepArgs;
        IReadOnlyList<RecordBatch> output;
        IReadOnlyList<PipeColumnInfo> columns;
        try
        {
            (output, columns) = await RunAsync(input, args);
        }
        catch (Exception ex)
        {
            var message = Flatten(ex);
            TestContext.Current.TestOutputHelper?.WriteLine($"{cell}: refused: {message}");
            return message.Contains("'v'") ? [] : [$"{cell}: refused without naming the column: {message}"];
        }

        try
        {
            var failures = new List<string>();
            foreach (var batch in output)
            {
                for (var i = 0; i < batch.ColumnCount; i++)
                {
                    var field = batch.Schema.FieldsList[i];
                    var declared = Spell(field.DataType);
                    var built = Spell(batch.Column(i).Data.DataType);
                    if (declared != built)
                        failures.Add($"{cell}: column '{field.Name}' is declared {declared} over an array of {built}");
                }
                failures.AddRange(Described(cell, columns, batch.Schema));
            }
            if (leavesV && failures.Count == 0)
                failures.AddRange(SameColumn(cell, input, output));
            return failures;
        }
        finally
        {
            input.Dispose();
            foreach (var batch in output) batch.Dispose();
        }
    }

    // The columns the steps hand on against the batch they hand on: one field each, as the batch declares it.
    private static IEnumerable<string> Described(string cell, IReadOnlyList<PipeColumnInfo> columns, Schema schema)
    {
        if (columns.Count != schema.FieldsList.Count)
        {
            yield return $"{cell}: the steps describe {columns.Count} columns and hand on {schema.FieldsList.Count}";
            yield break;
        }
        for (var i = 0; i < columns.Count; i++)
            if (Describe(columns[i].Field) != Describe(schema.FieldsList[i]))
                yield return $"{cell}: column {i} is described {Describe(columns[i].Field)} and handed on as {Describe(schema.FieldsList[i])}";
    }

    // The column v of the output against the input's: its field as it was, and each cell read as it was.
    private static IEnumerable<string> SameColumn(string cell, RecordBatch input, IReadOnlyList<RecordBatch> output)
    {
        var field = input.Schema.GetFieldByName("v");
        var expected = Cells(input.Column("v"), field);
        var actual = new List<string>();
        foreach (var batch in output)
        {
            var index = batch.Schema.GetFieldIndex("v");
            if (index < 0) { yield return $"{cell}: column 'v' is gone"; yield break; }
            var outField = batch.Schema.GetFieldByIndex(index);
            if (Describe(outField) != Describe(field))
            {
                yield return $"{cell}: column 'v' went in as {Describe(field)} and came out as {Describe(outField)}";
                yield break;
            }
            actual.AddRange(Cells(batch.Column(index), outField));
        }
        if (!expected.SequenceEqual(actual))
            yield return $"{cell}: column 'v' went in as [{string.Join(", ", expected)}] and came out as [{string.Join(", ", actual)}]";
    }

    private static List<string> Cells(IArrowArray array, Field field)
    {
        if (!ArrowTypeMap.HasValueReading(field.DataType))
            return [Convert.ToHexString(Ipc(field, array))];
        var cells = new List<string>(array.Length);
        for (var i = 0; i < array.Length; i++)
            cells.Add(ConformanceValue.Of(ArrowTypeMapper.GetValueForField(array, field, i)));
        return cells;
    }

    private static byte[] Ipc(Field field, IArrowArray array)
    {
        using var stream = new MemoryStream();
        using (var batch = new RecordBatch(new Schema([field], null), [array], array.Length))
        using (var writer = new ArrowStreamWriter(stream, batch.Schema, leaveOpen: true))
        {
            writer.WriteRecordBatch(batch);
            writer.WriteEnd();
        }
        return stream.ToArray();
    }

    /// <summary>
    /// A timestamp of nanoseconds that no step touches keeps every digit, those under 100 ns included, which a
    /// <see cref="DateTime"/> does not hold: the steps hand its array on, never its values.
    /// </summary>
    [Fact]
    public async Task A_Timestamp_Of_Nanoseconds_Keeps_Its_Digits_Under_100_ns_Through_A_Step()
    {
        long[] instants = [1_704_164_645_123_456_789, 1_704_164_645_000_000_001];
        var type = new TimestampType(TimeUnit.Nanosecond, (string?)null);
        var values = new ArrowBuffer.Builder<long>().AppendRange(instants).Build();
        var v = new TimestampArray(new ArrayData(type, instants.Length, 0, 0, [ArrowBuffer.Empty, values]));
        var o = new Int32Array.Builder().Append(1).Append(2).Build();
        using var input = new RecordBatch(
            new Schema([new Field("o", Int32Type.Default, true), new Field("v", type, true)], null), [o, v], instants.Length);

        var (output, _) = await RunAsync(input, [.. TemplateBefore, .. TemplateAfter]);
        try
        {
            var written = output.SelectMany(b => ((TimestampArray)b.Column(b.Schema.GetFieldIndex("v"))).Values.ToArray()).ToArray();
            Assert.Equal(instants, written);
        }
        finally
        {
            foreach (var batch in output) batch.Dispose();
        }
    }

    private static RecordBatch InputBatch(ArrowTypeCase typeCase)
    {
        var v = typeCase.Build();
        var o = new Int32Array.Builder();
        for (var i = 0; i < v.Length; i++) o.Append(i + 1);
        var schema = new Schema([new Field("o", Int32Type.Default, true), typeCase.Field], null);
        return new RecordBatch(schema, [o.Build(), v], v.Length);
    }

    private static async Task<(IReadOnlyList<RecordBatch> Batches, IReadOnlyList<PipeColumnInfo> Columns)> RunAsync(RecordBatch input, string[] args)
    {
        var pipeline = new TransformerPipelineBuilder(Catalogue).Build(args);
        var reader = new OneBatchReader(input);
        IReadOnlyList<PipeColumnInfo> columns = reader.Columns!;
        var schemas = new Dictionary<IDataTransformer, (IReadOnlyList<PipeColumnInfo> In, IReadOnlyList<PipeColumnInfo> Out)>();
        foreach (var transformer in pipeline)
        {
            var inColumns = columns;
            columns = await PipelineExecutor.InitializeStepAsync(transformer, columns, CancellationToken.None);
            schemas[transformer] = (inColumns, columns);
        }

        var writer = new KeepingWriter();
        using var cts = new CancellationTokenSource();
        try
        {
            await PipelineExecutor.ExecuteAsync(
                reader, writer, pipeline, new PipelineOptions { BatchSize = 1024 },
                Mock.Of<IExportProgress>(), cts.Token);
        }
        catch
        {
            foreach (var batch in writer.Batches) batch.Dispose();
            throw;
        }
        finally
        {
            foreach (var transformer in pipeline)
                if (transformer is IAsyncDisposable disposable) await disposable.DisposeAsync();
        }
        return (writer.Batches, columns);
    }

    private static string Flatten(Exception ex)
    {
        var messages = new List<string>();
        for (var e = ex; e is not null; e = e.InnerException) messages.Add(e.Message);
        return string.Join(" -> ", messages);
    }

    private static string Describe(Field field)
    {
        var metadata = field.HasMetadata ? string.Join(",", field.Metadata.OrderBy(m => m.Key).Select(m => $"{m.Key}={m.Value}")) : "";
        return $"{field.Name}:{Spell(field.DataType)}{(field.IsNullable ? "?" : "")}{{{metadata}}}";
    }

    // The type in full: every parameter that changes how its buffers read, children included.
    private static string Spell(IArrowType type) => type switch
    {
        TimestampType t => $"timestamp[{t.Unit},{t.Timezone}]",
        Time32Type t => $"time32[{t.Unit}]",
        Time64Type t => $"time64[{t.Unit}]",
        DurationType t => $"duration[{t.Unit}]",
        Decimal32Type t => $"decimal32[{t.Precision},{t.Scale}]",
        Decimal64Type t => $"decimal64[{t.Precision},{t.Scale}]",
        Decimal128Type t => $"decimal128[{t.Precision},{t.Scale}]",
        Decimal256Type t => $"decimal256[{t.Precision},{t.Scale}]",
        FixedSizeBinaryType t => $"{t.Name}[{t.ByteWidth}]",
        IntervalType t => $"interval[{t.Unit}]",
        DictionaryType t => $"dictionary[{Spell(t.IndexType)},{Spell(t.ValueType)},{t.Ordered}]",
        UnionType t => $"union[{t.Mode},{string.Join(",", t.TypeIds)}]<{Children(t)}>",
        FixedSizeListType t => $"fixedlist[{t.ListSize}]<{Children(t)}>",
        RunEndEncodedType t => $"runend<{Spell(t.RunEndsDataType)},{Spell(t.ValuesDataType)}>",
        NestedType t => $"{t.Name}<{Children(t)}>",
        _ => type.Name,
    };

    private static string Children(NestedType type)
        => string.Join(",", type.Fields.Select(f => $"{f.Name}:{Spell(f.DataType)}{(f.IsNullable ? "?" : "")}"));

    private sealed class OneBatchReader(RecordBatch batch) : IStreamReader
    {
        public IReadOnlyList<PipeColumnInfo>? Columns { get; } = ArrowSchemaFactory.ToPipeColumns(batch.Schema);
        public Schema? Schema => batch.Schema;
        public Task OpenAsync(CancellationToken ct = default) => Task.CompletedTask;

        // The batch stays the test's: the engine gets its own reference to every column.
        public async IAsyncEnumerable<RecordBatch> ReadRecordBatchesAsync([EnumeratorCancellation] CancellationToken ct = default)
        {
            await Task.Yield();
            yield return ArrowOwnership.RetainAll(batch);
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class KeepingWriter : IDataWriter
    {
        public List<RecordBatch> Batches { get; } = [];
        public ValueTask InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask WriteRecordBatchAsync(RecordBatch batch, CancellationToken ct = default)
        {
            Batches.Add(batch);
            return ValueTask.CompletedTask;
        }
        public ValueTask CompleteAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask ExecuteCommandAsync(string command, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
