using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using Xunit;

namespace DtPipe.Tests.Unit.Core;

/// <summary>
/// An Arrow decimal always carries a precision and scale, so a width the source never declared
/// would read back as a declared (38,18) once a schema is turned into columns again. The default
/// is marked, and a column that goes through the schema keeps what the source said.
/// </summary>
public class UndeclaredDecimalTests
{
    [Fact]
    public void A_Decimal_With_No_Declared_Width_Is_Marked()
    {
        var field = ArrowSchemaFactory.Create(new[] { new PipeColumnInfo("d", typeof(decimal), true) }).FieldsList[0];

        Assert.True(ArrowTypeMap.IsUndeclaredDecimal(field));
    }

    [Fact]
    public void A_Declared_Decimal_Is_Not_Marked_Even_At_The_Default_Width()
    {
        var fields = ArrowSchemaFactory.Create(new[]
        {
            new PipeColumnInfo("a", typeof(decimal), true, Precision: 38, Scale: 18),
            new PipeColumnInfo("b", typeof(decimal), true, Precision: 10, Scale: 2),
        }).FieldsList;

        Assert.All(fields, f => Assert.False(ArrowTypeMap.IsUndeclaredDecimal(f)));
    }

    [Fact]
    public void A_Declaration_The_Engine_Cannot_Express_Falls_Back_To_The_Marked_Default()
    {
        var field = ArrowSchemaFactory.Create(new[] { new PipeColumnInfo("d", typeof(decimal), true, Precision: 60, Scale: 2) }).FieldsList[0];

        Assert.True(ArrowTypeMap.IsUndeclaredDecimal(field));
    }

    [Fact]
    public void A_Column_Keeps_What_The_Source_Declared_Through_The_Schema()
    {
        var columns = new[]
        {
            new PipeColumnInfo("declared", typeof(decimal), true, Precision: 38, Scale: 18),
            new PipeColumnInfo("narrow", typeof(decimal), true, Precision: 10, Scale: 2),
            new PipeColumnInfo("none", typeof(decimal), true),
        };

        var back = ArrowSchemaFactory.ToPipeColumns(ArrowSchemaFactory.Create(columns));

        Assert.Equal((38, 18), (back[0].Precision, back[0].Scale));
        Assert.Equal((10, 2), (back[1].Precision, back[1].Scale));
        Assert.Null(back[2].Precision);
        Assert.Null(back[2].Scale);
    }

    [Fact]
    public void The_Mark_Survives_A_Schema_File_And_Stays_Off_A_Declared_Decimal()
    {
        var schema = ArrowSchemaFactory.Create(new[]
        {
            new PipeColumnInfo("none", typeof(decimal), true),
            new PipeColumnInfo("declared", typeof(decimal), true, Precision: 38, Scale: 18),
        });

        var json = ArrowSchemaSerializer.SerializeCompact(schema);
        var read = ArrowSchemaSerializer.Deserialize(json);

        Assert.True(ArrowTypeMap.IsUndeclaredDecimal(read.FieldsList[0]));
        Assert.False(ArrowTypeMap.IsUndeclaredDecimal(read.FieldsList[1]));
    }

    [Fact]
    public void A_Contract_Written_Before_The_Mark_Reads_As_Declared()
    {
        // No metadata on a decimal: every schema written before the mark existed.
        var read = ArrowSchemaSerializer.Deserialize(
            "{\"fields\":[{\"name\":\"d\",\"nullable\":true,\"type\":\"decimal128:38:18\"}]}");

        var column = ArrowSchemaFactory.ToPipeColumns(read)[0];

        Assert.Equal((38, 18), (column.Precision, column.Scale));
    }

    [Fact]
    public async Task A_Column_Built_From_Rows_Is_Announced_With_Its_Declared_Or_Undeclared_Width()
    {
        // The rows of a row step, bridged to Arrow for the channel another branch reads: the channel announces the columns.
        IReadOnlyList<PipeColumnInfo> columns =
        [
            new PipeColumnInfo("id", typeof(int), true),
            new PipeColumnInfo("none", typeof(decimal), true),
            new PipeColumnInfo("narrow", typeof(decimal), true, Precision: 10, Scale: 2),
        ];
        var registry = new DtPipe.Core.Pipelines.Dag.MemoryChannelRegistry();
        registry.RegisterArrowChannel("a", System.Threading.Channels.Channel.CreateUnbounded<RecordBatch>(), new Schema([], null));
        var announcement = new DtPipe.Engine.ChannelAnnouncement(new DisposingWriter(), registry, "a");
        var executor = new DtPipe.Engine.PipelineExecutor([], Microsoft.Extensions.Logging.Abstractions.NullLogger<DtPipe.Engine.PipelineExecutor>.Instance);

        await announcement.InitializeAsync(columns, TestContext.Current.CancellationToken);
        await foreach (var batch in executor.BridgeRowsToColumnarAsync(Rows(), columns, batchSize: 10, maxBatchBytes: 0, TestContext.Current.CancellationToken))
            await announcement.WriteRecordBatchAsync(batch, TestContext.Current.CancellationToken);
        var announced = await registry.WaitForArrowChannelSchemaAsync("a", TestContext.Current.CancellationToken);

        Assert.True(ArrowTypeMap.IsUndeclaredDecimal(announced.FieldsList[1]));
        Assert.False(ArrowTypeMap.IsUndeclaredDecimal(announced.FieldsList[2]));
        Assert.Equal((10, 2), (((Decimal128Type)announced.FieldsList[2].DataType).Precision, ((Decimal128Type)announced.FieldsList[2].DataType).Scale));
    }

    private static async IAsyncEnumerable<IReadOnlyList<object?>> Rows()
    {
        await Task.Yield();
        yield return new object?[] { 1, 1.5m, 1.25m };
    }

    private sealed class DisposingWriter : DtPipe.Core.Abstractions.IColumnarDataWriter
    {
        public ValueTask InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask WriteRecordBatchAsync(RecordBatch batch, CancellationToken ct = default)
        {
            batch.Dispose();
            return ValueTask.CompletedTask;
        }
        public ValueTask CompleteAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask ExecuteCommandAsync(string command, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    [Fact]
    public void A_Non_Decimal_Is_Never_Undeclared()
        => Assert.False(ArrowTypeMap.IsUndeclaredDecimal(
            new Field("n", Int32Type.Default, true, new Dictionary<string, string> { [ArrowTypeMap.DecimalWidthKey] = ArrowTypeMap.UndeclaredDecimalWidth })));
}
