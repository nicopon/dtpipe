using Apache.Arrow;
using Apache.Arrow.Types;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Core.Pipelines.Dag;
using Xunit;

namespace DtPipe.Tests.Unit.Core;

public class MemoryChannelRegistryTests
{
    /// <summary>
    /// A branch announces before its first row, by the fields of the columns its writer is told: a struct column is
    /// announced as its field describes it, the field the batches carry.
    /// </summary>
    [Fact]
    public async Task A_Struct_Column_Is_Announced_As_Its_Field_Describes_It()
    {
        var registry = new MemoryChannelRegistry();
        registry.RegisterArrowChannel("orders", System.Threading.Channels.Channel.CreateUnbounded<RecordBatch>(), new Schema([], null));
        var user = new StructType([new Field("name", StringType.Default, true)]);
        var sent = new Schema([new Field("id", Int32Type.Default, true), new Field("user", user, true)], null);
        var announcement = new DtPipe.Engine.ChannelAnnouncement(new KeepingWriter(), registry, "orders");

        await announcement.InitializeAsync(ArrowSchemaFactory.ToPipeColumns(sent), TestContext.Current.CancellationToken);

        var schema = await registry.WaitForArrowChannelSchemaAsync("orders", TestContext.Current.CancellationToken);
        Assert.Equal(["id", "user"], schema.FieldsList.Select(f => f.Name));
        Assert.Same(sent.FieldsList[1], schema.FieldsList[1]);
        Assert.Same(schema, registry.GetArrowChannel("orders")!.Value.Schema);
    }

    private sealed class KeepingWriter : DtPipe.Core.Abstractions.IColumnarDataWriter
    {
        public ValueTask InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask WriteRecordBatchAsync(RecordBatch batch, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask CompleteAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask ExecuteCommandAsync(string command, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    [Fact]
    public void FlatSchema_ShouldOverwriteSimpleArrowSchema()
    {
        // Arrange
        var registry = new MemoryChannelRegistry();
        var alias = "simple";

        // 1. Register a simple Arrow schema (no structs/lists)
        var simpleSchema = new Schema.Builder()
            .Field(f => f.Name("id").DataType(Int32Type.Default))
            .Build();

        registry.RegisterArrowChannel(alias, System.Threading.Channels.Channel.CreateUnbounded<RecordBatch>(), simpleSchema);

        // 2. Perform a row-based update with new columns
        var rowColumns = new List<PipeColumnInfo>
        {
            new("id", typeof(int), true),
            new("name", typeof(string), true)
        };

        // Act
        registry.UpdateArrowChannelSchema(alias, ArrowSchemaFactory.Create(rowColumns));

        // Assert
        var schema = registry.GetArrowChannel(alias)!.Value.Schema;

        // Should have 2 columns now
        Assert.Equal(2, schema.FieldsList.Count);
        Assert.Equal("name", schema.FieldsList[1].Name);
    }
}
