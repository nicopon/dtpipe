using Apache.Arrow;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Abstractions.Dag;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;

namespace DtPipe.Engine;

/// <summary>
/// The writer of a branch other branches read, announcing on its channel what the branch sends before any row: the
/// schema of the columns its writer is told, each one's field being what the batches carry. A reader of the channel
/// reads every cell by it, and a branch that reads the channel opens on it, so an announcement waits for no row.
/// </summary>
internal sealed class ChannelAnnouncement : IColumnarDataWriter
{
    private readonly IColumnarDataWriter _inner;
    private readonly IMemoryChannelRegistry _registry;
    private readonly string _alias;

    public ChannelAnnouncement(IColumnarDataWriter inner, IMemoryChannelRegistry registry, string alias)
    {
        _inner = inner;
        _registry = registry;
        _alias = alias;
    }

    public ValueTask InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default)
    {
        _registry.UpdateArrowChannelSchema(_alias, ArrowSchemaFactory.Create(columns));
        return _inner.InitializeAsync(columns, ct);
    }

    public ValueTask WriteRecordBatchAsync(RecordBatch batch, CancellationToken ct = default) => _inner.WriteRecordBatchAsync(batch, ct);

    public ValueTask CompleteAsync(CancellationToken ct = default) => _inner.CompleteAsync(ct);

    public ValueTask ExecuteCommandAsync(string command, CancellationToken ct = default) => _inner.ExecuteCommandAsync(command, ct);

    public ValueTask DisposeAsync() => _inner.DisposeAsync();
}
