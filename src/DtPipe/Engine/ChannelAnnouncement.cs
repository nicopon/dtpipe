using Apache.Arrow;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Abstractions.Dag;
using DtPipe.Core.Models;

namespace DtPipe.Engine;

/// <summary>
/// The writer of a branch other branches read, announcing on its channel what the branch sends: the schema of its first
/// batch, which a reader of the channel reads every cell by. A schema announced before the first batch would be a guess at
/// what the steps make of the reader's fields, and a row step leaves no field to guess from. A branch that sends no batch
/// announces, once its stream has ended, the schema its columns describe (<see cref="AnnounceUnsent"/>): a reader waits
/// for an announcement before it reads a row.
/// </summary>
internal sealed class ChannelAnnouncement : IColumnarDataWriter
{
    private readonly IColumnarDataWriter _inner;
    private readonly IMemoryChannelRegistry _registry;
    private readonly string _alias;
    private int _announced;

    public ChannelAnnouncement(IColumnarDataWriter inner, IMemoryChannelRegistry registry, string alias)
    {
        _inner = inner;
        _registry = registry;
        _alias = alias;
    }

    public ValueTask InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default)
        => _inner.InitializeAsync(columns, ct);

    public ValueTask WriteRecordBatchAsync(RecordBatch batch, CancellationToken ct = default)
    {
        Announce(batch.Schema);
        return _inner.WriteRecordBatchAsync(batch, ct);
    }

    /// <summary>Announces <paramref name="schema"/> when no batch has been sent; a branch that sent one has announced it.</summary>
    public void AnnounceUnsent(Schema schema) => Announce(schema);

    public ValueTask CompleteAsync(CancellationToken ct = default) => _inner.CompleteAsync(ct);

    public ValueTask ExecuteCommandAsync(string command, CancellationToken ct = default) => _inner.ExecuteCommandAsync(command, ct);

    public ValueTask DisposeAsync() => _inner.DisposeAsync();

    private void Announce(Schema schema)
    {
        if (Interlocked.Exchange(ref _announced, 1) == 0)
            _registry.UpdateArrowChannelSchema(_alias, schema);
    }
}
