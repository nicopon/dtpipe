using Apache.Arrow;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Abstractions.Dag;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using System.Runtime.CompilerServices;
using System.Threading.Channels;

namespace DtPipe.Adapters.MemoryChannel;

/// <summary>
/// Reads the Arrow batches of an in-memory channel, under the schema the branch that writes it announced.
/// </summary>
public sealed class ArrowMemoryChannelStreamReader : IColumnarStreamReader
{
    private readonly ChannelReader<RecordBatch> _reader;
    private readonly IMemoryChannelRegistry _registry;
    private readonly string _alias;
    private IReadOnlyList<PipeColumnInfo>? _columns;

    public ArrowMemoryChannelStreamReader(ChannelReader<RecordBatch> reader, IMemoryChannelRegistry registry, string alias)
    {
        _reader = reader;
        _registry = registry;
        _alias = alias;
    }

    public IReadOnlyList<PipeColumnInfo>? Columns => _columns;
    public Schema? Schema { get; private set; }

    public async Task OpenAsync(CancellationToken ct = default)
    {
        Schema = await _registry.WaitForArrowChannelSchemaAsync(_alias, ct);
        _columns = ArrowSchemaFactory.ToPipeColumns(Schema).ToList();
    }

    public async IAsyncEnumerable<RecordBatch> ReadRecordBatchesAsync([EnumeratorCancellation] CancellationToken ct = default)
    {
        // Batches flow downstream unchanged — the segment runner or writer that consumes this
        // stream owns and disposes each one (.claude/rules/engine-invariants.md › "RecordBatch ownership").
        await foreach (var batch in _reader.ReadAllAsync(ct))
        {
            yield return batch;
        }
    }

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}
