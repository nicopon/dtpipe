using Apache.Arrow;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using Microsoft.Extensions.Logging;
using System.Threading.Channels;

namespace DtPipe.Adapters.MemoryChannel;

/// <summary>
/// An IDataWriter that pushes RecordBatches into a Channel&lt;RecordBatch&gt;
/// for downstream Arrow consumers.
/// </summary>
public sealed class ArrowMemoryChannelDataWriter : IColumnarDataWriter
{
    private readonly ChannelWriter<RecordBatch> _writer;
    private readonly string _alias;
    private readonly ILogger<ArrowMemoryChannelDataWriter> _logger;

    public ArrowMemoryChannelDataWriter(
        ChannelWriter<RecordBatch> writer,
        string alias,
        ILogger<ArrowMemoryChannelDataWriter> logger)
    {
        _writer = writer;
        _alias = alias;
        _logger = logger;
    }

    /// <remarks>
    /// Announces nothing: the engine announces the channel's schema from the first batch its branch sends
    /// (<c>ChannelAnnouncement</c>), since a schema read off the columns describes no unit, zone or extension.
    /// </remarks>
    public ValueTask InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default)
    {
        _logger.LogInformation("Arrow channel '{Alias}' initialized (Pure Columnar).", _alias);
        return ValueTask.CompletedTask;
    }

    public async ValueTask WriteRecordBatchAsync(RecordBatch batch, CancellationToken ct = default)
    {
        await _writer.WriteAsync(batch, ct);
    }

    public ValueTask CompleteAsync(CancellationToken ct = default)
    {
        _writer.TryComplete();
        _logger.LogInformation("Arrow channel '{Alias}' marked as complete.", _alias);
        return ValueTask.CompletedTask;
    }

    public ValueTask ExecuteCommandAsync(string command, CancellationToken ct = default)
    {
        throw new NotSupportedException("Executing raw commands is not supported for memory channels.");
    }

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}
