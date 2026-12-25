using Apache.Arrow;
using Apache.Arrow.Ipc;
using System.IO.Pipes;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Infrastructure.Readers;

namespace DtPipe.Adapters.Arrow;

public class ArrowAdapterStreamReader : IStreamReader
{
    private static readonly Apache.Arrow.Ipc.ICompressionCodecFactory CodecFactory = new Apache.Arrow.Compression.CompressionCodecFactory();

    // A pipeline node's own excess edge always creates the pipe before launching the child that
    // reads this side of it, so under normal operation the connect is near-instant; the bound
    // exists only to fail loudly, naming the pipe, instead of hanging on a misconfigured one.
    private static readonly TimeSpan PipeConnectTimeout = TimeSpan.FromSeconds(10);

    private readonly string _path;
    private readonly ArrowReaderOptions _options;
    private readonly ILogger _logger;

    private Stream? _inputStream;
    private ArrowStreamTerminationProbe? _probe;
    private Apache.Arrow.Ipc.ArrowStreamReader? _arrowReader;
    private ArrowFileReader? _arrowFileReader;
    private CanonicalForm? _form;
    private bool _isIpcFile;

    public IReadOnlyList<PipeColumnInfo>? Columns { get; private set; }
    public Schema? Schema { get; private set; }

    private string Source => string.IsNullOrEmpty(_path) || _path == "-" ? "STDIN" : _path;

    public ArrowAdapterStreamReader(string path, ArrowReaderOptions options, ILogger? logger = null)
    {
        _path = path;
        _options = options;
        _logger = logger ?? NullLogger.Instance;
    }

    public async Task OpenAsync(CancellationToken ct = default)
    {
        if (string.IsNullOrEmpty(_path) || _path == "-")
        {
            if (!Console.IsInputRedirected)
            {
                throw new InvalidOperationException("Structure input (STDIN) is not redirected.");
            }
            _inputStream = Console.OpenStandardInput();
            _isIpcFile = false;
        }
        else if (ArrowPipeLocation.TryParse(_path, out var pipeName))
        {
            var client = new NamedPipeClientStream(".", pipeName, PipeDirection.In, PipeOptions.Asynchronous);
            try
            {
                await client.ConnectAsync((int)PipeConnectTimeout.TotalMilliseconds, ct);
            }
            catch (TimeoutException ex)
            {
                client.Dispose();
                throw new TimeoutException(
                    $"Arrow reader could not connect to named pipe '{pipeName}' within {PipeConnectTimeout.TotalSeconds:F0}s. " +
                    "Nothing was listening as a server on it.", ex);
            }
            _inputStream = client;
            _isIpcFile = false;
        }
        else
        {
            if (!File.Exists(_path))
                throw new FileNotFoundException($"Arrow file not found: {_path}", _path);

            _inputStream = new FileStream(_path, FileMode.Open, FileAccess.Read, FileShare.Read, 65536, FileOptions.Asynchronous);

            _isIpcFile = _path.EndsWith(".arrow", StringComparison.OrdinalIgnoreCase) ||
                         _path.EndsWith(".arrowfile", StringComparison.OrdinalIgnoreCase);
        }

        if (_isIpcFile)
        {
            _arrowFileReader = new ArrowFileReader(_inputStream, CodecFactory);
            _form = new CanonicalForm(_arrowFileReader.Schema);
            Schema = _form.Schema;
            Columns = MapSchema(Schema);
        }
        else
        {
            _probe = new ArrowStreamTerminationProbe(_inputStream);
            _arrowReader = new Apache.Arrow.Ipc.ArrowStreamReader(_probe, CodecFactory);
            // Reading the Arrow IPC schema can block synchronously on a live pipe or STDIN until bytes arrive
            // or the stream closes. Wait on ct and close the stream on cancellation so DAG abort cannot deadlock.
            ct.ThrowIfCancellationRequested();
            Schema? schema;
            try
            {
                schema = await Task.Run(() => _arrowReader.Schema).WaitAsync(ct);
            }
            catch (OperationCanceledException)
            {
                try { _inputStream?.Dispose(); } catch { }
                _inputStream = null;
                throw;
            }
            // The Arrow reader answers a stream that ends before its first message with no schema, not with a fault.
            if (schema is null)
                throw new EndOfStreamException(
                    $"Arrow stream '{Source}' is truncated: it ends before its schema, so the producer " +
                    "closed it or died before it wrote anything.");
            _form = new CanonicalForm(schema);
            Schema = _form.Schema;
            Columns = MapSchema(Schema);
        }
    }

    /// <summary>
    /// The one loop that pulls batches out of whichever reader was opened, and the one place that
    /// decides what the end of the data means.
    /// </summary>
    /// <remarks>
    /// Both public read methods go through this. Four copies of <c>if (batch == null) break;</c>
    /// lived here instead, and none of them asked whether the stream had ended or merely stopped —
    /// which is how a killed producer became a successful run. A second loop added beside this one
    /// starts that over.
    /// </remarks>
    private async IAsyncEnumerable<RecordBatch> ReadAllAsync(
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct)
    {
        if (Columns is null) throw new InvalidOperationException("Call OpenAsync first.");

        if (_isIpcFile && _arrowFileReader != null)
        {
            // The IPC file format carries its batch count in the footer, so a file that stops
            // short is a file whose footer disagrees with its body — say so rather than break.
            int count = await _arrowFileReader.RecordBatchCountAsync();
            for (int i = 0; i < count; i++)
            {
                var batch = await _arrowFileReader.ReadRecordBatchAsync(i, ct)
                    ?? throw new EndOfStreamException(
                        $"Arrow file '{Source}' is truncated: its footer declares {count} record " +
                        $"batches and the body runs out at {i}.");
                yield return _form!.Read(ArrowOwnership.TakeOwnership(batch));
            }
        }
        else if (_arrowReader != null)
        {
            while (true)
            {
                RecordBatch? batch;
                try
                {
                    batch = await _arrowReader.ReadNextRecordBatchAsync(ct).AsTask().WaitAsync(ct);
                }
                catch (OperationCanceledException)
                {
                    try { _inputStream?.Dispose(); } catch { }
                    _inputStream = null;
                    throw;
                }
                if (batch is null)
                {
                    EnsureStreamEnded();
                    yield break;
                }
                yield return _form!.Read(ArrowOwnership.TakeOwnership(batch));
            }
        }
    }

    /// <summary>
    /// Refuses a stream that stopped on a message boundary without its end-of-stream marker.
    /// </summary>
    private void EnsureStreamEnded()
    {
        if (_probe is not { SourceRanDry: true }) return;

        throw new EndOfStreamException(
            $"Arrow stream '{Source}' is truncated: it stops without the end-of-stream marker, so " +
            "the producer died or was killed before it finished writing. The rows read so far are " +
            "a partial result.");
    }

    public IAsyncEnumerable<RecordBatch> ReadRecordBatchesAsync(CancellationToken ct = default)
        => ReadAllAsync(ct);

    // The schema-to-columns rule has one home: a copy here drops the width an Arrow decimal declares.
    private static List<PipeColumnInfo> MapSchema(Schema schema)
        => ArrowSchemaFactory.ToPipeColumns(schema).ToList();

    public async ValueTask DisposeAsync()
    {
        if (_inputStream != null)
        {
            await _inputStream.DisposeAsync();
            _inputStream = null;
        }
    }
}
