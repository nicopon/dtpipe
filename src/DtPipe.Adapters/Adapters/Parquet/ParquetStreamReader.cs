using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Serialization;
using Apache.Arrow.Types;
using DtPipe.Adapters.Common;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Infrastructure.Readers;
using DtPipe.Core.Models;
using EngineeredWood.IO;
using EngineeredWood.Parquet;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace DtPipe.Adapters.Parquet;

/// <summary>
/// Reads a Parquet file as Arrow batches of at most <see cref="BatchRows"/> rows, whatever the size of the file's row
/// groups: the pages of a batch are decoded straight into Arrow buffers. A file with a nested column is decoded one
/// row group at a time, since its levels cannot be cut anywhere else, and handed over in slices.
/// Each column is announced and read as <see cref="ParquetColumnReading"/> says, so the batches carry one
/// <see cref="Schema"/>, the one <see cref="Columns"/> describes.
/// </summary>
public class ParquetStreamReader : IStreamReader
{
    internal const int BatchRows = 32_768;

    // A registry of its own: the default one is process-wide state, which another reader could change.
    private static readonly ParquetReadOptions ReadOptions = new()
    {
        BatchSize = BatchRows,
        // One row group at a time: what is held is a window of pages and a batch, not several row groups.
        MaxConcurrentRowGroups = 1,
        DecimalOutput = DecimalOutputKind.Decimal128,
        // The bytes of an INT96, which ParquetInt96 counts: EngineeredWood drops what lies below the microsecond, and its
        // nanoseconds stop at 2262.
        Int96Output = Int96OutputKind.FixedSizeBinary,
        ExtensionRegistry = Registry(),
    };

    private readonly ReaderInput _input;
    private readonly ILogger _logger;
    private ParquetFileReader? _reader;
    private Stream? _stream;
    private ParquetColumnReading[] _readings = [];
    private int _isReading;

    public IReadOnlyList<PipeColumnInfo>? Columns { get; private set; }
    public Schema? Schema { get; private set; }

    // The columns as the file types them; they go on under Schema.
    private Schema? _announced;
    private CanonicalForm? _form;

    public ParquetStreamReader(string filePath, ILogger? logger = null)
        : this(ReaderInput.ForLocalFile(
            filePath,
            validateAccess: true,
            missingErrorPrefix: "Parquet file"), logger)
    {
    }

    internal ParquetStreamReader(ReaderInput input, ILogger? logger = null)
    {
        _input = input;
        _logger = logger ?? NullLogger.Instance;
    }

    public async Task OpenAsync(CancellationToken ct = default)
    {
        if (_logger.IsEnabled(LogLevel.Debug))
            _logger.LogDebug("Opening Parquet source: {Source}", _input.DisplayName);

        _reader = new ParquetFileReader(await OpenFileAsync(ct), ownsFile: false, ReadOptions);

        try
        {
            // The refusals judge the file's own schema, which still has the shape that tells a union from a struct.
            var file = await _reader.GetSchemaAsync(ct);
            var stored = await _reader.GetArrowSchemaAsync(ct);

            var fields = new Field[stored.FieldsList.Count];
            _readings = new ParquetColumnReading[fields.Length];
            for (var i = 0; i < fields.Length; i++)
            {
                _readings[i] = ParquetColumnReading.Of(file.Root.Children[i], stored.GetFieldByIndex(i));
                fields[i] = _readings[i].Announced;
            }

            _announced = new Schema(fields, null);
            _form = new CanonicalForm(_announced);
            Schema = _form.Schema;
            Columns = ArrowSchemaFactory.ToPipeColumns(Schema);
        }
        catch (ParquetFormatException fault)
        {
            throw NotParquet(fault);
        }
    }

    /// <summary>
    /// An object store's file by concurrent ranges, the near ones merged into one request; a local file through the
    /// handle of the stream its input opens. Any other stream is a pipe, which cannot give the footer first.
    /// </summary>
    private async Task<IRandomAccessFile> OpenFileAsync(CancellationToken ct)
    {
        if (await _input.OpenRangesAsync(ct) is { } ranges)
        {
            if (ranges.Length == 0)
                throw new InvalidOperationException($"Parquet file is empty: {_input.DisplayName}");
            return new CoalescingFileReader(new ObjectRandomAccessFile(ranges));
        }

        _stream = await _input.OpenReadAsync(ct);
        if (_stream is not FileStream file)
            throw new InvalidOperationException(
                $"Parquet is read from its end, which a pipe does not give ({_input.DisplayName}): write it to a file first, or pass arrow:-.");
        if (file.Length == 0)
            throw new InvalidOperationException($"Parquet file is empty: {_input.DisplayName}");
        return new StreamRandomAccessFile(file);
    }

    /// <summary>The rows the file holds, as its footer counts them. The file must be open.</summary>
    internal async Task<long> CountRowsAsync(CancellationToken ct)
    {
        if (_reader is null)
            throw new InvalidOperationException("Call OpenAsync first.");
        try
        {
            return (await _reader.ReadMetadataAsync(ct)).NumRows;
        }
        catch (ParquetFormatException fault)
        {
            throw NotParquet(fault);
        }
    }

    public async IAsyncEnumerable<RecordBatch> ReadRecordBatchesAsync([EnumeratorCancellation] CancellationToken ct = default)
    {
        if (_reader is null || Schema is null)
            throw new InvalidOperationException("Call OpenAsync first.");
        if (Interlocked.Exchange(ref _isReading, 1) == 1)
            throw new InvalidOperationException("Concurrent reads from the same ParquetStreamReader are not supported.");

        try
        {
            await using var batches = _reader.ReadAllAsync(cancellationToken: ct).GetAsyncEnumerator(ct);
            while (true)
            {
                RecordBatch read;
                try
                {
                    if (!await batches.MoveNextAsync().ConfigureAwait(false)) break;
                    read = batches.Current;
                }
                catch (ParquetFormatException fault)
                {
                    throw NotParquet(fault);
                }

                yield return _form!.Read(Announce(read));
            }
        }
        finally
        {
            Volatile.Write(ref _isReading, 0);
        }
    }

    // The batch EngineeredWood read is not disposed: its arrays move to the batch handed on, which owns them.
    private RecordBatch Announce(RecordBatch read)
    {
        var taken = read.Arrays.ToArray();
        var announced = new IArrowArray[taken.Length];
        var done = 0;
        try
        {
            for (; done < taken.Length; done++)
                announced[done] = _readings[done].Read(taken[done]);
            return new RecordBatch(_announced, announced, read.Length);
        }
        catch (Exception fault)
        {
            // The column that failed disposed what it held: the ones after it are still to be let go.
            for (var i = 0; i < done; i++) announced[i].Dispose();
            for (var i = done + 1; i < taken.Length; i++) taken[i].Dispose();

            if (fault is ArrowValueException { CauseTypeName: ParquetInt96.Finer } finer)
                throw new ColumnValueRefusedException(
                    $"A record of '{_input.DisplayName}'", finer.Column, "int96", "holds nanoseconds below the microsecond, which a timestamp is read at",
                    "Read it through DuckDB, which truncates it, for example with --sql over read_parquet.", finer);
            if (fault is ArrowValueException refusal)
                throw ColumnValueRefusedException.Unfit(refusal, _announced!, $"A record of '{_input.DisplayName}'", RemedyFor(refusal));
            throw;
        }
    }

    private static string RemedyFor(ArrowValueException refusal) => refusal.ArrowType is Decimal128Type or Decimal256Type
        ? "Read it through DuckDB and cast it there, to a double (approximate) or to text (exact), for example with --sql over read_parquet."
        : "Read it through DuckDB and cast it there, for example with --sql over read_parquet.";

    private InvalidDataException NotParquet(ParquetFormatException fault)
        => new($"{_input.DisplayName} is not a Parquet file this reader can read: {fault.Message}", fault);

    private static ExtensionTypeRegistry Registry()
    {
        var registry = new ExtensionTypeRegistry();
        registry.Register(GuidExtensionDefinition.Instance);
        return registry;
    }

    public async ValueTask DisposeAsync()
    {
        if (_reader is not null)
        {
            await _reader.DisposeAsync();
            _reader = null;
        }
        if (_stream is not null)
        {
            await _stream.DisposeAsync();
            _stream = null;
        }
    }
}
