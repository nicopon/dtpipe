using System.Globalization;
using Apache.Arrow.Types;
using CsvHelper;
using CsvHelper.Configuration;
using DtPipe.Adapters.Common;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Helpers;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Infrastructure.Readers;
using DtPipe.Core.Models;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Field = Apache.Arrow.Field;

namespace DtPipe.Adapters.Csv;

/// <summary>
/// Reads a CSV file as Arrow batches: a cell's text goes straight into the builder of its column
/// (<see cref="CsvColumn"/>), and a text its column's type does not read stops the run naming the column.
/// </summary>
public class CsvStreamReader : IStreamReader, IColumnTypeInferenceCapable, IBatchSizeConfigurable
{
    public Apache.Arrow.Schema? Schema { get; private set; }

    public int BatchSize { get; set; } = PipelineOptions.DefaultBatchSize;

    public long MaxBatchBytes { get; set; }

    private readonly ReaderInput _input;
    private readonly CsvReaderOptions _options;
    private readonly ILogger _logger;

    private Stream? _stream;
    private StreamReader? _streamReader;
    private CsvReader? _csvReader;
    private string[]? _headers;

    // Per-column parser: null means keep as string, non-null parses the raw cell value
    private Func<string, object?>?[]? _columnParsers;

    public IReadOnlyList<PipeColumnInfo>? Columns { get; private set; }

    public CsvStreamReader(string filePath, CsvReaderOptions options, ILogger? logger = null)
        : this(ReaderInput.ForLocalFile(
            filePath,
            validateAccess: true,
            missingErrorPrefix: "CSV file",
            bufferSize: 65536,
            fileOptions: FileOptions.Asynchronous | FileOptions.SequentialScan,
            requireRedirectedStdio: true,
            stdioErrorMessage: "Structure input (STDIN) is not redirected. To read from STDIN, pipe data into dtpipe (e.g. 'cat file.csv | dtpipe ...')."),
            options,
            logger)
    {
    }

    internal CsvStreamReader(ReaderInput input, CsvReaderOptions options, ILogger? logger = null)
    {
        _input = input;
        _options = options;
        _logger = logger ?? NullLogger.Instance;
    }

    public async Task OpenAsync(CancellationToken ct = default)
    {
        if (_input.IsStdio)
        {
            _streamReader = Decoded(await _input.OpenReadAsync(ct));
        }
        else
        {
            if (_logger.IsEnabled(LogLevel.Debug))
                _logger.LogDebug("Opening CSV source: {Source}", _input.DisplayName);

            _stream = await _input.OpenReadAsync(ct);
            if (_stream.CanSeek && _stream.Length == 0)
            {
                throw new InvalidOperationException(
                    $"CSV file has no header line, so it declares no columns: {_input.DisplayName}. "
                    + "A file holding only a header row is read normally, as zero rows.");
            }
            _streamReader = Decoded(_stream, bufferSize: 65536, leaveOpen: true);
        }

        _csvReader = Parsed(_streamReader, leaveOpen: true);
        _headers = await ReadHeadersAsync(_csvReader);

        if (!string.IsNullOrWhiteSpace(_options.Schema))
        {
            var declared = CanonicalForm.Of(ArrowSchemaSerializer.Deserialize(_options.Schema)).FieldsList;
            // A schema taken when the file held no row says no type: the columns are typed as if nothing were declared.
            if (!declared.Any(PipeColumnInfo.IsTypeUnseen))
            {
                Publish(_headers.Select(header => FieldOf(header, declared)));
                return;
            }
        }

        // Build column parsers from --column-types option (or auto-inferred types)
        var typeOverrides = TextColumnTypes.Declared(_options.ColumnTypes);
        if (_headers.Length > 0 && typeOverrides.Keys.Except(_headers, StringComparer.OrdinalIgnoreCase).ToList() is { Count: > 0 } missing)
            throw new InvalidOperationException(
                $"CSV: --column-types names a column {TextDecoding.SourceName(_input.DisplayName)} does not have: {string.Join(", ", missing.Select(name => $"'{name}'"))}. It has: {string.Join(", ", _headers)}.");

        var unseen = false;

        // Auto-infer types when --auto-column-types is set, no explicit --column-types given, and MaxSample > 0
        if (_options.AutoColumnTypes && string.IsNullOrWhiteSpace(_options.ColumnTypes)
            && _input.CanReopen
            && _options.MaxSample > 0)
        {
            try
            {
                var (inferred, rows) = await SampleColumnTypesAsync(_options.MaxSample, ct);
                unseen = rows == 0;
                if (inferred.Count > 0)
                {
                    _autoAppliedTypes = inferred;
                    typeOverrides = inferred.ToDictionary(kv => kv.Key, kv => TypeHelper.ParseTypeHint(kv.Value)!, StringComparer.OrdinalIgnoreCase);
                }
            }
            // A remote input's fault is never a type that cannot be inferred: taken for one, it would end in text
            // columns and exit code 0 over an object that changed or could not be read.
            // Nor are bytes the encoding does not decode: the read would refuse them, or a bound would hide them.
            catch (Exception ex) when (_input.IsLocal && !ct.IsCancellationRequested && ex is not UndecodableTextException)
            {
                _logger.LogWarning(ex, "Auto column-type inference failed, falling back to string columns.");
            }
        }

        // Derive column schema: use declared type when available, otherwise string
        Publish(_headers.Select(header =>
        {
            var field = new PipeColumnInfo(header, typeOverrides.TryGetValue(header, out var type) ? type : typeof(string), true).Field;
            return unseen ? PipeColumnInfo.UnseenType(field) : field;
        }));
    }

    /// <summary>Publishes <paramref name="fields"/>, one per header, each read by the parser of its type.</summary>
    private void Publish(IEnumerable<Field> fields)
    {
        Columns = fields.Select(field => new PipeColumnInfo(field)).ToList();
        _columnParsers = Columns.Select(column => BuildParser(column.ClrType)).ToArray();
        Schema = ArrowSchemaFactory.Create(Columns);
    }

    /// <summary>
    /// The field of the column <paramref name="header"/> names under a declared schema, whatever its case, the exact spelling
    /// first. A column the schema does not have, or declares of a type no cell is read in, is text: the engine compares what
    /// is published with what was declared.
    /// </summary>
    private static Field FieldOf(string header, IReadOnlyList<Field> declared)
    {
        var field = declared.FirstOrDefault(f => f.Name == header)
            ?? declared.FirstOrDefault(f => string.Equals(f.Name, header, StringComparison.OrdinalIgnoreCase));
        if (field is null) return new Field(header, StringType.Default, true);

        var column = new PipeColumnInfo(field).Renamed(header);
        return column.Field.DataType is StringType || BuildParser(column.ClrType) is not null
            ? column.Field
            : new Field(header, StringType.Default, true);
    }

    private StreamReader Decoded(Stream stream, int bufferSize = -1, bool leaveOpen = false) =>
        TextDecoding.Read(stream, _options.Encoding, "CSV", _input.DisplayName, bufferSize, leaveOpen);

    private CsvReader Parsed(StreamReader text, bool leaveOpen = false) => new(text, new CsvConfiguration(CultureInfo.InvariantCulture)
    {
        Delimiter = _options.Separator,
        HasHeaderRecord = _options.HasHeader,
        MissingFieldFound = null,
        BadDataFound = null
    }, leaveOpen);

    /// <summary>The names the header gives the columns, or one per cell of the first row of a file without a header, which is then the current record.</summary>
    private async Task<string[]> ReadHeadersAsync(CsvReader csv)
    {
        var any = await csv.ReadAsync();
        if (!_options.HasHeader)
            return any ? [.. Enumerable.Range(0, csv.Parser.Count).Select(i => $"Column{i}")] : [];

        csv.ReadHeader();
        return csv.HeaderRecord ?? [];
    }

    private IReadOnlyDictionary<string, string>? _autoAppliedTypes;
    public IReadOnlyDictionary<string, string>? AutoAppliedTypes => _autoAppliedTypes;
    public int MaxSample => _options.MaxSample;

    private bool _isDisposed;

    public async IAsyncEnumerable<Apache.Arrow.RecordBatch> ReadRecordBatchesAsync(
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        if (_csvReader is null || _headers is null || _columnParsers is null || Schema is null)
            throw new InvalidOperationException("Call OpenAsync first.");

        var rows = Math.Max(1, BatchSize);
        var columns = NewColumns(rows);
        var count = 0;
        long bytes = 0;

        // For no-header mode, first row is already read in OpenAsync
        var pending = !_options.HasHeader && _csvReader.Parser.Row == 1;

        while (!_isDisposed)
        {
            ct.ThrowIfCancellationRequested();

            if (pending) pending = false;
            else if (!await _csvReader.ReadAsync()) break;

            bytes += AppendRow(columns);
            count++;
            if (count >= rows || (MaxBatchBytes > 0 && bytes >= MaxBatchBytes))
            {
                yield return Build(columns, count);
                columns = NewColumns(rows);
                count = 0;
                bytes = 0;
            }
        }

        if (count > 0) yield return Build(columns, count);
    }

    private Apache.Arrow.RecordBatch Build(CsvColumn[] columns, int count)
        => new(Schema, columns.Select(c => c.Build()).ToArray(), count);

    private CsvColumn[] NewColumns(int rows)
    {
        var columns = new CsvColumn[Columns!.Count];
        for (var i = 0; i < columns.Length; i++)
            columns[i] = CsvColumn.For(Schema!.GetFieldByIndex(i), Columns[i].ClrType, _columnParsers![i], rows);
        return columns;
    }

    /// <summary>
    /// Reads the current record into <paramref name="columns"/>: an empty cell of a typed column is null, a
    /// text column keeps its text, and a text a typed column does not read stops the run. Returns the text's length.
    /// </summary>
    private long AppendRow(CsvColumn[] columns)
    {
        long length = 0;
        for (var i = 0; i < columns.Length; i++)
        {
            var raw = _csvReader!.GetField(i);
            if (raw is null || (raw.Length == 0 && _columnParsers![i] is not null))
            {
                if (!Columns![i].IsNullable)
                    throw TypedTextCell.Missing($"CSV line {_csvReader.Parser.RawRow}", Columns[i].Field);
                columns[i].AppendNull();
                continue;
            }

            length += raw.Length;
            if (!columns[i].Append(raw))
                TypedTextCell.Refuse($"CSV line {_csvReader.Parser.RawRow}", _headers![i], Columns![i].ClrType,
                    _autoAppliedTypes != null ? _options.MaxSample : null);
        }
        return length;
    }

    /// <inheritdoc />
    public async Task<IReadOnlyDictionary<string, string>> InferColumnTypesAsync(int sampleRows, CancellationToken ct = default)
        => sampleRows <= 0 || !_input.CanReopen ? new Dictionary<string, string>() : (await SampleColumnTypesAsync(sampleRows, ct)).Types;

    /// <summary>The types the first rows suggest, and how many rows were read for it: none leaves every type unknown.</summary>
    private async Task<(IReadOnlyDictionary<string, string> Types, int Rows)> SampleColumnTypesAsync(int sampleRows, CancellationToken ct)
    {
        // A stream of its own: the one the run reads stays at its first row.
        await using var fs = await _input.OpenReadAsync(ct);
        using var csv = Parsed(Decoded(fs));
        var headers = await ReadHeadersAsync(csv);

        var samples = headers.Select(_ => new List<string>()).ToArray();
        int rowCount = 0;

        // The names of a file without a header come from its first row, which is the current record.
        var current = !_options.HasHeader && headers.Length > 0;
        while (rowCount < sampleRows && (current || await csv.ReadAsync()))
        {
            current = false;
            for (int i = 0; i < headers.Length; i++)
            {
                if (csv.GetField(i) is { } cell && !string.IsNullOrWhiteSpace(cell)) samples[i].Add(cell);
            }
            rowCount++;
        }

        var suggestions = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        for (int i = 0; i < headers.Length; i++)
        {
            if (TextColumnTypes.Infer(samples[i], ReadBool) is { } hint) suggestions[headers[i]] = hint;
        }
        return (suggestions, rowCount);
    }

    public async ValueTask DisposeAsync()
    {
        if (_isDisposed) return;
        _isDisposed = true;

        if (_csvReader != null)
        {
            _csvReader.Dispose();
            _csvReader = null;
        }

        if (_streamReader != null)
        {
            _streamReader.Dispose();
            _streamReader = null;
        }

        if (_stream != null)
        {
            await _stream.DisposeAsync();
            _stream = null;
        }
    }

    /// <summary>
    /// The parser of a non-empty cell, null for a column kept as text: <see cref="TypedTextCell.ParserOf"/>, but for the two
    /// types CSV spells its own way.
    /// </summary>
    private static Func<string, object?>? BuildParser(Type clrType)
        => clrType == typeof(Guid) ? ReadUuid
         : clrType == typeof(bool) ? ReadBool
         : TypedTextCell.ParserOf(clrType);

    /// <summary>A uuid in its usual form, or the base64 of its bytes as <see cref="Guid.ToByteArray()"/> gives them.</summary>
    private static object ReadUuid(string text)
    {
        if (Guid.TryParse(text, out var value)) return value;

        Span<byte> bytes = stackalloc byte[16];
        return text.Length == 24 && Convert.TryFromBase64String(text, bytes, out var written) && written == bytes.Length
            ? new Guid(bytes)
            : TypedTextCell.Unreadable;
    }

    /// <summary><c>true</c> and <c>false</c> in any case; <c>yes</c> and <c>no</c> in lower case only.</summary>
    private static object ReadBool(string text)
        => bool.TryParse(text, out var value) ? value : text switch
        {
            "1" or "yes" => true,
            "0" or "no" => false,
            _ => TypedTextCell.Unreadable
        };
}
