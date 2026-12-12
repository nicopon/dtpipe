using System.Globalization;
using System.Text;
using CsvHelper;
using CsvHelper.Configuration;
using DtPipe.Adapters.Common;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Helpers;
using Apache.Arrow.Serialization.Mapping;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace DtPipe.Adapters.Csv;

/// <summary>
/// Reads a CSV file as rows (<see cref="ReadBatchesAsync"/>) or as Arrow batches
/// (<see cref="ReadRecordBatchesAsync"/>). A cell reads to the same value on both paths: the batches take a
/// cell's text straight into the builder of its column (<see cref="CsvColumn"/>), and a text its column's
/// type does not read stops the run naming the column on either.
/// </summary>
public class CsvStreamReader : IColumnarStreamReader, IColumnTypeInferenceCapable, IBatchSizeConfigurable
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
        var encoding = Encoding.GetEncoding(_options.Encoding);

        if (_input.IsStdio)
        {
            _streamReader = new StreamReader(await _input.OpenReadAsync(ct), encoding);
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
            _streamReader = new StreamReader(_stream, encoding, detectEncodingFromByteOrderMarks: true, bufferSize: 65536, leaveOpen: true);
        }

        var config = new CsvConfiguration(CultureInfo.InvariantCulture)
        {
            Delimiter = _options.Separator,
            HasHeaderRecord = _options.HasHeader,
            MissingFieldFound = null,
            BadDataFound = null
        };

        _csvReader = new CsvReader(_streamReader, config, leaveOpen: true);

        if (_options.HasHeader)
        {
            await _csvReader.ReadAsync();
            _csvReader.ReadHeader();
            _headers = _csvReader.HeaderRecord ?? Array.Empty<string>();
        }
        else
        {
            if (await _csvReader.ReadAsync())
            {
                var fieldCount = _csvReader.Parser.Count;
                _headers = Enumerable.Range(0, fieldCount).Select(i => $"Column{i}").ToArray();
            }
            else
            {
                _headers = Array.Empty<string>();
            }
        }

        // Build column parsers from --column-types option (or auto-inferred types)
        var typeOverrides = ParseColumnTypesOption(_options.ColumnTypes);

        // Auto-infer types when --auto-column-types is set, no explicit --column-types given, and MaxSample > 0
        if (_options.AutoColumnTypes && string.IsNullOrWhiteSpace(_options.ColumnTypes)
            && _input.CanReopen
            && _options.MaxSample > 0)
        {
            try
            {
                var inferred = await InferColumnTypesAsync(_options.MaxSample, ct);
                if (inferred.Count > 0)
                {
                    _autoAppliedTypes = inferred;
                    typeOverrides = inferred
                        .Select(kv => (kv.Key, Type: ResolveHintToClrType(kv.Value)))
                        .Where(x => x.Type != null)
                        .ToDictionary(x => x.Key, x => x.Type!, StringComparer.OrdinalIgnoreCase);
                }
            }
            // A remote input's fault is never a type that cannot be inferred: taken for one, it would end in text
            // columns and exit code 0 over an object that changed or could not be read.
            catch (Exception ex) when (_input.IsLocal && !ct.IsCancellationRequested)
            {
                _logger.LogWarning(ex, "Auto column-type inference failed, falling back to string columns.");
            }
        }

        _columnParsers = BuildColumnParsers(_headers, typeOverrides);

        // Derive column schema: use declared type when available, otherwise string
        Columns = _headers.Select((h, i) =>
        {
            var clrType = typeOverrides.TryGetValue(h, out var t) ? t : typeof(string);
            return new PipeColumnInfo(h, clrType, true);
        }).ToList();
        Schema = ArrowSchemaFactory.Create(Columns);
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

    public async IAsyncEnumerable<ReadOnlyMemory<object?[]>> ReadBatchesAsync(
        int batchSize,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        if (_csvReader is null || _headers is null || _columnParsers is null)
            throw new InvalidOperationException("Call OpenAsync first.");

        var batch = new object?[batchSize][];
        var index = 0;

        // For no-header mode, first row is already read in OpenAsync
        if (!_options.HasHeader && _csvReader.Parser.Row == 1)
        {
            var row = ParseRow(_headers.Length, _columnParsers);
            batch[index++] = row;
        }

        while (!_isDisposed)
        {
            ct.ThrowIfCancellationRequested();

            if (!await _csvReader.ReadAsync()) break;

            var row = ParseRow(_headers.Length, _columnParsers);
            batch[index++] = row;

            if (index >= batchSize)
            {
                yield return new ReadOnlyMemory<object?[]>(batch, 0, index);
                batch = new object?[batchSize][];
                index = 0;
            }
        }

        if (index > 0)
        {
            yield return new ReadOnlyMemory<object?[]>(batch, 0, index);
        }
    }

    /// <inheritdoc />
    public async Task<IReadOnlyDictionary<string, string>> InferColumnTypesAsync(int sampleRows, CancellationToken ct = default)
    {
        if (sampleRows <= 0 || !_input.CanReopen)
            return new Dictionary<string, string>();

        var encoding = Encoding.GetEncoding(_options.Encoding);
        var config = new CsvConfiguration(CultureInfo.InvariantCulture)
        {
            Delimiter = _options.Separator,
            HasHeaderRecord = _options.HasHeader,
            MissingFieldFound = null,
            BadDataFound = null
        };

        // Use a separate stream handle so we don't interfere with the main reader
        await using var fs = await _input.OpenReadAsync(ct);
        using var sr = new StreamReader(fs, encoding);
        using var csv = new CsvReader(sr, config);

        string[] headers;
        if (_options.HasHeader)
        {
            await csv.ReadAsync();
            csv.ReadHeader();
            headers = csv.HeaderRecord ?? Array.Empty<string>();
        }
        else
        {
            if (!await csv.ReadAsync()) return new Dictionary<string, string>();
            var count = csv.Parser.Count;
            headers = Enumerable.Range(0, count).Select(i => $"Column{i}").ToArray();
        }

        // Per-column sample values
        var samples = headers.Select(_ => new List<string>()).ToArray();
        int rowCount = 0;

        while (rowCount < sampleRows && await csv.ReadAsync())
        {
            for (int i = 0; i < headers.Length; i++)
            {
                var raw = csv.GetField(i) ?? "";
                if (!string.IsNullOrWhiteSpace(raw))
                    samples[i].Add(raw);
            }
            rowCount++;
        }

        var suggestions = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        for (int i = 0; i < headers.Length; i++)
        {
            var hint = InferTypeHint(samples[i]);
            if (hint != null) suggestions[headers[i]] = hint;
        }
        return suggestions;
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

    // ── Helpers ───────────────────────────────────────────────────────────────

    private object?[] ParseRow(int columnCount, Func<string, object?>?[] parsers)
    {
        var row = new object?[columnCount];
        for (int i = 0; i < columnCount; i++)
        {
            var raw = _csvReader!.GetField(i);
            if (raw == null || parsers[i] is not { } parser)
            {
                row[i] = raw;
                continue;
            }

            var value = TypedTextCell.Parse(parser, raw);
            if (ReferenceEquals(value, TypedTextCell.Unreadable))
                TypedTextCell.Refuse($"CSV line {_csvReader.Parser.RawRow}", _headers![i], Columns![i].ClrType,
                    _autoAppliedTypes != null ? _options.MaxSample : null);
            row[i] = value;
        }
        return row;
    }

    /// <summary>Parses "Col1:type1,Col2:type2" into a name → CLR type dictionary.</summary>
    private static Dictionary<string, Type> ParseColumnTypesOption(string spec)
    {
        var result = new Dictionary<string, Type>(StringComparer.OrdinalIgnoreCase);
        if (string.IsNullOrWhiteSpace(spec)) return result;

        foreach (var entry in spec.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            var idx = entry.IndexOf(':');
            if (idx <= 0) continue;
            var name = entry[..idx].Trim();
            var typeName = entry[(idx + 1)..].Trim();
            result[name] = DtPipe.Core.Helpers.TypeHelper.RequireTypeHint("--column-types", name, typeName);
        }
        return result;
    }

    /// <summary>Maps a hint string to the CLR type the column will carry in the pipeline.</summary>
    private static Type? ResolveHintToClrType(string hint) => DtPipe.Core.Helpers.TypeHelper.ParseTypeHint(hint);

    /// <summary>
    /// Builds per-column parser functions. A null parser keeps the cell as text; any other one reads
    /// a non-empty cell under <see cref="TypedTextCell"/>'s rule.
    /// </summary>
    private static Func<string, object?>?[] BuildColumnParsers(string[] headers, Dictionary<string, Type> overrides)
    {
        var parsers = new Func<string, object?>?[headers.Length];
        for (int i = 0; i < headers.Length; i++)
        {
            parsers[i] = overrides.TryGetValue(headers[i], out var t) ? BuildParser(t) : null;
        }
        return parsers;
    }

    /// <summary>
    /// The parser of a typed column, or null for a text column. It returns
    /// <see cref="TypedTextCell.Unreadable"/> for a text it does not read.
    /// </summary>
    private static Func<string, object?>? BuildParser(Type clrType)
    {
        if (clrType == typeof(Guid))
            return static s =>
            {
                // Standard UUID string format: xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
                if (Guid.TryParse(s, out var g)) return g;
                // Base64 (24-char) fallback — stored as raw bytes, re-interpret as RFC 4122
                if (s.Length == 24 && s.EndsWith("==", StringComparison.Ordinal))
                {
                    try
                    {
                        var bytes = Convert.FromBase64String(s);
                        if (bytes.Length == 16)
                            // Base64 bytes were produced by Guid.ToByteArray() → reconstruct Guid
                            return new Guid(bytes);
                    }
                    catch { /* fall through */ }
                }
                return TypedTextCell.Unreadable;
            };

        if (clrType == typeof(int))
            return static s => TextNumber.TryReadInteger(s, out int v) ? v : TypedTextCell.Unreadable;

        if (clrType == typeof(long))
            return static s => TextNumber.TryReadInteger(s, out long v) ? v : TypedTextCell.Unreadable;

        if (clrType == typeof(double))
            return static s => TextNumber.TryReadDouble(s, out var v) ? v : TypedTextCell.Unreadable;

        if (clrType == typeof(float))
            return static s => TextNumber.TryReadFloat(s, out var v) ? v : TypedTextCell.Unreadable;

        if (clrType == typeof(decimal))
            return static s => TextNumber.TryReadDecimal(s, out var v) && DecimalWidth.Undeclared.TryRead(v, out var read) ? read : TypedTextCell.Unreadable;

        if (clrType == typeof(bool))
            return static s =>
            {
                if (bool.TryParse(s, out var b)) return b;
                return s switch { "1" or "yes" or "true" => true, "0" or "no" or "false" => false, _ => TypedTextCell.Unreadable };
            };

        if (clrType == typeof(DateTime))
            return TypedTextCell.ReadDateTime;

        if (clrType == typeof(DateTimeOffset))
            return TypedTextCell.ReadDateTimeOffset;

        // A string column, or a type no parser reads: the cell stays text.
        return null;
    }

    /// <summary>
    /// Infers the most specific type hint for a list of sample string values.
    /// Returns null when all values are strings with no detectable pattern.
    /// </summary>
    private static string? InferTypeHint(List<string> samples)
    {
        if (samples.Count == 0) return null;

        // Try each type in precedence order — first one that matches ALL samples wins
        bool allMatch(Func<string, bool> test) => samples.All(test);

        if (allMatch(s => Guid.TryParse(s, out _)))
            return "uuid";

        if (allMatch(s => TextNumber.TryReadInteger<long>(s, out _)))
        {
            // Prefer int32 when all values fit
            return samples.All(s => TextNumber.TryReadInteger<int>(s, out _))
                ? "int32" : "int64";
        }

        if (TextNumber.InferHint(samples) is { } number)
            return number;

        if (allMatch(s => bool.TryParse(s, out _) || s is "0" or "1" or "yes" or "no"))
            return "bool";

        if (allMatch(TypedTextCell.ReadsAsDate))
            return "datetime";

        return null;
    }
}
