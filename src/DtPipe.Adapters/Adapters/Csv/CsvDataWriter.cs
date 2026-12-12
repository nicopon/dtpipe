using System.Globalization;
using System.Text;
using System.Text.Json;
using CsvHelper;
using CsvHelper.Configuration;
using Apache.Arrow.Serialization.Mapping;
using DtPipe.Adapters.Common;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using Microsoft.IO;

namespace DtPipe.Adapters.Csv;

public sealed class CsvDataWriter : IEitherShapeWriter, IRequiresOptions<CsvWriterOptions>, ISchemaInspector, IColumnTypeGate
{
    /// <summary>The writer reads every value and renders a composite as JSON, so it refuses only a type with no reading.</summary>
    public IReadOnlyList<ColumnTypeRefusal> RefuseColumns(Apache.Arrow.Schema schema)
        => DtPipe.Adapters.Shared.Infrastructure.ColumnTypeRefusals.Collect(schema, _ => null);

    // Shared RecyclableMemoryStreamManager for all instances
    private static readonly RecyclableMemoryStreamManager MemoryStreamManager = new(
        new RecyclableMemoryStreamManager.Options
        {
            BlockSize = 128 * 1024,        // 128KB blocks
            LargeBufferMultiple = 1024 * 1024, // 1MB large buffers
            MaximumBufferSize = 16 * 1024 * 1024, // 16MB max
            GenerateCallStacks = false
        });

    private readonly WriterOutput _output;
    private readonly CsvWriterOptions _options;

    // Initialized in InitializeAsync
    private Stream? _outputStream;
    private RecyclableMemoryStream? _memoryStream;
    private StreamWriter? _streamWriter;
    private CsvWriter? _csvWriter;

    private IReadOnlyList<PipeColumnInfo>? _columns;
    private int _rowsInBuffer;
    private const int FlushThreshold = 1000; // Flush every N rows

    public CsvDataWriter(string outputPath) : this(outputPath, new CsvWriterOptions())
    {
    }

    public CsvDataWriter(string outputPath, CsvWriterOptions options)
        : this(WriterOutput.ForLocalFile(outputPath, createDirectory: true), options)
    {
    }

    internal CsvDataWriter(WriterOutput output, CsvWriterOptions options)
    {
        _output = output;
        _options = options;
    }

    public bool RequiresTargetInspection => false;

    public async Task<TargetSchemaInfo?> InspectTargetAsync(CancellationToken ct = default)
    {
        if (!_output.IsLocal)
        {
            return null;
        }

        var outputPath = _output.LocalPath;

        if (outputPath == "-")
        {
            // For stdout, we assume new/overwrite.
            return new TargetSchemaInfo([], false, null, null, null);
        }

        if (string.IsNullOrEmpty(outputPath))
        {
            throw new InvalidOperationException("Output path is required. Use '-' for standard output.");
        }

        if (!File.Exists(outputPath))
        {
            return new TargetSchemaInfo([], false, null, null, null);
        }

        try
        {
            // Simple CSV inspection: Read header
            using var reader = new StreamReader(outputPath);
            var headerLine = await reader.ReadLineAsync(ct);
            if (string.IsNullOrEmpty(headerLine))
            {
                return new TargetSchemaInfo([], true, 0, new FileInfo(outputPath).Length, null);
            }

            // Parse header using same separator options if possible, or naive split
            // Using CsvHelper to parse just the header is safer
            using var stringReader = new StringReader(headerLine);
            var config = new CsvConfiguration(CultureInfo.InvariantCulture)
            {
                Delimiter = _options.Separator,
                Quote = _options.Quote,
                HasHeaderRecord = true
            };
            using var csvParser = new CsvParser(stringReader, config);
            if (await csvParser.ReadAsync())
            {
                var headers = csvParser.Record;
                if (headers != null)
                {
                    var columns = headers.Select(h => new TargetColumnInfo(
                        h,
                        "STRING",
                        typeof(string),
                        true,
                        false,
                        false,
                        null, null, null
                    )).ToList();

                    return new TargetSchemaInfo(columns, true, null, new FileInfo(outputPath).Length, null);
                }
            }

            return new TargetSchemaInfo([], true, null, new FileInfo(outputPath).Length, null);
        }
        catch (Exception)
        {
            return null;
        }
    }

    public ValueTask InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default)
    {
        foreach (var col in columns) EnsureRenderable(col);

        _outputStream = _output.Open();

        // Use RecyclableMemoryStream as intermediate buffer
        _memoryStream = (RecyclableMemoryStream)MemoryStreamManager.GetStream("CsvDataWriter");
        // Avoid writing UTF-8 BOM as it can interfere with some readers (like our own CsvStreamReader when detection is off)
        var encoding = new UTF8Encoding(false);
        _streamWriter = new StreamWriter(_memoryStream, encoding, bufferSize: 65536, leaveOpen: true);

        // DuckDB-compatible CSV configuration
        var config = new CsvConfiguration(CultureInfo.InvariantCulture)
        {
            HasHeaderRecord = _options.Header,
            Delimiter = _options.Separator,
            Quote = _options.Quote,
            ShouldQuote = args => ShouldQuoteField(args.Field, _options)
        };
        _csvWriter = new CsvWriter(_streamWriter, config, leaveOpen: true);

        _columns = columns;

        if (_options.Header)
        {
            foreach (var col in columns)
            {
                _csvWriter.WriteField(col.Name);
            }
            _csvWriter.NextRecord();
        }
        return ValueTask.CompletedTask;
    }

    /// <summary>
    /// Writes a batch as text, a cell by the reading of its column (<see cref="ArrowTypeMap.CompileValueReader"/>)
    /// and the spelling of <see cref="FormatValue"/>. The columns of the commonest types spell their cell with no
    /// value in between; a text spelled that way is the one the general reading gives.
    /// </summary>
    public async ValueTask WriteRecordBatchAsync(Apache.Arrow.RecordBatch batch, CancellationToken ct = default)
    {
        if (_columns is null || _csvWriter is null)
            throw new InvalidOperationException("Call InitializeAsync first.");

        using (batch)
        {
            var cells = new Func<int, string?>[batch.ColumnCount];
            for (var c = 0; c < cells.Length; c++)
                cells[c] = Cell(batch.Column(c), batch.Schema.GetFieldByIndex(c), _columns[c]);

            for (var r = 0; r < batch.Length; r++)
            {
                for (var c = 0; c < cells.Length; c++) _csvWriter.WriteField(cells[c](r));
                _csvWriter.NextRecord();
                _rowsInBuffer++;

                // Flush the memory stream to the file periodically
                if (_rowsInBuffer >= FlushThreshold) await FlushBufferToFileAsync(ct);
            }
        }
    }

    /// <summary>
    /// Writes rows as text, a cell by <see cref="FormatValue"/>. The writer takes either shape, so a chain that ends
    /// in a row step reaches it with no bridge back to Arrow; a cell is spelled alike from a row and from a batch.
    /// </summary>
    public async ValueTask WriteBatchAsync(IReadOnlyList<object?[]> rows, CancellationToken ct = default)
    {
        if (_columns is null || _csvWriter is null)
            throw new InvalidOperationException("Call InitializeAsync first.");

        foreach (var row in rows)
        {
            for (var i = 0; i < row.Length; i++)
            {
                var formatted = FormatValue(row[i], _columns[i]);
                _csvWriter.WriteField(formatted);
            }
            _csvWriter.NextRecord();
            _rowsInBuffer++;
        }

        // Flush memory stream to file periodically
        if (_rowsInBuffer >= FlushThreshold)
        {
            await FlushBufferToFileAsync(ct);
        }
    }

    private Func<int, string?> Cell(Apache.Arrow.IArrowArray array, Apache.Arrow.Field field, PipeColumnInfo column)
    {
        var none = _options.NullValue;
        switch (array)
        {
            case Apache.Arrow.StringArray a:
                return r => a.IsNull(r) ? none : a.GetString(r);
            case Apache.Arrow.Int64Array a:
                return r => a.GetValue(r) is { } v ? v.ToString(CultureInfo.InvariantCulture) : none;
            case Apache.Arrow.Int32Array a:
                return r => a.GetValue(r) is { } v ? v.ToString(CultureInfo.InvariantCulture) : none;
            case Apache.Arrow.DoubleArray a:
                return r => a.GetValue(r) is { } v ? FormatDouble(v) : none;
            case Apache.Arrow.BooleanArray a:
                return r => a.GetValue(r) is { } v ? (v ? "true" : "false") : none;
            case Apache.Arrow.TimestampArray a when string.IsNullOrEmpty(((Apache.Arrow.Types.TimestampType)field.DataType).Timezone):
                return r => a.GetTimestamp(r) is { } v
                    ? TemporalNormalization.ToWallClock(v).ToString(_options.TimestampFormat, CultureInfo.InvariantCulture)
                    : none;
            default:
                var read = ArrowTypeMap.CompileValueReader(array, field);
                return r => FormatValue(read(r), column);
        }
    }

    private async ValueTask FlushBufferToFileAsync(CancellationToken ct)
    {
        if (_csvWriter is null || _streamWriter is null || _memoryStream is null || _outputStream is null) return;

        await _csvWriter.FlushAsync();
        await _streamWriter.FlushAsync(ct);

        // Copy from memory stream to file
        _memoryStream.Position = 0;
        await _memoryStream.CopyToAsync(_outputStream, ct);
        await _outputStream.FlushAsync(ct);

        // Reset memory stream for reuse
        _memoryStream.SetLength(0);
        _rowsInBuffer = 0;
    }

    /// <summary>
    /// Rejects, at init, a column whose type FormatValue could only render through
    /// <see cref="object.ToString"/> — which yields the type name, not the data. Without this a
    /// DuckDB LIST column produced a file full of "System.Collections.Generic.List`1[...]" and
    /// exit 0. Checked once per column: the per-cell path must stay free of type inspection.
    /// </summary>
    private static void EnsureRenderable(PipeColumnInfo column)
    {
        var type = Nullable.GetUnderlyingType(column.ClrType) ?? column.ClrType;

        // A dynamic column carries no type to judge; its values are shaped at write time.
        if (type == typeof(object)) return;
        // Rendered by a dedicated case in FormatValue.
        if (typeof(System.Collections.IEnumerable).IsAssignableFrom(type)) return;
        // Anything that overrides ToString() renders itself meaningfully (Guid, enums, numbers…).
        if (type.GetMethod("ToString", Type.EmptyTypes)?.DeclaringType != typeof(object)) return;

        throw new NotSupportedException(
            $"Column '{column.Name}' has type {type.Name}, which the CSV writer cannot render as text. " +
            "Project it to a supported type in your query, for example by casting it to JSON or text.");
    }

    private string? FormatValue(object? value, PipeColumnInfo column)
    {
        if (value is null)
        {
            // If _options.NullValue is null, CsvHelper typically writes an empty string by default for nullable types,
            // but we explicitly return the configured null value here.
            return _options.NullValue;
        }

        return value switch
        {
            // Each temporal type in its own ISO 8601 form: a date as a date, a time of day to the
            // microsecond, a wall clock as a timestamp, and an instant with the offset that makes it one.
            DateOnly d => d.ToString(_options.DateFormat, CultureInfo.InvariantCulture),
            TimeOnly t => t.ToString("HH:mm:ss.ffffff", CultureInfo.InvariantCulture),
            DateTime dt => dt.ToString(_options.TimestampFormat, CultureInfo.InvariantCulture),
            DateTimeOffset dto => dto.ToString(_options.TimestampFormat, CultureInfo.InvariantCulture)
                + dto.ToString("zzz", CultureInfo.InvariantCulture),

            // Numbers - use invariant culture with configured decimal separator
            decimal d => FormatDecimal(d),
            double d => FormatDouble(d),
            float f => FormatFloat(f),

            // Binary data as Base64 (DuckDB can decode with decode(x, 'base64'))
            byte[] bytes => Convert.ToBase64String(bytes),

            // Boolean as true/false (DuckDB native format)
            bool b => b ? "true" : "false",

            // Complex structures (e.g. from Arrow StructType) as JSON
            System.Collections.IDictionary dict => JsonSerializer.Serialize(dict),

            // string is IEnumerable, so it must be matched before the collection case below —
            // otherwise every text cell would be written as a JSON array of characters.
            string s => s,

            // Collections (e.g. from Arrow ListType) as JSON. Serialized against the runtime
            // type: against IEnumerable, System.Text.Json emits an empty object.
            System.Collections.IEnumerable seq => JsonSerializer.Serialize(seq, seq.GetType()),

            // Everything else as string
            _ => Convert.ToString(value, CultureInfo.InvariantCulture)
        };
    }

    private string FormatDecimal(decimal value)
    {
        var str = value.ToString(CultureInfo.InvariantCulture);
        if (_options.DecimalSeparator != ".")
            str = str.Replace(".", _options.DecimalSeparator);
        return str;
    }

    private string FormatDouble(double value)
    {
        // The shortest spelling that reads back as the same value: a fixed 17 digits writes 0.1 as
        // 0.10000000000000001, which inference reads back as a decimal.
        var str = value.ToString("R", CultureInfo.InvariantCulture);
        if (_options.DecimalSeparator != ".")
            str = str.Replace(".", _options.DecimalSeparator);
        return str;
    }

    private string FormatFloat(float value)
    {
        var str = value.ToString("R", CultureInfo.InvariantCulture);
        if (_options.DecimalSeparator != ".")
            str = str.Replace(".", _options.DecimalSeparator);
        return str;
    }

    private static bool ShouldQuoteField(string? field, CsvWriterOptions options)
    {
        if (string.IsNullOrEmpty(field))
            return false;

        return field.Contains(options.Separator) ||
               field.Contains(options.Quote) ||
               field.Contains('\n') ||
               field.Contains('\r');
    }

    public async ValueTask CompleteAsync(CancellationToken ct = default)
    {
        // Unconditional. InitializeAsync writes the header into the buffer before any row exists,
        // so gating this on the row count discarded the header along with them: a pipeline whose
        // filter matched nothing produced a 0-byte file that this adapter's own reader then
        // refuses. The schema survives an empty result, the way it already does for Parquet.
        await FlushBufferToFileAsync(ct);

        if (_outputStream != null)
            await _outputStream.FlushAsync(ct);

        if (_csvWriter != null) { await _csvWriter.DisposeAsync(); _csvWriter = null; }
        if (_streamWriter != null) { await _streamWriter.DisposeAsync(); _streamWriter = null; }
        if (_memoryStream != null) { await _memoryStream.DisposeAsync(); _memoryStream = null; }

        await _output.CommitAsync(ct);

        if (_outputStream != null)
        {
            await _outputStream.DisposeAsync();
            _outputStream = null;
        }
    }

    public ValueTask ExecuteCommandAsync(string command, CancellationToken ct = default)
    {
        throw new NotSupportedException("Executing raw commands is not supported for CSV targets.");
    }

    public async ValueTask DisposeAsync()
    {
        // An output nothing committed is abandoned before the encoder is torn down.
        await _output.AbandonAsync();
        try
        {
            if (_csvWriter != null) { await _csvWriter.DisposeAsync(); _csvWriter = null; }
            if (_streamWriter != null) { await _streamWriter.DisposeAsync(); _streamWriter = null; }
            if (_memoryStream != null) { await _memoryStream.DisposeAsync(); _memoryStream = null; }
        }
        finally
        {
            if (_outputStream != null) { await _outputStream.DisposeAsync(); _outputStream = null; }
        }
    }
}
