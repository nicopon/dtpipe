using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using Apache.Arrow.Serialization.Mapping;
using DtPipe.Adapters.Common;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Helpers;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using System.Linq;
using System.Collections;
using DtPipe.Core.Infrastructure.Discovery;

namespace DtPipe.Adapters.JsonL;

public class JsonLStreamReader : IStreamReader, IColumnTypeInferenceCapable, IBatchSizeConfigurable
{
    private const int DefaultBatchSize = 1000;
    private readonly ReaderInput _input;
    private readonly JsonLReaderOptions _options;
    private readonly ILogger _logger;

    private Stream? _stream;
    private StreamReader? _streamReader;

    public int BatchSize { get; set; } = DefaultBatchSize;
    public long MaxBatchBytes { get; set; }

    public IReadOnlyList<PipeColumnInfo>? Columns { get; private set; }
    public Schema? Schema { get; private set; }

    public JsonLStreamReader(string filePath, JsonLReaderOptions options, ILogger? logger = null)
        : this(ReaderInput.ForLocalFile(
            filePath,
            bufferSize: 4096,
            fileOptions: FileOptions.Asynchronous),
            options,
            logger)
    {
    }

    internal JsonLStreamReader(ReaderInput input, JsonLReaderOptions options, ILogger? logger = null)
    {
        _input = input;
        _options = options;
        _logger = logger ?? NullLogger.Instance;
        _isResetSupported = _input.CanReopen;
    }

    private bool _isResetSupported;
    // Records consumed during schema inference are buffered here and replayed during data extraction.
    // This enables single-pass processing even for large files where Reset() would be expensive.
    // Each entry keeps where its record stood (see _position), so a replayed record is named as a fresh read names it.
    private readonly List<(object Raw, long Position)> _inferenceBuffer = new();

    // --path only: held across the inference pass and the real pass instead of re-navigating from a
    // cold reader each time, which would resume wherever the first pass left the stream (end of file
    // for a small array, mid-array for a large one) rather than at the start of the target array.
    private IAsyncEnumerator<JsonElement>? _pathElementEnumerator;
    private readonly CancellationTokenSource _pathElementsCts = new();
    private int _bufferPos = 0;
    private bool _isBufferingActive = true;

    private IReadOnlyDictionary<string, string>? _autoAppliedTypes;
    public IReadOnlyDictionary<string, string>? AutoAppliedTypes => _autoAppliedTypes;
    public int MaxSample => _options.MaxSample;

    // Gives each value of a record to its column, and refuses a key the schema has no column for, which would be written
    // nowhere. --column-types is a projection, whose other keys are left out.
    private RecordShape? _shape;

    // The columns whose values are read into their type here, so the Arrow serializer and a row consumer
    // both receive that type, and a value it does not hold stops the run at its cell. The type is the
    // one --column-types declares or, without it, the one the sample gave (_typesInferred); a replayed
    // sample record is read through the same readers as a fresh one. A struct or list column the
    // sample gave reads each field and item the same way (Nested).
    private ColumnsByName<ColumnReading>? _readings;
    private bool _typesInferred;
    private sealed record TypedColumn(string Name, Type Type, Func<JsonElement, object?> Read, JsonLNestedReader? Nested = null);

    // A column of no Typed takes the JSON value as it is, or its text where the column is one.
    private sealed record ColumnReading(TypedColumn? Typed, bool IsText);

    // Where the record being read stands: its line in the file (blank lines counted), or its rank in
    // the array under --path.
    private long _position;

    private void ReadAs(Dictionary<string, TypedColumn> typed)
    {
        _readings = new ColumnsByName<ColumnReading>();
        foreach (var column in Columns!)
            _readings.TryAdd(column.Name, new ColumnReading(typed.GetValueOrDefault(column.Name), column.ClrType == typeof(string)));
    }

    public async Task OpenAsync(CancellationToken ct = default)
    {
        if (!string.IsNullOrWhiteSpace(_options.Schema))
        {
            // Highest priority: full Arrow schema provided (from --schema-load or --export-job YAML).
            // Captures complete structure including nested StructType / ListType.
            BuildSchemaFromArrowJson(_options.Schema);
            _shape = RecordShape.Of(Schema!, sampled: null);
            await ResetReaderAsync(ct);
        }
        else if (!string.IsNullOrWhiteSpace(_options.ColumnTypes))
        {
            // Flat scalar type overrides declared by the user via --json-column-types.
            BuildSchemaFromColumnTypes();
            _shape = RecordShape.Projecting(Schema!);
            await ResetReaderAsync(ct);
        }
        else
        {
            if (_options.MaxSample <= 0)
            {
                throw new InvalidOperationException(
                    $"JSONL: '--max-sample {_options.MaxSample}' leaves no record to infer the schema from, and no schema was declared. " +
                    "Declare the columns with '--schema-load' or '--column-types', or give a sample of 1 or more.");
            }

            await ResetReaderAsync(ct);
            await InferSchemaAsync(ct);
            await ResetReaderAsync(ct);
            _shape = RecordShape.Of(Schema!, _options.MaxSample);
        }

        _isBufferingActive = false; // Stop adding new records to buffer, but keep what we have.
        _bufferPos = 0; // Prepare to drain from start
    }

    private void BuildSchemaFromArrowJson(string schemaJson)
    {
        var arrowSchema = NestedTextColumns.Declared(DtPipe.Core.Infrastructure.Arrow.ArrowSchemaSerializer.Deserialize(schemaJson));
        Schema = arrowSchema;
        Columns = ArrowSchemaFactory.ToPipeColumns(arrowSchema);
        var typed = new Dictionary<string, TypedColumn>(StringComparer.Ordinal);
        for (var i = 0; i < Columns.Count; i++)
        {
            var column = Columns[i];
            if (JsonLTypedValue.BuildReader(column.ClrType, DecimalWidth.Of(column.Precision, column.Scale)) is { } read)
                typed[column.Name] = new TypedColumn(column.Name, column.ClrType, read);
            else if (JsonLNestedReader.Of(arrowSchema.FieldsList[i]) is { } nested)
                typed[column.Name] = new TypedColumn(column.Name, column.ClrType, nested.Read, nested);
        }
        ReadAs(typed);
        _logger.LogInformation("JsonLStreamReader: Schema loaded from JSON ({Count} fields). Path: {Path}",
            arrowSchema.FieldsList.Count, _options.Path ?? "(root)");
    }

    private async Task ResetReaderAsync(CancellationToken ct)
    {
        _bufferPos = 0; // Reset buffer pointer to allow re-reading from start of buffer

        if (!_isResetSupported)
        {
            // STDIN: We cannot reset. If we already have a stream, we keep it.
            if (_streamReader == null)
            {
                _streamReader = Decoded(await _input.OpenReadAsync(ct));
            }
            return;
        }

        // File/remote-based: If we already have a reader but haven't buffered anything yet,
        // OR if we specifically want to discard everything and start over from the source,
        // we close and re-open.
        if (_inferenceBuffer.Count == 0)
        {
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

            _stream = await _input.OpenReadAsync(ct);
            _streamReader = Decoded(_stream, leaveOpen: true);
        }
    }

    private StreamReader Decoded(Stream stream, bool leaveOpen = false) =>
        TextDecoding.Read(stream, _options.Encoding, "JSONL", _input.DisplayName, leaveOpen: leaveOpen);

    private IAsyncEnumerable<JsonElement> ElementsOf(Stream stream, string[] pathParts, CancellationToken ct) =>
        JsonStreamingPathReader.StreamArrayAsync(
            TextDecoding.ReadUtf8(stream, _options.Encoding, "JSON", _input.DisplayName), pathParts, ct);

    private async Task InferSchemaAsync(CancellationToken ct)
    {
        if (_streamReader == null) throw new InvalidOperationException("StreamReader is null.");

        Dictionary<string, object?>? merged = null;
        int count = 0;

        await foreach (var record in EnumerateRawRecordsAsync(ct))
        {
            if (record is Dictionary<string, object?> current)
            {
                merged ??= new Dictionary<string, object?>(StringComparer.OrdinalIgnoreCase);
                SchemaDiscoveryHelper.DeepMergeSchemas(merged, current);
            }

            count++;
            if (count >= _options.MaxSample) break;
        }

        if (merged == null)
        {
            Columns = System.Array.Empty<PipeColumnInfo>();
            Schema = new Schema(Enumerable.Empty<Field>(), null);
            return;
        }

        var columns = new List<PipeColumnInfo>();
        var fields = new List<Field>();
        var autoApplied = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        var typed = new Dictionary<string, TypedColumn>(StringComparer.Ordinal);

        foreach (var kvp in merged)
        {
            var (type, arrowType) = InferTypes(kvp.Key, kvp.Value);
            var inferred = NestedTextColumns.Declared(InferredField(kvp.Key, arrowType));
            columns.Add(new PipeColumnInfo(inferred));
            fields.Add(inferred);
            if (JsonLTypedValue.BuildReader(type) is { } read)
                typed[kvp.Key] = new TypedColumn(kvp.Key, type, read);
            else if (JsonLNestedReader.Of(inferred) is { } nested)
                typed[kvp.Key] = new TypedColumn(kvp.Key, type, nested.Read, nested);

            var hint = DtPipe.Core.Helpers.TypeHelper.HintFor(type);
            if (hint != null) autoApplied[kvp.Key] = hint;
        }

        _autoAppliedTypes = autoApplied;
        Columns = columns;
        Schema = new Schema(fields, null);
        ReadAs(typed);
        _typesInferred = true;
        _logger.LogInformation("JsonLStreamReader: Inferred schema with {Count} columns. Path: {Path}", columns.Count, _options.Path ?? "(root)");
    }

    private void BuildSchemaFromColumnTypes()
    {
        var overrides = ParseColumnTypesOption(_options.ColumnTypes);
        var columns = new List<PipeColumnInfo>();
        var fields = new List<Field>();
        var typed = new Dictionary<string, TypedColumn>(StringComparer.Ordinal);

        foreach (var kvp in overrides)
        {
            var clrType = DtPipe.Core.Helpers.TypeHelper.RequireTypeHint("--column-types", kvp.Key, kvp.Value);
            var arrowResult = ArrowTypeMapper.GetLogicalType(clrType);
            if (JsonLTypedValue.BuildReader(clrType) is { } read)
                typed[kvp.Key] = new TypedColumn(kvp.Key, clrType, read);
            var field = arrowResult.Metadata != null
                ? new Field(kvp.Key, arrowResult.ArrowType, true, arrowResult.Metadata)
                : new Field(kvp.Key, arrowResult.ArrowType, true);
            columns.Add(new PipeColumnInfo(field));
            fields.Add(field);
        }

        Columns = columns;
        Schema = new Schema(fields, null);
        ReadAs(typed);
        _logger.LogInformation("JsonLStreamReader: Schema built from ColumnTypes with {Count} columns. Path: {Path}", columns.Count, _options.Path ?? "(root)");
    }

    // ── IColumnTypeInferenceCapable ───────────────────────────────────────────

    public async Task<IReadOnlyDictionary<string, string>> InferColumnTypesAsync(
        int sampleRows, CancellationToken ct = default)
    {
        if (!_isResetSupported)
            return new Dictionary<string, string>(); // STDIN cannot be re-read

        Dictionary<string, object?>? merged = null;
        int count = 0;

        if (string.IsNullOrEmpty(_options.Path))
        {
            // Classic JSONL: read N lines from a fresh stream
            await using var fs = await _input.OpenReadAsync(ct);
            using var sr = Decoded(fs);

            while (count < sampleRows && !ct.IsCancellationRequested)
            {
                var line = await sr.ReadLineAsync(ct);
                if (line == null) break;
                if (string.IsNullOrWhiteSpace(line)) continue;

                var dict = ParseLineToDictionary(line);
                merged ??= new Dictionary<string, object?>(StringComparer.OrdinalIgnoreCase);
                SchemaDiscoveryHelper.DeepMergeSchemas(merged, dict);
                count++;
            }
        }
        else
        {
            // Hierarchical JSON: stream elements via JsonStreamingPathReader
            var pathParts = _options.Path.Split('.', StringSplitOptions.RemoveEmptyEntries);
            await using var fs = await _input.OpenReadAsync(ct);

            await foreach (var element in ElementsOf(fs, pathParts, ct))
            {
                var converted = ToValue(element);
                if (converted is Dictionary<string, object?> d)
                {
                    merged ??= new Dictionary<string, object?>(StringComparer.OrdinalIgnoreCase);
                    SchemaDiscoveryHelper.DeepMergeSchemas(merged, d);
                }
                count++;
                if (count >= sampleRows) break;
            }
        }

        if (merged == null) return new Dictionary<string, string>();

        var result = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var kvp in merged)
        {
            var (clrType, _) = InferTypes(kvp.Key, kvp.Value);
            var hint = DtPipe.Core.Helpers.TypeHelper.HintFor(clrType);
            if (hint != null) result[kvp.Key] = hint;
        }
        return result;
    }

    // Raw material only: a line's text (classic) or a standalone JsonElement (hierarchical). Replaying
    // a buffered sample record through the same builder a fresh read uses — rather than keeping the
    // dict built while buffering — means its text columns are never decided before the schema is: the
    // schema (and _readings) is known only once InferSchemaAsync returns, after the buffer fills.
    private async IAsyncEnumerable<object?> EnumerateRawRecordsAsync([EnumeratorCancellation] CancellationToken ct)
    {
        if (_streamReader == null) yield break;

        bool isHierarchical = !string.IsNullOrEmpty(_options.Path);

        // 1. DRAIN the buffer first (if any), each record standing where it stood when it was read
        var streamPosition = _position;
        while (_bufferPos < _inferenceBuffer.Count)
        {
            if (ct.IsCancellationRequested) yield break;
            var (raw, position) = _inferenceBuffer[_bufferPos++];
            _position = position;
            yield return isHierarchical ? ToRecord((JsonElement)raw) : ParseLineToDictionary((string)raw, typed: true);
        }
        _position = streamPosition;

        // 2. Read new records from the stream
        if (!isHierarchical)
        {
            // Classic JSONL: 1 line = 1 record
            while (!ct.IsCancellationRequested)
            {
                var line = await _streamReader.ReadLineAsync(ct);
                if (line == null) break;
                _position++;
                if (string.IsNullOrWhiteSpace(line)) continue;

                if (_isBufferingActive) _inferenceBuffer.Add((line, _position));
                _bufferPos++;
                yield return ParseLineToDictionary(line, typed: true);
            }
        }
        else
        {
            // Hierarchical JSON: stream elements from the target path array, via an enumerator kept
            // alive on the reader (see _pathElementEnumerator) so a consumer that stops early (the
            // inference pass) leaves it positioned for the next one (the real pass) to continue from.
            var pathParts = _options.Path.Split('.', StringSplitOptions.RemoveEmptyEntries);
            _pathElementEnumerator ??= _isResetSupported
                ? ElementsOf(_stream!, pathParts, _pathElementsCts.Token).GetAsyncEnumerator()
                : EnumeratePathElementsFromStdinAsync(pathParts, _pathElementsCts.Token).GetAsyncEnumerator();

            while (!ct.IsCancellationRequested && await _pathElementEnumerator.MoveNextAsync())
            {
                var element = _pathElementEnumerator.Current;
                // Already a standalone clone (JsonStreamingPathReader, or Clone() below), safe to buffer as is.
                _position++;
                if (_isBufferingActive) _inferenceBuffer.Add((element, _position));
                _bufferPos++;
                yield return ToRecord(element);
            }
        }
    }

    // STDIN: the whole input is loaded once here; later calls keep draining the same in-memory
    // document instead of calling ReadToEndAsync again on a stream the first call already emptied.
    private async IAsyncEnumerable<JsonElement> EnumeratePathElementsFromStdinAsync(
        string[] pathParts, [EnumeratorCancellation] CancellationToken ct)
    {
        var fullJson = await _streamReader!.ReadToEndAsync(ct);
        if (string.IsNullOrEmpty(fullJson)) yield break;

        using var doc = JsonDocument.Parse(fullJson);
        var current = doc.RootElement;
        foreach (var part in pathParts)
        {
            if (!current.TryGetProperty(part, out var next)) yield break;
            current = next;
        }

        if (current.ValueKind != JsonValueKind.Array) yield break;

        foreach (var item in current.EnumerateArray())
        {
            yield return item.Clone();
        }
    }

    private Dictionary<string, object?> ToRecord(JsonElement element)
    {
        object? converted;
        try
        {
            converted = ToRecordValue(element);
        }
        catch (RepeatedKeyException fault)
        {
            throw Refused(fault);
        }
        return converted as Dictionary<string, object?> ?? new Dictionary<string, object?> { ["value"] = converted };
    }

    private (Type ClrType, IArrowType ArrowType) InferTypes(string key, object? value)
    {
        return value switch
        {
            long => (typeof(long), Int64Type.Default),
            double => (typeof(double), DoubleType.Default),
            decimal => (typeof(decimal), ArrowTypeMap.DefaultDecimalType),
            bool => (typeof(bool), BooleanType.Default),
            Dictionary<string, object?> d => (typeof(object), InferStructType(d)),
            List<object?> l => (typeof(object), InferListType(l)),
            _ => (typeof(string), StringType.Default)
        };
    }

    // Inference declares no width: a decimal it finds, nested ones included, carries the mark that says so.
    private static Field InferredField(string name, IArrowType type)
        => type is Decimal128Type
            ? ArrowTypeMap.GetField(name, ArrowTypeMap.DefaultDecimal)
            : new Field(name, type, true);

    private IArrowType InferStructType(Dictionary<string, object?> dict)
    {
        var fields = new List<Field>();
        foreach (var prop in dict)
        {
            var (_, arrowType) = InferTypes(prop.Key, prop.Value);
            fields.Add(InferredField(prop.Key, arrowType));
        }
        return new StructType(fields);
    }

    private IArrowType InferListType(List<object?> list)
    {
        if (list.Any())
        {
            var first = list.First();
            var (_, itemArrowType) = InferTypes("", first);
            return new ListType(InferredField("item", itemArrowType));
        }
        return new ListType(StringType.Default);
    }

    public async IAsyncEnumerable<RecordBatch> ReadRecordBatchesAsync(
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        // BatchSize lowers a batch below this reader's own size (a --limit, a smaller --batch-size) and never
        // raises it: the pipeline's default is far above it, and a batch holds its records as dictionaries
        // until it is serialised.
        int batchSize = Math.Max(1, Math.Min(BatchSize, DefaultBatchSize));
        var maxBytes = MaxBatchBytes;
        long bytes = 0;
        if (_streamReader is null || Columns is null || Schema is null)
            throw new InvalidOperationException("Call OpenAsync first.");

        var batch = new List<Dictionary<string, object?>>(batchSize);
        long number = 0;

        await foreach (var record in EnumerateRawRecordsAsync(ct))
        {
            var dict = record as Dictionary<string, object?> ?? new Dictionary<string, object?> { ["value"] = record };
            number++;
            _shape?.Settle(dict, number, "JSONL", "key");
            batch.Add(dict);
            if (maxBytes > 0) bytes += RecordBytes.Estimate(dict);

            if (batch.Count >= batchSize || (maxBytes > 0 && bytes >= maxBytes))
            {
                yield return await SerializeAsync(batch, number - batch.Count + 1);
                batch.Clear();
                bytes = 0;
            }
        }

        if (batch.Count > 0)
        {
            yield return await SerializeAsync(batch, number - batch.Count + 1);
        }
    }

    private async Task<RecordBatch> SerializeAsync(List<Dictionary<string, object?>> batch, long firstRecord)
    {
        try
        {
            var serialized = await Apache.Arrow.Serialization.ArrowSerializer.SerializeAsync(batch, Schema!);
            TypedTextCell.RefuseNulls(serialized, "JSONL", firstRecord);
            return serialized;
        }
        catch (Apache.Arrow.Serialization.ArrowValueException fault)
        {
            throw TypedTextCell.Unfit(fault, Schema!, "JSONL", firstRecord);
        }
    }

    // typed is false outside the read itself: a sample taken to suggest types reads values as the JSON gives them.
    private Dictionary<string, object?> ParseLineToDictionary(string line, bool typed = false)
    {
        using var doc = JsonDocument.Parse(line);
        try
        {
            return ToFields(doc.RootElement, typed);
        }
        catch (RepeatedKeyException fault)
        {
            throw Refused(fault);
        }
    }

    private object? ToRecordValue(JsonElement element)
        => element.ValueKind == JsonValueKind.Object ? ToFields(element, typed: true) : ToValue(element, false);

    private Dictionary<string, object?> ToFields(JsonElement element, bool typed)
    {
        var dict = new Dictionary<string, object?>();
        foreach (var prop in element.EnumerateObject())
        {
            // Taken once: each reading of it makes a new text.
            var name = prop.Name;

            // Not read at all: what a key left out holds, or holds twice, is lost to nobody.
            if (typed && _shape?.LeavesOut(name) == true) continue;

            object? value;
            try
            {
                if (_readings is null || !_readings.TryGetValue(name, out var reading))
                    value = ToValue(prop.Value);
                else
                    value = typed && reading.Typed is { } column ? ReadTyped(prop.Value, column) : ToValue(prop.Value, reading.IsText);
            }
            catch (RepeatedKeyException inner)
            {
                throw inner.Under(prop);
            }
            RepeatedKeyException.Set(dict, name, value);
        }
        return dict;
    }

    private string Where => string.IsNullOrEmpty(_options.Path) ? $"JSONL line {_position}" : $"JSONL record {_position}";

    private InvalidOperationException Refused(RepeatedKeyException fault) => new(
        $"{Where}: key '{fault.Path}' is written twice in one object, each time with a value, and only one can be kept. " +
        "Rename one of them at the source, or read only the columns you name with '--column-types' ('string' keeps an object as its JSON text).");

    private object? ReadTyped(JsonElement value, TypedColumn column)
    {
        var read = column.Read(value);
        if (ReferenceEquals(read, TypedTextCell.Unreadable))
            Refuse(column, value);
        return read;
    }

    [DoesNotReturn]
    [MethodImpl(MethodImplOptions.NoInlining)]
    private void Refuse(TypedColumn column, JsonElement value)
    {
        var where = Where;
        if (column.Nested != null && column.Nested.FirstUnreadable(value, column.Name) is { } at)
        {
            throw new ColumnValueRefusedException(
                where, at.Path,
                _typesInferred ? $"inferred as {at.Expected} from the first {_options.MaxSample} record(s)" : $"declared {at.Expected} by the schema",
                $"holds a value that does not read as {at.Expected}",
                _typesInferred
                    ? $"Declare column '{column.Name}' with '--column-types' ('string' keeps its JSON text), or raise " +
                      "'--max-sample' so the sample reaches values of the other kind."
                    : $"Correct the record, or declare column '{column.Name}' 'string' in the schema, which keeps its JSON text.");
        }

        if (!_typesInferred)
            TypedTextCell.Refuse(where, column.Name, column.Type, sampledRows: null);

        var hint = DtPipe.Core.Helpers.TypeHelper.HintFor(column.Type) ?? column.Type.Name;
        throw new ColumnValueRefusedException(
            where, column.Name, $"inferred as {hint} from the first {_options.MaxSample} record(s)",
            $"holds a value that does not read as {hint}",
            "Declare the column's type with '--column-types' ('string' keeps the value as text), or raise " +
            "'--max-sample' so the sample reaches values of the other kind.");
    }

    internal static object? ToValue(JsonElement element, bool isTextColumn = false)
    {
        if (isTextColumn)
        {
            return element.ValueKind switch
            {
                JsonValueKind.Null => null,
                JsonValueKind.String => element.GetString(),
                _ => element.GetRawText()
            };
        }

        return element.ValueKind switch
        {
            JsonValueKind.String => element.GetString(),
            JsonValueKind.Number => ToNumber(element),
            JsonValueKind.True => true,
            JsonValueKind.False => false,
            JsonValueKind.Object => ToDictionary(element),
            JsonValueKind.Array => element.EnumerateArray().Select(e => ToValue(e)).ToList<object?>(),
            JsonValueKind.Null => null,
            _ => element.GetRawText()
        };
    }

    private static Dictionary<string, object?> ToDictionary(JsonElement element)
    {
        var dict = new Dictionary<string, object?>();
        foreach (var prop in element.EnumerateObject())
        {
            object? value;
            try
            {
                value = ToValue(prop.Value);
            }
            catch (RepeatedKeyException inner)
            {
                throw inner.Under(prop);
            }
            RepeatedKeyException.Set(dict, prop.Name, value);
        }
        return dict;
    }

    /// <summary>
    /// A JSON number under the narrowest type that keeps its digits, by the rule of the other text readers:
    /// an int64, then a double, then a decimal when it is written as one, and text otherwise.
    /// </summary>
    private static object ToNumber(JsonElement element)
    {
        if (element.TryGetInt64(out var integer)) return integer;

        var text = element.GetRawText();
        if (TextNumber.DoubleHolds(text, out var value)) return value;

        return TextNumber.HasDecimalForm(text, out var exact) ? exact : text;
    }

    // ── Type hint helpers ─────────────────────────────────────────────────────

    private static Dictionary<string, string> ParseColumnTypesOption(string spec)
    {
        var result = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        if (string.IsNullOrWhiteSpace(spec)) return result;
        foreach (var entry in spec.Split(',', StringSplitOptions.RemoveEmptyEntries))
        {
            var idx = entry.IndexOf(':');
            if (idx <= 0) continue;
            var name = entry[..idx].Trim();
            var typeName = entry[(idx + 1)..].Trim();
            if (!string.IsNullOrEmpty(name) && !string.IsNullOrEmpty(typeName))
                result[name] = typeName;
        }
        return result;
    }

    private bool _disposed;

    public async ValueTask DisposeAsync()
    {
        if (_disposed) return;
        _disposed = true;

        // Cancelled before the enumerator is disposed: JsonStreamingPathReader's background producer
        // only unblocks from a channel write by observing this token, never from Dispose alone.
        _pathElementsCts.Cancel();

        if (_pathElementEnumerator != null)
        {
            await _pathElementEnumerator.DisposeAsync();
            _pathElementEnumerator = null;
        }
        _pathElementsCts.Dispose();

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
}
