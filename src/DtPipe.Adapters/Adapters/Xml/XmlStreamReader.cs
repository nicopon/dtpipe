using System.Text;
using System.Text.RegularExpressions;
using System.Xml;
using System.Xml.Linq;
using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DtPipe.Adapters.Common;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Helpers;
using DtPipe.Core.Models;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using System.Threading.Channels;
using System.Globalization;
using DtPipe.Core.Infrastructure.Discovery;
using DtPipe.Core.Infrastructure.Arrow;

namespace DtPipe.Adapters.Xml;

public class XmlStreamReader : IStreamReader, IColumnTypeInferenceCapable, IBatchSizeConfigurable
{
    private const int DefaultBatchSize = 10000;
    private readonly string _filePath;
    private readonly XmlReaderOptions _options;
    private readonly ILogger _logger;

    private static readonly XmlReaderSettings _xmlReaderSettings = new XmlReaderSettings
    {
        Async = true,
        IgnoreComments = true,
        IgnoreProcessingInstructions = true,
        IgnoreWhitespace = true,
        ConformanceLevel = ConformanceLevel.Fragment
    };
    private Stream? _stream;
    private XmlReader? _xmlReader;
    private readonly string[] _path = new string[256];
    private int _depth = 0;
    private string[]? _targetPathParts;
    private string? _lastPathPart;
    private bool _isRecursiveSearch;

    private readonly bool _isResetSupported;
    private readonly ColumnsByName<XmlTypedColumn> _columnParsers = new();
    private Dictionary<string, Type>? _typeOverrides;
    private IReadOnlyDictionary<string, string>? _autoAppliedTypes;

    // Gives each value of a record to its column, and refuses an element, an attribute or a text of its own (_value) the schema
    // has no column for, which would be written nowhere. --column-types is a projection, whose other names are left out.
    private RecordShape? _shape;

    public int BatchSize { get; set; } = DefaultBatchSize;
    public long MaxBatchBytes { get; set; }

    public IReadOnlyList<PipeColumnInfo>? Columns { get; private set; }
    public Schema? Schema { get; private set; }

    public XmlStreamReader(string filePath, XmlReaderOptions options, ILogger? logger = null)
    {
        _filePath = filePath;
        _options = options;
        _logger = logger ?? NullLogger.Instance;
        _isResetSupported = !string.IsNullOrEmpty(filePath) && filePath != "-";
    }

    /// <summary>Opens the source at its first record, with the types the options declare.</summary>
    private void Start()
    {
        if (!_isResetSupported)
        {
            if (!Console.IsInputRedirected)
            {
                throw new InvalidOperationException("Structure input (STDIN) is not redirected. To read from STDIN, pipe data into dtpipe.");
            }
            _stream = Console.OpenStandardInput();
        }
        else
        {
            if (!File.Exists(_filePath))
                throw new FileNotFoundException($"XML file not found: {_filePath}", _filePath);

            _stream = new FileStream(_filePath, FileMode.Open, FileAccess.Read, FileShare.Read, _options.BufferSize, FileOptions.None);
        }

        _xmlReader = Opened(_stream);

        InitializePathMatcher();

        _typeOverrides = XmlTypeInferrer.ParseColumnTypesOption(_options.ColumnTypes);
        XmlTypeInferrer.AddColumnParsers(_columnParsers, _typeOverrides, sampledRows: null);
    }

    public async Task OpenAsync(CancellationToken ct = default)
    {
        Start();

        // The types of the sample. A declared schema gives every type, so nothing is inferred beside it.
        if (_options.AutoColumnTypes && _options.MaxSample > 0 && string.IsNullOrWhiteSpace(_options.Schema))
        {
            await KeepSampleAsync(ct);
            var inferred = await InferColumnTypesAsync(_options.MaxSample, ct);
            _autoAppliedTypes = inferred;
            XmlTypeInferrer.AddColumnParsers(
                _columnParsers,
                inferred.Select(kvp => KeyValuePair.Create(kvp.Key, XmlTypeInferrer.ResolveHintToClrType(kvp.Value) ?? typeof(string))),
                _options.MaxSample);
            for (var i = 0; i < _kept?.Count; i++) _kept[i] = Retyped(_kept[i], "", i + 1);
        }

        // The schema — priority: Schema (Arrow JSON) > TypeOverrides > inference
        if (!string.IsNullOrWhiteSpace(_options.Schema))
        {
            BuildSchemaFromArrowJson(_options.Schema);
            _shape = RecordShape.Of(Schema!, sampled: null);
            // reader is already positioned at 0 — no extra pass needed
        }
        else if (CanBuildSchemaFromTypeOverrides())
        {
            BuildSchemaFromTypeOverrides();
            _shape = RecordShape.Projecting(Schema!);
        }
        else
        {
            if (_options.MaxSample <= 0)
            {
                throw new InvalidOperationException(
                    $"XML: '--max-sample {_options.MaxSample}' leaves no record to infer the schema from, and no schema was declared. " +
                    "Declare the columns with '--schema-load' or '--column-types', or give a sample of 1 or more.");
            }

            await KeepSampleAsync(ct);
            await InferSchemaAsync(ct);
            if (_isResetSupported) await ResetReaderAsync();
            _shape = RecordShape.Of(Schema!, _options.MaxSample);
        }
    }

    private void BuildSchemaFromArrowJson(string schemaJson)
    {
        var arrowSchema = NestedTextColumns.Declared(DtPipe.Core.Infrastructure.Arrow.ArrowSchemaSerializer.Deserialize(schemaJson));
        Schema = arrowSchema;
        Columns = ArrowSchemaFactory.ToPipeColumns(arrowSchema);
        XmlTypeInferrer.AddColumnParsers(_columnParsers, arrowSchema.FieldsList);
        _logger.LogInformation("XmlStreamReader: Schema loaded from JSON ({Count} fields). Path: {Path}",
            arrowSchema.FieldsList.Count, _options.Path);
    }

    /// <summary>
    /// Returns true when the schema can be built directly from the declared column types,
    /// skipping the file-scan inference pass. Requires all declared columns to be top-level
    /// (no dot-path notation) so that the struct shape is fully known without reading the file.
    /// </summary>
    private bool CanBuildSchemaFromTypeOverrides()
    {
        return (!_options.AutoColumnTypes || _options.MaxSample <= 0)
            && _typeOverrides != null
            && _typeOverrides.Count > 0
            && _typeOverrides.Keys.All(k => !k.Contains('.'));
    }

    private void BuildSchemaFromTypeOverrides()
    {
        var fields = new List<Field>();
        foreach (var kvp in _typeOverrides!)
        {
            fields.Add(NestedTextColumns.Declared(XmlTypeInferrer.FieldFor(kvp.Key, XmlTypeInferrer.LogicalTypeOf(kvp.Value))));
        }
        Columns = fields.Select(f => new PipeColumnInfo(f)).ToList();
        Schema = new Schema(fields, null);
        _logger.LogInformation("XmlStreamReader: Built schema from explicit column types ({Count} columns, single-pass mode).", fields.Count);
    }

    /// <summary>Brings a source that can be read again back to its first record.</summary>
    private async Task ResetReaderAsync()
    {
        _depth = 0;

        if (_xmlReader != null)
        {
            _xmlReader.Dispose();
            _xmlReader = null;
        }

        if (_stream != null)
        {
            await _stream.DisposeAsync();
            _stream = null;
        }

        if (!File.Exists(_filePath))
            throw new FileNotFoundException($"XML file not found: {_filePath}", _filePath);

        _stream = new FileStream(_filePath, FileMode.Open, FileAccess.Read, FileShare.Read, _options.BufferSize, FileOptions.None);
        _xmlReader = Opened(_stream);
    }

    /// <summary>
    /// A document says its own encoding, by its mark or its declaration, UTF-8 when it says none: the option overrides it
    /// when it names another than its default.
    /// </summary>
    private XmlReader Opened(Stream stream)
    {
        var fragments = new FragmentXmlStream(stream);
        var encoding = string.Equals(_options.Encoding, new XmlReaderOptions().Encoding, StringComparison.OrdinalIgnoreCase)
            ? fragments.DeclaredEncoding()
            : _options.Encoding;
        return encoding is null
            ? XmlReader.Create(fragments, _xmlReaderSettings)
            : XmlReader.Create(TextDecoding.Read(fragments, encoding, "XML", _filePath), _xmlReaderSettings);
    }

    // The framework gives no other sign of it. Worded otherwise, the fault stays its own, which names the line too.
    private static bool IsUndecodable(XmlException fault) =>
        fault.Message.StartsWith("Invalid character in the given encoding", StringComparison.Ordinal);

    private UndecodableTextException Undecodable(XmlException fault) =>
        TextDecoding.Refusal("XML", _filePath, fault.LineNumber, "the encoding the document declares, UTF-8 when it declares none");

    private void InitializePathMatcher()
    {
        var path = _options.Path;
        if (path.StartsWith("//"))
        {
            _isRecursiveSearch = true;
            _targetPathParts = path.Substring(2).Split('/', StringSplitOptions.RemoveEmptyEntries);
        }
        else
        {
            _isRecursiveSearch = false;
            _targetPathParts = path.Split('/', StringSplitOptions.RemoveEmptyEntries);
        }
        _lastPathPart = _targetPathParts?.Length > 0 ? _targetPathParts[^1] : null;
    }

    private bool IsMatch()
    {
        if (_xmlReader == null || _targetPathParts == null) return false;

        if (_isRecursiveSearch)
        {
            // Simple recursive search: matches if the current local name matches the last part of target path
            return _xmlReader.LocalName == _lastPathPart;
        }
        else
        {
            // Strict path from root
            if (_depth != _targetPathParts.Length) return false;
            for (int i = 0; i < _depth; i++)
            {
                if (_path[i] != _targetPathParts[i]) return false;
            }
            return true;
        }
    }

    private async Task<bool> NextNodeAsync()
    {
        try
        {
            return await _xmlReader!.ReadAsync();
        }
        catch (XmlException fault) when (IsUndecodable(fault))
        {
            throw Undecodable(fault);
        }
    }

    /// <summary>The record of the matched element the reader stands on, consumed entirely.</summary>
    private object? ReadMatched()
    {
        try
        {
            // subReader itself is unfortunately not fully async for all operations in some .NET versions
            // but its base reader is.
            using var subReader = _xmlReader!.ReadSubtree();
            subReader.Read(); // Must be called once to position on the element
            return ParseElement(subReader, "");
        }
        catch (XmlException fault) when (IsUndecodable(fault))
        {
            throw Undecodable(fault);
        }
    }

    private async IAsyncEnumerable<object?> EnumerateRawRecordsAsync([System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct)
    {
        if (_xmlReader == null) yield break;

        while (await NextNodeAsync())
        {
            if (ct.IsCancellationRequested) yield break;

            if (_xmlReader.NodeType == XmlNodeType.Element)
            {
                var name = _xmlReader.LocalName;
                if (_depth < _path.Length) _path[_depth] = name;
                _depth++;

                bool isEmptyElement = _xmlReader.IsEmptyElement;

                if (IsMatch())
                {
                    var record = ReadMatched();
                    // The element is behind the reader once read. Counted before the record is handed over: a caller that stops
                    // there, as the sample does, leaves the depth right for the one that goes on.
                    _depth--;
                    if (record is not null) yield return record;
                }
                else if (isEmptyElement)
                {
                    _depth--;
                }
            }
            else if (_xmlReader.NodeType == XmlNodeType.EndElement)
            {
                if (_depth > 0) _depth--;
            }
        }
    }

    /// <summary>
    /// Standard input is read once: the records the sample takes are kept, the types and the schema come out of them, and the
    /// run hands them on before it reads any further. A source that can be read again keeps nothing.
    /// </summary>
    private async Task KeepSampleAsync(CancellationToken ct)
    {
        if (_isResetSupported || _kept is not null) return;

        _kept = [];
        await foreach (var record in EnumerateRawRecordsAsync(ct))
        {
            _kept.Add(record);
            if (_kept.Count >= _options.MaxSample) break;
        }
    }

    /// <summary>
    /// The value <see cref="ParseElement"/> would have given at <paramref name="path"/>, had the types found since been known
    /// when the record was read.
    /// </summary>
    private object? Retyped(object? value, string path, long record)
    {
        switch (value)
        {
            case Dictionary<string, object?> fields:
                foreach (var key in fields.Keys.ToList())
                    fields[key] = Retyped(fields[key], path.Length == 0 ? key : $"{path}.{key}", record);
                return fields;
            case List<object?> items:
                for (var i = 0; i < items.Count; i++) items[i] = Retyped(items[i], path, record);
                return items;
            case string text:
                return ApplyParser(path, text, at: null, record);
            default:
                return value;
        }
    }

    private async Task InferSchemaAsync(CancellationToken ct)
    {
        Dictionary<string, object?>? merged = null;
        int count = 0;

        await foreach (var record in _kept is { } kept ? kept.ToAsyncEnumerable() : EnumerateRawRecordsAsync(ct))
        {
            merged ??= new Dictionary<string, object?>(StringComparer.OrdinalIgnoreCase);
            SchemaDiscoveryHelper.DeepMergeSchemas(merged, Named(record));
            if (++count >= _options.MaxSample) break;
        }

        _mergedSchemaDict = merged;
        UpdateSchemaFromMerged();
    }


    private void UpdateSchemaFromMerged()
    {
        var fields = new List<Field>();
        var seenPaths = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        // 1. Add columns from the top-level keys of the merged schema record
        if (_mergedSchemaDict != null)
        {
            foreach (var kvp in _mergedSchemaDict)
            {
                var name = kvp.Key;
                var sampleValue = kvp.Value;

                var (_, logical) = InferTypes(sampleValue, name);
                fields.Add(NestedTextColumns.Declared(XmlTypeInferrer.FieldFor(name, logical)));
                seenPaths.Add(name);
            }
        }

        // 2. Add columns from auto-inference that were discovered during sampling
        // (Only include TOP-LEVEL keys gathered from other nodes to handle sparse schemas)
        if (_autoAppliedTypes != null)
        {
            foreach (var kvp in _autoAppliedTypes)
            {
                // If it's a top-level key (no dots) and hasn't been seen yet, add it
                if (!kvp.Key.Contains('.') && !seenPaths.Contains(kvp.Key))
                {
                    fields.Add(NestedTextColumns.Declared(XmlTypeInferrer.FieldFor(kvp.Key, XmlTypeInferrer.ResolveHintToLogicalType(kvp.Value))));
                    seenPaths.Add(kvp.Key);
                }
            }
        }

        if (fields.Count == 0)
        {
            Columns = System.Array.Empty<PipeColumnInfo>();
            Schema = new Schema(Enumerable.Empty<Field>(), null);
            return;
        }

        // Columns property is used for UI and SQL/transformers mapping
        Columns = fields.Select(f => new PipeColumnInfo(f)).ToList();
        Schema = new Schema(fields, null);
        _logger.LogInformation("XmlStreamReader: Inferred hierarchical schema with {Count} top-level columns.", fields.Count);
    }

    public IReadOnlyDictionary<string, string>? AutoAppliedTypes => _autoAppliedTypes;
    public int MaxSample => _options.MaxSample;

    // The sample of a source that is read once (KeepSampleAsync), until the run hands it on.
    private List<object?>? _kept;
    private Dictionary<string, object?>? _mergedSchemaDict;

    private long _recordsSerialized;

    // The promotion of the structs whose text a record may hold alone (XmlValueField), resolved once
    // against the schema; null when the schema holds none.
    private XmlValueField? _valueField;
    private bool _valueFieldResolved;

    private async Task<RecordBatch> SerializeAsync(List<Dictionary<string, object?>> batch)
    {
        if (!_valueFieldResolved)
        {
            _valueField = XmlValueField.For(Schema!);
            _valueFieldResolved = true;
        }
        if (_valueField is { } valueField)
        {
            foreach (var record in batch) valueField.Promote(record);
        }

        try
        {
            var serialized = await Apache.Arrow.Serialization.ArrowSerializer.SerializeAsync(batch, Schema!);
            TypedTextCell.RefuseNulls(serialized, "XML", _recordsSerialized + 1);
            _recordsSerialized += batch.Count;
            return serialized;
        }
        catch (Apache.Arrow.Serialization.ArrowValueException fault)
        {
            throw TypedTextCell.Unfit(fault, Schema!, "XML", _recordsSerialized + 1);
        }
    }

    public async IAsyncEnumerable<RecordBatch> ReadRecordBatchesAsync(
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        // BatchSize lowers a batch below this reader's own size (a --limit, a smaller --batch-size) and never
        // raises it: the pipeline's default is far above it, and a batch holds its records as dictionaries
        // until it is serialised.
        int batchSize = Math.Max(1, Math.Min(BatchSize, DefaultBatchSize));
        var maxBytes = MaxBatchBytes;
        long bytes = 0;
        var batch = new List<Dictionary<string, object?>>(batchSize);
        long number = 0;

        await foreach (var record in KeptThenReadAsync(ct))
        {
            var dict = Named(record);
            number++;
            _shape?.Settle(dict, number, "XML", "field");
            batch.Add(dict);
            if (maxBytes > 0) bytes += RecordBytes.Estimate(dict);

            if (batch.Count >= batchSize || (maxBytes > 0 && bytes >= maxBytes))
            {
                yield return await SerializeAsync(batch);
                batch.Clear();
                bytes = 0;
            }
        }

        if (batch.Count > 0)
        {
            yield return await SerializeAsync(batch);
        }
    }

    private async IAsyncEnumerable<object?> KeptThenReadAsync([System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct)
    {
        if (_kept is { } kept)
        {
            _kept = null;
            foreach (var record in kept) yield return record;
        }

        await foreach (var record in EnumerateRawRecordsAsync(ct)) yield return record;
    }

    // A record that is a text alone is a record of one field.
    private static Dictionary<string, object?> Named(object? record)
        => record as Dictionary<string, object?> ?? new Dictionary<string, object?> { ["_value"] = record };

    /// <summary>
    /// The types of the first records, which stay in the run: a source that can be read again is read on a stream of its own,
    /// and standard input answers from the sample it kept.
    /// </summary>
    public async Task<IReadOnlyDictionary<string, string>> InferColumnTypesAsync(int sampleRows, CancellationToken ct = default)
    {
        if (sampleRows <= 0) return new Dictionary<string, string>();
        if (!_isResetSupported) return await TypesOfAsync((_kept ?? []).ToAsyncEnumerable(), sampleRows);

        await using var apart = new XmlStreamReader(_filePath, _options, _logger);
        apart.Start();
        return await TypesOfAsync(apart.EnumerateRawRecordsAsync(ct), sampleRows);
    }

    private static async Task<IReadOnlyDictionary<string, string>> TypesOfAsync(IAsyncEnumerable<object?> records, int sampleRows)
    {
        var sampleData = new Dictionary<string, List<string>>(StringComparer.OrdinalIgnoreCase);
        int rowCount = 0;

        await foreach (var record in records)
        {
            if (record is Dictionary<string, object?> dict)
            {
                FlattenDictionary(dict, "", sampleData);
            }
            else if (record != null)
            {
                if (!sampleData.ContainsKey("_value")) sampleData["_value"] = new List<string>();
                sampleData["_value"].Add(record.ToString() ?? "");
            }

            rowCount++;
            if (rowCount >= sampleRows) break;
        }

        var suggestions = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var kvp in sampleData)
        {
            var hint = XmlTypeInferrer.InferTypeHint(kvp.Value) ?? "string";
            suggestions[kvp.Key] = hint;
        }

        return suggestions;
    }

    private static void FlattenDictionary(Dictionary<string, object?> dict, string prefix, Dictionary<string, List<string>> samples)
    {
        foreach (var kvp in dict)
        {
            var key = string.IsNullOrEmpty(prefix) ? kvp.Key : $"{prefix}.{kvp.Key}";
            if (kvp.Value is Dictionary<string, object?> nested)
            {
                FlattenDictionary(nested, key, samples);
            }
            else if (kvp.Value is List<object?> list)
            {
                // For inference, we just take the first scalar if it exists or flatten first object
                foreach (var item in list)
                {
                    if (item is Dictionary<string, object?> nestedInList)
                    {
                        FlattenDictionary(nestedInList, key, samples);
                    }
                    else if (item != null)
                    {
                        if (!samples.ContainsKey(key)) samples[key] = new List<string>();
                        samples[key].Add(item.ToString() ?? "");
                    }
                }
            }
            else if (kvp.Value != null)
            {
                if (!samples.ContainsKey(key)) samples[key] = new List<string>();
                samples[key].Add(kvp.Value.ToString() ?? "");
            }
        }
    }

    private object? ParseElement(XmlReader reader, string currentKeyPath = "")
    {
        Dictionary<string, object?>? dict = null;

        if (reader.HasAttributes)
        {
            dict = new Dictionary<string, object?>(reader.AttributeCount + 4, StringComparer.Ordinal);
            for (int i = 0; i < reader.AttributeCount; i++)
            {
                reader.MoveToAttribute(i);
                var attrLocalName = reader.LocalName;
                var attrKey = _options.AttributePrefix + attrLocalName;
                var fullPath = string.IsNullOrEmpty(currentKeyPath) ? attrKey : $"{currentKeyPath}.{attrKey}";

                dict[attrKey] = ApplyParser(fullPath, reader.Value, reader);
            }
            reader.MoveToElement();
        }

        if (reader.IsEmptyElement) return dict ?? (object?)new Dictionary<string, object?>(StringComparer.Ordinal);

        StringBuilder? textBuilder = null;
        bool hasChildElements = false;

        while (reader.Read())
        {
            switch (reader.NodeType)
            {
                case XmlNodeType.Element:
                    hasChildElements = true;
                    dict ??= new Dictionary<string, object?>(StringComparer.Ordinal);
                    var name = reader.LocalName;
                    var childPath = string.IsNullOrEmpty(currentKeyPath) ? name : $"{currentKeyPath}.{name}";
                    var value = ParseElement(reader, childPath);

                    if (dict.TryGetValue(name, out var existing))
                    {
                        if (existing is List<object?> list) list.Add(value);
                        else dict[name] = new List<object?> { existing, value };
                    }
                    else
                    {
                        dict[name] = value;
                    }
                    break;

                case XmlNodeType.Text:
                case XmlNodeType.CDATA:
                    textBuilder ??= new StringBuilder();
                    textBuilder.Append(reader.Value);
                    break;

                case XmlNodeType.EndElement:
                    goto Done;
            }
        }

    Done:
        string? textValue = textBuilder?.ToString();
        object? result;

        if (!hasChildElements)
        {
            if (dict == null) result = ApplyParser(currentKeyPath, textValue ?? "", reader);
            else
            {
                if (textValue != null) dict["_value"] = ApplyParser(string.IsNullOrEmpty(currentKeyPath) ? "_value" : $"{currentKeyPath}._value", textValue, reader);
                result = dict;
            }
        }
        else
        {
            if (textValue != null && dict != null)
            {
                dict["_value"] = ApplyParser(string.IsNullOrEmpty(currentKeyPath) ? "_value" : $"{currentKeyPath}._value", textValue, reader);
            }
            result = dict ?? (object?)new Dictionary<string, object?>(StringComparer.Ordinal);
        }


        return result;
    }

    /// <summary>
    /// The value of a cell at <paramref name="fullPath"/>: its text, or what the column's declared type
    /// reads from it. <paramref name="at"/> is the reader on that cell, which names its line on a refusal; null for a cell of
    /// the kept sample, named by the rank of its <paramref name="record"/>.
    /// </summary>
    private object? ApplyParser(string fullPath, string? value, XmlReader? at, long record = 0)
    {
        if (value == null) return null;
        if (_columnParsers.TryGetValue(fullPath, out var column))
        {
            if (column.Parser is null) return value;
            var parsed = TypedTextCell.Parse(column.Parser, value);
            if (ReferenceEquals(parsed, TypedTextCell.Unreadable))
            {
                var line = at is IXmlLineInfo info && info.HasLineInfo() ? info.LineNumber.ToString(CultureInfo.InvariantCulture) : "?";
                TypedTextCell.Refuse(at is null ? $"XML record {record}" : $"XML line {line}", fullPath, column.Type, column.SampledRows);
            }
            return parsed;
        }
        return value;
    }

    // ── Helpers ───────────────────────────────────────────────────────────────







    private (Type ClrType, ArrowTypeResult Logical) InferTypes(object? value, string currentPath = "")
    {
        // Check for overrides first
        if (_typeOverrides != null && _typeOverrides.TryGetValue(currentPath, out var overridenType))
        {
            return (overridenType, XmlTypeInferrer.LogicalTypeOf(overridenType));
        }

        if (_autoAppliedTypes != null && _autoAppliedTypes.TryGetValue(currentPath, out var hint))
        {
            return (XmlTypeInferrer.ResolveHintToClrType(hint) ?? typeof(string), XmlTypeInferrer.ResolveHintToLogicalType(hint));
        }

        return value switch
        {
            bool => (typeof(bool), XmlTypeInferrer.LogicalTypeOf(typeof(bool))),
            double => (typeof(double), XmlTypeInferrer.LogicalTypeOf(typeof(double))),
            long => (typeof(long), XmlTypeInferrer.LogicalTypeOf(typeof(long))),
            int => (typeof(int), XmlTypeInferrer.LogicalTypeOf(typeof(int))),
            Dictionary<string, object?> d => (typeof(object), new ArrowTypeResult(InferStructType(d, currentPath))),
            List<object?> l => (typeof(object), new ArrowTypeResult(InferListType(l, currentPath))),
            _ => (typeof(string), XmlTypeInferrer.LogicalTypeOf(typeof(string)))
        };
    }

    private IArrowType InferStructType(Dictionary<string, object?> dict, string currentPath)
    {
        var fields = new List<Field>();
        foreach (var kvp in dict)
        {
            var childPath = string.IsNullOrEmpty(currentPath) ? kvp.Key : $"{currentPath}.{kvp.Key}";
            var (_, logical) = InferTypes(kvp.Value, childPath);
            fields.Add(XmlTypeInferrer.FieldFor(kvp.Key, logical));
        }
        return new StructType(fields);
    }

    private IArrowType InferListType(List<object?> list, string currentPath)
    {
        if (list.Any())
        {
            // For lists, the path context stays the same as the element path
            var (_, item) = InferTypes(list.First(), currentPath);
            return new ListType(XmlTypeInferrer.FieldFor("item", item));
        }
        return new ListType(StringType.Default);
    }

    public async ValueTask DisposeAsync()
    {
        if (_xmlReader != null)
        {
            _xmlReader.Dispose();
            _xmlReader = null;
        }

        if (_stream != null)
        {
            await _stream.DisposeAsync();
            _stream = null;
        }
    }

    // ── Fragment Support ───────────────────────────────────────────────────

    private class FragmentXmlStream : Stream
    {
        private readonly Stream _inner;
        private bool _firstDeclarationFound = false;
        private int _state = 0; // 0: Searching for <, 1: <, 2: <?, 3: <?x, 4: <?xm, 5: <?xml, 6: Neutralizing

        /// <summary>The first bytes, read ahead of the document's reader and handed to it by its first reads.</summary>
        private ArraySegment<byte> _ahead = ArraySegment<byte>.Empty;

        public FragmentXmlStream(Stream inner) => _inner = inner;

        public override bool CanRead => _inner.CanRead;
        public override bool CanSeek => _inner.CanSeek;
        public override bool CanWrite => false;
        public override long Length => _inner.Length;
        public override long Position { get => _inner.Position; set => _inner.Position = value; }

        public override void Flush() => _inner.Flush();
        public override long Seek(long offset, SeekOrigin origin) => _inner.Seek(offset, origin);
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        /// <summary>
        /// The encoding the document's declaration names, asked before the first read, null when it names none or a UTF. The
        /// framework's reader refuses by itself the bytes a UTF does not decode, but it replaces those of any other encoding in
        /// silence, and does not know the code pages.
        /// </summary>
        public string? DeclaredEncoding()
        {
            var head = new byte[512];
            var read = 0;
            for (int more; read < head.Length && !head.AsSpan(0, read).Contains((byte)'>'); read += more)
                if ((more = _inner.Read(head, read, head.Length - read)) == 0) break;
            _ahead = new ArraySegment<byte>(head, 0, read);

            var declared = Declaration.Match(Encoding.Latin1.GetString(_ahead));
            return declared.Success && !declared.Groups["name"].Value.StartsWith("UTF-", StringComparison.OrdinalIgnoreCase)
                ? declared.Groups["name"].Value
                : null;
        }

        private static readonly Regex Declaration = new(
            """^(\u00EF\u00BB\u00BF)?<\?xml\s[^>]*?\bencoding\s*=\s*["'](?<name>[A-Za-z0-9._:-]+)["']""", RegexOptions.CultureInvariant);

        private int ReadInner(byte[] buffer, int offset, int count)
        {
            if (_ahead.Count == 0) return _inner.Read(buffer, offset, count);
            var taken = Math.Min(count, _ahead.Count);
            _ahead[..taken].CopyTo(buffer, offset);
            _ahead = _ahead[taken..];
            return taken;
        }

        public override int Read(byte[] buffer, int offset, int count)
        {
            int bytesRead = ReadInner(buffer, offset, count);
            if (bytesRead <= 0) return bytesRead;

            for (int i = offset; i < offset + bytesRead; i++)
            {
                byte b = buffer[i];

                if (_state == 6) // Neutralizing mode: replace with spaces until '>'
                {
                    buffer[i] = (byte)' ';
                    if (b == (byte)'>') _state = 0;
                    continue;
                }

                if (b == (byte)'<') _state = 1;
                else if (b == (byte)'?' && _state == 1) _state = 2;
                else if (b == (byte)'x' && _state == 2) _state = 3;
                else if (b == (byte)'m' && _state == 3) _state = 4;
                else if (b == (byte)'l' && _state == 4)
                {
                    if (!_firstDeclarationFound)
                    {
                        _firstDeclarationFound = true;
                        _state = 0;
                    }
                    else
                    {
                        _state = 6; // Start neutralizing remaining of declaration
                        for (int k = 0; k < 5; k++)
                        {
                            if (i - k >= offset) buffer[i - k] = (byte)' ';
                        }
                    }
                }
                else _state = 0;
            }

            return bytesRead;
        }

        protected override void Dispose(bool disposing)
        {
            if (disposing) _inner.Dispose();
            base.Dispose(disposing);
        }
    }
}
