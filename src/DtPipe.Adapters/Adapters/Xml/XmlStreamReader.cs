using System.Text;
using System.Xml;
using System.Xml.Linq;
using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DtPipe.Adapters.Common;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using System.Threading.Channels;
using System.Globalization;
using DtPipe.Core.Infrastructure.Discovery;
using DtPipe.Core.Infrastructure.Arrow;

namespace DtPipe.Adapters.Xml;

public class XmlStreamReader : IStreamReader, IColumnarStreamReader, IColumnTypeInferenceCapable
{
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

    private bool _isResetSupported;
    private readonly Dictionary<string, XmlTypedColumn> _columnParsers = new(StringComparer.OrdinalIgnoreCase);
    private Dictionary<string, Type>? _typeOverrides;
    private IReadOnlyDictionary<string, string>? _autoAppliedTypes;

    public IReadOnlyList<PipeColumnInfo>? Columns { get; private set; }
    public Schema? Schema { get; private set; }

    public XmlStreamReader(string filePath, XmlReaderOptions options, ILogger? logger = null)
    {
        _filePath = filePath;
        _options = options;
        _logger = logger ?? NullLogger.Instance;
    }

    public async Task OpenAsync(CancellationToken ct = default)
    {
        var encoding = Encoding.GetEncoding(_options.Encoding);

        if (string.IsNullOrEmpty(_filePath) || _filePath == "-")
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

        InitializePathMatcher();
        _stream = new FragmentXmlStream(_stream);

        _xmlReader = XmlReader.Create(_stream, _xmlReaderSettings);

        InitializePathMatcher();

        _typeOverrides = XmlTypeInferrer.ParseColumnTypesOption(_options.ColumnTypes);
        XmlTypeInferrer.AddColumnParsers(_columnParsers, _typeOverrides, sampledRows: null);
        _isResetSupported = !string.IsNullOrEmpty(_filePath) && _filePath != "-";
        await ResetReaderAsync(ct);

        // Pass 1 (optional): auto-discover types from sample
        if (_options.AutoColumnTypes && _options.MaxSample > 0)
        {
            var inferred = await InferColumnTypesAsync(_options.MaxSample, ct);
            _autoAppliedTypes = inferred;
            XmlTypeInferrer.AddColumnParsers(
                _columnParsers,
                inferred.Select(kvp => KeyValuePair.Create(kvp.Key, XmlTypeInferrer.ResolveHintToClrType(kvp.Value) ?? typeof(string))),
                _options.MaxSample);
            await ResetReaderAsync(ct);
        }

        // Pass 2: build schema — priority: Schema (Arrow JSON) > TypeOverrides > inference
        if (!string.IsNullOrWhiteSpace(_options.Schema))
        {
            BuildSchemaFromArrowJson(_options.Schema);
            // reader is already positioned at 0 — no extra pass needed
        }
        else if (CanBuildSchemaFromTypeOverrides())
        {
            BuildSchemaFromTypeOverrides();
        }
        else
        {
            if (_options.MaxSample <= 0)
            {
                throw new InvalidOperationException(
                    $"XML: '--max-sample {_options.MaxSample}' leaves no record to infer the schema from, and no schema was declared. " +
                    "Declare the columns with '--schema-load' or '--column-types', or give a sample of 1 or more.");
            }

            await InferSchemaAsync(ct);
            await ResetReaderAsync(ct);
        }
    }

    private void BuildSchemaFromArrowJson(string schemaJson)
    {
        var arrowSchema = DtPipe.Core.Infrastructure.Arrow.ArrowSchemaSerializer.Deserialize(schemaJson);
        Schema = arrowSchema;
        // Map complex types to typeof(object) to match inference path — avoids ArrowSchemaFactory failures.
        Columns = arrowSchema.FieldsList
            .Select(f =>
            {
                var clrType = XmlTypeInferrer.GetSimplifiedClrType(f);
                var (precision, scale) = clrType == typeof(decimal) ? ArrowSchemaFactory.DeclaredWidth(f) : (null, null);
                return new PipeColumnInfo(f.Name, clrType, f.IsNullable, Precision: precision, Scale: scale);
            })
            .ToList();
        XmlTypeInferrer.AddColumnParsers(_columnParsers, Columns);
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
            fields.Add(XmlTypeInferrer.FieldFor(kvp.Key, XmlTypeInferrer.LogicalTypeOf(kvp.Value)));
        }
        Columns = fields.Select(f => new PipeColumnInfo(f.Name, _typeOverrides[f.Name], true)).ToList();
        Schema = new Schema(fields, null);
        _logger.LogInformation("XmlStreamReader: Built schema from explicit column types ({Count} columns, single-pass mode).", fields.Count);
    }

    private async Task ResetReaderAsync(CancellationToken ct)
    {
        _depth = 0;
        if (!_isResetSupported)
        {
            // STDIN: We cannot reset. We must have already opened it in OpenAsync
            if (_xmlReader == null)
            {
                var standardInput = Console.OpenStandardInput();
                var fragmentStream = new FragmentXmlStream(standardInput);
                _xmlReader = XmlReader.Create(fragmentStream, _xmlReaderSettings);
            }
            return;
        }

        // File-based: Close and re-open to ensure fresh start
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
        var fragStream = new FragmentXmlStream(_stream);
        _xmlReader = XmlReader.Create(fragStream, _xmlReaderSettings);
    }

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

    private async IAsyncEnumerable<object?> EnumerateRawRecordsAsync([System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct)
    {
        if (_xmlReader == null) yield break;

        while (await _xmlReader.ReadAsync())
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
                    // For matched elements, we consume them entirely with ReadSubtree
                    using (var subReader = _xmlReader.ReadSubtree())
                    {
                        // subReader itself is unfortunately not fully async for all operations in some .NET versions
                        // but its base reader is.
                        subReader.Read(); // Must be called once to position on the element
                        object? record = ParseElement(subReader, "");
                        if (record != null) yield return record;
                    }

                    // After ReadSubtree, decrement depth since we're done with the matched element
                    _depth--;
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

    private async Task InferSchemaAsync(CancellationToken ct)
    {
        if (_xmlReader == null) throw new InvalidOperationException("XmlReader is null.");

        Dictionary<string, object?>? merged = null;
        int count = 0;
        int maxSample = _options.MaxSample;

        // For STDIN we cannot reset after inference — buffer records so they can be replayed during data extraction.
        // The capacity is a hint, not the sample bound: List<T> grows past it on its own, so a huge
        // '--max-sample' pre-allocates a small array instead of one sized for the whole sample up front.
        if (!_isResetSupported)
            _stdinBuffer = new List<Dictionary<string, object?>>(Math.Clamp(maxSample, 0, 1024));

        await foreach (var record in EnumerateRawRecordsAsync(ct))
        {
            var current = record as Dictionary<string, object?> ?? new Dictionary<string, object?> { ["_value"] = record };
            merged ??= new Dictionary<string, object?>(StringComparer.OrdinalIgnoreCase);
            SchemaDiscoveryHelper.DeepMergeSchemas(merged, current);

            _stdinBuffer?.Add(current);

            count++;
            if (count >= maxSample) break;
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
                fields.Add(XmlTypeInferrer.FieldFor(name, logical));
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
                    fields.Add(XmlTypeInferrer.FieldFor(kvp.Key, XmlTypeInferrer.ResolveHintToLogicalType(kvp.Value)));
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
        Columns = fields.Select(f => new PipeColumnInfo(f.Name, XmlTypeInferrer.GetSimplifiedClrType(f), true)).ToList();
        Schema = new Schema(fields, null);
        _logger.LogInformation("XmlStreamReader: Inferred hierarchical schema with {Count} top-level columns.", fields.Count);
    }

    public IReadOnlyDictionary<string, string>? AutoAppliedTypes => _autoAppliedTypes;
    public int MaxSample => _options.MaxSample;

    // For STDIN: records consumed during schema inference are buffered here and replayed during data extraction.
    private List<Dictionary<string, object?>>? _stdinBuffer;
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
        int batchSize = 10000;
        var batch = new List<Dictionary<string, object?>>(batchSize);

        // Drain STDIN buffer (records consumed during schema inference)
        if (_stdinBuffer != null)
        {
            foreach (var buffered in _stdinBuffer)
            {
                batch.Add(buffered);
                if (batch.Count >= batchSize)
                {
                    yield return await SerializeAsync(batch);
                    batch.Clear();
                }
            }
            _stdinBuffer = null;
        }

        await foreach (var record in EnumerateRawRecordsAsync(ct))
        {
            var dict = record as Dictionary<string, object?> ?? new Dictionary<string, object?> { ["_value"] = record };
            batch.Add(dict);

            if (batch.Count >= batchSize)
            {
                yield return await SerializeAsync(batch);
                batch.Clear();
            }
        }

        if (batch.Count > 0)
        {
            yield return await SerializeAsync(batch);
        }
    }

    public async IAsyncEnumerable<ReadOnlyMemory<object?[]>> ReadBatchesAsync(
        int batchSize,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
    {
        var batchData = new object?[batchSize][];
        var index = 0;

        // Drain STDIN buffer (records consumed during schema inference)
        if (_stdinBuffer != null)
        {
            foreach (var buffered in _stdinBuffer)
            {
                batchData[index++] = MapDictToRow(buffered);
                if (index >= batchSize)
                {
                    yield return new ReadOnlyMemory<object?[]>(batchData, 0, index);
                    batchData = new object?[batchSize][];
                    index = 0;
                }
            }
            _stdinBuffer = null;
        }

        await foreach (var record in EnumerateRawRecordsAsync(ct))
        {
            batchData[index++] = MapDictToRow(record as Dictionary<string, object?> ?? new Dictionary<string, object?> { ["_value"] = record });

            if (index >= batchSize)
            {
                yield return new ReadOnlyMemory<object?[]>(batchData, 0, index);
                batchData = new object?[batchSize][];
                index = 0;
            }
        }

        if (index > 0)
        {
            yield return new ReadOnlyMemory<object?[]>(batchData, 0, index);
        }
    }

    public async Task<IReadOnlyDictionary<string, string>> InferColumnTypesAsync(int sampleRows, CancellationToken ct = default)
    {
        if (sampleRows <= 0) return new Dictionary<string, string>();
        var sampleData = new Dictionary<string, List<string>>(StringComparer.OrdinalIgnoreCase);
        int rowCount = 0;

        await foreach (var record in EnumerateRawRecordsAsync(ct))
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

    private void FlattenDictionary(Dictionary<string, object?> dict, string prefix, Dictionary<string, List<string>> samples)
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


    private object?[] MapDictToRow(Dictionary<string, object?> dict)
    {
        var row = new object?[Columns!.Count];

        for (int i = 0; i < Columns.Count; i++)
        {
            var colName = Columns[i].Name;
            var value = GetValueFromFlattenedDict(dict, colName);
            row[i] = Schema is { } schema && schema.FieldsList.Count == row.Length && HoldsAStruct(schema.FieldsList[i].DataType)
                ? WithEveryField(value, schema.FieldsList[i].DataType)
                : value;
        }

        return row;
    }

    private static bool HoldsAStruct(IArrowType type) => type is StructType || (type is ListType list && HoldsAStruct(list.ValueDataType));

    /// <summary>
    /// A struct as its Arrow form gives it back: every field of its type in its order, an absent one as
    /// null. A row read without it would differ from the batch by a field, on a source whose records do
    /// not all hold the same elements.
    /// </summary>
    private static object? WithEveryField(object? value, IArrowType type)
    {
        switch (value, type)
        {
            case (Dictionary<string, object?> record, StructType structType):
                var complete = new Dictionary<string, object?>(record.Comparer);
                foreach (var field in structType.Fields)
                    complete[field.Name] = record.TryGetValue(field.Name, out var inner) ? WithEveryField(inner, field.DataType) : null;
                foreach (var (key, inner) in record)
                    complete.TryAdd(key, inner);
                return complete;
            case (List<object?> items, ListType list):
                return items.Select(item => WithEveryField(item, list.ValueDataType)).ToList();
            default:
                return value;
        }
    }

    private object? GetValueFromFlattenedDict(Dictionary<string, object?> dict, string dotPath)
    {
        if (dotPath.IndexOf('.') == -1) return dict.GetValueOrDefault(dotPath);

        var parts = dotPath.Split('.');
        object? current = dict;
        for (int i = 0; i < parts.Length; i++)
        {
            if (current is Dictionary<string, object?> d)
            {
                if (!d.TryGetValue(parts[i], out current)) return null;
            }
            else return null;
        }
        return current;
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
    /// reads from it. <paramref name="at"/> is the reader on that cell, which names its line on a refusal.
    /// </summary>
    private object? ApplyParser(string fullPath, string? value, XmlReader at)
    {
        if (value == null) return null;
        if (_columnParsers.TryGetValue(fullPath, out var column))
        {
            var parsed = TypedTextCell.Parse(column.Parser, value);
            if (ReferenceEquals(parsed, TypedTextCell.Unreadable))
            {
                var line = at is IXmlLineInfo info && info.HasLineInfo() ? info.LineNumber.ToString(CultureInfo.InvariantCulture) : "?";
                TypedTextCell.Refuse($"XML line {line}", fullPath, column.Type, column.SampledRows);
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

        public override int Read(byte[] buffer, int offset, int count)
        {
            int bytesRead = _inner.Read(buffer, offset, count);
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
