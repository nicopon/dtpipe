using System.Buffers;
using System.Text;
using System.Text.RegularExpressions;
using Apache.Arrow;
using Apache.Arrow.Serialization;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using Bogus;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Helpers;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Transformers.Services;
using DtPipe.Core.Models;
using DtPipe.Core.Options;

namespace DtPipe.Transformers.Arrow.Fake;

/// <summary>
/// Transforms data rows by replacing or creating columns using stateless UTF-8/primitive
/// generators backed by <see cref="Bogus.Database"/> lexicons with a zero-cache Bogus fallback.
/// Supports column references using {COLUMN_NAME} syntax for composing values.
/// </summary>
public sealed partial class FakeDataTransformer : BaseColumnarTransformer, IRequiresOptions<FakeOptions>
{
    private FakeColumnProcessor[]? _processors;
    private readonly FakerRegistry _fakerRegistry;
    private readonly FakeMappingParser _mappingParser;
    private readonly FakeOptions _options;
    private readonly string _locale;

    // Seed mode fields
    private readonly IReadOnlyList<string> _seedColumns;
    private readonly bool _seedRow;
    private readonly bool _skipNull;
    private readonly ulong _globalSeed64;
    private int[]? _seedColumnIndices;
    private long _rowCounter;

    // State initialized in InitializeAsync
    private int[] _nonTemplateColumns = [];
    private int[] _templateColumns = [];
    private bool[] _hasFakeForCol = [];
    private Dictionary<string, int>? _columnNameToIndex;
    private readonly List<string> _virtualColumns = [];
    private int _realColumnCount;
    // The field of each column the generators write, by its index in the output; null for a column handed on as it came,
    // or written into the field it came in when its type has no field of its own (a struct, a map).
    private Field?[]? _writtenFields;
    private Schema? _lastInputSchema;
    private Schema? _cachedBatchSchema;

    // Regex for template substitution
    [GeneratedRegex(@"\{([^{}]+)\}", RegexOptions.Compiled)]
    private static partial Regex TemplatePattern();

    public FakeDataTransformer(FakeOptions options)
    {
        _options = options;
        _fakerRegistry = new FakerRegistry();
        _mappingParser = new FakeMappingParser(_fakerRegistry);
        _locale = options.Locale;
        _seedColumns = options.SeedColumn;
        _seedRow = options.SeedRow;
        _skipNull = options.SkipNull;

        bool deterministicMode = _seedRow || _seedColumns.Count > 0;
        _globalSeed64 = options.Seed.HasValue
            ? SplitMix64.Mix64(unchecked((ulong)options.Seed.Value) ^ 0x517CC1B727220A95UL)
            : (deterministicMode ? 0UL : unchecked((ulong)Random.Shared.NextInt64()));

        if (_seedRow && _seedColumns.Count > 0)
        {
            throw new ArgumentException("Options --fake-seed-row and --fake-seed-column cannot be used together.");
        }

        _mappingParser.ParseAll(options.Fake);
    }

    public bool HasFake => _mappingParser.HasMappings;
    public FakerRegistry Registry => _fakerRegistry;

    public override async ValueTask<IReadOnlyList<PipeColumnInfo>> InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default)
    {
        await base.InitializeAsync(columns, ct);
        if (!HasFake)
        {
            _processors = null;
            _nonTemplateColumns = [];
            _templateColumns = [];
            _hasFakeForCol = [];
            _lastInputSchema = null;
            _cachedBatchSchema = null;
            return columns;
        }

        // Load lexicon once per locale (also warms Bogus.Database before any parallel fallback).
        var lexicon = LocaleLexiconCache.Get(_locale);

        _columnNameToIndex = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
        _realColumnCount = columns.Count;
        for (var i = 0; i < columns.Count; i++)
        {
            _columnNameToIndex[columns[i].Name] = i;
        }

        _virtualColumns.Clear();
        foreach (var colName in _mappingParser.Mappings.Keys)
        {
            if (!_columnNameToIndex.ContainsKey(colName))
            {
                var virtualIndex = _realColumnCount + _virtualColumns.Count;
                _columnNameToIndex[colName] = virtualIndex;
                _virtualColumns.Add(colName);
            }
        }

        var totalColumns = _realColumnCount + _virtualColumns.Count;

        // Resolve seed column indices before building processors so salt mode is known.
        if (_seedColumns.Count > 0)
        {
            var indices = new int[_seedColumns.Count];
            for (var s = 0; s < _seedColumns.Count; s++)
            {
                var col = _seedColumns[s];
                if (!_columnNameToIndex.TryGetValue(col, out var idx))
                {
                    throw new InvalidOperationException($"Seed column '{col}' not found in result set.");
                }
                indices[s] = idx;
            }
            _seedColumnIndices = indices;
        }
        else
        {
            _seedColumnIndices = null;
        }

        bool deterministicMode = _seedRow || _seedColumnIndices is not null;

        var processors = new FakeColumnProcessor[totalColumns];
        var templateTargets = new List<int>();
        var nonTemplateColumns = new List<int>();
        var hasFakeForCol = new bool[totalColumns];

        for (var i = 0; i < columns.Count; i++)
        {
            var colName = columns[i].Name;
            if (!_mappingParser.Mappings.TryGetValue(colName, out var value))
                continue;

            RegisterColumnProcessor(i, colName, value, deterministicMode, lexicon, processors, nonTemplateColumns, templateTargets);
            hasFakeForCol[i] = true;
        }

        foreach (var virtualCol in _virtualColumns)
        {
            var virtualIndex = _columnNameToIndex[virtualCol];
            var value = _mappingParser.Mappings[virtualCol];

            RegisterColumnProcessor(virtualIndex, virtualCol, value, deterministicMode, lexicon, processors, nonTemplateColumns, templateTargets);
            hasFakeForCol[virtualIndex] = true;
        }

        _processors = processors;
        _nonTemplateColumns = nonTemplateColumns.ToArray();
        _templateColumns = TopologicalSortTemplates(templateTargets, processors);
        _hasFakeForCol = hasFakeForCol;
        _lastInputSchema = null;
        _cachedBatchSchema = null;

        // A column the generators write takes the field its type maps to, at the width it declares: the values are made
        // for that type. A type with no field of its own (a struct, a map) keeps the field the column had.
        var outputColumns = new List<PipeColumnInfo>(columns);
        for (var i = 0; i < columns.Count; i++)
        {
            var column = columns[i];
            if (hasFakeForCol[i] && ArrowTypeMapper.TryGetLogicalType(column.ClrType, out _))
                outputColumns[i] = column.Rewritten(ArrowTypeMapper.GetField(column.Name, column.ClrType, column.IsNullable, column.Precision, column.Scale));
        }
        foreach (var virtualColName in _virtualColumns)
        {
            var fakerPath = _mappingParser.Mappings[virtualColName];
            Type colType = typeof(string);

            if (!FakeMappingParser.IsTemplate(fakerPath))
            {
                var hashIndex = fakerPath.IndexOf('#');
                var basePath = hashIndex >= 0 ? fakerPath[..hashIndex] : fakerPath;
                colType = _fakerRegistry.GetReturnType(basePath) ?? typeof(string);
            }

            outputColumns.Add(new PipeColumnInfo(virtualColName, colType, true));
        }

        _writtenFields = new Field?[outputColumns.Count];
        for (var i = 0; i < outputColumns.Count; i++)
        {
            var column = outputColumns[i];
            if (hasFakeForCol[i] && ArrowTypeMapper.TryGetLogicalType(column.ClrType, out _))
                _writtenFields[i] = ArrowTypeMapper.GetField(column.Name, column.ClrType, column.IsNullable, column.Precision, column.Scale);
        }
        return outputColumns;
    }

    private void RegisterColumnProcessor(
        int colIdx,
        string colName,
        string value,
        bool deterministicMode,
        LocaleLexicon lexicon,
        FakeColumnProcessor[] processors,
        List<int> nonTemplateColumns,
        List<int> templateTargets)
    {
        if (FakeMappingParser.IsTemplate(value))
        {
            var (segments, refIndices) = CompileTemplate(value);
            processors[colIdx] = new FakeColumnProcessor(colIdx, segments, refIndices);
            templateTargets.Add(colIdx);
            return;
        }

        var pathSalt = StableHash.Compute64CaseInsensitive(value);
        // Deterministic seed modes derive salt solely from fakerPath (including any #variant) so adding,
        // reordering, or renaming target columns across tables preserves identical outputs.
        // Non-deterministic mode mixes column index so two columns with the same path differ.
        ulong colSalt = deterministicMode
            ? pathSalt
            : StableHash.Combine64(pathSalt, colIdx, 0x9E3779B97F4A7C15UL);

        var generator = BuildColumnGenerator(value, colName, lexicon);
        processors[colIdx] = new FakeColumnProcessor(colIdx, generator, colSalt);
        nonTemplateColumns.Add(colIdx);
    }

    private IFakeColumnGenerator BuildColumnGenerator(string fakerPath, string colName, LocaleLexicon lexicon)
    {
        var hashIndex = fakerPath.IndexOf('#');
        var basePath = hashIndex >= 0 ? fakerPath[..hashIndex] : fakerPath;

        var bogusDelegate = _fakerRegistry.GetGenerator(basePath);
        if (bogusDelegate is not null)
        {
            var native = NativeFakeGenerators.TryCreate(
                basePath,
                lexicon,
                static () => DateTime.UtcNow.Date);

            if (native is not null)
                return native;

            var returnType = _fakerRegistry.GetReturnType(basePath) ?? typeof(string);
            return new BogusFallbackGenerator(_locale, bogusDelegate, returnType);
        }

        var dotIndex = basePath.IndexOf('.');
        if (dotIndex > 0)
        {
            var datasetName = basePath[..dotIndex];
            if (_fakerRegistry.HasDataset(datasetName))
            {
                throw new ArgumentException($"Unknown fake provider: '{basePath}' for column '{colName}'. " +
                    $"Dataset '{datasetName}' exists but method '{basePath[(dotIndex + 1)..]}' was not found.");
            }
        }

        return NativeFakeGenerators.CreateLiteralConstant(fakerPath);
    }

    private (FakeTemplateSegment[] Segments, int[] RefIndices) CompileTemplate(string template)
    {
        var segments = new List<FakeTemplateSegment>();
        var refIndices = new HashSet<int>();
        int lastIndex = 0;

        foreach (Match match in TemplatePattern().Matches(template))
        {
            if (match.Index > lastIndex)
                segments.Add(FakeTemplateSegment.CreateLiteral(template[lastIndex..match.Index]));

            var refName = match.Groups[1].Value;
            if (_columnNameToIndex!.TryGetValue(refName, out var refIdx))
            {
                segments.Add(FakeTemplateSegment.CreateColumn(refIdx));
                refIndices.Add(refIdx);
            }
            else
            {
                segments.Add(FakeTemplateSegment.CreateLiteral(match.Value));
            }

            lastIndex = match.Index + match.Length;
        }

        if (lastIndex < template.Length)
            segments.Add(FakeTemplateSegment.CreateLiteral(template[lastIndex..]));

        return (segments.ToArray(), refIndices.ToArray());
    }

    private static int[] TopologicalSortTemplates(List<int> targets, FakeColumnProcessor[] processors)
    {
        if (targets.Count <= 1)
            return targets.ToArray();

        var targetSet = new HashSet<int>(targets);
        var visited = new HashSet<int>();
        var visiting = new HashSet<int>();
        var sorted = new List<int>(targets.Count);

        void Visit(int u)
        {
            if (visiting.Contains(u))
                throw new InvalidOperationException($"Cycle detected in fake template dependencies for column index {u}.");
            if (!visited.Add(u))
                return;

            visiting.Add(u);
            var refs = processors[u].ReferencedIndices;
            if (refs is not null)
            {
                foreach (var refIdx in refs)
                {
                    if (refIdx != u && targetSet.Contains(refIdx))
                        Visit(refIdx);
                }
            }
            visiting.Remove(u);
            sorted.Add(u);
        }

        foreach (var t in targets)
            Visit(t);

        return sorted.ToArray();
    }

    private Schema GetOrBuildBatchSchema(Schema inputSchema)
    {
        if (_cachedBatchSchema is not null && ReferenceEquals(_lastInputSchema, inputSchema))
            return _cachedBatchSchema;

        int totalColumns = _processors!.Length;
        var outputFields = new List<Field>(totalColumns);
        for (int i = 0; i < _realColumnCount; i++)
            outputFields.Add(_hasFakeForCol[i] ? _writtenFields![i] ?? inputSchema.GetFieldByIndex(i) : inputSchema.GetFieldByIndex(i));
        for (int i = _realColumnCount; i < totalColumns; i++)
            outputFields.Add(_writtenFields![i]!);

        _cachedBatchSchema = new Schema(outputFields, null);
        _lastInputSchema = inputSchema;
        return _cachedBatchSchema;
    }

    protected override ValueTask<RecordBatch?> TransformBatchSafeAsync(RecordBatch batch, CancellationToken ct = default)
    {
        if (_processors is null || _writtenFields is null)
            return new ValueTask<RecordBatch?>(batch);

        int rowCount = batch.Length;
        int totalColumns = _processors.Length;
        var batchSchema = GetOrBuildBatchSchema(batch.Schema);
        var resultArrays = new IArrowArray[totalColumns];

        // Non-fake real columns are aliased into the output and retained so the segment runner can
        // dispose the input batch without freeing buffers the output still references.
        for (int i = 0; i < _realColumnCount; i++)
        {
            if (!_hasFakeForCol[i])
                resultArrays[i] = ArrowOwnership.RetainArray(batch.Column(i));
        }

        long batchStartRow = _rowCounter;
        _rowCounter += rowCount;
        bool deterministicMode = _seedRow || _seedColumnIndices is not null;

        ulong[]? rentedKeys = null;
        bool[]? rentedHasKey = null;

        try
        {
            if (_seedColumnIndices is not null && rowCount > 0)
            {
                rentedKeys = ArrayPool<ulong>.Shared.Rent(rowCount);
                rentedHasKey = ArrayPool<bool>.Shared.Rent(rowCount);
                ArrowSeedKeyExtractor.FillRowKeys(batch, _seedColumnIndices, rentedKeys, rentedHasKey);
            }

            if (_nonTemplateColumns.Length >= 2 && rowCount >= 4096)
            {
                var parallelOptions = new ParallelOptions
                {
                    MaxDegreeOfParallelism = Math.Min(Environment.ProcessorCount, _nonTemplateColumns.Length),
                    CancellationToken = ct
                };
                var keysSnapshot = rentedKeys;
                var hasKeySnapshot = rentedHasKey;

                try
                {
                    Parallel.For(0, _nonTemplateColumns.Length, parallelOptions, k =>
                    {
                        int colIdx = _nonTemplateColumns[k];
                        var proc = _processors[colIdx];
                        var skipSource = (_skipNull && colIdx < _realColumnCount) ? batch.Column(colIdx) : null;
                        ReadOnlySpan<ulong> rowKeysSpan = keysSnapshot is not null ? keysSnapshot.AsSpan(0, rowCount) : ReadOnlySpan<ulong>.Empty;
                        ReadOnlySpan<bool> hasKeySpan = hasKeySnapshot is not null ? hasKeySnapshot.AsSpan(0, rowCount) : ReadOnlySpan<bool>.Empty;

                        var field = batchSchema.GetFieldByIndex(colIdx);
                        try
                        {
                            resultArrays[colIdx] = proc.Generator!.GenerateColumn(
                                field,
                                rowCount,
                                rowKeysSpan,
                                hasKeySpan,
                                deterministicMode,
                                proc.ColSalt,
                                _globalSeed64,
                                batchStartRow,
                                skipSource);
                        }
                        catch (ArrowValueException fault)
                        {
                            throw Refused(field, fault);
                        }
                    });
                }
                catch (AggregateException all) when (all.InnerExceptions is [InvalidOperationException refused])
                {
                    // A column's refusal reads as it does on the sequential path.
                    System.Runtime.ExceptionServices.ExceptionDispatchInfo.Throw(refused);
                }
            }
            else
            {
                ReadOnlySpan<ulong> rowKeysSpan = rentedKeys is not null ? rentedKeys.AsSpan(0, rowCount) : ReadOnlySpan<ulong>.Empty;
                ReadOnlySpan<bool> hasKeySpan = rentedHasKey is not null ? rentedHasKey.AsSpan(0, rowCount) : ReadOnlySpan<bool>.Empty;

                for (int k = 0; k < _nonTemplateColumns.Length; k++)
                {
                    ct.ThrowIfCancellationRequested();
                    int colIdx = _nonTemplateColumns[k];
                    var proc = _processors[colIdx];
                    var skipSource = (_skipNull && colIdx < _realColumnCount) ? batch.Column(colIdx) : null;

                    var field = batchSchema.GetFieldByIndex(colIdx);
                    try
                    {
                        resultArrays[colIdx] = proc.Generator!.GenerateColumn(
                            field,
                            rowCount,
                            rowKeysSpan,
                            hasKeySpan,
                            deterministicMode,
                            proc.ColSalt,
                            _globalSeed64,
                            batchStartRow,
                            skipSource);
                    }
                    catch (ArrowValueException fault)
                    {
                        throw Refused(field, fault);
                    }
                }
            }

            if (_templateColumns.Length > 0)
            {
                ProcessTemplateColumns(batch, batchSchema, resultArrays, rowCount);
            }
        }
        finally
        {
            if (rentedKeys is not null)
                ArrayPool<ulong>.Shared.Return(rentedKeys);
            if (rentedHasKey is not null)
                ArrayPool<bool>.Shared.Return(rentedHasKey);
        }

        return new ValueTask<RecordBatch?>(new RecordBatch(batchSchema, resultArrays, rowCount));
    }

    /// <summary>
    /// A value a generator or a template makes that its column cannot take under <see cref="ProducedValue"/>'s
    /// table, refused with the mapping that made it.
    /// </summary>
    private InvalidOperationException Refused(Field field, ArrowValueException fault)
    {
        var mapping = _mappingParser.Mappings.TryGetValue(field.Name, out var made) ? made : "?";
        return new InvalidOperationException(
            $"--fake \"{field.Name}:{mapping}\" makes a value that column '{field.Name}' ({ArrowTypeMap.Spell(field.DataType)}) cannot take: " +
            $"{fault.Message} Choose a generator of the column's type, or write to a new column.", fault);
    }

    private InvalidCastException NoTextForm(Field target, int column, object value)
    {
        var name = _columnNameToIndex!.First(c => c.Value == column).Key;
        return new InvalidCastException(
            $"Column '{target.Name}' is produced by --fake, and the placeholder {{{name}}} reads a value of type {value.GetType().Name}, " +
            "which has no text form: its text would be the name of its type. " +
            "Write it as text first, with --compute, or convert it in the SQL query.");
    }

    private void ProcessTemplateColumns(RecordBatch batch, Schema batchSchema, IArrowArray[] resultArrays, int rowCount)
    {
        var sb = new StringBuilder(128);
        var inputReaders = new Dictionary<int, Func<int, object?>>();
        var outputReaders = new Dictionary<int, Func<int, object?>>();

        for (int t = 0; t < _templateColumns.Length; t++)
        {
            int colIdx = _templateColumns[t];
            var proc = _processors![colIdx];
            var segments = proc.TemplateSegments!;
            var skipSource = (_skipNull && colIdx < _realColumnCount) ? batch.Column(colIdx) : null;

            var targetField = batchSchema.GetFieldByIndex(colIdx);
            var isStringTarget = targetField.DataType is StringType;
            var strBuilder = isStringTarget ? new StringArray.Builder() : null;
            strBuilder?.Reserve(rowCount);
            var genericAppender = isStringTarget ? null : ProducedColumn.For(targetField);

            for (int row = 0; row < rowCount; row++)
            {
                if (skipSource is not null && skipSource.IsNull(row))
                {
                    if (strBuilder is not null) strBuilder.AppendNull();
                    else genericAppender!.AppendNull();
                    continue;
                }

                sb.Clear();
                for (int s = 0; s < segments.Length; s++)
                {
                    var seg = segments[s];
                    if (seg.IsLiteral)
                    {
                        sb.Append(seg.Literal);
                    }
                    else
                    {
                        var val = ReadTemplateCell(seg.ColumnIndex, colIdx, row, batch, batchSchema, resultArrays, inputReaders, outputReaders);
                        if (val is null) continue;
                        if (ValueText.HasNone(val)) throw NoTextForm(targetField, seg.ColumnIndex, val);
                        sb.Append(ValueText.Of(val));
                    }
                }

                var rendered = sb.ToString();
                if (strBuilder is not null) strBuilder.Append(rendered);
                else
                {
                    try
                    {
                        genericAppender!.Append(rendered);
                    }
                    catch (ArrowValueException fault)
                    {
                        throw Refused(targetField, fault);
                    }
                }
            }

            resultArrays[colIdx] = strBuilder is not null
                ? strBuilder.Build()
                : genericAppender!.Build();
        }
    }

    private object? ReadTemplateCell(
        int refIdx,
        int targetColIdx,
        int rowIndex,
        RecordBatch batch,
        Schema batchSchema,
        IArrowArray[] resultArrays,
        Dictionary<int, Func<int, object?>> inputReaders,
        Dictionary<int, Func<int, object?>> outputReaders)
    {
        // Self-reference reads the incoming cell value rather than the unfinished target array.
        if (refIdx == targetColIdx || !_hasFakeForCol[refIdx])
        {
            if (refIdx >= _realColumnCount)
                return null;

            if (!inputReaders.TryGetValue(refIdx, out var reader))
            {
                reader = ArrowTypeMap.CompileValueReader(batch.Column(refIdx), batch.Schema.GetFieldByIndex(refIdx));
                inputReaders[refIdx] = reader;
            }
            return reader(rowIndex);
        }

        if (!outputReaders.TryGetValue(refIdx, out var outReader))
        {
            outReader = ArrowTypeMap.CompileValueReader(resultArrays[refIdx], batchSchema.GetFieldByIndex(refIdx));
            outputReaders[refIdx] = outReader;
        }
        return outReader(rowIndex);
    }
}
