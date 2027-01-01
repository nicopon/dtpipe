using System.Runtime.ExceptionServices;
using System.Text;
using System.Text.RegularExpressions;
using Apache.Arrow;
using Apache.Arrow.Serialization;
using Apache.Arrow.Serialization.Mapping;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Helpers;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using DtPipe.Transformers.Abstract;
using DtPipe.Transformers.Services;

namespace DtPipe.Transformers.Arrow.Fake;

/// <summary>
/// Replaces or creates columns: a mapping names the generator of a column's values (<see cref="NativeFakeGenerators"/>), or is a
/// template over other columns, each read by its name in braces.
/// </summary>
public sealed class FakeDataTransformer : BaseColumnarTransformer, IRequiresOptions<FakeOptions>
{
    // Below this many rows, making the columns in parallel costs more than it saves.
    private const int ParallelRows = 4096;

    private readonly FakerRegistry _fakerRegistry;
    private readonly FakeMappingParser _mappingParser;
    private readonly string _locale;
    private readonly IReadOnlyList<string> _seedColumns;
    private readonly bool _isSeeded;
    private readonly bool _skipNull;
    private readonly ulong _globalSeed;

    // What each column of the output takes, null for one handed on as it came.
    private FakeColumn?[] _columns = [];
    private StepColumns _byName = new([]);
    // The ranks of the columns generators make, and of the templates, each after those it reads.
    private int[] _generated = [];
    private int[] _templates = [];
    private int[] _seedRanks = [];
    private long _rowCounter;

    private ulong[] _rowKeys = [];
    private bool[] _hasRowKey = [];
    private Schema? _inputSchema;
    private Schema? _outputSchema;

    /// <param name="Written">The field of what is made; null for a column whose type has no field of its own (a struct, a map), made into the field it came in.</param>
    /// <param name="Generator">Null for a template.</param>
    /// <param name="Template">The parts of a template: a text, or the rank of the column whose value stands there.</param>
    private sealed record FakeColumn(Field? Written, IFakeColumnGenerator? Generator, ulong Salt, (string? Text, int Column)[] Template)
    {
        public Utf8ColumnWriter Text { get; } = new();
    }

    public FakeDataTransformer(FakeOptions options)
    {
        _fakerRegistry = new FakerRegistry();
        _mappingParser = new FakeMappingParser(_fakerRegistry);
        _locale = options.Locale;
        _seedColumns = options.SeedColumn;
        _isSeeded = options.SeedRow || _seedColumns.Count > 0;
        _skipNull = options.SkipNull;
        _globalSeed = options.Seed is { } seed ? SplitMix64.Mix64(unchecked((ulong)seed) ^ 0x517CC1B727220A95UL)
            : _isSeeded ? 0UL
            : unchecked((ulong)Random.Shared.NextInt64());

        if (options.SeedRow && _seedColumns.Count > 0)
            throw new ArgumentException("Options --fake-seed-row and --fake-seed-column cannot be used together.");

        _mappingParser.ParseAll(options.Fake);
    }

    public bool HasFake => _mappingParser.HasMappings;
    public FakerRegistry Registry => _fakerRegistry;

    public override ValueTask<IReadOnlyList<PipeColumnInfo>> InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default)
    {
        _columns = [];
        _inputSchema = null;
        if (!HasFake) return new(columns);

        var lexicon = LocaleLexicon.Of(_locale);
        var mappings = _mappingParser.Mappings;
        var output = new List<PipeColumnInfo>(columns);
        _byName = new StepColumns(columns);
        foreach (var (name, mapping) in mappings)
        {
            if (_byName.Holds(name)) continue;
            _byName.Add(name);
            output.Add(new PipeColumnInfo(name, TypeOf(mapping), true));
        }

        _seedRanks = [.. _seedColumns.Select(name => _byName.TryFind("--fake-seed-column", name, out var rank) ? rank
            : throw new InvalidOperationException($"Seed column '{name}' not found in result set."))];

        _columns = new FakeColumn?[output.Count];
        for (int rank = 0; rank < output.Count; rank++)
        {
            var column = output[rank];
            if (!mappings.TryGetValue(column.Name, out var mapping)) continue;

            // The values are made for the type of the column, at the width it declares, and not for the field it came in.
            Field? written = null;
            if (ArrowTypeMapper.TryGetLogicalType(column.ClrType, out _))
            {
                written = ArrowTypeMapper.GetField(column.Name, column.ClrType, column.IsNullable, column.Precision, column.Scale);
                output[rank] = column.Rewritten(written);
            }
            _columns[rank] = FakeMappingParser.IsTemplate(mapping)
                ? new FakeColumn(written, null, 0, PartsOf(mapping))
                : new FakeColumn(written, GeneratorOf(mapping, lexicon), SaltOf(mapping, rank), []);
        }

        _generated = [.. Enumerable.Range(0, _columns.Length).Where(rank => _columns[rank] is { Generator: not null })];
        _templates = TemplateOrder.Of("fake template", Enumerable.Range(0, _columns.Length).Where(rank => _columns[rank] is { Generator: null })
            .ToDictionary(rank => rank, rank => _columns[rank]!.Template.Where(part => part.Text is null).Select(part => part.Column).ToArray()));
        return new(output);
    }

    // A '#variant' after the path of a faker tells two columns of the same faker apart, and names no other faker.
    private static string PathOf(string mapping) => mapping.Split('#', 2)[0];

    private Type TypeOf(string mapping)
        => FakeMappingParser.IsTemplate(mapping) ? typeof(string) : _fakerRegistry.GetReturnType(PathOf(mapping))!;

    private IFakeColumnGenerator GeneratorOf(string mapping, LocaleLexicon lexicon)
    {
        var path = PathOf(mapping);
        return NativeFakeGenerators.TryCreate(path, lexicon) ?? new BogusFallbackGenerator(_locale, _fakerRegistry.GetGenerator(path)!);
    }

    // A seeded column depends on its mapping alone: its values stay the same under another name, at another place, in another table.
    // Otherwise its rank counts too, so that two columns of one faker differ.
    private ulong SaltOf(string mapping, int rank)
    {
        var salt = StableHash.Compute64CaseInsensitive(mapping);
        return _isSeeded ? salt : StableHash.Combine64(salt, rank, 0x9E3779B97F4A7C15UL);
    }

    private (string? Text, int Column)[] PartsOf(string template)
    {
        var parts = new List<(string?, int)>();
        int read = 0;
        foreach (Match match in FakeMappingParser.TemplatePattern().Matches(template))
        {
            // A name no column has stays in the text as it is written.
            if (!_byName.TryFind("--fake", match.Groups[1].Value, out var rank)) continue;
            if (match.Index > read) parts.Add((template[read..match.Index], -1));
            parts.Add((null, rank));
            read = match.Index + match.Length;
        }
        if (read < template.Length) parts.Add((template[read..], -1));
        return [.. parts];
    }

    private Schema OutputSchema(Schema input)
    {
        if (_outputSchema is null || !ReferenceEquals(_inputSchema, input))
        {
            _inputSchema = input;
            _outputSchema = new Schema(_columns.Select((column, rank) => column?.Written ?? input.GetFieldByIndex(rank)), input.Metadata);
        }
        return _outputSchema;
    }

    protected override ValueTask<RecordBatch?> TransformBatchSafeAsync(RecordBatch batch, CancellationToken ct = default)
    {
        if (_columns.Length == 0) return new(batch);

        int rowCount = batch.Length;
        long firstRow = _rowCounter;
        _rowCounter += rowCount;

        var schema = OutputSchema(batch.Schema);
        var made = new IArrowArray[_columns.Length];
        for (int rank = 0; rank < made.Length; rank++)
        {
            // Kept alive past the disposal of the input by the segment runner.
            if (_columns[rank] is null) made[rank] = ArrowOwnership.RetainArray(batch.Column(rank));
        }

        int keyCount = _seedRanks.Length > 0 ? rowCount : 0;
        if (keyCount > 0)
        {
            if (_rowKeys.Length < keyCount) (_rowKeys, _hasRowKey) = (new ulong[keyCount], new bool[keyCount]);
            ArrowSeedKeyExtractor.FillRowKeys(batch, _seedRanks, _rowKeys, _hasRowKey);
        }

        if (_generated.Length > 1 && rowCount >= ParallelRows)
        {
            try
            {
                var options = new ParallelOptions { MaxDegreeOfParallelism = Environment.ProcessorCount, CancellationToken = ct };
                Parallel.ForEach(_generated, options, rank => made[rank] = Make(rank));
            }
            catch (AggregateException all) when (all.InnerExceptions is [InvalidOperationException refused])
            {
                // A column's refusal reads as it does when columns are made one after the other.
                ExceptionDispatchInfo.Throw(refused);
            }
        }
        else
        {
            foreach (var rank in _generated)
            {
                ct.ThrowIfCancellationRequested();
                made[rank] = Make(rank);
            }
        }

        foreach (var rank in _templates)
            made[rank] = Make(rank);

        return new(new RecordBatch(schema, made, rowCount));

        IArrowArray Make(int rank)
        {
            var column = _columns[rank]!;
            var field = schema.GetFieldByIndex(rank);
            var keptNulls = _skipNull && rank < batch.ColumnCount ? batch.Column(rank) : null;
            try
            {
                return column.Generator is { } generator
                    ? generator.GenerateColumn(field, new FakeRows(
                        rowCount, _rowKeys.AsSpan(0, keyCount), _hasRowKey.AsSpan(0, keyCount), column.Salt ^ _globalSeed, firstRow, keptNulls, column.Text))
                    : Render(rank, column.Template, keptNulls);
            }
            catch (ArrowValueException fault)
            {
                throw Refused(field, fault);
            }
        }

        IArrowArray Render(int rank, (string? Text, int Column)[] template, IArrowArray? keptNulls)
        {
            var field = schema.GetFieldByIndex(rank);
            var column = ProducedColumn.For(field);
            var readers = System.Array.ConvertAll(template, part => part.Text is null ? ReaderOf(part.Column, rank) : null);
            var text = new StringBuilder();
            for (int row = 0; row < rowCount; row++)
            {
                if (keptNulls is not null && keptNulls.IsNull(row))
                {
                    column.AppendNull();
                    continue;
                }

                text.Clear();
                for (int part = 0; part < template.Length; part++)
                {
                    text.Append(template[part].Text);
                    if (readers[part]?.Invoke(row) is not { } value) continue;
                    if (ValueText.HasNone(value)) throw NoTextForm(field, template[part].Column, value);
                    text.Append(ValueText.Of(value));
                }
                column.Append(text.ToString());
            }
            return column.Build();
        }

        // A template reads what this step makes of a column, and of its own the value that came.
        Func<int, object?>? ReaderOf(int source, int template)
            => source != template && _columns[source] is not null
                ? ArrowTypeMap.CompileValueReader(made[source], schema.GetFieldByIndex(source))
                : source < batch.ColumnCount
                    ? ArrowTypeMap.CompileValueReader(batch.Column(source), batch.Schema.GetFieldByIndex(source))
                    : null;
    }

    /// <summary>
    /// A value a generator or a template makes that its column cannot take under <see cref="ProducedValue"/>'s
    /// table, refused with the mapping that made it.
    /// </summary>
    private InvalidOperationException Refused(Field field, ArrowValueException fault)
        => new($"--fake \"{field.Name}:{_mappingParser.Mappings[field.Name]}\" makes a value that column '{field.Name}' ({ArrowTypeMap.Spell(field.DataType)}) cannot take: " +
            $"{fault.Message} Choose a generator of the column's type, or write to a new column.", fault);

    private InvalidCastException NoTextForm(Field target, int column, object value)
        => new($"Column '{target.Name}' is produced by --fake, and the placeholder {{{_byName.NameOf(column)}}} reads a value of type {value.GetType().Name}, " +
            "which has no text form: its text would be the name of its type. " +
            "Write it as text first, with --compute, or convert it in the SQL query.");
}
