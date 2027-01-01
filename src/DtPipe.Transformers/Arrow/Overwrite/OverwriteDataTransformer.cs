using Apache.Arrow;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using DtPipe.Transformers.Services;

namespace DtPipe.Transformers.Arrow.Overwrite;

/// <summary>
/// Overwrites specified columns with static values. Priority: 20.
/// </summary>
public class OverwriteDataTransformer : BaseColumnarTransformer, IRequiresOptions<OverwriteOptions>
{
    /// <summary>What separates the column of a mapping from its value, the first of either.</summary>
    internal static readonly char[] Separators = [':', '='];

    private readonly Dictionary<string, string> _staticMappings = new(StringComparer.OrdinalIgnoreCase);
    private readonly bool _skipNull;
    private PipeColumnInfo[] _outputColumns = [];

    public bool HasOverwrite => _staticMappings.Count > 0;

    public OverwriteDataTransformer(OverwriteOptions options)
    {
        _skipNull = options.SkipNull;
        foreach (var mapping in options.Overwrite)
        {
            // One with no separator says no value: dropping it would let the column out as it came, without a word.
            var parts = mapping.Split(Separators, 2);
            if (parts.Length != 2)
                throw new InvalidOperationException($"Invalid overwrite format: '{mapping}'. Expected 'COLUMN:value', or 'COLUMN:' to write an empty text.");
            _staticMappings[parts[0].Trim()] = parts[1];
        }
    }

    public override ValueTask<IReadOnlyList<PipeColumnInfo>> InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default)
    {
        // A mapping the incoming rows do not carry creates its column, appended after the real ones — the rule 'fake' and
        // 'format' follow too. Passed over, a misspelled name would do nothing at all, which nothing in the output would show.
        var created = _staticMappings.Keys.Where(name => !columns.Any(c => string.Equals(c.Name, name, StringComparison.OrdinalIgnoreCase)));
        _outputColumns =
        [
            .. columns.Select(column => _staticMappings.ContainsKey(column.Name)
                ? column.Rewritten(ArrowTypeMapper.GetField(column.Name, typeof(string), column.IsNullable))
                : column),
            .. created.Select(name => new PipeColumnInfo(name, typeof(string), true)),
        ];
        return new(_outputColumns);
    }

    protected override ValueTask<RecordBatch?> TransformBatchSafeAsync(RecordBatch batch, CancellationToken ct = default)
        => new(!HasOverwrite ? batch : ArrowColumnOperations.Rewrite(batch, _outputColumns,
            rank => _staticMappings.TryGetValue(_outputColumns[rank].Name, out var value)
                // A created column has no source value, so 'skip-null' has nothing to skip.
                ? Constant(value, batch.Length, _skipNull && rank < batch.ColumnCount ? batch.Column(rank) : null)
                : null));

    private static IArrowArray Constant(string value, int length, IArrowArray? keptNulls)
    {
        var builder = new StringArray.Builder();
        for (int row = 0; row < length; row++)
        {
            if (keptNulls?.IsNull(row) == true) builder.AppendNull();
            else builder.Append(value);
        }
        return builder.Build();
    }
}
