using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Helpers;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using DtPipe.Transformers.Abstract;
using DtPipe.Transformers.Services;

namespace DtPipe.Transformers.Arrow.Mask;

/// <summary>
/// Masks specified columns using a pattern. # = keep original, any other char = replacement. Without a pattern, or with an empty
/// one, the whole value is covered whatever its length: a fixed count would leave the end of a longer value in clear.
/// </summary>
public class MaskDataTransformer : BaseColumnarTransformer, IRequiresOptions<MaskOptions>
{
    private const char KeepChar = '#';
    private const char CoverChar = '*';

    private readonly Dictionary<string, string> _patterns = new(StringComparer.OrdinalIgnoreCase);
    private PipeColumnInfo[] _outputColumns = [];

    public MaskDataTransformer(MaskOptions options)
    {
        foreach (var mapping in options.Mask)
        {
            // An entry with no separator is the name of a column, with no pattern.
            var separator = mapping.IndexOfAny([':', '=']);
            var (column, pattern) = separator > 0 ? (mapping[..separator], mapping[(separator + 1)..]) : (mapping, "");
            _patterns[column.Trim()] = pattern;
        }
    }

    public override ValueTask<IReadOnlyList<PipeColumnInfo>> InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default)
    {
        NamedColumns.RequireAll("--mask", _patterns.Keys, columns);

        // A masked value is a text, whatever the type of the column.
        _outputColumns = [.. columns.Select(column => _patterns.ContainsKey(column.Name)
            ? column.Rewritten(ArrowTypeMapper.GetField(column.Name, typeof(string), column.IsNullable))
            : column)];
        return new(_outputColumns);
    }

    protected override ValueTask<RecordBatch?> TransformBatchSafeAsync(RecordBatch batch, CancellationToken ct = default)
        => new(_patterns.Count == 0 ? batch : ArrowColumnOperations.Rewrite(batch, _outputColumns,
            rank => _patterns.TryGetValue(_outputColumns[rank].Name, out var pattern) ? Masked(batch.Column(rank), batch.Schema.GetFieldByIndex(rank), pattern) : null));

    private static IArrowArray Masked(IArrowArray column, Field field, string pattern)
    {
        var read = ArrowTypeMap.CompileValueReader(column, field);
        var masked = new StringArray.Builder();
        for (int row = 0; row < column.Length; row++)
        {
            if (column.IsNull(row)) masked.AppendNull();
            else masked.Append(read(row) is { } value ? Masked(ValueText.Of(value) ?? throw NoTextForm(field, value), pattern) : "");
        }
        return masked.Build();
    }

    private static InvalidCastException NoTextForm(Field field, object value)
        => new($"Column '{field.Name}' is masked by --mask and holds a value of type {value.GetType().Name}, " +
               "which has no text form: its text would be the name of its type. " +
               "Write it as text first, with --compute, or convert it in the SQL query.");

    private static string Masked(string value, string pattern)
    {
        if (pattern.Length == 0) return new string(CoverChar, value.Length);

        return string.Create(value.Length, (value, pattern), static (masked, of) =>
        {
            of.value.CopyTo(masked);
            for (int i = 0; i < masked.Length && i < of.pattern.Length; i++)
                if (of.pattern[i] != KeepChar) masked[i] = of.pattern[i];
        });
    }
}
