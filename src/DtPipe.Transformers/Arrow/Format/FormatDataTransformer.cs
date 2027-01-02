using System.Globalization;
using System.Text;
using System.Text.RegularExpressions;
using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Helpers;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using DtPipe.Transformers.Abstract;
using DtPipe.Transformers.Services;

namespace DtPipe.Transformers.Arrow.Format;

/// <summary>
/// Writes each column of <c>--format</c> from its template: a placeholder is the value of a column, or, for a column another template
/// writes, the text written earlier in the row.
/// </summary>
public sealed partial class FormatDataTransformer : BaseColumnarTransformer, IRequiresOptions<FormatOptions>
{
    private readonly Dictionary<string, string> _mappings = new(StringComparer.OrdinalIgnoreCase);
    private readonly bool _skipNull;

    private PipeColumnInfo[] _outputColumns = [];
    // Each after those whose column it reads.
    private Template[] _templates = [];
    // The input columns some template reads, by rank.
    private int[] _readColumns = [];

    /// <param name="Column">The rank of the column it writes.</param>
    /// <param name="Reads">The ranks of the columns its placeholders read.</param>
    private sealed record Template(int Column, Part[] Parts, int[] Reads);

    /// <summary>A text, or the placeholder of a column.</summary>
    /// <param name="Placeholder">The placeholder as the template writes it.</param>
    /// <param name="Format">The composite format of a placeholder that gives one, "{0:spec}".</param>
    private readonly record struct Part(string? Text, int Column = -1, string? Placeholder = null, string? Format = null);

    /// <summary>{COLUMN} or {COLUMN:format}</summary>
    [GeneratedRegex(@"\{([^{}:]+)(?::([^{}]+))?\}", RegexOptions.Compiled)]
    private static partial Regex PlaceholderPattern();

    public FormatDataTransformer(FormatOptions options)
    {
        _skipNull = options.SkipNull;
        foreach (var mapping in options.Format)
        {
            var (column, template) = ColumnMapping.Of("format", mapping, "'COLUMN:template', or 'COLUMN:' to write an empty text", ':');
            _mappings[column.Trim()] = template;
        }
    }

    public bool HasFormat => _mappings.Count > 0;

    public override ValueTask<IReadOnlyList<PipeColumnInfo>> InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default)
    {
        if (!HasFormat) return new(columns);

        // A column a template writes is a text; one the input does not have is added, and may be null.
        var output = columns.Select(column => _mappings.ContainsKey(column.Name)
            ? column.Rewritten(ArrowTypeMapper.GetField(column.Name, typeof(string), column.IsNullable))
            : column).ToList();
        var byName = new StepColumns(columns);
        foreach (var name in _mappings.Keys.Where(name => !byName.Holds(name)).ToList())
        {
            byName.Add(name);
            output.Add(new PipeColumnInfo(name, typeof(string), true));
        }

        var templates = new Dictionary<int, Template>();
        for (int rank = 0; rank < output.Count; rank++)
        {
            if (!_mappings.TryGetValue(output[rank].Name, out var text)) continue;
            var parts = PartsOf(text, byName);
            templates[rank] = new Template(rank, parts, [.. parts.Where(part => part.Text is null).Select(part => part.Column).Distinct()]);
        }

        _templates = [.. TemplateOrder.Of("format", templates.ToDictionary(t => t.Key, t => t.Value.Reads)).Select(rank => templates[rank])];
        _readColumns = [.. _templates.SelectMany(template => template.Reads).Where(rank => rank < columns.Count).Distinct().Order()];

        // Under --format-skip-null a template whose every placeholder may read a null may write one: a column another template
        // writes says so before the templates that read it.
        foreach (var (column, _, reads) in _templates)
        {
            if (_skipNull && reads.Length > 0 && reads.All(rank => output[rank].IsNullable))
                output[column] = output[column].Nullable();
        }

        _outputColumns = [.. output];
        return new(_outputColumns);
    }

    private static Part[] PartsOf(string template, StepColumns byName)
    {
        var parts = new List<Part>();
        int read = 0;
        foreach (Match match in PlaceholderPattern().Matches(template))
        {
            // A name no column has stays in the text as it is written.
            if (!byName.TryFind("--format", match.Groups[1].Value, out var rank)) continue;
            if (match.Index > read) parts.Add(new(template[read..match.Index]));
            parts.Add(new(null, rank, match.Value, match.Groups[2].Success ? $"{{0:{match.Groups[2].Value}}}" : null));
            read = match.Index + match.Length;
        }
        if (read < template.Length) parts.Add(new(template[read..]));
        return [.. parts];
    }

    protected override ValueTask<RecordBatch?> TransformBatchSafeAsync(RecordBatch batch, CancellationToken ct = default)
    {
        if (_templates.Length == 0) return new(batch);

        var readers = System.Array.ConvertAll(_readColumns, rank => ArrowTypeMap.CompileValueReader(batch.Column(rank), batch.Schema.GetFieldByIndex(rank)));
        var written = new StringArray.Builder?[_outputColumns.Length];
        foreach (var template in _templates) written[template.Column] = new StringArray.Builder();

        // The values of a row a template may read, by rank: those of the batch, then the text of a template in place of its column's.
        var row = new object?[_outputColumns.Length];
        var text = new StringBuilder(128);
        for (int i = 0; i < batch.Length; i++)
        {
            System.Array.Clear(row);
            for (int c = 0; c < readers.Length; c++) row[_readColumns[c]] = readers[c](i);

            foreach (var template in _templates)
            {
                var value = _skipNull && template.Reads.Length > 0 && ReadsNullsAlone(template, row) ? null : Render(template, row, text);
                row[template.Column] = value;
                written[template.Column]!.Append(value);
            }
        }

        return new(ArrowColumnOperations.Rewrite(batch, _outputColumns, rank => written[rank]?.Build()));
    }

    private static bool ReadsNullsAlone(Template template, object?[] row)
    {
        foreach (var rank in template.Reads)
            if (row[rank] is not null) return false;
        return true;
    }

    private string Render(Template template, object?[] row, StringBuilder text)
    {
        text.Clear();
        foreach (var part in template.Parts)
        {
            if (part.Text is not null)
            {
                text.Append(part.Text);
                continue;
            }

            if (row[part.Column] is not { } value) continue;
            if (ValueText.HasNone(value)) throw NoTextForm(template, part, value);
            if (part.Format is null)
            {
                text.Append(ValueText.Of(value));
                continue;
            }

            try
            {
                text.AppendFormat(CultureInfo.InvariantCulture, part.Format, value);
            }
            catch (FormatException)
            {
                text.Append(ValueText.Of(value));
            }
        }
        return text.ToString();
    }

    /// <summary>The refusal of a value with no text form under a placeholder: appended, it would write the name of its type.</summary>
    private InvalidCastException NoTextForm(Template template, Part part, object value)
        => new($"Column '{_outputColumns[template.Column].Name}' is produced by --format, and the placeholder {part.Placeholder} " +
            $"reads a value of type {value.GetType().Name}, which has no text form: its text would be the name of its type. " +
            "Write it as text first, with --compute, or convert it in the SQL query.");
}
