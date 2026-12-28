using System.Text;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Helpers;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using Apache.Arrow;

namespace DtPipe.Transformers.Arrow.Mask;

/// <summary>
/// Masks specified columns using a pattern. # = keep original, any other char = replacement. Without a pattern, or with an empty
/// one, the whole value is covered whatever its length: a fixed count would leave the end of a longer value in clear.
/// </summary>
public class MaskDataTransformer : BaseColumnarTransformer, IRequiresOptions<DtPipe.Transformers.Arrow.Mask.MaskOptions>
{
    private const char KeepChar = '#';
    private const char CoverChar = '*';

    private readonly Dictionary<string, string> _columnPatterns;
    private readonly bool _skipNull;
    private Dictionary<int, string>? _indexPatterns;

    public MaskDataTransformer(DtPipe.Transformers.Arrow.Mask.MaskOptions options)
    {
        _columnPatterns = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        _skipNull = options.SkipNull;

        foreach (var mapping in options.Mask)
        {
            var delimiterChars = new[] { ':', '=' };
            var delimiterIndex = mapping.IndexOfAny(delimiterChars);

            if (delimiterIndex > 0)
            {
                var column = mapping[..delimiterIndex].Trim();
                var pattern = mapping[(delimiterIndex + 1)..];
                _columnPatterns[column] = pattern;
            }
            else
            {
                // No delimiter: the entry is a column name, with no pattern.
                _columnPatterns[mapping.Trim()] = "";
            }
        }
    }

    public override async ValueTask<IReadOnlyList<PipeColumnInfo>> InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default)
    {
        await base.InitializeAsync(columns, ct);
        if (_columnPatterns.Count == 0)
        {
            _indexPatterns = null;
            return columns;
        }

        _indexPatterns = new Dictionary<int, string>();

        var outputColumns = new PipeColumnInfo[columns.Count];
        bool anyMasked = false;

        for (var i = 0; i < columns.Count; i++)
        {
            if (_columnPatterns.TryGetValue(columns[i].Name, out var pattern))
            {
                _indexPatterns[i] = pattern;
                // MaskArray always produces StringArray regardless of the original column type.
                outputColumns[i] = columns[i].Rewritten(ArrowTypeMapper.GetField(columns[i].Name, typeof(string), columns[i].IsNullable));
                anyMasked = true;
            }
            else
            {
                outputColumns[i] = columns[i];
            }
        }

        if (!anyMasked)
        {
            _indexPatterns = null;
            return columns;
        }

        return outputColumns;
    }

    protected override ValueTask<RecordBatch?> TransformBatchSafeAsync(RecordBatch batch, CancellationToken ct = default)
    {
        if (_indexPatterns == null) return new ValueTask<RecordBatch?>(batch);

        var arrays = new IArrowArray[batch.Schema.FieldsList.Count];
        var outputFields = new List<Field>(batch.Schema.FieldsList.Count);

        for (int i = 0; i < arrays.Length; i++)
        {
            var field = batch.Schema.FieldsList[i];
            if (_indexPatterns.TryGetValue(i, out var pattern))
            {
                arrays[i] = MaskArray(batch.Column(i), field, pattern, batch.Length);
                outputFields.Add(new Field(field.Name, Apache.Arrow.Types.StringType.Default, field.IsNullable));
            }
            else
            {
                // Aliased column reused in the output batch — retain so the segment runner can
                // dispose the input without freeing buffers this output still points at.
                arrays[i] = ArrowOwnership.RetainArray(batch.Column(i));
                outputFields.Add(field);
            }
        }

        var newSchema = new Schema(outputFields, batch.Schema.Metadata);
        return new ValueTask<RecordBatch?>(new RecordBatch(newSchema, arrays, batch.Length));
    }

    private IArrowArray MaskArray(IArrowArray original, Field field, string pattern, int length)
    {
        var builder = new StringArray.Builder();

        for (int i = 0; i < length; i++)
        {
            if (original.IsNull(i))
            {
                builder.AppendNull();
            }
            else
            {
                var val = ArrowTypeMapper.GetValueForField(original, field, i);
                builder.Append(ApplyMask(val is null ? "" : ValueText.Of(val) ?? throw NoTextForm(field, val), pattern));
            }
        }

        return builder.Build();
    }

    private static InvalidCastException NoTextForm(Field field, object value)
        => new($"Column '{field.Name}' is masked by --mask and holds a value of type {value.GetType().Name}, " +
               "which has no text form: its text would be the name of its type. " +
               "Write it as text first, with --compute, or convert it in the SQL query.");

    private static string ApplyMask(string input, string pattern)
    {
        if (pattern.Length == 0) return new string(CoverChar, input.Length);
        if (input.Length == 0) return input;

        return string.Create(input.Length, (input, pattern), (span, state) =>
        {
            var (inp, pat) = state;
            for (var i = 0; i < span.Length; i++)
            {
                if (i < pat.Length)
                {
                    span[i] = pat[i] == KeepChar ? inp[i] : pat[i];
                }
                else
                {
                    span[i] = inp[i];
                }
            }
        });
    }
}
