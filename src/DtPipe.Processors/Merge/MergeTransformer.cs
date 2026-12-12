using System.Runtime.CompilerServices;
using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Abstractions.Dag;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;

namespace DtPipe.Processors.Merge;

/// <summary>
/// An <see cref="IStreamTransformer"/> that concatenates (UNION ALL) the output of N upstream
/// Arrow channels. Channels are declared via <c>--from a,b,c</c> (comma-separated) and
/// activated by the boolean flag <c>--merge</c>. All channels must carry Arrow RecordBatches.
///
/// Batches are emitted sequentially in the order the aliases were declared, each as its branch sent it.
/// Schema is taken from the first channel; every other channel must declare the same columns
/// (count, names, and values of the same type), or the merge is refused, before any of its rows: at the
/// open for a channel whose schema is known without rows, so the target is not created; when the merge
/// reaches it for any other. Nothing is converted to make them agree.
/// </summary>
public sealed class MergeTransformer : IStreamTransformer
{
    private readonly IMemoryChannelRegistry _registry;
    private readonly IReadOnlyList<string> _aliases;
    private readonly IReadOnlySet<string> _judgedAtOpen;
    private IReadOnlyList<PipeColumnInfo>? _columns;
    private Schema? _schema;

    public IReadOnlyList<PipeColumnInfo>? Columns => _columns;
    public Schema? Schema => _schema;

    /// <param name="registry">The channels the merge reads.</param>
    /// <param name="aliases">The channels, in the order their rows are concatenated.</param>
    /// <param name="judgedAtOpen">
    /// The channels whose schema is known without rows, judged at the open; any other is judged when the merge reaches
    /// it, since its branch may announce only once the channels before it have been read. None by default.
    /// </param>
    public MergeTransformer(IMemoryChannelRegistry registry, IReadOnlyList<string> aliases, IReadOnlySet<string>? judgedAtOpen = null)
    {
        if (aliases.Count < 2)
            throw new ArgumentException("MergeTransformer requires at least 2 channel aliases.", nameof(aliases));
        _registry = registry;
        _aliases = aliases;
        _judgedAtOpen = judgedAtOpen ?? new HashSet<string>();
    }

    /// <remarks>
    /// Waits for the first channel, then for each channel judged at the open, and refuses there one that differs. A
    /// branch announces before its first row, once the branches it reads have announced; a SQL step announces only
    /// once its references are drained, which may wait for rows this merge has not taken: such a channel is not
    /// waited for here.
    /// </remarks>
    public async Task OpenAsync(CancellationToken ct = default)
    {
        _schema = await _registry.WaitForArrowChannelSchemaAsync(_aliases[0], ct);
        _columns = ArrowSchemaFactory.ToPipeColumns(_schema).ToList();
        for (var i = 1; i < _aliases.Count; i++)
            if (_judgedAtOpen.Contains(_aliases[i]))
                RequireSameColumns(_aliases[0], _schema, _aliases[i], await _registry.WaitForArrowChannelSchemaAsync(_aliases[i], ct));
    }

    // A channel announces the schema of the batches it sends, unit, zone, width and extension included. Two columns are
    // one when their cells read as values of one type: a step that rewrites a column builds it from that type, so a
    // timestamp of seconds a step rewrote comes as microseconds beside the same column left as it was. Each batch goes
    // on with its own schema, which a writer reads it by.
    private static void RequireSameColumns(string firstAlias, Schema first, string alias, Schema other)
    {
        var expected = first.FieldsList;
        var actual = other.FieldsList;
        if (expected.Count != actual.Count)
            throw Mismatch(firstAlias, alias,
                $"'{alias}' has {actual.Count} columns where '{firstAlias}' has {expected.Count}");

        for (var i = 0; i < expected.Count; i++)
        {
            if (expected[i].Name != actual[i].Name)
                throw Mismatch(firstAlias, alias,
                    $"column {i} is '{expected[i].Name}' in '{firstAlias}' and '{actual[i].Name}' in '{alias}'");

            if (ValueKey(expected[i]) != ValueKey(actual[i]))
                throw Mismatch(firstAlias, alias,
                    $"column '{expected[i].Name}' is {Describe(expected[i])} in '{firstAlias}' and {Describe(actual[i])} in '{alias}'");
        }
    }

    // What a cell of the column reads as. A timestamp keys alike with a zone or without, so two branches that differ only
    // by a zone merge. A type with no reading keys by its own name, since it reads as nothing to compare.
    private static string ValueKey(Field field) => field.DataType switch
    {
        NestedType n => $"{n.Name}<{string.Join(", ", n.Fields.Select(f => $"{f.Name}: {ValueKey(f)}"))}>",
        { TypeId: ArrowTypeId.Null } t => t.Name,
        var t when !ArrowTypeMap.HasValueReading(t) => t.Name,
        _ => ArrowTypeMapper.GetClrTypeFromField(field) switch
        {
            var clr when clr == typeof(DateTimeOffset) => nameof(DateTime),
            var clr => clr.Name,
        },
    };

    private static string Describe(Field field)
    {
        var name = field.DataType switch
        {
            TimestampType t => $"timestamp[{t.Unit.ToString().ToLowerInvariant()}]",
            NestedType n => $"{n.Name}<{string.Join(", ", n.Fields.Select(f => $"{f.Name}: {Describe(f)}"))}>",
            var t => t.Name,
        };
        return ArrowExtensionInfo.TryRead(field, out var ext) ? $"{name} ({ext.Name})" : name;
    }

    private static InvalidOperationException Mismatch(string firstAlias, string alias, string detail)
        => new($"--merge: channels '{firstAlias}' and '{alias}' do not share a schema: {detail}. "
             + "Align the branches (--column-type, --compute or --sql); nothing is converted.");

    public async IAsyncEnumerable<RecordBatch> ReadResultsAsync(
        IAsyncEnumerable<RecordBatch>? inputStream = null,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        for (var i = 0; i < _aliases.Count; i++)
        {
            var alias = _aliases[i];
            if (i > 0 && !_judgedAtOpen.Contains(alias))
                RequireSameColumns(_aliases[0], _schema!, alias, await _registry.WaitForArrowChannelSchemaAsync(alias, ct));
            var channel = _registry.GetArrowChannel(alias)
                ?? throw new InvalidOperationException($"MergeTransformer: channel '{alias}' not found.");
            await foreach (var batch in channel.Channel.Reader.ReadAllAsync(ct))
                yield return batch;
        }
    }

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}
