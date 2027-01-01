using Apache.Arrow;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using DtPipe.Transformers.Abstract;

namespace DtPipe.Transformers.Arrow.Project;

/// <summary>
/// Selects (Project) or Drops specific columns.
/// </summary>
public class ProjectDataTransformer : BaseColumnarTransformer, IRequiresOptions<ProjectOptions>
{
    // Null without --project, which keeps every column.
    private readonly List<string>? _projected;
    private readonly HashSet<string> _dropped;
    private readonly List<string> _renames;

    // The rank in the input and the name of each column of the output; null for a step that says nothing.
    private (int Source, string Name)[]? _output;

    public ProjectDataTransformer(ProjectOptions options)
    {
        _projected = options.Project.Any() ? NamesOf(options.Project) : null;
        _dropped = new HashSet<string>(NamesOf(options.Drop), StringComparer.OrdinalIgnoreCase);
        _renames = NamesOf(options.Rename);

        static List<string> NamesOf(IEnumerable<string> lists)
            => [.. lists.SelectMany(list => list.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))];
    }

    /// <summary>Whether one of the three lists names a column: a list of commas names none.</summary>
    internal bool NamesAColumn => _projected is { Count: > 0 } || _dropped.Count > 0 || _renames.Count > 0;

    public override ValueTask<IReadOnlyList<PipeColumnInfo>> InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default)
    {
        if (_projected is null && _dropped.Count == 0 && _renames.Count == 0) return new(columns);
        NamedColumns.RequireAll("--drop", _dropped, columns);

        var byName = new StepColumns(columns);
        var newNames = new Dictionary<int, string>();
        foreach (var rename in _renames)
        {
            var parts = rename.Split(':', 2, StringSplitOptions.TrimEntries);
            if (parts.Length != 2 || parts[0].Length == 0 || parts[1].Length == 0)
                throw new InvalidOperationException($"Invalid rename format: '{rename}'. Expected 'OldName:NewName'.");

            if (byName.TryFind("--rename", parts[0], out var renamed))
                newNames[renamed] = parts[1];
            // Beside --project, the projection says which columns there are.
            else if (_projected is null)
                throw new InvalidOperationException($"Rename source column '{parts[0]}' not found in source schema.");
        }

        // --drop wins over --project.
        var ranks = _projected is null
            ? Enumerable.Range(0, columns.Count).Where(rank => !_dropped.Contains(columns[rank].Name))
            : _projected.Where(name => !_dropped.Contains(name)).Select(name => byName.TryFind("--project", name, out var rank) ? rank
                : throw new InvalidOperationException($"Projected column '{name}' not found in source schema."));
        _output = [.. ranks.Select(rank => (rank, newNames.GetValueOrDefault(rank) ?? columns[rank].Name))];

        if (_projected is null
            && _output.GroupBy(column => column.Name, StringComparer.OrdinalIgnoreCase).FirstOrDefault(group => group.Count() > 1) is { Key: var twice })
        {
            throw new InvalidOperationException($"Output schema contains duplicate column name: '{twice}'. Rename or drop the conflicting column.");
        }

        return new([.. _output.Select(column => columns[column.Source].Renamed(column.Name))]);
    }

    protected override ValueTask<RecordBatch?> TransformBatchSafeAsync(RecordBatch batch, CancellationToken ct = default)
    {
        if (_output is null) return new(batch);

        var fields = _output.Select(column =>
        {
            var field = batch.Schema.GetFieldByIndex(column.Source);
            return new Field(column.Name, field.DataType, field.IsNullable, field.Metadata);
        });
        // Retained, so that the segment runner can dispose the input under the columns handed on.
        var arrays = System.Array.ConvertAll(_output, column => ArrowOwnership.RetainArray(batch.Column(column.Source)));
        return new(new RecordBatch(new Schema(fields, batch.Schema.Metadata), arrays, batch.Length));
    }
}
