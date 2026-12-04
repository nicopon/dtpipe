using DtPipe.Cli.Expressions;
using DtPipe.Adapters.Shared.Cursor;
using DtPipe.Core.Cursor;
using DtPipe.Core.Expressions;
using DtPipe.Jobs;

namespace DtPipe.Cli.Incremental;

public sealed class CursorInterpolator : IStringInterpolator
{
    public Task<string?> TryResolveAsync(string expression, CancellationToken ct)
    {
        if (expression.StartsWith("cursor://", StringComparison.OrdinalIgnoreCase))
        {
            return Task.FromResult<string?>(ResolveCursorExpression(expression["cursor://".Length..]));
        }

        return Task.FromResult<string?>(null);
    }

    private string ResolveCursorExpression(string expressionBody)
    {
        // 1. A value given for the run
        if (CursorOverride.Value is { } given)
            return Read(given, $"given by {CursorOverride.Origin}");

        // 2. Parse path|default
        string path = expressionBody;
        string? defaultValue = null;

        var pipeIndex = expressionBody.IndexOf('|');
        if (pipeIndex >= 0)
        {
            path = expressionBody[..pipeIndex];
            defaultValue = expressionBody[(pipeIndex + 1)..];
        }

        if (string.IsNullOrWhiteSpace(path))
            return Read(defaultValue ?? "", "the token's default");
        if (EdgesOnlyScope.IsArmed)
            throw new InvalidOperationException(EdgesOnlyScope.FileRefusal);

        // 3. Read state file, kept with the values of the job's parameters: a value kept under other values is not this run's
        // start, and would skip what those values select.
        var cursorValue = CursorStateStore.Read(path);
        if (cursorValue != null && !string.IsNullOrEmpty(cursorValue.Value))
        {
            var kept = CursorStateStore.ReadParameters(path);
            if (!ParameterSets.Same(kept, ParameterScope.Values))
                throw new InvalidOperationException(
                    $"The cursor of '{path}' was kept with {ParameterSets.Show(kept)}, and this run takes {ParameterSets.Show(ParameterScope.Values)}: "
                    + "give --cursor-from VALUE to start from a value, or delete the file to start from the default.");
            return Read(cursorValue.Value, $"kept in {path}");
        }

        // 4. Return default if file not found
        return Read(defaultValue ?? "", $"the token's default: {path} keeps none");
    }

    /// <summary><paramref name="value"/>, noted with where it came from for the run's output (<see cref="RunInputs"/>).</summary>
    private static string Read(string value, string origin)
    {
        RunInputs.Note($"Cursor read: {(value.Length == 0 ? "(empty)" : value)} ({origin})");
        return value;
    }
}
