using System.Text.Json;
using DtPipe.Jobs;

namespace DtPipe.PipelineNode.Hosting;

/// <summary>
/// How the values of a run's parameters reach a fragment's child: the coordinator names them in the launch, the node judges each
/// against the declarations of the bricks it composed the job from, and the child receives them as one variable of its own
/// environment, which <c>dtpipe</c> reads once at start. The node's process never holds them, and a runner's child is given none.
/// </summary>
internal static class FragmentParameters
{
    /// <summary>The variable the child's <c>${{param://name}}</c> reads when no <c>--params</c> flag gives the name; <c>ParameterOverride.Variable</c> names the same.</summary>
    public const string Variable = "DTPIPE_PARAMETERS";

    /// <summary>
    /// Why <paramref name="values"/> are not values of the parameters the branches of <paramref name="composedYaml"/> declare, or
    /// <c>null</c> when each is: a name no branch declares, or a value its type refuses. The declarations are the node's own, read from
    /// the job it composed, never taken from the launch.
    /// </summary>
    public static string? Refusal(string composedYaml, IReadOnlyDictionary<string, string> values)
    {
        var declared = new List<(string Owner, IReadOnlyList<ParameterDeclaration> Declarations)>();
        foreach (var (alias, branch) in JobYaml.Branches(JobYaml.Parse(composedYaml)))
        {
            var (declarations, refusal) = ParameterValues.Read(alias, branch);
            if (refusal is not null) return refusal;
            declared.Add((alias, declarations));
        }
        var (union, conflict) = ParameterValues.Union(declared);
        if (conflict is not null) return conflict;
        foreach (var (name, value) in values.OrderBy(v => v.Key, StringComparer.Ordinal))
        {
            if (!union.TryGetValue(name, out var declaration))
                return $"'{name}' is no parameter the bricks of this fragment declare" + (union.Count == 0 ? "." : $" (they declare {string.Join(", ", union.Keys.Order(StringComparer.Ordinal))}).");
            if (ParameterValues.Refusal(declaration, value) is { } refusal) return refusal;
        }
        return null;
    }

    /// <summary>The text of <see cref="Variable"/>: a JSON object of name to value.</summary>
    public static string Text(IReadOnlyDictionary<string, string> values) => JsonSerializer.Serialize(values);
}
