using System.Text.Json;
using DtPipe.Jobs;

namespace DtPipe.PipelineNode.Hosting;

/// <summary>
/// How the values of a run's parameters reach a fragment's child: the coordinator names them in the launch, the node judges each
/// against the declarations of the bricks it composed the job from, and the child receives them as <see cref="ParameterValues.Variable"/>
/// in an environment of its own, which <c>dtpipe</c> reads once at start. The node's process never holds them, and a runner's child
/// is given none.
/// </summary>
internal static class FragmentParameters
{
    /// <summary>
    /// Why <paramref name="values"/> are not values of the parameters the branches of <paramref name="composedYaml"/> declare, or
    /// <c>null</c> when each is, by the rule a launch is judged by at the coordinator (<see cref="ParameterValues.ResolveAll"/>).
    /// The declarations are the node's own, read from the job it composed, never taken from the launch.
    /// </summary>
    public static string? Refusal(string composedYaml, IReadOnlyDictionary<string, string> values)
    {
        var (union, refusal) = ParameterValues.Of(JobYaml.Branches(JobYaml.Parse(composedYaml)));
        return refusal ?? ParameterValues.ResolveAll(union, values, "this fragment").Refusal;
    }

    /// <summary>
    /// Why <paramref name="values"/> are not values of the parameters one brick <paramref name="declarations"/> declares, or
    /// <c>null</c> when each is (and an empty set always is): by the same rule, <see cref="ParameterValues.ResolveAll"/>, which also
    /// refuses a parameter the brick declares without a default. The declarations are the node's own, never taken from the call.
    /// </summary>
    public static string? Refusal(string brick, IReadOnlyList<ParameterDeclaration> declarations, IReadOnlyDictionary<string, string>? values)
    {
        if (values is not { Count: > 0 }) return null;
        var union = declarations.ToDictionary(d => d.Name, StringComparer.Ordinal);
        return ParameterValues.ResolveAll(union, values, $"the brick '{brick}'").Refusal;
    }

    /// <summary>The text of <see cref="ParameterValues.Variable"/>: a JSON object of name to value.</summary>
    public static string Text(IReadOnlyDictionary<string, string> values) => JsonSerializer.Serialize(values);
}
