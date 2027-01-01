using DtPipe.Core.Expressions;
using DtPipe.Engine;

namespace DtPipe.Cli.Expressions;

/// <summary>
/// The values a launcher gives the variables of the one action it runs (<see cref="RunScoped{T}"/>). Nothing is
/// written to the process environment, so a concurrent request cannot read a value it was not given.
/// </summary>
public static class LaunchValues
{
    private static readonly RunScoped<IReadOnlyDictionary<string, string>> Armed = new();

    /// <summary>Gives <paramref name="values"/> to every variable resolved inside the returned scope.</summary>
    public static IDisposable Arm(IReadOnlyDictionary<string, string> values) => Armed.Arm(values);

    internal static string? Get(string name) => Armed.Value is { } values && values.TryGetValue(name, out var value) ? value : null;
}

/// <summary>
/// Resolves a <c>${{NAME}}</c> to the value its launcher armed, and to nothing otherwise. Registered ahead of
/// <see cref="EnvVarInterpolator"/>: the value a person chose wins over the environment, as a run's own would.
/// </summary>
public sealed class LaunchValueInterpolator : IStringInterpolator
{
    public Task<string?> TryResolveAsync(string expression, CancellationToken ct) => Task.FromResult(LaunchValues.Get(expression));
}
