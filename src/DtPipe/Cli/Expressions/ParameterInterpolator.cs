using DtPipe.Core.Expressions;
using DtPipe.Jobs;

namespace DtPipe.Cli.Expressions;

/// <summary>
/// The parameters of the job file being read, ambient like <see cref="LaunchValues"/>: the loader arms the union of its branches'
/// declarations while it deserializes them. <see cref="ParameterValues.Read"/> has already held each token to a parameter its own
/// branch declares, and <see cref="ParameterValues.Union"/> made one declaration of each name, so the union resolves every token as
/// its own branch would. Beside the union it arms the value each parameter takes in the run, which a cursor's state file is held
/// to. Outside a job file (a command line) nothing is armed, no parameter resolves and the run takes no values.
/// </summary>
internal static class ParameterScope
{
    private static readonly IReadOnlyDictionary<string, string> NoValues = new Dictionary<string, string>();

    private static readonly AsyncLocal<(IReadOnlyDictionary<string, ParameterDeclaration> Declared, IReadOnlyDictionary<string, string> Values)?> Armed = new();

    internal static IReadOnlyDictionary<string, ParameterDeclaration>? Current => Armed.Value?.Declared;

    /// <summary>The value each parameter of the job takes in this run, given or its default; none outside a job file.</summary>
    internal static IReadOnlyDictionary<string, string> Values => Armed.Value?.Values ?? NoValues;

    internal static IDisposable Arm(IReadOnlyDictionary<string, ParameterDeclaration> declared, IReadOnlyDictionary<string, string> values)
    {
        var previous = Armed.Value;
        Armed.Value = (declared, values);
        return new Restorer(previous);
    }

    private sealed class Restorer((IReadOnlyDictionary<string, ParameterDeclaration>, IReadOnlyDictionary<string, string>)? previous) : IDisposable
    {
        private bool _disposed;

        public void Dispose()
        {
            if (_disposed) return;
            _disposed = true;
            Armed.Value = previous;
        }
    }
}

/// <summary>
/// Resolves a <c>${{param://name}}</c> against the declarations of its job (<see cref="ParameterScope"/>): the value given for the
/// run (<see cref="ParameterOverride"/>), else the declared default, judged by <see cref="ParameterValues.Resolve"/>. It fails
/// closed: a name the job does not declare, and a value that is missing or that its type refuses, throw an error naming the
/// parameter. It never answers <c>null</c>, which would leave the token to a later resolver and be written as text.
/// </summary>
public sealed class ParameterInterpolator : IStringInterpolator
{
    public Task<string?> TryResolveAsync(string expression, CancellationToken ct) =>
        Task.FromResult(expression.StartsWith(ParameterValues.Scheme, StringComparison.OrdinalIgnoreCase) ? Resolve(expression) : null);

    private static string Resolve(string expression)
    {
        var name = expression[ParameterValues.Scheme.Length..].Trim();
        var cited = "${{" + ParameterValues.Scheme + name + "}}";
        if (!VariableTokens.IsName(name))
            throw new InvalidOperationException($"'{expression}' is not a parameter: write {{{{{ParameterValues.Scheme}name}}}}.");
        if (ParameterScope.Current is not { } declared)
            throw new InvalidOperationException(
                $"{cited} stands where no branch declares parameters: a command line declares none, write the branch in a job file (--job) under parameters:.");
        if (!declared.TryGetValue(name, out var declaration))
            throw new InvalidOperationException($"{cited} names no parameter the job declares: a branch declares its parameters under parameters:.");
        var (value, refusal) = ParameterValues.Resolve(declaration, ParameterOverride.Get(name));
        return value ?? throw new InvalidOperationException($"{cited} cannot be resolved: {Explained(name, refusal!)}");
    }

    /// <summary>A refusal of a parameter's value, with the way to give one when none was.</summary>
    private static string Explained(string name, string refusal) =>
        ParameterOverride.Get(name) is null ? $"{refusal} Give it with --params {name}=VALUE, or {ParameterValues.Variable}." : refusal;
}
