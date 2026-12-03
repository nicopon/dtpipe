using DtPipe.Core.Expressions;
using DtPipe.Jobs;

namespace DtPipe.Cli.Expressions;

/// <summary>
/// The parameters of the branch whose scalar is being resolved, ambient like <see cref="LaunchValues"/>: the loader arms the
/// declarations of a branch while it resolves that branch's scalars, so a token is only ever judged against the declaration of its
/// own branch. Outside a job file's branch (a command line) nothing is armed and no parameter resolves.
/// </summary>
internal static class ParameterScope
{
    internal sealed record Branch(string Alias, IReadOnlyList<ParameterDeclaration> Declarations);

    private static readonly AsyncLocal<Branch?> Armed = new();

    internal static Branch? Current => Armed.Value;

    internal static IDisposable Arm(Branch? branch)
    {
        var previous = Armed.Value;
        Armed.Value = branch;
        return new Restorer(previous);
    }

    private sealed class Restorer(Branch? previous) : IDisposable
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
/// Resolves a <c>${{param://name}}</c> against the declaration of its own branch (<see cref="ParameterScope"/>): the value given
/// for the run (<see cref="ParameterOverride"/>), else the declared default, judged by <see cref="ParameterValues.Resolve"/>. It
/// fails closed: a name no declaration of the branch carries, and a value that is missing or that its type refuses, throw an error
/// naming the parameter. It never answers <c>null</c>, which would leave the token to a later resolver and be written as text.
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
        if (ParameterScope.Current is not { } branch)
            throw new InvalidOperationException(
                $"{cited} stands where no branch declares parameters: a command line declares none, write the branch in a job file (--job) under parameters:.");
        if (branch.Declarations.FirstOrDefault(d => d.Name == name) is not { } declaration)
            throw new InvalidOperationException($"'{branch.Alias}' cites {cited} and declares no parameter '{name}'.");
        var (value, refusal) = ParameterValues.Resolve(declaration, ParameterOverride.Get(name));
        return value ?? throw new InvalidOperationException($"'{branch.Alias}' cannot resolve {cited}: {Explained(name, refusal!)}");
    }

    /// <summary>A refusal of a parameter's value, with the way to give one when none was.</summary>
    internal static string Explained(string name, string refusal) =>
        ParameterOverride.Get(name) is null ? $"{refusal} Give it with --params {name}=VALUE, or DTPIPE_PARAMETERS." : refusal;
}
