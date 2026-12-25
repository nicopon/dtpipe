using System.Text.Json;
using DtPipe.Core.Helpers;
using DtPipe.Jobs;

namespace DtPipe.Cli.Expressions;

/// <summary>
/// The values a run gives the parameters its branches declare, ahead of their defaults. Two sources, one answer:
/// <c>--params</c>, armed for the run it is given to and flowing with it like <see cref="LaunchValues"/>, and
/// <see cref="ParameterValues.Variable"/>, a JSON object of name to value that a pipeline node gives the <c>dtpipe</c> it starts,
/// read once for the process. The flag wins, name by name. Nothing writes the process environment: a value written there would
/// reach every branch, every run beside it and every child process.
/// </summary>
public static class ParameterOverride
{
    private static readonly (IReadOnlyDictionary<string, string> Values, string? Fault) FromProcess = ReadProcess();

    private static readonly AsyncLocal<IReadOnlyDictionary<string, string>?> Armed = new();

    /// <summary>Gives <paramref name="values"/> to every parameter resolved inside the returned scope; null gives none.</summary>
    public static IDisposable Arm(IReadOnlyDictionary<string, string>? values)
    {
        var previous = Armed.Value;
        Armed.Value = values;
        return new Restorer(previous);
    }

    /// <summary>
    /// The values of a <c>--params</c> flag: <c>name=value</c> pairs separated by commas, or <c>@file</c> holding the pairs one
    /// per line or separated by commas. <c>null</c> for a flag not given. A pair without <c>=</c>, a name that is not a variable
    /// name or one given twice is refused by its name.
    /// </summary>
    public static IReadOnlyDictionary<string, string>? Parse(string? flag)
    {
        if (flag is null) return null;
        var text = flag.StartsWith('@')
            ? File.Exists(flag[1..]) ? AuthoredText.Read(flag[1..]) : throw new InvalidOperationException($"--params names the file '{flag[1..]}', which does not exist.")
            : flag;
        var values = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var pair in text.Split([',', '\n', '\r'], StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            var equals = pair.IndexOf('=');
            var name = equals < 0 ? pair : pair[..equals].Trim();
            if (equals < 0 || !VariableTokens.IsName(name))
                throw new InvalidOperationException($"--params takes name=value pairs, with a name of letters, digits and underscores: '{pair}' is not one.");
            if (!values.TryAdd(name, pair[(equals + 1)..].Trim()))
                throw new InvalidOperationException($"--params gives '{name}' twice.");
        }
        return values;
    }

    /// <summary>The value given for <paramref name="name"/>, or <c>null</c> when none is.</summary>
    internal static string? Get(string name)
    {
        if (Armed.Value is { } armed && armed.TryGetValue(name, out var value)) return value;
        if (FromProcess.Fault is { } fault) throw new InvalidOperationException(fault);
        return FromProcess.Values.GetValueOrDefault(name);
    }

    /// <summary>The value given for each name, from both sources, the flag's over the variable's: what <see cref="Get"/> answers name by name.</summary>
    internal static IReadOnlyDictionary<string, string> Values
    {
        get
        {
            if (FromProcess.Fault is { } fault) throw new InvalidOperationException(fault);
            var values = new Dictionary<string, string>(FromProcess.Values, StringComparer.Ordinal);
            foreach (var (name, value) in Armed.Value ?? new Dictionary<string, string>()) values[name] = value;
            return values;
        }
    }

    private static (IReadOnlyDictionary<string, string>, string?) ReadProcess()
    {
        var none = new Dictionary<string, string>(StringComparer.Ordinal);
        var raw = Environment.GetEnvironmentVariable(ParameterValues.Variable);
        if (string.IsNullOrWhiteSpace(raw)) return (none, null);
        try
        {
            var values = JsonSerializer.Deserialize<Dictionary<string, string>>(raw);
            return values is null ? (none, $"{ParameterValues.Variable} is not a JSON object of name to value.") : (values, null);
        }
        catch (JsonException)
        {
            return (none, $"{ParameterValues.Variable} is not a JSON object of name to value, every value a string.");
        }
    }

    private sealed class Restorer(IReadOnlyDictionary<string, string>? previous) : IDisposable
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
