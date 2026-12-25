using System.Text.RegularExpressions;
using DtPipe.Core.Helpers;

namespace DtPipe.Core.Expressions;

public interface IStringContentResolver
{
    Task<string?> ResolveAsync(string? value, CancellationToken ct = default);
}

/// <summary>
/// Resolves string values through a sequential pipeline:
/// 1. @file → load file content
/// 2. ${{ENV_VAR}} → substitute environment variables
/// A token it cannot resolve is refused by its name, ${{keyring://...}} included (no SecretsManager in Core):
/// left as written, it would name a file or a table. A whole value keyring://... is no token and passes through.
/// </summary>
public sealed class DefaultStringContentResolver : IStringContentResolver
{
    public static readonly DefaultStringContentResolver Instance = new();

    private static readonly Regex InterpolationPattern =
        new(@"\$\{\{([^}]+)\}\}", RegexOptions.Compiled);

    public async Task<string?> ResolveAsync(string? value, CancellationToken ct = default)
    {
        if (string.IsNullOrWhiteSpace(value)) return value;
        var s = value.TrimStart();

        if (s.StartsWith('@'))
            s = await AuthoredText.ReadAsync(s[1..], ct);

        return InterpolationPattern.Replace(s, m =>
        {
            var expr = m.Groups[1].Value.Trim();
            return Environment.GetEnvironmentVariable(expr) ?? throw new InvalidOperationException(
                $"{m.Value} names no environment variable that is set, and nothing else is resolved here.");
        });
    }
}
