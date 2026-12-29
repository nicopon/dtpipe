using System;
using System.Collections.Generic;
using System.Linq;
using DtPipe.Core.Security;

namespace DtPipe.Adapters.Common;

/// <summary>
/// The redaction of what an object store's SDK says: every literal secret the connection holds, masked wherever
/// it appears, as it is or as a URL and a form spell it, then <see cref="ConnectionStringSanitizer.Sanitize"/> for
/// the shapes it knows. In that order, so a pattern never leaves part of a secret its literal no longer matches.
/// </summary>
internal static class SecretRedactor
{
    public static Func<string?, string> For(IEnumerable<string?> secrets)
    {
        // Longest first, so a value that contains another is masked as a whole.
        var ordered = secrets
            .Where(v => !string.IsNullOrWhiteSpace(v))
            .SelectMany(v => new[] { v!, Uri.EscapeDataString(v!) })
            .Distinct(StringComparer.Ordinal)
            .OrderByDescending(v => v.Length)
            .ToArray();

        return text =>
        {
            if (string.IsNullOrEmpty(text)) return string.Empty;
            foreach (var value in ordered)
            {
                text = text.Replace(value, "***", StringComparison.Ordinal);
            }
            return ConnectionStringSanitizer.Sanitize(text);
        };
    }
}
