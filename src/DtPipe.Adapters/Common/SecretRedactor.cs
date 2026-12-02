using System;
using System.Collections.Generic;
using System.Linq;
using DtPipe.Core.Security;

namespace DtPipe.Adapters.Common;

/// <summary>
/// The redaction of what an object store's SDK says: <see cref="ConnectionStringSanitizer.Sanitize"/> for the
/// shapes it knows, then every literal secret the connection holds, masked wherever it appears.
/// </summary>
internal static class SecretRedactor
{
    public static Func<string?, string> For(IEnumerable<string?> secrets)
    {
        // Longest first, so a value that contains another is masked as a whole.
        var ordered = secrets
            .Where(v => !string.IsNullOrWhiteSpace(v))
            .Select(v => v!)
            .Distinct(StringComparer.Ordinal)
            .OrderByDescending(v => v.Length)
            .ToArray();

        return text =>
        {
            if (string.IsNullOrEmpty(text)) return string.Empty;
            var sanitized = ConnectionStringSanitizer.Sanitize(text);
            foreach (var value in ordered)
            {
                sanitized = sanitized.Replace(value, "***", StringComparison.Ordinal);
            }
            return sanitized;
        };
    }
}
