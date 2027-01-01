namespace DtPipe.Processors;

/// <summary>
/// Shared helpers for extracting flag values from branch argument arrays.
/// </summary>
public static class BranchArgParser
{
    /// <summary>
    /// Returns the last value following <paramref name="flag"/>, or <see langword="null"/> if the
    /// flag is absent or every occurrence's next token looks like another flag. This is no
    /// duplicate policy: the CLI lexer refuses a branch flag given twice in a branch, and any other
    /// flag given twice in one stage.
    /// </summary>
    public static string? ExtractValue(string[] args, string flag)
    {
        for (int i = args.Length - 2; i >= 0; i--)
        {
            if (!args[i].Equals(flag, StringComparison.OrdinalIgnoreCase)) continue;
            var val = args[i + 1];
            if (val.StartsWith('-') && val.Length > 1 && !char.IsDigit(val[1])) continue;
            return val;
        }
        return null;
    }
}
