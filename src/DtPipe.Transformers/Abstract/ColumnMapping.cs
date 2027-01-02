namespace DtPipe.Transformers.Abstract;

/// <summary>An entry of a step that writes columns: the column, a separator, then what the step writes in it.</summary>
internal static class ColumnMapping
{
    /// <summary>The column of <paramref name="entry"/> and what follows the first of <paramref name="separators"/>.</summary>
    /// <param name="step">The step, to open the message of a refusal.</param>
    /// <param name="expected">The form of an entry, as the refusal gives it.</param>
    /// <exception cref="InvalidOperationException">
    /// The entry lacks the separator or the column: dropped, the column it meant would go out as it came, with exit code 0.
    /// </exception>
    public static (string Column, string Written) Of(string step, string entry, string expected, params ReadOnlySpan<char> separators)
    {
        var at = entry.AsSpan().IndexOfAny(separators);
        return at >= 0 && !string.IsNullOrWhiteSpace(entry[..at])
            ? (entry[..at], entry[(at + 1)..])
            : throw new InvalidOperationException($"Invalid {step} format: '{entry}'. Expected {expected}.");
    }
}
