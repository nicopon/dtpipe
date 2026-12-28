using DtPipe.Core.Models;

namespace DtPipe.Transformers.Abstract;

/// <summary>
/// The columns a step is told to hide or to vouch for. One its input lacks (a typing mistake, a column the source renamed) stops the
/// run before its first row: passed over, the value the step was there for leaves in clear, with exit code 0.
/// </summary>
internal static class NamedColumns
{
    /// <summary>Refuses each of <paramref name="names"/> no column carries, case ignored, by its name and the flag of the step.</summary>
    public static void RequireAll(string flag, IEnumerable<string> names, IReadOnlyList<PipeColumnInfo> columns)
    {
        var missing = names.Where(name => !columns.Any(c => c.Name.Equals(name, StringComparison.OrdinalIgnoreCase))).ToList();
        if (missing.Count == 0) return;

        throw new InvalidOperationException(
            $"{flag} names a column its input does not have: {string.Join(", ", missing.Select(m => $"'{m}'"))}. It has: {string.Join(", ", columns.Select(c => c.Name))}.");
    }
}
