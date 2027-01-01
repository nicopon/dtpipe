using DtPipe.Core.Abstractions;

namespace DtPipe.Cli.Infrastructure;

/// <summary>Which provider a connection string is for. Every site of the CLI that routes one asks here, so all answer alike.</summary>
internal static class ComponentRouting
{
    /// <summary>
    /// The factory <paramref name="raw"/> names by its selector (<see cref="ComponentSelector"/>), with what the selector leaves:
    /// the connection, and the variant it qualified. Without a selector, the first factory that says it handles the whole string,
    /// or none.
    /// </summary>
    public static (T? Factory, string Connection, string? Variant) Route<T>(string raw, IEnumerable<T> factories)
        where T : class, IDataFactory
    {
        raw = raw.Trim();
        foreach (var factory in factories)
        {
            var selection = ComponentSelector.Select(raw, factory.ComponentName);
            if (selection.Matched) return (factory, selection.Cleaned, selection.Variant);
        }
        return (factories.FirstOrDefault(f => f.CanHandle(raw)), raw, null);
    }
}
