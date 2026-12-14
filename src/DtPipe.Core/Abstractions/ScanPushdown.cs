namespace DtPipe.Core.Abstractions;

/// <summary>
/// The source query handed to a SQL dialect to bound. <see cref="QuotedTable"/> is present when the
/// engine built the query from a table, so the dialect can bound a plain read of that table.
/// </summary>
public sealed record SourceQuerySpec(string Query, string? QuotedTable = null);

/// <summary>
/// The bounds the engine hands a source reader for one scan. The engine applies them again to what the
/// reader yields, so a reader that ignores them costs speed, never rows.
/// </summary>
public sealed record ScanPushdown(int? Limit = null)
{
    /// <summary>No bound: the scan reads the whole source.</summary>
    public static ScanPushdown None { get; } = new();
}

/// <summary>
/// The statement a SQL reader runs: the query as written and, when a dialect bounded the scan, the bounded
/// form to try first. A source that refuses <see cref="Bounded"/> is read with <see cref="Query"/> on the
/// same connection, so a refusal costs one more statement, never a second login.
/// </summary>
public sealed record SourceStatement(string Query, string? Bounded = null);
