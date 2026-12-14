namespace DtPipe.Core.Abstractions;

/// <summary>
/// The source query handed to a SQL dialect to bound. <see cref="QuotedTable"/> is present when the
/// engine built the query from a table, so the dialect can bound a plain read of that table.
/// </summary>
public sealed record SourceQuerySpec(string Query, string? QuotedTable = null);

/// <summary>
/// Scan-level bounds that the engine asks a source reader to push down.
/// </summary>
public sealed record ScanPushdown(int? Limit = null);
