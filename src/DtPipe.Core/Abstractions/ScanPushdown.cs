namespace DtPipe.Core.Abstractions;

/// <summary>
/// Describes the source query handed to a SQL dialect for pushdown rewriting.
/// When <see cref="QuotedTable"/> is present, the query was built from a table reference
/// and the dialect can emit a direct query without wrapping a subquery.
/// </summary>
public sealed record SourceQuerySpec(string Query, string? QuotedTable = null);

/// <summary>
/// Scan-level bounds that the engine asks a source reader to push down.
/// </summary>
public sealed record ScanPushdown(int? Limit = null);
