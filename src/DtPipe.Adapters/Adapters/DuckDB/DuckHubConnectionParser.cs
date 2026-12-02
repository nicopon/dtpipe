namespace DtPipe.Adapters.DuckDB;

/// <summary>
/// Turns the selector's variant and details into the connection string a DuckDB reader or writer
/// opens, and refuses every variant.
/// <para>
/// The refusal is the point of the class. A "duck+{variant}:" selector means ATTACH, which gives a
/// catalog but neither COPY, bulk load nor upsert, so no database is routed that way. Without the
/// refusal the variant would be dropped and "duck+mysql:Host=…" read as a DuckDB connection string.
/// </para>
/// </summary>
public static class DuckHubConnectionParser
{
    /// <summary>
    /// Object-storage schemes that users reasonably expect to work as a hub. They never can:
    /// ATTACH integrates a relational catalog, while object storage is a transport for files.
    /// Listed only so the error can name the route that does work.
    /// </summary>
    private static readonly HashSet<string> NativeObjectSchemes = new(StringComparer.OrdinalIgnoreCase)
    {
        "s3", "s3a", "azure", "az",
    };

    private static readonly HashSet<string> EngineObjectSchemes = new(StringComparer.OrdinalIgnoreCase)
    {
        "gs", "gcs", "http", "https",
    };

    /// <summary>
    /// The ADO connection string for a DuckDB target, or a refusal when the selector carried a variant.
    /// <para>
    /// Takes the variant and the connection details separately: <c>ComponentSelector</c> has already
    /// split "duck+mysql:Host=…" into variant "mysql" and details "Host=…". This method never
    /// re-parses the "duck+" prefix: that is prefix knowledge an adapter does not carry.
    /// </para>
    /// </summary>
    /// <param name="variant">The selector variant ("mysql"), or null/empty when the selector has none.</param>
    /// <param name="connectionDetails">The selector-stripped connection string.</param>
    /// <exception cref="InvalidOperationException">The selector carried a variant.</exception>
    public static string Resolve(string? variant, string connectionDetails)
    {
        if (string.IsNullOrWhiteSpace(variant))
            return DuckDbConnectionHelper.GetConnectionString(connectionDetails);

        throw new InvalidOperationException(BuildUnsupportedProviderMessage(variant.Trim().ToLowerInvariant()));
    }

    private static string BuildUnsupportedProviderMessage(string provider)
    {
        var notATarget =
            $"'duck+{provider}:' is not a hub target. The hub prefix means ATTACH, which integrates a " +
            "relational catalog; object storage holds files, not catalogs. ";

        if (NativeObjectSchemes.Contains(provider))
        {
            return notATarget +
                   $"Give the location itself as input or output: -i {provider}://bucket/key.parquet, with the " +
                   "options of its provider.";
        }

        if (EngineObjectSchemes.Contains(provider))
        {
            return notATarget +
                   "Read or write those locations through the DuckDB engine instead: " +
                   "-i duck:memory --duck-init \"INSTALL httpfs; LOAD httpfs\" " +
                   $"--query \"SELECT * FROM read_parquet('{provider}://bucket/key.parquet')\", or COPY ... TO the " +
                   "same URI via --post-exec.";
        }

        // Deliberately names no provider prefix. Mapping "duck+postgres:" to "pg:" would mean this
        // DuckDB component carrying a list of every other provider's name — a copy of the component
        // catalog that nothing verifies and that rots the day a provider is added or renamed.
        // "dtpipe providers" is the live list; pointing at it cannot go stale.
        return $"'duck+{provider}:' is not a supported connection. The hub prefix means ATTACH, and no database is " +
               "routed that way: ATTACH exposes a catalog but not COPY, bulk load or upsert, so a native provider " +
               "is always the better route. If it is a database, use its own prefix instead — run " +
               "\"dtpipe providers\" for the list. Other DuckDB extensions are reachable with --duck-init " +
               "(INSTALL/LOAD) plus --query.";
    }
}
