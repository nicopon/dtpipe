using DtPipe.Core.Abstractions;
using DtPipe.Core.Abstractions.Dag;
using DtPipe.Core.Models;
using DtPipe.Core.Pipelines.Dag;
using DtPipe.Core.Expressions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace DtPipe.Processors.DuckDB;

/// <summary>
/// Factory for <see cref="Sql.SqlStreamTransformer"/> backed by DuckDB.
/// Activated when branch arguments contain <c>--sql &lt;query&gt;</c>.
/// The <c>--from</c> source is streamed lazily via a DuckDB table function;
/// <c>--ref</c> sources are fully materialised into in-memory DuckDB tables before query execution.
/// </summary>
public class DuckDBSqlTransformerFactory : IStreamTransformerFactory
{
    public string ComponentName => "sql";
    public string Category => "Stream Processors";

    public int MinStreams => 1;
    public int MaxStreams => 1;
    public int MinLookups => 0;
    public int MaxLookups => -1;

    /// <summary>Its references are drained before DuckDB prepares the query, which gives the branch its schema.</summary>
    public bool SchemaFollowsRows => true;

    public string Description => "Run a DuckDB SQL query over the branches this branch reads (join, aggregate, filter).";

    public string UsageNotes =>
        """
        The query runs in DuckDB, never in the SQL dialect of a source or target database.
        Each alias named by 'from' and 'ref' is a table of that name in the query.
        Example:
          main:
            from: orders
            ref: [ customers ]
            provider-options:
              sql:
                query: SELECT c.name, sum(o.amount) AS total FROM orders o JOIN customers c ON o.customer_id = c.id GROUP BY c.name
                duck-init: <optional DuckDB statement run before the query>
            output: "<adapter>:<target>"
        Column types are those DuckDB gives the result. An untyped NULL literal takes an integer type,
        which a text column of the target refuses: write CAST(NULL AS VARCHAR), or the type the target
        holds. 'dry-run' lists each column whose type differs from the target's.
        """;

    public IReadOnlyList<(string Flag, bool IsBoolean)> CliTriggerFlags => [("--sql", false)];

    public bool IsApplicable(string[] branchArgs)
        => BranchArgParser.ExtractValue(branchArgs, "--sql") != null;

    public Dictionary<string, object?>? ExportToProviderOptions(string[] branchArgs)
    {
        if (BranchArgParser.ExtractValue(branchArgs, "--sql") is not { } query) return null;

        var options = new Dictionary<string, object?> { ["query"] = query };
        var initSql = BranchArgParser.ExtractValue(branchArgs, "--duck-init");
        if (!string.IsNullOrEmpty(initSql)) options["duck-init"] = initSql;
        return options;
    }

    public IStreamTransformer CreateFromJob(JobDefinition job, BranchChannelContext ctx, IServiceProvider serviceProvider)
    {
        var sqlOpts = job.ProviderOptions?.GetValueOrDefault(ComponentName);
        var query = sqlOpts?.GetValueOrDefault("query") as string;
        if (string.IsNullOrEmpty(query))
            throw new ArgumentException("provider-options.sql.query is required for the SQL stream processor.");

        // Only one source streams into a SQL branch; the others are materialized through 'ref'.
        var sources = (job.From ?? "").Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
        if (sources.Length > 1)
            throw new ArgumentException(
                $"A SQL query takes a single streaming source, but 'from' names several ('{job.From}'). Keep one there and give " +
                $"the others to 'ref': --from {sources[0]} --ref {string.Join(",", sources[1..])} on the command line, " +
                $"'from: {sources[0]}' and 'ref: [{string.Join(", ", sources[1..])}]' in a job file.");

        var mainAlias = sources.FirstOrDefault() ?? "";
        var mainChannelAlias = ctx.AliasMap.GetValueOrDefault(mainAlias, mainAlias);
        var refChannelAliases = job.Ref
            .Select(a => ctx.AliasMap.GetValueOrDefault(a, a))
            .ToArray();

        var registry = serviceProvider.GetRequiredService<IMemoryChannelRegistry>();
        var loggerFactory = serviceProvider.GetRequiredService<ILoggerFactory>();
        var resolver = serviceProvider.GetService<IStringContentResolver>();

        var processor = new DuckDBSqlProcessor(
            registry: registry,
            query: query,
            mainAlias: mainAlias,
            mainChannelAlias: mainChannelAlias,
            refAliases: job.Ref,
            refChannelAliases: refChannelAliases,
            logger: loggerFactory.CreateLogger<DuckDBSqlProcessor>(),
            initSql: sqlOpts?.GetValueOrDefault("duck-init") as string,
            resolver: resolver,
            edgesOnly: ctx.EdgesOnly);

        return new Sql.SqlStreamTransformer(processor);
    }
}
