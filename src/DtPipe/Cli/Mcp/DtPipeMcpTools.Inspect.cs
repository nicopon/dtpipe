using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.DependencyInjection;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using DtPipe.Core.Pipelines.Dag;
using DtPipe.Configuration;
using DtPipe.Cli;
using DtPipe.Cli.Pipeline;
using DtPipe.Cli.Infrastructure;
using DtPipe.Cli.Security;
using ModelContextProtocol.Server;
namespace DtPipe.Cli.Mcp;

public partial class DtPipeMcpTools
{

    [McpServerTool(Name = "inspect")]
    [System.ComponentModel.Description("Inspect the schema of a data source. For database sources (e.g. 'sqlite:file.db', 'pg:Host=...'), if no query/table is passed, it automatically discovers and lists available tables and views in the database.")]
    public async Task<string> Inspect(
        [System.ComponentModel.Description("Connection string or file path with provider prefix")] string input,
        [System.ComponentModel.Description("Optional SQL query for database sources")] string? query = null,
        CancellationToken ct = default)
    {
        try
        {
            var registry = _serviceProvider.GetRequiredService<OptionsRegistry>();
            var factory = ResolveReader(registry, _serviceProvider.GetRequiredService<IEnumerable<IStreamReaderFactory>>(), input, query);
            if (factory == null)
                return JsonSerializer.Serialize(new { error = "No provider found for the given input." });

            // A database given no query answers with the tables and views it holds.
            var isTableDiscovery = factory.RequiresQuery && string.IsNullOrWhiteSpace(query);
            if (isTableDiscovery)
            {
                if ((factory as IHasSqlDialect)?.Dialect?.TableDiscoveryQuery is not { } discoveryQuery)
                    return JsonSerializer.Serialize(new { error = $"A query is required for provider '{factory.ComponentName}'." });
                SetQuery(registry, factory, discoveryQuery);
            }

            await using var reader = factory.Create(registry);
            await reader.OpenAsync(ct);

            if (reader.Columns == null || reader.Columns.Count == 0)
                return JsonSerializer.Serialize(new { warning = "No columns returned." });

            if (isTableDiscovery)
            {
                var tables = new List<Dictionary<string, object?>>();
                await foreach (var row in ReadRowsAsync(reader, ct))
                    tables.Add(ByName(reader.Columns, row));

                return JsonSerializer.Serialize(new
                {
                    info = $"No query or table specified. Automatically discovered available tables/views in database '{factory.ComponentName}':",
                    tables
                }, new JsonSerializerOptions { WriteIndented = true });
            }

            return JsonSerializer.Serialize(
                reader.Columns.Select(c => new
                {
                    c.Name, Type = c.ClrType?.Name ?? "unknown",
                    c.IsNullable
                }),
                new JsonSerializerOptions { WriteIndented = true });
        }
        catch (UnauthorizedAccessException ex)
        {
            return JsonSerializer.Serialize(new { error = ex.Message });
        }
        catch (Exception ex)
        {
            return JsonSerializer.Serialize(new { error = DtPipe.Core.Security.ConnectionStringSanitizer.Sanitize(ex.Message) });
        }
    }


    [McpServerTool(Name = "preview-data")]
    [System.ComponentModel.Description("Preview data from a source (up to 10 rows, with automatic masking of sensitive columns). Example input: 'csv:file.csv' or 'pg:Host=localhost;Database=prod;Username=postgres'")]
    public async Task<string> PreviewData(
        [System.ComponentModel.Description("Connection string or file path with provider prefix")] string input,
        [System.ComponentModel.Description("Optional SQL query for database sources")] string? query = null,
        [System.ComponentModel.Description("Number of rows to return (max 10)")] int? limit = 5,
        CancellationToken ct = default)
    {
        try
        {
            var registry = _serviceProvider.GetRequiredService<OptionsRegistry>();
            var factory = ResolveReader(registry, _serviceProvider.GetRequiredService<IEnumerable<IStreamReaderFactory>>(), input, query);
            if (factory == null)
                return JsonSerializer.Serialize(new { error = "No provider found for the given input." });

            if (factory.RequiresQuery && string.IsNullOrWhiteSpace(query))
                return JsonSerializer.Serialize(new { error = $"A query is required for provider '{factory.ComponentName}'." });

            int effectiveLimit = Math.Min(limit ?? 5, 10);

            await using var reader = factory.Create(registry);
            // A reader that sizes its batches reads no more than the preview shows.
            if (reader is IBatchSizeConfigurable sized && effectiveLimit > 0) sized.BatchSize = effectiveLimit;
            await reader.OpenAsync(ct);

            if (reader.Columns == null || reader.Columns.Count == 0)
                return JsonSerializer.Serialize(new { warning = "No columns returned." });

            var rowsList = new List<Dictionary<string, object?>>();
            var columns = reader.Columns;
            // A row is an object keyed by its columns' names, which would keep the last value of a name alone.
            if (columns.GroupBy(c => c.Name, StringComparer.Ordinal).Where(g => g.Count() > 1).Select(g => $"'{g.Key}'").ToList() is { Count: > 0 } twice)
                return JsonSerializer.Serialize(new
                {
                    error = $"Several columns of the source have the same name ({string.Join(", ", twice)}), and a row shows one value a name. Give each one a name of its own in the query (AS)."
                });

            await foreach (var row in ReadRowsAsync(reader, ct))
            {
                rowsList.Add(ByName(columns, row));
                if (rowsList.Count >= effectiveLimit)
                    break;
            }

            return JsonSerializer.Serialize(rowsList, new JsonSerializerOptions { WriteIndented = true });
        }
        catch (UnauthorizedAccessException ex)
        {
            return JsonSerializer.Serialize(new { error = ex.Message });
        }
        catch (Exception ex)
        {
            return JsonSerializer.Serialize(new { error = DtPipe.Core.Security.ConnectionStringSanitizer.Sanitize(ex.Message) });
        }
    }


    /// <summary>
    /// The rows of the reader's batches, each cell read through its column's reading, as a writer reads it. A batch is disposed once its
    /// rows are read, and a caller that stops early leaves the rest unread.
    /// </summary>
    private static async IAsyncEnumerable<object?[]> ReadRowsAsync(
        IStreamReader reader, [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct)
    {
        await foreach (var batch in reader.ReadRecordBatchesAsync(ct))
        {
            using (batch)
            {
                for (int i = 0; i < batch.Length; i++)
                    yield return DtPipe.Core.Infrastructure.Arrow.ArrowRowConverter.ToRow(batch, i);
            }
        }
    }

    private static Dictionary<string, object?> ByName(IReadOnlyList<PipeColumnInfo> columns, object?[] row)
    {
        var cells = new Dictionary<string, object?>();
        for (var c = 0; c < columns.Count && c < row.Length; c++) cells[columns[c].Name] = row[c];
        return cells;
    }
}
