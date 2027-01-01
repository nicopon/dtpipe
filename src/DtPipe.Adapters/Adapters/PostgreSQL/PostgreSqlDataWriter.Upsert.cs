using Apache.Arrow;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;

namespace DtPipe.Adapters.PostgreSQL;

public sealed partial class PostgreSqlDataWriter
{
    private async Task WriteViaStagingAsync(RecordBatch batch, CancellationToken ct)
    {
        var stagingTable = $"tmp_batch_{Guid.NewGuid():N}";
        await ExecuteNonQueryAsync($"CREATE TEMP TABLE {stagingTable} (LIKE {_quotedTargetTableName} INCLUDING DEFAULTS)", ct);

        try
        {
            await CopyAsync(stagingTable, batch, ct);

            var spec = new MergeSpec(
                QuotedTargetTable: _quotedTargetTableName,
                SourceTable: _dialect.Quote(stagingTable),
                KeyColumns: _keyColumns,
                Columns: _targetNames!.Select(n => new PipeColumnInfo(n, typeof(object), false)).ToList(),
                Mode: _options.Strategy == PostgreSqlWriteStrategy.Ignore ? MergeMode.Ignore : MergeMode.Upsert);
            await ExecuteNonQueryAsync(_dialect.BuildStagingMerge(spec), ct);
        }
        finally
        {
            try { await ExecuteNonQueryAsync($"DROP TABLE IF EXISTS {stagingTable}", ct); } catch { }
        }
    }
}
