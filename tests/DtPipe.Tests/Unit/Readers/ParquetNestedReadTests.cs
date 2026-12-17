using DtPipe.Adapters.Parquet;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Tests.Helpers;
using DtPipe.Tests.Unit.Conformance;
using Xunit;

namespace DtPipe.Tests.Unit.Readers;

/// <summary>A file with a nested column is read in slices of its row group, each cell under the type its column announces.</summary>
[Collection("console-serial")]
public sealed class ParquetNestedReadTests : IDisposable
{
    private const int Rows = 40_000;
    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-nested-").FullName;

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    private string Write() => WriteUuids(Path.Combine(_dir, "uuids.parquet"));

    private static string WriteUuids(string path)
    {
        ParquetFixtures.FromDuck(path, $$"""
            SELECT i AS id, md5(i::VARCHAR)::UUID::VARCHAR AS text, [md5(i::VARCHAR)::UUID] AS l, {'u': md5(i::VARCHAR)::UUID} AS s,
                   MAP {md5(i::VARCHAR)::UUID: i} AS m, [[md5(i::VARCHAR)::UUID]] AS ll
            FROM range({{Rows}}) t(i)
            """, $"ROW_GROUP_SIZE {Rows}");
        return path;
    }

    [Fact]
    public async Task A_Uuid_Is_Marked_At_Every_Depth()
    {
        await using var reader = new ParquetStreamReader(Write());
        await reader.OpenAsync();

        var row = 0;
        await foreach (var batch in reader.ReadRecordBatchesAsync())
        {
            using (batch)
            {
                var fields = batch.Schema.FieldsList;
                for (var i = 0; i < batch.Length; i++, row++)
                {
                    var text = (string)ArrowTypeMapper.GetValueForField(batch.Column(1), fields[1], i)!;
                    Assert.Equal($"[Guid:{text}]", Read(batch, 2, i));
                    Assert.Equal($"{{u=Guid:{text}}}", Read(batch, 3, i));
                    Assert.Equal($"{{{text}=Int64:{row}}}", Read(batch, 4, i));
                    Assert.Equal($"[[Guid:{text}]]", Read(batch, 5, i));
                }
            }
        }
        Assert.Equal(Rows, row);
    }

    [Fact]
    public async Task A_Uuid_Is_Typed_As_One_For_A_Step_At_Every_Depth()
    {
        var target = Path.Combine(_dir, "types.csv");

        var (code, output) = await PipeRun.RunAsync(
            "-i", Write(), "--alias", "a", "--from", "a", "--sql",
            "select typeof(l[1]) as l, typeof(s.u) as s, typeof(map_keys(m)[1]) as m, typeof(ll[1][1]) as ll from a limit 1",
            "-o", $"csv:{target}", "--no-stats");

        Assert.True(code == 0, output);
        Assert.Equal(["l,s,m,ll", "UUID,UUID,UUID,UUID"], File.ReadAllLines(target));
    }

    private static string Read(Apache.Arrow.RecordBatch batch, int column, int row)
        => ConformanceValue.Of(ArrowTypeMapper.GetValueForField(batch.Column(column), batch.Schema.GetFieldByIndex(column), row));
}
