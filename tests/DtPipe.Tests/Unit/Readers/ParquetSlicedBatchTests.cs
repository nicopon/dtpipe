using DtPipe.Tests.Helpers;
using Xunit;

namespace DtPipe.Tests.Unit.Readers;

/// <summary>
/// A file with a nested column is decoded one row group at a time and handed on in slices of it, each array with its
/// own offset. A step or a writer that read a buffer from its start would read the first slice's cells again: the same
/// rows in one big row group and in several small ones go through each to the same output.
/// </summary>
[Collection("console-serial")]
public sealed class ParquetSlicedBatchTests : IDisposable
{
    private const int Rows = 70_000;
    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-slices-").FullName;

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    // The steps of a command line, a space inside one argument written as an underscore.
    public static TheoryData<string> Steps() => new()
    {
        "",
        "--limit 50000",
        "--filter row.id%3==0",
        "--compute tag:row.id*2 --compute-types tag:int64",
        "--format label:{id}-{n}",
        "--project id,s,l",
        "--drop ls",
        "--alias a --from a --sql select_*_from_a_where_id_%_7_=_0",
    };

    [Theory]
    [MemberData(nameof(Steps))]
    public async Task A_Row_Group_Read_In_Slices_Goes_Through_A_Step_As_Small_Row_Groups_Do(string step)
    {
        var whole = Path.Combine(_dir, "whole.parquet");
        var small = Path.Combine(_dir, "small.parquet");
        Write(whole, "ROW_GROUP_SIZE 122880");
        Write(small, "ROW_GROUP_SIZE 10240");

        var wholeOut = await RunAsync(whole, step, "whole");
        var smallOut = await RunAsync(small, step, "small");

        Assert.Equal(File.ReadAllBytes(smallOut), File.ReadAllBytes(wholeOut));
        Assert.True(new FileInfo(wholeOut).Length > 0);
    }

    public static TheoryData<string> Writers() => new() { "parquet", "delta", "iceberg", "arrow", "csv", "sqlite", "duck", "checksum" };

    /// <summary>The same rows reach each writer from a big row group, in slices, and from small ones: read back, they are the same.</summary>
    [Theory]
    [MemberData(nameof(Writers))]
    public async Task A_Row_Group_Read_In_Slices_Reaches_A_Writer_As_Small_Row_Groups_Do(string writer)
    {
        var whole = Path.Combine(_dir, "whole.parquet");
        var small = Path.Combine(_dir, "small.parquet");
        WriteWritable(whole, "ROW_GROUP_SIZE 122880");
        WriteWritable(small, "ROW_GROUP_SIZE 10240");

        Assert.Equal(await WrittenAsync(writer, whole, "whole"), await WrittenAsync(writer, small, "small"));
    }

    // The checksum of what the writer's output reads back as.
    private async Task<string> WrittenAsync(string writer, string input, string name)
    {
        var (target, readBack) = writer switch
        {
            "parquet" => ($"parquet:{_dir}/{name}.out.parquet", new[] { "-i", $"{_dir}/{name}.out.parquet" }),
            "delta" => ($"delta:{_dir}/{name}.delta", ["-i", $"delta:{_dir}/{name}.delta"]),
            "iceberg" => ($"iceberg:{name}.t", ["-i", $"iceberg:{name}.t", "--iceberg-catalog", $"{_dir}/lake"]),
            "arrow" => ($"arrow:{_dir}/{name}.arrow", ["-i", $"arrow:{_dir}/{name}.arrow"]),
            "csv" => ($"csv:{_dir}/{name}.csv", ["-i", $"csv:{_dir}/{name}.csv"]),
            "sqlite" => ($"sqlite:{_dir}/{name}.db", ["-i", $"sqlite:{_dir}/{name}.db", "--query", "select * from t order by id"]),
            "duck" => ($"duck:{_dir}/{name}.duckdb", ["-i", $"duck:{_dir}/{name}.duckdb", "--query", "select * from t order by id"]),
            _ => ($"checksum:{_dir}/{name}.chk", [])
        };

        string[] options = writer switch
        {
            "sqlite" or "duck" => ["--table", "t"],
            "iceberg" => ["--iceberg-catalog", $"{_dir}/lake"],
            _ => []
        };
        string[] write = ["-i", input, "-o", target, .. options, "--no-stats"];
        var (code, output) = await PipeRun.RunAsync(write);
        Assert.True(code == 0, output);
        if (writer == "checksum") return File.ReadAllText($"{_dir}/{name}.chk");

        var sum = $"{_dir}/{name}.{writer}.chk";
        (code, output) = await PipeRun.RunAsync([.. readBack, "-o", $"checksum:{sum}", "--no-stats"]);
        Assert.True(code == 0, output);
        return File.ReadAllText(sum);
    }

    // What every writer takes: scalars and a list of numbers, a list column being what makes the row group decode whole.
    private static void WriteWritable(string path, string options) => ParquetFixtures.FromDuck(path, $$"""
        SELECT i AS id, i % 5 AS n, 'row ' || i AS t, ((i % 100000) / 100.0)::DECIMAL(10,2) AS d,
               CASE WHEN i % 4 = 0 THEN NULL WHEN i % 4 = 1 THEN []::BIGINT[] ELSE [i, NULL, i + 1] END AS l
        FROM range({{Rows}}) r(i)
        """, options);

    private static void Write(string path, string options) => ParquetFixtures.FromDuck(path, $$"""
        SELECT i AS id, i % 5 AS n, {'a': i, 'b': 'x' || i::VARCHAR, 'u': md5(i::VARCHAR)::UUID} AS s,
               CASE WHEN i % 4 = 0 THEN NULL ELSE [i, i + 1] END AS l, [{'k': i}] AS ls
        FROM range({{Rows}}) t(i)
        """, options);

    private async Task<string> RunAsync(string input, string step, string name)
    {
        var target = Path.Combine(_dir, $"{name}.jsonl");
        var args = new List<string> { "-i", input };
        args.AddRange(step.Split(' ', StringSplitOptions.RemoveEmptyEntries).Select(a => a.Replace('_', ' ')));
        args.AddRange(["-o", $"jsonl:{target}", "--no-stats"]);

        var (code, output) = await PipeRun.RunAsync([.. args]);

        Assert.True(code == 0, output);
        return target;
    }
}
