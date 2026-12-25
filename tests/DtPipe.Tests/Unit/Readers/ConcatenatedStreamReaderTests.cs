using Apache.Arrow;
using Apache.Arrow.Types;
using AwesomeAssertions;
using DtPipe.Adapters.Csv;
using DtPipe.Adapters.JsonL;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Infrastructure.Readers;
using DtPipe.Core.Models;
using Xunit;

namespace DtPipe.Tests.Unit.Readers;

/// <summary>
/// The files a glob matches are read as one stream. The schema is the first file's, and a file
/// that does not match it stops the run: a directory glob makes one stale file among many easy to
/// pick up, and reading on would drop or misalign its columns without saying so.
/// </summary>
public class ConcatenatedStreamReaderTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), $"concat_{Guid.NewGuid():N}");

    public ConcatenatedStreamReaderTests() => Directory.CreateDirectory(_dir);

    public void Dispose()
    {
        if (Directory.Exists(_dir)) Directory.Delete(_dir, recursive: true);
        GC.SuppressFinalize(this);
    }

    private string Write(string name, string content)
    {
        var path = Path.Combine(_dir, name);
        File.WriteAllText(path, content);
        return path;
    }

    private static IStreamReader OpenCsv(string path) => new CsvStreamReader(path, new CsvReaderOptions());

    private static IStreamReader OpenJsonL(string path) => new JsonLStreamReader(path, new JsonLReaderOptions());

    /// <summary>The cells of column <paramref name="column"/> of every batch, as text.</summary>
    private static async Task<List<string?>> ReadColumnAsync(ConcatenatedStreamReader reader, int column)
    {
        var values = new List<string?>();
        await foreach (var batch in reader.ReadRecordBatchesAsync())
        {
            using (batch)
                for (var i = 0; i < batch.Length; i++)
                    values.Add(ArrowRowConverter.ToRow(batch, i)[column]?.ToString());
        }
        return values;
    }

    [Fact]
    public async Task Rows_of_every_file_arrive_in_order()
    {
        var paths = new[]
        {
            Write("a.csv", "id,v\n1,a\n"),
            Write("b.csv", "id,v\n2,b\n"),
            Write("c.csv", "id,v\n3,c\n"),
        };

        await using var reader = new ConcatenatedStreamReader(paths, OpenCsv);
        await reader.OpenAsync();

        reader.Columns!.Select(c => c.Name).Should().Equal("id", "v");

        (await ReadColumnAsync(reader, 1)).Should().Equal("a", "b", "c");
    }

    [Fact]
    public async Task A_single_file_behaves_like_no_glob_at_all()
    {
        var paths = new[] { Write("only.csv", "id,v\n1,a\n") };

        await using var reader = new ConcatenatedStreamReader(paths, OpenCsv);
        await reader.OpenAsync();

        (await ReadColumnAsync(reader, 0)).Should().HaveCount(1);
    }

    [Fact]
    public async Task A_file_with_different_columns_stops_the_run_and_names_it()
    {
        var paths = new[]
        {
            Write("a.csv", "id,v\n1,a\n"),
            Write("z_stale.csv", "id,other\n2,b\n"),
        };

        await using var reader = new ConcatenatedStreamReader(paths, OpenCsv);
        await reader.OpenAsync();

        var act = async () =>
        {
            await foreach (var batch in reader.ReadRecordBatchesAsync()) batch.Dispose();
        };

        (await act.Should().ThrowAsync<InvalidOperationException>())
            .WithMessage("*z_stale.csv*").And.Message.Should().Contain("other");
    }

    [Fact]
    public async Task The_first_files_arrow_schema_and_every_batch_arrive()
    {
        var paths = new[]
        {
            Write("a.jsonl", "{\"id\":1,\"v\":\"a\"}\n"),
            Write("b.jsonl", "{\"id\":2,\"v\":\"b\"}\n"),
        };

        await using var reader = new ConcatenatedStreamReader(paths, OpenJsonL);
        await reader.OpenAsync();

        reader.Schema.Should().NotBeNull("the engine reads the batches under this schema");
        reader.Schema!.FieldsList.Select(f => f.Name).Should().Equal("id", "v");

        var rows = 0;
        await foreach (var batch in reader.ReadRecordBatchesAsync())
        {
            using (batch) rows += batch.Length;
        }

        rows.Should().Be(2);
    }

    [Fact]
    public async Task An_async_source_is_resolved_when_the_reader_opens()
    {
        var paths = new[]
        {
            Write("a.csv", "id,v\n1,a\n"),
            Write("b.csv", "id,v\n2,b\n"),
        };
        var resolved = 0;

        await using var reader = new ConcatenatedStreamReader(
            async ct =>
            {
                await Task.Yield();
                resolved++;
                return paths;
            },
            OpenCsv);

        resolved.Should().Be(0, "listing happens at open, not at construction");
        await reader.OpenAsync();
        resolved.Should().Be(1);

        (await ReadColumnAsync(reader, 1)).Should().Equal("a", "b");
    }

    [Fact]
    public async Task An_empty_location_list_fails_the_open()
    {
        await using var reader = new ConcatenatedStreamReader(new List<string>(), OpenCsv);

        await reader.Invoking(r => r.OpenAsync()).Should().ThrowAsync<FileNotFoundException>();
    }

    [Fact]
    public async Task A_file_with_the_same_columns_of_other_types_stops_the_run_and_names_the_column()
    {
        var paths = new[]
        {
            Write("part-1.jsonl", "{\"id\":1}\n"),
            Write("part-2.jsonl", "{\"id\":\"x\"}\n"),
        };

        await using var reader = new ConcatenatedStreamReader(paths, OpenJsonL);
        await reader.OpenAsync();

        var act = async () =>
        {
            await foreach (var batch in reader.ReadRecordBatchesAsync()) batch.Dispose();
        };

        var message = (await act.Should().ThrowAsync<InvalidOperationException>()).Which.Message;
        message.Should().Contain("part-2.jsonl").And.Contain("'id'").And.Contain("utf8")
            .And.Contain("int64").And.Contain("part-1.jsonl").And.Contain("--column-types");
        message.Should().NotContain("\"x\"");
    }

    private sealed class FakeColumnarReader(Schema schema) : IStreamReader
    {
        public Schema? Schema => schema;

        public IReadOnlyList<PipeColumnInfo>? Columns { get; } =
            schema.FieldsList.Select(f => new PipeColumnInfo(f)).ToList();

        public Task OpenAsync(CancellationToken ct = default) => Task.CompletedTask;

        public async IAsyncEnumerable<RecordBatch> ReadRecordBatchesAsync(
            [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken ct = default)
        {
            await Task.CompletedTask;
            yield break;
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private static async Task ReadAllAsync(IReadOnlyDictionary<string, Schema> schemas)
    {
        await using var reader = new ConcatenatedStreamReader(
            schemas.Keys.ToList(), name => new FakeColumnarReader(schemas[name]));
        await reader.OpenAsync();
        await foreach (var batch in reader.ReadRecordBatchesAsync()) batch.Dispose();
    }

    private static Schema SchemaOf(IArrowType type, bool nullable = true)
        => new Schema.Builder().Field(new Field("v", type, nullable)).Build();

    [Fact]
    public async Task Columnar_files_of_integers_of_different_widths_are_refused()
    {
        var act = () => ReadAllAsync(new Dictionary<string, Schema>
        {
            ["part-1"] = SchemaOf(Int32Type.Default),
            ["part-2"] = SchemaOf(Int64Type.Default),
        });

        var message = (await act.Should().ThrowAsync<InvalidOperationException>()).Which.Message;
        message.Should().Contain("part-2").And.Contain("'v'").And.Contain("int64").And.Contain("int32")
            .And.Contain("part-1");
    }

    [Fact]
    public async Task Columnar_files_of_timestamps_of_different_zones_are_refused()
    {
        var act = () => ReadAllAsync(new Dictionary<string, Schema>
        {
            ["part-1"] = SchemaOf(new TimestampType(TimeUnit.Microsecond, "UTC")),
            ["part-2"] = SchemaOf(new TimestampType(TimeUnit.Microsecond, (string?)null)),
        });

        await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("*timestamp*");
    }

    public static TheoryData<IArrowType, IArrowType, string, string> TypesThatReadApart => new()
    {
        { new ListType(Int32Type.Default), new ListType(Int64Type.Default), "list<int32>", "list<int64>" },
        {
            new MapType(StringType.Default, Int32Type.Default), new MapType(StringType.Default, StringType.Default),
            "map<utf8, int32>", "map<utf8, utf8>"
        },
        { new Decimal32Type(9, 2), new Decimal32Type(9, 3), "decimal(9, 2)", "decimal(9, 3)" },
    };

    [Theory]
    [MemberData(nameof(TypesThatReadApart))]
    public async Task Columnar_files_whose_types_differ_inside_are_refused(IArrowType first, IArrowType later, string firstName, string laterName)
    {
        var act = () => ReadAllAsync(new Dictionary<string, Schema> { ["part-1"] = SchemaOf(first), ["part-2"] = SchemaOf(later) });

        (await act.Should().ThrowAsync<InvalidOperationException>()).Which.Message
            .Should().Contain($"'part-2' reads column 'v' as {laterName} but 'part-1' reads it as {firstName}");
    }

    [Fact]
    public async Task Columnar_files_differing_only_in_nullability_are_read_together()
    {
        var act = () => ReadAllAsync(new Dictionary<string, Schema>
        {
            ["part-1"] = SchemaOf(Int64Type.Default, nullable: true),
            ["part-2"] = SchemaOf(Int64Type.Default, nullable: false),
        });

        await act.Should().NotThrowAsync();
    }
}
