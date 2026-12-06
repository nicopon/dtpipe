using System.Runtime.Versioning;
using DtPipe.Coordinator.Contracts;
using DtPipe.Jobs;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;
using DtPipe.Tests.Shared;

namespace DtPipe.PipelineNode.Hosting.Tests;

/// <summary>
/// A source brick's preview is its declared branch's sample: the options of its reader reach the read, and
/// the types and the values both come from the bytes that read produced.
/// </summary>
public sealed class BrickPreviewTests : IDisposable
{
    private const string Orders = """{"input":"csv:orders.csv","provider-options":{"csv-reader":{"delimiter":";"}}}""";
    private readonly string _dir = Directory.CreateTempSubdirectory("brick-preview-").FullName;

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    // A dtpipe that answers by its arguments: the branch run to Arrow writes fixed bytes, and an Arrow
    // file it is later asked to read must be those very bytes.
    [UnsupportedOSPlatform("windows")]
    private DtPipeCommand Binary()
    {
        File.WriteAllText(Path.Combine(_dir, "fixture.arrows"), "ARROW-BYTES");
        var path = Path.Combine(_dir, "dtpipe");
        File.WriteAllText(path, """
            #!/bin/sh
            here="$(dirname "$0")"
            echo "$@" >> "$here/calls.log"
            same() { case "$1" in arrow:*) cmp -s "${1#arrow:}" "$here/fixture.arrows" || { echo "not the sample's bytes" >&2; exit 7; } ;; esac; }
            case "$1" in
              --job) cp "$2" "$here/job.yaml"; echo "${DTPIPE_PARAMETERS-unset}" >> "$here/params.log"; cat "$here/fixture.arrows" ;;
              inspect) same "$3"; echo '[{"name":"id","type":"BIGINT","isNullable":false}]' ;;
              --input) same "$2"; printf 'id\n1\n2\n' ;;
            esac
            """);
        File.SetUnixFileMode(path, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
        return new DtPipeCommand(path, _dir, new Dictionary<string, string>());
    }

    [UnsupportedOSPlatform("windows")]
    private async Task<BrickHost> HostAsync(params BrickDeclaration[] bricks)
    {
        var host = new BrickHost("n1", bricks, Binary(), NullLogger.Instance);
        await host.InspectAsync(TestContext.Current.CancellationToken);
        return host;
    }

    [Fact]
    public async Task A_source_preview_runs_the_declared_branch_and_reads_its_types_and_values_from_that_sample()
    {
        if (OperatingSystem.IsWindows()) return;
        var host = await HostAsync(new BrickDeclaration("orders", BrickKind.Source, "Orders", null, JobYaml.ParseBranch(Orders)));

        var preview = await host.PreviewAsync("orders", 5);

        Assert.Null(preview.Error);
        Assert.Equal("id\n1\n2\n", preview.Csv);
        var column = Assert.Single(preview.Columns!);
        Assert.Equal(("id", "BIGINT"), (column.Name, column.Type));
        var job = File.ReadAllText(Path.Combine(_dir, "job.yaml"));
        Assert.Contains("delimiter", job);
        Assert.Contains("arrow:-", job);
        var calls = File.ReadAllLines(Path.Combine(_dir, "calls.log"));
        Assert.Contains(calls, c => c.StartsWith("--job ", StringComparison.Ordinal) && c.Contains("--limit 5"));
        // The old preview read only the input and the query: no read of the source goes to CSV directly.
        Assert.DoesNotContain(calls, c => c.StartsWith("--input csv:orders.csv", StringComparison.Ordinal));
    }

    [Fact]
    public async Task A_sink_preview_reads_the_table_its_declared_writer_names()
    {
        if (OperatingSystem.IsWindows()) return;
        const string sink = "output: sqlite:shop.db\nprovider-options:\n  sqlite-writer:\n    table: orders\n";
        var host = await HostAsync(new BrickDeclaration("orders-out", BrickKind.Sink, "Orders", null, JobYaml.ParseBranch(sink)));

        var preview = await host.PreviewAsync("orders-out", 5);

        Assert.Null(preview.Error);
        Assert.Equal("id\n1\n2\n", preview.Csv);
        var call = Assert.Single(File.ReadAllLines(Path.Combine(_dir, "calls.log")));
        Assert.StartsWith("--input sqlite:shop.db --query SELECT * FROM orders --limit 5", call);
    }

    [Fact]
    public async Task A_sink_preview_reads_with_the_defaults_of_its_parameters_and_a_missing_default_reads_nothing()
    {
        if (OperatingSystem.IsWindows()) return;
        const string sink = "output: sqlite:shop-${{param://region}}.db\nprovider-options:\n  sqlite-writer:\n    table: orders\n"
            + "parameters:\n  region: { type: enum, values: [EU, US], default: EU }\n";
        var without = sink.Replace(", default: EU", "");
        var host = await HostAsync(
            new BrickDeclaration("orders-out", BrickKind.Sink, "Orders", null, JobYaml.ParseBranch(sink)),
            new BrickDeclaration("orders-bare", BrickKind.Sink, "Orders", null, JobYaml.ParseBranch(without)));

        Assert.Null((await host.PreviewAsync("orders-out", 5)).Error);
        var refused = await host.PreviewAsync("orders-bare", 5);

        Assert.Contains("'region' is missing", refused.Error);
        var call = Assert.Single(File.ReadAllLines(Path.Combine(_dir, "calls.log")));
        Assert.StartsWith("--input sqlite:shop-EU.db --query SELECT * FROM orders", call);
    }

    private const string RegionSource = "input: csv:orders-${{param://region}}.csv\n"
        + "parameters:\n  region: { type: enum, values: [EU, US], default: EU }\n";
    private const string RegionSink = "output: sqlite:shop-${{param://region}}.db\nprovider-options:\n  sqlite-writer:\n    table: orders\n"
        + "parameters:\n  region: { type: enum, values: [EU, US], default: EU }\n";

    private string[] Params() => File.Exists(Path.Combine(_dir, "params.log")) ? File.ReadAllLines(Path.Combine(_dir, "params.log")) : [];

    [Fact]
    public async Task A_given_value_reaches_the_child_of_a_source_read_alone_and_without_one_the_child_reads_the_defaults()
    {
        if (OperatingSystem.IsWindows()) return;
        var host = await HostAsync(new BrickDeclaration("orders", BrickKind.Source, "Orders", null, JobYaml.ParseBranch(RegionSource)));
        var us = new Dictionary<string, string> { ["region"] = "US" };

        Assert.Null((await host.PreviewAsync("orders", 5, us)).Error);
        Assert.Null((await host.SampleAsync("orders", 5, us)).Error);
        Assert.Null((await host.SampleAsync("orders", 5)).Error);
        Assert.Null((await host.SampleAsync("orders", 5, new Dictionary<string, string>())).Error);

        Assert.Equal(["{\"region\":\"US\"}", "{\"region\":\"US\"}", "unset", "unset"], Params());
        // The node's own process never holds a value: only the child it starts does.
        Assert.Null(Environment.GetEnvironmentVariable(ParameterValues.Variable));
    }

    [Fact]
    public async Task A_given_value_is_substituted_into_a_sinks_read_where_its_default_would_be()
    {
        if (OperatingSystem.IsWindows()) return;
        var host = await HostAsync(new BrickDeclaration("orders-out", BrickKind.Sink, "Orders", null, JobYaml.ParseBranch(RegionSink)));

        Assert.Null((await host.PreviewAsync("orders-out", 5, new Dictionary<string, string> { ["region"] = "US" })).Error);

        var call = Assert.Single(File.ReadAllLines(Path.Combine(_dir, "calls.log")));
        Assert.StartsWith("--input sqlite:shop-US.db --query SELECT * FROM orders", call);
    }

    [Fact]
    public async Task A_value_its_type_refuses_or_a_name_not_declared_is_refused_by_name_and_reads_nothing()
    {
        if (OperatingSystem.IsWindows()) return;
        var host = await HostAsync(
            new BrickDeclaration("orders", BrickKind.Source, "Orders", null, JobYaml.ParseBranch(RegionSource)),
            new BrickDeclaration("orders-out", BrickKind.Sink, "Orders", null, JobYaml.ParseBranch(RegionSink)));
        var outside = new Dictionary<string, string> { ["region"] = "XX" };
        var undeclared = new Dictionary<string, string> { ["nope"] = "EU" };

        Assert.Contains("'region' is none of EU, US", (await host.PreviewAsync("orders", 5, outside)).Error);
        Assert.Contains("'region' is none of EU, US", (await host.SampleAsync("orders", 5, outside)).Error);
        Assert.Contains("'region' is none of EU, US", (await host.PreviewAsync("orders-out", 5, outside)).Error);
        Assert.Contains("declares no parameter 'nope'", (await host.PreviewAsync("orders", 5, undeclared)).Error);
        Assert.Contains("declares no parameter 'nope'", (await host.SampleAsync("orders", 5, undeclared)).Error);
        Assert.Contains("declares no parameter 'nope'", (await host.PreviewAsync("orders-out", 5, undeclared)).Error);

        // No child was started for any of them: the fake binary logs every call it gets.
        Assert.False(File.Exists(Path.Combine(_dir, "calls.log")));
    }

    [Fact]
    public async Task A_brick_announces_its_whole_declaration_and_a_brick_with_none_announces_none()
    {
        if (OperatingSystem.IsWindows()) return;
        const string sink = "output: sqlite:shop-${{param://region}}.db\nprovider-options:\n  sqlite-writer:\n    table: orders\n"
            + "parameters:\n  region: { type: enum, values: [EU, US], default: EU }\n";
        var host = await HostAsync(
            new BrickDeclaration("orders-out", BrickKind.Sink, "Orders", null, JobYaml.ParseBranch(sink)),
            new BrickDeclaration("orders", BrickKind.Source, "Orders", null, JobYaml.ParseBranch(Orders)));

        var announced = Assert.Single(host.Bricks.Single(b => b.Id == "orders-out").Parameters!);
        Assert.Equal(("region", "enum", "EU,US", "EU"), (announced.Name, announced.Type, string.Join(',', announced.Values!), announced.Default));
        Assert.Null(host.Bricks.Single(b => b.Id == "orders").Parameters);
    }

    [Fact]
    public async Task A_brick_announces_the_cursor_marker_its_declaration_says()
    {
        if (OperatingSystem.IsWindows()) return;
        const string sink = "output: sqlite:shop-${{param://region}}.db\nprovider-options:\n  sqlite-writer:\n    table: orders\n"
            + "parameters:\n  region: { type: enum, values: [EU, US], default: EU, cursor: per-value }\n";
        var host = await HostAsync(new BrickDeclaration("orders-out", BrickKind.Sink, "Orders", null, JobYaml.ParseBranch(sink)));

        var announced = Assert.Single(host.Bricks.Single().Parameters!);
        Assert.Equal(ParameterValues.CursorPerValue, announced.Cursor);
        Assert.Equal(ParameterValues.CursorPerValue, announced.ToDeclaration().Cursor);
    }

    [Fact]
    public void An_announcement_without_the_cursor_field_reads_as_no_marker()
    {
        var older = System.Text.Json.JsonSerializer.Deserialize<ParameterInfo>(
            """{"name":"region","type":"enum","values":["EU","US"],"default":"EU"}""",
            new System.Text.Json.JsonSerializerOptions(System.Text.Json.JsonSerializerDefaults.Web))!;

        Assert.Null(older.Cursor);
        Assert.Null(older.ToDeclaration().Cursor);
    }

    [Fact]
    public async Task A_run_of_a_brick_never_changes_its_declaration()
    {
        if (OperatingSystem.IsWindows()) return;
        var declared = JobYaml.ParseBranch(Orders);
        var host = await HostAsync(new BrickDeclaration("orders", BrickKind.Source, "Orders", null, declared));
        var version = Assert.Single(host.Bricks).Version;

        // The sample sets the branch's output and the file its contract is saved to, on the copy it runs.
        Assert.Null((await host.SampleAsync("orders", 5)).Error);
        var branch = host.DeclaredBranch("orders", BrickKind.Source)!;
        JobYaml.Set(branch, "limit", "1");

        Assert.Equal(BrickRules.Canonical(JobYaml.ParseBranch(Orders)), BrickRules.Canonical(declared));
        Assert.Equal(BrickRules.Declared(BrickKind.Source, JobYaml.ParseBranch(Orders)), BrickRules.FormOf(host.DeclaredBranch("orders", BrickKind.Source)!));
        Assert.Equal(version, BrickRules.VersionOf(BrickKind.Source, declared));
    }

    [Fact]
    public async Task A_source_preview_over_the_bytes_a_sample_may_carry_is_refused_by_name()
    {
        if (OperatingSystem.IsWindows()) return;
        File.WriteAllBytes(Path.Combine(_dir, "fixture.arrows"), new byte[300 * 1024]);
        var path = Path.Combine(_dir, "dtpipe");
        File.WriteAllText(path, "#!/bin/sh\ncase \"$1\" in --job) cat \"$(dirname \"$0\")/fixture.arrows\" ;; inspect) echo '[]' ;; esac\n");
        File.SetUnixFileMode(path, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
        var host = new BrickHost("n1", [new BrickDeclaration("orders", BrickKind.Source, "Orders", null, JobYaml.ParseBranch(Orders))],
            new DtPipeCommand(path, _dir, new Dictionary<string, string>()), NullLogger.Instance);
        await host.InspectAsync(TestContext.Current.CancellationToken);

        var preview = await host.PreviewAsync("orders", 5);

        Assert.Null(preview.Csv);
        Assert.Contains("over the", preview.Error);
    }
}
