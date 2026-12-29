using System.Collections.Concurrent;
using System.Runtime.Versioning;
using DtPipe.Coordinator.Contracts;
using DtPipe.Jobs;
using Microsoft.Extensions.Logging;
using Xunit;

namespace DtPipe.PipelineNode.Hosting.Tests;

/// <summary>
/// The steps a source brick carries: which the node offers, by what the dtpipe that would run them says of each, and which branch of a
/// fragment may carry them. The binary here answers <c>providers --format json</c> alone; the transformers it names stand for any.
/// </summary>
public sealed class BrickStepsTests : IDisposable
{
    private const string Trait = """
        [{"name":"csv","kind":"reader","stdio":true},{"name":"mask","kind":"stream-processor","stdio":false},
         {"name":"fake","kind":"transformer","declarative":true,"mapped":true,"options":["locale","seed-column"]},
         {"name":"not-null","kind":"transformer","declarative":true,"mapped":true,"options":[]},
         {"name":"project","kind":"transformer","declarative":true,"mapped":false,"options":["project","drop"]},
         {"name":"compute","kind":"transformer","declarative":false}]
        """;

    private const string Hidden = """
        input: csv:customers.csv
        transformers:
          - type: fake
            mappings: { name: name.fullname }
          - type: not-null
            mappings: { id: ~ }
        """;

    private readonly string _dir = Directory.CreateTempSubdirectory("brick-steps-").FullName;

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    private sealed class Lines : ILogger
    {
        public ConcurrentQueue<string> Entries { get; } = new();
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            Entries.Enqueue(formatter(state, exception));
    }

    [UnsupportedOSPlatform("windows")]
    private DtPipeCommand Binary(string script)
    {
        var path = Path.Combine(_dir, "dtpipe");
        File.WriteAllText(path, "#!/bin/sh\necho \"$@\" >> \"$(dirname \"$0\")/calls.log\"\n" + script + "\n");
        File.SetUnixFileMode(path, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
        return new DtPipeCommand(path, _dir, new Dictionary<string, string>());
    }

    private static string Says(string json) => $"cat <<'JSON'\n{json}\nJSON";

    private string[] Calls => File.Exists(Path.Combine(_dir, "calls.log")) ? File.ReadAllLines(Path.Combine(_dir, "calls.log")) : [];

    // The bricks of a node, declared in order, once it has started: what it offers and what it logged.
    [UnsupportedOSPlatform("windows")]
    private async Task<(BrickHost Host, Lines Log)> StartedAsync(string script, params (string Id, BrickKind Kind, string Branch)[] bricks)
    {
        var log = new Lines();
        var host = new BrickHost("n1", bricks.Select(b => new BrickDeclaration(b.Id, b.Kind, b.Id, null, JobYaml.ParseBranch(b.Branch))).ToList(), Binary(script), log);
        await host.InspectAsync(TestContext.Current.CancellationToken);
        return (host, log);
    }

    [Fact]
    public async Task A_Source_That_Carries_Declarative_Steps_Is_Offered_And_The_Binary_Is_Asked_Once_For_All()
    {
        if (OperatingSystem.IsWindows()) return;

        var (host, log) = await StartedAsync(Says(Trait), ("customers", BrickKind.Source, Hidden), ("people", BrickKind.Source, Hidden.Replace("type: fake", "type: FAKE")));

        Assert.Equal(["customers", "people"], host.Bricks.Select(b => b.Id));
        Assert.Empty(log.Entries);
        Assert.Equal(["providers --format json"], Calls);
    }

    // The options of a step are read in any spelling the dtpipe that runs it reads them in.
    [Theory]
    [InlineData("type: project\n    mappings: { id: ~ }")]
    [InlineData("type: project\n    options: { Drop: email }")]
    [InlineData("type: fake\n    mappings: { n: name.fullname }\n    options: { seed_column: id }")]
    public async Task A_Step_That_Names_Its_Columns_Is_Offered(string step)
    {
        if (OperatingSystem.IsWindows()) return;

        var (host, log) = await StartedAsync(Says(Trait), ("b", BrickKind.Source, $"input: csv:c.csv\ntransformers:\n  - {step}\n"));

        Assert.Empty(log.Entries);
        Assert.Single(host.Bricks);
    }

    [Fact]
    public async Task Bricks_That_Carry_No_Step_Ask_The_Binary_Nothing()
    {
        if (OperatingSystem.IsWindows()) return;

        var (host, _) = await StartedAsync("exit 1", ("customers", BrickKind.Source, "input: csv:customers.csv"));

        Assert.Single(host.Bricks);
        Assert.Empty(Calls);
    }

    [Theory]
    // A step that runs a script belongs to the pipeline, whatever else the brick carries.
    [InlineData(BrickKind.Source, "input: csv:c.csv\ntransformers:\n  - type: fake\n    mappings: { n: name.fullname }\n  - type: compute\n    mappings: { n: 'return 1' }\n",
        "'b' carries the compute step", "put it in the pipeline")]
    [InlineData(BrickKind.Source, "input: csv:c.csv\ntransformers:\n  - type: wat\n", "'b' carries the wat step", "does not know it")]
    // stream-processor is another kind: a name it bears says nothing of a step.
    [InlineData(BrickKind.Source, "input: csv:c.csv\ntransformers:\n  - type: mask\n    mappings: { n: '#' }\n", "'b' carries the mask step", "does not know it")]
    [InlineData(BrickKind.Source, "input: csv:c.csv\ntransformers:\n  - mappings: { n: '#' }\n", "'b' carries a step that names no type", "")]
    [InlineData(BrickKind.Source, "input: csv:c.csv\ntransformers: { type: fake }\n", "'b' sets transformers to something that is no list of steps", "")]
    // A step that would do nothing hands over what it was written to hide.
    [InlineData(BrickKind.Source, "input: csv:c.csv\ntransformers:\n  - type: project\n    options: { projects: id }\n",
        "'b' sets the option 'projects' of its project step, which has none of that name", "project, drop")]
    [InlineData(BrickKind.Source, "input: csv:c.csv\ntransformers:\n  - type: not-null\n    mappings: { id: ~ }\n    options: { columns: n }\n",
        "'b' sets the option 'columns' of its not-null step, which has none of that name", "")]
    [InlineData(BrickKind.Source, "input: csv:c.csv\ntransformers:\n  - type: not-null\n", "'b' carries a not-null step that names no column", "mappings")]
    [InlineData(BrickKind.Source, "input: csv:c.csv\ntransformers:\n  - type: fake\n    mappings: {}\n    options: { locale: fr }\n", "'b' carries a fake step that names no column", "mappings")]
    [InlineData(BrickKind.Source, "input: csv:c.csv\ntransformers:\n  - type: project\n    options: { drop: '' }\n", "'b' carries a project step that names no column", "project, drop")]
    // What a run gives may change no step of the owner's.
    [InlineData(BrickKind.Source, "input: csv:c.csv\nparameters:\n  who: { type: string, default: id }\ntransformers:\n  - type: fake\n    mappings: { n: '${{param://who}}' }\n",
        "'b' reads the parameter", "in its steps")]
    [InlineData(BrickKind.Source, "input: csv:c.csv\nparameters:\n  who: { type: string, default: id }\ntransformers:\n  - type: fake\n    mappings: { '${{ PARAM://who }}': name.fullname }\n",
        "'b' reads the parameter", "in its steps")]
    [InlineData(BrickKind.Source, "input: csv:c.csv\ntransformers:\n  - type: fake\n    mappings: { n: '${{cursor://|0}}' }\n", "'b' reads the cursor", "in its steps")]
    [InlineData(BrickKind.Sink, "output: csv:c.csv\ntransformers:\n  - type: fake\n    mappings: { n: name.fullname }\n", "'b' writes and carries steps", "a source")]
    public async Task A_Brick_Whose_Steps_Its_Owner_May_Not_Declare_Is_Not_Offered_And_The_Log_Says_Why(BrickKind kind, string branch, string reason, string remedy)
    {
        if (OperatingSystem.IsWindows()) return;

        var (host, log) = await StartedAsync(Says(Trait), ("b", kind, branch), ("plain", BrickKind.Source, "input: csv:c.csv"));

        Assert.Equal(["plain"], host.Bricks.Select(b => b.Id));
        var line = Assert.Single(log.Entries);
        Assert.StartsWith($"Brick b is not offered: {reason}", line);
        Assert.Contains(remedy, line);
    }

    [Theory]
    [InlineData("""echo '[{"name":"csv","kind":"reader","stdio":true}]'""", "does not say which of its transformers are declarative")]
    [InlineData("""echo '[{"name":"fake","kind":"transformer"},{"name":"not-null","kind":"transformer","declarative":true}]'""", "'b' carries the fake step")]
    [InlineData("""echo '[{"name":"fake","kind":"transformer","declarative":true},{"name":"not-null","kind":"transformer","declarative":true}]'""", "does not say which options it takes")]
    [InlineData("echo 'Unhandled exception'", "does not say which of its transformers are declarative")]
    [InlineData("echo 'no such command' >&2; exit 1", "no such command")]
    public async Task A_Binary_That_Does_Not_Say_What_Its_Steps_Are_Withholds_The_Bricks_That_Carry_Some_And_No_Other(string script, string reason)
    {
        if (OperatingSystem.IsWindows()) return;

        var (host, log) = await StartedAsync(script, ("b", BrickKind.Source, Hidden), ("plain", BrickKind.Source, "input: csv:c.csv"));

        Assert.Equal(["plain"], host.Bricks.Select(b => b.Id));
        var line = Assert.Single(log.Entries);
        Assert.StartsWith("Brick b is not offered: ", line);
        Assert.Contains(reason, line);
    }

    [Fact]
    public void A_Fragment_Carries_Steps_Only_As_The_Very_Brick_That_Declares_Them()
    {
        var hidden = JobYaml.ParseBranch(Hidden);
        BrickForm[] forms = [BrickRules.Declared(BrickKind.Source, hidden)];
        static string Job(string branch) => "a:\n" + string.Concat(branch.Split('\n').Select(l => l.Length == 0 ? "" : $"  {l}\n"));

        // As the planner sends it to another node: the declared branch and its edge.
        Assert.Null(BrickRules.FragmentRefusal(Job(Hidden + "\noutput: arrow:-"), forms, requireBricks: true));
        Assert.Null(BrickRules.FragmentRefusal(Job(Hidden + "\noutput: arrow:-"), forms, requireBricks: false));

        // Anything else that carries one: no brick of the node, a step changed, one added by who wrote the job, a sink's.
        foreach (var requireBricks in new[] { true, false })
        {
            foreach (var (branch, bricks) in new (string, BrickForm[])[]
            {
                (Hidden, []),
                (Hidden.Replace("name.fullname", "name.firstname"), forms),
                (Hidden.Replace("customers.csv", "secrets.csv"), forms),
                (Hidden + "\n  - type: fake\n    mappings: { id: '1' }", forms),
                ("from: a0\noutput: csv:o.csv\ntransformers:\n  - type: fake\n    mappings: { id: '1' }", forms),
            })
            {
                Assert.Contains("'a' does more than read or write (transformers)", BrickRules.FragmentRefusal(Job(branch), bricks, requireBricks));
            }
        }
    }
}
