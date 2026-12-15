using System.Collections.Concurrent;
using Apache.Arrow;
using Apache.Arrow.Types;
using DtPipe.Cli;
using DtPipe.Cli.Infrastructure;
using DtPipe.Cli.Pipeline;
using DtPipe.Contracts;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using Microsoft.Extensions.DependencyInjection;
using Spectre.Console;
using Xunit;

namespace DtPipe.Tests.Unit.DryRun;

/// <summary>
/// A writer's target, as it stands, refuses a sample as it refuses the run: <c>--dry-run</c>, the real run and
/// <c>contract check</c> exit 1 with one text, judged once, before anything is created or written.
/// </summary>
[Collection("console-serial")]
public sealed class TargetGateTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("target-gate-").FullName;

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    private const string Refusal =
        "-> TargetRefusedException: The target of the judged writer refuses this run as it stands, and nothing was written:\n" +
        "  the table is locked: unlock it, or write to another table.\n" +
        "  'GenerateIndex': int64; the table's column is utf8.";

    [Fact]
    public async Task A_Target_That_Refuses_Fails_The_Sample_And_The_Run_Alike_Before_Anything_Is_Created()
    {
        var target = Path.Combine(_dir, "table");
        Directory.CreateDirectory(target);
        await File.WriteAllTextAsync(Path.Combine(target, "columns"), "GenerateIndex:utf8\n", TestContext.Current.CancellationToken);
        await File.WriteAllTextAsync(Path.Combine(target, "locked"), "", TestContext.Current.CancellationToken);
        var engine = new Engine();

        var sample = await engine.RunLineAsync("-i", "generate:3", "-o", $"judged:{target}", "--dry-run", "5");
        var run = await engine.RunLineAsync("-i", "generate:3", "-o", $"judged:{target}");

        Assert.Equal(1, sample.Exit);
        Assert.Equal(1, run.Exit);
        Assert.Equal(Refusal.ReplaceLineEndings(), sample.Failure);
        Assert.Equal(sample.Failure, run.Failure);
        Assert.Contains("Error: " + Refusal.ReplaceLineEndings(), engine.Console);
        Assert.All(engine.Judged.Created, w =>
        {
            Assert.Equal(1, w.Judgments);
            Assert.False(w.Initialized);
            Assert.Equal(0, w.RowsWritten);
        });
        Assert.Equal(2, engine.Judged.Created.Count);
        Assert.Equal(["columns", "locked"], Directory.GetFiles(target).Select(Path.GetFileName).Order());
    }

    [Fact]
    public async Task A_Target_That_Does_Not_Exist_Is_Judged_Once_And_Created_By_The_Run_Alone()
    {
        var target = Path.Combine(_dir, "absent");
        var engine = new Engine();

        var sample = await engine.RunLineAsync("-i", "generate:3", "-o", $"judged:{target}", "--dry-run", "5");
        Assert.Equal(0, sample.Exit);
        Assert.False(Directory.Exists(target), "a sample creates no target");

        var run = await engine.RunLineAsync("-i", "generate:3", "-o", $"judged:{target}");
        Assert.Equal(0, run.Exit);

        var (sampled, ran) = (engine.Judged.Created[0], engine.Judged.Created[1]);
        Assert.Equal(1, sampled.Judgments);
        Assert.False(sampled.Initialized);
        Assert.Equal(1, ran.Judgments);
        Assert.True(ran.Initialized);
        Assert.Equal(3, ran.RowsWritten);
    }

    [Fact]
    public async Task Contract_Check_Sees_What_The_Target_Refuses()
    {
        var target = Path.Combine(_dir, "table");
        Directory.CreateDirectory(target);
        await File.WriteAllTextAsync(Path.Combine(target, "columns"), "GenerateIndex:utf8\n", TestContext.Current.CancellationToken);
        var contract = Path.Combine(_dir, "producer.json");
        DataContract.FromSchema(new Schema([new Field("GenerateIndex", Int64Type.Default, false)], null), "batch", "VerbScanOnly", "main")
            .Write(contract);
        var job = Path.Combine(_dir, "consumer.yaml");
        await File.WriteAllTextAsync(job, $"main:\n  input: generate:1\n  output: judged:{target}\n", TestContext.Current.CancellationToken);
        var engine = new Engine();

        var exit = await engine.RunSubcommandAsync("contract", "check", "--job", job, "--contract", contract);

        Assert.Equal(1, exit);
        Assert.Contains("Branch 'main': -> TargetRefusedException: The target of the judged writer refuses this run as it stands", engine.Console);
        Assert.Contains("'GenerateIndex': int64; the table's column is utf8.", engine.Console);
        Assert.Equal(["columns"], Directory.GetFiles(target).Select(Path.GetFileName));
    }

    /// <summary>The CLI's services with one more writer, <c>judged:</c>, and a console the test reads.</summary>
    private sealed class Engine
    {
        private readonly ServiceProvider _sp;
        private readonly StringWriter _out = new();

        public JudgedTargetDescriptor Judged { get; } = new();

        public string Console => _out.ToString();

        public Engine()
        {
            var services = new ServiceCollection();
            Program.ConfigureServices(services);
            services.AddSingleton<IDataWriterFactory>(sp => new CliDataWriterFactory(Judged, sp.GetRequiredService<OptionsRegistry>(), sp));
            var console = AnsiConsole.Create(new AnsiConsoleSettings
            {
                Out = new AnsiConsoleOutput(_out), Ansi = AnsiSupport.No, ColorSystem = ColorSystemSupport.NoColors,
                Interactive = InteractionSupport.No,
            });
            console.Profile.Width = 1000;
            services.AddSingleton<IAnsiConsole>(console);
            _sp = services.BuildServiceProvider();
        }

        /// <summary>A pipeline line, read and run as the command line runs one, and the reason its branch failed.</summary>
        public async Task<(int Exit, string? Failure)> RunLineAsync(params string[] args)
        {
            var flags = _sp.GetRequiredService<FlagRegistry>();
            var parsed = new PipelineLexer(flags).Parse(args);
            var (jobs, dag, contexts) = PipelineToJobConverter.Convert(
                parsed,
                _sp.GetRequiredService<IEnumerable<IStreamTransformerFactory>>(),
                null,
                _sp.GetRequiredService<IEnumerable<IStreamReaderFactory>>(),
                _sp.GetRequiredService<IEnumerable<IDataWriterFactory>>(),
                _sp.GetRequiredService<IEnumerable<IDataTransformerFactory>>(),
                flags);
            var failures = new ConcurrentDictionary<string, string>();
            var exit = await _sp.GetRequiredService<JobService>()
                .ExecutePipelineAsync(jobs, dag, contexts, parsed.Globals, CancellationToken.None, failures);
            return (exit, failures.Values.SingleOrDefault());
        }

        public async Task<int> RunSubcommandAsync(params string[] args)
            => await Program.ParseSubcommand(_sp.GetRequiredService<JobService>().BuildSubcommand(args[0]), args).InvokeAsync();
    }

    private sealed class JudgedTargetDescriptor : IProviderDescriptor<IDataWriter>
    {
        public List<JudgedTargetWriter> Created { get; } = [];
        public string ComponentName => "judged";
        public string Category => "Writer Options";
        public Type OptionsType => typeof(JudgedTargetOptions);
        public bool RequiresQuery => false;
        public bool CanHandle(string connectionString) => false;

        public IDataWriter Create(string connectionString, object options, IServiceProvider serviceProvider)
        {
            var writer = new JudgedTargetWriter(connectionString);
            Created.Add(writer);
            return writer;
        }
    }

    private sealed class JudgedTargetOptions : IWriterOptions
    {
        public static string Prefix => "judged";
        public static string DisplayName => "Judged target";
    }

    /// <summary>
    /// A target that is a directory: its <c>columns</c> file, one <c>name:arrow type</c> a line, is the table as it
    /// stands, and a <c>locked</c> file refuses any run. <see cref="InitializeAsync"/> creates the directory and writes
    /// the rows to its <c>rows</c> file.
    /// </summary>
    private sealed class JudgedTargetWriter(string directory) : IColumnarDataWriter, ITargetGate
    {
        public int Judgments { get; private set; }
        public bool Initialized { get; private set; }
        public int RowsWritten { get; private set; }

        public Task<IReadOnlyList<TargetRefusal>> RefuseAgainstTargetAsync(Schema schema, CancellationToken ct = default)
        {
            Judgments++;
            var refusals = new List<TargetRefusal>();
            if (File.Exists(Path.Combine(directory, "locked")))
                refusals.Add(new TargetRefusal(null, "the table is locked: unlock it, or write to another table."));

            var columns = Path.Combine(directory, "columns");
            foreach (var line in File.Exists(columns) ? File.ReadAllLines(columns) : [])
            {
                var (name, type) = (line.Split(':')[0], line.Split(':')[1]);
                var field = schema.FieldsList.FirstOrDefault(f => f.Name == name);
                if (field is null)
                    refusals.Add(new TargetRefusal(name, "the table has this column, which the source lacks."));
                else if (field.DataType.Name != type)
                    refusals.Add(new TargetRefusal(name, $"{field.DataType.Name}; the table's column is {type}."));
            }
            return Task.FromResult<IReadOnlyList<TargetRefusal>>(refusals);
        }

        public ValueTask InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default)
        {
            Initialized = true;
            Directory.CreateDirectory(directory);
            File.WriteAllText(Path.Combine(directory, "rows"), "");
            return ValueTask.CompletedTask;
        }

        public ValueTask WriteRecordBatchAsync(Apache.Arrow.RecordBatch batch, CancellationToken ct = default)
        {
            using (batch) return WriteRows(TestBatchBuilder.ToRows(batch), ct);
        }

        private ValueTask WriteRows(IReadOnlyList<object?[]> rows, CancellationToken ct)
        {
            File.AppendAllLines(Path.Combine(directory, "rows"), rows.Select(r => string.Join(",", r)));
            RowsWritten += rows.Count;
            return ValueTask.CompletedTask;
        }

        public ValueTask CompleteAsync(CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask ExecuteCommandAsync(string command, CancellationToken ct = default) => ValueTask.CompletedTask;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
