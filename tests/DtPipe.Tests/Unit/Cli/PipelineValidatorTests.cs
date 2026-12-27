using System;
using System.Collections.Generic;
using System.Linq;
using DtPipe.Cli.Pipeline;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using DtPipe.Core.Pipelines.Dag;
using Xunit;

namespace DtPipe.Tests.Unit.Cli;

/// <summary>
/// <see cref="PipelineValidator"/> is the gate both the CLI (<c>JobService</c>) and the MCP
/// execute path run a DAG through before any branch starts.
/// </summary>
public class PipelineValidatorTests
{
    private static List<string> Validate(params BranchDefinition[] branches)
        => Validate(new IStreamTransformerFactory[] { new FakeProcessor("sql", "--sql", false), new FakeProcessor("merge", "--merge", true) }, branches);

    private static List<string> Validate(IStreamTransformerFactory[] processors, params BranchDefinition[] branches)
    {
        var dag = new JobDagDefinition { Branches = branches };
        var jobs = branches.ToDictionary(
            b => b.Alias,
            b => new JobDefinition { Input = b.Input, Output = b.Output },
            StringComparer.OrdinalIgnoreCase);

        return PipelineValidator.Validate(dag, jobs, processors);
    }

    /// <summary>
    /// A metrics file tells of one branch. The branches run at once, so one path for several was written by all of them
    /// together, and no path at all could be read back as JSON.
    /// </summary>
    [Theory]
    [InlineData("m.json", "m.json", true)]
    [InlineData("a.json", "b.json", true)]
    [InlineData("m.json", null, false)]
    [InlineData(null, null, false)]
    public void SeveralBranchesWritingAMetricsFile_AreRejected(string? first, string? second, bool refused)
    {
        var dag = new JobDagDefinition { Branches = [new BranchDefinition { Alias = "one" }, new BranchDefinition { Alias = "two" }] };
        var jobs = new Dictionary<string, JobDefinition>(StringComparer.OrdinalIgnoreCase)
        {
            ["one"] = new() { Input = "a.csv", Output = "null:", MetricsPath = first },
            ["two"] = new() { Input = "b.csv", Output = "null:", MetricsPath = second }
        };

        var errors = PipelineValidator.Validate(dag, jobs, []);

        if (!refused)
        {
            Assert.Empty(errors);
            return;
        }
        var error = Assert.Single(errors);
        Assert.Contains("--metrics-path", error);
        Assert.Contains("'one', 'two'", error);
    }

    /// <summary>A schema declared where nothing holds a source to it would be ignored, and the run exit 0 without the check.</summary>
    [Theory]
    [InlineData("c.json", "strict", null, "'compatible'")]
    [InlineData(null, "same", null, "declares no schema")]
    [InlineData("c.json", null, "orders", "reads other branches")]
    public void ASchemaDeclaredThatNothingWouldHold_IsRejected(string? schema, string? mode, string? from, string expected)
    {
        var dag = new JobDagDefinition
        {
            Branches = [new BranchDefinition { Alias = "orders" }, new BranchDefinition { Alias = "b", StreamingAliases = from is null ? [] : [from] }]
        };
        var jobs = new Dictionary<string, JobDefinition>(StringComparer.OrdinalIgnoreCase)
        {
            ["orders"] = new() { Input = "a.csv", Output = from is null ? "null:" : null },
            ["b"] = new() { Input = from is null ? "b.csv" : null, From = from, Output = "null:", SchemaLoad = schema, SchemaLoadMode = mode }
        };

        Assert.Contains(expected, Assert.Single(PipelineValidator.Validate(dag, jobs, [])));
    }

    /// <summary>
    /// A ref has no consumer but a processor. Without one the referenced branch was read in full
    /// and thrown away, and the run reported success over a result missing its columns — the shape
    /// '--from a --ref b --query "&lt;join&gt;"' produced, where --sql was meant.
    /// </summary>
    [Fact]
    public void RefWithoutAProcessor_IsRejected()
    {
        var errors = Validate(
            new BranchDefinition { Alias = "A", Input = "a.csv" },
            new BranchDefinition { Alias = "B", Input = "b.csv" },
            new BranchDefinition
            {
                Alias = "consumer",
                StreamingAliases = new[] { "A" },
                RefAliases = new[] { "B" },
                Output = "out.csv"
            });

        var error = Assert.Single(errors);
        Assert.Contains("consumer", error);
        Assert.Contains("B", error);
        Assert.Contains("--sql <value>", error);
        Assert.Contains("--merge", error);
        // A job file's author reads the same refusal: the YAML key comes with the flag.
        Assert.Contains("'provider-options: sql' in YAML", error);
        Assert.Contains("'provider-options: merge' in YAML", error);
    }

    /// <summary>
    /// The triggers come off the catalogue, not from a name written into the message: a registry
    /// carrying a different processor produces a different list, so adding, renaming or retiring
    /// one cannot leave the message behind.
    /// </summary>
    [Fact]
    public void The_Ref_Hint_Follows_The_Catalogue_Rather_Than_A_Fixed_Name()
    {
        var errors = Validate(
            new IStreamTransformerFactory[] { new FakeProcessor("pivot", "--unknown-processor", false) },
            new BranchDefinition { Alias = "A", Input = "a.csv" },
            new BranchDefinition { Alias = "B", Input = "b.csv" },
            new BranchDefinition { Alias = "consumer", StreamingAliases = new[] { "A" }, RefAliases = new[] { "B" }, Output = "out.csv" });

        var error = Assert.Single(errors);
        Assert.Contains("--unknown-processor <value>", error);
        Assert.Contains("'provider-options: pivot' in YAML", error);
        Assert.DoesNotContain("--sql", error);
    }

    [Fact]
    public void RefWithAProcessor_IsAccepted()
    {
        var errors = Validate(
            new BranchDefinition { Alias = "A", Input = "a.csv" },
            new BranchDefinition { Alias = "B", Input = "b.csv" },
            new BranchDefinition
            {
                Alias = "join",
                ProcessorName = "sql",
                StreamingAliases = new[] { "A" },
                RefAliases = new[] { "B" },
                Output = "out.csv"
            });

        Assert.Empty(errors);
    }

    /// <summary>A fan-out consumer carries a 'from' and no processor, and is legitimate.</summary>
    [Fact]
    public void FromWithoutARefOrAProcessor_IsAccepted()
    {
        var errors = Validate(
            new BranchDefinition { Alias = "A", Input = "a.csv" },
            new BranchDefinition { Alias = "c1", StreamingAliases = new[] { "A" }, Output = "one.csv" },
            new BranchDefinition { Alias = "c2", StreamingAliases = new[] { "A" }, Output = "two.csv" });

        Assert.Empty(errors);
    }

    // ── A processor branch never reads an input of its own ───────────────

    /// <summary>
    /// The orchestrator injects no reader into a processor branch, and the input is not merely
    /// ignored — it is never opened. Measured on the binary: a processor branch pointed at a path
    /// that does not exist runs to completion and exits 0, while the same path without a processor
    /// fails on FileNotFoundException. So the source was named, never read, and nothing said so.
    ///
    /// The rule reads HasStreamTransformer rather than any flag, so every processor is covered by
    /// the same sentence and a new one needs no edit here.
    /// </summary>
    [Theory]
    [InlineData("sql")]
    [InlineData("merge")]
    [InlineData("a-processor-that-does-not-exist-yet")]
    public void A_Processor_Branch_With_An_Input_Is_Rejected(string processor)
    {
        var errors = Validate(
            new BranchDefinition { Alias = "A", Input = "a.csv" },
            new BranchDefinition
            {
                Alias = "consumer",
                Input = "b.csv",
                StreamingAliases = new[] { "A" },
                ProcessorName = processor,
                Output = "out.csv"
            });

        var error = Assert.Single(errors);
        Assert.Contains("consumer", error);
        Assert.Contains(processor, error);
        Assert.Contains("b.csv", error);
        Assert.Contains("--from", error);
    }

    /// <summary>A connection string reaches the message past the repository's single sanitiser.</summary>
    [Fact]
    public void The_Refusal_Does_Not_Print_A_Password()
    {
        var errors = Validate(
            new BranchDefinition { Alias = "A", Input = "a.csv" },
            new BranchDefinition
            {
                Alias = "consumer",
                Input = "pg:Host=h;Database=d;Username=u;Password=hunter2",
                StreamingAliases = new[] { "A" },
                ProcessorName = "sql",
                Output = "out.csv"
            });

        var error = Assert.Single(errors);
        Assert.DoesNotContain("hunter2", error);
    }

    [Fact]
    public void A_Processor_Branch_Without_An_Input_Is_Accepted()
    {
        var errors = Validate(
            new BranchDefinition { Alias = "A", Input = "a.csv" },
            new BranchDefinition
            {
                Alias = "consumer",
                StreamingAliases = new[] { "A" },
                ProcessorName = "sql",
                Output = "out.csv"
            });

        Assert.Empty(errors);
    }

    /// <summary>A branch with an input and no processor is the ordinary shape — untouched.</summary>
    [Fact]
    public void A_Branch_With_An_Input_And_No_Processor_Is_Accepted()
    {
        Assert.Empty(Validate(new BranchDefinition { Alias = "main", Input = "a.csv", Output = "out.csv" }));
    }

    // ── A branch that writes cannot be read ──────────────────────────────

    /// <summary>
    /// Two sources that both write are one fault of the reading branch, not two: the rule is the same
    /// and the fix is the same, and a caller that shows the head of the list must still reach it.
    /// </summary>
    [Fact]
    public void Several_Writing_Sources_Of_One_Branch_Are_One_Refusal_That_Names_Each_Fix()
    {
        var errors = Validate(
            new BranchDefinition { Alias = "customers", Input = "a.csv", Output = "c.csv" },
            new BranchDefinition { Alias = "sales", Input = "b.csv", Output = "s.csv" },
            new BranchDefinition
            {
                Alias = "joined",
                ProcessorName = "sql",
                StreamingAliases = new[] { "sales" },
                RefAliases = new[] { "customers" },
                Output = "j.csv"
            });

        var error = Assert.Single(errors);
        Assert.Contains("'sales', 'customers'", error);
        Assert.Contains("'from: sales'", error);
        Assert.Contains("'from: customers'", error);
        Assert.Contains("provider-options", error);
    }

    /// <summary>
    /// A caller that writes the sources inside the input of a processor branch ('ref: [a, b]') is told
    /// the input is never read; the next refusal would be that those sources write, so it is named now.
    /// </summary>
    [Fact]
    public void A_Processor_Input_That_Names_Writing_Branches_Says_They_Must_Give_Up_Their_Output()
    {
        var errors = Validate(
            new BranchDefinition { Alias = "customers", Input = "a.csv", Output = "c.csv" },
            new BranchDefinition { Alias = "sales", Input = "b.csv", Output = "s.csv" },
            new BranchDefinition
            {
                Alias = "joined",
                Input = "ref: [customers, sales]",
                ProcessorName = "sql",
                Output = "j.csv"
            });

        var error = Assert.Single(errors);
        Assert.Contains("'customers', 'sales' write to a target", error);
        Assert.Contains("must give up its 'output:'", error);
    }

    /// <summary>A source that is read and does not write adds nothing to the refusal.</summary>
    [Fact]
    public void A_Processor_Input_That_Names_No_Writing_Branch_Adds_No_Such_Sentence()
    {
        var errors = Validate(
            new BranchDefinition { Alias = "A", Input = "a.csv" },
            new BranchDefinition { Alias = "consumer", Input = "b.csv", StreamingAliases = new[] { "A" }, ProcessorName = "sql", Output = "out.csv" });

        Assert.DoesNotContain("write to a target", Assert.Single(errors));
    }

    /// <summary>
    /// 'from: "ref: [a, b]"' is split on its commas, and each piece reaches the message as an unknown
    /// source ('ref: [a'); the list or key written inside the string is the thing to name.
    /// </summary>
    [Fact]
    public void A_List_Written_Inside_From_Is_Named_In_The_Unknown_Source_Refusal()
    {
        var errors = Validate(
            new BranchDefinition { Alias = "a", Input = "a.csv" },
            new BranchDefinition { Alias = "b", Input = "b.csv" },
            new BranchDefinition { Alias = "merged", StreamingAliases = new[] { "ref: [a", "b]" }, Output = "out.csv" });

        var unknown = errors.Where(e => e.Contains("unknown source")).ToList();
        Assert.Equal(2, unknown.Count);
        Assert.All(unknown, e => Assert.Contains("'ref:' is a key of its own", e));
        Assert.Contains(unknown, e => e.Contains("unknown source 'ref: [a'"));
    }

    /// <summary>An unknown alias that is only misspelt gets no sentence about lists.</summary>
    [Fact]
    public void A_Misspelt_Alias_Gets_No_Sentence_About_Lists()
    {
        var errors = Validate(
            new BranchDefinition { Alias = "a", Input = "a.csv" },
            new BranchDefinition { Alias = "c", StreamingAliases = new[] { "aa" }, Output = "out.csv" });

        var unknown = Assert.Single(errors, e => e.Contains("unknown source"));
        Assert.DoesNotContain("key of its own", unknown);
    }

    // ── A branch with no output that nothing reads writes nowhere ───────────

    /// <summary>
    /// Played 2026-09-23: '-i generate:1000 --alias orders -i generate:10 --alias other -o csv:...'
    /// exited 0 having read and thrown away everything from 'orders'. The error must name it.
    /// </summary>
    [Fact]
    public void ABranchWithNoOutputThatNothingReads_IsRejected()
    {
        var errors = Validate(
            new BranchDefinition { Alias = "orders", Input = "generate:1000" },
            new BranchDefinition { Alias = "other", Input = "generate:10", Output = "out.csv" });

        var error = Assert.Single(errors);
        Assert.Contains("orders", error);
        Assert.Contains("-o null:", error);
    }

    [Fact]
    public void ALoneBranchWithNoOutput_IsRejected()
    {
        var errors = Validate(new BranchDefinition { Alias = "main", Input = "a.csv" });

        var error = Assert.Single(errors);
        Assert.Contains("main", error);
    }

    [Fact]
    public void ALoneBranchWithNullOutput_IsAccepted()
    {
        Assert.Empty(Validate(new BranchDefinition { Alias = "main", Input = "a.csv", Output = "null:" }));
    }

    /// <summary>
    /// Two inputs of a step drawn from one branch wait for each other: the step reads one to its end while the other's
    /// channel fills and stops the branch both come from. The branch named is the nearest they share.
    /// </summary>
    [Theory]
    [InlineData("s | m:s,s", "m", "s", "'s' and 's'")]
    [InlineData("s | j:s+s", "j", "s", "'s' and 's'")]
    [InlineData("s | t:s | j:s+t", "j", "s", "'s' and 't'")]
    [InlineData("s | a:s | b:s | m:a,b", "m", "s", "'a' and 'b'")]
    [InlineData("s | r | k:s+r | a:k | b:k | m:a+b", "m", "k", "'a' and 'b'")]
    public void AStepThatReadsABranchMoreThanOnce_IsRejected(string shape, string step, string shared, string ways)
    {
        var error = Assert.Single(Validate(Shape(shape)));

        Assert.Contains($"Branch '{step}' reads '{shared}' more than once, as {ways}", error);
    }

    [Theory]
    [InlineData("s | a:s | b:s")]
    [InlineData("s | r | a:s+r | b:s+r")]
    [InlineData("s | r | k:s+r | a:k | b:k")]
    public void ABranchReadBySeveralStepsThatDoNotMeet_IsAccepted(string shape) => Assert.Empty(Validate(Shape(shape)));

    /// <summary>Branches written "alias:from,from+ref"; one nothing reads writes to a file.</summary>
    private static BranchDefinition[] Shape(string shape)
    {
        var branches = shape.Split(" | ").Select(b => b.Split([':', '+'])).ToList();
        var read = branches.SelectMany(b => b.Skip(1)).SelectMany(l => l.Split(',')).ToHashSet();
        return [.. branches.Select(b => new BranchDefinition
        {
            Alias = b[0],
            Input = b.Length == 1 ? $"{b[0]}.csv" : null,
            Output = read.Contains(b[0]) ? null : $"{b[0]}.out.csv",
            StreamingAliases = b.Length > 1 ? b[1].Split(',') : [],
            RefAliases = b.Length > 2 ? b[2].Split(',') : [],
            ProcessorName = b.Length > 2 ? "sql" : b.Length > 1 && b[1].Contains(',') ? "merge" : null,
        })];
    }

    // ── At most one unbound arrow:- reader, and one writer ──────────────────

    [Fact]
    public void TwoBranchesReadingArrowStdin_AreRejected()
    {
        var errors = Validate(
            new BranchDefinition { Alias = "a", Input = "arrow:-", Output = "a.csv" },
            new BranchDefinition { Alias = "b", Input = "arrow:-", Output = "b.csv" });

        var error = Assert.Single(errors);
        Assert.Contains("stdin", error);
        Assert.Contains("a", error);
        Assert.Contains("b", error);
    }

    [Fact]
    public void TwoBranchesWritingArrowStdout_AreRejected()
    {
        var errors = Validate(
            new BranchDefinition { Alias = "a", Input = "a.csv", Output = "arrow:-" },
            new BranchDefinition { Alias = "b", Input = "b.csv", Output = "arrow:-" });

        var error = Assert.Single(errors);
        Assert.Contains("stdout", error);
    }

    [Fact]
    public void OneBranchReadingAndOneWritingArrowStdStream_IsAccepted()
    {
        Assert.Empty(Validate(
            new BranchDefinition { Alias = "a", Input = "arrow:-", Output = "out.csv" },
            new BranchDefinition { Alias = "b", Input = "b.csv", Output = "arrow:-" }));
    }

    private sealed class FakeProcessor : IStreamTransformerFactory
    {
        private readonly (string Flag, bool IsBoolean) _trigger;
        public FakeProcessor(string name, string flag, bool isBoolean)
        {
            ComponentName = name;
            _trigger = (flag, isBoolean);
        }

        public string ComponentName { get; }
        public string Category => "Stream Processors";
        public bool RequiresArrowChannels => true;
        public int MinStreams => 1;
        public int MaxStreams => -1;
        public int MinLookups => 0;
        public int MaxLookups => -1;
        public IReadOnlyList<(string Flag, bool IsBoolean)> CliTriggerFlags => new[] { _trigger };

        public bool IsApplicable(string[] branchArgs) => false;
        public IStreamTransformer Create(string[] branchArgs, BranchChannelContext ctx, IServiceProvider sp)
            => throw new NotSupportedException();
        public IStreamTransformer CreateFromJob(JobDefinition job, BranchChannelContext ctx, IServiceProvider sp)
            => throw new NotSupportedException();
    }
}
