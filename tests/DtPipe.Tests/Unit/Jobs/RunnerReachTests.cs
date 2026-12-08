using DtPipe.Jobs;
using Xunit;

namespace DtPipe.Tests.Unit.Jobs;

/// <summary>
/// In a job that references a brick, every other branch runs on a runner, which holds no data: what such a branch reaches of the
/// host is named before the job leaves this machine, by the one list a runner's fragment is refused by.
/// </summary>
public sealed class RunnerReachTests
{
    [Fact]
    public void A_Job_With_No_Brick_Runs_Where_It_Is_And_Reaches_What_It_Names()
    {
        var job = JobYaml.Parse("a:\n  input: generate:3\n  checkpoint: x\nb:\n  from: a\n  output: csv:out.csv\n");

        Assert.Empty(RunnerReach.OfJob(job));
    }

    [Fact]
    public void Beside_A_Brick_Each_Other_Branch_Is_Named_By_What_It_Reaches_And_The_Bricks_Are_Not()
    {
        var job = JobYaml.Parse("""
            src:
              input: brick:n1/orders
            enrich:
              from: src
              checkpoint: x
              provider-options:
                sql:
                  query: SELECT * FROM src
                  duck-init: INSTALL httpfs
            local:
              input: generate:3
            copy:
              from: enrich
              output: sqlite:out.db
            archive:
              from: enrich
              output: brick:n1/archive
            """);

        Assert.Equal(
            [new("enrich", "checkpoint"), new("enrich", RunnerReach.InitScript), new("local", JobKeys.Input), new("copy", JobKeys.Output)],
            RunnerReach.OfJob(job));
    }

    [Fact]
    public void The_Sentence_Names_Each_Branch_Once_And_Never_A_Value()
    {
        var reaches = RunnerReach.OfJob(JobYaml.Parse(
            "src:\n  input: brick:n1/orders\nout:\n  from: src\n  output: \"postgresql:Host=db;Password=hunter2\"\n  state: s.json\n"));

        var sentence = RunnerReach.Sentence(reaches);

        Assert.Contains("'out' writes its own output and sets state", sentence);
        Assert.DoesNotContain("hunter2", sentence);
        Assert.DoesNotContain("postgresql", sentence);
    }
}
