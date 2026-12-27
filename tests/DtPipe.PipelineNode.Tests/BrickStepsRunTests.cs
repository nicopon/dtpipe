using System.Text;
using DtPipe.Coordinator.Contracts;
using DtPipe.Jobs;
using DtPipe.Jobs.Coordinator;
using DtPipe.PipelineNode.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace DtPipe.PipelineNode.Tests;

/// <summary>
/// A source brick that hides its columns, through the real binary: a value its steps replace is in nothing that leaves the node, the rows of
/// a run, a sample or a preview, and the contract a binding pins or an observation reads is the one its steps produce, while the schema
/// the brick declares is judged on its source. Its reads give each child a bound, so it runs with the classes that time theirs.
/// </summary>
[Collection(ChildExitTimingCollection.Name)]
public sealed class BrickStepsRunTests : IDisposable
{
    private const string Email = "alice.martin@corp.test";
    private const long Phone = 33612345678;

    private readonly string _dir = Directory.CreateTempSubdirectory("brick-steps-run-").FullName;

    public void Dispose() => Directory.Delete(_dir, recursive: true);

    [Fact]
    public async Task A_Value_The_Steps_Of_A_Brick_Replace_Leaves_By_No_Read_And_The_Contract_Is_The_One_After_Them()
    {
        var ct = TestContext.Current.CancellationToken;
        var csv = Path.Combine(_dir, "customers.csv");
        var schema = Path.Combine(_dir, "customers.contract.json");
        await File.WriteAllTextAsync(csv, "id,email,phone\n" + string.Concat(Enumerable.Repeat($"1,{Email},{Phone}\n", 500)), ct);
        var table = Path.Combine(_dir, "customers.parquet");
        DtPipeCli.Run("--input", "csv:" + csv, "--column-types", "id:int64,phone:int64", "--output", "parquet:" + table, "--no-stats");
        var source = $"input: parquet:{table}";
        // The mask of a number is text: the schema of the rows that leave is not the source's.
        var hidden = $$"""
            {{source}}
            schema-load: {{schema}}
            schema-load-mode: same
            transformers:
              - type: mask
                mappings: { phone: "" }
              - type: null
                mappings: { email: ~ }
            """;
        var dtpipe = new DtPipeCommand(DtPipeExecutableLocator.Path, _dir, new Dictionary<string, string>());
        var host = new BrickHost("n1",
            [
                new BrickDeclaration("plain", BrickKind.Source, "plain", null, JobYaml.ParseBranch(source)),
                new BrickDeclaration("hidden", BrickKind.Source, "hidden", null, JobYaml.ParseBranch(hidden)),
            ],
            dtpipe, NullLogger.Instance);
        await host.InspectAsync(ct);
        Assert.Equal(["plain", "hidden"], host.Bricks.Select(b => b.Id));

        var plain = await host.SampleAsync("plain", 5);
        Assert.Null(plain.Error);
        await File.WriteAllTextAsync(schema, plain.Contract, ct);

        // What the source holds is found where nothing hides it, so its absence below says something.
        Assert.True(Raw(plain.Arrow!));
        Assert.True(Raw(await RunAsync("plain")));

        var sample = await host.SampleAsync("hidden", 5);
        var preview = await host.PreviewAsync("hidden", 5);
        Assert.Null(sample.Error);
        Assert.Null(preview.Error);
        Assert.False(Raw(sample.Arrow!));
        Assert.False(Raw(await RunAsync("hidden")));
        Assert.DoesNotContain(Email, preview.Csv);
        Assert.DoesNotContain(Phone.ToString(), preview.Csv);

        var observed = await host.ObserveAsync("hidden");
        Assert.Null(observed.Error);
        Assert.Equal(BindingPin.HashOf(sample.Contract!), BindingPin.HashOf(observed.Contract!));
        Assert.Equal(SourceVerdicts.Same, (await host.CheckSourceAsync("hidden", sample.Contract!, BindingModes.Contract)).Verdict);
        // The schema of the source, which the brick declares and dtpipe holds it to, is not the one it produces.
        var against = await host.CheckSourceAsync("hidden", plain.Contract!, BindingModes.Compatible);
        Assert.Equal(SourceVerdicts.Breaking, against.Verdict);
        Assert.Contains("phone: int64 → ", against.Report);

        // The job a run gives the node, composed from the brick as the node declares it.
        async Task<byte[]> RunAsync(string id)
        {
            FragmentUnit[] units = [new(id, FragmentUnitKind.SourceSend, id)];
            var spec = new FragmentSpec("p@n1", FragmentJob.VersionOf(units, host.DeclaredVersion), [new FragmentEdge(id, FragmentEdgeDirection.Outbound)], Units: units);
            var (yaml, reason) = FragmentIntake.JobOf(spec, FragmentPolicy.Bricks, null, host.DeclaredBranch, host.DeclaredVersion, host.Forms);
            Assert.Null(reason);
            var job = Path.Combine(_dir, id + ".yaml");
            await File.WriteAllTextAsync(job, yaml, ct);
            var result = await dtpipe.RunAsync(["--job", job, "--no-stats"], ct);
            Assert.True(result.Succeeded, result.Stderr);
            Assert.DoesNotContain(Email, result.Stderr);
            return result.Output;
        }
    }

    private static bool Raw(byte[] stream) =>
        stream.AsSpan().IndexOf(Encoding.UTF8.GetBytes(Email)) >= 0 || stream.AsSpan().IndexOf(BitConverter.GetBytes(Phone)) >= 0;
}
