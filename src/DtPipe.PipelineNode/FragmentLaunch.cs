namespace DtPipe.PipelineNode;

/// <summary>
/// What one run of a fragment needs: the job its dtpipe child runs, the edges it declares, and how the child is
/// started. Nothing of the replica that hosts it, nor of the coordinator that asks.
/// </summary>
public sealed class FragmentLaunch
{
    /// <summary>The flag <see cref="SchemaRefusalPath"/> is passed as.</summary>
    public const string SchemaRefusalFlag = "--schema-refusal";

    public required string DtPipeExecutable { get; init; }
    public required string FragmentJobPath { get; init; }
    public required IReadOnlyList<EdgeBinding> Edges { get; init; }

    /// <summary>Arrow IPC buffer compression codec used by the fragment child process ('none', 'lz4' or 'zstd'), passed as <c>--bind-compression</c>. Defaults to 'lz4'.</summary>
    public string ArrowCompression { get; init; } = "lz4";

    /// <summary>Arrow IPC buffer compression level used by the fragment child process, or null for codec default.</summary>
    public int? ArrowCompressionLevel { get; init; }

    /// <summary>Variables set in the child's environment on top of what it inherits of this process's
    /// own (all of it, or with <see cref="EdgesOnly"/> what <see cref="EdgesOnlyEnvironment"/> keeps):
    /// what a fragment resolves through <c>${{NAME}}</c>. The host's own environment is never changed
    /// for them.</summary>
    public IReadOnlyDictionary<string, string>? ChildEnvironment { get; init; }

    /// <summary>
    /// A directory of this run's own, made before the child starts and removed once it has ended: the child's <c>TMPDIR</c>,
    /// <c>TEMP</c> and <c>TMP</c> and, with <see cref="EdgesOnly"/>, its working directory. Null leaves the child the host's.
    /// </summary>
    public string? RunDirectory { get; init; }

    /// <summary>
    /// Runs the child under <c>--edges-only</c>, in <see cref="RunDirectory"/>: it reads and writes its edges and nothing else,
    /// and of the host's environment keeps only what <see cref="EdgesOnlyEnvironment"/> does. A runner's fragment, whose host
    /// the fragments of every run share; a data node's child keeps the host's working directory, against which its bricks'
    /// relative paths resolve, and the host's whole environment.
    /// </summary>
    public bool EdgesOnly { get; init; }

    /// <summary>
    /// Where the child writes, as columns, how a source differs from the schema its branch declares when it refuses it, passed as
    /// <see cref="SchemaRefusalFlag"/>; a file of <see cref="RunDirectory"/>, so it goes with the run. Null passes nothing, which a dtpipe that
    /// does not know the flag needs.
    /// </summary>
    public string? SchemaRefusalPath { get; init; }

    /// <summary>The size of the chunks relayed between the child's pipes and a transfer: the node host's setting, so both default to one value.</summary>
    public int ReadChunkBytes { get; init; } = NodeClientOptions.DefaultReadChunkBytes;

    /// <summary>
    /// Optional hook returning an already-started, pre-warmed child configured to run the supplied fragment arguments.
    /// Returning <c>null</c> falls back to spawning a fresh child process.
    /// </summary>
    public Func<IReadOnlyList<string>, PrewarmedChild?>? StartPrewarmed { get; init; }
}

/// <summary>
/// A child started before its launch, and the temporary directory it was started with: its own, since it runs one fragment,
/// and removed with the run's directory once the child has gone.
/// </summary>
public sealed record PrewarmedChild(System.Diagnostics.Process Process, string TemporaryDirectory);

/// <summary>
/// How a run ended: the child's exit code (1 when the fragment faulted), where the first fault came from, the rows each edge carried,
/// what the client reported it applied to the transfer of each edge it read one for (<see cref="FragmentRun.EdgeProtections"/>), and the
/// category of each transfer that failed with one (<see cref="FragmentRun.EdgeFailures"/>).
/// </summary>
public sealed record FragmentOutcome(
    int ExitCode, FaultOrigin? Origin, string? FirstFault, IReadOnlyDictionary<string, long> RowCounts,
    IReadOnlyDictionary<string, TransportR.Client.TransferProtection> EdgeProtections,
    IReadOnlyDictionary<string, TransportR.Client.TransferFailureCategory> EdgeFailures);
