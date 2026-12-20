using System.Security.Cryptography;

namespace DtPipe.PipelineNode.Hosting;

/// <summary>Which fragments a node host agrees to run, whatever the coordinator sends.</summary>
public enum FragmentPolicy
{
    /// <summary>A data node: each branch only reads or writes, and is one of the node's bricks or a bare edge, unless the host registered a <see cref="FragmentGate"/>.</summary>
    Bricks,

    /// <summary>A runner: it hosts no data, and runs any fragment whose every input and output is one of its arrow: edges (<c>RunnerEndpoints</c>), under <c>--edges-only</c>.</summary>
    AnyFragment,
}

/// <summary>How a node host serves the reads of its bricks (previews, samples, binding checks).</summary>
public enum BrickReadMode
{
    /// <summary>Resident <c>dtpipe read-worker</c> processes, at most <see cref="DtPipeNodeOptions.MaxBrickReads"/>, started by the first read and kept between reads.</summary>
    Worker,
    /// <summary>A new <c>dtpipe</c> child for every command of a read.</summary>
    Children,
}

/// <summary>How the node obtains its tokens: the client-credentials flow against an OpenID Connect provider.</summary>
public sealed class NodeOidcOptions
{
    /// <summary>
    /// The provider's issuer; its token endpoint is read from its discovery document. The provider the coordinator names in its
    /// protected resource metadata when left out.
    /// </summary>
    public string Authority { get; set; } = "";

    /// <summary>The node's client at the provider; the node's <see cref="DtPipeNodeOptions.Name"/> when left out.</summary>
    public string ClientId { get; set; } = "";

    /// <summary>The client's secret, or <c>@path</c> to the file that holds it (a coordinator's key, mounted in a container), read once at start.</summary>
    public string ClientSecret { get; set; } = "";

    /// <summary>
    /// The path of a file that holds the secret, read once at start. For a secret given as text, <see cref="ClientSecret"/>;
    /// for one a secret manager holds, <see cref="ClientSecretProvider"/>.
    /// </summary>
    public string ClientSecretFile { get; set; } = "";

    /// <summary>
    /// Gives the secret each time the node requests a token, so a key the host rotates is the one the next request presents. Not
    /// a setting: a host sets it in code, or through <see cref="DtPipeNodeBuilder.UseClientSecret"/>. The text it returns is used
    /// as it is, so a secret may begin with <c>@</c>.
    /// </summary>
    public Func<CancellationToken, ValueTask<string>>? ClientSecretProvider { get; set; }

    /// <summary>Space-separated scopes to ask for, if the provider needs any.</summary>
    public string? Scope { get; set; }
}

/// <summary>
/// Whether the node's data plane seals its transfers end to end, and with which pre-shared key. Every node a transfer joins must be
/// set alike, the key included: TransportR has no downgrade, so a transfer between nodes set differently fails before its first
/// batch. The key is the node's own (<see cref="EndToEndKey"/>), never the coordinator's.
/// </summary>
public sealed class NodeEncryptionOptions
{
    /// <summary>Seals every batch of the node's transfers. Off by default. Without a key it protects against whoever reads the path, not against a hub that rewrites it.</summary>
    public bool Enabled { get; set; }

    /// <summary>The key as base64 of 32 bytes (<c>openssl rand -base64 32</c>), or <c>@path</c> to the file that holds it, read once at start.</summary>
    public string PreSharedKey { get; set; } = "";

    /// <summary>The path of a file that holds the key as base64 of 32 bytes, read once at start.</summary>
    public string PreSharedKeyFile { get; set; } = "";

    /// <summary>
    /// Gives the 32-byte key for a peer's TransportR client id, or null when there is none for it, asked at each transfer. Not a
    /// setting: a host sets it in code.
    /// </summary>
    public Func<Guid, byte[]?>? PreSharedKeyProvider { get; set; }
}

/// <summary>
/// A node host's settings, bound from a configuration section (<c>DtPipeNode__Name</c>, …). Bricks
/// and described variables are added through <see cref="DtPipeNodeBuilder"/>.
/// </summary>
public sealed class DtPipeNodeOptions
{
    /// <summary>The name the host proposes for its node, and files its own logs under. The coordinator names the node from the rights, and shows that name.</summary>
    public string Name { get; set; } = "";
    public string Description { get; set; } = "";

    /// <summary>The coordinator's base URL: its node channel and its TransportR hub.</summary>
    public string CoordinatorUrl { get; set; } = "";

    /// <summary>
    /// The dtpipe every fragment runs as a child of this process: an executable, or the <c>DtPipe.dll</c> of the tool package,
    /// which runs through the dotnet host. A bare name is looked up on the PATH. Left at its default, the host uses the tool package
    /// its build downloaded (<c>PackageDownload</c> of <c>dtpipe</c>) when there is one, else <c>dtpipe</c> on the PATH.
    /// </summary>
    public string DtPipe { get; set; } = DtPipeLocation.Default;

    /// <summary>
    /// The parent of the directory this process writes fragment jobs in and runs dtpipe from; a directory per node
    /// under the temp directory by default. Each process makes its own subdirectory under it, named by its instance
    /// id, so replicas that share a configuration never share a directory. Databases and variables are the host's
    /// own and do not live here.
    /// </summary>
    public string? StateDirectory { get; set; }

    public FragmentPolicy Policy { get; set; } = FragmentPolicy.Bricks;

    /// <summary>
    /// How long a run this host launched may wait for the coordinator to wire its edges before the host abandons it. The
    /// coordinator wires a run at once after launching it; a run still unwired after this has lost its coordinator, and
    /// would otherwise keep its dtpipe child until the host stops. Only the wait for the last <c>Wire</c> is bounded.
    /// </summary>
    public TimeSpan UnwiredRunTimeout { get; set; } = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Whether this host ends the child of a run when the coordinator asks it to (<c>Kill</c>), which a test bench does to inject a
    /// fault. Off by default: a host that did not enable it ends nothing, answers that it ended none and logs why. Only the host's own
    /// configuration enables it, never a message.
    /// </summary>
    public bool FaultInjection { get; set; }

    /// <summary>
    /// Whether this host sends a brick's text, as it declared it, when the coordinator asks for it (<c>ReadBrickText</c>), which a
    /// designer does from the coordinator's Nodes page. Off by default: a host that did not enable it does not name the capability and
    /// refuses the request by its name. Only the host's own configuration enables it, never a message. <c>dtpipe node</c> refuses a
    /// brick that holds a credential as a value before it offers it; a host built on this library judges nothing, so whoever enables
    /// this keeps every secret of its bricks in <c>${{NAME}}</c> or <c>keyring://</c> references.
    /// </summary>
    public bool ServeBrickText { get; set; }

    /// <summary>Arrow IPC buffer compression codec used by fragment child processes ('none', 'lz4' or 'zstd'), passed as <c>--bind-compression</c>. Defaults to 'lz4'.</summary>
    public string ArrowCompression { get; set; } = "lz4";

    /// <summary>Arrow IPC buffer compression level used by fragment child processes, or null for codec default.</summary>
    public int? ArrowCompressionLevel { get; set; }

    /// <summary>TransportR batch size in bytes for the data plane client. Defaults to 262144 (256 KB).</summary>
    public int BatchBytes { get; set; } = global::DtPipe.PipelineNode.NodeClientOptions.DefaultBatchBytes;

    /// <summary>Maximum in-flight TransportR batches before sender pause. Defaults to 16.</summary>
    public int MaxInFlightBatches { get; set; } = global::DtPipe.PipelineNode.NodeClientOptions.DefaultMaxInFlightBatches;

    /// <summary>Buffer size in bytes for reading/writing child fragment stdio pipes. Defaults to 262144 (256 KB).</summary>
    public int ReadChunkBytes { get; set; } = global::DtPipe.PipelineNode.NodeClientOptions.DefaultReadChunkBytes;

    /// <summary>
    /// The most runs this host holds at once, 0 for no bound. A launch beyond it is refused by name, so on a runner, whose host
    /// the steps of every flow share, one designer's jobs cannot crowd out the others'.
    /// </summary>
    public int MaxRuns { get; set; }

    /// <summary>The default of <see cref="MaxBrickReads"/>.</summary>
    public const int DefaultMaxBrickReads = 2;

    /// <summary>
    /// The most brick reads (a preview, a sample, a binding's check) this host serves at once, each a <c>dtpipe</c> child or
    /// several in a row. A read beyond it waits for a place, and one still waiting at the read bound (<c>BrickHost.ReadBound</c>)
    /// after it arrived is refused by this node's name. At least 1; the coordinator sends a replica no more than its own bound of
    /// reads at a time, so a host meets this one only from an older coordinator or a bound set above it.
    /// </summary>
    public int MaxBrickReads { get; set; } = DefaultMaxBrickReads;

    /// <summary>
    /// How this host runs the reads of its bricks: by resident <c>dtpipe read-worker</c> processes (<see cref="BrickReadMode.Worker"/>,
    /// the default; <see cref="MaxBrickReads"/> of them, started by the first read) or by a new child per command
    /// (<see cref="BrickReadMode.Children"/>). A host whose <see cref="DtPipe"/> does not speak the worker protocol (an older one) reads
    /// by children from then on and says so once. Fragments and a runner's job checks always run in children.
    /// </summary>
    public BrickReadMode BrickReads { get; set; } = BrickReadMode.Worker;

    /// <summary>
    /// Keeps at most one pre-warmed, single-use <c>dtpipe fragment-standby</c> process ready while the node is idle
    /// to cut fragment cold-start latency. Re-warms only once no run is active, and falls back to cold starts if the
    /// configured <see cref="DtPipe"/> does not speak the standby protocol. Off by default (<c>DtPipeNode__WarmStandby</c> for a
    /// host configured by its environment): the standby is a resident child the host's owner opts into.
    /// </summary>
    public bool WarmStandby { get; set; }

    public NodeOidcOptions Oidc { get; set; } = new();

    /// <summary>End-to-end encryption of the data plane (<c>DtPipeNode__EndToEndEncryption__Enabled</c>, …). Off by default.</summary>
    public NodeEncryptionOptions EndToEndEncryption { get; set; } = new();

    /// <summary>
    /// Variables a data node's dtpipe children see, which a fragment resolves through <c>${{NAME}}</c>; a runner's children, under
    /// <c>--edges-only</c>, get none. Their values never leave the node.
    /// </summary>
    public Dictionary<string, string> Variables { get; set; } = new(StringComparer.Ordinal);

    /// <summary>The directory of the process whose instance id is <paramref name="instanceId"/>: one per process, whatever the configuration.</summary>
    internal string ProcessDirectory(Guid instanceId) =>
        Path.Combine(Path.GetFullPath(StateDirectory ?? Path.Combine(Path.GetTempPath(), "dtpipe-node", Name)), instanceId.ToString("N"));

    private static readonly string[] ArrowCompressionValues = ["none", "lz4", "zstd"];

    internal IEnumerable<string> Validate()
    {
        if (string.IsNullOrWhiteSpace(Name)) yield return "Name is required.";
        if (!Uri.TryCreate(CoordinatorUrl, UriKind.Absolute, out _)) yield return "CoordinatorUrl must be an absolute URL.";
        if (!string.IsNullOrWhiteSpace(Oidc.Authority) && !Uri.TryCreate(Oidc.Authority, UriKind.Absolute, out _)) yield return "Oidc:Authority must be an absolute URL.";
        var secretSources = new[] { Oidc.ClientSecret, Oidc.ClientSecretFile }.Count(s => !string.IsNullOrEmpty(s))
            + (Oidc.ClientSecretProvider is null ? 0 : 1);
        if (secretSources == 0) yield return "Oidc:ClientSecret is required (or Oidc:ClientSecretFile, or a secret provider).";
        if (secretSources > 1) yield return "Oidc:ClientSecret, Oidc:ClientSecretFile and a secret provider are exclusive: set one.";
        if (string.IsNullOrWhiteSpace(DtPipe)) yield return "DtPipe is required.";
        if (!ArrowCompressionValues.Contains(ArrowCompression?.Trim().ToLowerInvariant() ?? ""))
            yield return $"ArrowCompression '{ArrowCompression}' is unknown. Expected one of: {string.Join(", ", ArrowCompressionValues)}.";
        if (UnwiredRunTimeout <= TimeSpan.Zero) yield return "UnwiredRunTimeout must be positive.";
        if (BatchBytes <= 0) yield return "BatchBytes must be positive.";
        if (MaxInFlightBatches <= 0) yield return "MaxInFlightBatches must be positive.";
        if (ReadChunkBytes <= 0) yield return "ReadChunkBytes must be positive.";
        if (MaxRuns < 0) yield return "MaxRuns must be 0 (no bound) or positive.";
        if (MaxBrickReads < 1) yield return "MaxBrickReads must be at least 1.";

        // The key is read here, at start: NodeAgent connects the data plane later, under a catch that only logs, so a key it
        // could not read there would leave a node announced without a data plane instead of a start that fails.
        var encryption = EndToEndEncryption;
        var keySources = new[] { encryption.PreSharedKey, encryption.PreSharedKeyFile }.Count(s => !string.IsNullOrEmpty(s))
            + (encryption.PreSharedKeyProvider is null ? 0 : 1);
        if (keySources > 1) yield return "EndToEndEncryption:PreSharedKey, EndToEndEncryption:PreSharedKeyFile and a key provider are exclusive: set one.";
        else if (keySources == 1 && !encryption.Enabled) yield return "EndToEndEncryption:PreSharedKey is set while EndToEndEncryption:Enabled is off.";
        else if (EndToEndKey.Refusal(encryption) is { } refusal) yield return refusal;
        if (encryption.Enabled && !AesGcm.IsSupported) yield return "EndToEndEncryption:Enabled needs AES-GCM, which this platform does not provide.";
    }
}
