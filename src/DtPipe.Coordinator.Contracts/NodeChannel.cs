using System.Text.Json.Serialization;
using DtPipe.Jobs;

namespace DtPipe.Coordinator.Contracts;

/// <summary>
/// The control channel between a node host and the coordinator, a SignalR hub separate from the
/// coordinator's TransportR hub: it places runs on replicas, wires them and reports what they do. The
/// TransportR hub carries only the data plane. Everything the coordinator sends is an invocation the
/// host answers, never a push: the client handles pushes one after the other, so a push that takes
/// time delays the next. A handler answers as soon as it has received the message and never waits for
/// a run or for a transfer.
/// <para>
/// A request keeps its arguments for as long as a host may answer it: SignalR refuses a call whose arguments are not the ones its
/// handler takes, and a coordinator meets hosts of another release during a rolling update and through a host built on an older
/// package. A new argument makes a new request, which a host names in <see cref="NodeAnnouncement.Capabilities"/> and the
/// coordinator asks only of a replica that names it; the request it extends stays answered, both ways.
/// </para>
/// </summary>
public static class NodeChannel
{
    public const string Path = "/node-channel";

    /// <summary>Maximum raw Arrow IPC payload of a brick sample (one node-channel message).</summary>
    public const int MaxSampleBytes = 256 * 1024;

    /// <summary>
    /// Maximum SignalR message size accepted on the node channel: the base64 expansion of
    /// <see cref="MaxSampleBytes"/> plus headroom for the schema contract and JSON envelope.
    /// </summary>
    public const long MaxMessageBytes = ((MaxSampleBytes + 2) / 3) * 4 + 128 * 1024;

    // Node host -> coordinator. Who calls is the connection, never an argument. Exited is answered
    // (ExitedAck); Leave says this host is going away for good.
    public const string Announce = nameof(Announce);
    public const string Leave = nameof(Leave);
    public const string Exited = nameof(Exited);
    public const string ReportLog = nameof(ReportLog);

    // Coordinator -> node host, answered. Launch spawns a fragment's child (LaunchResult); Wire hands
    // the child an edge's transfer; Cancel ruptures a run; Check says whether the host would run a
    // fragment (FragmentCheck), spawning nothing. Kill is fault injection: it ends a run's child outright on a host that
    // enabled it, and the answer is how many children it ended.
    public const string Launch = nameof(Launch);
    public const string Wire = nameof(Wire);
    public const string Cancel = nameof(Cancel);
    public const string Check = nameof(Check);
    public const string Kill = nameof(Kill);

    // Coordinator -> node host, answered: a few rows of a brick, read by the node that owns it with the brick's defaults
    // (id, rows). PreviewBrickWithValues reads it with the values chosen for its parameters (id, rows, values).
    public const string PreviewBrick = nameof(PreviewBrick);
    public const string PreviewBrickWithValues = nameof(PreviewBrickWithValues);

    // Coordinator -> node host, answered: a brick's text as its node holds it (id), which a host sends only when its own configuration
    // enables it and it names NodeAnnouncement.BrickTexts; a host that does not enable it refuses the request by its name.
    public const string ReadBrickText = nameof(ReadBrickText);

    // Coordinator -> node host, answered: what checking a designer's job needs from a node, which
    // never lets the coordinator open its database. A source brick's first rows as its fragment would
    // send them, with the brick's defaults (SampleBrick: id, rows) or the values chosen for its parameters
    // (SampleBrickWithValues: id, rows, values); a sink brick's verdict on the schema that would reach it.
    public const string SampleBrick = nameof(SampleBrick);
    public const string SampleBrickWithValues = nameof(SampleBrickWithValues);
    public const string CheckSink = nameof(CheckSink);

    // Coordinator -> node host, answered: the contract a source brick produces now (id), read by a sample run of its own branch.
    // Asked only of a host that names it among its capabilities; SampleBrick carries the contract for the others.
    public const string ObserveBrick = nameof(ObserveBrick);

    // Coordinator -> node host, answered: whether a source brick still produces what a binding was checked against. The
    // node reads its sample as SampleBrick does and judges the contract it produces against the pinned one.
    public const string CheckSource = nameof(CheckSource);

    // Coordinator -> runner, answered: the dtpipe run the coordinator no longer makes itself. A library
    // save's job checked over one-row samples with its writers neutralised. Only a host that runs any
    // fragment answers it.
    public const string ValidateJob = nameof(ValidateJob);

    /// <summary>The request that reads a brick as <paramref name="read"/> does, with the values chosen for its parameters as a third argument.</summary>
    public static string WithValues(string read) => read switch
    {
        PreviewBrick => PreviewBrickWithValues,
        SampleBrick => SampleBrickWithValues,
        _ => throw new ArgumentException($"'{read}' is no read of a brick.", nameof(read)),
    };
}

/// <summary>
/// A variable a node describes, reachable from a fragment's job through <c>${{Variable}}</c>. Its value
/// never leaves the node, and the coordinator learns nothing of what it points at.
/// </summary>
public sealed record DatasetInfo(string Variable, string Description);

/// <summary>A data node hosts databases and offers bricks; a runner hosts neither and carries every step between them.</summary>
public enum NodeRole { Data, Runner }

/// <summary>
/// What a node host says of itself. <see cref="Name"/> and <see cref="Description"/> are proposals: the
/// coordinator names the node from its rights, and a host its rights do not know only waits for
/// approval. <see cref="Capabilities"/> are what the host offers: <see cref="RawFragments"/> when its own
/// configuration lets it run a fragment that is no brick, <see cref="BrickTexts"/> when it lets a brick's text leave the node,
/// <see cref="BrickCursors"/>, <see cref="LaunchContracts"/> when its dtpipe holds a source to a schema it is handed, and the name of
/// each request it answers that extends an older one (<see cref="NodeChannel"/>), which a host of an earlier release does not name. Admission reads
/// <see cref="RawFragments"/> to tell the replicas that can run a fragment from the others. The coordinator shows them
/// and never sets them; the host enforces what it offers.
/// <see cref="DtpipeVersion"/> is what the host's dtpipe binary says of itself (<c>--version</c>), null
/// when it did not say: shown beside a studio's own, never a reason to refuse. One identity may be
/// carried by several hosts, its replicas: <see cref="InstanceId"/> is chosen by the host process once and
/// sent with every announcement, so a reconnection is told from a second replica; a host that sends none
/// is told apart by its connection. <see cref="Origin"/> says where the host runs (machine and process),
/// for people to read: untrusted text, never a ground for a decision. <see cref="DataPlaneClientId"/> is the
/// TransportR client the host moves a run's bytes with: the coordinator takes it only when that client is
/// registered under the same subject as the connection, and opens every transfer to it.
/// <see cref="DataPlaneProtection"/> is what that client applies to the bytes of its transfers (a word of
/// <see cref="DataPlaneProtections"/>) and <see cref="KeyId"/> the fingerprint of its pre-shared key, never the key: a host that
/// says neither is read as sealing nothing. Both are untrusted text, read through <see cref="DataPlaneProtections"/>.
/// </summary>
public sealed record NodeAnnouncement(
    string Name, string Description, IReadOnlyList<DatasetInfo> Datasets, NodeRole Role,
    IReadOnlyList<BrickInfo> Bricks, IReadOnlyList<string>? Capabilities = null, string? DtpipeVersion = null,
    Guid? InstanceId = null, string? Origin = null, Guid? DataPlaneClientId = null,
    string? DataPlaneProtection = null, string? KeyId = null)
{
    /// <summary>The capability of a host that accepts a fragment written as a job, not only one made of its bricks.</summary>
    public const string RawFragments = "raw-fragments";

    /// <summary>
    /// The capability of a host that says, in each <see cref="BrickInfo.CursorUse"/>, what its brick does with a cursor. Its absence in a
    /// brick of such a host means the brick does nothing with one; from a host that does not name it, the coordinator knows nothing.
    /// </summary>
    public const string BrickCursors = "brick-cursors";

    /// <summary>
    /// The capability of a host whose own configuration lets it send a brick's text when the coordinator asks for it
    /// (<see cref="NodeChannel.ReadBrickText"/>). A host that does not name it, by its configuration or its release, is asked nothing.
    /// </summary>
    public const string BrickTexts = "brick-texts";

    /// <summary>
    /// The capability of a data node that holds a source brick to the contract a launch hands it (<see cref="LaunchRequest.Contracts"/>).
    /// A host that does not name it, by its release or by that of its dtpipe, is handed none and runs the brick as it reads now.
    /// </summary>
    public const string LaunchContracts = "launch-contracts";

    public bool Offers(string capability) => Capabilities?.Contains(capability, StringComparer.Ordinal) == true;
}

/// <summary>
/// The words <see cref="NodeAnnouncement.DataPlaneProtection"/> carries, by what a node's client does to the bytes of its transfers,
/// and how the coordinator reads what a host sent. A node writes one of the words; the coordinator reads any other text, and an
/// absent one, as <see cref="None"/>, so an announcement never makes it believe in more protection than it can name.
/// </summary>
public static class DataPlaneProtections
{
    /// <summary>The transfers cross in clear.</summary>
    public const string None = "none";

    /// <summary>Every batch is sealed, with no pre-shared key: it protects against whoever reads the path, not against a hub that rewrites it.</summary>
    public const string Encrypted = "encrypted";

    /// <summary>Every batch is sealed with a pre-shared key, the node's own configuration or a provider of its host.</summary>
    public const string EncryptedPsk = "encrypted-psk";

    /// <summary>The length of a key id: the hexadecimal of eight bytes.</summary>
    public const int KeyIdLength = 16;

    /// <summary>The level <paramref name="word"/> names, or <see cref="None"/> when it is absent or no word of this class.</summary>
    public static string Read(string? word) => word switch
    {
        Encrypted => Encrypted,
        EncryptedPsk => EncryptedPsk,
        _ => None,
    };

    /// <summary>
    /// <paramref name="word"/> when it is one of this class's words, otherwise null. Unlike <see cref="Read"/>, an absent or foreign text is never
    /// <see cref="None"/>: what a replica reports of a transfer it carried is a level or it is unknown.
    /// </summary>
    public static string? Known(string? word) => word switch
    {
        None => None,
        Encrypted => Encrypted,
        EncryptedPsk => EncryptedPsk,
        _ => null,
    };

    /// <summary>
    /// The key id <paramref name="keyId"/> states for <paramref name="level"/>, or null: only <see cref="EncryptedPsk"/> carries one,
    /// and only a text of <see cref="KeyIdLength"/> lowercase hexadecimal characters is an id. A host with a key per pair announces none.
    /// </summary>
    public static string? ReadKeyId(string level, string? keyId) =>
        level == EncryptedPsk && keyId is { Length: KeyIdLength } && keyId.All(c => c is (>= '0' and <= '9') or (>= 'a' and <= 'f')) ? keyId : null;
}

public enum BrickKind { Source, Sink }

public sealed record BrickColumn(string Name, string Type, bool IsNullable);

/// <summary>
/// A read or a write the node's owner preconfigured on one of its databases, as the node announces it: the id, kind, title,
/// description and <see cref="Version"/>, the hash of the declared text taken on the node
/// (<see cref="BrickRules.VersionOf"/>). The announcement carries neither the text, its variables nor its schema; a job
/// references the brick as <c>brick:&lt;node&gt;/&lt;id&gt;</c> and the node composes the branch from its own declarations. The text
/// leaves the node only as the answer to <see cref="NodeChannel.ReadBrickText"/>, from a host that names
/// <see cref="NodeAnnouncement.BrickTexts"/>. A schema
/// depends on the rows, so it is read on demand (<c>PreviewBrick</c>), never announced. <see cref="Parameters"/> is what the brick
/// declares under <c>parameters:</c>, whole: a node announces them so the coordinator can join those of a pipeline's bricks and judge a
/// value before it launches; null for a brick that declares none. <see cref="CursorUse"/> is what the brick does with a cursor
/// (<see cref="BrickRules.CursorOf"/>), read by a host that names <see cref="NodeAnnouncement.BrickCursors"/>: with that capability a null
/// means none, without it a null means the host did not say. It is no part of <see cref="Version"/>, which the text alone gives.
/// </summary>
public sealed record BrickInfo(
    string Id, BrickKind Kind, string Title, string Description, string Version, IReadOnlyList<ParameterInfo>? Parameters = null,
    BrickCursor? CursorUse = null);

/// <summary>The words of <see cref="BrickCursor.Role"/>: a sink brick keeps the highest value of a column, a source brick reads the value a run starts from.</summary>
public static class CursorRoles
{
    public const string Keeps = "keeps";
    public const string Reads = "reads";
}

/// <summary>
/// What a brick does with a cursor, as its node announces it: <see cref="Role"/> is a word of <see cref="CursorRoles"/>, <see cref="Column"/>
/// the column a sink tracks (the value of its <c>cursor:</c> key), <see cref="Default"/> the default of a source's <c>${{cursor://|default}}</c>.
/// Both are as public as the brick's title. Never a <see cref="ParameterInfo.Cursor"/>, which is a parameter's marker.
/// </summary>
public sealed record BrickCursor(string Role, string? Column = null, string? Default = null);

/// <summary>
/// A parameter a brick declares, as the node announces it: <see cref="ParameterDeclaration"/> over the wire. <see cref="Values"/> is the
/// set an <c>enum</c> admits and is null for any other type. The values of an <c>enum</c> are as public as the brick's title.
/// <see cref="Cursor"/> is the declaration's cursor marker, null when it says none: a host that does not send it reads as saying none.
/// </summary>
public sealed record ParameterInfo(string Name, string Type, IReadOnlyList<string>? Values = null, string? Default = null, string? Cursor = null)
{
    /// <summary>The announcement of <paramref name="declaration"/>.</summary>
    public static ParameterInfo Of(ParameterDeclaration declaration) =>
        new(declaration.Name, declaration.Type, declaration.Values.Count == 0 ? null : declaration.Values, declaration.Default, declaration.Cursor);

    /// <summary>The declaration this announcement states, to be judged by <see cref="ParameterValues"/> like one read from a branch.</summary>
    public ParameterDeclaration ToDeclaration() => new(Name, Type, Values ?? [], Default, Cursor);
}

/// <summary>
/// What <c>PreviewBrick</c> answers: CSV text, or why the node could not read it. For a source brick
/// <see cref="Columns"/> are the types of the Arrow the preview was read from, which the CSV cannot carry.
/// </summary>
public sealed record BrickPreview(string? Csv, string? Error, IReadOnlyList<BrickColumn>? Columns = null);

/// <summary>
/// What <c>ReadBrickText</c> answers: the brick's branch as its node declared it, written as YAML (the tree whose canonical text
/// <see cref="BrickInfo.Version"/> hashes, so the text read back gives that version), or why the node will not send it.
/// </summary>
public sealed record BrickText(string? Text, string? Error);

/// <summary>
/// What <c>SampleBrick</c> answers: the source brick's first rows as an Arrow IPC stream, written by
/// the same <c>arrow:-</c> writer its fragment sends the runner, or why the node could not read them.
/// <see cref="Contract"/> is the schema contract that read produced (the JSON of <c>contract-save</c>), absent from a node that
/// does not capture it.
/// </summary>
public sealed record BrickSample(byte[]? Arrow, string? Error, string? Contract = null);

/// <summary>
/// What <c>ObserveBrick</c> answers: <see cref="Contract"/>, the schema contract the source brick produces now (the JSON of
/// <c>contract-save</c>), or <see cref="Error"/>, why the node could not read it. Neither is given for a source that shows no column
/// now, which is no error, nor for a brick a sample run refuses, whose contract is not watched: <see cref="Refused"/> says why.
/// <see cref="TimedOut"/>: time alone ended the read, which was slow or found no place, so its error says nothing of the source.
/// </summary>
public sealed record BrickObservation(string? Contract, string? Error, string? Refused = null, bool TimedOut = false);

/// <summary>
/// What <c>CheckSource</c> answers: <see cref="SourceVerdicts"/> (<c>same</c>, <c>compatible</c>, <c>breaking</c> or <c>unread</c>) and
/// dtpipe's report. <see cref="TimedOut"/>: it is unread for want of time alone, as an observation is
/// (<see cref="BrickObservation.TimedOut"/>).
/// </summary>
public sealed record SourceCheck(string Verdict, string Report, bool TimedOut = false);

/// <summary>The verdicts a node gives a source brick against its pinned contract.</summary>
public static class SourceVerdicts
{
    /// <summary>What it produces now has the structure of the pinned contract; two hashes of one structure differ when two releases wrote them.</summary>
    public const string Same = "same";

    /// <summary>It differs, and still satisfies the consumers of the pinned one (<c>dtpipe contract diff</c>).</summary>
    public const string Compatible = "compatible";

    /// <summary>It differs and breaks them, or differs when the mode accepts no change.</summary>
    public const string Breaking = "breaking";

    /// <summary>The node could not tell: the sample or the comparison failed. Never a verdict on the brick.</summary>
    public const string Unread = "unread";
}

/// <summary>
/// What <c>CheckSink</c> answers: whether the sink brick's target accepts a contract, and dtpipe's report. <see cref="TimedOut"/>: time
/// alone ended the check, as an observation's (<see cref="BrickObservation.TimedOut"/>).
/// </summary>
public sealed record SinkCheck(bool Accepted, string Report, bool TimedOut = false)
{
    /// <summary>
    /// Whether the answer is about the target: accepted, or refused by a finding (<c>error:</c>) of <c>dtpipe contract check</c>. A check
    /// that did not run (a node with no place for it, a command that failed) says nothing of the target.
    /// </summary>
    [JsonIgnore]
    public bool Judged => Accepted || Report.Split('\n').Any(l => l.StartsWith("error:", StringComparison.Ordinal));
}

/// <summary>
/// What <c>ValidateJob</c> asks of a runner: dry-run <see cref="Job"/> over one row per source, each source
/// alias bound to its Arrow sample, each sink alias bound to a throwaway file and its contract saved
/// (<see cref="ContractFile"/>) for the coordinator to send on to the sink's own node.
/// </summary>
public sealed record JobCheck(string Job, IReadOnlyDictionary<string, byte[]> Samples, IReadOnlyList<string> Sinks)
{
    public static string SampleFile(string alias) => alias + ".arrows";

    public static string ContractFile(string alias) => alias + ".contract.json";

    /// <summary>
    /// Whether <paramref name="alias"/> may name a file: a letter first, then letters, digits, <c>_</c> or <c>-</c>. A check
    /// refuses any other, so an alias it pinned is always one.
    /// </summary>
    public static bool NamesAFile(string alias) =>
        alias.Length > 0 && char.IsAsciiLetter(alias[0]) && alias.All(c => char.IsAsciiLetterOrDigit(c) || c is '_' or '-');
}

/// <summary>What <c>ValidateJob</c> answers: whether dtpipe accepts the job, its report when it does not, and each sink's contract by alias.</summary>
public sealed record JobCheckResult(bool Ok, string Report, IReadOnlyDictionary<string, string> Contracts);

public enum FragmentEdgeDirection { Inbound, Outbound }

/// <summary>
/// One frontier of a fragment. Order matters: the first edge of each direction rides the child's
/// stdin or stdout, every further one a named pipe (<c>DtPipe.PipelineNode.EdgeBinding</c>).
/// </summary>
public sealed record FragmentEdge(string Alias, FragmentEdgeDirection Direction);

/// <summary>What a fragment's piece is, in the closed vocabulary a data node composes its job from.</summary>
public enum FragmentUnitKind
{
    /// <summary>The bare inbound end of an edge: <c>input: arrow:-</c>.</summary>
    Inbound,

    /// <summary>A source brick, kept as its owner declared it.</summary>
    Source,

    /// <summary>A source brick that also sends its rows onto an edge: <c>output: arrow:-</c> added.</summary>
    SourceSend,

    /// <summary>A branch that only forwards another branch of the fragment onto an edge: <c>from</c> and <c>output: arrow:-</c>.</summary>
    Relay,

    /// <summary>A sink brick, fed from another branch of the fragment (<see cref="FragmentUnit.From"/>).</summary>
    Sink,
}

/// <summary>
/// One piece of a data node's fragment, named by its brick id: the node builds the job from what its own
/// owner declared, so the coordinator never sends the text of a read or a write. <see cref="Brick"/> is the
/// node's brick id, <see cref="From"/> the key of the piece a relay or a sink reads.
/// </summary>
public sealed record FragmentUnit(string Key, FragmentUnitKind Kind, string? Brick = null, string? From = null);

/// <summary>
/// A fragment as a host is asked to run it, or to say whether it would: the same record for <c>Launch</c>
/// and <c>Check</c>, so a check verifies what a launch will. A fragment for a data node is its
/// <see cref="Units"/>, in order, with the <see cref="Version"/> of the job they compose to
/// (<see cref="FragmentJob"/>): the host composes the job itself and refuses it when its bricks no longer
/// give that version. A runner takes <see cref="Yaml"/>, the job as written.
/// </summary>
public sealed record FragmentSpec(
    string Fragment, string Version, IReadOnlyList<FragmentEdge> Edges,
    IReadOnlyList<FragmentUnit>? Units = null, string? Yaml = null);

/// <summary>
/// What <c>Launch</c> asks: run <see cref="Spec"/> as part of the run <see cref="RunId"/>. <see cref="LaunchToken"/> is
/// minted by the coordinator for this launch alone and returned by the replica in its <c>Exited</c>: it tells the report of
/// this child from the report of an earlier one that held the same run id, fragment and replica. It is no secret.
/// <see cref="Parameters"/> are the values of the parameters the fragment's bricks declare, by name: only those names, and only for a
/// data node's fragment, never a runner's. The node judges each against its own declarations and gives them to the child alone; they
/// are no part of the fragment's version. <see cref="Contracts"/> are, by the key of its unit, what a source brick is held to in this run:
/// sent only to a replica that offers <see cref="NodeAnnouncement.LaunchContracts"/>, and no part of the fragment's version either.
/// </summary>
public sealed record LaunchRequest(
    string RunId, FragmentSpec Spec, string LaunchToken, CursorLaunch? Cursor = null, IReadOnlyDictionary<string, string>? Parameters = null,
    IReadOnlyDictionary<string, ContractLaunch>? Contracts = null);

/// <summary>
/// The schema a source brick is held to in one run: <see cref="Contract"/>, the JSON of <c>contract-save</c>, and <see cref="Rule"/>, a
/// word of <see cref="ContractRules"/>. It is data the node gives its child to compare with, never a text it runs. The contract is the last
/// one its own node observed, and the node then leaves it aside for a brick whose owner says otherwise. <see cref="Unobserved"/>: time ended
/// every observation, so it is the one the binding pins and nothing else guards the run; a node that cannot hold the source to it refuses
/// the launch, unless the brick declares its own schema.
/// </summary>
public sealed record ContractLaunch(string Contract, string Rule, bool Unobserved = false);

/// <summary>The words of <see cref="ContractLaunch.Rule"/>: how far a source may differ from the contract it is held to.</summary>
public static class ContractRules
{
    /// <summary>No difference, the order of the columns aside.</summary>
    public const string Same = "same";

    /// <summary>A difference that breaks no consumer of the contract.</summary>
    public const string Compatible = "compatible";

    /// <summary><paramref name="word"/> when it is one of this class's words, otherwise null.</summary>
    public static string? Known(string? word) => word is Same or Compatible ? word : null;
}

/// <summary>
/// The value a pipeline's kept cursor has when a run starts, for the fragment that holds the source it filters: the node gives it to
/// the fragment's child as the value of <c>${{cursor://|default}}</c>. <see cref="Type"/> is the one the cursor was kept with, and the
/// node refuses a value that is not of it (<see cref="CursorValues.Refusal"/>) before the child sees it.
/// </summary>
public sealed record CursorLaunch(string Column, string Type, string Value);

/// <summary>
/// The highest value a sink branch tracked on its <c>cursor</c> column, as the node read it from the file its child wrote, sent with
/// the fragment's <c>Exited</c>. Only the coordinator decides whether it is kept: when the whole run has succeeded.
/// </summary>
public sealed record CursorReport(string Column, string Type, string Value);

/// <summary>What <c>Launch</c> answers: the child is spawned and its edges can be wired, or why the host refused to run the fragment.</summary>
public sealed record LaunchResult(bool Started, string? Refusal = null);

/// <summary>What <c>Check</c> answers: whether the host would run the fragment, and why not.</summary>
public sealed record FragmentCheck(bool Ok, string? Reason = null);

/// <summary>
/// What <c>Exited</c> carries: how one run of a fragment ended, and the <see cref="LaunchToken"/> of the launch that
/// started the child, copied from its <see cref="LaunchRequest"/>. <see cref="Cursors"/> holds, by sink alias, the cursor each sink branch
/// tracked when the child exited with 0. <see cref="EdgeProtections"/> holds, by edge alias, what the replica's own TransportR client
/// reported it applied to that edge's transfer (a word of <see cref="DataPlaneProtections"/>, never a key or a fingerprint): an edge the
/// client reported nothing of has no entry, and a host that predates the field sends none, so a missing entry means unknown and never
/// the level that seals nothing. Untrusted text, read through <see cref="DataPlaneProtections.Known"/>. <see cref="EdgeFailures"/> holds, by
/// edge alias, the category the replica's client gave the failure of that edge's transfer (a word of <see cref="TransferFailures"/>, never a
/// message): an edge whose transfer did not fail, or failed with no category, has no entry, and a host that predates the field sends none.
/// Untrusted text, read through <see cref="TransferFailures.Known"/>. <see cref="SchemaRefusal"/> is why the child refused a source before its
/// first row, when it did: null for any other end, and from a host that predates the field.
/// </summary>
public sealed record FragmentExit(
    string RunId, string Fragment, int ExitCode, string Origin, string? FirstFault, IReadOnlyDictionary<string, long> RowCounts,
    string? LaunchToken = null, IReadOnlyDictionary<string, CursorReport>? Cursors = null,
    IReadOnlyDictionary<string, string>? EdgeProtections = null, IReadOnlyDictionary<string, string>? EdgeFailures = null,
    SchemaRefusal? SchemaRefusal = null);

/// <summary>
/// A source refused because it no longer has the schema it is held to, one its launch handed (<see cref="LaunchRequest.Contracts"/>) or one
/// its owner declared: the key of the unit that reads it, and what differs, column by column. Names and types, never a value; the node
/// reads it from the file its child wrote, never from the text of an error. <see cref="Rule"/> is the one the launch held the source to
/// (<see cref="ContractLaunch.Rule"/>): null for a schema the brick's own text declares, and from a host that predates the field.
/// </summary>
public sealed record SchemaRefusal(string Brick, IReadOnlyList<SchemaDifference> Differences, string? Rule = null);

/// <summary>One column of a <see cref="SchemaRefusal"/>, and what became of it in one line that names both sides.</summary>
public sealed record SchemaDifference(string Column, string Detail);

/// <summary>
/// The words <see cref="FragmentExit.EdgeFailures"/> carries: the categories TransportR gives a failed transfer, each as the end that saw
/// it names it. A node writes one of them; the coordinator keeps only these words (<see cref="Known"/>), never a message, and a category
/// a later TransportR adds has no word until this class names it.
/// </summary>
public static class TransferFailures
{
    /// <summary>The hub ended the transfer: a teardown, a reaper, a right withdrawn, or a transfer the hub lost.</summary>
    public const string EndedByHub = "EndedByHub";

    /// <summary>The other end gave up and said so.</summary>
    public const string AbandonedByPeer = "AbandonedByPeer";

    /// <summary>On a sender, the receiver acknowledged nothing within the acknowledgement timeout; on a receiver, the transfer did not finish closing within it.</summary>
    public const string AcknowledgementTimedOut = "AcknowledgementTimedOut";

    /// <summary>This end's handle was released before the transfer reached an outcome.</summary>
    public const string HandleReleased = "HandleReleased";

    /// <summary>This end could not turn a batch into bytes, or bytes back into a batch.</summary>
    public const string UndecodableOrUnserializableBatch = "UndecodableOrUnserializableBatch";

    /// <summary>What arrived breaks the wire protocol.</summary>
    public const string ProtocolViolation = "ProtocolViolation";

    /// <summary>A failure TransportR files under no other category.</summary>
    public const string Other = "Other";

    /// <summary>End-to-end encryption refused the transfer at this end: the two ends are set differently, or the stream was altered on its way.</summary>
    public const string EndToEndEncryptionFailed = "EndToEndEncryptionFailed";

    /// <summary><paramref name="word"/> when it is one of this class's words, otherwise null: a text a host sent is a category or nothing.</summary>
    public static string? Known(string? word) => word switch
    {
        EndedByHub or AbandonedByPeer or AcknowledgementTimedOut or HandleReleased or UndecodableOrUnserializableBatch
            or ProtocolViolation or Other or EndToEndEncryptionFailed => word,
        _ => null,
    };
}

/// <summary>
/// The two words <see cref="FragmentExit.Origin"/> carries, each by what it does to the run's verdict. The node writes
/// one of them, and the coordinator reads any word other than <see cref="Remote"/> as <see cref="Local"/>.
/// </summary>
public static class ExitOrigins
{
    /// <summary>The fragment's own fault, which ends the run at once.</summary>
    public const string Local = "Local";

    /// <summary>A consequence: the fragment's transfer failed or was torn down under it, and its peers owe a report within the grace.</summary>
    public const string Remote = "Remote";
}

/// <summary>
/// What <c>Exited</c> answers. <see cref="NotAdmitted"/>: the coordinator did not admit this host for that
/// fragment of that run under that launch token (or the run is over), and a report sent again would be answered the same.
/// <see cref="UnknownConnection"/>: the connection announced nothing the coordinator accepted, so the host
/// keeps its report and sends it once after its next announcement.
/// </summary>
[JsonConverter(typeof(JsonStringEnumConverter<ExitedAck>))]
public enum ExitedAck { Accepted, NotAdmitted, UnknownConnection }

/// <summary>
/// One log line a node forwards. <see cref="Category"/> is the category of the logger that wrote it, which is how the
/// coordinator tells a line of the transport library from any other without reading its message; null when the
/// writer names none. <see cref="RunId"/> is the run of the fragment that wrote the line, as the node that launched it set it
/// (<see cref="LaunchRequest.RunId"/>); null for a line of the node itself or of the coordinator, written outside a run. The
/// coordinator keeps it as the node wrote it, like <see cref="Fragment"/>, and looks no run up per line: the log path is bounded
/// and lossy, so the value is a label for reading and decides nothing.
/// </summary>
public sealed record NodeLogLine(string Node, string? Fragment, string Level, string Message, string? Category = null, string? RunId = null);

/// <summary>What a logger category says about the library that wrote the line.</summary>
public static class LogCategories
{
    /// <summary>The namespace of the transport library: every category a logger of it carries starts with it.</summary>
    private const string TransportNamespace = "TransportR";

    /// <summary>
    /// The category of the transport client's channel to the hub, the one logger of the library whose Information lines a node
    /// shows: the stream of events the hub ends now and then, and the line that says it is back. Without it a node's trace
    /// carries the loss and never the recovery.
    /// </summary>
    public const string TransportChannel = TransportNamespace + ".Client.Internal.ControlChannel";

    public static bool IsTransport(string? category) =>
        category is not null && category.StartsWith(TransportNamespace, StringComparison.Ordinal);
}
