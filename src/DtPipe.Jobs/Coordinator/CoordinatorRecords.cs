using System.Text.Json;
using System.Text.Json.Serialization;

namespace DtPipe.Jobs.Coordinator;

/// <summary>
/// The coordinator's protected resource metadata (RFC 9728), with what a studio needs besides:
/// the contract it speaks, the provider's client a studio signs people in with, absent when the
/// coordinator accepts no studio, and the ways a person signs in there (<see cref="Auth"/>, among <see cref="PersonAuth"/>). Its names are the
/// RFC's, in snake case.
/// </summary>
public sealed record ResourceMetadata(
    [property: JsonPropertyName("resource")] string Resource,
    [property: JsonPropertyName("authorization_servers")] IReadOnlyList<string> AuthorizationServers,
    [property: JsonPropertyName("bearer_methods_supported")] IReadOnlyList<string> BearerMethodsSupported,
    [property: JsonPropertyName("dtpipe_contract")] int DtpipeContract,
    [property: JsonPropertyName("dtpipe_studio_client_id"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    string? StudioClientId = null,
    [property: JsonPropertyName("dtpipe_auth"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    IReadOnlyList<string>? Auth = null);

/// <summary>The ways a person signs in to a coordinator, as its metadata lists them (<see cref="ResourceMetadata.Auth"/>).</summary>
public static class PersonAuth
{
    /// <summary>Through the external identity provider, the first of the authorization servers.</summary>
    public const string Idp = "idp";

    /// <summary>With a key the coordinator made for the person, exchanged at the authorization server that is the coordinator's own address.</summary>
    public const string Key = "key";
}

/// <summary>Who a signed-in person is, and the roles the coordinator's configuration gives them.</summary>
public sealed record CoordinatorMe(string? Name, string? Email, IReadOnlyList<string> Roles);

/// <summary>
/// A node as the studio sees it: <see cref="Role"/> is <c>data</c> or <c>runner</c>. <see cref="Groups"/> are the groups the rights give
/// the node, the ones a reader already sees on the nodes' route; absent or null, which a coordinator that does not send them leaves,
/// reads as none known.
/// </summary>
public sealed record CatalogNode(string Name, bool Online, string Role, string? DtpipeVersion, IReadOnlyList<string>? Groups = null);

public sealed record CatalogColumn(string Name, string Type, bool IsNullable);

/// <summary>
/// One brick of the catalog. <see cref="Kind"/> is <see cref="StepKinds.Source"/> or <see cref="StepKinds.Sink"/>; the reference
/// a job makes to the brick follows from its node, id and kind (<see cref="BrickRef.Branch"/>), and the catalog never holds the
/// text its node declares, nor a schema, which depends on the rows a source reads: <see cref="CoordinatorApi.Preview"/> reads them
/// when a person looks at the brick. The text reaches no studio: a designer reads it on the coordinator's own pages, from a node
/// whose host sends it, through a route that is no part of this contract. <see cref="Version"/> is the coordinator's, which changes exactly when what dtpipe would run does.
/// <see cref="Parameters"/> is the declaration its node announced, null for a brick that declares none: a branch that references
/// the brick declares nothing, so the studio reads its parameters here, and a coordinator that sends none gives it none.
/// <see cref="CursorUse"/> is what its node announced of the brick's cursor; absent or null, which a coordinator that does not send it leaves, reads as
/// <see cref="CursorStates.Unknown"/>, never as none: <see cref="CursorStates.None"/> is a state a coordinator states.
/// </summary>
public sealed record CatalogBrick(
    string Key, string Node, string Id, string Kind, string Title, string Description, string Version, bool Online,
    IReadOnlyList<ParameterDeclaration>? Parameters = null, CursorUseView? CursorUse = null);

/// <summary>The states of <see cref="CursorUseView.State"/>.</summary>
public static class CursorStates
{
    /// <summary>The brick's node says it does nothing with a cursor.</summary>
    public const string None = "none";

    /// <summary>A sink brick keeps the highest value of <see cref="CursorUseView.Column"/>.</summary>
    public const string Keeps = "keeps";

    /// <summary>A source brick reads the value a run starts from, <see cref="CursorUseView.Default"/> when none is kept.</summary>
    public const string Reads = "reads";

    /// <summary>Its node does not say (a host of another release): neither a cursor nor the lack of one.</summary>
    public const string Unknown = "unknown";
}

/// <summary>
/// What a brick does with a cursor, as its node announced it: <see cref="State"/> is a word of <see cref="CursorStates"/>, <see cref="Column"/> the
/// column of a sink that keeps one, <see cref="Default"/> the default of a source that reads one. Not a parameter's <c>cursor</c> marker
/// (<see cref="ParameterDeclaration.Cursor"/>), which is its own field.
/// </summary>
public sealed record CursorUseView(string State, string? Column = null, string? Default = null);

/// <summary>
/// The first rows of a brick, read by its node when a person looks at it: <see cref="Csv"/> holds them and
/// <see cref="Columns"/> the types of the Arrow they were read from.
/// </summary>
public sealed record BrickPreviewView(string? Csv, IReadOnlyList<CatalogColumn>? Columns);

/// <summary>
/// The body, optional, of a brick's preview and of its sample: the values a person chose for the brick's parameters, name to value.
/// The coordinator judges none of them: the brick's node does, against its own declaration, and reads nothing when one is refused.
/// Without a body, or without values, the node reads the defaults.
/// </summary>
public sealed record BrickReadRequest(IReadOnlyDictionary<string, string>? Parameters = null);

public sealed record BrickCatalogView(IReadOnlyList<CatalogNode> Nodes, IReadOnlyList<CatalogBrick> Bricks);

/// <summary>A job whose top-level branches are to be recognised, as <see cref="JobYaml.Serialize"/> writes it.</summary>
public sealed record RecognizeRequest(string Job);

/// <summary>
/// What a branch is, by brick key: <see cref="Match"/> is the brick a reference names (<c>input: brick:&lt;node&gt;/&lt;id&gt;</c> or
/// <c>output: brick:&lt;node&gt;/&lt;id&gt;</c>) when the catalog offers it in that direction, null for any other branch.
/// The reference names its node, so the answer holds nothing more. The coordinator decides; the studio only reads the answer back.
/// </summary>
public sealed record Recognition(string? Match);

/// <summary>What each top-level branch of the job is, by alias.</summary>
public sealed record RecognizeResponse(IReadOnlyDictionary<string, Recognition> Branches);

/// <summary>A job whose edges the coordinator is asked to judge, as <see cref="JobYaml.Serialize"/> writes it. It need not be in the library.</summary>
public sealed record EdgeProtectionsRequest(string Job);

/// <summary>
/// What the connected replicas say of one edge of a job, in the coordinator's words. <see cref="Protection"/> is the level the edge
/// would be held at and <see cref="Refusal"/> the sentence that says why no pair of its ends' replicas joins; an edge with neither is
/// unknown, never in clear. The studio reads them and compares nothing.
/// </summary>
public sealed record EdgeProtectionView(string ProducerFragment, string ConsumerFragment, string? Protection, string? Refusal);

/// <summary>
/// The coordinator's judgment of a job's edges as a launch would make it now, nothing kept. <see cref="Refusal"/> is the sentence
/// that says why the plan is not deployable, absent when it is; <see cref="EdgeProtections"/> is empty for a plan the coordinator
/// refuses before it can judge an edge.
/// </summary>
public sealed record EdgeProtectionsResponse(bool Deployable, string? Refusal, IReadOnlyList<EdgeProtectionView> EdgeProtections);

/// <summary>
/// How a binding holds a brick: <see cref="Strict"/> the branch must still be, word for word, the brick it is bound to; the other
/// three let the brick's definition evolve and judge the change against the <see cref="BindingPin"/> a check wrote.
/// <see cref="Contract"/> accepts a change that leaves the schema it produces (or accepts) the same, <see cref="Compatible"/> one that
/// still satisfies its consumers, <see cref="Tolerant"/> any.
/// </summary>
public static class BindingModes
{
    public const string Strict = "strict";
    public const string Contract = "contract";
    public const string Compatible = "compatible";
    public const string Tolerant = "tolerant";

    public static readonly IReadOnlyList<string> All = [Strict, Contract, Compatible, Tolerant];
}

/// <summary>
/// What a check saw of a brick, whatever its binding's mode: <see cref="Version"/> is the brick's version then,
/// <see cref="Contract"/> the schema contract (JSON of <c>contract-save</c>) its source produced, or its sink was handed, and
/// <see cref="Hash"/> the hash that contract states. A source without a column has no contract, and neither has a pin whose contract
/// is not found. Only a check writes a pin; the one a request carries is replaced by the check's.
/// </summary>
public sealed record BindingPin(string Version, string? Contract = null, string? Hash = null)
{
    /// <summary>The pin of a brick read at <paramref name="version"/>, with the contract that read produced; a text that states no hash is no contract.</summary>
    public static BindingPin Of(string version, string? contract) =>
        contract is not null && HashOf(contract) is { } hash ? new BindingPin(version, contract, hash) : new BindingPin(version);

    /// <summary>The hash <paramref name="contract"/> states, or null when it is not a contract.</summary>
    public static string? HashOf(string contract)
    {
        try
        {
            using var document = JsonDocument.Parse(contract);
            return document.RootElement.ValueKind == JsonValueKind.Object && document.RootElement.TryGetProperty("hash", out var value)
                && value.ValueKind == JsonValueKind.String && value.GetString() is { Length: >= 12 } hash ? hash : null;
        }
        catch (JsonException)
        {
            return null;
        }
    }
}

/// <summary>
/// How a brick branch of a pipeline is bound: <see cref="Node"/> is the node it runs on, <see cref="Brick"/> the id of the
/// brick it is on that node (the coordinator resolves it from the job's text when a save leaves it out), <see cref="Mode"/>
/// how the binding is held to it (<see cref="BindingModes.Strict"/> when absent, and a save that names none keeps the one the
/// library holds, <see cref="BindingModes.Compatible"/> for a binding it does not hold yet) and <see cref="Pin"/>, written by the check.
/// </summary>
public sealed record Binding(string Node, string? Brick = null, string? Mode = null, BindingPin? Pin = null);

/// <summary>
/// A job saved into the library, with the message of its commit. <see cref="Bindings"/> binds the brick branches
/// the publisher knows, by alias: each is set, the entries the library already keeps for other aliases stay, and none leaves the
/// bindings as they were.
/// </summary>
public sealed record LibrarySave(string Yaml, string? Message, IReadOnlyDictionary<string, Binding>? Bindings = null);

/// <summary>
/// A save's outcome. <see cref="Commit"/> is the last commit of the pipeline's job, the version a later
/// <c>If-Match</c> names: bindings saved beside it do not change it.
/// <see cref="Deployed"/>: a deployment still runs the version before. <see cref="BindingProblems"/>: why the pipeline's bindings
/// do not hold now, as the library words it.
/// </summary>
public sealed record LibrarySaved(string Id, string? Commit, bool Deployed, IReadOnlyList<string>? BindingProblems = null);

/// <summary>A save refused by its precondition (412), with the pipeline's commit in place, if any.</summary>
public sealed record LibraryConflict(string Error, string? Commit);

/// <summary>
/// A save the designer's check refused (422): nothing was written or committed. <see cref="Report"/> is
/// the check's report, absent when it could not run (no runner or no brick node online).
/// </summary>
public sealed record LibraryRefused(string Error, string? Report);

/// <summary>One pipeline of the library as the studio lists it; <see cref="Commit"/> is the job's version.</summary>
public sealed record LibraryItem(string Id, string? Header, string? Commit);

/// <summary>A pipeline's job as the library holds it, at <see cref="Commit"/>, the version a later <c>If-Match</c> names.</summary>
public sealed record LibraryJob(string Id, string Yaml, string? Commit);

/// <summary>
/// A kept cursor of a library pipeline, as the pages read it: the highest value the sink branch <see cref="Alias"/> tracked on
/// <see cref="Column"/> in the last run that succeeded as a whole under <see cref="Key"/>, kept by <see cref="RunId"/> or set by
/// <see cref="SetBy"/>. A run whose parameters take the values of <see cref="Key"/> starts its source from <see cref="Value"/>.
/// <see cref="Key"/> is the value of each parameter the branch's bricks declare <c>per-value</c>, by name: empty when no parameter keys the
/// cursor, and absent from a coordinator that does not tell it. <see cref="Parameters"/> is another thing: the values the base of the
/// entry keeps of the parameters no marker names, which the next run must give again.
/// </summary>
public sealed record CursorView(
    string Alias, string Column, string Type, string Value, string? RunId, DateTimeOffset UpdatedAt, string? SetBy,
    IReadOnlyDictionary<string, string>? Parameters = null, IReadOnlyDictionary<string, string>? Key = null);

/// <summary>Sets the value of a cursor; <see cref="Type"/> may be left out for a cursor that exists.</summary>
public sealed record CursorSet(string Value, string? Type = null);
