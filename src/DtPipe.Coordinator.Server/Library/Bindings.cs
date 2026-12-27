using System.Text.Json;
using DtPipe.Coordinator.Contracts;
using DtPipe.Jobs;
using DtPipe.Jobs.Coordinator;

namespace DtPipe.Coordinator.Server.Library;

/// <summary>Why a pipeline's bindings do not hold, as <see cref="BindingProblem.Cause"/>.</summary>
public static class BindingCauses
{

    /// <summary>A binding names a node the coordinator knows no identity for.</summary>
    public const string UnknownNode = "unknown-node";

    /// <summary>A binding names a node that has no connected replica.</summary>
    public const string Offline = "offline";

    /// <summary>A binding names a node that does not offer the brick the branch is.</summary>
    public const string NotOffered = "not-offered";

    /// <summary>A binding names a branch that is no brick: only a brick is bound, and a bound branch never runs on the runner.</summary>
    public const string NotABrick = "not-a-brick";

    /// <summary>A referenced brick is no longer at the version a check pinned.</summary>
    public const string BrickChanged = "brick-changed";

    /// <summary>A binding names a branch the job does not have.</summary>
    public const string NoBranch = "no-branch";


    /// <summary>A binding asks for a mode that is none of <see cref="BindingModes.All"/>.</summary>
    public const string UnsupportedMode = "unsupported-mode";

    /// <summary>No check has pinned a binding yet. A pin without a contract is not that: it is a brick whose schema nothing watches (<see cref="HealthCauses.ContractUnpinned"/>).</summary>
    public const string Unchecked = "unchecked";
}

/// <summary>What a designer's check pinned for an alias: the brick it sampled (by id on the bound node) and what it saw of it.</summary>
public sealed record CheckedPin(string Brick, BindingPin Pin);

/// <summary>
/// One reason a pipeline's bindings do not hold for a job. <see cref="Blocking"/>: the job cannot be deployed
/// as it stands; a node that is only offline does not block, since its replicas come back.
/// </summary>
public sealed record BindingProblem(string Alias, string Cause, string Message, bool Blocking);

/// <summary>
/// Where a pipeline's bricks run: the node and the brick each source or sink branch of its job is bound to, by the branch's
/// alias. The runner is never bound: it is stateless, and every branch that is no brick goes to it. The library keeps the
/// bindings beside the job, in <c>bindings.json</c>: a reference holds only its mode and its pin there, the job says the node and the brick,
/// and the contract a pin names by its hash is a file of its own (<see cref="PipelineLibrary"/>).
/// </summary>
public static class Bindings
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web)
    {
        WriteIndented = true,
        DefaultIgnoreCondition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull,
    };

    /// <summary>
    /// The mode a binding is born in. It is written when the library first holds the binding and never deduced from a binding that names
    /// no mode, which is <see cref="BindingModes.Strict"/> (<see cref="ModeOf"/>): deducing it would change the mode and the hash of a
    /// pipeline that is armed.
    /// </summary>
    public const string NewMode = BindingModes.Compatible;

    /// <summary>The mode of a binding the library holds: <see cref="BindingModes.Strict"/> when it names none.</summary>
    public static string ModeOf(Binding binding) => string.IsNullOrWhiteSpace(binding.Mode) ? BindingModes.Strict : binding.Mode;

    /// <summary>
    /// How far the source of <paramref name="binding"/> may differ, in a run, from the contract its node observed last, a word of
    /// <see cref="ContractRules"/>; null for a mode that refuses nothing.
    /// </summary>
    public static string? RuleOf(Binding binding) => ModeOf(binding) switch
    {
        BindingModes.Strict or BindingModes.Contract => ContractRules.Same,
        BindingModes.Compatible => ContractRules.Compatible,
        _ => null,
    };

    public static bool IsStrict(Binding binding) => ModeOf(binding) == BindingModes.Strict;

    /// <summary>
    /// <paramref name="requested"/> set into <paramref name="held"/>, entry by entry: an alias the request does not name is kept, and
    /// one it names without a mode keeps the mode the library holds for it (a publisher that knows no mode must not turn a
    /// <c>tolerant</c> binding back into <c>strict</c>). A request never brings a pin: only a check writes one, on a save, a bindings save or an arming.
    /// </summary>
    public static Dictionary<string, Binding> Merge(IReadOnlyDictionary<string, Binding> held, IReadOnlyDictionary<string, Binding>? requested)
    {
        var merged = new Dictionary<string, Binding>(held, StringComparer.Ordinal);
        foreach (var (alias, binding) in requested ?? new Dictionary<string, Binding>())
            merged[alias] = binding with { Mode = binding.Mode ?? held.GetValueOrDefault(alias)?.Mode, Pin = null };
        return merged;
    }

    /// <summary>
    /// <paramref name="bindings"/> without the entries of an alias that is no branch of <paramref name="yaml"/>: a job saved over another one
    /// no longer has the branches it dropped or renamed, and a binding kept for one would block every arming (<see cref="BindingCauses.NoBranch"/>).
    /// A job that is not readable prunes nothing.
    /// </summary>
    public static Dictionary<string, Binding> Prune(string yaml, IReadOnlyDictionary<string, Binding> bindings)
    {
        HashSet<string> aliases;
        try { aliases = JobYaml.Branches(JobYaml.Parse(yaml)).Select(b => b.Alias).ToHashSet(StringComparer.Ordinal); }
        catch (Exception) { return new Dictionary<string, Binding>(bindings, StringComparer.Ordinal); }
        return bindings.Where(b => aliases.Contains(b.Key)).ToDictionary(b => b.Key, b => b.Value, StringComparer.Ordinal);
    }

    /// <summary>
    /// <paramref name="bindings"/> as a check leaves them: each of a branch that references a brick is pinned, whatever its mode, at the
    /// version the check sampled and with the contract it saw. A contract the node did not send leaves the version alone. Any other
    /// binding has no pin.
    /// </summary>
    public static Dictionary<string, Binding> Pinned(
        IReadOnlyDictionary<string, Binding> bindings, IReadOnlyDictionary<string, CheckedPin>? pins, IReadOnlySet<string> referenced)
    {
        var pinned = new Dictionary<string, Binding>(StringComparer.Ordinal);
        foreach (var (alias, binding) in bindings)
            pinned[alias] = referenced.Contains(alias) && pins?.GetValueOrDefault(alias) is { } seen
                ? binding with { Brick = seen.Brick, Pin = seen.Pin }
                : binding with { Pin = null };
        return pinned;
    }

    /// <summary>
    /// A binding as <c>bindings.json</c> holds it: its mode written out, and of a pin that states its contract's hash, the hash alone.
    /// A pin with a contract and no hash is the form a library may hold inline, kept as it is until a check pins the brick again.
    /// </summary>
    private static Binding Kept(Binding binding) =>
        binding with { Mode = ModeOf(binding), Pin = binding.Pin is { Hash: not null } pin ? pin with { Contract = null } : binding.Pin };

    /// <summary>The hash of one binding as it is kept, which a verdict cached for it is keyed by.</summary>
    public static string ShaOf(Binding binding) => PipelineLibrary.Sha(JsonSerializer.Serialize(Kept(binding), Json));

    public static string Serialize(IReadOnlyDictionary<string, Binding> bindings) =>
        JsonSerializer.Serialize(
            new SortedDictionary<string, Binding>(bindings.ToDictionary(b => b.Key, b => Kept(b.Value)), StringComparer.Ordinal), Json);

    /// <summary>The hash an armed deployment keeps of the bindings it was armed with; null for none, so no bindings and no file are the same.</summary>
    public static string? Sha(IReadOnlyDictionary<string, Binding> bindings) =>
        bindings.Count == 0 ? null : PipelineLibrary.Sha(Serialize(bindings));
}
