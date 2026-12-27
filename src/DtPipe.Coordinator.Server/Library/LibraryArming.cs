using DtPipe.Coordinator.Server.Deployments;
using DtPipe.Jobs;
using DtPipe.Jobs.Coordinator;

namespace DtPipe.Coordinator.Server.Library;

/// <summary>
/// Arms a library pipeline from what the library holds. A reference whose version no check has pinned is
/// <see cref="BindingCauses.Unchecked"/> and blocks the arming, so the arming runs the designer's check for it and writes the pin it
/// finds, in a commit of its own: a pin moves only by a person's act, and arming is one. A pin that exists is never moved here,
/// so a brick that changed since its check (<see cref="BindingCauses.BrickChanged"/>) still waits for a save. One that holds no
/// contract is completed with it, and only that: such a pin blocks nothing, so a check or a write that fails leaves it as it is and
/// the pipeline is armed all the same. The armed commit and bindings are those of the library after the pins are written.
/// </summary>
internal sealed class LibraryArming(
    PipelineLibrary library, DesignValidator validator, DeploymentManager deployments, EventBus bus, ILogger<LibraryArming>? logger = null)
{
    /// <summary>
    /// Whether arming can make a plan deployable: it already is, or the only blocking problems are references no check has
    /// pinned, which arming pins. Any other blocking problem waits for a person.
    /// </summary>
    public static bool Armable(bool deployable, IEnumerable<BindingProblem> problems)
    {
        if (deployable) return true;
        var blocking = problems.Where(p => p.Blocking).ToList();
        return blocking.Count > 0 && blocking.All(p => p.Cause == BindingCauses.Unchecked);
    }

    public async Task<ArmedDeployment> ArmAsync(LibraryDocument doc, string armedBy, CancellationToken ct)
    {
        var id = doc.Id;
        var unpinned = doc.BindingProblems.Where(p => p.Cause == BindingCauses.Unchecked).Select(p => p.Alias).ToHashSet(StringComparer.Ordinal);
        Refuse(id, doc.BindingProblems.Where(p => p.Blocking && !unpinned.Contains(p.Alias)));
        if (unpinned.Count > 0) doc = await PinAsync(doc, unpinned, ct);
        else if (doc.Bindings.Values.Any(b => b.Pin is { Contract: null }))
        {
            try { doc = await PinAsync(doc, unpinned, ct); }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                logger?.LogWarning("'{Pipeline}' is armed with a brick whose contract could not be pinned: {Reason}", id, ShownFailure.Of(ex));
            }
        }
        Refuse(id, doc.BindingProblems.Where(p => p.Blocking));
        var armed = new ArmedDeployment(
            id, doc.Commit!, PipelineLibrary.Sha(doc.Yaml), Bindings.Sha(doc.Bindings), doc.Bindings, DateTimeOffset.UtcNow, armedBy);
        await deployments.ArmAsync(armed, doc.Yaml, ct);
        return armed;
    }

    /// <summary>
    /// The document after a check pinned <paramref name="aliases"/> and completed each pin that holds no contract
    /// (<see cref="Completes"/>): no other entry changes, and nothing is written when the check brought nothing.
    /// </summary>
    private async Task<LibraryDocument> PinAsync(LibraryDocument doc, IReadOnlySet<string> aliases, CancellationToken ct)
    {
        DesignCheck check;
        try { check = await validator.ValidateAsync(doc.Yaml, doc.Bindings, ct); }
        catch (Exception ex) when (ex is not OperationCanceledException) { check = new DesignCheck(false, $"The job is not readable: {ShownFailure.Of(ex)}"); }
        if (!check.Ok) throw new ConflictException($"'{doc.Id}' could not be armed: the coordinator's check refused its job.\n{check.Report}");

        var referenced = BrickReferences.In(doc.Yaml).Keys.ToHashSet(StringComparer.Ordinal);
        var pinned = Bindings.Pinned(doc.Bindings, check.Pins, referenced);
        var bindings = doc.Bindings.ToDictionary(
            b => b.Key, b => aliases.Contains(b.Key) || Completes(b.Value.Pin, pinned[b.Key].Pin) ? pinned[b.Key] : b.Value, StringComparer.Ordinal);
        if (bindings.All(b => b.Value == doc.Bindings[b.Key])) return doc;
        var saved = await library.SaveBindingsAsync(doc.Id, bindings, $"Pin the bricks of {doc.Id} to arm it", ct);
        bus.Publish("library", new { id = doc.Id, commit = saved.Commit });
        return await library.GetAsync(doc.Id, ct) ?? throw new ConflictException($"'{doc.Id}' is not in the library.");
    }

    /// <summary>
    /// Whether <paramref name="seen"/> is <paramref name="held"/> with the contract it lacks: the brick has not moved since, and a pin that
    /// still names its contract's hash takes that contract and no other, which would move the pin.
    /// </summary>
    private static bool Completes(BindingPin? held, BindingPin? seen) =>
        held is { Contract: null } && seen?.Contract is not null && seen.Version == held.Version && (held.Hash is null || held.Hash == seen.Hash);

    private static void Refuse(string id, IEnumerable<BindingProblem> problems)
    {
        if (problems.Select(p => p.Message).ToList() is { Count: > 0 } refused)
            throw new ConflictException($"The bindings of '{id}' do not hold: " + string.Join(" ", refused));
    }
}
