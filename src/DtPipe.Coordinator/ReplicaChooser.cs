using DtPipe.Coordinator.Contracts;
using TransportR.Hub;

namespace DtPipe.Coordinator;

/// <summary>
/// Whether a replica may run a fragment. Pure: it reads what a replica announced, what TransportR holds of its data plane
/// client and the protection the deployment requires, and answers with the reason a replica is out, or null when it is in.
/// Whether the replica is connected, and which of the eligible ones a run takes, is the registry's
/// (<see cref="ReplicaRegistry.TryReserve"/>).
/// </summary>
internal static class ReplicaChooser
{
    /// <summary>
    /// Why the replica cannot run <paramref name="spec"/> from what it announced, or null. A fragment made of
    /// bricks needs the versions of the bricks the replica announces to give the version of the plan; a fragment written as a
    /// job needs a replica that runs any fragment or accepts one as written. A replica at another version of a brick
    /// (a rolling update) is out for that fragment, not a reason to refuse the run while another is in.
    /// </summary>
    public static string? CompositionRefusal(FragmentSpec spec, NodeAnnouncement announcement)
    {
        if (spec.Units is not null)
        {
            if (announcement.Role == NodeRole.Runner) return "a runner has no brick to compose a job from.";
            return FragmentJob.VersionRefusal(spec, FragmentJob.VersionsOver(announcement.Bricks));
        }
        if (spec.Yaml is null) return $"{spec.Fragment} carries neither bricks nor a job.";
        if (announcement.Role == NodeRole.Runner || announcement.Offers(NodeAnnouncement.RawFragments)) return null;
        return "this node runs the bricks its owner declared, by id, and takes no job as written.";
    }

    /// <summary>
    /// Why the replica cannot run a fragment one of whose sources nothing was observed of, or null: the contract of its launch is then all that
    /// guards the run (<see cref="ContractLaunch.Unobserved"/>), and a replica that does not take contracts would run it held to nothing.
    /// </summary>
    public static string? ContractRefusal(IReadOnlyDictionary<string, ContractLaunch>? contracts, NodeAnnouncement announcement) =>
        contracts?.FirstOrDefault(c => c.Value.Unobserved) is { Key: { } alias } && !announcement.Offers(NodeAnnouncement.LaunchContracts)
            ? $"the source of '{alias}' could not be read in time, and this replica cannot hold it to a contract: it runs an earlier dtpipe. Update the node."
            : null;

    /// <summary>
    /// Why the replica is out of every fragment, or null: it announces a level of protection of the data plane below the one the
    /// deployment requires (<see cref="AdmissionOptions.RequiredProtection"/>), and says what it does and what is required. A refusal of
    /// eligibility alone: the replica stays connected and listed, since a rolling update passes through it. It judges the level, never a key.
    /// </summary>
    public static string? ProtectionRefusal(ReplicaView replica, string required) =>
        ProtectionPolicy.IsBelow(replica, required) ? $"it {ProtectionPolicy.Shortfall(replica, required)}." : null;

    /// <summary>
    /// Why the replica's TransportR client cannot carry the run's bytes, or null: it announced a client, that client
    /// is registered, still connected, under the subject of the replica's connection, with exactly the groups the
    /// rights give the node today. Closed by default, so a registration written before the rights changed is out until
    /// the client registers again. <paramref name="admitUnbound"/> is a hub that attests no subject: there is no
    /// subject to compare, and groups the caller did not name are not compared.
    /// </summary>
    public static string? DataPlaneRefusal(ReplicaView replica, ClientRegistration? registration, IReadOnlyList<string>? expectedGroups, bool admitUnbound)
    {
        if (replica.DataPlaneClientId is null) return "it announced no data plane client.";
        if (registration is null) return "its data plane client is not registered.";
        if (registration.DisconnectedAtUtc is not null) return "its data plane client is disconnected.";
        if (!admitUnbound && !string.Equals(registration.Subject, replica.Key.Node, StringComparison.Ordinal))
            return "its data plane client is registered under another subject than its connection.";
        if (expectedGroups is { } expected && !registration.Groups.SetEquals(expected))
            return $"its data plane client holds the groups [{string.Join(", ", registration.Groups.Order(StringComparer.Ordinal))}], the node's are [{string.Join(", ", expected.Order(StringComparer.Ordinal))}].";
        return null;
    }
}
