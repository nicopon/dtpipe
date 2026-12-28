namespace DtPipe.Jobs;

/// <summary>
/// A step two of whose inputs come from one branch. The rows of a branch go to all its readers batch by batch, through channels
/// that hold a few batches. A step may read one input to its end before another: the channel of the one that waits fills, stops
/// the branch both come from, and the run never ends. An alias given twice has one channel, which its second reading finds empty.
/// The one writing of the rule, for a job run by one process and for a plan whose fragments run on several nodes: there the edges
/// are the channels, and no fragment holds the whole shape.
/// </summary>
public static class RepeatedReading
{
    /// <summary>
    /// One refusal for each such step of <paramref name="branches"/>, naming it, the nearest branch its inputs share and those
    /// inputs. <c>Reads</c> holds the aliases of <c>from</c>, then of <c>ref</c>; <paramref name="aliases"/> compares two aliases as
    /// the host that runs the branches does, and no two of <paramref name="branches"/> have one alias under it.
    /// </summary>
    public static IEnumerable<string> Refusals(IReadOnlyList<(string Alias, IReadOnlyList<string> Reads)> branches, StringComparer aliases)
    {
        var sources = branches.ToDictionary(b => b.Alias, b => b.Reads, aliases);
        foreach (var (step, reads) in branches)
        {
            var inputs = reads.Select(alias => (Alias: alias, Origins: OriginsOf(alias, sources, aliases))).ToList();
            List<string> ReadingsOf(string origin) =>
                [.. inputs.Where(i => i.Origins.Contains(origin, aliases)).Select(i => $"'{i.Alias}'")];

            var shared = inputs.SelectMany(i => i.Origins).FirstOrDefault(origin => ReadingsOf(origin).Count > 1);
            if (shared is null) continue;

            yield return $"Branch '{step}' reads '{shared}' more than once, as {string.Join(" and ", ReadingsOf(shared))}: "
                       + "a step reads a branch once, since one reading can wait for the other without end. Give the second reading a copy of "
                       + $"'{shared}' under another alias, which opens its source again, or do both in one SQL step over "
                       + $"'{shared}', whose query may read a CTE of it several times.";
        }
    }

    /// <summary><paramref name="alias"/>, then the branches its rows come from, the nearest first.</summary>
    private static List<string> OriginsOf(string alias, Dictionary<string, IReadOnlyList<string>> sources, StringComparer aliases)
    {
        var origins = new List<string> { alias };
        for (var i = 0; i < origins.Count; i++)
        {
            if (!sources.TryGetValue(origins[i], out var upstream)) continue;
            origins.AddRange(upstream.Except(origins, aliases));
        }
        return origins;
    }
}
