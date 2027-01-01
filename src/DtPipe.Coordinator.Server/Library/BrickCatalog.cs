using DtPipe.Coordinator.Contracts;
using DtPipe.Coordinator.Server.Nodes;
using DtPipe.Jobs;
using DtPipe.Jobs.Coordinator;
using YamlDotNet.RepresentationModel;

namespace DtPipe.Coordinator.Server.Library;

/// <summary>
/// One brick as the page sees it. <see cref="Key"/> is <c>node/id</c>; <see cref="Yaml"/> is the reference a job makes to it;
/// <see cref="Version"/> is the hash its node took of the brick's canonical branch, so it changes exactly when what dtpipe
/// would run changes. <see cref="Parameters"/> is what its node announced of its declaration, null for a brick that declares none.
/// <see cref="CursorUse"/> is what the node announced of the brick's cursor, <see cref="CursorStates.Unknown"/> when its host does not offer
/// <see cref="NodeAnnouncement.BrickCursors"/>; it comes from the same announcement as the rest, the node's reference replica's.
/// </summary>
public sealed record BrickView(
    string Key, string Node, string Id, BrickKind Kind, string Title, string Description, string Yaml, string Version, bool Online,
    IReadOnlyList<ParameterInfo>? Parameters = null, CursorUseView? CursorUse = null);

/// <summary>
/// Every brick the nodes announce, by its reference: a job names a brick by node and id (<c>brick:&lt;node&gt;/&lt;id&gt;</c>), and a brick its
/// owner changed has another version, which stops the pipelines checked against the old one. A node announces no text, so there is
/// none to match. The node's name and whether it is online are read from the inventory at every call.
/// </summary>
public sealed class BrickCatalog(NodeInventory inventory)
{
    private sealed record Resolved(BrickView View, YamlMappingNode Branch);

    public IReadOnlyList<BrickView> List() => Resolve().Select(r => r.View).ToList();

    /// <summary>Every brick as <c>dtpipe studio</c> reads it: what it is called, its version and the parameters it declares, never its text.</summary>
    public IReadOnlyList<CatalogBrick> Catalog() => Resolve().Select(r => new CatalogBrick(
        r.View.Key, r.View.Node, r.View.Id, KindOf(r.View.Kind), r.View.Title, r.View.Description, r.View.Version, r.View.Online,
        r.View.Parameters?.Select(p => p.ToDeclaration()).ToList(), r.View.CursorUse)).ToList();

    public static string KindOf(BrickKind kind) => kind == BrickKind.Sink ? StepKinds.Sink : StepKinds.Source;

    public BrickView? Find(string key) => Resolve().FirstOrDefault(r => r.View.Key == key)?.View;

    /// <summary>
    /// What the refusal of a brick <paramref name="node"/> does not offer adds to its name <paramref name="id"/>: the bricks of that node, of
    /// <paramref name="kind"/> when the refusal knows it, whose name differs by its case or by a <c>-read</c> or <c>-write</c> at its end alone. A
    /// node image that is given one thing to read and write offers a brick for each side, named so, and none under the bare name.
    /// Empty when there is none.
    /// </summary>
    public string DidYouMean(string node, string? id, BrickKind? kind = null)
    {
        var near = List().Where(b => b.Node == node && (kind is null || b.Kind == kind) && string.Equals(Stem(b.Id), Stem(id), StringComparison.OrdinalIgnoreCase))
            .Select(b => $"'{b.Id}'").Order(StringComparer.Ordinal).ToList();
        return near.Count == 0 ? "" : $" (did you mean {string.Join(" or ", near)}?)";
    }

    private static string? Stem(string? id) => id switch
    {
        not null when id.EndsWith("-read", StringComparison.OrdinalIgnoreCase) => id[..^"-read".Length],
        not null when id.EndsWith("-write", StringComparison.OrdinalIgnoreCase) => id[..^"-write".Length],
        _ => id,
    };

    /// <summary>The reference a job makes to <paramref name="brick"/>: all the coordinator holds of the branch a node composes for it.</summary>
    public YamlMappingNode BranchOf(BrickView brick) => JobYaml.CloneBranch(Resolve().First(r => r.View.Key == brick.Key).Branch);

    /// <summary>Exposes this catalog as <see cref="IBrickLookup"/> for <see cref="DesignService.Decompose"/>.</summary>
    public IBrickLookup AsLookup() => new CatalogLookup(Resolve());

    private sealed class CatalogLookup : IBrickLookup
    {
        private readonly Dictionary<string, Resolved> _byKey = new(StringComparer.Ordinal);

        public CatalogLookup(List<Resolved> snapshot)
        {
            foreach (var entry in snapshot) _byKey.TryAdd(entry.View.Key, entry);
        }

        public DesignBrick? Find(string key) => _byKey.TryGetValue(key, out var entry)
            ? new DesignBrick(entry.View.Key, KindOf(entry.View.Kind), entry.View.Node, entry.View.Version, entry.View.Title, entry.View.Online)
            : null;

        public YamlMappingNode BranchOf(DesignBrick brick) => _byKey.TryGetValue(brick.Key, out var entry)
            ? JobYaml.CloneBranch(entry.Branch)
            : throw new InvalidOperationException($"No brick '{brick.Key}' is on offer.");

        public DesignBrick? Match(YamlMappingNode branch) =>
            BrickRef.Of("_", branch) is { } r && Find(r.Key) is { } brick
            && brick.Kind == (r.IsSink ? StepKinds.Sink : StepKinds.Source)
                ? brick
                : null;
    }

    private List<Resolved> Resolve()
    {
        var resolved = new List<Resolved>();
        foreach (var node in inventory.Snapshot())
        {
            foreach (var brick in node.Bricks)
            {
                if (string.IsNullOrWhiteSpace(brick.Version)) continue;
                // A brick is read as the reference a job makes to it, which names the node as it is called now.
                var branch = ReferenceTo(node.Name, brick);
                resolved.Add(new Resolved(
                    new BrickView($"{node.Name}/{brick.Id}", node.Name, brick.Id, brick.Kind, brick.Title, brick.Description,
                        JobYaml.Serialize(branch), brick.Version, node.Online, brick.Parameters, CursorUseOf(node, brick)),
                    branch));
            }
        }
        return resolved;
    }

    /// <summary>
    /// What <paramref name="brick"/> does with a cursor as <paramref name="node"/> announced it. A host that does not offer the capability said
    /// nothing, so the state is unknown; one that does offers a brick with no cursor as none, and a role this release does not know stays
    /// unknown rather than none.
    /// </summary>
    private static CursorUseView CursorUseOf(NodeView node, BrickInfo brick) => node.Capabilities.Contains(NodeAnnouncement.BrickCursors, StringComparer.Ordinal)
        ? brick.CursorUse switch
        {
            null => new CursorUseView(CursorStates.None),
            { Role: CursorRoles.Keeps } c => new CursorUseView(CursorStates.Keeps, Column: c.Column),
            { Role: CursorRoles.Reads } c => new CursorUseView(CursorStates.Reads, Default: c.Default),
            _ => new CursorUseView(CursorStates.Unknown),
        }
        : new CursorUseView(CursorStates.Unknown);

    private static YamlMappingNode ReferenceTo(string node, BrickInfo brick) => BrickRef.Branch(node, brick.Id, brick.Kind == BrickKind.Sink);
}
