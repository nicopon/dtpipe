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
/// </summary>
public sealed record BrickView(
    string Key, string Node, string Id, BrickKind Kind, string Title, string Description, string Yaml, string Version, bool Online,
    IReadOnlyList<ParameterInfo>? Parameters = null);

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
        r.View.Parameters?.Select(p => p.ToDeclaration()).ToList())).ToList();

    public static string KindOf(BrickKind kind) => kind == BrickKind.Sink ? StepKinds.Sink : StepKinds.Source;

    public BrickView? Find(string key) => Resolve().FirstOrDefault(r => r.View.Key == key)?.View;

    /// <summary>The reference a job makes to <paramref name="brick"/>: all the coordinator holds of the branch a node composes for it.</summary>
    public YamlMappingNode BranchOf(BrickView brick) => JobYaml.CloneBranch(Resolve().First(r => r.View.Key == brick.Key).Branch);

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
                        JobYaml.Serialize(branch), brick.Version, node.Online, brick.Parameters),
                    branch));
            }
        }
        return resolved;
    }

    private static YamlMappingNode ReferenceTo(string node, BrickInfo brick) => BrickRef.Branch(node, brick.Id, brick.Kind == BrickKind.Sink);
}
