using System;
using System.Linq;
using System.Reflection;
using DtPipe.Cli.Mcp;
using ModelContextProtocol.Server;
using Xunit;

namespace DtPipe.Tests.Unit.Cli;

/// <summary>
/// The instructions are the only frame a plain MCP client gets, and they are hand-written — the one
/// place in this server that names tools without reflecting on them. That is the shape CLAUDE.md
/// calls stale the day something is renamed, so the names are checked against the live catalogue
/// here rather than trusted.
/// </summary>
public class McpServerInstructionsTests
{
    private static string[] Catalogue() =>
        typeof(DtPipeMcpTools)
            .GetMethods(BindingFlags.Public | BindingFlags.Instance | BindingFlags.DeclaredOnly)
            .Select(m => m.GetCustomAttribute<McpServerToolAttribute>()?.Name)
            .Where(n => !string.IsNullOrEmpty(n))
            .Select(n => n!)
            .ToArray();

    [Fact]
    public void Every_Tool_Named_In_The_Instructions_Exists()
    {
        var catalogue = Catalogue();
        Assert.NotEmpty(catalogue);

        var missing = McpServerInstructions.ToolsNamed
            .Where(n => !catalogue.Contains(n, StringComparer.OrdinalIgnoreCase))
            .ToArray();

        Assert.True(missing.Length == 0,
            $"The server instructions name tools the catalogue no longer has: {string.Join(", ", missing)}");
    }

    /// <summary>
    /// The declared list is what the check above runs on, so a name added to the text and not to
    /// the list would be unchecked — which is the drift, one level up.
    /// </summary>
    [Fact]
    public void The_Declared_List_Covers_Every_Name_Quoted_In_The_Text()
    {
        var quoted = System.Text.RegularExpressions.Regex
            .Matches(McpServerInstructions.Text, @"'([a-z][a-z0-9-]+)'")
            .Select(m => m.Groups[1].Value)
            .Distinct(StringComparer.OrdinalIgnoreCase)
            .ToArray();

        var undeclared = quoted
            .Where(q => !McpServerInstructions.ToolsNamed.Contains(q, StringComparer.OrdinalIgnoreCase))
            .ToArray();

        Assert.True(undeclared.Length == 0,
            $"Quoted in the instructions but absent from ToolsNamed: {string.Join(", ", undeclared)}");
    }

    /// <summary>
    /// The protocol asks these instructions not to duplicate what tool descriptions already carry,
    /// and 'help' owns the job shape. A YAML skeleton pasted here is the second copy that rots.
    /// </summary>
    [Fact]
    public void The_Instructions_Do_Not_Restate_The_Job_Shape()
    {
        Assert.DoesNotContain("provider-options:", McpServerInstructions.Text, StringComparison.Ordinal);
        Assert.DoesNotContain("transformers:", McpServerInstructions.Text, StringComparison.Ordinal);
    }

    [Fact]
    public void The_Instructions_Are_Sent_Trimmed_And_Not_Empty()
    {
        var built = McpServerInstructions.Build();

        Assert.False(string.IsNullOrWhiteSpace(built));
        Assert.Equal(built.TrimEnd(), built);
    }

    /// <summary>
    /// The instructions and <c>help</c> are served by <c>dtpipe mcp</c>, which has none of the studio's tools: a name of one
    /// would send a model to a tool its host does not offer.
    /// </summary>
    [Fact]
    public void No_Tool_Of_The_Studio_Is_Named_In_What_Every_Host_Serves()
    {
        var help = new McpHelpService([], [], [], []).GetGeneralHelp();
        var studio = DtPipe.Cli.Studio.StudioAgentTools.Definitions.Select(t => t.Name).ToArray();

        Assert.NotEmpty(studio);
        foreach (var name in studio)
        {
            Assert.DoesNotContain(name, McpServerInstructions.ToolsNamed, StringComparer.OrdinalIgnoreCase);
            Assert.DoesNotContain(name, McpServerInstructions.Text, StringComparison.Ordinal);
            Assert.DoesNotContain(name, help, StringComparison.Ordinal);
        }
    }

    /// <summary>
    /// A model that has not tried a distributed call yet learns here that only the person opens a coordinator, by restarting the
    /// server with both options. The form of a brick stays <c>help</c>'s, so no node or brick is named.
    /// </summary>
    [Fact]
    public void The_Instructions_Say_Only_The_Person_Opens_A_Coordinator_And_Name_No_Brick()
    {
        var text = System.Text.RegularExpressions.Regex.Replace(McpServerInstructions.Text, @"\s+", " ");

        Assert.Contains("--coordinator", text, StringComparison.Ordinal);
        Assert.Contains("--key", text, StringComparison.Ordinal);
        Assert.Contains("only the person can restart the server, never you", text, StringComparison.Ordinal);
        Assert.DoesNotContain(DtPipe.Jobs.BrickRef.Scheme, text, StringComparison.Ordinal);
    }

    /// <summary>The shape of a brick reference is in <c>help</c>, written from the scheme the engine's neighbours read.</summary>
    [Fact]
    public void Help_Says_The_Form_Of_A_Brick_Reference_In_A_Source_And_A_Sink()
    {
        var help = new McpHelpService([], [], [], []).GetGeneralHelp();
        var form = DtPipe.Jobs.BrickRef.Format("<node>", "<brick>");

        Assert.Contains($"input: {form}", help, StringComparison.Ordinal);
        Assert.Contains($"output: {form}", help, StringComparison.Ordinal);
        Assert.Contains("'from'", help, StringComparison.Ordinal);
    }
}
