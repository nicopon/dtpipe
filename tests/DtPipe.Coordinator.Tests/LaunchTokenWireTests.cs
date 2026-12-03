using System.Text.Json;
using DtPipe.Coordinator.Contracts;
using Microsoft.AspNetCore.SignalR;
using Xunit;

namespace DtPipe.Coordinator.Tests;

/// <summary>
/// The node channel speaks SignalR's JSON protocol with its default options. An exit that carries no token reads as one
/// with none, which the orchestrator never admits, and a message with a field this version does not know is still read.
/// </summary>
public class LaunchTokenWireTests
{
    private static readonly JsonSerializerOptions Hub = new JsonHubProtocolOptions().PayloadSerializerOptions;

    [Fact]
    public void AnExitThatCarriesNoToken_ReadsWithNone()
    {
        var exit = JsonSerializer.Deserialize<FragmentExit>(
            """{"runId":"r","fragment":"f","exitCode":0,"origin":"Local","firstFault":null,"rowCounts":{}}""", Hub);

        Assert.Equal("r", exit!.RunId);
        Assert.Null(exit.LaunchToken);
    }

    [Fact]
    public void AnExitWithAFieldThisVersionDoesNotKnow_IsRead()
    {
        var exit = JsonSerializer.Deserialize<FragmentExit>(
            """{"runId":"r","fragment":"f","exitCode":0,"origin":"Local","firstFault":null,"rowCounts":{},"launchToken":"t","aLaterField":1}""", Hub);

        Assert.Equal("t", exit!.LaunchToken);
    }

    [Fact]
    public void ALaunchCarryingTheTokenIsWrittenWithIt_AndReadBack()
    {
        var launch = new LaunchRequest("r", new FragmentSpec("f", "v", []), "t");

        var read = JsonSerializer.Deserialize<LaunchRequest>(JsonSerializer.Serialize(launch, Hub), Hub);

        Assert.Equal("t", read!.LaunchToken);
        Assert.Contains("\"launchToken\":\"t\"", JsonSerializer.Serialize(launch, Hub));
    }

    [Fact]
    public void ParameterValuesAndDeclarationsCrossTheWire_AndAnOlderMessageReadsWithNone()
    {
        var launch = new LaunchRequest("r", new FragmentSpec("f", "v", []), "t", Parameters: new Dictionary<string, string> { ["region"] = "EU" });
        var brick = new BrickInfo("b", BrickKind.Source, "B", "", "v1", [new ParameterInfo("region", "enum", ["EU", "US"], "EU")]);

        var readLaunch = JsonSerializer.Deserialize<LaunchRequest>(JsonSerializer.Serialize(launch, Hub), Hub)!;
        var readBrick = JsonSerializer.Deserialize<BrickInfo>(JsonSerializer.Serialize(brick, Hub), Hub)!;
        var older = JsonSerializer.Deserialize<BrickInfo>("""{"id":"b","kind":0,"title":"B","description":"","version":"v1"}""", Hub)!;

        Assert.Equal("EU", readLaunch.Parameters!["region"]);
        var declared = Assert.Single(readBrick.Parameters!);
        Assert.Equal(("region", "enum", "EU,US", "EU"), (declared.Name, declared.Type, string.Join(',', declared.Values!), declared.Default));
        Assert.Null(older.Parameters);
    }
}
