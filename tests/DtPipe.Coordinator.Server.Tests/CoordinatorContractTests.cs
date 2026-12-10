using System.Text.Json;
using System.Text.Json.Serialization;
using DtPipe.Jobs;
using DtPipe.Jobs.Coordinator;
using Xunit;

namespace DtPipe.Coordinator.Server.Tests;

/// <summary>
/// The JSON the coordinator writes for the records it shares with <c>dtpipe studio</c>, as the server's
/// own options write it: a deployed studio reads these bytes, so a change here is a new contract. The
/// pages read <c>/api/me</c> too, and its JSON is the one they always read.
/// </summary>
public sealed class CoordinatorContractTests
{
    // What Program.cs configures: ASP.NET Core's web defaults and enumerations as text.
    private static readonly JsonSerializerOptions Server = new(new Microsoft.AspNetCore.Http.Json.JsonOptions().SerializerOptions)
    {
        Converters = { new JsonStringEnumConverter() },
    };

    private static string Write<T>(T value) => JsonSerializer.Serialize(value, Server);

    [Fact]
    public void Me_Keeps_The_Json_The_Pages_Read()
    {
        Assert.Equal("""{"name":"ann","email":"ann@x.test","roles":["designer","reader"]}""",
            Write(new CoordinatorMe("ann", "ann@x.test", ["designer", "reader"])));
    }

    [Fact]
    public void Metadata_Uses_The_Rfc_Names_And_Omits_An_Absent_Client()
    {
        Assert.Equal(
            $$"""{"resource":"http://c.test","authorization_servers":["http://idp.test/","http://c.test"],"bearer_methods_supported":["header"],"dtpipe_contract":{{CoordinatorApi.Contract}},"dtpipe_studio_client_id":"studio","dtpipe_auth":["idp","key"]}""",
            Write(new ResourceMetadata("http://c.test", ["http://idp.test/", "http://c.test"], ["header"], CoordinatorApi.Contract, "studio",
                [PersonAuth.Idp, PersonAuth.Key])));
        Assert.DoesNotContain("dtpipe_studio_client_id", Write(new ResourceMetadata("http://c.test", ["http://idp.test/"], ["header"], 1)));
        Assert.Equal(("idp", "key"), (PersonAuth.Idp, PersonAuth.Key));
    }

    /// <summary>The coordinator makes a key and the studio presents it: both read the client id it names by this one rule.</summary>
    [Theory]
    [InlineData("dtp_alice_0123456789abcdefghijklmnopqrstuvwxyzABCDEFG", "alice")]
    [InlineData("dtp_a-b_0123456789abcdefghijklmnopqrstuvw_yzABCDEFG", "a-b")]
    [InlineData("dtp_Alice_0123456789abcdefghijklmnopqrstuvwxyzABCDEFG", null)]
    [InlineData("dtp__0123456789abcdefghijklmnopqrstuvwxyzABCDEFG", null)]
    [InlineData("dtp_alice-0123456789abcdefghijklmnopqrstuvwxyzABCDEFG", null)]
    [InlineData("dtp_alice_0123456789abcdefghijklmnopqrstuvwxyzABCDEF", null)]
    [InlineData("alice_0123456789abcdefghijklmnopqrstuvwxyzABCDEFG", null)]
    [InlineData(null, null)]
    public void The_Client_Id_Of_A_Key_Reads_From_Its_End(string? key, string? clientId) =>
        Assert.Equal(clientId, CoordinatorApi.ClientIdOfKey(key));

    [Fact]
    public void Catalog_Recognition_And_Library_Records_Keep_Their_Json()
    {
        Assert.Equal(
            """{"nodes":[{"name":"n1","online":true,"role":"data","dtpipeVersion":"1.0.0","groups":["g"]}],"bricks":[{"key":"n1/b","node":"n1","id":"b","kind":"source","title":"B","description":"","version":"0123456789ab","online":true,"parameters":null,"cursorUse":null},{"key":"n1/c","node":"n1","id":"c","kind":"source","title":"C","description":"","version":"0123456789ab","online":true,"parameters":[{"name":"region","type":"enum","values":["EU","US"],"default":"EU","cursor":null}],"cursorUse":null}]}""",
            Write(new BrickCatalogView([new CatalogNode("n1", true, "data", "1.0.0", ["g"])],
                [new CatalogBrick("n1/b", "n1", "b", "source", "B", "", "0123456789ab", true),
                 new CatalogBrick("n1/c", "n1", "c", "source", "C", "", "0123456789ab", true, [new ParameterDeclaration("region", "enum", ["EU", "US"], "EU")])])));
        Assert.Equal("""{"job":"a:\n  input: x\n"}""", Write(new RecognizeRequest("a:\n  input: x\n")));
        Assert.Equal("""{"branches":{"a":{"match":"n1/b"}}}""",
            Write(new RecognizeResponse(new Dictionary<string, Recognition> { ["a"] = new("n1/b") })));
        Assert.Equal("""{"job":"a:\n  input: x\n"}""", Write(new EdgeProtectionsRequest("a:\n  input: x\n")));
        Assert.Equal(
            """{"deployable":false,"refusal":"r","edgeProtections":[{"producerFragment":"p@a","consumerFragment":"p@b","protection":null,"refusal":"edge p@a -> p@b: x."}]}""",
            Write(new EdgeProtectionsResponse(false, "r", [new EdgeProtectionView("p@a", "p@b", null, "edge p@a -> p@b: x.")])));
        Assert.Equal("""{"csv":"id\n1\n","columns":[{"name":"id","type":"int","isNullable":false}]}""",
            Write(new BrickPreviewView("id\n1\n", [new CatalogColumn("id", "int", false)])));
        Assert.Equal("""{"id":"p","commit":"abc","deployed":false,"bindingProblems":null}""", Write(new LibrarySaved("p", "abc", false)));
        Assert.Equal("""{"error":"e","commit":null}""", Write(new LibraryConflict("e", null)));
        Assert.Equal("""{"error":"e","report":"r"}""", Write(new LibraryRefused("e", "r")));
        Assert.Equal("""{"id":"p","header":"H","commit":"abc"}""", Write(new LibraryItem("p", "H", "abc")));
        Assert.Equal("""{"id":"p","yaml":"a: {}","commit":"abc"}""", Write(new LibraryJob("p", "a: {}", "abc")));
        // A body that still carries a layout is read: the field is ignored.
        var save = JsonSerializer.Deserialize<LibrarySave>("""{"yaml":"a: {}","layout":null,"message":"m"}""", Server)!;
        Assert.Equal(("a: {}", "m"), (save.Yaml, save.Message));
    }

    [Theory]
    [InlineData("orders", true)]
    [InlineData("a-1", true)]
    [InlineData("-a", false)]
    [InlineData("Orders", false)]
    [InlineData("orders\n", false)]
    [InlineData("", false)]
    [InlineData(null, false)]
    public void A_Pipeline_Id_Is_Lowercase_Letters_Digits_And_Dashes(string? id, bool valid) =>
        Assert.Equal(valid, CoordinatorApi.IsPipelineId(id));

    [Fact]
    public void A_Brick_Read_Carries_The_Chosen_Values_As_An_Optional_Body_Under_Contract_14()
    {
        // The contract that adds the body of a brick's preview and sample, and the last argument of their node calls.
        Assert.Equal(14, CoordinatorApi.Contract);
        Assert.Equal("""{"parameters":{"country":"BE"}}""",
            JsonSerializer.Serialize(new BrickReadRequest(new Dictionary<string, string> { ["country"] = "BE" }), Server));
        Assert.Null(JsonSerializer.Deserialize<BrickReadRequest>("{}", Server)!.Parameters);
    }

    [Fact]
    public void A_Cursor_Names_The_Key_Of_Its_Entry_Beside_The_Values_Of_Its_Base_Under_Contract_14()
    {
        var at = new DateTimeOffset(2026, 12, 6, 10, 0, 0, TimeSpan.Zero);
        Assert.Equal(
            """{"alias":"snk","column":"id","type":"integer","value":"42","runId":"r1","updatedAt":"2026-12-06T10:00:00+00:00","setBy":null,"parameters":{"since":"2024-01-01"},"key":{"region":"EU"}}""",
            Write(new CursorView("snk", "id", "integer", "42", "r1", at, null,
                new Dictionary<string, string> { ["since"] = "2024-01-01" }, new Dictionary<string, string> { ["region"] = "EU" })));
        Assert.Null(JsonSerializer.Deserialize<CursorView>("""{"alias":"snk","column":"id","type":"integer","value":"42","updatedAt":"2026-12-06T10:00:00+00:00"}""", Server)!.Key);
    }

    [Fact]
    public void A_Cursor_Entry_Is_Named_By_Its_Key_In_The_Query_Of_Its_Route()
    {
        Assert.Equal("/api/library/orders/cursors/snk", CoordinatorApi.Cursor("orders", "snk"));
        Assert.Equal("/api/library/orders/cursors/snk", CoordinatorApi.Cursor("orders", "snk", new Dictionary<string, string>()));
        Assert.Equal(
            "/api/library/orders/cursors/snk?region=EU&zone=a%26b%3Dc",
            CoordinatorApi.Cursor("orders", "snk", new Dictionary<string, string> { ["zone"] = "a&b=c", ["region"] = "EU" }));
    }

    [Fact]
    public void Routes_Escape_What_They_Carry()
    {
        Assert.Equal("/api/bricks/n%2F1/a%20b/sample", CoordinatorApi.Sample("n/1", "a b"));
        Assert.Equal("/api/bricks/n%2F1/a%20b/preview", CoordinatorApi.Preview("n/1", "a b"));
        Assert.Equal("/api/library/orders", CoordinatorApi.Library("orders"));
        Assert.Equal("/api/library", CoordinatorApi.LibraryList);
    }
}
