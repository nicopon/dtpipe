using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using DtPipe.Coordinator.Server.Access;
using DtPipe.Coordinator.Server.Cursors;
using DtPipe.Coordinator.Server.Deployments;
using DtPipe.Coordinator.Server.Library;
using DtPipe.Jobs.Coordinator;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Xunit;

namespace DtPipe.Coordinator.Server.Tests;

/// <summary>
/// Who may read and change a pipeline's cursors: whoever sees the pipeline reads the values, the right to launch it resets or sets one,
/// and a service reaches none of it (a token that is not a person's never opens <c>/api</c>, and <c>/service</c> has no cursor route).
/// </summary>
public sealed class CursorRoutesTests : IDisposable
{
    private static readonly JsonSerializerOptions Web = new(JsonSerializerDefaults.Web);
    private static CancellationToken Ct => TestContext.Current.CancellationToken;

    private readonly CoordinatorHost _host = new();
    private readonly CapturedLog _log = new();
    private readonly WebApplicationFactory<Program> _logged;

    public CursorRoutesTests()
    {
        // The host reads its armed deployments when it is built: `billing` is deployed and has no pipeline in the library.
        var armed = new ArmedDeployment("billing", "0123456789abcdef", "job", null, new Dictionary<string, Binding>(), DateTimeOffset.UtcNow, "ann@x.test");
        MemoryDeploymentStore.At(_host.StateDirectory).Save("billing", JsonSerializer.Serialize(armed, Web));
        _logged = _host.WithWebHostBuilder(b => b.ConfigureLogging(l => l.AddProvider(_log).AddFilter<CapturedLog>(null, LogLevel.Trace)));
    }

    public void Dispose()
    {
        _logged.Dispose();
        _host.Dispose();
    }

    private HttpClient As(string email)
    {
        var client = _logged.CreateClient(new WebApplicationFactoryClientOptions { AllowAutoRedirect = false });
        client.DefaultRequestHeaders.Authorization = new("Bearer", CoordinatorHost.Person(email));
        client.DefaultRequestHeaders.Add(CoordinatorApi.CsrfHeader, "1");
        return client;
    }

    private void Keep() => _logged.Services.GetRequiredService<CursorKeeper>().Set("sales", "snk", CursorKeeper.NoKey, "integer", "42", "seed@x.test");

    [Fact]
    public async Task A_Reader_Reads_The_Values_And_Changes_Nothing()
    {
        Keep();
        using var reader = As(CoordinatorHost.Reader);

        using var read = await reader.GetAsync(CoordinatorApi.Cursors("sales"), Ct);
        using var reset = await reader.DeleteAsync(CoordinatorApi.Cursor("sales", "snk"), Ct);
        using var set = await reader.PutAsJsonAsync(CoordinatorApi.Cursor("sales", "snk"), new CursorSet("7"), Web, Ct);

        Assert.Equal(HttpStatusCode.OK, read.StatusCode);
        var cursor = (await read.Content.ReadFromJsonAsync<JsonElement>(Web, Ct))[0];
        Assert.Equal(("snk", "42"), (cursor.GetProperty("alias").GetString(), cursor.GetProperty("value").GetString()));
        Assert.Equal(HttpStatusCode.Forbidden, reset.StatusCode);
        Assert.Equal(HttpStatusCode.Forbidden, set.StatusCode);
        Assert.Equal("42", Assert.Single(_logged.Services.GetRequiredService<CursorKeeper>().Of("sales")).Value);
    }

    [Fact]
    public async Task Whoever_May_Launch_The_Pipeline_Sets_A_Value_Inside_The_Rule_And_Resets_It()
    {
        Keep();
        using var designer = As(CoordinatorHost.Designer);

        using var refused = await designer.PutAsJsonAsync(CoordinatorApi.Cursor("sales", "snk"), new CursorSet("1'; drop table t; --"), Web, Ct);
        using var set = await designer.PutAsJsonAsync(CoordinatorApi.Cursor("sales", "snk"), new CursorSet("57"), Web, Ct);
        using var reset = await designer.DeleteAsync(CoordinatorApi.Cursor("sales", "snk"), Ct);
        using var again = await designer.DeleteAsync(CoordinatorApi.Cursor("sales", "snk"), Ct);

        Assert.Equal(HttpStatusCode.Conflict, refused.StatusCode);
        Assert.Equal(HttpStatusCode.OK, set.StatusCode);
        var kept = await set.Content.ReadFromJsonAsync<JsonElement>(Web, Ct);
        Assert.Equal((CoordinatorHost.Designer, "57"), (kept.GetProperty("setBy").GetString(), kept.GetProperty("value").GetString()));
        Assert.Equal(HttpStatusCode.NoContent, reset.StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, again.StatusCode);
        Assert.Empty(_logged.Services.GetRequiredService<CursorKeeper>().Of("sales"));
        // The log names who changed the cursor and what it held.
        Assert.Contains(_log.Entries, e => e.Contains($"sales/snk was set by {CoordinatorHost.Designer}: 42 -> 57"));
        Assert.Contains(_log.Entries, e => e.Contains($"sales/snk was reset by {CoordinatorHost.Designer}: 57 -> reset"));
    }

    [Fact]
    public async Task A_Value_Of_Another_Type_Than_The_Kept_One_Is_Refused_Until_The_Cursor_Is_Reset()
    {
        Keep();
        using var designer = As(CoordinatorHost.Designer);

        using var retyped = await designer.PutAsJsonAsync(CoordinatorApi.Cursor("sales", "snk"), new CursorSet("0 OR 1", "string"), Web, Ct);

        Assert.Equal(HttpStatusCode.Conflict, retyped.StatusCode);
        Assert.Contains("reset the cursor first", await retyped.Content.ReadAsStringAsync(Ct));
        Assert.Equal(("integer", "42"), (Assert.Single(_logged.Services.GetRequiredService<CursorKeeper>().Of("sales")).Type, "42"));
        using var reset = await designer.DeleteAsync(CoordinatorApi.Cursor("sales", "snk"), Ct);
        using var again = await designer.PutAsJsonAsync(CoordinatorApi.Cursor("sales", "snk"), new CursorSet("abc", "string"), Web, Ct);
        Assert.Equal(HttpStatusCode.NoContent, reset.StatusCode);
        Assert.Equal(HttpStatusCode.OK, again.StatusCode);
    }

    /// <summary>
    /// The listing says, for each pipeline, whether the library holds it and whether it is an orphan: in no library and in no deployment,
    /// so nothing reads its cursor. A pipeline deleted from the library but still deployed is not one.
    /// </summary>
    [Fact]
    public async Task The_Listing_Names_The_Cursors_Of_Every_Pipeline_And_Calls_Orphan_Only_What_Nothing_Reads()
    {
        await _logged.Services.GetRequiredService<PipelineLibrary>().SaveAsync("orders", "a:\n  input: sqlite:x\n", "create", Ct);
        var keeper = _logged.Services.GetRequiredService<CursorKeeper>();
        foreach (var pipeline in new[] { "orders", "billing", "gone" }) keeper.Set(pipeline, "snk", CursorKeeper.NoKey, "integer", "1", "seed@x.test");
        using var reader = As(CoordinatorHost.Reader);

        var listed = await reader.GetFromJsonAsync<JsonElement>("/api/cursors", Web, Ct);

        Assert.Equal(
            [("billing", false, false), ("gone", false, true), ("orders", true, false)],
            listed.EnumerateArray().Select(c => (c.GetProperty("pipeline").GetString(), c.GetProperty("inLibrary").GetBoolean(), c.GetProperty("orphan").GetBoolean())));
        Assert.Equal("snk", listed[0].GetProperty("alias").GetString());
    }

    [Fact]
    public async Task A_Service_Reaches_No_Cursor()
    {
        Keep();
        var rights = _logged.Services.GetRequiredService<RightsStore>();
        rights.AddIdentity(new Identity("cron", "", "", [], Kind: IdentityKinds.Launcher, Pipelines: ["sales"]));
        using var launcher = _logged.CreateClient(new WebApplicationFactoryClientOptions { AllowAutoRedirect = false });
        launcher.DefaultRequestHeaders.Authorization = new("Bearer", CoordinatorHost.Service("cron"));

        using var api = await launcher.GetAsync(CoordinatorApi.Cursors("sales"), Ct);
        using var service = await launcher.GetAsync("/service/cursors", Ct);
        using var serviceRoute = await launcher.GetAsync("/service/library/sales/cursors", Ct);

        Assert.False(api.IsSuccessStatusCode);
        Assert.Equal(HttpStatusCode.NotFound, service.StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, serviceRoute.StatusCode);
    }
}
