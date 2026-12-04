using System.Net;
using DtPipe.Coordinator.Contracts;
using DtPipe.Coordinator.Server.Access;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace DtPipe.Coordinator.Server.Tests;

/// <summary>
/// How often a monitor may read the runs: every request admitted to <c>/health/runs</c> and <c>/health/runs/{id}</c> counts, per
/// identity, in windows of a minute that the test's clock moves, never a real wait.
/// </summary>
public sealed class MonitorRunLimitsTests : IDisposable
{
    private readonly FakeTimeProvider _time = new();
    private readonly CoordinatorHost _host;
    private static CancellationToken Ct => TestContext.Current.CancellationToken;
    private static int Allowed => CoordinatorServerOptions.DefaultMonitorRunsPerMinute;

    public MonitorRunLimitsTests() => _host = new CoordinatorHost(replace: services =>
        services.AddSingleton(provider => new MonitorRunLimits(provider.GetRequiredService<CoordinatorServerOptions>().MonitorRunsPerMinute, _time)));

    public void Dispose() => _host.Dispose();

    private HttpClient Monitor(string id)
    {
        _host.Services.GetRequiredService<RightsStore>().AddIdentity(new Identity(id, "", "", [], Kind: IdentityKinds.Monitor));
        return _host.Bearer(CoordinatorHost.Service(id));
    }

    private static async Task<HttpStatusCode> ReadAsync(HttpClient client, string path = "/health/runs")
    {
        using var response = await client.GetAsync(path, Ct);
        return response.StatusCode;
    }

    [Fact]
    public async Task The_Request_Past_The_Limit_Is_Refused_With_A_Wait_And_The_Next_Minute_Starts_Again()
    {
        var watch = Monitor("watch");
        for (var i = 0; i < Allowed; i++) Assert.Equal(HttpStatusCode.OK, await ReadAsync(watch));

        _time.Advance(TimeSpan.FromSeconds(20));
        using var refused = await watch.GetAsync("/health/runs", Ct);
        var body = await refused.Content.ReadAsStringAsync(Ct);

        Assert.Equal(HttpStatusCode.TooManyRequests, refused.StatusCode);
        Assert.Equal("40", Assert.Single(refused.Headers.GetValues("Retry-After")));
        Assert.Equal("no-store", refused.Headers.CacheControl?.ToString());
        Assert.Contains("Coordinator:Health:MonitorRunsPerMinute", body);
        Assert.Contains($"{Allowed} a minute", body);
        Assert.DoesNotContain("watch", body);

        _time.Advance(TimeSpan.FromSeconds(40));
        Assert.Equal(HttpStatusCode.OK, await ReadAsync(watch));
    }

    [Fact]
    public async Task Another_Monitor_Is_Not_Held_By_A_Spent_Window()
    {
        var busy = Monitor("busy");
        var calm = Monitor("calm");
        for (var i = 0; i < Allowed; i++) await ReadAsync(busy);

        Assert.Equal(HttpStatusCode.TooManyRequests, await ReadAsync(busy));
        Assert.Equal(HttpStatusCode.OK, await ReadAsync(calm));
    }

    [Fact]
    public async Task The_List_And_One_Run_Share_The_Count_And_An_Admitted_Request_Counts_Whatever_It_Is_Answered()
    {
        var watch = Monitor("watch");
        for (var i = 0; i < Allowed; i++)
            Assert.Equal(i % 2 == 0 ? HttpStatusCode.OK : HttpStatusCode.NotFound, await ReadAsync(watch, i % 2 == 0 ? "/health/runs" : "/health/runs/run-99"));

        Assert.Equal(HttpStatusCode.TooManyRequests, await ReadAsync(watch, "/health/runs/run-99"));
        Assert.Equal(HttpStatusCode.TooManyRequests, await ReadAsync(watch));
    }

    [Fact]
    public async Task The_Pipelines_Route_Is_Not_Counted_And_Is_Never_Refused()
    {
        var watch = Monitor("watch");
        for (var i = 0; i < Allowed * 2; i++) Assert.Equal(HttpStatusCode.OK, await ReadAsync(watch, "/health/pipelines"));

        for (var i = 0; i < Allowed; i++) Assert.Equal(HttpStatusCode.OK, await ReadAsync(watch));
        Assert.Equal(HttpStatusCode.TooManyRequests, await ReadAsync(watch));
        Assert.Equal(HttpStatusCode.OK, await ReadAsync(watch, "/health/pipelines"));
    }

    [Theory]
    [InlineData("0")]
    [InlineData("-1")]
    [InlineData("6001")]
    [InlineData("often")]
    [InlineData("2.5")]
    public void A_Limit_Out_Of_Bounds_Or_Unreadable_Stops_The_Start_Naming_The_Setting_And_The_Range(string given)
    {
        static CoordinatorServerOptions Read(string? limit) => CoordinatorServerOptions.FromConfiguration(
            new Microsoft.Extensions.Configuration.ConfigurationBuilder().AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["Coordinator:Authority"] = "http://idp", ["Coordinator:Ui:ClientSecret"] = "x", ["Coordinator:Health:MonitorRunsPerMinute"] = limit,
            }).Build());

        var failure = Assert.Throws<InvalidOperationException>(() => Read(given));

        Assert.Contains("Coordinator:Health:MonitorRunsPerMinute must be a whole number from 1 to 6000", failure.Message);
        Assert.Equal(6000, Read("6000").MonitorRunsPerMinute);
        Assert.Equal(1, Read("1").MonitorRunsPerMinute);
        Assert.Equal(30, Read(null).MonitorRunsPerMinute);
    }
}
