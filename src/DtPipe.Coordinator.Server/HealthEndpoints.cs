using System.Globalization;
using DtPipe.Coordinator.Server.Access;
using DtPipe.Coordinator.Server.Deployments;
using DtPipe.Coordinator.Server.Library;
using DtPipe.Coordinator.Server.Runs;

namespace DtPipe.Coordinator.Server;

/// <summary>
/// What a supervisor asks (<c>/health</c>, a monitor's token, read only) and the pages read the same way (<c>/api/health</c>, a reader's
/// session): both answer from <see cref="PipelineHealth"/>, and HTTP 200 whenever the caller is admitted, the status being in the body.
/// A supervisor also reads the runs (<c>/health/runs</c>): the list and one run, each a <see cref="MonitorRun"/>, and nothing that acts.
/// </summary>
internal static class HealthEndpoints
{
    private const int DefaultRunsPage = 50;
    private const int MaxRunsPage = 100;


    public static void MapHealth(this IEndpointRouteBuilder app, RouteGroupBuilder api)
    {
        var monitor = app.MapGroup("/health").RequireAuthorization(TrustedIdp.Monitor).AddEndpointFilter(NoStore);
        monitor.MapGet("/pipelines", async (PipelineHealth health, CancellationToken ct) => await health.ReadAsync(ct));
        monitor.MapGet("/pipelines/{id}", async (string id, PipelineHealth health, CancellationToken ct) => await health.ReadAsync(id, ct));

        // The runs a supervisor reads, waiting, in flight and over, through the projection that names what it may see (MonitorRun):
        // never a RunView. The page and X-Total-Count come from one snapshot of the queue and the journal.
        monitor.MapGet("/runs", (string? pipeline, string? state, int? limit, DeploymentManager deployments, HttpContext http) =>
        {
            RunState? only = null;
            if (!string.IsNullOrEmpty(state))
            {
                only = Enum.GetValues<RunState>().Cast<RunState?>().FirstOrDefault(s => string.Equals(s!.Value.Word(), state, StringComparison.OrdinalIgnoreCase));
                if (only is null)
                    return Results.BadRequest(new { error = $"'{state}' is no run state: {string.Join(", ", Enum.GetValues<RunState>().Select(s => s.Word()))}." });
            }
            var (runs, total) = deployments.RunPage(pipeline, Math.Clamp(limit ?? DefaultRunsPage, 1, MaxRunsPage), only);
            http.Response.Headers["X-Total-Count"] = total.ToString(CultureInfo.InvariantCulture);
            return Results.Ok(runs.Select(MonitorRun.Of).ToList());
        });
        monitor.MapGet("/runs/{id}", (string id, DeploymentManager deployments) =>
            deployments.FindRun(id) is { } run
                ? Results.Ok(MonitorRun.Of(run))
                : Results.NotFound(new { error = $"'{id}' is no run the coordinator keeps." }));

        api.MapGet("/health", async (PipelineHealth health, CancellationToken ct) => await health.ReadAsync(ct));
    }

    // A supervisor reads the state now: no intermediary keeps an answer for it.
    private static async ValueTask<object?> NoStore(EndpointFilterInvocationContext context, EndpointFilterDelegate next)
    {
        context.HttpContext.Response.Headers.CacheControl = "no-store";
        return await next(context);
    }
}
