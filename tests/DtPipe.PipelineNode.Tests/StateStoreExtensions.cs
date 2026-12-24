using TransportR.Hub;

namespace DtPipe.PipelineNode.Tests;

internal static class StateStoreExtensions
{
    /// <summary>
    /// Has the hub forget a registration the way an expiry does, the client's connection left open: the connection
    /// is marked as gone for longer than any grace period.
    /// </summary>
    public static async Task ExpireClientAsync(this IStateStore store, Guid clientId)
    {
        var client = await store.GetClientAsync(clientId);
        await store.MarkDisconnectedAsync(client!.ConnectionId, DateTime.UtcNow.AddDays(-1));
    }
}
