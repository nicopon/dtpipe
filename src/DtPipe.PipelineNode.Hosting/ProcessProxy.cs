using System.Net;

namespace DtPipe.PipelineNode.Hosting;

/// <summary>
/// The proxy every HTTP client of the process resolves (<see cref="HttpClient.DefaultProxy"/>: <c>HTTPS_PROXY</c> and its
/// kin, else the platform's settings), answered with the credentials its address carries, else with the fallback, which is
/// the process's identity: it answers a Negotiate or NTLM challenge and never a Basic one. The node's control channel takes
/// it as its proxy, since that is the one setting SignalR hands to both its HTTP requests and its WebSocket, so that the
/// channel answers an authenticating proxy as TransportR's client and the token client do.
/// </summary>
/// <remarks>
/// A PAC script's list of proxies is tried as its first entry only: failover is the system proxy's own and does not pass
/// through a wrapper.
/// </remarks>
internal sealed class ProcessProxy(Func<IWebProxy> system, ICredentials fallback) : IWebProxy
{
    public static readonly ProcessProxy Instance = new(() => HttpClient.DefaultProxy, CredentialCache.DefaultCredentials);

    public ICredentials? Credentials
    {
        get => system().Credentials ?? fallback;
        set => throw new NotSupportedException("The process proxy's credentials are those of the system proxy, else the process's identity.");
    }

    public Uri? GetProxy(Uri destination) => system().GetProxy(destination);

    public bool IsBypassed(Uri host) => system().IsBypassed(host);
}
