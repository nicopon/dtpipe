using System.Net;

namespace DtPipe.PipelineNode.Hosting;

/// <summary>
/// How a request leaves the process, for the start's log: the route a proxy decides and the identity it would be answered
/// with. A proxy address's user and password are never part of it.
/// </summary>
internal static class ProxyRoute
{
    /// <summary>The account the process runs as: the identity a Negotiate or NTLM challenge is answered with.</summary>
    public static string Identity => $"{Environment.UserDomainName}\\{Environment.UserName}";

    public static string Describe(Uri destination) => Describe(destination, HttpClient.DefaultProxy, ProxyVariables());

    internal static string Describe(Uri destination, IWebProxy proxy, IReadOnlyList<string> variables)
    {
        var source = variables.Count > 0 ? $"the environment ({string.Join(", ", variables)})" : "the system's settings";
        if (proxy.IsBypassed(destination) || proxy.GetProxy(destination) is not { } through || through == destination)
            return $"directly, as {source} decide";

        var credentials = proxy.Credentials is null ? "the process's identity" : "the credentials of the proxy's address";
        return $"through {WithoutUserInfo(through)}, as {source} decide, answering a challenge with {credentials}";
    }

    internal static string WithoutUserInfo(Uri uri) => new UriBuilder(uri) { UserName = "", Password = "" }.Uri.GetLeftPart(UriPartial.Authority);

    // The variables .NET reads its proxy and its exclusions from on every platform, in either case.
    private static string[] ProxyVariables() =>
        new[] { "HTTPS_PROXY", "HTTP_PROXY", "ALL_PROXY", "NO_PROXY" }
            .Where(name => !string.IsNullOrEmpty(Environment.GetEnvironmentVariable(name))
                || !string.IsNullOrEmpty(Environment.GetEnvironmentVariable(name.ToLowerInvariant())))
            .ToArray();
}
