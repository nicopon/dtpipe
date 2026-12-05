using System.Diagnostics.Tracing;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.RegularExpressions;
using System.Threading.Channels;
using DtPipe.Jobs.Coordinator;

namespace DtPipe.PipelineNode.Launcher;

/// <summary>
/// Writes the process's HTTP, TLS, name resolution and connection events to a file, one line each, when
/// <c>DTPIPE_NET_TRACE</c> names one: the proxy a request takes, the challenges it meets and how they are answered, each
/// tunnel's outcome, the certificate a server presents. A line is redacted before it is written (<see cref="Redact"/>):
/// the file is meant to be sent to whoever diagnoses a network, and an NTLM answer in it could be cracked offline.
/// </summary>
/// <remarks>
/// Events arrive on the threads that carry the data, so they are queued and written by one background loop; a queue that
/// is full drops lines rather than hold a transfer, and the drop is counted in the file. Writing stops at
/// <see cref="MaxBytes"/>. Buffer dumps and method entry and exit are never asked for.
/// </remarks>
internal sealed partial class NetTrace : EventListener
{
    public const string Variable = "DTPIPE_NET_TRACE";

    private const long MaxBytes = 256L << 20;
    private const string InternalPrefix = "Private.InternalDiagnostics.";

    // The internal sources' default keyword: their informational lines, without buffer dumps (Debug) or entry and exit.
    private const EventKeywords InternalDefault = (EventKeywords)1;

    private static readonly string[] SensitiveFragments =
    [
        "password", "pwd", "passwd", "passphrase", "secret", "token", "credential",
        "accountkey", "accesskey", "apikey", "authkey", "privatekey", "signature", "sharedaccess",
    ];

    private static readonly HashSet<string> SensitiveNames = ["pass", "key", "auth", "sas", "sig", "authorization"];

    private static readonly string[] PublicSources = ["System.Net.Http", "System.Net.Security", "System.Net.NameResolution", "System.Net.Sockets"];
    private static readonly string[] InternalSources = ["Private.InternalDiagnostics.System.Net.Http", "Private.InternalDiagnostics.System.Net.Security"];

    // Initialized before the base constructor, which reports the sources that already exist.
    private readonly Channel<string> _lines = Channel.CreateBounded<string>(new BoundedChannelOptions(100_000) { FullMode = BoundedChannelFullMode.DropWrite, SingleReader = true });
    private long _dropped;
    private Task? _writing;

    private NetTrace() { }

    /// <summary>The trace <c>DTPIPE_NET_TRACE</c> asks for, or null when it names no file.</summary>
    public static NetTrace? FromEnvironment()
    {
        if (Environment.GetEnvironmentVariable(Variable) is not { Length: > 0 } path) return null;

        var trace = Start(path);
        Console.Error.WriteLine($"[INFO] Network trace: {Path.GetFullPath(path)}");
        return trace;
    }

    /// <summary>A trace written to <paramref name="path"/>, which it replaces.</summary>
    internal static NetTrace Start(string path)
    {
        var writer = new StreamWriter(Path.GetFullPath(path), append: false, new UTF8Encoding(false));
        var trace = new NetTrace();
        trace._writing = trace.WriteAsync(writer);
        trace.Write($"{DateTime.UtcNow:O} trace start: {RuntimeInformation.OSDescription}, {RuntimeInformation.FrameworkDescription}, "
            + $"process account {Environment.UserDomainName}\\{Environment.UserName}");
        return trace;
    }

    /// <summary>
    /// <paramref name="line"/> with every credential it may carry replaced: an authorization scheme's value, an NTLM or
    /// SPNEGO blob, a JWT, a coordinator key, an address's user and password, a secret query parameter, an authorization or
    /// cookie header, and any long run of base64 that mixes digits, lower-case and upper-case letters, which no .NET trace is
    /// known to print but a token would be. A challenge keeps its scheme's name, which says how a proxy asks to be answered, and
    /// loses its blob. A URL's path, lower-case words and hexadecimal identifiers between its slashes, is kept, and so is a
    /// certificate's thumbprint, 40 upper-case hexadecimal digits.
    /// </summary>
    internal static string Redact(string line)
    {
        line = HeaderValue().Replace(line, "$1: <redacted>");
        line = SchemeValue().Replace(line, "$1 <redacted>");
        line = AuthBlob().Replace(line, "<auth-blob>");
        line = Jwt().Replace(line, "<jwt>");
        line = CoordinatorKey().Replace(line, "dtp_<redacted>");
        line = UserInfo().Replace(line, "$1<userinfo>@");
        line = SecretParameter().Replace(line, m => IsSensitiveName(m.Groups["name"].Value) ? m.Groups["name"].Value + "=<redacted>" : m.Value);
        return LongBase64().Replace(line, "<base64>");
    }

    /// <summary>
    /// Whether a parameter's name marks its value a secret, judged on the name whole, lower-cased with its separators dropped:
    /// a fragment anywhere in it counts, so <c>db_password</c>, <c>X_Client_Secret</c> and <c>proxyPassword</c> are taken. A
    /// word boundary finds none at '_' or before a capital. A name that is too short to match as a fragment must be the whole name.
    /// </summary>
    private static bool IsSensitiveName(string name)
    {
        var normalized = new string(name.Where(char.IsLetterOrDigit).ToArray()).ToLowerInvariant();
        return SensitiveFragments.Any(normalized.Contains) || SensitiveNames.Contains(normalized);
    }

    public override void Dispose()
    {
        base.Dispose();
        _lines.Writer.TryComplete();
        try { _writing?.Wait(TimeSpan.FromSeconds(5)); } catch (AggregateException) { }
    }

    protected override void OnEventSourceCreated(EventSource source)
    {
        if (PublicSources.Contains(source.Name))
            EnableEvents(source, EventLevel.Informational);
        else if (InternalSources.Contains(source.Name))
            EnableEvents(source, EventLevel.Informational, InternalDefault);
    }

    protected override void OnEventWritten(EventWrittenEventArgs e)
    {
        var line = new StringBuilder()
            .Append(e.TimeStamp.ToUniversalTime().ToString("HH:mm:ss.fff"))
            .Append(' ').Append(e.OSThreadId)
            .Append(' ').Append(e.EventSource.Name.StartsWith(InternalPrefix, StringComparison.Ordinal) ? e.EventSource.Name[InternalPrefix.Length..] : e.EventSource.Name)
            .Append('/').Append(e.EventName);
        if (e.Payload is { } payload)
        {
            for (var i = 0; i < payload.Count; i++)
            {
                line.Append(i == 0 ? ": " : " | ");
                if (e.PayloadNames is { } names && i < names.Count) line.Append(names[i]).Append('=');
                line.Append(payload[i]);
            }
        }
        Write(line.ToString());
    }

    private void Write(string line)
    {
        if (!_lines.Writer.TryWrite(Redact(line))) Interlocked.Increment(ref _dropped);
    }

    private async Task WriteAsync(StreamWriter writer)
    {
        await using var _ = writer;
        long written = 0;
        while (await _lines.Reader.WaitToReadAsync())
        {
            while (_lines.Reader.TryRead(out var line))
            {
                if (written >= MaxBytes) continue;
                if (Interlocked.Exchange(ref _dropped, 0) is var dropped and > 0) await writer.WriteLineAsync($"[{dropped} lines dropped: the queue was full]");
                await writer.WriteLineAsync(line);
                written += line.Length + 1;
                if (written >= MaxBytes) await writer.WriteLineAsync($"[trace stopped at {MaxBytes >> 20} MB]");
            }
            await writer.FlushAsync();
        }
    }

    [GeneratedRegex(@"(?i)(Authorization|Proxy-Authorization|Cookie|Set-Cookie)\s*:\s*[^\r\n|]+")]
    private static partial Regex HeaderValue();

    [GeneratedRegex(@"(?i)(Bearer|Basic|Negotiate|NTLM|Kerberos|Digest)\s+[A-Za-z0-9+/=._~\-]{8,}")]
    private static partial Regex SchemeValue();

    [GeneratedRegex(@"(TlRMTVNT|YII)[A-Za-z0-9+/=]{12,}")]
    private static partial Regex AuthBlob();

    [GeneratedRegex(@"eyJ[A-Za-z0-9_\-]{4,}\.[A-Za-z0-9_\-]{4,}\.[A-Za-z0-9_\-]*")]
    private static partial Regex Jwt();

    [GeneratedRegex(CoordinatorApi.KeyShape)]
    private static partial Regex CoordinatorKey();

    [GeneratedRegex(@"(?i)([a-z][a-z0-9+.\-]*://)[^/\s@|]+@")]
    private static partial Regex UserInfo();

    [GeneratedRegex(@"(?<name>[A-Za-z0-9_.\-]*[A-Za-z0-9_.\-])=[^&\s|]+")]
    private static partial Regex SecretParameter();

    // Anchored to the start of a run, so each run's three look-aheads scan it once.
    [GeneratedRegex(@"(?<![A-Za-z0-9+/])(?=[A-Za-z0-9+/]*[0-9])(?=[A-Za-z0-9+/]*[a-z])(?=[A-Za-z0-9+/]*[A-Z])[A-Za-z0-9+/]{48,}={0,2}")]
    private static partial Regex LongBase64();
}
