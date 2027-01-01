using DtPipe.Coordinator.Contracts;
using DtPipe.Coordinator.Server.Access;
using DtPipe.Coordinator.Server.Library;
using DtPipe.Coordinator.Server.Stores;

namespace DtPipe.Coordinator.Server;

/// <summary>Where the coordinator keeps its state beyond the process (<c>Coordinator:Store</c>).</summary>
public enum StoreKind
{
    /// <summary>A SQLite database file in a directory of the host: one coordinator, no other service. The default.</summary>
    Sqlite,

    /// <summary>A PostgreSQL database the deployment provides, named by <see cref="CoordinatorServerOptions.ConnectionString"/>.</summary>
    PostgreSql,

    /// <summary>A SQL Server database the deployment provides, named by <see cref="CoordinatorServerOptions.ConnectionString"/>.</summary>
    SqlServer,
}

/// <summary>
/// The server's settings, from the <c>Coordinator</c> configuration section: environment variables
/// (<c>Coordinator__StateDirectory</c>, …) or command-line arguments (<c>--Coordinator:StateDirectory</c>).
/// Paths are resolved against the working directory.
/// </summary>
public sealed class CoordinatorServerOptions
{
    /// <summary>Where the library, the rights document and every plan's scratch files live.</summary>
    public required string StateDir { get; init; }

    /// <summary>
    /// The OpenID Connect provider the server trusts for people and for the identities it verifies. The tokens of the identities
    /// verified by a key are <see cref="KeyIssuer"/>'s. None when <c>Coordinator:Authority</c> is unset: then every identity is verified
    /// by a key, the key issuer is the only authorization server, and <see cref="Bootstrap"/> must name the first administrator.
    /// </summary>
    public string? Authority { get; init; }

    /// <summary>The server trusts an identity provider: an identity may be verified by it.</summary>
    public bool HasProvider => Authority is not null;

    /// <summary>The audience a service's token must name to be accepted here.</summary>
    public required string Audience { get; init; }

    /// <summary>The provider's client the pages sign people in with: a confidential authorization-code client. Its secret is none without a provider.</summary>
    public required string UiClientId { get; init; }
    public string? UiClientSecret { get; init; }

    /// <summary>
    /// The provider's client <c>dtpipe studio</c> signs people in with (<c>Coordinator:Studio:ClientId</c>,
    /// a public authorization-code client): a person's bearer token obtained through it reaches <c>/api</c>.
    /// None when unset, and then no bearer token reaches <c>/api</c>.
    /// </summary>
    public string? StudioClientId { get; init; }

    /// <summary>Pipelines a new library starts with, one <c>.yaml</c> each; none when unset.</summary>
    public string? LibrarySeed { get; init; }

    /// <summary>The rights document a new state directory starts with; an empty one when unset.</summary>
    public string? RightsSeed { get; init; }

    /// <summary>
    /// The claims of a token shown beside a host waiting for approval, to help an administrator tell
    /// who it is (<c>Coordinator:Identity:LabelClaims</c>, a list). Only a label: nothing grants anything. None when unset.
    /// </summary>
    public IReadOnlyList<string> IdentityLabelClaims { get; init; } = [];

    /// <summary>
    /// How long a health read is kept while nothing the server publishes moves (<c>Coordinator:Health:MaxAge</c>, a time span). The state of
    /// TransportR's registrations changes without an event, so a read is never kept longer than this.
    /// </summary>
    public TimeSpan HealthMaxAge { get; init; } = TimeSpan.FromMinutes(5);

    /// <summary>
    /// How long the observed contract of a bound brick is taken as what the brick produces (<c>Coordinator:Health:ContractMaxAge</c>, a
    /// time span): past it, the next health read or launch reads the brick again, and past <see cref="BindingVerifier.AgesUntilLost"/>
    /// of it without a read that succeeds the brick refuses a launch.
    /// </summary>
    public TimeSpan HealthContractMaxAge { get; init; } = TimeSpan.FromMinutes(15);

    /// <summary>What <see cref="RunsKeptPerPipeline"/> is when the setting is unset.</summary>
    public const int DefaultRunsKeptPerPipeline = 10;

    /// <summary>
    /// The most <see cref="RunsKeptPerPipeline"/> accepts. A kept run is a JSON document of a few kilobytes (about 3.5 KB with three
    /// fragments, a plan and the reports of its edges) held in memory as objects (about 10 KB), so a thousand runs of a pipeline
    /// weigh some 3.5 MB in the store and 10 MB in memory, each pipeline's own.
    /// </summary>
    public const int MaxRunsKeptPerPipeline = 1000;

    /// <summary>
    /// How many runs that are over the journal keeps of each pipeline, in memory and in the store
    /// (<c>Coordinator:Health:RunsKeptPerPipeline</c>, from 1 to <see cref="MaxRunsKeptPerPipeline"/>); the runs of no pipeline share
    /// one bucket of that size. A value outside that range stops the start.
    /// </summary>
    public int RunsKeptPerPipeline { get; init; } = DefaultRunsKeptPerPipeline;

    /// <summary>What <see cref="MonitorRunsPerMinute"/> is when the setting is unset.</summary>
    public const int DefaultMonitorRunsPerMinute = 30;

    /// <summary>
    /// The most <see cref="MonitorRunsPerMinute"/> accepts: 100 reads a second, from one identity. A read of the list is a page of at
    /// most a hundred runs taken from the queue and the journal and written out whole, so a bound above that stops limiting anything
    /// before it protects the server.
    /// </summary>
    public const int MaxMonitorRunsPerMinute = 6000;

    /// <summary>
    /// How many requests to <c>/health/runs</c> and <c>/health/runs/{id}</c> one monitor identity is admitted per minute
    /// (<c>Coordinator:Health:MonitorRunsPerMinute</c>, from 1 to <see cref="MaxMonitorRunsPerMinute"/>); <see cref="MonitorRunLimits"/>
    /// counts them. A value outside that range stops the start.
    /// </summary>
    public int MonitorRunsPerMinute { get; init; } = DefaultMonitorRunsPerMinute;

    /// <summary>What <see cref="ReadsPerReplica"/> is when the setting is unset.</summary>
    public const int DefaultReadsPerReplica = 2;

    /// <summary>The most <see cref="ReadsPerReplica"/> accepts.</summary>
    public const int MaxReadsPerReplica = 64;

    /// <summary>
    /// How many brick reads (a preview, a sample, a binding's check) <see cref="Nodes.NodeRequests"/> has in flight on one replica of a node
    /// (<c>Coordinator:Nodes:ReadsPerReplica</c>, from 1 to <see cref="MaxReadsPerReplica"/>); the others wait here, in order. The node's own
    /// bound is <c>DtPipeNode:MaxBrickReads</c>: set this one no higher, or a replica refuses by its name the reads it was sent beyond it.
    /// A value outside that range stops the start.
    /// </summary>
    public int ReadsPerReplica { get; init; } = DefaultReadsPerReplica;

    /// <summary>What <see cref="MaxRunsPerDataNode"/> is when the setting is unset.</summary>
    public const int DefaultMaxRunsPerDataNode = 1;

    /// <summary>The most <see cref="MaxRunsPerDataNode"/> accepts.</summary>
    public const int MaxMaxRunsPerDataNode = 64;

    /// <summary>
    /// How many runs of distinct pipelines with disjoint sink bricks may share a data node at once
    /// (<c>Coordinator:Runs:MaxPerDataNode</c>, from 1 to <see cref="MaxMaxRunsPerDataNode"/>). Keep it no higher
    /// than each data node's <c>DtPipeNode:MaxRuns</c>. Runs of the same pipeline, writing to the same sink brick,
    /// or requiring whole-node exclusivity (unknown brick, binding without brick, raw YAML fragment) stay serialized
    /// first come first served. Exclusivity keys on brick identity rather than underlying physical URI or table, so
    /// distinct brick ids referencing the same target (including incremental readers with cursors) are not mutually excluded.
    /// A value outside that range stops the start.
    /// </summary>
    public int MaxRunsPerDataNode { get; init; } = DefaultMaxRunsPerDataNode;

    /// <summary>
    /// Where the state lives beyond the process (<c>Coordinator:Store</c>: <c>sqlite</c>, <c>postgresql</c> or <c>sqlserver</c>); SQLite
    /// when unset.
    /// </summary>
    public StoreKind Store { get; init; } = StoreKind.Sqlite;

    /// <summary>
    /// The database of a PostgreSQL or SQL Server store (<c>Coordinator:ConnectionString</c>), required by those two and refused by the
    /// others. A secret, as <see cref="SecretReference"/> reads one: no log or message carries a part of it, the host it names included.
    /// </summary>
    public string? ConnectionString { get; init; }

    /// <summary>
    /// How long a start waits for another coordinator to leave the database before it refuses (<c>Coordinator:StoreLockWait</c>, a time
    /// span, 30 seconds unless set): the earlier instance of a rolling update. Never without bound: a start that is to wait without bound
    /// is <see cref="Passive"/>.
    /// </summary>
    public TimeSpan StoreLockWait { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Whether a start that finds the database held waits for it without bound, as a standby (<c>Coordinator:Standby</c> =
    /// <c>passive</c>): until it holds the database it serves only <see cref="PassiveResponder"/>'s answers, reads nothing and writes
    /// nothing, then starts as any start does. PostgreSQL or SQL Server, with a remote for the library, since the standby has neither
    /// the file nor the directory of the other instance.
    /// </summary>
    public bool Passive { get; init; }

    /// <summary>
    /// Whether the state may begin where none is kept (<c>Coordinator:Initialize</c>): the first start, or after the store (or the library's
    /// remote) lost its data. Off, a store that holds nothing stops the start, since rights begun again could grant what was revoked
    /// and run ids would be given twice.
    /// </summary>
    public bool Initialize { get; init; }

    /// <summary>
    /// The directory of the SQLite database when <see cref="Store"/> is SQLite (<c>Coordinator:Sqlite:Directory</c>): the state directory
    /// unless set, so that a volume mounted for the state holds the database too, and a volume of its own can hold it alone.
    /// </summary>
    public string? SqliteDirectory { get; init; }

    /// <summary>
    /// Where the library's git repository lives (<c>Coordinator:Library:Directory</c>): <c>library</c> under the state directory unless set,
    /// so that a deployment can keep the repository on a volume of its own, apart from the state directory's scratch files.
    /// </summary>
    public string? LibraryDirectory { get; init; }

    /// <summary>The git repository the library is pushed to (<c>Coordinator:Library:Remote</c>); none when unset, and the library then stays in the state directory.</summary>
    public LibraryRemoteSettings? LibraryRemote { get; init; }

    /// <summary>
    /// The address people reach the server at (<c>Coordinator:PublicUrl</c>, <c>https://coordinator.example</c>): a scheme, a host and
    /// a port, no path. The server listens in plain HTTP behind a proxy that terminates TLS, so what the request says of its scheme and
    /// host is not what a person's browser used. When set, every request is read as made to this address, whatever its headers say.
    /// None when unset, and then the request's own scheme and host stand.
    /// </summary>
    public Uri? PublicUrl { get; init; }

    /// <summary>
    /// The issuer of the tokens this server makes for identities verified by a key: <see cref="PublicUrl"/>. None without it, and then no
    /// identity may be verified by a key.
    /// </summary>
    public string? KeyIssuer { get; init; }

    /// <summary>
    /// Whether a key may be exchanged while <see cref="PublicUrl"/> is plain HTTP (<c>Coordinator:Auth:AllowHttpKeys</c>): the key crosses
    /// the network at every renewal, so the exchange is refused there unless this is set, for a network that is private.
    /// </summary>
    public bool AllowHttpKeys { get; init; }

    /// <summary>Keys are exchanged here: there is an issuer, and it is reached over HTTPS or HTTP is allowed.</summary>
    public bool ExchangesKeys => KeyIssuer is not null && (PublicUrl!.Scheme == Uri.UriSchemeHttps || AllowHttpKeys);

    /// <summary>Keys are exchanged over plain HTTP because <see cref="AllowHttpKeys"/> says so: the log and every page say it.</summary>
    public bool ExchangesKeysOverHttp => KeyIssuer is not null && PublicUrl!.Scheme == Uri.UriSchemeHttp && AllowHttpKeys;

    /// <summary>
    /// How long a token the issuer makes for a service lasts (<c>Coordinator:Auth:ServiceTokenLifetime</c>, a time span, 10 minutes unless
    /// set, <see cref="MinServiceTokenLifetime"/> at least): a revoked key opens nothing after it, and a node asks for its next token two
    /// minutes before it ends.
    /// </summary>
    public TimeSpan ServiceTokenLifetime { get; init; } = TimeSpan.FromMinutes(10);

    public static readonly TimeSpan MinServiceTokenLifetime = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Whether a person may be verified by a key (<c>Coordinator:Auth:PersonKeys</c>, true unless set false): a key has neither MFA
    /// nor SSO, so an organisation that has an identity provider may admit people through it alone. False, an identity of kind person
    /// is refused when it is added, a start whose rights hold one stops naming it, the sign-in form offers no key, the issuer gives a
    /// person no token, and the metadata does not name <see cref="DtPipe.Jobs.Coordinator.PersonAuth.Key"/>.
    /// </summary>
    public bool PersonKeys { get; init; } = true;

    /// <summary>
    /// A person signs in here with a key: the issuer exchanges keys (<see cref="ExchangesKeys"/>: over HTTPS, or over HTTP where
    /// <see cref="AllowHttpKeys"/> says so), and <see cref="PersonKeys"/> lets people be verified by it. Otherwise no form offers a key
    /// and the metadata names none, since no key could be taken.
    /// </summary>
    public bool SignsPeopleInByKey => ExchangesKeys && PersonKeys;

    /// <summary>
    /// How long a token the issuer makes for a person lasts (<c>Coordinator:Auth:PersonTokenLifetime</c>, a time span, an hour unless
    /// set, <see cref="MinServiceTokenLifetime"/> at least, since the studio asks for the next one two minutes before it ends). It is
    /// judged against the rights on every request whatever its lifetime, so a revoked key opens nothing after the next request.
    /// </summary>
    public TimeSpan PersonTokenLifetime { get; init; } = TimeSpan.FromHours(1);

    /// <summary>The ways a person signs in here, as the metadata lists them: the provider when there is one, and a key when <see cref="SignsPeopleInByKey"/>.</summary>
    public IReadOnlyList<string> PersonAuth
    {
        get
        {
            var ways = new List<string>();
            if (HasProvider) ways.Add(DtPipe.Jobs.Coordinator.PersonAuth.Idp);
            if (SignsPeopleInByKey) ways.Add(DtPipe.Jobs.Coordinator.PersonAuth.Key);
            return ways;
        }
    }

    /// <summary>
    /// The issuers the metadata names, which the studio and a node with no <c>Oidc:Authority</c> read first: the provider, then the key
    /// issuer; the key issuer alone without a provider.
    /// </summary>
    public IReadOnlyList<string> AuthorizationServers => new[] { Authority, KeyIssuer }.OfType<string>().ToList();

    /// <summary>The identities a deployment gives the rights to start with (<c>Coordinator:Bootstrap</c>); none unless set.</summary>
    public RightsBootstrap Bootstrap { get; init; } = RightsBootstrap.None;

    /// <summary>
    /// The level of protection of the data plane a replica must announce for a fragment to be placed on it
    /// (<c>Coordinator:DataPlane:RequiredProtection</c>, a word of <see cref="ProtectionPolicy.Words"/>; the weakest, which requires
    /// nothing, unless set). It reaches admission as <see cref="AdmissionOptions.RequiredProtection"/>. A replica below it stays connected
    /// and listed, named as under the policy, and is chosen for no fragment; none is refused or cut at its announcement. It judges the
    /// level, never a key.
    /// </summary>
    public string RequiredProtection { get; init; } = DataPlaneProtections.None;

    private static Uri? PublicUrlOf(string? value)
    {
        if (string.IsNullOrWhiteSpace(value)) return null;
        if (!Uri.TryCreate(value, UriKind.Absolute, out var uri) || uri.Scheme is not ("http" or "https")
            || uri.AbsolutePath != "/" || uri.Query.Length > 0 || uri.Fragment.Length > 0 || uri.UserInfo.Length > 0)
            throw new InvalidOperationException("Coordinator:PublicUrl must be an http or https address with a host and an optional port, and no user, path, query or fragment (https://coordinator.example).");
        return uri;
    }

    /// <summary>The words as a refusal lists them: <c>'a', 'b' or 'c'</c>.</summary>
    private static string Quoted(IReadOnlyList<string> words) => $"'{string.Join("', '", words.Take(words.Count - 1))}' or '{words[^1]}'";

    // A table, not Enum.TryParse, which takes "1" for a value.
    private static readonly (string Name, StoreKind Kind)[] StoreNames =
        [("sqlite", StoreKind.Sqlite), ("postgresql", StoreKind.PostgreSql), ("sqlserver", StoreKind.SqlServer)];

    public static CoordinatorServerOptions FromConfiguration(IConfiguration configuration)
    {
        var section = configuration.GetSection("Coordinator");
        var publicUrl = PublicUrlOf(section["PublicUrl"]);
        string? PathOf(string key) => section[key] is { Length: > 0 } value ? Path.GetFullPath(value) : null;
        var store = section["Store"] is { Length: > 0 } kind
            ? StoreNames.FirstOrDefault(n => string.Equals(n.Name, kind, StringComparison.OrdinalIgnoreCase)) is { Name: not null } named ? named.Kind
                : throw new InvalidOperationException("Coordinator:Store must be 'sqlite', 'postgresql' or 'sqlserver'.")
            : StoreKind.Sqlite;
        var storeName = StoreNames.First(n => n.Kind == store).Name;
        // A setting of another store would be ignored in silence, and a coordinator would keep its state elsewhere than meant.
        if (store != StoreKind.Sqlite && section["Sqlite:Directory"] is { Length: > 0 })
            throw new InvalidOperationException($"Coordinator:Sqlite:Directory is given but Coordinator:Store is '{storeName}': remove it, or set Coordinator:Store to 'sqlite'.");
        var connectionString = SecretReference.Read(configuration, "Coordinator:ConnectionString");
        if (store is StoreKind.PostgreSql or StoreKind.SqlServer && connectionString is null)
            throw new InvalidOperationException($"Coordinator:ConnectionString is required when Coordinator:Store is '{storeName}': the database the state is kept in, given through the environment or as @path to a file.");
        if (store is not (StoreKind.PostgreSql or StoreKind.SqlServer) && connectionString is not null)
            throw new InvalidOperationException($"Coordinator:ConnectionString is given but Coordinator:Store is '{storeName}': it names the database of a 'postgresql' or 'sqlserver' store.");
        var lockWait = section.GetValue<TimeSpan?>("StoreLockWait") ?? TimeSpan.FromSeconds(30);
        if (lockWait < TimeSpan.Zero)
            throw new InvalidOperationException("Coordinator:StoreLockWait must not be negative.");
        var passive = section["Standby"] is { Length: > 0 } standby
            ? string.Equals(standby, "passive", StringComparison.OrdinalIgnoreCase) ? true
                : throw new InvalidOperationException("Coordinator:Standby must be 'passive', or unset.")
            : false;
        var libraryRemote = LibraryRemoteSettings.FromConfiguration(section);
        if (passive)
        {
            if (store == StoreKind.Sqlite)
                throw new InvalidOperationException("Coordinator:Standby is 'passive' but Coordinator:Store is 'sqlite': a SQLite file is held by the one process that opened it, so no standby on another host can take it. Use 'postgresql' or 'sqlserver'.");
            if (libraryRemote is null)
                throw new InvalidOperationException("Coordinator:Standby is 'passive' but Coordinator:Library:Remote:Url is not set: the library would be in the other instance's directory alone, and the standby would start without it.");
            if (section["StoreLockWait"] is { Length: > 0 })
                throw new InvalidOperationException("Coordinator:StoreLockWait is given but Coordinator:Standby is 'passive', which waits for the database without bound: remove one.");
        }
        var authority = section["Authority"] is { Length: > 0 } external ? external.TrimEnd('/') : null;
        var keyIssuer = publicUrl?.GetLeftPart(UriPartial.Authority);
        // The issuer is what tells the two providers' tokens apart: one address for both would let either sign for the other.
        if (keyIssuer is not null && string.Equals(authority, keyIssuer, StringComparison.OrdinalIgnoreCase))
            throw new InvalidOperationException("Coordinator:Authority is Coordinator:PublicUrl, where this server issues the tokens of the identities verified by a key: an external identity provider has an issuer of its own.");
        var allowHttpKeys = section.GetValue<bool?>("Auth:AllowHttpKeys") ?? false;
        var personKeys = section.GetValue<bool?>("Auth:PersonKeys") ?? true;
        // Without a provider every identity is verified by a key, a person's included: the key issuer must exist and take a person's key.
        if (authority is null)
        {
            if (publicUrl is null)
                throw new InvalidOperationException("Coordinator:Authority is not set, so every identity is verified by a key whose tokens this server issues at Coordinator:PublicUrl, which is not set either: set Coordinator:PublicUrl, and Coordinator:Authority for an external identity provider.");
            if (section["Ui:ClientSecret"] is { Length: > 0 })
                throw new InvalidOperationException("Coordinator:Ui:ClientSecret is set but Coordinator:Authority is not: the pages' client is an identity provider's, and this server trusts none.");
            if (!personKeys)
                throw new InvalidOperationException("Coordinator:Auth:PersonKeys is false and Coordinator:Authority is not set: a person signs in with a key or through an identity provider, so nobody could sign in.");
            if (publicUrl.Scheme == Uri.UriSchemeHttp && !allowHttpKeys)
                throw new InvalidOperationException("Coordinator:PublicUrl is http, Coordinator:Auth:AllowHttpKeys is not set and Coordinator:Authority is not set: no key could be exchanged here, so nobody could sign in. Reach this server over HTTPS, or set Coordinator:Auth:AllowHttpKeys for a private network.");
        }
        var lifetime = section.GetValue<TimeSpan?>("Auth:ServiceTokenLifetime") ?? TimeSpan.FromMinutes(10);
        if (lifetime < MinServiceTokenLifetime)
            throw new InvalidOperationException($"Coordinator:Auth:ServiceTokenLifetime must be {MinServiceTokenLifetime.TotalMinutes} minutes at least: a node asks for its next token two minutes before its token ends.");
        var personLifetime = section.GetValue<TimeSpan?>("Auth:PersonTokenLifetime") ?? TimeSpan.FromHours(1);
        if (personLifetime < MinServiceTokenLifetime)
            throw new InvalidOperationException($"Coordinator:Auth:PersonTokenLifetime must be {MinServiceTokenLifetime.TotalMinutes} minutes at least: the studio asks for its next token two minutes before its token ends.");
        var runsKept = DefaultRunsKeptPerPipeline;
        if (section["Health:RunsKeptPerPipeline"] is { Length: > 0 } kept
            && (!int.TryParse(kept, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out runsKept)
                || runsKept is < 1 or > MaxRunsKeptPerPipeline))
            throw new InvalidOperationException($"Coordinator:Health:RunsKeptPerPipeline must be a whole number from 1 to {MaxRunsKeptPerPipeline}: how many runs that are over the history keeps of each pipeline.");
        var monitorRuns = DefaultMonitorRunsPerMinute;
        if (section["Health:MonitorRunsPerMinute"] is { Length: > 0 } perMinute
            && (!int.TryParse(perMinute, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out monitorRuns)
                || monitorRuns is < 1 or > MaxMonitorRunsPerMinute))
            throw new InvalidOperationException($"Coordinator:Health:MonitorRunsPerMinute must be a whole number from 1 to {MaxMonitorRunsPerMinute}: how many requests to /health/runs one monitor is admitted per minute.");
        var readsPerReplica = DefaultReadsPerReplica;
        if (section["Nodes:ReadsPerReplica"] is { Length: > 0 } perReplica
            && (!int.TryParse(perReplica, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out readsPerReplica)
                || readsPerReplica is < 1 or > MaxReadsPerReplica))
            throw new InvalidOperationException($"Coordinator:Nodes:ReadsPerReplica must be a whole number from 1 to {MaxReadsPerReplica}: how many brick reads are sent to one replica of a node at a time.");
        var maxRunsPerDataNode = DefaultMaxRunsPerDataNode;
        if (section["Runs:MaxPerDataNode"] is { Length: > 0 } maxPerNode
            && (!int.TryParse(maxPerNode, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out maxRunsPerDataNode)
                || maxRunsPerDataNode is < 1 or > MaxMaxRunsPerDataNode))
            throw new InvalidOperationException($"Coordinator:Runs:MaxPerDataNode must be a whole number from 1 to {MaxMaxRunsPerDataNode}: how many distinct pipelines may share a data node at once.");
        var required = section["DataPlane:RequiredProtection"] is { Length: > 0 } word
            ? ProtectionPolicy.Read(word) ?? throw new InvalidOperationException(
                $"Coordinator:DataPlane:RequiredProtection must be {Quoted(ProtectionPolicy.Words)}.")
            : DataPlaneProtections.None;
        var options = new CoordinatorServerOptions
        {
            StateDir = PathOf("StateDirectory") ?? Path.GetFullPath("state"),
            Authority = authority,
            KeyIssuer = keyIssuer,
            AllowHttpKeys = allowHttpKeys,
            ServiceTokenLifetime = lifetime,
            PersonTokenLifetime = personLifetime,
            PersonKeys = personKeys,
            Audience = section["Audience"] ?? "dtpipe-coordinator",
            UiClientId = section["Ui:ClientId"] ?? "coordinator-ui",
            UiClientSecret = authority is null ? null
                : section["Ui:ClientSecret"] ?? throw new InvalidOperationException("Coordinator:Ui:ClientSecret is required: the secret of the pages' client at the provider."),
            Bootstrap = RightsBootstrap.FromConfiguration(configuration),
            StudioClientId = section["Studio:ClientId"] is { Length: > 0 } studio ? studio : null,
            LibrarySeed = PathOf("LibrarySeed"),
            LibraryDirectory = PathOf("Library:Directory"),
            RightsSeed = PathOf("RightsSeed"),
            IdentityLabelClaims = section.GetSection("Identity:LabelClaims").Get<string[]>() ?? [],
            PublicUrl = publicUrl,
            Store = store,
            ConnectionString = connectionString,
            StoreLockWait = lockWait,
            Passive = passive,
            Initialize = section.GetValue<bool?>("Initialize") ?? false,
            SqliteDirectory = PathOf("Sqlite:Directory"),
            LibraryRemote = libraryRemote,
            HealthMaxAge = section.GetValue<TimeSpan?>("Health:MaxAge") is { } age && age > TimeSpan.Zero ? age : TimeSpan.FromMinutes(5),
            HealthContractMaxAge = section.GetValue<TimeSpan?>("Health:ContractMaxAge") is { } contractAge && contractAge > TimeSpan.Zero
                ? contractAge : TimeSpan.FromMinutes(15),
            RunsKeptPerPipeline = runsKept,
            MonitorRunsPerMinute = monitorRuns,
            ReadsPerReplica = readsPerReplica,
            MaxRunsPerDataNode = maxRunsPerDataNode,
            RequiredProtection = required,
        };
        // The first administrator of a server with no provider signs in with the key the deployment gave it: the server makes none.
        if (authority is null && options.Bootstrap.Admin is null)
            throw new InvalidOperationException("Coordinator:Bootstrap:AdminKey is required when Coordinator:Authority is not set: it is the key of the first administrator (dtp_<id>_<secret>, given through the environment or as @path to a file), and this server makes none.");
        if (!options.Bootstrap.IsEmpty && Access.KeyIssuer.Unavailable(options) is { } reason)
            throw new InvalidOperationException($"Coordinator:Bootstrap names identities verified by a key, but {reason}.");
        if (options.Bootstrap.People is { Count: > 0 } people && Access.KeyIssuer.PersonUnavailable(options) is { } refusal)
            throw new InvalidOperationException($"Coordinator:Bootstrap names people ({string.Join(", ", people)}), but {refusal}.");
        return options;
    }
}
