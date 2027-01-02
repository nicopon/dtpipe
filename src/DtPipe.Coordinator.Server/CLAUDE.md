# DtPipe.Coordinator.Server

Mechanics for editing the coordinator's server. The rules themselves are in the root `CLAUDE.md` and
`.claude/rules/distributed-pipelines.md`;
the hub, the barrier and admission are `DtPipe.Coordinator`'s (`src/DtPipe.Coordinator/CLAUDE.md`).

The server hosts `DtPipe.Coordinator` (`AddCoordinatorHub`) and adds what a person needs around it:
the node channel (`NodeChannel`, `NodeChannelHub`), bricks, the git-backed library,
the plan a launch makes, deployments and the run queue, rights, and the pages. Its settings are the
`Coordinator` configuration section (`CoordinatorServerOptions`), from the environment first. It is a
library: a host owns `Program` and calls `AddCoordinatorServer` and `MapCoordinatorServerAsync`
(`CoordinatorServer.cs`); the product's host is `DtPipe.Coordinator.Host`, whose `Program` adds nothing.

The files sit in one folder per domain, and a namespace follows its folder (`DtPipe.Coordinator.Server.<Folder>`). The root
holds what a host calls and what no domain owns. The rules below name classes, not paths.

| Folder | Object |
|---|---|
| root | `CoordinatorServer`, `CoordinatorServerOptions`, `EventBus`, `States`, `HealthEndpoints`, `SecretReference` |
| `Runs/` | the run queue, its dispatch, journal and orphans, and the run and service routes |
| `Deployments/` | deployments and their ledger, arming, planning and placement, fault injection |
| `Library/` | the git-backed library, its routes, remote and arming, the designer's check, bricks and bindings, pipeline health |
| `Nodes/` | the node inventory, topology, enrollment, the node routes and the requests a node answers |
| `Access/` | rights, their routes and bootstrap, the trusted IdP, the account pages, the key issuer and identity keys |
| `Cursors/` | `CursorKeeper` |
| `Stores/` | the store interfaces, their SQL implementations, `SqlDatabase`, the dialects, `StoreRegistration`, `PassiveResponder` |

- **The server trusts an IdP for who, and decides what.** `TrustedIdp` validates the tokens of
  `Coordinator:Authority` for `Coordinator:Audience`, and those of its own key issuer (see "An identity is verified by the IdP
  or by a key"); a token names its client (`sub`) and grants nothing. `RightsIdentityProvider` replaces TransportR's `IClientIdentityProvider` and gives the
  subject its identity's groups in `RightsStore`, none for an unknown or disabled one. TransportR
  records those groups at `Connect` and at each token renewal, so an identity edit applies when the
  node connects again. The node name belongs to the rights, never to the host: `NodeChannelHub`
  files a known host under its identity's name whatever it proposes, and everything it reports
  under the name its connection announced. A token no identity knows is no node: its host waits in
  `EnrollmentQueue` (bounded, expired, never evicting a waiting subject), and what it proposes is
  untrusted text, cut here and escaped by the page. A disabled identity is refused when its host
  announces, and by `RightsStore.SubjectOf` and `GroupsOf` as an unknown one is, so no run is placed
  on its node. A node whose identity is gone leaves the inventory with its last replica; one that is
  renamed is the same node under its new name, once its host announces again. An identity has a **kind**,
  which the rights give and the token never does: a `node` (the default) hosts fragments and belongs to
  groups and has a name, the one its jobs write in `brick:<node>/<brick>`; a `monitor`, a `launcher` and a `person` belong to none, have no name (one they carry is dropped) and are known by their client id
  (`RightsStore.NodeIdentity`, `SubjectOf` and `GroupsOf` ignore them). A `person` holds a `Role` (`admin`, `designer` or
  `reader`, cumulative) and is verified by a key, found by its id, or by the IdP, found by its `Account` (the value of
  `Coordinator:Roles:Claim`, compared without case, never its `sub`: one person per account). A client id is unique among the identities of every kind,
  which is what lets an id name an author (`AuditEntry.By`, `RunView.LaunchedBy`). A launcher lists the **pipelines** it may launch
  (`Identity.Pipelines`, `Launches`): empty means none, and no other kind keeps a list (a monitor reads every pipeline). The
  host of such a service is refused when it announces, as a known identity that is no node, never queued, and
  `RightsIdentityProvider` gives it no group, so the data plane never admits it. Every sort of service reads its permission from here: add a sort as a kind, never as a claim.
  `[CI: DtPipe.Coordinator.Server.Tests] [local: the lab's smoke.py rights]`
- **A person's rights are the rights', and for a person of the IdP the configuration's too, never the token's.** People sign in through
  the provider (`Coordinator:Ui:ClientId`, a confidential authorization-code client, PKCE, the code
  in the query so the Lax correlation cookies ride the redirect) into the `dtpipe-coordinator`
  cookie, or with a key into the same cookie (see "A person verified by a key"). `CoordinatorRoles` (an `IClaimsTransformation`)
  reads, on every request, the role of a person verified by a key in the rights (`TrustedIdp.KeyPersonOf`: the claims the key
  issuer issued, so a provider's token naming the same subject is no such person), and for a person of the provider the higher of
  `Coordinator:Roles:Admin|Designer|Reader` (lists of the claim `Coordinator:Roles:Claim`, `email` by default) and the role of the
  enabled person of the rights whose `Account` is that claim (`RightsStore.ProviderPerson`): cumulative roles, none for anyone
  unlisted and absent from the rights (403, never reader by default). Without a provider no such person exists: one is refused
  when it is added and at start. The pages accept the
  cookie only. Only a page navigation (`TrustedIdp.IsPageNavigation`) is sent to sign in: to the form where people may hold a key,
  to the provider otherwise; any other request is told 401, with `WWW-Authenticate: Bearer resource_metadata="…"` on `/api`.
  `[CI: PersonKeyTests] [local: the lab's smoke.py rights — roles and sessions]`
- **A person verified by a key is judged against the rights on every request.** Where a key can be taken
  (`CoordinatorServerOptions.SignsPeopleInByKey`: the issuer, over HTTPS or with `Coordinator:Auth:AllowHttpKeys`, and people
  allowed a key), `GET /account/login` shows a form (a password field, an antiforgery token, `no-store`) beside a link to the
  provider's sign-in (`/account/login/idp`) where there is a provider, and the metadata's `dtpipe_auth` names `key`; elsewhere the provider's sign-in begins at
  once. `POST /account/login` (`AccountPages.SignInAsync`) takes the key under the token endpoint's rules (`KeyExchangeLimits`, a
  bounded form, one answer for every refusal, a log that names an id's shape only) and signs in a session
  holding the identity's id and the key's id, issued by the key issuer, never the key. The cookie's `OnValidatePrincipal` and the
  person scheme of the key issuer (`KeyPerson`) both ask `RightsStore.SignedInPerson` on every request (an enabled person, verified
  by a key, whose named key is live) and `Coordinator:Auth:PersonKeys`: a revocation, a disablement or a removal ends a session at
  its next request and an hour's token with it. A person of a key signs out here only. `Coordinator:Auth:PersonKeys=false`
  refuses a person by name when it is added and at start (`KeyIssuer.CheckIdentities`), maps no form, gives a person no token and
  takes `key` out of the metadata's `dtpipe_auth`. `[CI: PersonKeyTests, RouteTableTests]`
- **A person and a service are told apart by the claims of a token the issuer made from the identity's kind, whichever
  issuer.** A service's token comes from
  client credentials, so its subject is its client (`sub == client_id`, RFC 9068): the default
  policy (the node channel, TransportR's hub and streams) accepts that and nothing else. `/api`
  accepts the cookie or a person's bearer token obtained through `Coordinator:Studio:ClientId`
  (the public client of `dtpipe studio` and of `dtpipe mcp --coordinator`, which the server tells apart by nothing: both read
  `/api` as the person): that `client_id`, a `sub` that is not it. The person scheme (`PersonBearer`) reads a token's
  `iss` without believing it, as the service scheme does, and hands it to `IdpPerson` or to `KeyPerson`, which validates it with
  the store's keys. Each scheme fails the
  other kind of token in `OnTokenValidated`, so the refusal holds whatever endpoint reads it, and an
  empty `Studio:ClientId` lets no bearer reach `/api`. **Limit, fail-closed**: a provider whose
  service tokens carry a `sub` other than their `client_id` has its services refused here.
  A supervisor is the third caller and a service's token like a node's: the `monitor` policy
  (`/health` only: the health of the pipelines and the runs) takes the service scheme and then asks the rights whether the subject is an enabled
  `monitor`, so a node, a launcher, a stranger and a disabled monitor are refused 403 with a valid token, and a
  person's or an anonymous request 401. A monitor reaches `/api` never (the person scheme fails its token)
  and the node channel only to be refused at the announcement.
  A scheduler is the fourth: the `launcher` policy (`/service` only) is the same check under the same scheme (`ServiceKindHandler`
  reads the kind the policy asks), so a node, a monitor, a stranger and a disabled launcher are refused 403 with a valid token,
  and a person's, a session cookie's or an anonymous request 401. Which pipelines it may launch is not the policy's, which
  cannot see the body: `ServiceEndpoints` checks the identity's list once the request is well-formed and before it says whether
  the pipeline exists or is armed, so a launcher learns nothing of a pipeline off its list; a run off the list is read as no run (404). It cancels only a run it started (`RunView.LaunchedBy` is its client id), a run of
  another identity or of a person being no run to it as well; a person's `/api/runs/cancel` is unchanged.
  `[CI: DtPipe.Coordinator.Server.Tests TrustedIdpTests, ServiceRoutesTests, NodeChannelHubTests] [local: the lab's smoke.py rights, bricks - health, a service launches a run]`
- **The public address is a setting, never a header.** The server listens in plain HTTP and a proxy in front terminates TLS.
  `Coordinator:PublicUrl` (a scheme, a host, a port; no path, user, query or fragment: it stops the start without echoing the value)
  makes `MapCoordinatorServerAsync` read every request as made to that address, first in the pipeline, whatever `Host` or `X-Forwarded-*` it
  carries; no forwarded header is ever applied. `OriginOf` (the metadata document, the `WWW-Authenticate` challenge), the OpenID
  Connect return address and the `SameAsRequest` cookies (session, correlation, nonce) all read the request's scheme and host, so
  they follow. Unset, the request stands as it came, which is right for a server reached directly. A deployment behind a TLS proxy
  must set it, or the sign-in's return address says `http://`. `[CI: PublicUrlTests]` `[unchecked: a real TLS proxy]`
- **A refused page gives a way out.** A person with no role who opens a page is signed out here
  and at the provider and lands on `/account/denied`: keeping the provider's session would sign
  the same person in again on the next try. A person who lacks only the admin role gets a 403 page
  linking back to `/` and to `/account/logout`. A person of a key signs out here alone, the provider never having signed them in.
  `AccountPages` writes both and the sign-in form; a message it shows is HTML-encoded first. None of them names the server's
  version, which would tell a stranger what to attack: `/api/info` and the main page, behind a sign-in, do.
  `[CI: PersonKeyTests] [local: the lab's smoke.py rights — roles and sessions]`
- **A request that changes something carries `X-Dtpipe-Csrf`** (`RequireCsrfHeader`, on every
  `/api` group), a bearer's too: another site cannot set it without a CORS preflight this server
  never answers. The pages' `api()` helpers send it. Never add a cookie-authenticated route outside
  those groups.
  `[CI: RouteTableTests] [local: the lab's smoke.py rights]`
- **The pages read the person's role, and a refusal for it is in words.** `store.me.roles` (`/api/me`, highest first) decides what a view
  offers: an element marked `data-needs="<role>"` is disabled with the reason (`gate`, one observer on the view), the Identities view
  (`#/identities`, with `#/access` routing to it) is an administrator's alone, the Flows view (`#/flows`: By group, Rules and Matrix) is
  readable by any signed-in role and editable by administrators alone, and a 403 with no body of its own reads as the role the person has
  and who can do it (`forbidden` in `core.js`).
  An address that names no view says "No such page". The sign-in form words one refusal for every key it turns down (unknown, revoked,
  expired, a node's, not a key), never telling them apart. `[CI: PersonKeyTests]` `[unchecked: the pages, which no test plays in a browser]`
- **A route's authorization is the group it is mapped on, and `MapCoordinatorServerAsync` declares the groups.** The reader,
  designer and admin groups of `/api` (their roles, and the CSRF filter they inherit) are built once there. `NodeEndpoints`,
  `LibraryEndpoints`, `RightsEndpoints` and `RunEndpoints` each map their domain on the reader group they extend and on
  the designer or admin group they receive, as a host maps its own routes on the groups returned (`CoordinatorApiGroups`); `HealthEndpoints`
  maps `/health` (pipeline health and runs) on its own group, outside `/api`, for a monitor, and `/api/health` on the reader group; `ServiceEndpoints` maps `/service`
  on its own group, outside `/api`, for a launcher, with no CSRF filter since a service's token is bearer only; `CoordinatorServer` keeps
  the `account` group, `/healthz`, `/livez`, the metadata document, `/account/*` and the hubs. `[CI: RouteTableTests]`
- **Every rights change names its author** (`AuditEntry.By`, by `TrustedIdp.CallerOf`: the signed-in email, or the identity's
  id when it has none, a person verified by a key; a person of the provider with no email by its name and ` (idp)`, which no id
  holds; `Coordinator:Bootstrap` for what the bootstrap adds). `[CI: PersonKeyTests, ProviderPersonTests, KeyOnlyCoordinatorTests]`
- **The last administrator stays.** `RightsStore.Edit`, under the write gate and whatever the route, refuses a change that leaves
  no administrator where there was one, naming who was: revoking the last live key of the last one, disabling, removing or
  demoting them. An administrator is an enabled person whose role is `admin`, of the IdP or with a live key; while a provider
  signs people in, anyone `Coordinator:Roles:Admin` lists counts too, and then nothing is refused. A key that expires changes
  nothing: an administrator whose keys all lapsed stays, the bootstrap leaves an identity of its id as it is, and the start says so. `[CI: KeyOnlyCoordinatorTests, ProviderPersonTests]`
- **An identity is verified by the IdP or by a key, chosen when it is added.** `Identity.Auth` (`IdentityAuth`): `idp`, the default
  and what an identity written without it reads as, holds no key; `key` holds `IdentityKey` records, each the SHA-256 of a key
  (`ClearKey`: `dtp_{clientId}_{secret}`, 256 random bits as 43 base64url characters), its last four characters and its dates. An
  edit never changes the verification, as it never changes the kind, and `IdentityKinds.Keyed` lists the kinds a key may verify.
  `POST /api/rights/identities/{id}/keys` answers the key, once, with `Cache-Control: no-store`; a key made while another is live
  starts a rotation, and a third live key is refused until the old one is revoked (`…/keys/{keyId}/revoke`, which keeps the record
  with its date and cuts the identity's replicas). `GET …/keys` and `/api/rights` name a key by its id, its four characters and its
  dates. `ClearKey` has no `ToString` that shows the secret. `RightsStore.KeyHolder` is the one judge of a presented key: the client
  id it names only finds the identity, a disabled one or one the IdP verifies opens nothing, and every live key is compared in constant
  time. `[CI: IdentityKeyRoutesTests, IdentityKeyTests (SQLite and PostgreSQL)] [local: their SQL Server cases, which need DTPIPE_TEST_SQLSERVER or DTPIPE_TEST_REUSE_INFRA]`
- **The server issues the tokens of a key, and trusts them as it trusts the provider's.** `KeyIssuer`'s issuer is
  `Coordinator:PublicUrl`; there is none without it, and then an identity verified by a key is refused
  when it is added and a start whose rights hold one stops naming it. An `Authority` equal to the issuer stops the start: the issuer
  is what tells the two apart. It maps `GET /.well-known/openid-configuration`, `GET /.well-known/jwks.json` and `POST
  /connect/token`, client credentials only, the key as the form's `client_secret`; the client id must be the one the key names, and
  `KeyHolder` judges. Every refusal of the client is the same `invalid_client` (400) and every answer is `no-store`; a refusal logs
  the client id only when it has an id's shape, so a key sent in its place reaches no log. `KeyExchangeLimits` counts the refusals
  alone, per source and per client id, known or not, in windows of a minute; a spent window answers 429 and logs no more. A key
  that opens its identity is never counted nor told to wait, so no failure under its name or from its address keeps it out,
  behind a proxy too (the server reads no forwarded header, so there the source is the proxy). The record's kind decides the token's shape. A service's: `sub == client_id ==` the identity's id, `aud` the audience, lasting
  `Coordinator:Auth:ServiceTokenLifetime` (10 minutes, 5 at least). A person's: `client_id` is `Coordinator:Studio:ClientId`,
  `sub` the identity's id, `dtpipe_key` the id of the key it was exchanged with (never the key, never its hash), lasting
  `Coordinator:Auth:PersonTokenLifetime` (an hour, 5 minutes at least); without a studio's client, or with
  `Coordinator:Auth:PersonKeys=false`, a person's key is refused as any other client is. While `PublicUrl` is plain HTTP the exchange is refused unless
  `Coordinator:Auth:AllowHttpKeys`, and while that setting is in effect the start logs a warning and every page shows a banner
  (`/api/info` `httpKeys`, `#http-keys-banner`). The metadata lists the issuer after `Authority`, which the studio and a node with no
  `Oidc:Authority` read first: a node whose secret is a key takes the issuer at the coordinator's address by itself. **Without `Coordinator:Authority` the issuer is
  the only one: `AddTrustedIdp` registers neither `IdpBearer`, `IdpPerson` nor OpenID Connect, every token goes to the key issuer's
  schemes, the challenge is the cookie's (the form), the metadata lists the issuer alone and `dtpipe_auth` is `key`, the form links to
  no provider and `/account/login/idp` is not mapped, `/api/rights` names no `idp`, and an identity of the IdP is refused when it is
  added and at start (`KeyIssuer.CheckIdentities`). A start without a provider needs `PublicUrl`, a key exchange it can make (HTTPS, or
  `AllowHttpKeys`), `PersonKeys` and `Coordinator:Bootstrap:AdminKey`, and refuses `Ui:ClientSecret`. **Same checks, local
  key source**: `KeyBearer` checks signature, issuer, audience and lifetime (30 seconds of skew) as `IdpBearer` does, with the keys of
  `IssuerKeys`, never through a request to the server's own address. `IssuerKeys` keeps RSA keys on a shelf of their own in the store
  (`issuer_keys`: an `IXmlRepository` keyed `IssuerKeys.Shelf`, since DataProtection's key manager reads every
  element of its own repository as one of its keys), each protected by DataProtection, so a restored store or a second instance
  validates the same tokens, and a key the session keys cannot open is skipped with a warning. **The issuer must be the one that
  verifies the identity**: the service scheme (`Bearer`) reads a token's `iss` without believing it and hands the token to
  `KeyBearer` or `IdpBearer`, which validate it in full and fail, on every request, a key issuer's token for an identity not
  verified by a key and a provider's token for one that is (a subject the rights do not know stays the provider's, for enrollment).
  `RightsIdentityProvider`, `ServiceKindHandler` and the announcement sit behind it, TransportR's renewal included.
  `[CI: KeyIssuerTests, IdentityKeyRoutesTests; Hosting.Tests KeyTokenTests — a node's token client, a real SQLite store]`
  `[unchecked: two instances that make a key at the same first start]`
- **The state is kept in one store, SQLite unless the deployment chose another.** `Coordinator:Store` is `sqlite` (the default),
  `postgresql` or `sqlserver`; `StoreRegistration` registers the seven stores of the chosen kind, opened when the first is
  asked for, which the server does before it serves. A setting of another store (`Coordinator:Sqlite:Directory`,
  `Coordinator:ConnectionString`) stops the start rather than being ignored. **One coordinator holds a database**: `SqlDatabase` is one
  connection for the life of the process, out of the pool, on which every read and write runs, and which holds the database: SQLite's
  file exclusively (`coordinator.db` in `Coordinator:Sqlite:Directory`, the state directory unless set; WAL, `synchronous=FULL`, no
  shared memory, so the file can sit on a network volume), PostgreSQL's session advisory lock, SQL Server's session application lock.
  A start that finds it held tries each second for `Coordinator:StoreLockWait` (30 s), then refuses naming the provider; with
  `Coordinator:Standby=passive` (PostgreSQL or SQL Server, with a library remote: refused otherwise, and beside `StoreLockWait`) it
  tries without bound, as a standby, and then starts as a restart does. Never a
  second connection and never a reconnection (`ConnectRetryCount=0` for SqlClient): a session opened again would hold no lock. A server's
  connection is probed every 5 seconds and PostgreSQL's asks the server for `tcp_keepalives_*`; lost, every call fails and the
  coordinator stops with exit code 1, since another may take the database. Nothing else can open SQLite's file while the process runs,
  so a backup is taken stopped and takes the whole state directory (`docs/deploy/storage-and-ha.md`). The schema's number is the
  `schema_version` table's; a newer database is refused. What a provider writes differently is its `StoreDialect` (the schema, an
  upsert, the first rows of an ordered query, the connection), every other statement being one text, and keys compare as ordinal
  text on every provider (binary collations). A failure of the driver, its expiry and its cancellation included, is a
  `StoreUnavailableException` that carries no message of the driver. **`Coordinator:ConnectionString` is a secret** (`SecretReference`:
  the environment or `@path`) and the family never references `ConnectionStringSanitizer`, so no message or log carries a part of it,
  the host included: they name the provider, the setting and the driver's code. `Coordinator:Initialize` has one meaning for every
  store: a document or counter that is absent begins only when it is true. A new store takes its contract from `IRunStore`,
  `IRightsStore`, `IDeploymentStore`, `ICursorStore`, `IIgnoredHostStore` and `IXmlRepository`, and its own tests, as `SqlStoreTests`
  (per provider). `[CI: SqlStoreTests on SQLite and PostgreSQL (build.yml)]` `[local: SqlStoreTests on SQL
  Server (DTPIPE_TEST_REUSE_INFRA, or coordinator-sqlserver.yml by hand); lab.sh stack restart-check restore with LAB_STACK_STORE=sqlite,
  at the trigger `.claude/rules/distributed-pipelines.md` sets]` `[unchecked: the file on a network volume; a power cut between a write and its
  sync; a key longer than SQL Server's columns]`
- **A passive standby reads nothing until it holds the database.** `MapCoordinatorServerAsync` starts `PassiveResponder` on the
  host's addresses before anything else, opens `SqlDatabase` (whose wait is the standby's), then stops the responder and runs the
  start as it is. The responder is a server of its own over the host's configuration: it reads none of the server's services,
  so it opens neither the store, the library nor the session keys, and answers `/livez` 200, `/healthz` 503 `passive` and
  anything else 503 with `Retry-After`. The connection that took the lock is the one `SqlDatabase` keeps: never let go and
  taken again, or another standby would take it between. Nothing answers between the responder stopping and the host's server
  listening, the time of the start. A stop signal during the wait ends the process, nothing taken; `ApplicationStopping` ends
  the wait for a host that stops it. The image's health check reads `/livez`; `/healthz` stays readiness.
  `[CI: PassiveCoordinatorTests on PostgreSQL (build.yml), SqlStoreTests — the refusals]` `[local: PassiveCoordinatorTests on
  SQL Server; lab.sh stack failover-check]` `[unchecked: a node's real reconnection, which the tests stand for by its token and
  its negotiation]`
- **The session cookie's keys are in the store, and a start that cannot read them stops.** `TrustedIdp.AddSessionKeys` points
  DataProtection at the `IXmlRepository` the host registers (`SqlXmlRepository`: the `session_keys` table, one row per
  element), under a fixed application name so that two hosts of one coordinator read each other's cookies, and `EnsureSessionKeys` reads
  the key ring before anything is served: a repository that fails throws, never returns nothing, since DataProtection would then mint a
  key and sign everyone out unannounced. A restart signs nobody out. **Limit**: the keys are stored as DataProtection hands them over,
  unencrypted (as the directory they replace held them), and they cross the network: the database is as readable as the account that owns it.
  `[CI: SessionKeysTests, SqlStoreTests]`
  `[local: lab.sh stack restart-check, on PostgreSQL and, at its trigger, SQLite]`
- **The rights are kept in the store, read once, and memory is the truth.** `RightsStore` is a thin face over `IRightsStore`
  (`SqlRightsStore`): one JSON document and its version in the `rights` table, on the connection every store borrows
  (`SqlDatabase`, which the container disposes). It is loaded at start, and every reader (`CanSend` on each transfer, `Find` on
  each request) takes the document in memory without a lock, so none waits on the store. A change is made on a copy, written with a
  compare-and-set on the version and published only when the store kept it: a store that refuses (`StoreUnavailableException`, 503)
  leaves the rights as they were. One write gate serializes the changes and is held across the store call, which fails at once when
  the connection is lost and after the driver's command timeout otherwise. A write that finds another version (another writer, or an earlier
  write that timed out and was kept) reads the document again and refuses that change (409): **a 503 on a change may still have
  been applied**, and then the route's other effects (cutting an identity's replicas) did not run: repeating the change finds nothing to change, and `POST /api/rights/identities/{id}/reconnect` cuts them. A store with no document starts from `Coordinator:RightsSeed` once (`Create` is atomic, and a start that loses
  the race reads the winner's document) or empty, and refuses unless `Coordinator:Initialize` is true, since rights begun
  again could grant what was revoked. `[CI: RightsStoreTests, RightsRoutesTests, SqlStoreTests]`
- **A host adds to the server through two seams, never through a setting.** `MapCoordinatorServerAsync` returns the groups
  of `/api` behind every guard (`CoordinatorApiGroups`), and `AddCoordinatorServer` takes the host's own pages as `AdminView`s:
  under the view's path a page navigation signs in as any page does, and anyone but an admin gets the 403 page that names the
  view. The product's host adds neither. The lab's bench (the Lab view, its scenario catalog, planning by hand and fault
  injection) is its own coordinator's, `distributed-lab/Lab.Coordinator`: nothing of it enters this project or its
  pages. `[CI: validate_distributed_boundary.sh — names under src/]` `[CI: RouteTableTests — the bench's routes] [local: the lab's
  smoke.py rights — a reader opens the Lab view]` `[unchecked: whether a new route belongs to the bench]`
- **Fault injection ends a fragment's child only on a replica whose host enabled it.** A replica that did
  not answers that it ended none, and `DeploymentManager.KillAsync` (`FaultInjection`) returns the count of children ended
  over every replica of the node: `0` says none was. The product's host maps no route to it. `[CI: PipelineNode.Tests FaultInjectionTests, RunQueueTests]`
- **The server never opens a node's data.** What reads it asks the node that hosts it, through
  `NodeRequests`: a brick preview and a
  library save's check (`DesignValidator`): each source brick's node sends its first row as Arrow IPC
  (`SampleBrick`, written by the `arrow:-` writer its fragment uses, with the contract that read produced), a runner dry-runs the
  job as the runner will see it (`ValidateJob`), and each sink brick's node checks its target against the contract that
  reaches it (`CheckSink`); what a bound brick produces now is read by its node too (`ObserveBrick`, `CheckSource`, `CheckSink`). A branch that reaches a node's data without being its brick is refused
  before anything runs. **The server runs no dtpipe**: a library save's check goes to a runner,
  and with none online it refuses. A node announces a
  variable's name, never its value. `[local: the lab's smoke.py bricks — a library save's check, a sink that refuses]`
- **The coordinator manages flows and nothing around them.** It never does a schedule or a trigger (a run is started by a person, or by a service the rights
  grant `launcher`, which asks and is answered with the run's id: nothing is called back), a dependency between pipelines, an automatic retry or
  a backfill, a priority in the queue (`RunDispatch` stays a first-come admission check), or a transformation
  (it runs no dtpipe: see "The server never opens a node's data"). A supervisor asks it whether a pipeline can be
  launched and it answers (`PipelineHealth`); it checks nothing on its own account. A distribution plan is a placement, not a
  calendar. `[CI: RunDispatchTests — the order of the queue, TrustedIdpTests — a service never reaches /api]`
  `[unchecked: the rest; nothing fails when a scheduler, a trigger or a retry is added]`
- **What `dtpipe studio` calls is a contract** (`DtPipe.Jobs/Coordinator`: `CoordinatorApi`, the
  records): the server maps those routes and writes those records, and the metadata document
  announces `CoordinatorApi.Contract`; a change a deployed studio would misread takes a new number.
  The library's listing and `GET /api/library/{id}` are part of it: the studio opens a pipeline from them.
  `/api/catalog` lists nodes (each with the groups the rights give it, an optional member of `CatalogNode`, as `GET /api/nodes` shows them to a reader) and bricks by node, id and kind, from which `BrickRef.Branch` makes the reference a job writes, on
  either side; never a brick's text and never a schema, which depends on the rows (the route that reads a brick's text is no part of the
  contract, so the studio never receives one: see "A job names a brick by reference"); `/api/bricks/recognize`
  says what each top-level branch of a job is: the brick it references in the direction it references it (`BrickRef.Of` against
  the catalog), so the studio never decides a brick itself; `/api/edges/protections` judges the edges of a job text that the library need
  not hold, by the rule a launch applies now (`Launch.EdgeProtections`, which `GET /api/library/{id}/plan` writes): a text has no pin, which
  only a check writes, so the route pins each reference at its brick's version in the catalog, in the call alone, and gives none to a brick
  the catalog lacks or that is offline, which the planner then refuses by name and leaves its edges unjudged; it writes and keeps nothing, and
  the studio warns of what it answers without ever stopping a publication; `/api/bricks/{node}/{id}/sample` asks the node for at most
  `MaxSampleRows` rows as Arrow IPC (`SampleBrick`, which the node host bounds in bytes before it
  sends, below the channel's message limit), and `/api/bricks/{node}/{id}/preview` for the first rows and their types, read when a
  person looks at a brick and kept nowhere. Both are the designer's right over every brick, whatever groups the flow matrix gives
  its node: the rows reach the person through the control plane, never a transfer, and each read is logged under
  `NodeEndpoints.ReadsLog`, naming the caller (`CallerOf`), the node, the brick and the bound. Both take the values chosen for the
  brick's parameters as an optional body (`BrickReadRequest`). With none, the read is `PreviewBrick` or `SampleBrick`, which every host
  answers whatever its release; with values, it is their extension (`NodeChannel.WithValues`), asked only of a replica that names it in its
  announcement, and a replica that does not is refused by name, never read with its defaults (`NodeRequests.ReadBrickAsync`). The
  coordinator judges no value and the brick's node does; `DesignValidator`'s `SampleBrick` and a brick's health send none and read the defaults.
  `[CI: CoordinatorContractTests, StudioRoutesTests, LaunchRoutesTests (the judgment of a job text), RouteTableTests; Hosting.Tests
  BrickReadReleaseTests; PipelineNode.Tests NodeCommandTests] [local: the lab's smoke.py bricks — the studio's routes]`
  `[unchecked: the log of a read]`
- **Every save into the library is checked first, and a refused one writes nothing.** The handler of
  `PUT /api/library/{id}` passes the text as received to `DesignValidator`, after the rights and the
  CSRF header and before `SaveAsync`: a job it refuses answers 422 with `LibraryRefused` (its report),
  and with no runner or no brick node online the check cannot run, so it refuses by name; never a
  commit that was not checked. **A credential written as a value is refused first** (`JobSecrets.LibraryRefusal`, `DtPipe.Jobs`), with
  the same 422: the history and the remote keep what is saved once, and the check would hand the text to a runner. The report names
  each `branch.path`, never the value; best-effort, as the studio's own refusal is. A text the library already holds is not judged
  again: it runs, and its next save is refused. The check covers the studio and the pages alike, and `PUT /api/library/{id}/bindings`, which
  checks the job the library holds under the bindings it receives; `DeleteAsync` and the seeds loaded at
  start check nothing, and the arming checks a seed's references (see "A binding decides"). The push to the library's remote comes after the check and the write, never before. `[CI: StudioRoutesTests] [local: the lab's smoke.py bricks — a library save's check, a sink that refuses]`
- **A save may say which version it read.** `PUT /api/library/{id}` with `If-None-Match: *` creates
  only, with `If-Match: "<commit>"` replaces only that version: 412 otherwise, with the commit in
  place. The check runs under the library's lock. The version is the last commit of the job file,
  never the directory's: bindings saved beside it are no edit, and `GET /api/library/{id}` and the listing
  give that same commit. Without either header a save overwrites,
  as the pages do. The answer says when a deployment still runs another version (`deployed`), judged by content: the hashes
  of the job and of the bindings it was armed with, so a commit that puts the old text back is the same version. `[CI: StudioRoutesTests] [local: the lab's smoke.py
  library — a studio publishes]`
- **A save may carry the bindings it knows.** `LibrarySave.Bindings` sets the
  bindings it names into the ones the library keeps, entry by entry, in the same commit as the job; an alias it does not name
  keeps its node, and none leaves the bindings as they were. **A save drops the bindings of an alias the new job has no branch for**
  (`Bindings.Prune`, in `PipelineLibrary.SaveAsync` under the lock and before the check): kept, one would block every arming as `no-branch`. A binding is a node, a brick (its id on that node), a mode and
  a pin. **An entry that names no mode keeps the mode the library holds** (`Bindings.Merge`, and `SaveBindingsAsync` for a bindings save): a
  publisher that names no mode must not turn a `tolerant` binding back into `strict`; `dtpipe studio` sends none. **A binding the library
  does not hold yet is born `compatible`, and that mode is written, never deduced.** `PipelineLibrary` writes `Bindings.NewMode` under its
  lock, where it knows what it held: in a save, for an alias with no entry that the job did not already reference, and in the seeds that
  begin an empty library. A binding read without a mode, or a reference read without an entry, is `strict` (`Bindings.ModeOf`): reading the
  new default there would change the mode and the hash of an armed pipeline. The modes are `strict`, `contract`, `compatible` and `tolerant`; a request for another is refused (400),
  and **a pin a request brings is never read**: the check writes it. A reference names its node and its brick, so the binding of its alias holds the mode and the pin
  alone, and `BrickReferences.Expand` puts the node and the brick back, inside the library's lock, whatever the request names.
  `[CI: BindingTests, StudioRoutesTests, StudioPublishTests]`
- **The library keeps a job, its bindings and their contracts, no plan.** `pipelines/<id>/` holds `pipeline.yaml`,
  `bindings.json` and `contracts/<alias>.json`, the contract of each pinned brick, exactly as `--contract-save` writes it, so
  `dtpipe contract` reads it in place. The pin holds the brick's version and the contract's hash; the file goes in the commit of its pin
  and leaves with it (`WriteContractsAsync`, at every write). An alias names a file because a check refuses one that may not
  (`JobCheck.NamesAFile`). **`PipelineLibrary.ReadBindings` is the one place that finds a pin's contract**: in the file when the pin holds a
  hash, inline in `bindings.json` when it holds the contract itself, a form that is read and never rewritten into a file until a check pins
  the brick again. Everything else reads `BindingPin.Contract`, and an armed deployment keeps the text. A file that is missing, or whose hash
  is not the pin's, is an absence, logged once by name. **A library of an older form is read, never migrated or refused.**
  `[CI: LibraryRemoteTests, BindingTests, StudioRoutesTests, ArmedDeploymentTests (a library of each older form)]` `[unchecked: that nothing else is written there]`
- **The binding decides where a brick branch runs, and a bound branch never runs on the runner.** `bindings.json` maps the
  alias of each branch that references a brick to `{mode, pin}`; every branch that is neither a reference nor bound goes
  to the runner, which is stateless and never named. `AutoPlacer.Plan` places a referenced alias on its node or refuses the
  plan, never anywhere else: a bound branch that references no brick is an error naming the alias, the node and the
  brick. `AutoPlacer.Check` is the one function that says why bindings do not hold: a node with no identity (`unknown-node`), a
  node that does not offer the brick (`not-offered`), a mode that is none of the four (`unsupported-mode`), a reference no check pinned, whatever its mode (`unchecked`), a
  referenced brick whose version is no longer the pinned one (`brick-changed`), a binding for a branch
  that references no brick or is not in the job (`not-a-brick`, `no-branch`), all blocking, and a node with no connected replica
  (`offline`), which is not. A binding in a mode other than `strict` is judged by its node and its brick's id alone: the brick's
  version is whatever it was when the binding was checked. **Who a node is, the rights say; whether it is here, the inventory says.**
  `unknown-node` is a name no enabled node identity carries (a monitor has none); a node with an identity that
  no replica has announced yet (after a restart, until its host announces) is `offline`, in every mode, and its bricks are
  not known: `AutoPlacer.Plan` does not place the alias and the launch says the node has no connected replica.
  The bindings live beside the job. They are saved as given, an absent node included,
  through `PUT /api/library/{id}/bindings`, and a seed brings its own as `<id>.bindings.json`, which carries a mode and no pin: a pin is the node's keyed version. The list and the document carry
  the problems, the planner refuses a plan that has a blocking one, and a deployment is refused naming them. A deployment keeps
  the bindings it was armed with, so new bindings change nothing that runs until it is armed again.
  The designer's check (`DesignValidator`) samples each brick on the node its reference names. **A check writes the pins**: each source's, from the sample its node read
  (the brick's version and the contract that read produced), each sink's, from the contract that reaches it in the runner's dry-run
  (`Bindings.Pinned`, in the same commit as the job); a referenced brick, in every mode, gets the version it was checked at and the contract the check saw: a strict reference is `brick-changed`, and so blocks a launch, from the moment its
  brick's version moves until a person saves the pipeline again and arms it again (an armed deployment keeps the pins it was armed
  with). **An arming writes the pin of a reference that has none** (`LibraryArming`, behind `POST /api/library/{id}/deploy`): it runs the same check, saves
  the pins of those aliases alone in a commit of its own, and arms the library as it is then; a pin that exists is never moved by an arming, so a
  `brick-changed` waits for a save, and a pipeline with any other blocking problem is refused before the check runs. **A pin without a contract
  is an absence, never a block**: a contract the node did not send leaves the version alone, `AutoPlacer.Check` finds nothing wrong,
  and health tells `contract-unpinned` (`info`). An arming completes such a pin when the brick is still at its version (and, for a pin that
  holds a hash, with the contract of that hash alone); a check or a write that fails there is logged and the pipeline is armed as it is.
  `[CI: BindingTests, ArmedDeploymentTests (the arming), LaunchRoutesTests, StudioRoutesTests]`
- **A bound brick is judged by what it produces now, not by its text, and a contract that breaks its mode refuses the run by name.** A
  brick's version stands still while its source moves, so `BindingVerifier` observes every brick pinned with a contract, at the pin's
  version or not. An observation is the node's: for a source, the contract it produces now (`NodeRequests.ObserveBrickAsync`:
  `ObserveBrick`, a sample run, or `SampleBrick` on a replica that does not name that capability), which is `same` when its hash is
  the pinned one's; on another hash, `CheckSource` says how the two structures differ. A hash is a shortcut and never a verdict: two
  releases write one structure under two hashes. For a sink, `CheckSink` with the pinned contract. The server runs no dtpipe. The node is asked
  one question whatever the mode (`compatible`, the widest), and the mode judges the answer here: `strict` and `contract` refuse any change
  of structure, `compatible` a change that breaks a consumer, `tolerant` nothing. **An observation belongs to (node, brick, version, pin)**, so the
  pipelines that pin one contract share it. **Only a health read or a launch makes one, never the coordinator itself**: `Observe` starts
  one in the background and waits for nothing, `VerdictAsync` waits for it, bounded. It counts for `Coordinator:Health:ContractMaxAge` (15
  minutes). While the next one is made the last holds, so a status never flickers; when it fails the last still holds, until
  `AgesUntilLost` (3) ages have passed over it, and then what ended the last attempt decides. **Time alone lets the run go**: a read that
  was slow or found no place, on the node (`TimedOut` of its answer) or here, says nothing of the brick, so the verdict is `unobserved`, the
  health a warning, and the run holds its source to the pinned contract (`ContractLaunch.Unobserved`), which its node applies or refuses
  the launch over; a sink's writer judges its table. An error of the source and a node that is away are `unread` and refuse the run. A launch never refuses on a kept
  observation: it makes a new one first, so a source put right runs at once. `RunQueue` asks after the plan is deployable, outside the
  ledger's lock, and refuses the run naming the alias, the node, the brick, the mode and the node's report for `breaking` and `unread`
  (`BindingVerifier.Refusal`, the health's wording too).
  **An absent contract is no error**: a launch asks no node for a pin without one (`exact`, `unchanged`, `unpinned`) nor for a
  `tolerant` binding (`unchanged`, `tolerated`), and a source that shows no column now, or whose brick a sample run refuses, is
  `unwatched`, which lets the run through; a refused brick whose text changed is judged once for its version, by `CheckSource`. Limit: a
  `tolerant` source that changed upstream leaves the sink's pinned contract mute on the new schema. A pin moves only by a check a
  person triggers, never by a verdict. **The run that starts on a verdict holds its source to what was observed for it**
  (`BindingVerdict.Contract`, by `RunQueue.ContractsByFragment` under `Bindings.RuleOf`): what satisfies it satisfies the pin too, so
  a run is held to the pin itself only when nothing was observed, and what holds it is in no journal and on no page. A fragment that fails by itself under one has its
  bricks observed again before the next run (`BindingVerifier.Outdate`): without that, a source put right, or one that only grew, would
  be refused on what it was for as long as the observation counts.
  `[CI: ArmedDeploymentTests (Drift), BindingTests, Hosting.Tests BrickCheckTests]`
- **Health is read, never acted on, and a read is kept.** `PipelineHealth` says whether each armed pipeline can be launched, from
  the job at its armed commit (`IJobSource`, never the library as it is now) and its armed bindings: `AutoPlacer.Check`, the plan
  `LaunchPlanner.ChooseAsync` makes (`Launch.Causes`: no runner, no admissible runner, an edge the matrix forbids, a fragment with
  no eligible replica, an edge whose ends cannot join, anything else the planner refused) and what `BindingVerifier.Observe` knows of each
  binding's brick. It waits for no node and writes nothing (`PlanForRunAsync` is the launch's, not its): a read that finds an
  observation missing or old starts it in the background, on no request's token, and answers what is known; a node that fails is asked again
  no sooner than `Coordinator:Health:MaxAge`, never once per read. Every cause is `critical` (a binding that does not hold, a node absent, a brick changed
  under `strict`, `contract-drift` beyond the mode, `contract-unobserved` with nothing left that counts, no runner, a rejected edge, a fragment with no eligible replica, a kept cursor the plan cannot serve, an unreadable job,
  a failed arming, a read that failed, a pipeline not armed), `warning` (a node with a connected replica that cannot run the fragment while another
  can, `ReplicasDisagree`, `contract-unobserved` while an earlier observation counts or when time alone ended the last one, `verdict-pending` before the very first one, an arming under way) or `info`, which changes no status (whatever
  a tolerant brick does, a change within the mode, a pin without a contract, a brick that is `contract-unwatched`, a later version in the library or none, the last run); the status is the worst. Never a `warning` for a single replica:
  nothing records how many are expected. One computation runs at a time, and its result is read again until the count of `nodes`,
  `rights`, `library`, `deploy`, `deployments`, `cursors` and `health` events (the last published as an observation ends, which also makes the
  pages read again) moves or it is `MaxAge` old (5 minutes: TransportR's registrations move
  with no event; `ContractMaxAge` when it is shorter), and `PipelineHealth.Unsettled` (5 seconds) old when a fragment of its plan has a connected replica that is not
  eligible, since that state ends with a registration and nothing publishes it. `GET /health/pipelines[/{id}]` (a monitor) and `GET /api/health` (the pages) answer 200 whenever the caller is
  admitted, with the status in the body; an id that is not armed is `critical`, so that a disarming alerts. "Launchable" is a
  plan that holds and a replica that could run each fragment, not that the run will succeed: the replicas' `Check` and `CheckSink`
  stay at arming and launching. `[CI: ArmedDeploymentTests (Health), TrustedIdpTests, RouteTableTests] [local: the lab's smoke.py bricks - health, ui_check.py]`
  `[unchecked: that a status is right for a state no test builds]`
- **A monitor reads a run through `MonitorRun`, never through `RunView`.** `GET /health/runs` lists the runs waiting, in flight and over,
  and `GET /health/runs/{id}` gives one (404 `'{id}' is no run the coordinator keeps.`), both read only on the `/health` group (`no-store`,
  the `monitor` policy). `MonitorRun.Of` names every field it writes: the run's identity, its three instants (a queued run has no start),
  `reason`, `refusal`, `sinkMayBePartial`, the edge counts with each end's protection word, what each fragment reported (exit code, the
  word of the fault's origin, row counts, `firstFault`) and the plan (runner, each fragment at its version, each binding with the brick
  version it met and its mode's verdict). A field it does not name is never read by a monitor: `LaunchedBy`, `IdempotencyKey`,
  `Parameters` (a run's and a fragment's), `Cursors`, the replicas and their `Origin`, the result's cause and consequences, and any total
  of rows per run (a row crosses several edges). `refusal` and `reason` are the server's sentences, copied whole, and may name a
  parameter's value, which is never a secret: the value is in no other field. A run in flight has its plan and no report or count: both come from `Exited`.
  **`firstFault` is cut to 1000 characters where the projection is written, never in the journal**, and it holds only what the
  coordinator and the transport say (`child dtpipe exited N`, `outbound edge 'x': …`): the engine's message reaches the journal of the
  node and no coordinator, and bringing it here is a new channel with its redaction, never a field added to the projection. The list is
  one snapshot of the queue and the journal (`RunQueue.Page`: the ledger's lock, then the journal's, released before anything is
  written), the runs waiting or in flight newest queued first, then the runs over newest end first; `X-Total-Count` counts every run
  that answers `pipeline` and `state` before `limit` cuts them (50 by default, 100 at most; `/api/runs` keeps 500).
  `[CI: MonitorRunsRoutesTests, TrustedIdpTests, RouteTableTests]` `[local: the lab's smoke.py bricks - health]`
  `[unchecked: that a field added to RunView stays out of MonitorRun, which is written field by field]`
- **A monitor's reads of the runs are counted per identity, and nothing else is.** `MonitorRunLimits` counts every request the
  `monitor` policy admits to `GET /health/runs` and `GET /health/runs/{id}` (an answer of 400 or 404 included) under the caller's
  `TrustedIdp.SubjectOf`, in a fixed window of a minute that opens at the identity's first request, with no queue:
  `Coordinator:Health:MonitorRunsPerMinute` (30 by default, 1 to 6000, a value outside that stops the start) are admitted and the next
  is answered 429 with `Retry-After` (the seconds left), `no-store` (the group's filter) and an `{error}` that names the limit and the
  setting, never an identity. It is an endpoint filter on those two routes only: `/health/pipelines`, `/api`, `/service` and the node
  channel are not counted, the first being protected by `PipelineHealth`'s kept read. It is never keyed by address, since the server
  reads no forwarded header and behind a proxy every caller would share one. `KeyExchangeLimits` stays another class with its own
  windows: it counts refused keys only, and its answers follow the token endpoint's rules. The clock is a `TimeProvider` the limiter
  takes, so a test moves a window without waiting. `[CI: MonitorRunLimitsTests]`
- **A new state starts from the seeds, or empty.** `Coordinator:LibrarySeed` (one
  `.yaml` per pipeline, for a library that has no history, here or at its remote) and `Coordinator:RightsSeed` (for rights the store does not hold); with neither, the library has no pipeline
  and the rights no identity and an empty matrix: nobody may send anything until an administrator
  says so. **`Coordinator:Bootstrap` then adds what the deployment gives** (`RightsStore.Bootstrap`, before anything is served, in one
  change by `Coordinator:Bootstrap`, after the seed, at every start): `AdminKey`, the first administrator, a person of the id its key
  names, only while the rights hold no enabled administrator with a live key, and never over an identity of that id (one that is no
  administrator stops the start); `Identities`, each verified by its key and added when its id is absent, never changed after. Each key
  is a `SecretReference` (`@path`, or a value the environment gives: one on the command line stops the start) and names its identity;
  one that is malformed stops the start without being written. The server makes no key, and the matrix is not bootstrapped: a runner's flows are the rights' own (`Runner` of an identity). The library is a git repository of its own, `library/` under the state directory unless
  `Coordinator:Library:Directory` puts it elsewhere, driven by the `git` command line with a fixed identity and with
  its own directory trusted (`safe.directory`, whoever owns a mounted volume; the image needs `git`), and starts with a commit of its own (empty without seeds)
  so that a write always has a commit to go back to; armed deployments and run history are in the store
  (see "A deployment is the coordinator's" and "A run is journaled as it goes"); a plan fixed by hand is in memory.
  `Coordinator:Initialize` lets every one of these begin where nothing is kept, the library's remote included.
- **The library is pushed to a git remote when one is configured, and the remote is the authority.** `Coordinator:Library:Remote:Url`
  (an `https://` URL, a `file://` URL or an absolute path; SSH is not supported), `Token`, `User` and `Timeout` are read by
  `LibraryRemoteSettings`, which refuses at start a URL that carries a user, a password, a query or a fragment, and a token for a remote
  that is not `https://`. No URL in this server carries a secret, so nothing needs one masked, and the family never references Core's
  `ConnectionStringSanitizer`. Without a remote the state directory holds the only copy of the library, which no restart replaces; with
  one, `library/` is a copy a restart reads back. **The token reaches git in the environment of the one process that talks to the remote**
  (`GIT_CONFIG_*` setting `http.<url>.extraHeader`, scoped to the URL so that a redirect elsewhere is not sent it; no git process inherits the
  `Coordinator__*` variables that hold the token and the other settings): never in `argv`, which
  `ps` lists, and never in `.git/config`, since the address too is an argument and never a configured `remote`. Set it from the
  environment, never `--Coordinator:Library:Remote:Token`. What git says goes to the log with the token replaced and is in no response.
  With a remote the library is read at start (`OpenAsync`): a remote that cannot be reached, a history that has parted from it, or a
  remote with no library when the coordinator has none either and `Coordinator:Initialize` is not true (a wrong address, or a
  remote that lost its data) stops the start; a remote that lost its data under a coordinator that may begin gets the local copy pushed back, and with no copy
  the seeds. **A write aligns, writes, pushes** (`PipelineLibrary.Written`, under the library's one lock): it fetches the remote's `main` and
  puts the library on it (behind, it moves forward; ahead, it drops what the remote lacks and logs each commit; parted, it refuses naming both
  heads), then writes and commits, then pushes without force. A failure from the write on puts the files and the history back exactly (`reset --hard` to the earlier `HEAD`,
  `clean` of the pipeline's directory, which a new pipeline would otherwise leave), so a refused save leaves nothing; a write that commits nothing
  pushes nothing. The write, the push and the undo run on no request token, and the push is bounded by `Timeout` (the process and
  its children are ended). The answer is a 503 `{error}` in this server's words: *could not be reached or refused the credentials*, *refused the save*
  (the remote answered about the ref: a hook, a right, a history it rejects) or *did not answer in time*. **Only a fetch that failed and a push the remote refused
  guarantee that nothing was kept**; after any other failure the push may have reached the remote, and the save shows here at the next save or
  start. The studio's contract is unchanged: it reads the `error` of a status it does not know. `JobAtAsync` (every launch, the health read, the binding verifier)
  reads an immutable commit without the lock once the library is open, so no launch waits for a save or for the remote; every other read waits for a
  push in flight, `Timeout` at most. `[CI: LibraryRemoteTests]` `[unchecked: a git server that goes down in the middle of a push and
  applies it; an https remote with a token; Windows; the health read after an alignment, which publishes no event and so may stay stale up to Coordinator:Health:MaxAge]`
- **Only a plan in `PlanMode.Manual` sends a data node a fragment written as a job.** No route of the product plans that
  way; the lab's coordinator's `/api/plan` and `/api/deploy` do, and only to a host that announces `raw-fragments`; every other
  caller plans in `Library`. `[CI: PlanModeTests] [local: the lab's smoke.py lab and sandbox (through /api/deploy), ui_check.py
  (the Lab view plans through /api/plan)]` `[unchecked: a new route that plans in Manual]`
- **A job names a brick by reference, a node holds its text and sends it only on a designer's request, and the reference decides
  the placement.** A source is read
  by `input: brick:<node>/<brick>`, a sink written by `output: brick:<node>/<brick>` with the one branch it reads in `from`
  (`DtPipe.Jobs/BrickRef`, which only the distributed family and the designer read: the engine never sees `brick:`); a branch that
  says more, or reads none or several, is a misuse (`BrickRef.Misuse`, `not-a-brick`). A node announces a brick by its id, kind,
  title, description and **version**, never its text, its variables or its schema: the version is the SHA-256 of the canonical
  text (`BrickRules.Canonical`), so it changes exactly when what dtpipe would run changes. A secret written in the text would be an
  oracle for offline guesses, so a brick keeps its secrets in `${{NAME}}` or `keyring://` references. **The text leaves its node at
  one route**, `GET /api/bricks/{node}/{id}/text`: the designer group, each read logged under `NodeEndpoints.ReadsLog` as a read of
  rows is (the caller, the node, the brick; never the text), asked by `NodeRequests.ReadBrickTextAsync` (`NodeChannel.ReadBrickText`)
  only of a replica that names `brick-texts` (`NodeAnnouncement.BrickTexts`), which the node's host takes from its own configuration
  and never from a message; any other replica is refused by the node's name and asked nothing (409), and a node's own refusal is a 400
  that carries it whole. The answer goes back as the node sent it: no store, cache, event or log of the server holds it. Nothing here
  judges a secret: `dtpipe node` refused at load a brick that holds one (`NodeBricks.SecretRefusal`), and a host of the library that
  enables the setting answers for its own bricks. The route is no part of `CoordinatorApi`. The coordinator composes a fragment from ids and versions it by the versions of its bricks
  (`FragmentJob.VersionOf`); the node composes the job from its own declarations and compares. A reference names its node and its
  brick, so the library keeps for it the mode and the pin only: `BrickReferences.Expand` puts the node and the brick back for
  everything that reads a `Binding`, and `Strip` takes them out before a write. `BrickCatalog` keeps what it reads of each
  announced brick and reads a brick announced again anew; the node's name and whether it is online are read at every call, so a
  brick is offline as soon as its node has no connected replica, one in its grace period included. A branch that holds text is
  no brick: nothing matches a branch against a text. The planner never takes a branch apart.
  `[CI: BrickCatalogTests, MinimalBrickTests, BrickTextRouteTests, RouteTableTests; Hosting.Tests BrickTextTests; PipelineNode.Tests
  NodeCommandTests] [local: the lab's smoke.py, ui_check.py (brick text)]` `[unchecked: concurrent readers of the branch
  kept per brick; that an entry goes with its announcement; the log of a read of the text]`
- **A node announces what a brick does with a cursor, read from its text by one function, and an absence means two things.**
  `BrickRules.CursorOf` is the only reading of a branch's cursor (a sink that sets `cursor:` keeps that column, a source that holds
  `${{cursor://|default}}` reads from the default); `BrickHost` puts it in `BrickInfo.CursorUse` and announces `brick-cursors`
  (`NodeAnnouncement.BrickCursors`) beside it. From a host that offers the capability, a brick with no `CursorUse` does nothing with a cursor;
  from a host that does not, nothing is known. `BrickCatalog` carries the same announcement as `BrickView.CursorUse` and
  `CatalogBrick.CursorUse` (`CursorUseView`, a state of `CursorStates`: `none`, `keeps`, `reads`, `unknown`), taken from the node's reference
  replica with the rest of the brick, never merged across replicas. An absent or null `CursorUse` on the catalog, which a coordinator that
  does not send it leaves, is `unknown` for a reader, never `none`; a role this release does not know is `unknown` too. The field is optional
  and no part of a brick's version or of the replicas' bricks hash, so it moves no `CoordinatorApi.Contract` number. It is not a parameter's
  `cursor` marker. The columns and the default are as public as the title; no other text of a brick is announced.
  `[CI: BrickCatalogTests, CoordinatorContractTests; Hosting.Tests BrickCursorAnnouncementTests; PipelineNode.Tests NodeCommandTests]`
- **Where a brick is used is a read on demand, and it judges nothing.** `GET /api/bricks/{node}/{id}/usage` (the reader group, no
  part of `CoordinatorApi`, so no contract number: the studio never calls it) lists, at the moment of the request, the pipelines of
  the library as they are now (`PipelineLibrary.JobsAsync`, the files under the lock, no git) whose job references `<node>/<id>`, read by
  `BrickReferences.In` like every other reader of a reference: per pipeline its id, its header comments, whether it is armed
  (`DeploymentManager.ArmedOf`, whatever its commit) and each reference as an alias and a `source` or `sink`; and the kept cursors whose
  `CursorBasis.Brick` is that key, shown as `GET /api/cursors` shows them (`RunEndpoints.ListingsAsync`, one reading for both routes).
  It reads neither the catalog nor a brick's text, so a brick no node announces is listed like another and an unknown one answers 200
  with two empty lists. Never compute it into `GET /api/bricks`, the inventory or an event. It reads the library's current version: a
  pipeline armed at an older commit may not reference the brick now, and the answer does not say. `[CI: CursorRoutesTests, RouteTableTests]`
  `[local: ui_check.py]` `[unchecked: the page, which no test plays in a browser]`
- **A fragment declares each edge alias once**, so a branch that writes somewhere, is read on its own node or feeds
  several nodes sends on through a relay of its own alias, never with a second `output: arrow:-` on itself.
  `[local: the lab's smoke.py lab]`
- **A plan's edges join fragments of the plan.** A fragment the planner refuses is not in `Fragments`, and neither is an edge
  that names it, so a plan with errors still reads as a whole to the page, the run and any client of `/plan`.
  `[CI: PlanModeTests]`
- **The server designs nothing.** A pipeline reaches the library by a save that is checked
  (`PUT /api/library/{id}`) from `dtpipe studio`, whose designer is `DtPipe.Jobs`' (rule in the root
  `CLAUDE.md`); the pages list, read, restore, bind and run it, and show its job read only. `GET /api/library/{id}/plan` attaches the
  read-only `design` model decomposed via `DesignService.Decompose` over a single `BrickCatalog.AsLookup()` snapshot, which
  `library-detail.js` renders with the shared canvas module (`src/shared/pipeline-canvas/`, shared with `dtpipe studio`), placement envelopes
  and a read-only inspector (falling back to `drawLanes` when decomposition is unavailable). A
  brick's canonical form, and its version under a given key, are pinned by `BrickFormTests`: changing either, or
  the key, gives every brick a new version. `HashValueTests` pins the values of the hashes the server compares or shows (a saved
  plan's job, a brick's version, a replica's bricks), and `Hosting.Tests FragmentJobTests` a fragment's version;
  they are computed by `ContentHash` (`DtPipe.Coordinator.Contracts`).
  `[CI: DtPipe.Coordinator.Server.Tests, Hosting.Tests FragmentJobTests] [local: the lab's smoke.py, ui_check.py]`
  `[unchecked: a site that hashes on its own]`
- **A deployment is the coordinator's, and nothing of it is left on a node.** A library pipeline is *armed*: `{pipeline, commit
  of the job, the bindings at that commit, when, by whom}` (`ArmedDeployment`), kept in the store once its deployment is ready and read
  back at start as ready, with no check, since no replica is connected yet. A run reads the job at the armed
  commit (`IJobSource`, the library) and the armed bindings, never the library as it is now. A node whose identity is gone stays
  armed, and a run is refused naming it. `DeployAsync` deploys a plan fixed by hand, in memory only, its edges judged against the
  matrix and the protection of the data plane as a launch's are. Deploying plans as a launch
  would, then asks every connected replica of each node whether it would run the fragments (`Check`, answered, spawning nothing)
  and is ready when each fragment has a replica that said yes and that admission could place a run on. One
  replica that refuses does not fail it while another can run the fragment (a rolling update leaves some at
  the old brick); it fails at once only when every replica asked has answered and none said yes, naming the
  node and why (`refused by <node>: …`), and a refused deployment is not kept. A replica that arrives
  later is as good as one that was asked, and one that goes takes nothing with it: what decides a run is
  admission, at the run. A deployment's gate is held while it is deployed or removed; a run passes it to
  read the state and does not hold it. `[CI: DeploymentManagerTests, RunQueueTests, ArmedDeploymentTests] [local: the lab's smoke.py]`
- **The armed deployments are in the store, read once, and memory is the truth.** `DeploymentStore` is a thin face over
  `IDeploymentStore` (`SqlDeploymentStore`): the `deployments` table, a row per pipeline holding its JSON document, on the
  connection every store borrows. `DeploymentService` loads it when it is built, so a store that cannot be read stops the start; a
  document that cannot be read, or that names another pipeline than its row, is skipped with a warning, and its pipeline is then not
  armed (`/health/pipelines/{id}` says `critical`, `not-armed`, for a supervisor that asks for it, and the pipeline is absent from the
  listing). A write names no version: the deployment's gate and `ThrowIfBusy` serialize the writers of one pipeline and one
  coordinator writes. **The store is written before memory changes and never under the ledger's lock.** A deployment replaces another
  only after the store has forgotten the earlier one; an armed deployment is ready only after the store has kept it; an undeploy
  forgets it in the store before memory does. A store that refuses (`StoreUnavailableException`, 503) therefore leaves the earlier
  deployment as it was, or, when it refuses the record of a deployment whose check passed, removes that deployment from memory and
  answers 503 (the clean-up that follows only logs when it fails, so the error the caller reads is the one that ended the arming). An id that is no library id
  (a plan fixed by hand) has no record and never reaches the store. A store that comes back empty is no failure to open: a pipeline with
  no record is not armed and nothing runs, which `/health` reports. **Limit**: a write that timed out may have been applied. An arming whose
  record was kept while memory refused it is read back ready at the next start, with no check; an undeploy or a replacement whose
  forgetting was kept while the call timed out leaves the deployment in memory until the next start, when it is gone. Arm the pipeline
  again (it replaces the record), or undeploy it after the restart.
  `[CI: ArmedDeploymentTests, DeploymentRoutesTests; SqlStoreTests]`
  `[local: lab.sh stack restart-check — an armed pipeline read back, on PostgreSQL and, at its trigger, SQLite]` `[unchecked: a write that times out and is applied]`
- **The hosts set aside are in the store, read once, and an announcement never waits on it.** `EnrollmentQueue` loads an
  `IIgnoredHostStore` (`SqlIgnoredHostStore`: the `ignored_hosts` table, a row per subject with the instant it is let
  back in) when it is built, and the server builds it at start, so a store that cannot be read stops the start. `Propose`, which every
  announcement runs under the queue's lock, asks memory only. `Ignore` writes the store first, outside that lock, then memory; a store
  that refuses (`StoreUnavailableException`, 503) leaves the host waiting and not set aside. The instant is absolute, so a restart does
  not extend the 24 hours, and the bound `MaxIgnored` is kept by the store's write as by memory, the subject let back in soonest going
  first. The hosts that wait stay in memory: a host announces again within seconds, and what it proposed is untrusted text that
  expires with the host. **Limit**: an `Ignore` that timed out may have been applied, and then the host is set aside in the store
  while it still waits in memory until it announces again after the next start.
  `[CI: EnrollmentQueueTests, RightsRoutesTests; SqlStoreTests]`
- **Deployments and runs are decided under one lock.** `DeploymentManager` is what the routes call, over three
  parts and the one `DeploymentLedger` they share: `DeploymentService` (the deployments), `RunQueue` (the queue
  and the dispatch) and `FaultInjection`. A decision that reads both sides, such as a deployment refused while a run of
  its pipeline is queued or in flight, is taken under the ledger's lock; give a part no lock of its own.
  `[CI: RunQueueTests]` `[unchecked: the lock itself]`
- **Bounded concurrency per data node, first come first served.** `RunDispatch` decides, at each
  enqueue and each finish, which waiting runs `RunQueue` sends. `Coordinator:Runs:MaxPerDataNode`
  (default 1, from 1 to 64; keep it no higher than each data node's `MaxRuns`) caps concurrent runs per data node;
  runs of the same pipeline, or sharing a sink brick, never overlap. A binding without a brick, a brick absent from
  the inventory snapshot, or a fixed-plan fragment without brick composition (raw YAML) holds whole-node exclusivity
  (`ExclusiveNodes`, true fail-closed). Source bricks may be read concurrently when the node's cap allows.
  Exclusivity keys on brick identity (`node/brick`), not underlying physical URI or table: distinct brick ids pointing
  at the same target (including incremental readers with cursors) are not mutually excluded when `MaxPerDataNode > 1`.
  A run's data nodes are the nodes its deployment's bindings name
  (a fixed plan's, its fragments' nodes) that the inventory does not list as runners; a node it does not know counts
  (fail-closed). A run holds them from being sent until it finishes, and is never sent twice. Its plan is computed afterwards, and
  a plan that reaches a data node the run does not hold is refused (`RunDispatch.Unheld`). A runner never counts, so its fragments of two runs share
  its host with no resource bound. With no id, `/api/runs/cancel` refuses (409) while several runs
  are in flight rather than guess. `[CI: RunDispatchTests, RunQueueTests, ArmedDeploymentTests] [local: the lab's smoke.py library and sandbox]`
- **A node is one identity carried by one or more replicas, and `ReplicaRegistry` is the one table of
  them.** `NodeInventory` adds what the registry does not hold: the name the rights give the node, the
  groups, the last announcement of a node with no replica connected, and the page's view. The node is
  online while any replica is connected, and shows the announcement of the connected replica that
  arrived last (a reconnection of the same host does not change which); `NodeView.Replicas` lists each
  with the runs placed on it, a hash of its bricks and the protection of its data plane as the coordinator reads it
  (`DataPlaneProtection`, `KeyId`), and `ReplicasDisagree` says two connected replicas offer different bricks while
  `ReplicasDisagreeOnProtection` says they announce a different level or key id. The latter is a signal and never a
  refusal: every replica stays admitted, and `NodeChannelHub.Announce` tells it once to the log (`NewProtectionDisagreement`),
  not at each announcement of the same difference. `Coordinator:DataPlane:RequiredProtection`
  (`CoordinatorServerOptions.RequiredProtection`, validated at start through `ProtectionPolicy`) reaches admission as the
  `AdmissionOptions` that `AddCoordinatorServer` registers, and `NodeInventory` reads the same one: a replica below it is
  `NodeReplica.BelowRequiredProtection` (the level required is `NodeView.RequiredProtection`), is told to the log once per level it
  announces, by replica (`NewProtectionShortfall`), and stays connected, listed and admitted as a replica, eligible for nothing
  (`src/DtPipe.Coordinator/CLAUDE.md`). **What answers a read is what the node shows**: a read (a preview, a sample, a source or sink
  check, a brick's text) goes to one of the connected replicas that offer the bricks of the one that arrived last
  (`ReplicaRegistry.Readable`), the one with the fewest runs and reads in flight, so during a rolling update a new brick is never asked
  of the replica that lacks it, and the one on its way out takes no new read. An answer stands, one that says the read failed
  included; a brick read its replica did not answer (`NoAnswerException`: its connection was lost, or its host was stopping) is asked once
  more of another of them. A brick's text and a runner's `ValidateJob` are asked once. **A replica is sent at most
  `Coordinator:Nodes:ReadsPerReplica` reads at a time** (default 2, from 1 to 64; the node's own bound is `MaxBrickReads`):
  `NodeRequests` takes a place with `ReplicaRegistry.TakeReadAsync`, which picks the replica and counts the read in one step, serves
  the reads of a node first come first served, and ends a wait with null when no replica is connected; the read's bound starts
  when `AskAsync` sends it, never while it waits, and the place goes back in a `finally`. A caller may bound the wait apart from the
  read (`wait`, past which the read is a `TimeoutException` and nothing is sent): `BindingVerifier`, which no request's token ends, waits
  the age an observation counts for, since a coordinator that starts asks for all of them at once. The count is in memory: no store keeps it. `Disconnect` interrupts
  the connections of every replica of an identity, and `PUT /api/rights/identities/{id}` does it when the
  name or the **groups** change, or when the identity goes from enabled to disabled: a replica's data plane
  client holds the groups it registered with, and until it registers again admission places no run on it; a
  disabled identity's replicas are cut at once, and the runs placed on them end with them. Enabling an
  identity again cuts nothing, no host of it being connected. An edit that leaves out a field (`name`,
  `description`, `groups` or `enabled`) leaves it as the identity has it: the omission neither enables, renames
  nor empties. `Origin`, where a replica says it runs, is untrusted
  text: cut at `Announce`, the ground of no decision; the protection it announces is read through `ReplicaView`, never as text.
  `[CI: NodeChannelHubTests, RequiredProtectionSettingTests, RightsRoutesTests] [local: the lab's smoke.py rights - identity, disabled; tools/campaign.py F3, S7]`
  `[CI: Coordinator.Tests ReplicaRegistryTests; Server.Tests NodeReadQueueTests, NodeReadReplicaTests — a replica's reads]`
- **The Nodes page says how each replica protects the data plane, and never judges it.** A replica's chip, in the node's drawer, is the level the server
  reads of its announcement (`NodeReplica.DataPlaneProtection`, with the start of `KeyId` when the level has a key, never a key).
  `core.js` holds the one table of the pages' words for a level, keyed by the words of `DataPlaneProtections`: a word it has no
  entry for shows as the server wrote it, escaped, and a replica with none is unknown, never in clear and never sealed.
  `NodeView.ReplicasDisagreeOnProtection` is a warning under the replicas' title and `NodeReplica.BelowRequiredProtection` a marker
  on the replica, away or connected, named with `NodeView.RequiredProtection`. The page compares no two levels and derives neither
  flag from the replicas' words. `[CI: StateWireTests (The_Nodes_Route_Writes_The_Protection_Of_Each_Replica_Under_The_Names_The_Nodes_Page_Reads)]`
  `[local: ui_check.py]` `[unchecked: the pages, which no test plays in a browser]`
- **The Nodes page's drawer of a brick shows what the node announced, and the node judges what a person chooses.** The address
  `#/nodes/<node>/<brick>?tab=` opens it, written by `history.replaceState` and read at mount. Its Parameters tab lists each declaration
  as announced (type, `enum` values, default, cursor marker); its YAML tab gives the reference (`BrickView.Yaml`) and the parameters
  written in the syntax of `REFERENCE.md#parameters-of-a-branch` **from the announcement**, said so, never as the brick's text; its
  button "Read from <node>", the designer's (`data-needs`), reads the text from `GET /api/bricks/{node}/{id}/text` when clicked, never at
  an event, and shows it in a code block or the refusal whole, kept by the page only while the drawer shows the brick. Its Preview posts `{}` when no value is chosen and `{ "parameters": { … } }` with the chosen values alone when
  one is, the two requests the contract tells apart (see "What `dtpipe studio` calls is a contract"), and shows the node's refusal
  whole. Its Cursor tab gives the announced role, the column or the default and the parameters declared `per-value`, and says
  "unknown" as it is; a row's bookmark (`core.js` `icon`) is one mark for a sink that keeps and a source that reads, the dashed
  one with a question mark for a node that does not say, and no mark for none, never drawn from a `per-value` parameter. A row's `preview`
  button is the designer's, like the drawer's. The drawer launches no run. Its Overview lists the pipelines that reference the brick
  and its Cursor tab the entries kept on it, both read from `GET /api/bricks/{node}/{id}/usage` once each time the drawer opens, never
  at an event: see "Where a brick is used". A text a node announced reaches the document through `esc` only.
  `[local: ui_check.py]` `[unchecked: the pages, which no test plays in a browser]`
- **The Nodes page's Map draws the node topology as `/api/nodes/topology` reports it.** `NodeTopology` derives node-to-node links from the
  library (`BrickReferences.In`, `JobGraph.Parse`) and judges each against `RightsStore`: a direct hop checks `CanSend` on every pair of
  groups; a runner hop (`ViaRunner`) enforces transitive origin closure (`CanSend` between the source and target groups, aligned with
  `PlanBuilder`) beside an active runner's two hops (or an open runner group), never merging groups across runners. `MatrixEdges` lists
  non-runner node pairs allowed directly by the matrix. The result is cached across `NodeTopology.Subjects` (`nodes`, `rights`, `library`,
  `deploy`, `deployments`). The Map (`?view=map`) renders `logical` (source → sink) and `physical` (via runners) modes with ego-centric
  focus and link drawers, and derives no reachability rule of its own. `[CI: NodeTopologyTests, RouteTableTests]` `[local: ui_check.py]`
  `[unchecked: pages, no test plays in browser]`
- **A run names who launched it, and a service may launch it only once.** `RunView.LaunchedBy` is a person's email or the id of
  the identity that launched it, a service or a person verified by a key, or `CallerOf`'s name for a person of the provider with
  none (an id holds no `@`, and no two identities share one, so a
  launcher's id names its own runs only); `RunQueue.Launch` takes the author and an optional `Idempotency-Key`, which means something only
  with its author: the lookup is `(LaunchedBy, key)` among the runs queued or in flight and the journaled ones, taken under the
  ledger's lock where the run is queued, and a run is journaled before it leaves the ledger, so a retry that races the end of the
  first finds it in one or the other. A repeat answers the first run whatever became of it (a new attempt takes a new key), the same
  key for another pipeline is a conflict, so is one with other parameter values than the first request gave (`RunView.Parameters`, the
  values as sent, compared by name with none and empty alike; the union is not needed, so the check precedes the deployment lookup), and
  a request with no key is never a repeat. The key lives as long as its run is
  journaled, which is among the latest runs that are over of its pipeline, as many as `Coordinator:Health:RunsKeptPerPipeline` says (10 by
  default, applied at start as when recording): that many later runs of that pipeline end it. A run in flight when the server stops is ended at the next
  start (`RunJournal.RestartedRefusal`) and answers its key as that run. `RunJournal.Find` scans every kept run, `List`'s limit being a page.
  `[CI: RunQueueTests, RunJournalTests, ServiceRoutesTests] [local: the lab's smoke.py bricks - a service launches a run]`
- **A state is written as a lowercase word, by the converter on the property that carries it.** `RunView.State` and
  `DeploymentView.State` are a `RunState` and a `DeploymentState`; the pages, the event stream and the journal's documents
  carry the name of the value in lowercase, never as declared. Where no property carries a deployment's state (the
  `deploy` event, the text of a refusal), `StateWords.Word` writes it; `undeployed` is the word of an event, not a
  state. A journal document whose state is none of the values, or a number, is skipped when the server starts. The pages
  show `cancelled` as "stopped" through `runStateLabel` (`core.js`) and key their styles and tests on the word received.
  `[CI: StateWireTests, RunQueueTests]`
- **A run is journaled as it goes, and a restart ends what it interrupted.** `RunJournal` keeps the runs in an `IRunStore`, which is
  `SqlRunStore`: the `runs` table (a document per run, whether it is over, its instant), the `owed` table and the `counters` table that draws ids. `RunQueue` draws the id and writes the run when it is queued (under the ledger's lock, before
  the ticket is visible), when it starts and when it ends. History (`List`, `Find`, `PipelineHealth`) holds the runs that are over and
  is read from memory, loaded at start: one coordinator writes the store, so the history in memory is the store's, and a key's
  lookup `(LaunchedBy, key)` costs no call to the store under the ledger's lock. **The history keeps the latest runs that are over
  of each pipeline**, as many as `CoordinatorServerOptions.RunsKeptPerPipeline` (`Coordinator:Health:RunsKeptPerPipeline`, 10 by default, 1 to
  1000, a value outside that stops the start; the journal is built with it and holds no count of its own): the journal decides and names the runs it drops, and the store erases
  them by id, in the write that ends the run that pushed them out (`IRunStore.Put`) and, for what `Load` returned, at start
  (`IRunStore.Forget`), so a database that holds more shrinks. The runs of no pipeline share one bucket, and the runs of a pipeline
  that left the library are kept like any other. A store that cannot erase leaves the documents until the next start cuts them. The
  pages read a pipeline's last run at `GET /api/runs/last` (the latest run that is over of each pipeline, however long ago it ended)
  and its journal at `GET /api/runs?pipeline=&state=`, whose `limit` is a page of at most 500 and whose `X-Total-Count` is how many runs
  answer the two filters before the page cuts them, counted in the same pass as the page (`RunJournal.Page`); a pipeline's page lists
  its runs in flight from the queue and its latest five from that journal. A run has an address,
  `GET /api/runs/{id}` (in flight, queued or journaled; 404 once the retention let it go), which the literal `last` and `queue` outrank.
  The Events view is the page's own memory of `/api/events` (`LOG_CAPACITY` lines in `core.js`), a run id on a line is the node's word
  and only ever a link to `#/runs/<id>`, and the view keeps nothing.
  **A run not yet over that the store cannot keep
  throws `StoreUnavailableException`** (503 from the middleware of `CoordinatorServer`), so none is queued or started
  without its record; a run that is over is kept in memory whatever the store says and only logged, and a store that missed it
  leaves it in flight for the next start to end. A call that finds the connection lost fails at once. At start `RunJournal` gives each run it finds queued or running the state `error` and `RestartedRefusal`, and owes
  the fragments of the ones that had started (`RunJournal.Owed`, written to the store before the run is ended, and kept until a replica gives
  the fragment up or a day passes); `OrphanRuns` asks every replica of an owed fragment's node, once, when it announces with
  its data plane client (`NodeChannelHub.Announce`, off the hub's thread), to abandon it, until a replica answers that it held it,
  so a second restart before the replicas announce keeps the obligation; the authority is the journal, never what an announcement says. **An id is never given twice**: the counter is raised at start to
  the highest id read and never lowered, and a store with no counter and no run (a first start, or a database that lost its data) refuses
  to start unless `Coordinator:Initialize` is true, since the ids would begin again. A write is durable before its call returns (`synchronous=FULL` on SQLite, the commit on a server).
  A reason that goes into `RunView.Refusal` is the server's own text, never a driver's message.
  A run that had started carries `RunView.SinkMayBePartial` (also in `/service/runs`), true: its fragments had been launched and a sink may hold part of
  what they wrote. It is a label only: nothing ranks resumption strategies or reruns the run, and a run that was only queued, or that ended any other way, has none.
  **A run says why in one line, and saying it changes nothing**: `RunView.Reason` is derived each time it is read from `Result` and `Refusal`
  (the first line of the failing fragment's own error, the fragment that stopped answering, an edge, a receiver or the columns of a source said in words, a refusal
  without the runner it was tried on), read from `RunResult.CauseKind` when the result has one and, for a result kept without it, guessed
  from the reports, in one function (`FailureLine`); never stored as a verdict and never an input to one: state, `Result` and `Refusal` are what the run reports, and a cancelled
  or successful run has no reason. The pages show it wherever a run is shown (`endNotes` in `core.js`), and count rows as
  `rowsCrossed` does, on every edge. An event of `/api/events` carries `at`, when it happened, so a page opened later dates the
  backlog it replays by it; a replica whose connection dropped carries `awaySince` and `givenUpAt` in the nodes' snapshot.
  `[CI: RunJournalTests (the label, the page and its total), StateWireTests (the filter, the header, a run's address), RunQueueTests, OrphanRunsTests, NodeChannelHubTests; SqlStoreTests; RouteTableTests] [local: tools/campaign.py F4]` `[unchecked: a wired
  child with nothing to write ends only once a relay touches its torn-down transfer]`
- **A frame of the event stream says which event it is and which process sent it.** A frame of `/api/events` that comes from `EventBus` carries
  `seq`, its number (one more than the last, in the order every subscriber receives them), and `boot`, the id of the bus: `Seq` restarts at 1
  with each process, so two processes are told apart by `boot`, which a coordinator that takes over behind the same address changes. The three
  snapshots written first (`nodes`, `state`, `deployments`) come from no event and carry neither. A `log` line sent from the backlog (the last
  150) carries `replay: true`, a live one carries no flag: `Subscribe` takes the backlog and the subscription under one lock, so an event is in
  one and never in both, and on a connection under one `boot` a `seq` never follows a larger one. The stream has no resumption: a reader that needs more asks the routes. **The stream is a WebSocket, never server-sent events**: a
  proxy in front may hold a streamed response whole (the page never saw it open) and cut it after its idle timeout, where a WebSocket
  crosses. `GET /api/events` answers 400 to a request that is no upgrade; each frame is one JSON text message; WebSocket ping frames
  every 10 s (with a 20 s `KeepAliveTimeout`) and application-level `{"type":"ping"}` frames every 15 s of silence keep gateways from
  timing out a quiet socket and let the page detect zombie connections; `ApplicationStopping` ends active streams on shutdown with a
  bounded `CloseOutputAsync`; and an `Origin` that is not the request's own (`Coordinator:PublicUrl` makes it the public address) is
  refused 403, since the cookie rides an upgrade that no CORS rule judges (a client that is no browser sends none). A reader ignores a member it does not know. The pages (`core.js`) take a `log`
  line when its `boot` is not the one they hold or its `seq` is past the greatest they took under it, and a frame with neither as they
  always did: a line is lost never, and a duplicate is possible only when `boot` changes. The mark lives beside `store.logs`, which Clear
  and the capacity cut would let a line back into. The Events tab's badge counts what is news to the page: a line replayed to its first
  connection is not, any other is, a line replayed after a cut that the page did not hold included.
  **The stream sends only `log` lines again, so a page reads its state again at every opening of the stream, the first included**: it
  reads `STATE_READS` (`core.js`, the one list `start()` reads too, `me` and `info` aside), holds the events that arrive meanwhile (all but
  `log` lines, which are no state) and applies them over the answers in the order they came, so an answer older than an event never
  undoes it; a stream that opens again while a read is pending hands the held events to the newer read, and only that one's answers are
  applied. `onopen` suffices because the route subscribes to the bus before the upgrade (`Subscribe` precedes every write,
  and no middleware upgrades earlier): an event published after the subscription arrives on the stream and one published
  before it is in the answers. On initial `start()`, opening the stream performs the first `resync()` directly, and a socket slower
  to open than 1.5 s gets a first read through `resync()` too, never beside it, so the read the opening starts supersedes it; on reconnects it
  uses exponential backoff with jitter, a 45 s silence watchdog, `visibilitychange` / `online` recovery, and a `/api/me` probe after repeated
  handshake failures: an expired session reloads to sign in again, and one that holds sets `store.streamBlocked`, which the status pill
  says as *no live updates* (`docs/deploy/security.md` names the proxy's part) until the stream opens. The page
  then tells the views `nodes`, `bricks`, `deployments`, `runs`, `journal`, `library` and `rights`, those that load their own data
  included. A read that fails or does not answer in 15 seconds is said in a toast, and the page keeps what the events made: it stays
  stale until the stream opens again. The "run over" line the Events view writes for a `run` event is written for an event the page
  received: a run that ended before the first opening or during a cut has none.
  `[CI: StateWireTests (the frame, the origin, the refusal of a request that is no upgrade)] [unchecked: the pages, which no test plays in a browser]`
- **A transport line during a requested cancellation is shown as information, and nothing reads it.** `NodeLogLine.Category` is the
  category of the logger that wrote the line (`NodeLogForwarder` fills it); `NodeChannelHub.ReportLog` shows a warning or an error of
  `LogCategories.IsTransport` as information, with its label, when the replica that reported it holds runs and the requester asked to
  cancel every one of them (`NodeInventory.IsWindingDown`, fed by `RunQueue`'s cancel and cleared when the run ends). The category
  decides, never the message; the line is kept, a run's own teardown (the orchestrator's) is no requested cancellation, and no state,
  code or verdict reads the classification. `NodeChannelHub.ReportLog` sets `Node` to the name the rights gave the connection and keeps
  the rest as the node wrote it, `NodeLogLine.RunId` included (the run of the fragment that logged, null outside one): no lookup per
  line, a label for reading that no state or verdict reads. A line the coordinator writes itself has no run.
  `[CI: RunQueueTests, NodeChannelHubTests; Hosting.Tests NodeLogForwarderTests]`
  `[unchecked: that a real transfer's lines all arrive before its run ends]`
- **A run that was placed records the replica of each fragment.** `RunJournal` keeps the `RunResult` whole,
  `RunResult.Replicas` included: an instance id and the `Origin` the replica announced, untrusted text the pages
  escape. A run refused at admission has none, and a document that names none reads as a run with none. The result's
  `EdgeCount.ProducerProtection` and `ConsumerProtection` (what each end's client reported it applied to the edge, a word or null) are kept
  and rendered by the same record, `GET /api/runs/{id}` and the lists included: no route of their own, and a document that names none
  reads with both ends unknown.
  `[CI: RunJournalTests, StateWireTests]` `[unchecked: the pages' escaping of Origin]`
- **The run pages say what each end of an edge reported and what a cause names, and read no verdict and no sentence.** A run's edge
  table gives a word per end from `EdgeCount.ProducerProtection` and `ConsumerProtection`, through the table of words of `core.js`:
  null, and a run kept without the field, are unknown, never in clear and never sealed, and a word the table has no entry for shows
  as the server wrote it, escaped. Nothing is drawn from the two ends: the verdict is the run's cause. `RunResult.CauseKind` says how
  a cause reads (`causeKindChip`, `causeLine`): an edge, a receiver that does not acknowledge and a source that is refused are said as such, any other kind
  and an absent one read as a fragment or a sentence, and no text is parsed to learn what a cause names. A refusal and a reason
  are the server's lines, shown whole. The health cause `protection-mismatch` reaches the pages by the health read alone
  (`pipeline-status.js`). `[local: ui_check.py]` `[unchecked: the pages, which no test plays in a browser]`
- **A run names the subject and the groups of each fragment's node.** `RunQueue` reads them from the
  rights when the run starts, through `LaunchPlanner.RunFragmentsOf` (`RightsStore.SubjectOf`: the client id of
  the identity named after the fragment's node, the `sub` its tokens carry; `GroupsOf`), and puts them in each
  `RunFragment`; admission
  then places the run only on replicas whose connection attests that subject and whose data plane client holds
  exactly those groups. A node that no identity carries any more, or whose identity is disabled, refuses the
  run (`refused`), and the server never sets `AdmissionOptions.AdmitUnboundFragments`.
  `[CI: RightsStoreTests, DeploymentManagerTests (disabled, removed), RunQueueTests] [local: the lab's smoke.py rights - a foreign replica]`
- **One source of rights.** `RightsStore` holds the identities and the flow matrix;
  `RightsFlowControl` replaces TransportR's `IFlowControlService`, so the hub checks the matrix as
  it is now on every transfer, and the planner and a deployment check every edge against it, each by one
  pass of `IPlanRegistry` (`PlanFlow`) and in the same sentence, a plan made under an earlier matrix included. A
  node in several groups sends only if every one of its groups may send to every group of the
  receiver, on both sides, and an edge carries the groups of both ends: a `PlannedEdge`'s `ProducerGroups` are the
  producer's node's groups and, transitively, those of every unit it reads (`from`, `ref`), so a runner hop requires
  authorization from each upstream source group to the consumer groups. The closure is exact, never widened to every unit a
  runner holds: a branch reads no alias it does not declare (`DuckDBSqlProcessorEdgesOnlyTests`), and a runner's fragment
  reaches no file or database (`RunnerEndpoints`), so two flows through one runner need no grant between their groups. A
  cycle among the units refuses the plan, naming them, and so does a step two of whose inputs come from one unit, whatever
  nodes they run on: `RepeatedReading` (`DtPipe.Jobs`), the engine's own rule, read on the whole job because the child of a
  fragment sees only its own branches. `[CI: PlanRightsTests]` `*` in the matrix stands for any group on either side (such as `*` → `runner`
  and `runner` → `*`), while `*` → `*` and `*` as an identity group are refused. **A runner of the rights
  (`Identity.Runner`, a node's flag) is open without a row**: `RightsStore.Allowed` allows any flow to or from a group that
  such an identity holds (`RunnerGroups`), and the closure above still decides what crosses it, so `data` → `data` stays the
  administrator's. The flag is the rights', never the announcement's, since an announcement is a host's own word: such a
  group belongs to runners alone (`CheckRunnerGroups`, on every write and every load), and a host that announces data under a
  runner's identity is refused at the announcement. Never add a second matrix. The matrix changes whole
  (`PUT /api/rights/matrix`) or by edges added beside it, which revoke nothing, so two administrators who add at once keep both:
  `POST /api/rights/matrix/edges` (the page sends the pairs of groups a plan's refused edges lack, which `GET
  /api/library/{id}/plan` gives as `missingFlows`, judged by `RightsStore.MissingFlows` with the rule a transfer is judged by, a
  runner's groups open included: the page never judges the matrix, and a copy of the rule that forgot the runners listed open pairs as
  missing), and `exchangeWithRunners` on a
  node added or accepted, in the same change as the identity, both ways between its groups and those the rights give every runner the
  inventory knows (a runner of the rights needs no edge and is left out; for any other the inventory says which node is a runner, its
  announcement does; no runner known refuses the request).
  `[CI: FlowMatrixEvaluationTests, MatrixEdgesTests, LaunchRoutesTests, PlanRightsTests, RunnerFlowTests; NodeChannelHubTests] [local: the lab's smoke.py rights]`
- **A library pipeline is planned when it is launched, and the runner is chosen by one function.** `RunQueue.RunOneAsync`, once
  the run is sent and outside the ledger's lock, asks `LaunchPlanner.ChooseAsync` for the plan of the armed job under the armed
  bindings, and so do `GET /api/library/{id}/plan` (the plan a launch would make now, nothing written) and arming. The
  runners online are tried by runs in flight, then by name; the first whose plan is deployable (the planner already judges its edges
  against the matrix, which is how a runner in the wrong groups is skipped), whose every fragment has an eligible replica and
  whose every edge has a pair of connected replicas that join (`ReplicaAdmission.EdgeRefusals`, which is how a runner that
  protects the data plane otherwise than its nodes is skipped) is used. A plan that does not use the runner fails whichever is
  chosen and is returned at once; when none serves, the refusal names each runner and why. `NodeInventory.PreferredRunner` is for
  reads that need any runner, never a plan. The groups a plan names are the rights' at that moment, so a node's groups changing
  needs no redistribution.
  `[CI: ArmedDeploymentTests, LaunchRoutesTests, PlanRightsTests, RightsStoreTests] [local: the lab's smoke.py rights - several groups]`
- **The plan route says how each edge of a deployable plan is protected, and the page shows it.** `Launch.EdgeProtections` is
  what `LaunchPlanner.EligibilityAsync` judged once (`ReplicaAdmission.EdgeJudgments`, which `EdgeRefusals` projects), for the
  plan that is returned: the first candidate's when no runner serves, and none when the planner refused the plan or a node of it has
  no usable identity. `GET /api/library/{id}/plan` writes it as `edgeProtections` beside `plan`, so the field is filled for an edge
  that admission then refuses, whose plan reads as not deployable, and is empty for a plan with no edge. `PlannedEdge`,
  `LaunchCause` and the health read are unchanged: the cause `protection-mismatch` stays a sentence, and a page learns which edge
  fails from this field, never from that sentence. The studio reads no plan route: it reads the same judgment of a job text,
  `/api/edges/protections` (see "What `dtpipe studio` calls is a contract"). The pipeline's page draws the field and nothing
  else (`edgeProtectionMark` in `placement.js`, shared by the `library-detail.js` canvas and its `drawLanes` fallback, through the table of
  words of `core.js`): a closed lock and the word for an edge held at a level that seals, a
  broken red one for an edge with a refusal, the server's sentence in its title and never read, and no mark for an edge in clear.
  A null level and refusal are unknown and, like an answer with the field empty or absent, draw as the diagram always did, the
  legend included. The page compares no two levels, and the protection a run reported is never drawn on the plan's edges.
  The page reads the plan again on a `nodes` event as it does on `rights`, since the judgment of an edge, the runner and what Deploy
  can arm follow the connected replicas: a burst of events asks for one read, and a read of the plan that begins meanwhile takes its
  place, so a stream's opening, which tells `nodes`, `library` and `rights` together, adds none.
  `[CI: LaunchRoutesTests]` `[local: ui_check.py]` `[unchecked: the pages, which no test plays in a browser]`
- **An edge whose ends cannot join is refused at arming and at registration, by name, and judged on connected replicas
  only.** Arming (`LaunchPlanner.ChooseAsync`, a runner at a time) and the registration of a plan fixed by hand
  (`DeploymentService.DeployAsync`, after the matrix and before the nodes' presence, its runner fixed) refuse an edge whose two
  nodes each have a connected replica when no pair of them joins (`src/DtPipe.Coordinator/CLAUDE.md`), in the sentence
  `edge P -> C: P …, C ….` with the words of `ReplicaProtection.Words`, a health cause `protection-mismatch`. A node with no
  connected replica is not judged here, and replicas that differ within a node pass while a pair of them joins: admission's joint
  choice decides the run. A replica below the deployment's required protection is no end of a pair, so a node whose connected
  replicas are all below it is a node with no eligible replica (`no-eligible-replica`), never a `protection-mismatch`. A save
  into the library plans nothing and is not judged. `[CI: ArmedDeploymentTests]`
- **A run records the plan it ran.** `RunView.Plan` (`RunPlan`): the plan's id, the runner it used, each fragment at its version, and
  each binding with the brick version it met and its mode's verdict. A run refused before it had a plan has none.
  `[CI: ArmedDeploymentTests, RunJournalTests]`
- **A cursor is kept per sink branch and per key, and only at the verdict of the run.** `CursorKeeper` holds a `CursorRecord` per
  (pipeline, sink alias, key) in memory (the truth, read once at start) and in `ICursorStore` (the `cursors` table; the store is
  written first). **The key** (`CursorRecord.Key`) is the value of each parameter the sink or source brick declares `per-value`, as the
  catalog announces it, a default counting as a value; empty when none does. **The store keeps one document per (pipeline, alias)**:
  the record alone when its only entry is that of the empty key (a coordinator that keys no cursor reads it), `{"entries": [record, …]}`
  otherwise, each record naming its key, with no change to the table or to `ICursorStore`; a document that is one record with no
  `entries` reads as the entry of the empty key, so a cursor kept in that form is served as it was, and an entry that
  names another cursor, or a key its document already holds, is skipped with a warning. **One write gate**, on the model of
  `RightsStore`: `Commit`, `Set` and `Reset` pass `CursorKeeper.Write` one at a time, from reading the document in memory to publishing
  it, the store written in between, so two writers of one document never write over each other's entry; a reader (`Has`, `Of`, `All`,
  `Judge`) takes the entries in memory, replaced whole, without waiting. `CursorKeeper.Judge` is the one judge of a plan's cursors and
  never throws: where each starts or the sentence that refuses it, a sentence that names the key of an entry that has one.
  `RunQueue.RunOneAsync` asks `Launches` after the plan, its projection (it raises the first refusal), which puts the kept value of the
  entry of the run's key in the `RunFragment` of the one source brick upstream of the sink (through `plan.Units` dependencies). A key
  with no entry starts from the default of the token, unless another entry of the alias was kept on a brick that changed since (another
  sink or source, another version; its values are not compared): then the run is refused by name, naming the alias, its key, the stale
  entry and the brick, until a person resets the cursor or sets a value. It asks `Commit` after `RunOutcome.Succeeded`, before the run
  leaves the ledger, so the next run of the pipeline reads it, and `Commit` replaces the entry of the run's key and leaves the others;
  the run records what became of each cursor (`RunView.Cursors`: kept, or the reason it was not, a store that refuses included, which
  leaves the run succeeded). The record keeps the versions of the sink and source bricks and the values of the parameters each declares
  with no marker (`CursorBasis`, `Parameters` null when absent, read as no values; a marker this coordinator does not know reads as
  none); a `shared` value is neither kept nor compared. The judge refuses the run by name when either version or such a value changed, a
  sink or source is gone, or a sink has several sources; two cursors read from one fragment when entries of two aliases that one run
  could read together do. The health judges no values (`Judge` with null `values`): it launches nothing, it judges every kept entry on
  the versions, and a key with no entry is never critical. `PipelineHealth` reads the same judge on `launch.Plan`, and only when
  `launch.Ok`, as a launch does: a plan refused may have lost the fragment of a sink, which the judge would read as a cursor to reset.
  Each refusal is a critical `cursor` cause carrying its `Alias` and, when it is about one entry that has a key, that `Key` (`CursorJudgment.Key`, `HealthCause.Key`); no page judges a cursor. A person's `PUT` keeps no basis and no run,
  before any run or after one: the first run that follows adopts the bricks it meets, so a value set after a brick changed serves the run
  the change refused. **A launch beside a run of the same key is refused, one of another key queued.** The key of a launch is
  `CursorKeeper.LaunchKey`: read off what the catalog announces of the bricks the deployment names (an armed one's bindings, a fixed
  plan's compositions), with no plan, outside the ledger's lock, and kept on the `Ticket`. `RunQueue.Launch` refuses a launch while a run
  of the pipeline with the same key is queued or in flight and the keeper `Has` an entry that key reads; a run of another key is queued,
  and the dispatch's one-run-per-data-node sends it after. When the run starts, `CursorKeeper.RunKey` reads its key again on its plan,
  and a run whose key changed meanwhile is refused (`Refused`) if a run of its new key is queued or in flight, so two runs of one
  pipeline and one key are never queued or in flight together once a cursor is kept under it. **The routes name an entry by the query string**
  (`?region=EU`, a parameter name once each, a value that is not empty; anything else is a 400 that names it). `GET` lists every entry and
  `CursorView.Key` (and the listing's) tells its key, empty when none, beside `Parameters`, the values of the base. `DELETE` with a key forgets
  that entry only (404 when there is none, no name judged) and without one every entry of the alias. `PUT` writes the entry of its key and
  creates it when there is none (no column, no basis), which is how a person leaves the refusal of a key with no entry beside a stale one
  without forgetting the rest; the key must be exactly the parameters the branch's sink or source brick declares `per-value`, each with a
  value of its `enum` (`CursorKeeper.SetRefusal`, a 409 naming the names and the values), so an entry written is an entry `Judge` would
  read. Those names are read off the plan the pipeline is deployed with (its sink and its one source, through `Shape`) and what the nodes
  announce of those two bricks now, the very reading `Judge` makes of a run's plan; an armed deployment read back after a restart holds no plan until a run plans it
  so `DeploymentService.PlanForNamesAsync` makes one now from the armed job and bindings, as `GET
  /api/library/{id}/plan` does, outside the ledger's lock and writing nothing (not `Deployment.Plan`, not the store, no event). When they
  cannot be known (not deployed, no plan can be made, no such branch, no one source, a brick not announced or offline, named) a `PUT` with a
  key is refused with that reason and writes nothing; a `PUT` with no
  key is refused when the cursor has a key (the names declared, or the key names of an entry already kept for the alias when they cannot be
  known) and otherwise sets the entry of the empty key. **Concurrency**, under the ledger's lock and then the keeper's gate: a `PUT` or a
  `DELETE` with a key is refused while a run of the pipeline whose ticket key agrees with it (`CursorKeeper.Agree`, the run would read that
  entry) is queued or in flight, and passes beside a run of another key, which is why the gate exists; a `DELETE` with no key and a `PUT`
  with no key (a cursor no parameter keys, whose empty entry every run reads) are refused beside any run of the pipeline.
  They publish `cursors` `{pipeline, alias, key}`, as `Commit` does for each cursor it kept (`CursorKeeper.KeyFor`), which ends the health
  read that holds `cursor` causes (`PipelineHealth.Subjects`); a set and a reset are logged with their author, the key and the value they
  replaced. Before the
  first cursor of a key exists the dispatch's one-run-per-data-node already serialises two runs. The routes are
  `CoordinatorApi.CursorsRoute` and `CursorRoute` (`CoordinatorApi.Cursor(id, alias, key)` writes the query): the reader group reads, the designer group (the right to launch) sets and resets, and
  `/service` has none. `GET /api/cursors` (the Cursors view) lists every kept cursor and says, per pipeline, `inLibrary` and `orphan`: an
  orphan is in no library pipeline and in no deployment (`DeployedPlanId`, a plan fixed by hand included), so no launch can read it, which
  holds because `RunQueue.Launch` refuses a pipeline that is not deployed; the server says it and the view infers nothing. A pipeline
  deleted from the library but still deployed is no orphan, and its row, like an orphan's, carries a Reset that calls the pipeline's own
  route, since no page of it exists; a pipeline of the library links to its page, where Set value and Reset are. The pipeline's page
  (`library-detail.js`) lists what `GET` returns, not what the plan holds, so a cursor whose branch left the plan shows, one row per
  (alias, key) with its key and the values of its base; each row carries the `cursor` causes of its `Alias` that name its key or none
  (`cursorProblems` in `core.js`, which the view shares), and Set value (type locked to the cursor's own, on a row that exists: the page
  creates no entry) and Reset call the routes above with the row's own key and show a refusal whole; the Reset of a row with no key
  says it forgets every entry of the alias. The buttons keep the alias for `data-cursor-set` and `data-cursor-reset` and tell the entry by
  `data-cursor-key`. `onEvent` takes `cursors` (`emit`,
  `refreshHealth`); the card reads again on it, on `journal` and at mount, so `RESYNC_KINDS` needs no entry of its own; the Cursors view
  reads again on `cursors`, `library` and `deployments`; the stream's opening tells `library` and `deployments` (not `cursors`), which
  reads the view again and covers a `cursors` missed while the stream was closed. `[unchecked: the page]` `[local: ui_check.py]`
  `[CI: CursorRunTests, CursorRoutesTests, CoordinatorContractTests, RunQueueTests, ArmedDeploymentTests, SqlStoreTests, RouteTableTests]` `[unchecked: a store write that times out and is applied]`
- **A data node runs only its bricks, which it composes by id, and the only steps it runs are those a source brick declares.**
  `PlanBuilder` gives a data node's fragment as `FragmentUnit`s and composes the job with
  `FragmentJob` (`DtPipe.Coordinator.Contracts`), the function the node calls again on its own
  declarations, so both hash the same bytes; a branch that is none of the node's bricks is a planner
  error naming why (`BrickRules`), never a job sent to run. Only planning by hand
  (`PlanMode.Manual`) sends a job as written, and only to a host that announces `raw-fragments`; the library
  and `AutoPlacer` never do. A branch that carries `transformers` passes on a data node only as the very brick that declares them,
  the host's gate included, so nothing the coordinator holds or sends adds, changes or removes a step there; it never sees one either,
  since a brick is announced by its version. `BrickRules.Processors` is the one list of processors, shared with `JobGraph`;
  it must equal the `stream-processor` entries of `dtpipe providers --format json`. The replica decides again at
  `Launch`, with the same function. `[CI: PipelineNode.Tests BrickRulesProcessorsTests; Hosting.Tests BrickStepsTests]
  [local: the lab's smoke.py bricks, sandbox]`
- **The parameters of a run are the union of what its bricks declare, computed once, by the planner.** A node announces each
  brick's declaration whole (`BrickInfo.Parameters`, enum values included; `BrickView.Parameters`), and `PlanBuilder.Build` joins them
  with `ParameterValues.Union` into `DistributionPlan.Parameters`, which `GET /api/library/{id}/plan` carries in `plan`: a page reads
  it and never joins or judges a declaration. A name two bricks declare differently is a plan error naming both as `node/brick`; a
  declaration that has no usable default is one too, since a launch gives a parameter its default until a run gives a value; a
  branch that declares `parameters:` on a runner is refused by its name. Each `PlannedFragment` names only the parameters its own
  bricks declare (`ParameterNames`), and `RunQueue` puts those names, with their values, on `RunFragment.Parameters`, never on a
  runner's fragment, and logs them with the run. A launch gives values by name (`parameters` of `/service/runs` and `/api/runs`);
  `RunQueue.RunOneAsync` judges them with `ParameterValues.ResolveAll` against the plan the run is made with, since the union is
  known only there (`Deployment.Plan` can be null after a restart or stale): a name outside the union, a value its type refuses or a
  parameter with neither is a `Refused` run naming it, before a cursor or a node is asked. The values the launcher gave stay on
  `RunView.Parameters`; what each fragment ran with, a default included, is `RunPlanFragment.Parameters`. A value is no part of a
  version, and never a secret. `[CI: PlanModeTests, RunQueueTests, CursorRunTests]`
  **The pipeline's page judges none of it**: `library-detail.js` reads the union from `plan.parameters`, offers the declared choices
  of an `enum` and the type and default of the others, and sends in `parameters` only what was chosen or typed (a value equal to the
  default and no value are two requests, which the key's replay compares); a refusal is read on the run (`Reason`, `refusal`), not at
  the `POST`. `[unchecked: the page; the lab's replay]`
- The pages are this library's `wwwroot`, which `dotnet publish` puts at the root of the `wwwroot` beside any host that
  references it, beside the host's own pages: `index.html` + `js/` (the coordinator's views, ES modules, no build). `/healthz`, the protected resource
  metadata (`CoordinatorApi.Metadata`, RFC 9728: the provider, the contract, the studio's client) and
  the key issuer's routes are the only anonymous routes, with `/livez`; `/health` is a monitor's and `/service` a launcher's. Verify a change with the lab's `./lab.sh smoke`, and a page change with
  `./lab.sh ui` too.
