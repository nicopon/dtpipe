using DtPipe.Jobs;
using DtPipe.Cli.Security;
using YamlDotNet.RepresentationModel;

namespace DtPipe.Cli.Studio;

/// <summary>What a variable is launched with in the studio: a keyring alias, or a text the person typed.</summary>
public sealed record StudioOverride(string? Keyring = null, string? Value = null);

/// <summary>
/// A <c>${{…}}</c> of a job as the page shows it. <see cref="Kind"/> is <c>env</c>, <c>keyring</c>,
/// <c>cursor</c> or <c>param</c>; <see cref="Defined"/> says whether the environment holds the variable, the
/// keyring the alias or a parameter has a default, never what; <see cref="Ready"/> whether a sample would resolve it.
/// A parameter carries its declaration as <see cref="Parameter"/>, and its chosen text, if any, as an override
/// of the text only, never a keyring alias: a value is never a secret.
/// </summary>
public sealed record StudioVariable(
    string Expression, string Kind, string Name, bool Defined, StudioOverride? Override, bool Ready, StudioParameter? Parameter = null);

/// <summary>
/// A parameter as the page shows it: what its declaration says, for the page to offer and never to judge. <see cref="Bricks"/>
/// are the keys of the bricks of the catalog that declare it, null when none does: a brick reads its parameters on its node.
/// </summary>
public sealed record StudioParameter(string Type, IReadOnlyList<string> Values, string? Default, IReadOnlyList<string>? Bricks = null);

/// <summary>
/// The parameters a brick of the catalog declares on its node (<see cref="BrickSampling.DeclaredBy"/>), keyed by <c>node/brick</c>:
/// a branch that references a brick declares none of its own, so the job's union adds these to those of its text branches.
/// </summary>
public sealed record BrickParameters(string Key, IReadOnlyList<ParameterDeclaration> Declarations);

/// <summary>
/// The variables of a job, read with the run's own grammar (<see cref="VariableTokens"/>),
/// and what a sample launches them with. A variable's name is the contract: the job keeps
/// <c>${{NAME}}</c>, and the studio, like a node in production, decides what it resolves to. The
/// page sees names and aliases, never a value it did not type. A <c>${{param://name}}</c> is none of that: it belongs to the
/// branch that declares it, <see cref="ParameterValues"/> judges its value, and it is armed apart from the variables so that no
/// resolver gives a value its type has not accepted.
/// </summary>
public sealed class StudioVariables(StudioLocalFiles local, ISecretsManager secrets)
{
    private const string KeyringPrefix = "keyring://";
    private const string CursorPrefix = "cursor://";

    private IReadOnlyList<string>? _aliases;

    /// <summary>
    /// The keyring's aliases, never their values, kept for the session: opening the keyring can ask the person and wait.
    /// <paramref name="refresh"/> reads it again, as a name the list lacks asks for. None when the keyring cannot be
    /// read, which is not kept.
    /// </summary>
    public IReadOnlyList<string> Aliases(bool refresh = false)
    {
        if (!refresh && _aliases is { } kept) return kept;
        try { return _aliases = ReservedAliases.Visible(secrets.ListSecrets()).Select(s => s.Key).Order(StringComparer.Ordinal).ToList(); }
        catch (Exception) { return []; }
    }

    /// <param name="job">The job's path, for the values chosen for it.</param>
    /// <param name="yaml">The job's text, whose branches declare their own parameters.</param>
    /// <param name="bricks">What the catalog says of the bricks the job references, null for none.</param>
    public IReadOnlyList<StudioVariable> Of(string? job, string yaml, IReadOnlyList<BrickParameters>? bricks = null)
    {
        var overrides = job is null ? new Dictionary<string, StudioOverride>() : local.ReadLaunch(job);
        // The keyring is opened only for a job that names it, once per session: on some systems opening it asks the person.
        // An alias the kept list lacks is looked for once more, so one added with `dtpipe secret set` is found without a restart.
        var refreshed = false;
        bool Holds(string alias)
        {
            if (Aliases().Contains(alias, StringComparer.OrdinalIgnoreCase)) return true;
            if (refreshed) return false;
            refreshed = true;
            return Aliases(refresh: true).Contains(alias, StringComparer.OrdinalIgnoreCase);
        }
        var variables = new List<StudioVariable>();
        var parameters = Union(yaml, bricks);
        var listed = new HashSet<string>(StringComparer.Ordinal);
        StudioVariable Parameter(string name)
        {
            parameters.TryGetValue(name, out var declared);
            var given = overrides.GetValueOrDefault(ParameterValues.Scheme + name)?.Value;
            var ready = declared is not null && ParameterValues.Resolve(declared, given).Refusal is null;
            var declaring = (bricks ?? []).Where(b => b.Declarations.Any(d => d.Name == name)).Select(b => b.Key).ToList();
            return new StudioVariable(ParameterValues.Scheme + name, "param", name, declared?.Default is not null,
                given is null ? null : new StudioOverride(Value: given), ready,
                declared is null ? null : new StudioParameter(declared.Type, declared.Values, declared.Default, declaring.Count == 0 ? null : declaring));
        }
        foreach (var expression in VariableTokens.Expressions(yaml))
        {
            if (VariableTokens.Refusal(expression) is { } refusal) throw new StudioRefusal(422, refusal);
            if (expression.StartsWith(ParameterValues.Scheme, StringComparison.OrdinalIgnoreCase))
            {
                var name = expression[ParameterValues.Scheme.Length..].Trim();
                if (listed.Add(name)) variables.Add(Parameter(name));
                continue;
            }
            if (expression.StartsWith(KeyringPrefix, StringComparison.OrdinalIgnoreCase))
            {
                var alias = expression[KeyringPrefix.Length..];
                var known = Holds(alias);
                variables.Add(new StudioVariable(expression, "keyring", alias, known, null, known));
            }
            else if (expression.StartsWith(CursorPrefix, StringComparison.OrdinalIgnoreCase))
                variables.Add(new StudioVariable(expression, "cursor", expression[CursorPrefix.Length..], true, null, true));
            else
            {
                // The process's own environment: a value armed for a running action is never in it.
                var defined = Environment.GetEnvironmentVariable(expression) is not null;
                var chosen = overrides.GetValueOrDefault(expression);
                var ready = chosen switch
                {
                    { Keyring: { } alias } => Holds(alias),
                    { Value: not null } => true,
                    _ => defined,
                };
                variables.Add(new StudioVariable(expression, "env", expression, defined, chosen, ready));
            }
        }
        // A brick's parameter is cited by no token of the job's text: the brick's own branch cites it, on its node.
        foreach (var name in parameters.Keys.Where(listed.Add).Order(StringComparer.Ordinal)) variables.Add(Parameter(name));
        return variables;
    }

    /// <summary>
    /// What a sample of <paramref name="yaml"/> would resolve its variables with, as text to hash: a typed text and a process
    /// variable by value, a keyring alias by its name, and a text chosen for a parameter that no token of the job cites (a brick's)
    /// by value. Never opens the keyring, so a changed keyring value is not seen; empty when the job names no variable and has none chosen.
    /// </summary>
    public string Fingerprint(string? job, string yaml)
    {
        var overrides = job is null ? new Dictionary<string, StudioOverride>() : local.ReadLaunch(job);
        var material = new System.Text.StringBuilder();
        foreach (var expression in VariableTokens.Expressions(yaml).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal))
        {
            if (VariableTokens.Refusal(expression) is not null || expression.StartsWith(CursorPrefix, StringComparison.OrdinalIgnoreCase)) continue;
            string resolved;
            if (expression.StartsWith(ParameterValues.Scheme, StringComparison.OrdinalIgnoreCase))
                resolved = overrides.GetValueOrDefault(ParameterValues.Scheme + expression[ParameterValues.Scheme.Length..].Trim())?.Value is { } typed ? "text:" + typed : "default";
            else if (expression.StartsWith(KeyringPrefix, StringComparison.OrdinalIgnoreCase)) resolved = "keyring:" + expression[KeyringPrefix.Length..];
            else resolved = overrides.GetValueOrDefault(expression) switch
            {
                { Keyring: { } alias } => "keyring:" + alias,
                { Value: { } text } => "text:" + text,
                _ => "env:" + Environment.GetEnvironmentVariable(expression),
            };
            material.Append(expression).Append('=').Append(resolved).Append('\0');
        }
        // A brick reads the text chosen for its parameters although no token of the job's text cites them: what a sample read depends on
        // them, so a text chosen for a parameter the job does not cite is part of what it was read with.
        var cited = VariableTokens.Expressions(yaml).ToHashSet(StringComparer.Ordinal);
        foreach (var (expression, chosen) in overrides.OrderBy(o => o.Key, StringComparer.Ordinal))
            if (expression.StartsWith(ParameterValues.Scheme, StringComparison.OrdinalIgnoreCase) && chosen.Value is { } text && !cited.Contains(expression))
                material.Append(expression).Append("=text:").Append(text).Append('\0');
        return material.ToString();
    }

    /// <summary>
    /// The values a sample of <paramref name="yaml"/> is launched with, by variable name: each one's chosen
    /// value, for <see cref="LaunchValues.Arm"/>. Refuses, naming them, the variables a run would leave unresolved.
    /// </summary>
    public IReadOnlyDictionary<string, string> LaunchEnvironment(string? job, string yaml)
    {
        var variables = Of(job, yaml).Where(v => v.Kind != "param").ToList();
        var missing = variables.Where(v => !v.Ready)
            .Select(v => v.Kind == "keyring" ? $"the keyring alias '{v.Name}'" : $"'{v.Name}'").ToList();
        if (missing.Count > 0)
            throw new StudioRefusal(422,
                $"Nothing resolves {string.Join(", ", missing)}: choose a value in the Variables tab, set it in the environment, or add the alias with dtpipe secret set.");

        var environment = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var v in variables.Where(v => v.Override is not null))
        {
            var value = v.Override!.Keyring is { } alias ? secrets.GetSecret(alias) : v.Override.Value;
            environment[v.Name] = value ?? throw new StudioRefusal(422, $"The keyring alias '{v.Override.Keyring}' has no value.");
        }
        return environment;
    }

    /// <summary>
    /// The values an action of <paramref name="yaml"/> gives its parameters, by name: only the texts the person chose, for
    /// <see cref="ParameterOverride.Arm"/>, since a parameter without one takes its default when the job is read. Refuses, before
    /// anything is read, written or created, a job whose parameters cannot all take a value, by the rule of
    /// <see cref="ParameterValues.ResolveAll"/>, those of its <paramref name="bricks"/> included. A text kept for a parameter
    /// the job no longer declares is not given, nor one that only a brick declares: the job it runs here holds no
    /// declaration for the engine to hand the text to, and the action's read of that brick's rows gives it to the brick's node instead
    /// (<see cref="BrickValues"/>).
    /// </summary>
    public IReadOnlyDictionary<string, string> LaunchParameters(string? job, string yaml, IReadOnlyList<BrickParameters>? bricks = null)
    {
        var union = Union(yaml, bricks);
        var given = new Dictionary<string, string>(StringComparer.Ordinal);
        if (union.Count == 0) return given;
        var overrides = job is null ? new Dictionary<string, StudioOverride>() : local.ReadLaunch(job);
        foreach (var name in union.Keys)
            if (overrides.GetValueOrDefault(ParameterValues.Scheme + name)?.Value is { } text) given[name] = text;
        if (ParameterValues.ResolveAll(union, given, "The job").Refusal is { } refusal)
            throw new StudioRefusal(422, $"A parameter has no usable value: {refusal} Choose it in the Variables tab.");
        var branches = bricks is { Count: > 0 } ? Union(yaml, null) : union;
        return given.Where(g => branches.ContainsKey(g.Key)).ToDictionary(g => g.Key, g => g.Value, StringComparer.Ordinal);
    }

    /// <summary>
    /// The values chosen for the job <paramref name="job"/> that a read of <paramref name="brick"/> is given, by name: the texts the
    /// person typed for the parameters its node declares, and no other (a node refuses a name it does not declare). Not judged here,
    /// the node judges them against its own declaration; a parameter with no text takes its default there. None for a brick that
    /// declares none, or a job that was never saved, whose choices are kept nowhere.
    /// </summary>
    public IReadOnlyDictionary<string, string> BrickValues(string? job, BrickParameters? brick)
    {
        var given = new Dictionary<string, string>(StringComparer.Ordinal);
        if (job is null || brick is null) return given;
        var overrides = local.ReadLaunch(job);
        foreach (var declaration in brick.Declarations)
            if (overrides.GetValueOrDefault(ParameterValues.Scheme + declaration.Name)?.Value is { } text) given[declaration.Name] = text;
        return given;
    }

    /// <summary>
    /// The parameters the branches of <paramref name="yaml"/> declare and those the catalog says its <paramref name="bricks"/>
    /// declare, joined by <see cref="ParameterValues.Union"/>; a refused declaration or a name declared two ways is a refusal naming
    /// it. A text that is not YAML declares none: the composition says what is wrong with it.
    /// </summary>
    private static IReadOnlyDictionary<string, ParameterDeclaration> Union(string yaml, IReadOnlyList<BrickParameters>? bricks)
    {
        YamlMappingNode job;
        try { job = JobYaml.Parse(yaml); }
        catch (Exception) { return new Dictionary<string, ParameterDeclaration>(StringComparer.Ordinal); }
        var (union, refusal) = ParameterValues.Of(JobYaml.Branches(job), (bricks ?? []).Select(b => (b.Key, b.Declarations)));
        return refusal is null ? union : throw new StudioRefusal(422, refusal);
    }
}
