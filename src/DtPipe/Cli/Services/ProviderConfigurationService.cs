using DtPipe.Cli.Infrastructure;
using DtPipe.Cli.Pipeline;
using DtPipe.Configuration;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Abstractions.Dag;
using DtPipe.Core.Models;
using DtPipe.Core.Options;


namespace DtPipe.Cli.Services;

/// <summary>
/// Responsible for merging and binding Job settings and CLI arguments
/// into the Options objects registered in the OptionsRegistry.
///
/// Two binding paths:
/// - CLI path: OptionBinder.BindCli reads adapter-specific flags directly from stage-scoped args
///   (ReaderArgs, WriterArgs). All adapter flags are declared via [ComponentOption].
/// - YAML path: OptionBinder.BindYaml reads from ProviderOptions dictionaries.
/// </summary>
public class ProviderConfigurationService
{
    private readonly IEnumerable<ICliContributor> _contributors;
    private readonly OptionsRegistry _registry;
    private readonly Pipeline.FlagRegistry? _lineFlags;

    /// <param name="lineFlags">
    /// Every flag the command line may carry. A stage slice holds more than the component's own
    /// options — the boundary token that opened it, the engine controls — and
    /// <see cref="Pipeline.OptionBinder.BindCli"/> needs this to tell a flag that belongs
    /// elsewhere from one nobody declares.
    /// </param>
    public ProviderConfigurationService(IEnumerable<ICliContributor> contributors, OptionsRegistry registry,
        Pipeline.FlagRegistry? lineFlags = null)
    {
        _contributors = contributors;
        _registry = registry;
        _lineFlags = lineFlags;
    }

    public void BindOptions(JobDefinition job, Pipeline.CliJobContext? context = null, GlobalOptions? globals = null)
    {
        foreach (var contributor in _contributors)
        {
            if (contributor is IDataFactory factory)
            {
                var optionsType = factory.OptionsType;
                // Bulk pass: every contributor gets an instance, active or not. Most providers are
                // inactive in any given run, and registering them all is what lets a later Get
                // mean "no configuration pass reached this flow" rather than "this one was idle".
                var instance = _registry.Get(optionsType);
                bool isWriter = factory is IDataWriterFactory;
                var activeConnection = isWriter ? job.Output : job.Input;
                var otherConnection = isWriter ? job.Input : job.Output;
                var activeOptionTypes = factory.OptionTypesFor(activeConnection);

                // 1. Bind from ProviderOptions (YAML path) — only for the contributor that
                //    handles the active connection. Binding every homonymous contributor
                //    sprayed reader-only keys onto writers (and vice versa) and warned.
                if (job.ProviderOptions != null && HandlesActiveConnection(factory, activeConnection))
                {
                    bool strict = globals?.StrictBindings == true;
                    var suffix = isWriter ? "-writer" : "-reader";

                    // Options borrowed from another provider (a Delta table's Azure credentials) bind first from that
                    // provider's own blocks, so this component's blocks below win a key both carry.
                    foreach (var borrowed in factory.BorrowedOptionTypesFor(activeConnection))
                        BindBorrowedBlocks(job.ProviderOptions, borrowed, suffix, strict);

                    // Shared plain key ("csv:" feeding both sides of a same-named pair): some keys
                    // legitimately target only one side. Those are dropped here, before the binder
                    // sees them, rather than silenced inside it — silencing was a single switch
                    // that also swallowed a key NEITHER side declares, so a misspelling under
                    // "pg:" was lost without a word and --strict-bindings, whose whole job is to
                    // refuse exactly that, never got a verdict.
                    var sibling = _contributors.OfType<IDataFactory>().FirstOrDefault(s =>
                        !ReferenceEquals(s, factory)
                        && (s is IDataWriterFactory) != isWriter
                        && s.ComponentName.Equals(factory.ComponentName, StringComparison.OrdinalIgnoreCase));

                    if (job.ProviderOptions.TryGetValue(factory.ComponentName, out var opts))
                    {
                        var siblingOptionTypes = sibling is null
                            ? Array.Empty<Type>()
                            : sibling.OptionTypesFor(otherConnection);
                        var filtered = KeysNotOwnedBy(siblingOptionTypes, activeOptionTypes, opts);
                        BindComposedYaml(instance, activeOptionTypes, filtered, strict);
                    }

                    if (job.ProviderOptions.TryGetValue(factory.ComponentName + suffix, out var specificOpts))
                    {
                        BindComposedYaml(instance, activeOptionTypes, specificOpts, strict);
                    }
                }

                // 2. Bind from stage-scoped args (CLI path).
                // Reader uses ReaderArgs; writer uses WriterArgs. Null for YAML jobs.
                // Only bind args for the contributor that actually handles the active connection,
                // to avoid spurious warnings when a flag value is valid for one provider's enum
                // but not another's (e.g. OracleInsertMode.Append vs PostgreSqlInsertMode).
                var stageArgs = isWriter ? context?.WriterArguments : context?.ReaderArguments;

                if (stageArgs != null && stageArgs.Length > 0
                    && (string.IsNullOrEmpty(activeConnection) || factory.CanHandle(activeConnection)))
                {
                    var tempRegistry = new Pipeline.FlagRegistry();
                    foreach (var f in contributor.GetFlagDefs()) tempRegistry.Register(f);
                    Pipeline.OptionBinder.BindCli(instance, stageArgs, tempRegistry, factory.ComponentName,
                        strict: globals?.StrictBindings == true, lineFlags: _lineFlags);

                    foreach (var extraType in activeOptionTypes.Skip(1))
                    {
                        var extraInstance = _registry.Get(extraType);
                        var extraFlags = new Pipeline.FlagRegistry();
                        foreach (var f in CliOptionBuilder.GenerateFlagDefsForType(extraType)) extraFlags.Register(f);
                        Pipeline.OptionBinder.BindCli(extraInstance, stageArgs, extraFlags, factory.ComponentName,
                            strict: globals?.StrictBindings == true, lineFlags: _lineFlags);
                        _registry.RegisterByType(extraType, extraInstance);
                    }
                }

                _registry.RegisterByType(optionsType, instance);
            }
        }

        // Propagate global --key default to any writer that did not receive a per-branch key
        string? globalKey = null;
        if (globals?.AllFlags.TryGetValue("--key", out var keyVal) == true)
            globalKey = keyVal?.ToString();
        else if (globals?.AllFlags.TryGetValue("-k", out var kVal) == true)
            globalKey = kVal?.ToString();
        PropagateKey(globalKey);
    }

    /// <summary>
    /// Binds an option set a component borrows from its own provider's blocks, plain then suffixed (<c>azure</c>, then
    /// <c>azure-writer</c>). Only the keys the set declares: the rest of such a block belongs to that provider (a file format's
    /// keys, a key of the other side), and the job's validation already names a key nobody declares.
    /// </summary>
    private void BindBorrowedBlocks(
        Dictionary<string, Dictionary<string, object?>> blocks, Type borrowed, string suffix, bool strict)
    {
        var prefix = FlagNameDeriver.GetPrefix(borrowed);
        if (prefix.Length == 0) return;
        foreach (var name in new[] { prefix, prefix + suffix })
        {
            if (!blocks.TryGetValue(name, out var block) || block is null) continue;
            var accepted = block.Where(kv => Pipeline.OptionBinder.Accepts(borrowed, kv.Key))
                .ToDictionary(kv => kv.Key, kv => kv.Value, StringComparer.OrdinalIgnoreCase);
            if (accepted.Count == 0) continue;
            var instance = _registry.Get(borrowed);
            Pipeline.OptionBinder.BindYaml(instance, accepted, strict);
            _registry.RegisterByType(borrowed, instance);
        }
    }

    private void BindComposedYaml(
        object primaryInstance,
        IReadOnlyList<Type> activeOptionTypes,
        IReadOnlyDictionary<string, object?> config,
        bool strict)
    {
        if (config.Count == 0) return;

        if (activeOptionTypes.Count == 1)
        {
            Pipeline.OptionBinder.BindYaml(primaryInstance, config, strict);
            return;
        }

        var unmapped = new Dictionary<string, object?>(StringComparer.OrdinalIgnoreCase);
        var buckets = activeOptionTypes.ToDictionary(
            t => t,
            _ => new Dictionary<string, object?>(StringComparer.OrdinalIgnoreCase));

        foreach (var kv in config)
        {
            var owner = activeOptionTypes.FirstOrDefault(t => Pipeline.OptionBinder.Accepts(t, kv.Key));
            if (owner is not null)
                buckets[owner][kv.Key] = kv.Value;
            else
                unmapped[kv.Key] = kv.Value;
        }

        foreach (var optType in activeOptionTypes)
        {
            var bucket = buckets[optType];
            if (bucket.Count == 0) continue;

            if (optType == primaryInstance.GetType())
            {
                Pipeline.OptionBinder.BindYaml(primaryInstance, bucket, strict);
            }
            else
            {
                var extraInstance = _registry.Get(optType);
                Pipeline.OptionBinder.BindYaml(extraInstance, bucket, strict);
                _registry.RegisterByType(optType, extraInstance);
            }
        }

        if (unmapped.Count > 0)
        {
            Pipeline.OptionBinder.BindYaml(primaryInstance, unmapped, strict);
        }
    }

    /// <summary>
    /// The keys of a shared plain block minus those that belong to the other role alone: what
    /// this component's option types accept, plus what nobody declares — the second being the whole
    /// point, since an unknown key must still reach the binder's unknown-key path.
    /// </summary>
    private static IReadOnlyDictionary<string, object?> KeysNotOwnedBy(
        IReadOnlyList<Type> siblingOptionTypes,
        IReadOnlyList<Type> ownOptionTypes,
        Dictionary<string, object?> opts)
    {
        if (siblingOptionTypes.Count == 0) return opts;

        return opts
            .Where(kv => ownOptionTypes.Any(t => Pipeline.OptionBinder.Accepts(t, kv.Key))
                         || !siblingOptionTypes.Any(t => Pipeline.OptionBinder.Accepts(t, kv.Key)))
            .ToDictionary(kv => kv.Key, kv => kv.Value);
    }

    /// <summary>
    /// Same resolution rule as the engine's ResolveFactory: component-name prefix,
    /// bare component name, or the factory's own CanHandle verdict.
    /// </summary>
    private static bool HandlesActiveConnection(IDataFactory factory, string? connectionString)
    {
        if (string.IsNullOrWhiteSpace(connectionString))
            return false;
        var raw = connectionString.Trim();
        return ComponentSelector.Matches(raw, factory.ComponentName)
            || factory.CanHandle(raw);
    }

    private void PropagateKey(string? key)
    {
        if (string.IsNullOrEmpty(key)) return;
        foreach (var contributor in _contributors.OfType<IDataWriterFactory>())
        {
            var optionsType = contributor.GetSupportedOptionTypes().FirstOrDefault();
            if (optionsType != null)
            {
                var instance = _registry.Get(optionsType);
                if (instance is IKeyAwareOptions keyAware && string.IsNullOrEmpty(keyAware.Key))
                {
                    keyAware.Key = key;
                    _registry.RegisterByType(optionsType, instance);
                }
            }
        }
    }

}

