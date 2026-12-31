using System.Collections.Concurrent;
using System.Reflection;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Expressions;
using DtPipe.Core.Options;
using DtPipe.Transformers.Services;

namespace DtPipe.Cli.Infrastructure;

/// <summary>
/// The component catalog: a single deterministic discovery pass in which every
/// descriptor/factory in the supplied assemblies is found via its interface, instantiated
/// once, and sorted by ComponentName so help/completion ordering never depends on assembly
/// scan order.
/// </summary>
public sealed class ComponentCatalog
{
    public sealed record CatalogEntry(string ComponentName, Type ImplementationType);

    private static readonly ConcurrentDictionary<string, ComponentCatalog> Cache = new(StringComparer.Ordinal);

    private readonly Dictionary<Type, object>? _instances;

    public IReadOnlyList<CatalogEntry> Readers { get; }
    public IReadOnlyList<CatalogEntry> Writers { get; }
    public IReadOnlyList<CatalogEntry> StreamTransformers { get; }
    public IReadOnlyList<CatalogEntry> Transformers { get; }

    internal ComponentCatalog(
        List<CatalogEntry> readers,
        List<CatalogEntry> writers,
        List<CatalogEntry> streamTransformers,
        List<CatalogEntry> transformers,
        Dictionary<Type, object>? instances = null)
    {
        Readers = readers;
        Writers = writers;
        StreamTransformers = streamTransformers;
        Transformers = transformers;
        _instances = instances;
    }

    internal object? GetDiscoveredInstance(Type implementationType)
        => _instances is not null && _instances.TryGetValue(implementationType, out var instance) ? instance : null;

    /// <summary>
    /// Concrete types that exist in an assembly but are intentionally NOT registered:
    /// another component uses them directly.
    /// </summary>
    public static readonly IReadOnlySet<string> ExcludedTypes = new HashSet<string>(StringComparer.Ordinal)
    {
        typeof(DtPipe.Processors.DuckDB.DuckDBSqlTransformerFactory).FullName!,
    };

    /// <summary>
    /// Returns a validated catalog cached per assembly set for the lifetime of the process,
    /// avoiding repeated assembly reflection and instantiation in resident workers.
    /// </summary>
    public static ComponentCatalog DiscoverCached(params Assembly[] assemblies)
    {
        var key = string.Join("|", assemblies.Select(a => a.FullName ?? a.ManifestModule.ModuleVersionId.ToString()));
        return Cache.GetOrAdd(key, _ =>
        {
            var catalog = Discover(assemblies);
            catalog.Validate();
            return catalog;
        });
    }

    public static ComponentCatalog Discover(params Assembly[] assemblies)
    {
        var seen = new HashSet<string>(StringComparer.Ordinal);
        var readers = new List<CatalogEntry>();
        var writers = new List<CatalogEntry>();
        var stream = new List<CatalogEntry>();
        var transformers = new List<CatalogEntry>();
        var instances = new Dictionary<Type, object>();

        var previewRegistry = new OptionsRegistry();
        var previewJsProvider = new Lazy<JsEngineProvider>(() => new JsEngineProvider());
        var infraNamespace = typeof(ComponentCatalog).Namespace;

        try
        {
            foreach (var asm in assemblies)
            {
                // Public types only: GetTypes() would load every internal type, and with one of them the library whose
                // interface it implements. On arm64 each image loaded for nothing takes room from the code the JIT
                // keeps within a direct call of the runtime, and a run slows down on every row.
                foreach (var type in asm.GetExportedTypes())
                {
                    if (type.IsInterface || type.IsAbstract || type.ContainsGenericParameters) continue;
                    if (!seen.Add(type.FullName!)) continue;
                    if (ExcludedTypes.Contains(type.FullName!)) continue;

                    // Host-side DI wrappers (CliProviderFactory & co.) require service
                    // arguments and are registered explicitly instead — never discovered.
                    if (infraNamespace is not null
                        && type.Namespace?.StartsWith(infraNamespace, StringComparison.Ordinal) == true
                        && type.Name.StartsWith("Cli", StringComparison.Ordinal))
                        continue;

                    if (typeof(IProviderDescriptor<IStreamReader>).IsAssignableFrom(type) && !typeof(IProviderDescriptor<IDataWriter>).IsAssignableFrom(type))
                    {
                        var descriptor = (IProviderDescriptor<IStreamReader>)NewInstance(type);
                        instances[type] = descriptor;
                        readers.Add(new CatalogEntry(descriptor.ComponentName, type));
                    }
                    else if (typeof(IProviderDescriptor<IDataWriter>).IsAssignableFrom(type))
                    {
                        var descriptor = (IProviderDescriptor<IDataWriter>)NewInstance(type);
                        instances[type] = descriptor;
                        writers.Add(new CatalogEntry(descriptor.ComponentName, type));
                    }
                    else if (typeof(IStreamTransformerFactory).IsAssignableFrom(type))
                        stream.Add(new CatalogEntry(((IStreamTransformerFactory)NewInstance(type)).ComponentName, type));
                    else if (typeof(IDataTransformerFactory).IsAssignableFrom(type))
                    {
                        var componentName = TryGetComponentName(type, previewRegistry, previewJsProvider);
                        if (componentName != null)
                            transformers.Add(new CatalogEntry(componentName, type));
                    }
                }
            }
        }
        finally
        {
            if (previewJsProvider.IsValueCreated)
                previewJsProvider.Value.Dispose();
        }

        return new ComponentCatalog(
            Order(readers), Order(writers), Order(stream), Order(transformers), instances);

        static List<CatalogEntry> Order(List<CatalogEntry> list)
            => list.OrderBy(e => e.ComponentName, StringComparer.OrdinalIgnoreCase).ToList();
    }

    private static object NewInstance(Type type)
        => Activator.CreateInstance(type)
           ?? throw new InvalidOperationException($"Cannot instantiate component '{type.Name}' (parameterless constructor required).");

    /// <summary>
    /// Instantiates a transformer factory purely to read <see cref="IDataTransformerFactory.ComponentName"/>,
    /// through the widest public constructor whose parameters it can supply by type. A factory no
    /// constructor fits is left out (null); a constructor that throws stops discovery, never a
    /// transformer silently missing from the catalogue. Real construction happens through
    /// <c>ActivatorUtilities</c> at DI resolution time.
    /// </summary>
    private static string? TryGetComponentName(Type type, OptionsRegistry registry, Lazy<JsEngineProvider> jsProvider)
    {
        var ctors = type.GetConstructors(BindingFlags.Public | BindingFlags.Instance)
            .OrderByDescending(c => c.GetParameters().Length);

        foreach (var ctor in ctors)
        {
            var parameters = ctor.GetParameters();
            var args = new object?[parameters.Length];
            var matched = true;

            for (int i = 0; i < parameters.Length; i++)
            {
                var p = parameters[i];
                if (p.ParameterType == typeof(OptionsRegistry))
                    args[i] = registry;
                else if (p.ParameterType == typeof(IJsEngineProvider) || p.ParameterType == typeof(JsEngineProvider))
                    args[i] = jsProvider.Value;
                else if (p.ParameterType == typeof(IStringContentResolver))
                    args[i] = null;
                else if (p.HasDefaultValue)
                    args[i] = p.DefaultValue;
                else
                {
                    matched = false;
                    break;
                }
            }

            if (matched && ctor.Invoke(args) is IDataTransformerFactory factory)
                return factory.ComponentName;
        }

        return null;
    }

    /// <summary>Duplicate component names across the same category are a wiring error.</summary>
    public void Validate()
    {
        void EnsureUnique(IReadOnlyList<CatalogEntry> list, string kind)
        {
            var dupes = list.GroupBy(e => e.ComponentName, StringComparer.OrdinalIgnoreCase)
                            .Where(g => g.Count() > 1).Select(g => g.Key).ToList();
            if (dupes.Count > 0)
                throw new InvalidOperationException($"Duplicate {kind} component names: {string.Join(", ", dupes)}");
        }
        EnsureUnique(Readers, "reader");
        EnsureUnique(Writers, "writer");
        EnsureUnique(StreamTransformers, "stream transformer");
        EnsureUnique(Transformers, "transformer");
    }
}
