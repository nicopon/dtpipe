using DtPipe.Core.Abstractions;
using DtPipe.Core.Pipelines;

namespace DtPipe.Transformers.Abstract;

/// <summary>
/// Shared scaffolding for transformer factories: component metadata plumbing and
/// the typed <c>object → TOptions</c> dispatch.
/// Subclasses implement only the typed creation surface.
/// </summary>
public abstract class TransformerFactoryBase<TOptions> : IDataTransformerFactory
    where TOptions : class, new()
{
    public abstract string ComponentName { get; }

    public abstract string Category { get; }

    public abstract bool IsDeclarative { get; }

    public virtual Type OptionsType => typeof(TOptions);

    public bool CanHandle(string connectionString) => false;

    public IDataTransformer? CreateFromOptions(object options)
        => options is TOptions typed ? CreateFromTypedOptions(typed) : null;

    /// <summary>Typed creation entry point implemented by each concrete factory.</summary>
    protected abstract IDataTransformer? CreateFromTypedOptions(TOptions options);

    public abstract object? CreateOptionsFromYaml(TransformerConfig config);

    /// <summary>The mappings of a step as it was given them: one is split on its first ':' into a key and a value, an expression included.</summary>
    private protected static string[] Expressions(TransformerConfig config)
        => [.. (config.Mappings ?? []).Select(mapping => string.IsNullOrEmpty(mapping.Value) ? mapping.Key : $"{mapping.Key}:{mapping.Value}")];
}
