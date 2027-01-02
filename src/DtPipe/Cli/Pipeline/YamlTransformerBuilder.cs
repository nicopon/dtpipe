using DtPipe.Core.Abstractions;
using DtPipe.Core.Pipelines;

namespace DtPipe.Cli.Pipeline;

/// <summary>
/// Builds a transformer from a YAML <c>transformers:</c> entry, in two halves.
///
/// <para>
/// The <c>mappings:</c> half is per-transformer — keys only for <c>null</c>, "key:value" pairs for
/// <c>compute</c>, values joined into a script for <c>window</c> — so each factory encodes its own
/// (<see cref="IDataTransformerFactory.CreateOptionsFromYaml"/>). The <c>options:</c> half is not:
/// it is bound here by <see cref="OptionBinder.BindYaml"/>, against the very properties
/// <c>get-transformer-help</c> prints.
/// </para>
///
/// <para>
/// A hand-written list of key names in each factory drifts from the properties the help
/// advertises: a key works on the command line, binds nothing in YAML and warns about neither,
/// while an unknown key is dropped without a word. Binding reflectively is what keeps the help
/// and the loader describing one surface.
/// </para>
/// </summary>
public static class YamlTransformerBuilder
{
    /// <summary>The step <paramref name="config"/> describes.</summary>
    /// <exception cref="InvalidOperationException">
    /// It gives the step nothing to do. Left out, the pipeline that runs is not the one that was written: every row passes as it
    /// came, and nothing afterwards can show the difference.
    /// </exception>
    public static IDataTransformer Build(IDataTransformerFactory factory, TransformerConfig config, bool strict = false)
    {
        var options = factory.CreateOptionsFromYaml(config);
        if (options is not null && config.Options is { Count: > 0 })
            OptionBinder.BindYaml(options, config.Options.ToDictionary(kv => kv.Key, kv => (object?)kv.Value), strict);

        return (options is null ? null : factory.CreateFromOptions(options)) ?? throw NothingToDo(factory, config);
    }

    private static InvalidOperationException NothingToDo(IDataTransformerFactory factory, TransformerConfig config)
    {
        var say = OptionObjectExporter.PrimaryMappingPropertyFor(factory.OptionsType) is null
            ? $", or one of its options: {string.Join(", ", OptionBinder.KeysOf(factory.OptionsType))}."
            : config.Options is { Count: > 0 } set ? $": its options ({string.Join(", ", set.Keys)}) only refine them." : ".";
        return new($"Transformer '{config.Type}' has nothing to do, and every row would pass as it came. Give it 'mappings:'{say}");
    }
}
