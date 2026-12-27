using DtPipe.Core.Options;
using DtPipe.Core.Pipelines;

namespace DtPipe.Core.Abstractions;


public interface IDataTransformerFactory : IDataFactory
{
    /// <summary>
    /// Whether this transformer's options say all it does: it evaluates no code, and reads nothing but the rows it receives and
    /// its own options. <c>dtpipe providers --format json</c> publishes it, and a data node lets a source it offers carry a step
    /// only on that word, so a transformer that takes a script, or a file its options name, answers <c>false</c>. No default:
    /// a new transformer that said nothing would be taken for one of the two.
    /// </summary>
    bool IsDeclarative { get; }

    /// <summary>
    /// Creates a transformer instance from specific configuration values.
    /// Example: config=[("--fake", "NAME:name.firstName"), ("--fake-locale", "fr")]
    /// This is used for the ordered pipeline where we group values by factory.
    /// </summary>
    /// <param name="configuration">The ordered list of (Option, Value) pairs provided in the CLI arguments.</param>
    IDataTransformer CreateFromConfiguration(IEnumerable<(string Option, string Value)> configuration);

    /// <summary>
    /// Turns the <c>mappings:</c> half of a YAML transformer block into this transformer's own
    /// options object, or null when there is nothing to build. How a mapping encodes — keys only,
    /// "key:value" pairs, values joined into a script — is per-transformer and stays here.
    ///
    /// <para>
    /// The <c>options:</c> half is NOT read here. It is bound reflectively onto the returned object
    /// by the caller, against the same properties the help prints. Reading it here by hand is how a
    /// key advertised by the help came to bind nothing and say nothing.
    /// </para>
    /// </summary>
    /// <param name="config">The YAML transformer configuration with Mappings and Options dictionaries.</param>
    object? CreateOptionsFromYaml(TransformerConfig config);

    /// <summary>
    /// Creates a transformer from a pre-bound options object (typically populated by OptionBinder).
    /// The options type must match the factory's OptionsType.
    /// </summary>
    IDataTransformer? CreateFromOptions(object options);
}
