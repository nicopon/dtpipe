using DtPipe.Core.Abstractions;
using DtPipe.Core.Pipelines;
using DtPipe.Transformers.Abstract;

namespace DtPipe.Transformers.Arrow.Fake;

public class FakeDataTransformerFactory : TransformerFactoryBase<FakeOptions>
{
    public override string ComponentName => "fake";

    public override string Category => "Transformers";

    public override bool IsDeclarative => true;

    protected override IDataTransformer? CreateFromTypedOptions(FakeOptions options)
        => options.Fake.Count > 0 ? new FakeDataTransformer(options) : null;

    public override object? CreateOptionsFromYaml(TransformerConfig config)
    {
        // 'deterministic' is not a property, so the generic binder would report it as an unknown
        // key and suggest nothing: the edit distance to 'seed-row' is far past the threshold.
        // Naming the rename here is what turns a dead job file into a one-line fix.
        if (config.Options?.ContainsKey("deterministic") == true)
            throw new ArgumentException("The YAML option 'deterministic' has been renamed to 'seed-row'. Please update your configuration.");

        var mappings = (config.Mappings ?? []).Select(kvp => $"{kvp.Key}:{kvp.Value}").ToList();
        return new DtPipe.Transformers.Arrow.Fake.FakeOptions { Fake = mappings };
    }
}
