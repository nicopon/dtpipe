using DtPipe.Core.Abstractions;
using DtPipe.Core.Options;
using DtPipe.Core.Pipelines;

using DtPipe.Transformers.Abstract;

namespace DtPipe.Transformers.Arrow.Overwrite;

public class OverwriteDataTransformerFactory : TransformerFactoryBase<OverwriteOptions>
{

    public override string ComponentName => "overwrite";

    public OverwriteDataTransformerFactory(OptionsRegistry registry) : base(registry) { }



    public override string Category => "Transformers";

    public override bool IsDeclarative => true;


    protected override IDataTransformer? CreateFromTypedOptions(OverwriteOptions options)
    {
        return new OverwriteDataTransformer(options);
    }

    public override IDataTransformer CreateFromConfiguration(IEnumerable<(string Option, string Value)> configuration)
    {
        // Get config options (like SkipNull) from registry-bound options
        var registryOptions = Registry.Get<OverwriteOptions>();

        var options = new DtPipe.Transformers.Arrow.Overwrite.OverwriteOptions
        {
            Overwrite = configuration.Select(x => x.Value),
            SkipNull = registryOptions.SkipNull
        };
        return new OverwriteDataTransformer(options);
    }

    public override object? CreateOptionsFromYaml(TransformerConfig config)
    {
        if (config.Mappings is not { Count: > 0 }) return null;

        // An empty value is the empty text, unless the key is a whole mapping by itself ("Col=Val").
        return new DtPipe.Transformers.Arrow.Overwrite.OverwriteOptions
        {
            Overwrite = config.Mappings.Select(kvp =>
                string.IsNullOrEmpty(kvp.Value) && kvp.Key.IndexOfAny(OverwriteDataTransformer.Separators) >= 0 ? kvp.Key : $"{kvp.Key}:{kvp.Value}").ToList()
        };
    }
}
