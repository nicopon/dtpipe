using DtPipe.Core.Abstractions;
using DtPipe.Core.Pipelines;
using DtPipe.Transformers.Abstract;

namespace DtPipe.Transformers.Arrow.Mask;

public class MaskDataTransformerFactory : TransformerFactoryBase<MaskOptions>
{
    public override string ComponentName => "mask";

    public override string Category => "Transformers";

    public override bool IsDeclarative => true;
    public override Type OptionsType => typeof(DtPipe.Transformers.Arrow.Mask.MaskOptions);

    protected override IDataTransformer? CreateFromTypedOptions(MaskOptions options)
        => options.Mask.Any() ? new MaskDataTransformer(options) : null;

    public override object? CreateOptionsFromYaml(TransformerConfig config)
    {
        // A mapping is column → pattern. A YAML null reaches here as its spelling and is no pattern: read as one, "~" would
        // cover a single character.
        if (config.Mappings is not { Count: > 0 }) return null;

        return new MaskOptions
        {
            Mask = config.Mappings.Select(kvp => kvp.Value is null or "" or "~" or "null" or "Null" or "NULL" ? kvp.Key : $"{kvp.Key}:{kvp.Value}").ToList()
        };
    }
}
