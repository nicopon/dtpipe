using DtPipe.Core.Abstractions;
using DtPipe.Core.Pipelines;
using DtPipe.Transformers.Abstract;

namespace DtPipe.Transformers.Arrow.Format;

public class FormatDataTransformerFactory : TransformerFactoryBase<FormatOptions>
{
    public override string ComponentName => "format";

    public override string Category => "Transformers";

    public override bool IsDeclarative => true;
    public override Type OptionsType => typeof(DtPipe.Transformers.Arrow.Format.FormatOptions);

    protected override IDataTransformer? CreateFromTypedOptions(FormatOptions options)
        => options.Format.Any() ? new FormatDataTransformer(options) : null;

    public override object? CreateOptionsFromYaml(TransformerConfig config)
    {
        if (config.Mappings is not { Count: > 0 }) return null;

        return new FormatOptions { Format = config.Mappings.Select(kvp => $"{kvp.Key}:{kvp.Value}").ToList() };
    }
}
