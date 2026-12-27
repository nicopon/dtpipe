using DtPipe.Core.Abstractions;
using DtPipe.Core.Options;
using DtPipe.Core.Pipelines;
using DtPipe.Transformers.Abstract;

namespace DtPipe.Transformers.Arrow.NotNull;

public class NotNullDataTransformerFactory : TransformerFactoryBase<NotNullOptions>
{
    public override string ComponentName => "not-null";

    public NotNullDataTransformerFactory(OptionsRegistry registry) : base(registry) { }

    public override string Category => "Transformers";

    public override bool IsDeclarative => true;

    protected override IDataTransformer? CreateFromTypedOptions(NotNullOptions options) => new NotNullDataTransformer(options);

    public override IDataTransformer CreateFromConfiguration(IEnumerable<(string Option, string Value)> configuration)
        => new NotNullDataTransformer(new NotNullOptions { Columns = configuration.Select(x => x.Value) });

    public override object? CreateOptionsFromYaml(TransformerConfig config)
    {
        // Mapping keys are the column names; values are ignored.
        if (config.Mappings is not { Count: > 0 }) return null;

        return new NotNullOptions { Columns = config.Mappings.Keys };
    }
}
