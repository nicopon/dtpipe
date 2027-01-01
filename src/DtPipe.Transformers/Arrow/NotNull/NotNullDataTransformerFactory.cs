using DtPipe.Core.Abstractions;
using DtPipe.Core.Pipelines;
using DtPipe.Transformers.Abstract;

namespace DtPipe.Transformers.Arrow.NotNull;

public class NotNullDataTransformerFactory : TransformerFactoryBase<NotNullOptions>
{
    public override string ComponentName => "not-null";

    public override string Category => "Transformers";

    public override bool IsDeclarative => true;

    protected override IDataTransformer? CreateFromTypedOptions(NotNullOptions options)
        => options.Columns.Any() ? new NotNullDataTransformer(options) : null;

    public override object? CreateOptionsFromYaml(TransformerConfig config)
    {
        // Mapping keys are the column names; values are ignored.
        if (config.Mappings is not { Count: > 0 }) return null;

        return new NotNullOptions { Columns = config.Mappings.Keys };
    }
}
