using DtPipe.Core.Abstractions;
using DtPipe.Core.Pipelines;
using DtPipe.Transformers.Abstract;

namespace DtPipe.Transformers.Arrow.Null;

public class NullDataTransformerFactory : TransformerFactoryBase<NullOptions>
{
    public override string ComponentName => "null";

    public override string Category => "Transformers";

    public override bool IsDeclarative => true;

    protected override IDataTransformer? CreateFromTypedOptions(NullOptions options)
        => options.Columns.Any() ? new NullDataTransformer(options) : null;

    public override object? CreateOptionsFromYaml(TransformerConfig config)
    {
        // Mapping keys are the column names; values are ignored.
        if (config.Mappings is not { Count: > 0 }) return null;

        return new DtPipe.Transformers.Arrow.Null.NullOptions { Columns = [.. config.Mappings.Keys] };
    }
}
