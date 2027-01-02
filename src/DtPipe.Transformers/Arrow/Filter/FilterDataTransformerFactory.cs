using DtPipe.Core.Abstractions;
using DtPipe.Transformers.Services;
using DtPipe.Core.Pipelines;
using DtPipe.Transformers.Abstract;

namespace DtPipe.Transformers.Arrow.Filter;

public class FilterDataTransformerFactory : TransformerFactoryBase<FilterOptions>
{
    public override string ComponentName => "filter";
    private readonly IJsEngineProvider _jsEngineProvider;
    private readonly DtPipe.Core.Expressions.IStringContentResolver _resolver;

    public FilterDataTransformerFactory(IJsEngineProvider jsEngineProvider, DtPipe.Core.Expressions.IStringContentResolver? resolver = null)
    {
        _jsEngineProvider = jsEngineProvider;
        _resolver = resolver ?? DtPipe.Core.Expressions.DefaultStringContentResolver.Instance;
    }

    public override string Category => "Transformers";

    public override bool IsDeclarative => false;

    protected override IDataTransformer? CreateFromTypedOptions(FilterOptions options)
    {
        if (options.Filters is not { Length: > 0 } filters) return null;

        var resolved = filters.Select(f => _resolver.ResolveAsync(f).GetAwaiter().GetResult() ?? f).ToArray();
        if (Array.FindIndex(resolved, string.IsNullOrWhiteSpace) is >= 0 and var empty)
            throw new InvalidOperationException($"The --filter expression '{filters[empty]}' is empty, and would keep no row. Write one that reads a column, such as 'row.amount > 0'.");

        var newOptions = new FilterOptions { Filters = resolved };
        return new FilterDataTransformer(newOptions, _jsEngineProvider);
    }

    public override object? CreateOptionsFromYaml(TransformerConfig config)
    {
        var filters = Expressions(config);
        return filters.Length == 0 ? null : new FilterOptions { Filters = filters };
    }
}
