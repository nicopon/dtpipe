using DtPipe.Core.Abstractions;
using DtPipe.Core.Expressions;
using DtPipe.Transformers.Services;
using DtPipe.Core.Pipelines;
using DtPipe.Transformers.Abstract;

namespace DtPipe.Transformers.Row.Compute;

public class ComputeDataTransformerFactory : TransformerFactoryBase<ComputeOptions>
{
    public override string ComponentName => "compute";
    private readonly IJsEngineProvider _jsEngineProvider;
    private readonly IStringContentResolver _resolver;

    public ComputeDataTransformerFactory(IJsEngineProvider jsEngineProvider, IStringContentResolver? resolver = null)
    {
        _jsEngineProvider = jsEngineProvider;
        _resolver = resolver ?? DefaultStringContentResolver.Instance;
    }

    public override string Category => "Transformers";

    public override bool IsDeclarative => false;

    protected override IDataTransformer? CreateFromTypedOptions(ComputeOptions options)
    {
        if (options.Compute.Count == 0) return null;

        // Resolve @file references in Compute entries (single resolution point for both CLI and YAML paths)
        var resolved = options.Compute.Select(c =>
        {
            var sep = c.IndexOf(':');
            return sep > 0
                ? c[..sep] + ":" + ResolveScriptContent(c[(sep + 1)..])
                : ResolveScriptContent(c);
        }).ToList();
        return new ComputeDataTransformer(options with { Compute = resolved }, _jsEngineProvider);
    }

    public override object? CreateOptionsFromYaml(TransformerConfig config)
    {
        // Raw values; @file resolution happens in CreateFromTypedOptions.
        var mappings = Expressions(config);
        return mappings.Length == 0 ? null : new ComputeOptions { Compute = mappings };
    }

    private string ResolveScriptContent(string script)
    {
        if (string.IsNullOrWhiteSpace(script)) return script;
        return _resolver.ResolveAsync(script).GetAwaiter().GetResult() ?? script;
    }
}
