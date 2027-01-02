using DtPipe.Core.Abstractions;
using DtPipe.Transformers.Services;
using DtPipe.Core.Pipelines;
using DtPipe.Transformers.Abstract;

namespace DtPipe.Transformers.Row.Window;

public class WindowDataTransformerFactory : TransformerFactoryBase<WindowOptions>
{
    public override string ComponentName => "window";
    private readonly IJsEngineProvider _jsEngineProvider;

    public WindowDataTransformerFactory(IJsEngineProvider jsEngineProvider)
    {
        _jsEngineProvider = jsEngineProvider;
    }

    public override string Category => "Transformers";

    public override bool IsDeclarative => false;

    protected override IDataTransformer? CreateFromTypedOptions(WindowOptions options)
        => string.IsNullOrWhiteSpace(options.Script) ? null : new WindowDataTransformer(options, _jsEngineProvider);

    public override object? CreateOptionsFromYaml(TransformerConfig config)
    {
        // Mapping values are script lines; the keys carry nothing for this transformer. An explicit
        // 'script' option binds after this and wins.
        var options = new WindowOptions();
        if (config.Mappings is { Count: > 0 })
            options.Script = string.Join("\n", config.Mappings.Select(kvp =>
                string.IsNullOrEmpty(kvp.Value) ? kvp.Key : kvp.Value));

        return options;
    }
}
