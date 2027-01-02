using DtPipe.Core.Abstractions;
using DtPipe.Core.Expressions;
using DtPipe.Transformers.Services;
using DtPipe.Core.Pipelines;
using DtPipe.Transformers.Abstract;

namespace DtPipe.Transformers.Row.Expand;

public class ExpandDataTransformerFactory : TransformerFactoryBase<ExpandOptions>
{
    public override string ComponentName => "expand";
    private readonly IJsEngineProvider _jsEngineProvider;
    private readonly IStringContentResolver _resolver;

    public ExpandDataTransformerFactory(IJsEngineProvider jsEngineProvider, IStringContentResolver? resolver = null)
    {
        _jsEngineProvider = jsEngineProvider;
        _resolver = resolver ?? DefaultStringContentResolver.Instance;
    }

    public override string Category => "Transformers";

    public override bool IsDeclarative => false;

    protected override IDataTransformer? CreateFromTypedOptions(ExpandOptions options)
    {
        if (options.Expand is not { Length: > 0 } expressions) return null;

        var resolved = expressions.Select(e => _resolver.ResolveAsync(e).GetAwaiter().GetResult() ?? e).ToArray();
        return new ExpandDataTransformer(
            new ExpandOptions { Expand = resolved, ExpandTypes = options.ExpandTypes },
            _jsEngineProvider);
    }

    public override object? CreateOptionsFromYaml(TransformerConfig config)
    {
        var expands = Expressions(config);
        if (expands.Length == 0) return null;

        var declared = NewDeclarationMap();
        if (config.Options is not null
            && config.Options.TryGetValue("expand-types", out var value))
            AddDeclarations(declared, value);

        return new ExpandOptions { Expand = expands, ExpandTypes = declared };
    }

    private static Dictionary<string, string> NewDeclarationMap() => new(StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// Reads <c>name:type</c> declarations, comma-separated so one YAML key can carry several —
    /// a mapping key cannot repeat, while the command-line flag can.
    /// </summary>
    private static void AddDeclarations(Dictionary<string, string> into, string value)
    {
        foreach (var entry in value.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            var sep = entry.IndexOf(':');
            if (sep > 0) into[entry[..sep].Trim()] = entry[(sep + 1)..].Trim();
            else into[entry] = string.Empty;
        }
    }
}
