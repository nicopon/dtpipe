namespace DtPipe.Cli.Pipeline;

public record ParsedPipeline(GlobalOptions Globals, IReadOnlyList<BranchSpec> Branches);

public record GlobalOptions
{
    // Strictly global flags (structural — read by PipelineLexer/Converter only)
    public int DryRunCount { get; init; }
    public bool NoStats { get; init; }
    public string? LogPath { get; init; }
    public string? JobFile { get; init; }
    public string? ExportJobFile { get; init; }
    public string? DryRunInteractiveBranch { get; set; }

    /// <summary>--session &lt;name&gt;. Head of the session precedence chain (see SessionResolver).</summary>
    public string? Session { get; init; }

    /// <summary>--bind-input alias=location[,alias=location...], raw. See AliasBindingApplier.</summary>
    public string? BindInput { get; init; }

    /// <summary>--bind-output alias=location[,alias=location...], raw. See AliasBindingApplier.</summary>
    public string? BindOutput { get; init; }

    /// <summary>--bind-compression &lt;none|lz4|zstd&gt;, raw. Applied by <see cref="AliasBindingApplier"/> to the outputs --bind-output binds.</summary>
    public string? BindCompression { get; init; }

    /// <summary>--bind-compression-level &lt;n&gt;, raw. See <see cref="BindCompression"/>.</summary>
    public string? BindCompressionLevel { get; init; }

    /// <summary>--edges-only: every reader and writer is an <c>arrow:-</c> edge or a location --bind-input/--bind-output gave one. See <see cref="EdgesOnlyRule"/>.</summary>
    public bool EdgesOnly { get; init; }

    /// <summary>--schema-refusal &lt;file&gt;: where a branch whose source is not the one it declares writes how it differs. See <see cref="DtPipe.Contracts.SchemaRefusalFile"/>.</summary>
    public string? SchemaRefusal { get; init; }

    /// <summary>When true, binding failures (unrecognized flags, unparsable values) exit non-zero instead of being skipped.</summary>
    public bool StrictBindings { get; init; }

    /// <summary>--cursor-from &lt;value&gt;. Armed as the run's <c>CursorOverride</c> before the job is read.</summary>
    public string? CursorFrom { get; init; }

    /// <summary>--params &lt;name=value,…|@file&gt;. Armed as the run's <c>ParameterOverride</c> before the job is read.</summary>
    public string? Params { get; init; }

    /// <summary>
    /// Suppress every human-facing console rendering the run would otherwise emit — the DAG
    /// topology panel, the live progress display, the results table, orchestrator log events.
    /// Set by callers whose consumer is a program, not a person: the MCP tools hand their result
    /// back as JSON and the panel is decoration nobody reads. Never the default — the CLI path
    /// keeps its output.
    /// </summary>
    public bool Quiet { get; init; }

    /// <summary>
    /// What the line gives for all its branches, raw, by flag: its global flags, and the engine controls of
    /// <see cref="EngineOverrideFlags"/> written before the first branch. A branch's own flag is in <see cref="BranchSpec.Flags"/> and wins.
    /// </summary>
    public IReadOnlyDictionary<string, object?> LineFlags { get; init; } = new Dictionary<string, object?>(System.StringComparer.OrdinalIgnoreCase);
}

/// <summary>
/// Per-branch data extracted by PipelineLexer.
/// Contains only DAG-routing fields and stage-scoped raw args.
/// All adapter/engine flags flow exclusively through RawArgs → OptionBinder.BindCli → adapter options.
/// </summary>
public record BranchSpec
{
    // DAG routing (structural — lexer splitting logic depends on these)
    public string? Alias { get; init; }
    public string? Input { get; init; }
    public string? Output { get; init; }
    public List<string> From { get; init; } = new();
    public List<string> Ref { get; init; } = new();

    // Stage-scoped args — set by PipelineLexer, used by ProviderConfigurationService
    // ReaderArgs   : flags from start up to first Pipeline-stage trigger or -o
    // PipelineArgs : flags from first Pipeline-stage trigger to -o (transformer scope)
    // WriterArgs   : flags from -o to end
    public string[] ReaderArgs { get; init; } = System.Array.Empty<string>();
    public string[] PipelineArgs { get; init; } = System.Array.Empty<string>();
    public string[] WriterArgs { get; init; } = System.Array.Empty<string>();

    // Full flat args (union of the three above — kept for components that iterate all tokens)
    public string[] RawArgs { get; init; } = System.Array.Empty<string>();
    public IReadOnlyDictionary<string, List<string>> Flags { get; init; } = new Dictionary<string, List<string>>(System.StringComparer.OrdinalIgnoreCase);
}

