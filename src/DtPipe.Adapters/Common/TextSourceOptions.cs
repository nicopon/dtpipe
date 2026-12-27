using DtPipe.Core.Attributes;
using DtPipe.Core.Options;

namespace DtPipe.Adapters.Common;

/// <summary>
/// Base options for text-based data sources (CSV, JSONL, XML).
/// Declares shared CLI flags so each text adapter does not need to repeat them.
/// </summary>
public abstract class TextSourceOptions : ISchemaPersistenceAware, IHasSchemaOverride, IHasColumnTypeHints
{
    [ComponentOption("--encoding", Description = "Character encoding (UTF-8, windows-1252…)")]
    public string Encoding { get; set; } = "UTF-8";

    [ComponentOption("--column-types", Description = "Explicit column types (e.g. Id:uuid,Count:int32)")]
    public string ColumnTypes { get; set; } = "";

    [ComponentOption("--auto-column-types", Description = "Infer column types from first sample rows")]
    public bool AutoColumnTypes { get; set; } = false;

    [ComponentOption("--max-sample", Description = "Rows sampled to infer schema or column types (0 = no inference). Default is the reader's own — see its usage notes")]
    public int MaxSample { get; set; } = 0;

    [ComponentOption("--schema-save", Description = "Save discovered schema to a .dtschema file after open")]
    public string? SchemaSave { get; set; }

    /// <summary>
    /// The schema declared for the source, as a provider-options block names it. Not a flag here: <c>--schema-load</c> is the
    /// branch's, for every source.
    /// </summary>
    public string? SchemaLoad { get; set; }

    /// <summary>The full Arrow schema the text is read under, as JSON. Set by the engine or in a job file; not a flag.</summary>
    public string Schema { get; set; } = "";
}
