namespace DtPipe.Core.Options;

/// <summary>
/// Implemented by reader options whose provider-options block may name the schema declared for the source
/// (<c>schema-load</c>), which the branch key of the same name says for every source.
/// </summary>
public interface ISchemaPersistenceAware
{
    /// <summary>Read by nothing: a contract (<c>--contract-save</c>) is the one schema file written.</summary>
    [Obsolete("Nothing reads it: --contract-save writes the schema of a source.")]
    string? SchemaSave { get => null; set { } }

    string? SchemaLoad { get; set; }
}
