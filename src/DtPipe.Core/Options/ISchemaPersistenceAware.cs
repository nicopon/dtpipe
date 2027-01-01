namespace DtPipe.Core.Options;

/// <summary>
/// Implemented by reader options whose provider-options block may name the schema declared for the source
/// (<c>schema-load</c>), which the branch key of the same name says for every source.
/// </summary>
public interface ISchemaPersistenceAware
{
    string? SchemaLoad { get; set; }
}
