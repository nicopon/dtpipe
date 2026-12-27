namespace DtPipe.Core.Options;

/// <summary>
/// Implemented by reader options whose reader can read its source under a schema given to it, in place of the types it
/// would infer. The engine sets it from the schema a branch declares (<c>--schema-load</c>). A column the reader cannot
/// read as declared is published as it reads it, never converted: the engine compares what the reader publishes with
/// what was declared, and names the difference.
/// </summary>
public interface IHasSchemaOverride
{
    /// <summary>The Arrow schema, in the JSON form of <c>ArrowSchemaSerializer</c>; empty for none.</summary>
    string Schema { get; set; }
}
