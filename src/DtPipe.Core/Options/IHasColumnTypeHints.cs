namespace DtPipe.Core.Options;

/// <summary>
/// Implemented by reader options that take explicit column types as <c>name:hint</c> pairs
/// (<c>--column-types</c>), in the spellings of <see cref="Helpers.TypeHelper"/>, or infer them on request.
/// Both say the types a declared schema (<c>--schema-load</c>) says too, so the engine refuses them side by side.
/// </summary>
public interface IHasColumnTypeHints
{
    string ColumnTypes { get; set; }

    /// <summary>Whether the reader infers the column types from a sample (<c>--auto-column-types</c>).</summary>
    bool AutoColumnTypes => false;
}
