using Apache.Arrow;
using Apache.Arrow.Types;
using DtPipe.Core.Infrastructure.Readers;
using DtPipe.Core.Models;

namespace DtPipe.Adapters.Common;

/// <summary>
/// How a reader of nested text (JSONL, XML) declares a struct, a list or a map it reads: its batches carry the
/// composite as it read it, and its column is declared text (<see cref="PipeColumnInfo.DeclaredTextKey"/>), which a
/// writer writes as JSON and a script receives as it came. One rule for both readers.
/// </summary>
internal static class NestedTextColumns
{
    public static Field Declared(Field field)
        => field.DataType is StructType or ListType or MapType && !PipeColumnInfo.IsDeclaredText(field)
            ? PipeColumnInfo.DeclaredText(field)
            : field;

    /// <summary>The columns a schema given beside the text declares, each in the form its type is read in (<see cref="CanonicalForm"/>).</summary>
    public static Schema Declared(Schema schema)
        => new(CanonicalForm.Of(schema).FieldsList.Select(Declared).ToList(), schema.HasMetadata ? schema.Metadata : null);
}
