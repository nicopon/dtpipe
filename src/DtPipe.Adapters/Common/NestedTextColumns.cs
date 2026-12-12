using Apache.Arrow;
using Apache.Arrow.Types;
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
        => field.DataType is StructType or ListType or LargeListType or MapType && !PipeColumnInfo.IsDeclaredText(field)
            ? PipeColumnInfo.DeclaredText(field)
            : field;

    public static Schema Declared(Schema schema)
        => new(schema.FieldsList.Select(Declared).ToList(), schema.HasMetadata ? schema.Metadata : null);
}
