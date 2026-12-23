using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;

namespace DtPipe.Core.Helpers;

/// <summary>
/// How a refusal of <see cref="ColumnConverterFactory"/> names the two types a person can act on: the column's, as its
/// database spells it, and the source's Arrow type. A null member leaves the name of the CLR type.
/// </summary>
/// <param name="NativeType">The type of the target column, as its database spells it.</param>
/// <param name="SourceType">The type of the source column, by its Arrow name.</param>
public readonly record struct ColumnSpelling(string? NativeType = null, string? SourceType = null)
{
    /// <summary>The spelling of a column of <paramref name="nativeType"/> filled by the cells of <paramref name="source"/>.</summary>
    public static ColumnSpelling Of(string? nativeType, Field source)
        => new(nativeType, ArrowTypeMap.IsUuid(source) ? "uuid" : ArrowTypeMap.Spell(source.DataType));
}
