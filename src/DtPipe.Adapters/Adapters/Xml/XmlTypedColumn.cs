using Apache.Arrow.Serialization.Mapping;
using DtPipe.Adapters.Common;

namespace DtPipe.Adapters.Xml;

/// <summary>
/// How a typed XML value reads its text: its parser, none for a string, which stays the text it is; its type; and the sample the type was
/// inferred from, null when the type was declared.
/// </summary>
internal sealed record XmlTypedColumn(Func<string, object?>? Parser, Type Type, int? SampledRows)
{
    /// <summary>A value of <paramref name="type"/>, read under <see cref="TypedTextCell"/>'s rule.</summary>
    internal static XmlTypedColumn Of(Type type, int? sampledRows = null, DecimalWidth? width = null)
        => new(TypedTextCell.ParserOf(type, width), type, sampledRows);
}
