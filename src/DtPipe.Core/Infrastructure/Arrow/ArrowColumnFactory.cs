using Apache.Arrow;
using Apache.Arrow.Types;

namespace DtPipe.Core.Infrastructure.Arrow;

public static class ArrowColumnFactory
{
    /// <summary>
    /// Builds one Arrow array from a decoded CLR column, named <paramref name="name"/> in a refusal of one of
    /// its values. <c>precision</c> and <c>scale</c> are
    /// what the source declares about a numeric column, null when it declares nothing.
    /// </summary>
    /// <remarks>
    /// A caller that passes a precision and a scale here must give the same pair to
    /// <see cref="ArrowSchemaFactory.Create"/>: the array and the field that describes it have to
    /// carry one Decimal128 type, or the RecordBatch built from them disagrees with its schema.
    /// </remarks>
    public static IArrowArray Create(string name, System.Array data, Type clrType, bool isNullable, int? precision = null, int? scale = null)
    {
        var appender = ArrowTypeMapper.CreateAppender(ArrowTypeMapper.GetField(name, clrType, isNullable, precision, scale));

        foreach (var val in data)
        {
            appender.Append(val);
        }

        return appender.Build();
    }
}
