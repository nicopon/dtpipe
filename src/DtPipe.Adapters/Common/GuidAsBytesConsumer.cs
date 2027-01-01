using System.Data.Common;
using Apache.Arrow;
using Apache.Arrow.Types;
using Apache.Arrow.Ado;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Serialization.Reflection;

namespace DtPipe.Adapters.Common;

/// <summary>
/// Reads a column whose driver gives a <see cref="Guid"/> (SQL Server's uniqueidentifier, MySQL's CHAR(36)) into the sixteen
/// bytes of a canonical Arrow UUID, in RFC 4122 order.
/// </summary>
internal sealed class GuidAsBytesConsumer : IAdoConsumer
{
    private readonly int _columnIndex;
    private readonly FixedSizeBinaryArrayBuilder _builder = new(16);
    private long _rowCount;

    public GuidAsBytesConsumer(int columnIndex)
    {
        _columnIndex = columnIndex;
    }

    public IArrowType ArrowType => new FixedSizeBinaryType(16);

    public long EstimatedByteSize => _rowCount * 16;

    public void Consume(DbDataReader reader)
    {
        _rowCount++;
        if (reader.IsDBNull(_columnIndex))
        {
            _builder.AppendNull();
            return;
        }

        // A value that is no UUID is one the column cannot hold, never an absent one: the composite consumer names the column.
        _builder.Append(reader.GetValue(_columnIndex) switch
        {
            Guid guid => Rfc4122Guid.ToBigEndianBytes(guid),
            byte[] { Length: 16 } bytes => bytes,
            var other => throw new InvalidCastException($"A {other.GetType().Name} cannot be read as a UUID."),
        });
    }

    public IArrowArray BuildArray() => _builder.Build();

    public void Reset()
    {
        _builder.Clear();
        _rowCount = 0;
    }

    public void Dispose() { }
}
