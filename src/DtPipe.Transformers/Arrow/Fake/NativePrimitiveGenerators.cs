using System.Buffers.Binary;
using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Serialization.Reflection;
using Apache.Arrow.Types;
using DtPipe.Core.Infrastructure.Arrow;

namespace DtPipe.Transformers.Arrow.Fake;

// Each generator has a loop of its own for the types its values come as, which spares a box a row, and leaves the others to
// FakeRows.Values.
internal static partial class NativeFakeGenerators
{
    private sealed class NumberGenerator : IFakeColumnGenerator
    {
        public IArrowArray GenerateColumn(Field targetField, FakeRows rows)
        {
            switch (targetField.DataType)
            {
                case Int32Type:
                    {
                        var b = new Int32Array.Builder().Reserve(rows.Count);
                        for (int i = 0; i < rows.Count; i++)
                        {
                            if (rows.IsSkipped(i)) b.AppendNull();
                            else b.Append(Next(rows.RandomOf(i)));
                        }
                        return b.Build();
                    }
                case Int64Type:
                    {
                        var b = new Int64Array.Builder().Reserve(rows.Count);
                        for (int i = 0; i < rows.Count; i++)
                        {
                            if (rows.IsSkipped(i)) b.AppendNull();
                            else b.Append(Next(rows.RandomOf(i)));
                        }
                        return b.Build();
                    }
                case StringType:
                    return rows.Texts(static (ref random, text) => text.AddNumber(Next(random)));
                default:
                    return rows.Values(targetField, static random => Next(random));
            }
        }

        private static int Next(SplitMix64 random) => random.NextInt(0, 1_000_001);
    }

    private sealed class BooleanGenerator : IFakeColumnGenerator
    {
        public IArrowArray GenerateColumn(Field targetField, FakeRows rows)
        {
            switch (targetField.DataType)
            {
                case BooleanType:
                    {
                        var b = new BooleanArray.Builder().Reserve(rows.Count);
                        for (int i = 0; i < rows.Count; i++)
                        {
                            if (rows.IsSkipped(i)) b.AppendNull();
                            else b.Append(Next(rows.RandomOf(i)));
                        }
                        return b.Build();
                    }
                case StringType:
                    return rows.Texts(static (ref random, text) => text.Add(Next(random) ? "True"u8 : "False"u8));
                default:
                    return rows.Values(targetField, static random => Next(random));
            }
        }

        private static bool Next(SplitMix64 random) => (random.NextUInt64() & 1) != 0;
    }

    private sealed class UuidGenerator : IFakeColumnGenerator
    {
        public IArrowArray GenerateColumn(Field targetField, FakeRows rows)
        {
            // A uuid column only: a decimal and a 128-bit integer are sixteen-byte columns too.
            if (ArrowTypeMap.GetClrTypeFromField(targetField) == typeof(Guid))
            {
                var b = new FixedSizeBinaryArrayBuilder(16);
                b.Reserve(rows.Count);
                Span<byte> bytes = stackalloc byte[16];
                for (int i = 0; i < rows.Count; i++)
                {
                    if (rows.IsSkipped(i))
                    {
                        b.AppendNull();
                        continue;
                    }
                    Draw(rows.RandomOf(i), bytes);
                    b.Append(bytes);
                }
                return b.Build();
            }

            return targetField.DataType is StringType
                ? rows.Texts(static (ref random, text) => Next(random).TryFormat(text.Take(36), out _))
                : rows.Values(targetField, static random => Next(random));
        }

        private static Guid Next(SplitMix64 random)
        {
            Span<byte> bytes = stackalloc byte[16];
            Draw(random, bytes);
            return new Guid(bytes, bigEndian: true);
        }

        /// <summary>A UUID of version 4: 122 drawn bits.</summary>
        private static void Draw(SplitMix64 random, Span<byte> bytes)
        {
            BinaryPrimitives.WriteUInt64BigEndian(bytes, random.NextUInt64());
            BinaryPrimitives.WriteUInt64BigEndian(bytes[8..], random.NextUInt64());
            bytes[6] = (byte)((bytes[6] & 0x0F) | 0x40);
            bytes[8] = (byte)((bytes[8] & 0x3F) | 0x80);
        }
    }

    /// <summary>A coordinate from -<paramref name="limit"/> to <paramref name="limit"/>, to the fourth decimal.</summary>
    private sealed class CoordinateGenerator(double limit) : IFakeColumnGenerator
    {
        public IArrowArray GenerateColumn(Field targetField, FakeRows rows)
        {
            if (targetField.DataType is not DoubleType)
                return rows.Values(targetField, random => Next(random));

            var b = new DoubleArray.Builder().Reserve(rows.Count);
            for (int i = 0; i < rows.Count; i++)
            {
                if (rows.IsSkipped(i)) b.AppendNull();
                else b.Append(Next(rows.RandomOf(i)));
            }
            return b.Build();
        }

        private double Next(SplitMix64 random) => Math.Round(random.NextDouble() * (2 * limit) - limit, 4);
    }

    /// <summary>
    /// An amount from <paramref name="fromCents"/> to 1000.00. A column of another type than those below takes it as the decimal
    /// it is, or as its text when <paramref name="madeAsText"/>.
    /// </summary>
    private sealed class AmountGenerator(int fromCents, bool madeAsText) : IFakeColumnGenerator
    {
        public IArrowArray GenerateColumn(Field targetField, FakeRows rows)
        {
            switch (targetField.DataType)
            {
                // Wide enough for every amount: the others have each value checked against their width.
                case Decimal128Type { Scale: >= 2 } type when type.Precision - type.Scale >= 4:
                    {
                        var b = new Decimal128Array.Builder(type).Reserve(rows.Count);
                        for (int i = 0; i < rows.Count; i++)
                        {
                            if (rows.IsSkipped(i)) b.AppendNull();
                            else b.Append(Cents(rows.RandomOf(i)) / 100m);
                        }
                        return b.Build();
                    }
                case DoubleType:
                    {
                        var b = new DoubleArray.Builder().Reserve(rows.Count);
                        for (int i = 0; i < rows.Count; i++)
                        {
                            if (rows.IsSkipped(i)) b.AppendNull();
                            else b.Append(Cents(rows.RandomOf(i)) / 100.0);
                        }
                        return b.Build();
                    }
                default:
                    return madeAsText || targetField.DataType is StringType
                        ? new TextGenerator(Write).GenerateColumn(targetField, rows)
                        : rows.Values(targetField, random => Cents(random) / 100m);
            }
        }

        private int Cents(SplitMix64 random) => random.NextInt(fromCents, 100_001);

        private void Write(ref SplitMix64 random, Utf8ColumnWriter text)
        {
            int cents = Cents(random);
            text.AddNumber(cents / 100);
            text.Add('.');
            Utf8ColumnWriter.WriteTwoDigits(text.Take(2), cents % 100);
        }
    }

    /// <summary>A moment within <paramref name="days"/> of today, before it when they are negative.</summary>
    private sealed class DateGenerator(int days) : IFakeColumnGenerator
    {
        public IArrowArray GenerateColumn(Field targetField, FakeRows rows)
        {
            var today = DateTime.SpecifyKind(DateTime.UtcNow.Date, DateTimeKind.Unspecified);
            switch (targetField.DataType)
            {
                case TimestampType type:
                    {
                        var b = new TimestampArray.Builder(type).Reserve(rows.Count);
                        for (int i = 0; i < rows.Count; i++)
                        {
                            if (rows.IsSkipped(i)) b.AppendNull();
                            // A wall clock, which the host's zone must not shift.
                            else b.Append(TemporalNormalization.ToOffset(Next(rows.RandomOf(i), today)));
                        }
                        return b.Build();
                    }
                case Date32Type:
                    {
                        var b = new Date32Array.Builder().Reserve(rows.Count);
                        for (int i = 0; i < rows.Count; i++)
                        {
                            if (rows.IsSkipped(i)) b.AppendNull();
                            else b.Append(Next(rows.RandomOf(i), today));
                        }
                        return b.Build();
                    }
                case Date64Type:
                    {
                        var b = new Date64Array.Builder().Reserve(rows.Count);
                        for (int i = 0; i < rows.Count; i++)
                        {
                            if (rows.IsSkipped(i)) b.AppendNull();
                            else b.Append(Next(rows.RandomOf(i), today));
                        }
                        return b.Build();
                    }
                default:
                    return rows.Values(targetField, random => Next(random, today));
            }
        }

        private DateTime Next(SplitMix64 random, DateTime today)
        {
            long seconds = 1 + random.NextInt64(Math.Abs(days) * 86_400L);
            return today.AddTicks(Math.Sign(days) * seconds * TimeSpan.TicksPerSecond);
        }
    }
}
