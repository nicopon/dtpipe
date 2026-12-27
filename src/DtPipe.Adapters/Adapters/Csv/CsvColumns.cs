using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DtPipe.Adapters.Common;
using DtPipe.Core.Helpers;

namespace DtPipe.Adapters.Csv;

/// <summary>
/// One column of a batch being read: a cell's text goes straight into the Arrow builder of its column,
/// with no row array and no boxed value between. A column reads a text to the value its parser reads
/// (<see cref="CsvStreamReader"/> parsers, <see cref="TextNumber"/>, <see cref="TypedTextCell"/>), so a cell
/// has one reading whatever builder takes it: a column with no fast form here reads through its parser and
/// the one appender (<see cref="ArrowTypeMap.CompileAppender"/>), never through a rule of its own.
/// </summary>
internal abstract class CsvColumn
{
    /// <summary>Appends the text of a cell; false when the column's type does not read it, which appends nothing.</summary>
    public abstract bool Append(string text);

    public abstract void AppendNull();

    public abstract IArrowArray Build();

    /// <summary>
    /// The column for <paramref name="field"/>. A null <paramref name="parser"/> keeps the cell as text, any
    /// other one reads it as <paramref name="clrType"/>, returning <see cref="TypedTextCell.Unreadable"/> for
    /// a text it does not read.
    /// </summary>
    public static CsvColumn For(Field field, Type clrType, Func<string, object?>? parser, int rows)
        => parser is null ? new Text(rows)
            : clrType == typeof(long) ? new Long(rows)
            : clrType == typeof(int) ? new Int(rows)
            : clrType == typeof(double) ? new Double(rows)
            : clrType == typeof(bool) ? new Bool()
            : clrType == typeof(decimal) && field.DataType is Decimal128Type decimalType ? new Decimal(decimalType, DecimalWidth.Of(field))
            : clrType == typeof(DateTime) && field.DataType is TimestampType timestampType ? new Timestamp(timestampType)
            : new Parsed(parser, field);

    private sealed class Text(int rows) : CsvColumn
    {
        private readonly StringArray.Builder _builder = new StringArray.Builder().Reserve(rows);
        public override bool Append(string text) { _builder.Append(text); return true; }
        public override void AppendNull() => _builder.AppendNull();
        public override IArrowArray Build() => _builder.Build();
    }

    private sealed class Long(int rows) : CsvColumn
    {
        private readonly Int64Array.Builder _builder = new Int64Array.Builder().Reserve(rows);

        public override bool Append(string text)
        {
            if (!TextNumber.TryReadInteger(text, out long value)) return false;
            _builder.Append(value);
            return true;
        }

        public override void AppendNull() => _builder.AppendNull();
        public override IArrowArray Build() => _builder.Build();
    }

    private sealed class Int(int rows) : CsvColumn
    {
        private readonly Int32Array.Builder _builder = new Int32Array.Builder().Reserve(rows);

        public override bool Append(string text)
        {
            if (!TextNumber.TryReadInteger(text, out int value)) return false;
            _builder.Append(value);
            return true;
        }

        public override void AppendNull() => _builder.AppendNull();
        public override IArrowArray Build() => _builder.Build();
    }

    private sealed class Double(int rows) : CsvColumn
    {
        private readonly DoubleArray.Builder _builder = new DoubleArray.Builder().Reserve(rows);

        public override bool Append(string text)
        {
            if (!TextNumber.TryReadDouble(text, out var value)) return false;
            _builder.Append(value);
            return true;
        }

        public override void AppendNull() => _builder.AppendNull();
        public override IArrowArray Build() => _builder.Build();
    }

    private sealed class Bool : CsvColumn
    {
        private readonly BooleanArray.Builder _builder = new();

        public override bool Append(string text)
        {
            if (!TryRead(text, out var value)) return false;
            _builder.Append(value);
            return true;
        }

        /// <summary>The spellings of a boolean cell: <see cref="bool.TryParse(string, out bool)"/>, and the numbers and words below.</summary>
        internal static bool TryRead(string text, out bool value)
        {
            if (bool.TryParse(text, out value)) return true;
            switch (text)
            {
                case "1" or "yes": value = true; return true;
                case "0" or "no": value = false; return true;
                default: return false;
            }
        }

        public override void AppendNull() => _builder.AppendNull();
        public override IArrowArray Build() => _builder.Build();
    }

    private sealed class Decimal(Decimal128Type type, DecimalWidth width) : CsvColumn
    {
        private readonly Decimal128Array.Builder _builder = new(type);

        public override bool Append(string text)
        {
            if (!TextNumber.TryReadDecimal(text, out var value) || !width.TryRead(value, out var read)) return false;
            _builder.Append(DecimalWidth.ForBuilder(read, type.Scale));
            return true;
        }

        public override void AppendNull() => _builder.AppendNull();
        public override IArrowArray Build() => _builder.Build();
    }

    private sealed class Timestamp(TimestampType type) : CsvColumn
    {
        private readonly TimestampArray.Builder _builder = new(type);

        public override bool Append(string text)
        {
            if (!TemporalNormalization.TryParseWallClock(text, out var value) || !TypedTextCell.KeepsMoment(value.Ticks)) return false;
            _builder.Append(TemporalNormalization.ToOffset(value));
            return true;
        }

        public override void AppendNull() => _builder.AppendNull();
        public override IArrowArray Build() => _builder.Build();
    }

    private sealed class Parsed(Func<string, object?> parser, Field field) : CsvColumn
    {
        private readonly ArrowAppender _appender = ArrowTypeMap.CompileAppender(field);

        public override bool Append(string text)
        {
            var value = parser(text);
            if (ReferenceEquals(value, TypedTextCell.Unreadable)) return false;
            _appender.Append(value);
            return true;
        }

        public override void AppendNull() => _appender.AppendNull();
        public override IArrowArray Build() => _appender.Build();
    }
}
