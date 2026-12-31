namespace DtPipe.Core.Cursor;

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Apache.Arrow;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Helpers;
using DtPipe.Core.Models;

/// <summary>
/// Stands in front of a writer under <c>--cursor</c>: it reads the cursor column of each batch on its way to the writer
/// and keeps the greatest value, which the run writes to its state once the writer completes.
/// </summary>
public class CursorTrackingDecorator : IDataWriter, ICursorTracker
{
    private readonly IDataWriter _inner;
    private readonly string _cursorColumn;
    private CursorType _cursorType;
    private object? _maxValueRaw;

    private int CursorColumnIndex { get; set; } = -1;

    public CursorTrackingDecorator(IDataWriter inner, string cursorColumn)
    {
        _inner = inner ?? throw new ArgumentNullException(nameof(inner));
        _cursorColumn = cursorColumn ?? throw new ArgumentNullException(nameof(cursorColumn));
    }

    public CursorValue? TrackedMaxValue
    {
        get
        {
            if (_maxValueRaw == null) return null;

            // Every digit the value carries, at least three: a bound shorter than the column makes
            // `col > bound` true for the row that produced it, and a strict `>` re-reads it on every
            // run. A whole-millisecond value keeps its three digits, the literal a SQL Server
            // `datetime` or an Oracle `FF3` mask accepts.
            string formattedValue;
            if (_maxValueRaw is DateTime dt)
            {
                formattedValue = dt.ToString("yyyy-MM-ddTHH:mm:ss.", CultureInfo.InvariantCulture) + Fraction(dt.Ticks);
            }
            else if (_maxValueRaw is DateTimeOffset dto)
            {
                formattedValue = dto.ToString("yyyy-MM-ddTHH:mm:ss.", CultureInfo.InvariantCulture) + Fraction(dto.Ticks)
                    + dto.ToString("zzz", CultureInfo.InvariantCulture);
            }
            else if (_maxValueRaw is DateOnly d)
            {
                // An ISO 8601 date in the invariant culture: the literal a SQL engine compares with a
                // date column whatever its session's date order (Oracle through `DATE '...'`). The
                // process culture's short date is refused by some engines and read day-first by others.
                formattedValue = d.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);
            }
            else if (_maxValueRaw is TimeOnly t)
            {
                // A 24-hour time with its seconds, in the invariant culture: a bound cut at the minute
                // sits below the row that produced it, which a strict `>` then re-reads.
                formattedValue = t.ToString("HH:mm:ss.", CultureInfo.InvariantCulture) + Fraction(t.Ticks);
            }
            else
            {
                formattedValue = _maxValueRaw.ToString() ?? "";
            }

            return new CursorValue(_cursorColumn, formattedValue, _cursorType);
        }
    }

    /// <summary>The seven digits of the second's fraction, without the zeros that follow the third.</summary>
    private static string Fraction(long ticks)
    {
        var digits = (ticks % TimeSpan.TicksPerSecond).ToString("D7", CultureInfo.InvariantCulture);
        var length = digits.Length;
        while (length > 3 && digits[length - 1] == '0') length--;
        return digits[..length];
    }

    /// <summary>
    /// The rank of the column <c>--cursor</c> names: the one spelled so, else the one that differs by case alone. The engine asks
    /// it before anything touches the target, in a sample too, and the decorator reads that column.
    /// </summary>
    /// <exception cref="InvalidOperationException">No column goes by this name, or several do.</exception>
    public static int RankOf(string cursorColumn, IReadOnlyList<PipeColumnInfo> columns)
    {
        var ranks = new ColumnsByName<int>();
        for (var i = 0; i < columns.Count; i++) ranks.Add(columns[i].Name, i);
        if (ranks.TryGetValue(cursorColumn, out var rank)) return rank;

        var several = ranks.Named(cursorColumn);
        throw new InvalidOperationException(several.Count == 0
            ? $"--cursor names '{cursorColumn}', which is no column of the rows to write. They have: {string.Join(", ", columns.Select(c => c.Name))}."
            : ColumnsByName.Ambiguous($"--cursor names '{cursorColumn}'", [.. several.Select(i => columns[i].Name)]));
    }

    public async ValueTask InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default)
    {
        CursorColumnIndex = RankOf(_cursorColumn, columns);
        _cursorType = DetermineCursorType(columns[CursorColumnIndex].ClrType);

        await _inner.InitializeAsync(columns, ct);
    }

    public async ValueTask WriteRecordBatchAsync(RecordBatch batch, CancellationToken ct = default)
    {
        if (CursorColumnIndex >= 0 && CursorColumnIndex < batch.Schema.FieldsList.Count)
        {
            var cursorArray = batch.Column(CursorColumnIndex);
            // Compiled once per batch, as GetValueForField reads a cell: uuid and bool8 included.
            var read = Apache.Arrow.Serialization.Mapping.ArrowTypeMap.CompileValueReader(
                cursorArray, batch.Schema.FieldsList[CursorColumnIndex]);
            for (int i = 0; i < batch.Length; i++)
            {
                if (read(i) is { } val)
                    ProcessTrackedValue(val);
            }
        }
        await _inner.WriteRecordBatchAsync(batch, ct);
    }

    public ValueTask CompleteAsync(CancellationToken ct = default)
    {
        return _inner.CompleteAsync(ct);
    }

    public ValueTask ExecuteCommandAsync(string command, CancellationToken ct = default)
    {
        return _inner.ExecuteCommandAsync(command, ct);
    }

    public ValueTask DisposeAsync()
    {
        return _inner.DisposeAsync();
    }

    private void ProcessTrackedValue(object? val)
    {
        if (val == null || val == DBNull.Value) return;

        if (_maxValueRaw == null)
        {
            _maxValueRaw = val;
        }
        else
        {
            if (CompareValues(val, _maxValueRaw) > 0)
            {
                _maxValueRaw = val;
            }
        }
    }

    private static CursorType DetermineCursorType(Type type)
    {
        var underlyingType = Nullable.GetUnderlyingType(type) ?? type;

        if (underlyingType == typeof(DateTime) ||
            underlyingType == typeof(DateTimeOffset) ||
            underlyingType == typeof(DateOnly))
        {
            return CursorType.DateTime;
        }

        if (underlyingType == typeof(int) ||
            underlyingType == typeof(long) ||
            underlyingType == typeof(short) ||
            underlyingType == typeof(byte) ||
            underlyingType == typeof(sbyte) ||
            underlyingType == typeof(uint) ||
            underlyingType == typeof(ulong) ||
            underlyingType == typeof(ushort))
        {
            return CursorType.Integer;
        }

        return CursorType.String;
    }

    private static int CompareValues(object val1, object val2)
    {
        if (val1.GetType() == val2.GetType() && val1 is IComparable comp)
        {
            return comp.CompareTo(val2);
        }

        if (val1 is DateTimeOffset dto1 && val2 is DateTimeOffset dto2)
        {
            return dto1.CompareTo(dto2);
        }
        if (val1 is DateTime dt1 && val2 is DateTime dt2)
        {
            return dt1.CompareTo(dt2);
        }

        try
        {
            var type1 = val1.GetType();
            var val2Converted = Convert.ChangeType(val2, type1);
            if (val1 is IComparable comp1)
            {
                return comp1.CompareTo(val2Converted);
            }
        }
        catch
        {
            // Ignore conversion failure
        }

        var str1 = Convert.ToString(val1) ?? "";
        var str2 = Convert.ToString(val2) ?? "";
        return string.CompareOrdinal(str1, str2);
    }
}
