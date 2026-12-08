using System.Collections;
using System.Collections.ObjectModel;
using System.Data.Common;
using Apache.Arrow.Ado;
using BenchmarkDotNet.Attributes;
using DtPipe.Core.Models;

namespace DtPipe.Benchmarks;

/// <summary>
/// The conversion <see cref="AdoToArrow"/> performs, apart from any driver: an in-memory
/// <see cref="DbDataReader"/> hands over each typed value for almost nothing, so what is measured is
/// the consumers (null checks, value access, builders, batch turnover), which
/// <see cref="ArrowAdoBenchmarks"/> hides behind SQLite's own cost.
///
/// The batch size is dtpipe's default, so the run crosses several batch boundaries. One method per
/// column family attributes a change to the consumers it touches.
/// </summary>
[MemoryDiagnoser]
public class AdoToArrowConversionBenchmarks
{
    private const int RowCount = 100_000;

    private AdoToArrowConfig _config = null!;
    private InMemoryColumn[] _fixedWidth = null!;
    private InMemoryColumn[] _strings = null!;
    private InMemoryColumn[] _temporals = null!;

    [GlobalSetup]
    public void Setup()
    {
        _config = new AdoToArrowConfigBuilder().SetTargetBatchSize(PipelineOptions.DefaultBatchSize).Build();
        var random = new Random(42);
        var epoch = new DateTime(2024, 1, 1, 0, 0, 0, DateTimeKind.Unspecified);

        _fixedWidth =
        [
            InMemoryColumn.Of("id", "bigint", allowNull: false, Enumerable.Range(0, RowCount).Select(i => (long)i).ToArray()),
            InMemoryColumn.Of("qty", "int", allowNull: true, Enumerable.Range(0, RowCount).Select(_ => random.Next(1000)).ToArray(), nullEvery: 10),
            InMemoryColumn.Of("ratio", "float", allowNull: true, Enumerable.Range(0, RowCount).Select(_ => random.NextDouble()).ToArray(), nullEvery: 7),
            InMemoryColumn.Of("active", "bit", allowNull: false, Enumerable.Range(0, RowCount).Select(i => i % 3 == 0).ToArray()),
        ];

        _strings =
        [
            InMemoryColumn.Of("code", "varchar", allowNull: false, Enumerable.Range(0, RowCount).Select(i => $"CUST-{i:D8}-{random.Next(10_000):D4}").ToArray()),
            InMemoryColumn.Of("city", "nvarchar", allowNull: true, Enumerable.Range(0, RowCount).Select(i => Cities[i % Cities.Length]).ToArray(), nullEvery: 13),
        ];

        _temporals =
        [
            InMemoryColumn.Of("created_at", "datetime2", allowNull: false,
                Enumerable.Range(0, RowCount).Select(i => epoch.AddSeconds(i * 37L)).ToArray()),
            InMemoryColumn.Of("updated_at", "datetimeoffset", allowNull: true,
                Enumerable.Range(0, RowCount).Select(i => new DateTimeOffset(epoch.AddMinutes(i), TimeSpan.FromHours(i % 5))).ToArray(), nullEvery: 11),
            InMemoryColumn.Of("opens_at", "time", allowNull: false,
                Enumerable.Range(0, RowCount).Select(i => TimeSpan.FromSeconds(i % 86_400)).ToArray()),
        ];
    }

    private static readonly string[] Cities =
        ["Paris", "Montréal", "São Paulo", "Zürich", "Kraków", "Reykjavík", "Thessaloníki", "Malmö"];

    [Benchmark]
    public int FixedWidthColumns() => Convert(_fixedWidth);

    [Benchmark]
    public int StringColumns() => Convert(_strings);

    [Benchmark]
    public int TemporalColumns() => Convert(_temporals);

    private int Convert(InMemoryColumn[] columns)
    {
        using var reader = new InMemoryDataReader(columns, RowCount);
        int rows = 0;
        foreach (var batch in AdoToArrow.ReadToArrowBatches(reader, _config))
        {
            rows += batch.Length;
            batch.Dispose();
        }
        return rows;
    }
}

/// <summary>One column of an <see cref="InMemoryDataReader"/>: typed values, and the rows that are null.</summary>
internal sealed class InMemoryColumn
{
    public required string Name { get; init; }
    public required string DataTypeName { get; init; }
    public required Type ClrType { get; init; }
    public required bool AllowNull { get; init; }
    public required Array Values { get; init; }
    public required bool[] Nulls { get; init; }

    public static InMemoryColumn Of<T>(string name, string dataTypeName, bool allowNull, T[] values, int nullEvery = 0) => new()
    {
        Name = name,
        DataTypeName = dataTypeName,
        ClrType = typeof(T),
        AllowNull = allowNull,
        Values = values,
        Nulls = Enumerable.Range(0, values.Length).Select(i => nullEvery > 0 && i % nullEvery == 0).ToArray(),
    };
}

/// <summary>
/// A forward-only reader over typed arrays. Typed accessors return the stored value as is;
/// <see cref="GetFieldValue{T}"/> takes the unboxed path for the types it holds, as MySqlConnector's does;
/// <see cref="GetValue"/> boxes, as every driver's does.
/// </summary>
internal sealed class InMemoryDataReader(InMemoryColumn[] columns, int rowCount) : DbDataReader, IDbColumnSchemaGenerator
{
    private int _row = -1;

    public override bool Read() => ++_row < rowCount;
    public override int FieldCount => columns.Length;
    public override bool IsDBNull(int ordinal) => columns[ordinal].Nulls[_row];
    public override string GetName(int ordinal) => columns[ordinal].Name;
    public override string GetDataTypeName(int ordinal) => columns[ordinal].DataTypeName;
    public override Type GetFieldType(int ordinal) => columns[ordinal].ClrType;

    private T At<T>(int ordinal) => ((T[])columns[ordinal].Values)[_row];

    public override bool GetBoolean(int ordinal) => At<bool>(ordinal);
    public override int GetInt32(int ordinal) => At<int>(ordinal);
    public override long GetInt64(int ordinal) => At<long>(ordinal);
    public override double GetDouble(int ordinal) => At<double>(ordinal);
    public override string GetString(int ordinal) => At<string>(ordinal);
    public override DateTime GetDateTime(int ordinal) => At<DateTime>(ordinal);

    public override T GetFieldValue<T>(int ordinal)
        => typeof(T) == columns[ordinal].ClrType ? At<T>(ordinal) : (T)GetValue(ordinal);

    public override object GetValue(int ordinal) => columns[ordinal].Values.GetValue(_row)!;

    public ReadOnlyCollection<DbColumn> GetColumnSchema()
        => columns.Select((c, i) => (DbColumn)new InMemoryDbColumn(c, i)).ToList().AsReadOnly();

    private sealed class InMemoryDbColumn : DbColumn
    {
        public InMemoryDbColumn(InMemoryColumn column, int ordinal)
        {
            ColumnName = column.Name;
            ColumnOrdinal = ordinal;
            DataType = column.ClrType;
            DataTypeName = column.DataTypeName;
            AllowDBNull = column.AllowNull;
        }
    }

    public override object this[int ordinal] => GetValue(ordinal);
    public override object this[string name] => GetValue(GetOrdinal(name));
    public override int GetOrdinal(string name) => Array.FindIndex(columns, c => c.Name == name);
    public override int Depth => 0;
    public override bool HasRows => rowCount > 0;
    public override bool IsClosed => false;
    public override int RecordsAffected => -1;
    public override bool NextResult() => false;
    public override IEnumerator GetEnumerator() => throw new NotSupportedException();
    public override byte GetByte(int ordinal) => throw new NotSupportedException();
    public override long GetBytes(int ordinal, long dataOffset, byte[]? buffer, int bufferOffset, int length) => throw new NotSupportedException();
    public override char GetChar(int ordinal) => throw new NotSupportedException();
    public override long GetChars(int ordinal, long dataOffset, char[]? buffer, int bufferOffset, int length) => throw new NotSupportedException();
    public override decimal GetDecimal(int ordinal) => throw new NotSupportedException();
    public override float GetFloat(int ordinal) => throw new NotSupportedException();
    public override Guid GetGuid(int ordinal) => throw new NotSupportedException();
    public override short GetInt16(int ordinal) => throw new NotSupportedException();
    public override int GetValues(object[] values) => throw new NotSupportedException();
}
