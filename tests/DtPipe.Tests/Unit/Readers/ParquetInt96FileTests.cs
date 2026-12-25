using DtPipe.Core.Abstractions;
using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Types;
using DtPipe.Adapters.Parquet;
using DtPipe.Tests.Helpers;
using Xunit;

namespace DtPipe.Tests.Unit.Readers;

/// <summary>
/// A file a dtpipe that wrote wall clocks as INT96 produced reads to the values it was written from. The fixture has
/// every type that writer wrote, a null among each, the first and last day Parquet.Net kept in an INT96, an empty
/// binary, lists of three states and two row groups; its <c>.jsonl</c> is what that release read from it.
/// </summary>
[Collection("console-serial")]
public sealed class ParquetInt96FileTests : IDisposable
{
    private static readonly string Fixtures = Path.Combine(AppContext.BaseDirectory, "Data", "parquet");
    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-int96-").FullName;

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    [Fact]
    public async Task A_File_Of_Int96_Wall_Clocks_Reads_To_The_Values_It_Was_Written_From()
    {
        var target = Path.Combine(_dir, "read.jsonl");

        var (code, output) = await PipeRun.RunAsync(
            "-i", Path.Combine(Fixtures, "int96-wall-clocks.parquet"), "-o", $"jsonl:{target}", "--no-stats");

        Assert.True(code == 0, output);
        Assert.Equal(File.ReadAllBytes(Path.Combine(Fixtures, "int96-wall-clocks.jsonl")), File.ReadAllBytes(target));
    }

    [Fact]
    public async Task An_Int96_Reads_In_A_Struct_And_In_A_List_Beside_A_Binary_Of_Its_Width()
    {
        var target = Path.Combine(_dir, "nested.jsonl");

        var (code, output) = await PipeRun.RunAsync(
            "-i", Path.Combine(Fixtures, "int96-nested.parquet"), "-o", $"jsonl:{target}", "--no-stats");

        Assert.True(code == 0, output);
        Assert.Equal(
        [
            """{"s":{"t":"2024-01-02T03:04:05.1234560","b":"MTIzNDU2Nzg5MDEy"},"l":["2024-01-02T03:04:05.1234560",null,"1969-12-31T23:59:59.9999990"]}""",
            """{"s":null,"l":[]}""",
            """{"s":{"t":null,"b":null},"l":null}""",
        ], File.ReadAllLines(target));
    }

    [Fact]
    public async Task An_Int96_Finer_Than_The_Microsecond_Is_Refused_By_Its_Column()
    {
        await using var reader = new ParquetStreamReader(Path.Combine(Fixtures, "int96-nanoseconds.parquet"));
        await reader.OpenAsync();

        var refusal = await Assert.ThrowsAsync<ColumnValueRefusedException>(async () =>
        {
            await foreach (var batch in reader.ReadRecordBatchesAsync()) batch.Dispose();
        });

        Assert.Equal("seen", refusal.Column);
        Assert.Contains("below the microsecond", refusal.Message);
    }

    [Fact]
    public async Task The_Columns_Of_That_File_Are_Announced_As_They_Always_Were()
    {
        await using var reader = new ParquetStreamReader(Path.Combine(Fixtures, "int96-wall-clocks.parquet"));
        await reader.OpenAsync();

        Assert.Equal(
        [
            "id int32", "flag bool", "tiny int8", "small int16", "int32 int32", "int64 int64", "utiny uint8", "usmall uint16",
            "uint32 uint32", "uint64 uint64", "single float", "dbl double", "dec102 decimal(10, 2)", "dec3818 decimal(38, 18)",
            "txt utf8", "bin binary", "uid fixed_size_binary(16) arrow.uuid", "day date32", "clock time64[us]",
            "wall timestamp[us]", "instant timestamp[us, UTC]", "wall_ns timestamp[us]",
            "ints list<item: int64>", "longs list<item: int64>", "doubles list<item: double>", "prices list<item: decimal(10, 2)>",
        ], reader.Schema!.FieldsList.Select(Spell));
    }

    private static string Spell(Field field) => field.Name + " " + Spell(field.DataType) + (ArrowTypeMap.IsUuid(field) ? " arrow.uuid" : "");

    private static string Spell(IArrowType type) => type switch
    {
        TimestampType t => $"timestamp[{Unit(t.Unit)}{(string.IsNullOrEmpty(t.Timezone) ? "" : ", " + t.Timezone)}]",
        Time64Type t => $"time64[{Unit(t.Unit)}]",
        Decimal128Type d => $"decimal({d.Precision}, {d.Scale})",
        FixedSizeBinaryType b => $"fixed_size_binary({b.ByteWidth})",
        ListType l => $"list<{l.ValueField.Name}: {Spell(l.ValueDataType)}>",
        _ => type.Name
    };

    private static string Unit(TimeUnit unit) => unit switch
    {
        TimeUnit.Second => "s",
        TimeUnit.Millisecond => "ms",
        TimeUnit.Microsecond => "us",
        _ => "ns"
    };
}
