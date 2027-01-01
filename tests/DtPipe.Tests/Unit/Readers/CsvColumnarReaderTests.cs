using DtPipe.Adapters.Csv;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using DtPipe.Tests.Unit.Conformance;
using AwesomeAssertions;
using Xunit;
using DtPipe.Tests.Helpers;

namespace DtPipe.Tests.Unit.Readers;

/// <summary>
/// The CSV reader's two paths read a cell alike under every option of the reader: the batches take a cell's
/// text straight into a column, and the rows through the parser of its type.
/// </summary>
public sealed class CsvColumnarReaderTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "dtpipe-csv-columnar-" + Guid.NewGuid().ToString("N"));

    public CsvColumnarReaderTests() => Directory.CreateDirectory(_dir);

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    private string File_(string content)
    {
        var path = Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".csv");
        File.WriteAllText(path, content);
        return path;
    }

    private static async Task<List<string>> ColumnsAsync(CsvStreamReader reader, int batchSize)
    {
        await reader.OpenAsync();
        reader.BatchSize = batchSize;
        var cells = new List<string>();
        await foreach (var batch in reader.ReadRecordBatchesAsync())
        {
            using (batch)
            {
                batch.Schema.Should().BeSameAs(reader.Schema);
                batch.Length.Should().BeLessThanOrEqualTo(batchSize);
                var columns = Enumerable.Range(0, batch.ColumnCount)
                    .Select(c => Apache.Arrow.Serialization.Mapping.ArrowTypeMap.CompileValueReader(batch.Column(c), batch.Schema.GetFieldByIndex(c)))
                    .ToArray();
                for (var r = 0; r < batch.Length; r++)
                    cells.Add(string.Join("|", columns.Select(read => ConformanceValue.Of(read(r)))));
            }
        }
        return cells;
    }

    private static async Task<List<string>> RowsAsync(CsvStreamReader reader, int batchSize)
    {
        await reader.OpenAsync();
        var cells = new List<string>();
        await foreach (var batch in reader.ReadAsRowsAsync(batchSize))
            foreach (var row in batch.ToArray()) cells.Add(string.Join("|", row.Select(ConformanceValue.Of)));
        return cells;
    }

    public static TheoryData<string, string, string, bool, bool, string> Cases() => new()
    {
        // content, separator, column types, header, auto types, null spelling of the file
        { "id,price,at,ok,name\n1,4.50,2024-01-02T03:04:05,true,a\n,,,,\n3,10.5,2024-01-02T03:04:05Z,no,\n", ",", "", true, false, "untyped" },
        { "id,price,at,ok,name\n1,4.50,2024-01-02T03:04:05,true,a\n,,,,\n3,10.5,2024-01-02T03:04:05Z,no,\n", ",", "id:int64,price:decimal,at:datetime,ok:bool", true, false, "declared" },
        { "id,price,at,ok,name\n1,4.50,2024-01-02T03:04:05,true,a\n,,,,\n3,10.5,2024-01-02T03:04:05Z,no,\n", ",", "id:int32,price:double,at:datetimeoffset,ok:bool,name:string", true, false, "declared again" },
        { "id,price,at,ok,name\n1,4.50,2024-01-02T03:04:05,true,a\n,,,,\n3,10.5,2024-01-02T03:04:05Z,yes,\n", ",", "", true, true, "inferred" },
        { "1;4.5;x\n2;;\"q;1\"\n3\n", ";", "", false, false, "no header, short row, quotes" },
        { "1;4.5;x\n2;;\"q;1\"\n3\n", ";", "Column0:int32,Column1:float", false, false, "no header, declared" },
        { "id,g\n1,6f9619ff-8b86-d011-b42d-00c04fc964ff\n2,\n", ",", "id:int32,g:uuid", true, false, "uuid" },
        { "id\n", ",", "", true, false, "no row" },
    };

    [Theory]
    [MemberData(nameof(Cases))]
    public async Task A_Cell_Reads_Alike_On_Both_Paths_Whatever_The_Options_And_The_Batch_Size(
        string content, string separator, string columnTypes, bool header, bool auto, string label)
    {
        var path = File_(content);
        CsvStreamReader Open() => new(path, new CsvReaderOptions
        {
            Separator = separator, ColumnTypes = columnTypes, HasHeader = header, AutoColumnTypes = auto
        });

        await using var rows = Open();
        var expected = await RowsAsync(rows, 100);
        foreach (var size in new[] { 1, 2, 100 })
        {
            await using var columnar = Open();
            (await ColumnsAsync(columnar, size)).Should().Equal(expected, label);
        }
    }

    /// <summary>The first row of a file without a header names the columns and counts in the sample: its text keeps the column text.</summary>
    [Theory]
    [InlineData("x,1\n5,2\n", "String:x|Int32:1", "String:5|Int32:2")]
    [InlineData("7,8\n", "Int32:7|Int32:8")]
    public async Task Inference_Reads_The_First_Row_Of_A_File_Without_A_Header(string content, params string[] rows)
    {
        await using var reader = new CsvStreamReader(File_(content), new CsvReaderOptions { HasHeader = false, AutoColumnTypes = true });

        (await ColumnsAsync(reader, 100)).Should().Equal(rows);
        reader.Schema!.FieldsList.Should().NotContain(field => PipeColumnInfo.IsTypeUnseen(field));
    }

    [Fact]
    public async Task A_Text_Column_Keeps_An_Empty_Cell_And_A_Typed_Column_Reads_It_As_Null()
    {
        var path = File_("n,s\n,\n7,x\n");
        await using var reader = new CsvStreamReader(path, new CsvReaderOptions { ColumnTypes = "n:int32" });

        (await ColumnsAsync(reader, 100)).Should().Equal("null|String:", "Int32:7|String:x");
    }

    [Fact]
    public async Task A_Batch_Holds_At_Most_The_Bytes_It_Is_Bounded_To_Beyond_Its_Last_Row()
    {
        var path = File_("s\n" + string.Join("\n", Enumerable.Repeat("abcdefghij", 10)) + "\n");
        await using var reader = new CsvStreamReader(path, new CsvReaderOptions());
        await reader.OpenAsync();
        reader.BatchSize = 1000;
        reader.MaxBatchBytes = 25;

        var sizes = new List<int>();
        await foreach (var batch in reader.ReadRecordBatchesAsync())
        {
            using (batch) sizes.Add(batch.Length);
        }

        sizes.Should().Equal(3, 3, 3, 1);
    }

    [Theory]
    [InlineData("int", "abc")]
    [InlineData("int", " ")]
    [InlineData("long", "1.5")]
    [InlineData("double", "1,5")]
    [InlineData("float", "qqq")]
    [InlineData("decimal", "1,5")]
    [InlineData("decimal", "0.0000000000000000000001")]
    [InlineData("bool", "maybe")]
    [InlineData("datetime", "abc")]
    [InlineData("datetimeoffset", "abc")]
    [InlineData("uuid", "abc")]
    public async Task An_Unreadable_Text_Is_Refused_Naming_The_Column_And_The_Line_On_Both_Paths(string hint, string cell)
    {
        var path = File_($"id,n\n1,\n2,\"{cell}\"\n");
        CsvStreamReader Open() => new(path, new CsvReaderOptions { ColumnTypes = $"n:{hint}" });

        await using var columnar = Open();
        await columnar.OpenAsync();
        var onBatches = async () => { await foreach (var batch in columnar.ReadRecordBatchesAsync()) batch.Dispose(); };
        var refusal = await onBatches.Should().ThrowAsync<ColumnValueRefusedException>();
        refusal.Which.Message.Should().Contain("CSV line 3").And.Contain("'n'");
        if (cell.Trim().Length > 0) refusal.Which.Message.Should().NotContain(cell);

        await using var rows = Open();
        await rows.OpenAsync();
        var onRows = async () => { await foreach (var _ in rows.ReadAsRowsAsync(100)) { } };
        (await onRows.Should().ThrowAsync<ColumnValueRefusedException>()).Which.Message.Should().Be(refusal.Which.Message);
    }

    [Fact]
    public async Task An_Inferred_Type_That_A_Later_Cell_Does_Not_Read_Is_Refused_Naming_The_Sample()
    {
        var path = File_("n\n1\n2\nabc\n");
        await using var reader = new CsvStreamReader(path, new CsvReaderOptions { AutoColumnTypes = true, MaxSample = 2 });
        await reader.OpenAsync();

        var read = async () => { await foreach (var batch in reader.ReadRecordBatchesAsync()) batch.Dispose(); };
        (await read.Should().ThrowAsync<ColumnValueRefusedException>()).Which.Message
            .Should().Contain("'n'").And.Contain("--auto-column-types");
    }
}
