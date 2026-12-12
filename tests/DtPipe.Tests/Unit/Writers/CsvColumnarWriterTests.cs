using Apache.Arrow;
using Apache.Arrow.Types;
using DtPipe.Adapters.Csv;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Tests.Unit.Conformance;
using AwesomeAssertions;
using DtPipe.Tests;
using Xunit;

namespace DtPipe.Tests.Unit.Writers;

/// <summary>
/// The CSV writer takes batches and spells each cell as the text a cell of its type has always had: the same
/// bytes under each option of the writer, for the types a DuckDB source hands over.
/// </summary>
[Collection("console-serial")]
public sealed class CsvColumnarWriterTests : IDisposable
{
    private readonly string _dir = Path.Combine(Path.GetTempPath(), "dtpipe-csv-writer-" + Guid.NewGuid().ToString("N"));

    public CsvColumnarWriterTests() => Directory.CreateDirectory(_dir);

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    private const string Query = """""
SELECT * FROM (VALUES
 (1, 5000000000::BIGINT, 0.1::DOUBLE, 1.5::FLOAT, 4.20::DECIMAL(10,2), 'a,b', true, DATE '2024-01-02', TIME '10:11:12.123456', TIMESTAMP '2024-01-02 03:04:05.123456', TIMESTAMPTZ '2024-01-02 03:04:05.123456+02', UUID '6f9619ff-8b86-d011-b42d-00c04fc964ff', 'abc'::BLOB, [1,2], {'a':1,'b':'x'}),
 (NULL, NULL, 'NaN'::DOUBLE, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
 (-7, -1, 1e21::DOUBLE, -0.5::FLOAT, -12345678.9::DECIMAL(10,2), E'q"u\nx', false, DATE '1999-12-31', TIME '00:00:00', TIMESTAMP '1970-01-01 00:00:00', TIMESTAMPTZ '1970-01-01 00:00:00+00', UUID '00000000-0000-0000-0000-000000000001', ''::BLOB, [], {'a':NULL,'b':''}),
 (3, 3, 1e-7::DOUBLE, 3.4e38::FLOAT, 0.00::DECIMAL(10,2), '', true, DATE '0001-01-01', TIME '23:59:59.999999', TIMESTAMP '2262-04-11 23:47:16.854775', TIMESTAMPTZ '2024-06-01 00:00:00+00', UUID 'ffffffff-ffff-ffff-ffff-ffffffffffff', 'x'::BLOB, [NULL], {'a':2,'b':'y'})
) t(i32,i64,d,r,n,s,b,dt,t,ts,tz,u,bl,l,st)
""""";

    private const string Default = """""
i32,i64,d,r,n,s,b,dt,t,ts,tz,u,bl,l,st
1,5000000000,0.1,1.5,4.20,"a,b",true,2024-01-02,10:11:12.123456,2024-01-02 03:04:05.123456,2024-01-02 01:04:05.123456+00:00,6f9619ff-8b86-d011-b42d-00c04fc964ff,YWJj,"[1,2]","{""a"":1,""b"":""x""}"
,,NaN,,,,,,,,,,,,
-7,-1,1E+21,-0.5,-12345678.90,"q""u
x",false,1999-12-31,00:00:00.000000,1970-01-01 00:00:00.000000,1970-01-01 00:00:00.000000+00:00,00000000-0000-0000-0000-000000000001,,[],"{""a"":null,""b"":""""}"
3,3,1E-07,3.4E+38,0.00,,true,0001-01-01,23:59:59.999999,2262-04-11 23:47:16.854775,2024-06-01 00:00:00.000000+00:00,ffffffff-ffff-ffff-ffff-ffffffffffff,eA==,[null],"{""a"":2,""b"":""y""}"
""""";

    private const string Spelled = """""
i32;i64;d;r;n;s;b;dt;t;ts;tz;u;bl;l;st
1;5000000000;0,1;1,5;4,20;a,b;true;2024-01-02;10:11:12.123456;2024-01-02 03:04:05.123456;2024-01-02 01:04:05.123456+00:00;6f9619ff-8b86-d011-b42d-00c04fc964ff;YWJj;[1,2];{"a":1,"b":"x"}
NULL;NULL;NaN;NULL;NULL;NULL;NULL;NULL;NULL;NULL;NULL;NULL;NULL;NULL;NULL
-7;-1;1E+21;-0,5;-12345678,90;'q""u
x';false;1999-12-31;00:00:00.000000;1970-01-01 00:00:00.000000;1970-01-01 00:00:00.000000+00:00;00000000-0000-0000-0000-000000000001;;[];{"a":null,"b":""}
3;3;1E-07;3,4E+38;0,00;;true;0001-01-01;23:59:59.999999;2262-04-11 23:47:16.854775;2024-06-01 00:00:00.000000+00:00;ffffffff-ffff-ffff-ffff-ffffffffffff;eA==;[null];{"a":2,"b":"y"}
""""";

    private const string Formatted = """""
1,5000000000,0.1,1.5,4.20,"a,b",true,02/01/2024,10:11:12.123456,2024-01-02T03:04:05,2024-01-02T01:04:05+00:00,6f9619ff-8b86-d011-b42d-00c04fc964ff,YWJj,"[1,2]","{""a"":1,""b"":""x""}"
,,NaN,,,,,,,,,,,,
-7,-1,1E+21,-0.5,-12345678.90,"q""u
x",false,31/12/1999,00:00:00.000000,1970-01-01T00:00:00,1970-01-01T00:00:00+00:00,00000000-0000-0000-0000-000000000001,,[],"{""a"":null,""b"":""""}"
3,3,1E-07,3.4E+38,0.00,,true,01/01/0001,23:59:59.999999,2262-04-11T23:47:16,2024-06-01T00:00:00+00:00,ffffffff-ffff-ffff-ffff-ffffffffffff,eA==,[null],"{""a"":2,""b"":""y""}"
""""";

    [Theory]
    [InlineData(nameof(Default))]
    [InlineData(nameof(Spelled))]
    [InlineData(nameof(Formatted))]
    public async Task A_Cell_Is_Spelled_As_Its_Type_Always_Was_Under_Each_Option(string expected)
    {
        string[] options = expected switch
        {
            nameof(Spelled) => ["--csv-separator", ";", "--csv-quote", "'", "--csv-null-value", "NULL", "--csv-decimal-separator", ","],
            nameof(Formatted) => ["--csv-header", "false", "--csv-date-format", "dd/MM/yyyy", "--csv-timestamp-format", "yyyy-MM-dd'T'HH:mm:ss"],
            _ => []
        };
        var target = Path.Combine(_dir, expected + ".csv");

        var exit = await ConsoleSerialLock.RunAsync(() =>
            Program.Main(["-i", "duck::memory:", "-q", Query, "-o", $"csv:{target}", .. options, "--no-stats"]));

        exit.Should().Be(0);
        var text = (await File.ReadAllTextAsync(target)).ReplaceLineEndings("\n").TrimEnd('\n');
        var wanted = expected switch { nameof(Spelled) => Spelled, nameof(Formatted) => Formatted, _ => Default };
        text.Should().Be(wanted.ReplaceLineEndings("\n"));
    }

    public static TheoryData<string, string> Catalogue()
    {
        var cases = new TheoryData<string, string>();
        foreach (var arrowCase in ArrowTypeCases.All)
        {
            cases.Add(arrowCase.Name, "default");
            cases.Add(arrowCase.Name, "spelled");
        }
        return cases;
    }

    /// <summary>
    /// The writer takes either shape, so a chain ending in a row step and one ending in a batch must leave the same
    /// bytes: every case of the catalogue, spelled from rows and from the batch, under two sets of options.
    /// </summary>
    [Theory]
    [MemberData(nameof(Catalogue))]
    public async Task A_Cell_Is_Spelled_Alike_From_Rows_And_From_A_Batch(string name, string options)
    {
        var arrowCase = ArrowTypeCases.All.Single(c => c.Name == name);
        var writerOptions = options == "spelled"
            ? new CsvWriterOptions { Separator = ";", Quote = '\'', NullValue = "NULL", DecimalSeparator = ",", TimestampFormat = "yyyy-MM-dd'T'HH:mm:ss", DateFormat = "dd/MM/yyyy" }
            : new CsvWriterOptions();

        async Task<string> Written(bool fromRows)
        {
            var path = Path.Combine(_dir, Guid.NewGuid().ToString("N") + ".csv");
            var column = arrowCase.Build();
            using var batch = new RecordBatch(new Schema([arrowCase.Field], null), [column], column.Length);
            try
            {
                await using var writer = new CsvDataWriter(path, writerOptions);
                await writer.InitializeAsync(ArrowSchemaFactory.ToPipeColumns(batch.Schema));
                if (fromRows)
                    await writer.WriteBatchAsync(Enumerable.Range(0, batch.Length).Select(i => ArrowRowConverter.ToRow(batch, i)).ToList());
                else
                    await writer.WriteRecordBatchAsync(ArrowOwnership.RetainAll(batch));
                await writer.CompleteAsync();
                return await File.ReadAllTextAsync(path);
            }
            catch (Exception fault) when (fault is not Xunit.Sdk.IAssertionException)
            {
                return "fault: " + fault.GetType().Name;
            }
        }

        (await Written(fromRows: false)).Should().Be(await Written(fromRows: true));
    }

    [Fact]
    public async Task Rows_Of_Several_Batches_Come_Out_In_Order_Past_The_Flush_Threshold()
    {
        var path = Path.Combine(_dir, "batches.csv");
        var columns = new List<PipeColumnInfo> { new("n", typeof(int), true), new("s", typeof(string), true) };
        var schema = new Schema.Builder()
            .Field(new Field("n", Int32Type.Default, true))
            .Field(new Field("s", StringType.Default, true))
            .Build();

        await using (var writer = new CsvDataWriter(path))
        {
            await writer.InitializeAsync(columns);
            for (var batch = 0; batch < 3; batch++)
            {
                var numbers = new Int32Array.Builder();
                var texts = new StringArray.Builder();
                for (var i = 0; i < 700; i++)
                {
                    var n = batch * 700 + i;
                    if (n % 10 == 0) numbers.AppendNull(); else numbers.Append(n);
                    texts.Append("t" + n);
                }
                await writer.WriteRecordBatchAsync(new RecordBatch(schema, [numbers.Build(), texts.Build()], 700));
            }
            await writer.CompleteAsync();
        }

        var lines = await File.ReadAllLinesAsync(path);
        lines.Should().HaveCount(2101);
        lines[0].Should().Be("n,s");
        lines[1].Should().Be(",t0");
        lines[2].Should().Be("1,t1");
        lines[2100].Should().Be("2099,t2099");
    }
}
