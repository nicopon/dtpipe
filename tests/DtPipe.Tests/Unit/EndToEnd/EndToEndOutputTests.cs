using System.Text;
using DuckDB.NET.Data;
using Microsoft.Data.Sqlite;
using Xunit;

namespace DtPipe.Tests.Unit.EndToEnd;

/// <summary>
/// An input and the output it gives, through the command line, for a source of each family (a branch reading another's
/// channel and a SQL step included), each step that runs a script or a template and each shape of writer (rows:
/// <c>jsonl:</c>; batches: <c>parquet:</c>; either: <c>csv:</c>).
/// They hold what a run writes whatever path a cell takes between the reader and the writer, so a route that changes
/// shape changes no answer. A Parquet file is read back through DuckDB, its column types included.
/// </summary>
[Collection("console-serial")]
public sealed class EndToEndOutputTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-e2e-output-").FullName;

    public void Dispose()
    {
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    private const string Csv = "id,name,amount,ts,flag\n" +
        "1,\"Ann, \"\"A\"\"\",12.50,2024-01-02 03:04:05,true\n" +
        "2,Bob,,2024-02-03 04:05:06.789,false\n" +
        "3,Zoé,-3.25,2024-03-04 05:06:07,true\n";

    private const string CsvTypes = "id:int32,amount:decimal,ts:datetime,flag:bool";

    private const string JsonL =
        "{\"id\":1,\"name\":\"Ann, \\\"A\\\"\",\"amount\":12.50,\"ts\":\"2024-01-02T03:04:05\",\"flag\":true}\n" +
        "{\"id\":2,\"name\":\"Bob\",\"amount\":null,\"ts\":\"2024-02-03T04:05:06.789\",\"flag\":false}\n" +
        "{\"id\":3,\"name\":\"Zoé\",\"amount\":-3.25,\"ts\":\"2024-03-04T05:06:07\",\"flag\":true}\n";

    private const string Xml = "<Rows>" +
        "<Row><id>1</id><name>Ann, \"A\"</name><amount>12.50</amount><ts>2024-01-02T03:04:05</ts><flag>true</flag></Row>" +
        "<Row><id>2</id><name>Bob</name><ts>2024-02-03T04:05:06.789</ts><flag>false</flag></Row>" +
        "<Row><id>3</id><name>Zoé</name><amount>-3.25</amount><ts>2024-03-04T05:06:07</ts><flag>true</flag></Row>" +
        "</Rows>";

    private const string Values =
        "(1, 'Ann, \"A\"', 12.50::DECIMAL(10,2), TIMESTAMP '2024-01-02 03:04:05', true), " +
        "(2, 'Bob', NULL, TIMESTAMP '2024-02-03 04:05:06.789', false), " +
        "(3, 'Zoé', -3.25::DECIMAL(10,2), TIMESTAMP '2024-03-04 05:06:07', true)";

    private const string DuckQuery = "SELECT * FROM (VALUES " + Values + ") t(id, name, amount, ts, flag)";

    /// <summary>The arguments that read a source of the family named, the files it reads written first.</summary>
    private string[] Source(string family)
    {
        switch (family)
        {
            case "csv":
                return ["-i", $"csv:{Write("in.csv", Csv)}", "--column-types", CsvTypes];
            case "csv-glob":
                {
                    var lines = Csv.Split('\n', StringSplitOptions.RemoveEmptyEntries);
                    Write("part1.csv", string.Join('\n', lines[..3]) + "\n");
                    Write("part2.csv", lines[0] + "\n" + lines[3] + "\n");
                    return ["-i", $"csv:{Path.Combine(_dir, "part*.csv")}", "--column-types", CsvTypes];
                }
            case "jsonl":
                return ["-i", $"jsonl:{Write("in.jsonl", JsonL)}"];
            case "xml":
                return ["-i", $"xml:{Write("in.xml", Xml)}", "--path", "//Row"];
            case "parquet":
                {
                    var path = Path.Combine(_dir, "in.parquet");
                    using var duck = new DuckDBConnection("Data Source=:memory:");
                    duck.Open();
                    using var copy = duck.CreateCommand();
                    copy.CommandText = $"COPY ({DuckQuery}) TO '{path}' (FORMAT PARQUET)";
                    copy.ExecuteNonQuery();
                    return ["-i", $"parquet:{path}"];
                }
            case "sqlite":
                {
                    var path = Path.Combine(_dir, "in.db");
                    using (var sqlite = new SqliteConnection($"Data Source={path};Pooling=False"))
                    {
                        sqlite.Open();
                        using var create = sqlite.CreateCommand();
                        create.CommandText =
                            "CREATE TABLE t (id INTEGER, name TEXT, amount REAL, ts TEXT, flag INTEGER);" +
                            "INSERT INTO t VALUES (1, 'Ann, \"A\"', 12.5, '2024-01-02 03:04:05', 1);" +
                            "INSERT INTO t VALUES (2, 'Bob', NULL, '2024-02-03 04:05:06.789', 0);" +
                            "INSERT INTO t VALUES (3, 'Zoé', -3.25, '2024-03-04 05:06:07', 1);";
                        create.ExecuteNonQuery();
                    }
                    return ["-i", $"sqlite:{path}", "-q", "SELECT * FROM t ORDER BY id"];
                }
            case "duck":
                return ["-i", "duck::memory:", "-q", DuckQuery];
            case "channel":
                return ["-i", "duck::memory:", "-q", DuckQuery, "--alias", "src", "--from", "src"];
            case "sql":
                return ["-i", "duck::memory:", "-q", DuckQuery, "--alias", "src", "--from", "src", "--sql", "SELECT * FROM src ORDER BY id"];
            case "generate":
                return ["-i", "generate:3"];
            default:
                throw new ArgumentOutOfRangeException(nameof(family), family, null);
        }
    }

    private string Write(string name, string content)
    {
        var path = Path.Combine(_dir, name);
        File.WriteAllText(path, content, new UTF8Encoding(false));
        return path;
    }

    // A template that reads another column, and one that reads only the column it writes.
    private static string[] CrossTemplate(string family) => family == "generate"
        ? ["--format", "label:#{GenerateIndex}"]
        : ["--format", "label:{name}#{id}"];

    private static string[] SelfTemplate(string family) => family == "generate"
        ? ["--format", "GenerateIndex:<{GenerateIndex}>"]
        : ["--format", "name:<{name}>"];

    public static TheoryData<string, string, string> SourceCases()
    {
        var cases = new TheoryData<string, string, string>();
        foreach (var family in new[] { "csv", "csv-glob", "jsonl", "xml", "parquet", "sqlite", "duck", "channel", "sql", "generate" })
            foreach (var step in new[] { "none", "cross", "self" })
                foreach (var writer in new[] { "jsonl", "parquet", "csv" })
                    cases.Add(family, step, writer);
        return cases;
    }

    [Theory]
    [MemberData(nameof(SourceCases))]
    public async Task A_Source_Of_Each_Family_Writes_The_Same_Output_Through_Each_Route(string family, string step, string writer)
    {
        string[] steps = step switch
        {
            "cross" => CrossTemplate(family),
            "self" => SelfTemplate(family),
            _ => [],
        };

        var output = await RunAsync([.. Source(family), .. steps], writer);

        AssertOutput($"{family}/{step}/{writer}", output);
    }

    /// <summary>
    /// The steps that run a template or a script, each alone and behind or ahead of a template that reads another column,
    /// over the typed rows of <c>duck:</c>.
    /// </summary>
    public static TheoryData<string, string> StepCases()
    {
        var cases = new TheoryData<string, string>();
        foreach (var step in Steps.Keys)
            foreach (var writer in new[] { "jsonl", "parquet", "csv" })
                cases.Add(step, writer);
        return cases;
    }

    private static readonly Dictionary<string, string[]> Steps = new()
    {
        ["format-cross"] = ["--format", "label:{name}#{id}"],
        ["format-cross-chain"] = ["--format", "label:{name}#{id}", "--format", "tag:[{label}]"],
        ["format-self"] = ["--format", "name:<{name}>"],
        ["format-skip-null"] = ["--format", "note:{amount:0.0}/{amount}", "--format-skip-null"],
        ["filter"] = ["--filter", "row.id != 2"],
        ["filter-script"] = ["--filter", "row.name.startsWith('A') || (row.flag === false && row.amount === null)"],
        ["compute"] = ["--compute", "total:row.id * 2", "--compute", "name:row.name.toUpperCase()"],
        ["compute-typed"] = ["--compute", "total:int32:row.id * 2"],
        ["expand"] = ["--expand", "[row, {...row, id: row.id + 10}]"],
        ["window"] = ["--window-count", "2", "--window-script", "rows.map(r => ({...r, name: r.name + '!' + rows.length}))"],
        ["format-cross-then-filter"] = ["--format", "label:{name}#{id}", "--filter", "row.label.endsWith('#3')"],
        ["format-cross-then-compute"] = ["--format", "label:{name}#{id}", "--compute", "total:row.label + '!'"],
        ["format-cross-then-expand"] = ["--format", "label:{name}#{id}", "--expand", "[row, {...row, label: row.label + '+'}]"],
        ["format-cross-then-window"] = ["--format", "label:{name}#{id}", "--window-count", "2", "--window-script", "rows.map(r => ({...r, label: r.label + '/' + rows.length}))"],
        ["compute-then-format-cross"] = ["--compute", "total:row.id * 2", "--format", "label:{total}@{name}"],
        ["format-cross-then-format-self"] = ["--format", "label:{name}#{id}", "--format", "name:<{name}>"],
    };

    [Theory]
    [MemberData(nameof(StepCases))]
    public async Task A_Step_Writes_The_Same_Output_Through_Each_Route(string step, string writer)
    {
        var output = await RunAsync([.. Source("duck"), .. Steps[step]], writer);

        AssertOutput($"step/{step}/{writer}", output);
    }

    /// <summary>Runs the arguments into a file of the writer's format and returns what a reader of that file sees.</summary>
    private async Task<string> RunAsync(string[] args, string writer)
    {
        var target = Path.Combine(_dir, $"out.{writer}");
        if (File.Exists(target)) File.Delete(target);

        var (code, output) = await ConsoleSerialLock.CaptureAsync(
            () => Program.Main([.. args, "-o", $"{writer}:{target}", "--no-stats"]));
        Assert.True(code == 0, output);

        return writer == "parquet" ? ReadParquet(target) : File.ReadAllText(target).ReplaceLineEndings("\n");
    }

    /// <summary>The columns and their types, then each row, every cell as DuckDB spells it as text and a null as ∅.</summary>
    private static string ReadParquet(string path)
    {
        using var duck = new DuckDBConnection("Data Source=:memory:");
        duck.Open();
        var text = new StringBuilder();

        using (var describe = duck.CreateCommand())
        {
            describe.CommandText = $"SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM read_parquet('{path}'))";
            using var columns = describe.ExecuteReader();
            var header = new List<string>();
            while (columns.Read()) header.Add($"{columns.GetString(0)}:{columns.GetString(1)}");
            text.Append(string.Join('|', header)).Append('\n');
        }

        using var select = duck.CreateCommand();
        select.CommandText = $"SELECT COLUMNS(*)::VARCHAR FROM read_parquet('{path}')";
        using var rows = select.ExecuteReader();
        while (rows.Read())
        {
            var cells = new string[rows.FieldCount];
            for (var i = 0; i < cells.Length; i++)
                cells[i] = rows.IsDBNull(i) ? "∅" : rows.GetString(i);
            text.Append(string.Join('|', cells)).Append('\n');
        }
        return text.ToString();
    }

    // A raw literal holds every line of an output but the newline that ends the last.
    private static void AssertOutput(string key, string output) => Assert.Equal(ExpectedOutputs[key] + "\n", output);

    /// <summary>What each case writes, read off the files of a run on rows and batches alike.</summary>
    private static readonly Dictionary<string, string> ExpectedOutputs = new()
    {
        ["csv/none/jsonl"] = """"
            {"id":1,"name":"Ann, \u0022A\u0022","amount":12.5,"ts":"2024-01-02T03:04:05.0000000","flag":true}
            {"id":2,"name":"Bob","amount":null,"ts":"2024-02-03T04:05:06.7890000","flag":false}
            {"id":3,"name":"Zo\u00E9","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true}
            """",
        ["csv/none/parquet"] = """"
            id:INTEGER|name:VARCHAR|amount:DECIMAL(38,18)|ts:TIMESTAMP|flag:BOOLEAN
            1|Ann, "A"|12.500000000000000000|2024-01-02 03:04:05|true
            2|Bob|∅|2024-02-03 04:05:06.789|false
            3|Zoé|-3.250000000000000000|2024-03-04 05:06:07|true
            """",
        ["csv/none/csv"] = """"
            id,name,amount,ts,flag
            1,"Ann, ""A""",12.5,2024-01-02 03:04:05.000000,true
            2,Bob,,2024-02-03 04:05:06.789000,false
            3,Zoé,-3.25,2024-03-04 05:06:07.000000,true
            """",
        ["csv/cross/jsonl"] = """"
            {"id":1,"name":"Ann, \u0022A\u0022","amount":12.5,"ts":"2024-01-02T03:04:05.0000000","flag":true,"label":"Ann, \u0022A\u0022#1"}
            {"id":2,"name":"Bob","amount":null,"ts":"2024-02-03T04:05:06.7890000","flag":false,"label":"Bob#2"}
            {"id":3,"name":"Zo\u00E9","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true,"label":"Zo\u00E9#3"}
            """",
        ["csv/cross/parquet"] = """"
            id:INTEGER|name:VARCHAR|amount:DECIMAL(38,18)|ts:TIMESTAMP|flag:BOOLEAN|label:VARCHAR
            1|Ann, "A"|12.500000000000000000|2024-01-02 03:04:05|true|Ann, "A"#1
            2|Bob|∅|2024-02-03 04:05:06.789|false|Bob#2
            3|Zoé|-3.250000000000000000|2024-03-04 05:06:07|true|Zoé#3
            """",
        ["csv/cross/csv"] = """"
            id,name,amount,ts,flag,label
            1,"Ann, ""A""",12.5,2024-01-02 03:04:05.000000,true,"Ann, ""A""#1"
            2,Bob,,2024-02-03 04:05:06.789000,false,Bob#2
            3,Zoé,-3.25,2024-03-04 05:06:07.000000,true,Zoé#3
            """",
        ["csv/self/jsonl"] = """"
            {"id":1,"name":"\u003CAnn, \u0022A\u0022\u003E","amount":12.5,"ts":"2024-01-02T03:04:05.0000000","flag":true}
            {"id":2,"name":"\u003CBob\u003E","amount":null,"ts":"2024-02-03T04:05:06.7890000","flag":false}
            {"id":3,"name":"\u003CZo\u00E9\u003E","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true}
            """",
        ["csv/self/parquet"] = """"
            id:INTEGER|name:VARCHAR|amount:DECIMAL(38,18)|ts:TIMESTAMP|flag:BOOLEAN
            1|<Ann, "A">|12.500000000000000000|2024-01-02 03:04:05|true
            2|<Bob>|∅|2024-02-03 04:05:06.789|false
            3|<Zoé>|-3.250000000000000000|2024-03-04 05:06:07|true
            """",
        ["csv/self/csv"] = """"
            id,name,amount,ts,flag
            1,"<Ann, ""A"">",12.5,2024-01-02 03:04:05.000000,true
            2,<Bob>,,2024-02-03 04:05:06.789000,false
            3,<Zoé>,-3.25,2024-03-04 05:06:07.000000,true
            """",
        ["csv-glob/none/jsonl"] = """"
            {"id":1,"name":"Ann, \u0022A\u0022","amount":12.5,"ts":"2024-01-02T03:04:05.0000000","flag":true}
            {"id":2,"name":"Bob","amount":null,"ts":"2024-02-03T04:05:06.7890000","flag":false}
            {"id":3,"name":"Zo\u00E9","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true}
            """",
        ["csv-glob/none/parquet"] = """"
            id:INTEGER|name:VARCHAR|amount:DECIMAL(38,18)|ts:TIMESTAMP|flag:BOOLEAN
            1|Ann, "A"|12.500000000000000000|2024-01-02 03:04:05|true
            2|Bob|∅|2024-02-03 04:05:06.789|false
            3|Zoé|-3.250000000000000000|2024-03-04 05:06:07|true
            """",
        ["csv-glob/none/csv"] = """"
            id,name,amount,ts,flag
            1,"Ann, ""A""",12.5,2024-01-02 03:04:05.000000,true
            2,Bob,,2024-02-03 04:05:06.789000,false
            3,Zoé,-3.25,2024-03-04 05:06:07.000000,true
            """",
        ["csv-glob/cross/jsonl"] = """"
            {"id":1,"name":"Ann, \u0022A\u0022","amount":12.5,"ts":"2024-01-02T03:04:05.0000000","flag":true,"label":"Ann, \u0022A\u0022#1"}
            {"id":2,"name":"Bob","amount":null,"ts":"2024-02-03T04:05:06.7890000","flag":false,"label":"Bob#2"}
            {"id":3,"name":"Zo\u00E9","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true,"label":"Zo\u00E9#3"}
            """",
        ["csv-glob/cross/parquet"] = """"
            id:INTEGER|name:VARCHAR|amount:DECIMAL(38,18)|ts:TIMESTAMP|flag:BOOLEAN|label:VARCHAR
            1|Ann, "A"|12.500000000000000000|2024-01-02 03:04:05|true|Ann, "A"#1
            2|Bob|∅|2024-02-03 04:05:06.789|false|Bob#2
            3|Zoé|-3.250000000000000000|2024-03-04 05:06:07|true|Zoé#3
            """",
        ["csv-glob/cross/csv"] = """"
            id,name,amount,ts,flag,label
            1,"Ann, ""A""",12.5,2024-01-02 03:04:05.000000,true,"Ann, ""A""#1"
            2,Bob,,2024-02-03 04:05:06.789000,false,Bob#2
            3,Zoé,-3.25,2024-03-04 05:06:07.000000,true,Zoé#3
            """",
        ["csv-glob/self/jsonl"] = """"
            {"id":1,"name":"\u003CAnn, \u0022A\u0022\u003E","amount":12.5,"ts":"2024-01-02T03:04:05.0000000","flag":true}
            {"id":2,"name":"\u003CBob\u003E","amount":null,"ts":"2024-02-03T04:05:06.7890000","flag":false}
            {"id":3,"name":"\u003CZo\u00E9\u003E","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true}
            """",
        ["csv-glob/self/parquet"] = """"
            id:INTEGER|name:VARCHAR|amount:DECIMAL(38,18)|ts:TIMESTAMP|flag:BOOLEAN
            1|<Ann, "A">|12.500000000000000000|2024-01-02 03:04:05|true
            2|<Bob>|∅|2024-02-03 04:05:06.789|false
            3|<Zoé>|-3.250000000000000000|2024-03-04 05:06:07|true
            """",
        ["csv-glob/self/csv"] = """"
            id,name,amount,ts,flag
            1,"<Ann, ""A"">",12.5,2024-01-02 03:04:05.000000,true
            2,<Bob>,,2024-02-03 04:05:06.789000,false
            3,<Zoé>,-3.25,2024-03-04 05:06:07.000000,true
            """",
        ["jsonl/none/jsonl"] = """"
            {"id":1,"name":"Ann, \u0022A\u0022","amount":12.5,"ts":"2024-01-02T03:04:05","flag":true}
            {"id":2,"name":"Bob","amount":null,"ts":"2024-02-03T04:05:06.789","flag":false}
            {"id":3,"name":"Zo\u00E9","amount":-3.25,"ts":"2024-03-04T05:06:07","flag":true}
            """",
        ["jsonl/none/parquet"] = """"
            id:BIGINT|name:VARCHAR|amount:DOUBLE|ts:VARCHAR|flag:BOOLEAN
            1|Ann, "A"|12.5|2024-01-02T03:04:05|true
            2|Bob|∅|2024-02-03T04:05:06.789|false
            3|Zoé|-3.25|2024-03-04T05:06:07|true
            """",
        ["jsonl/none/csv"] = """"
            id,name,amount,ts,flag
            1,"Ann, ""A""",12.5,2024-01-02T03:04:05,true
            2,Bob,,2024-02-03T04:05:06.789,false
            3,Zoé,-3.25,2024-03-04T05:06:07,true
            """",
        ["jsonl/cross/jsonl"] = """"
            {"id":1,"name":"Ann, \u0022A\u0022","amount":12.5,"ts":"2024-01-02T03:04:05","flag":true,"label":"Ann, \u0022A\u0022#1"}
            {"id":2,"name":"Bob","amount":null,"ts":"2024-02-03T04:05:06.789","flag":false,"label":"Bob#2"}
            {"id":3,"name":"Zo\u00E9","amount":-3.25,"ts":"2024-03-04T05:06:07","flag":true,"label":"Zo\u00E9#3"}
            """",
        ["jsonl/cross/parquet"] = """"
            id:BIGINT|name:VARCHAR|amount:DOUBLE|ts:VARCHAR|flag:BOOLEAN|label:VARCHAR
            1|Ann, "A"|12.5|2024-01-02T03:04:05|true|Ann, "A"#1
            2|Bob|∅|2024-02-03T04:05:06.789|false|Bob#2
            3|Zoé|-3.25|2024-03-04T05:06:07|true|Zoé#3
            """",
        ["jsonl/cross/csv"] = """"
            id,name,amount,ts,flag,label
            1,"Ann, ""A""",12.5,2024-01-02T03:04:05,true,"Ann, ""A""#1"
            2,Bob,,2024-02-03T04:05:06.789,false,Bob#2
            3,Zoé,-3.25,2024-03-04T05:06:07,true,Zoé#3
            """",
        ["jsonl/self/jsonl"] = """"
            {"id":1,"name":"\u003CAnn, \u0022A\u0022\u003E","amount":12.5,"ts":"2024-01-02T03:04:05","flag":true}
            {"id":2,"name":"\u003CBob\u003E","amount":null,"ts":"2024-02-03T04:05:06.789","flag":false}
            {"id":3,"name":"\u003CZo\u00E9\u003E","amount":-3.25,"ts":"2024-03-04T05:06:07","flag":true}
            """",
        ["jsonl/self/parquet"] = """"
            id:BIGINT|name:VARCHAR|amount:DOUBLE|ts:VARCHAR|flag:BOOLEAN
            1|<Ann, "A">|12.5|2024-01-02T03:04:05|true
            2|<Bob>|∅|2024-02-03T04:05:06.789|false
            3|<Zoé>|-3.25|2024-03-04T05:06:07|true
            """",
        ["jsonl/self/csv"] = """"
            id,name,amount,ts,flag
            1,"<Ann, ""A"">",12.5,2024-01-02T03:04:05,true
            2,<Bob>,,2024-02-03T04:05:06.789,false
            3,<Zoé>,-3.25,2024-03-04T05:06:07,true
            """",
        ["xml/none/jsonl"] = """"
            {"id":"1","name":"Ann, \u0022A\u0022","amount":"12.50","ts":"2024-01-02T03:04:05","flag":"true"}
            {"id":"2","name":"Bob","amount":null,"ts":"2024-02-03T04:05:06.789","flag":"false"}
            {"id":"3","name":"Zo\u00E9","amount":"-3.25","ts":"2024-03-04T05:06:07","flag":"true"}
            """",
        ["xml/none/parquet"] = """"
            id:VARCHAR|name:VARCHAR|amount:VARCHAR|ts:VARCHAR|flag:VARCHAR
            1|Ann, "A"|12.50|2024-01-02T03:04:05|true
            2|Bob|∅|2024-02-03T04:05:06.789|false
            3|Zoé|-3.25|2024-03-04T05:06:07|true
            """",
        ["xml/none/csv"] = """"
            id,name,amount,ts,flag
            1,"Ann, ""A""",12.50,2024-01-02T03:04:05,true
            2,Bob,,2024-02-03T04:05:06.789,false
            3,Zoé,-3.25,2024-03-04T05:06:07,true
            """",
        ["xml/cross/jsonl"] = """"
            {"id":"1","name":"Ann, \u0022A\u0022","amount":"12.50","ts":"2024-01-02T03:04:05","flag":"true","label":"Ann, \u0022A\u0022#1"}
            {"id":"2","name":"Bob","amount":null,"ts":"2024-02-03T04:05:06.789","flag":"false","label":"Bob#2"}
            {"id":"3","name":"Zo\u00E9","amount":"-3.25","ts":"2024-03-04T05:06:07","flag":"true","label":"Zo\u00E9#3"}
            """",
        ["xml/cross/parquet"] = """"
            id:VARCHAR|name:VARCHAR|amount:VARCHAR|ts:VARCHAR|flag:VARCHAR|label:VARCHAR
            1|Ann, "A"|12.50|2024-01-02T03:04:05|true|Ann, "A"#1
            2|Bob|∅|2024-02-03T04:05:06.789|false|Bob#2
            3|Zoé|-3.25|2024-03-04T05:06:07|true|Zoé#3
            """",
        ["xml/cross/csv"] = """"
            id,name,amount,ts,flag,label
            1,"Ann, ""A""",12.50,2024-01-02T03:04:05,true,"Ann, ""A""#1"
            2,Bob,,2024-02-03T04:05:06.789,false,Bob#2
            3,Zoé,-3.25,2024-03-04T05:06:07,true,Zoé#3
            """",
        ["xml/self/jsonl"] = """"
            {"id":"1","name":"\u003CAnn, \u0022A\u0022\u003E","amount":"12.50","ts":"2024-01-02T03:04:05","flag":"true"}
            {"id":"2","name":"\u003CBob\u003E","amount":null,"ts":"2024-02-03T04:05:06.789","flag":"false"}
            {"id":"3","name":"\u003CZo\u00E9\u003E","amount":"-3.25","ts":"2024-03-04T05:06:07","flag":"true"}
            """",
        ["xml/self/parquet"] = """"
            id:VARCHAR|name:VARCHAR|amount:VARCHAR|ts:VARCHAR|flag:VARCHAR
            1|<Ann, "A">|12.50|2024-01-02T03:04:05|true
            2|<Bob>|∅|2024-02-03T04:05:06.789|false
            3|<Zoé>|-3.25|2024-03-04T05:06:07|true
            """",
        ["xml/self/csv"] = """"
            id,name,amount,ts,flag
            1,"<Ann, ""A"">",12.50,2024-01-02T03:04:05,true
            2,<Bob>,,2024-02-03T04:05:06.789,false
            3,<Zoé>,-3.25,2024-03-04T05:06:07,true
            """",
        ["parquet/none/jsonl"] = """"
            {"id":1,"name":"Ann, \u0022A\u0022","amount":12.50,"ts":"2024-01-02T03:04:05.0000000","flag":true}
            {"id":2,"name":"Bob","amount":null,"ts":"2024-02-03T04:05:06.7890000","flag":false}
            {"id":3,"name":"Zo\u00E9","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true}
            """",
        ["parquet/none/parquet"] = """"
            id:INTEGER|name:VARCHAR|amount:DECIMAL(10,2)|ts:TIMESTAMP|flag:BOOLEAN
            1|Ann, "A"|12.50|2024-01-02 03:04:05|true
            2|Bob|∅|2024-02-03 04:05:06.789|false
            3|Zoé|-3.25|2024-03-04 05:06:07|true
            """",
        ["parquet/none/csv"] = """"
            id,name,amount,ts,flag
            1,"Ann, ""A""",12.50,2024-01-02 03:04:05.000000,true
            2,Bob,,2024-02-03 04:05:06.789000,false
            3,Zoé,-3.25,2024-03-04 05:06:07.000000,true
            """",
        ["parquet/cross/jsonl"] = """"
            {"id":1,"name":"Ann, \u0022A\u0022","amount":12.50,"ts":"2024-01-02T03:04:05.0000000","flag":true,"label":"Ann, \u0022A\u0022#1"}
            {"id":2,"name":"Bob","amount":null,"ts":"2024-02-03T04:05:06.7890000","flag":false,"label":"Bob#2"}
            {"id":3,"name":"Zo\u00E9","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true,"label":"Zo\u00E9#3"}
            """",
        ["parquet/cross/parquet"] = """"
            id:INTEGER|name:VARCHAR|amount:DECIMAL(10,2)|ts:TIMESTAMP|flag:BOOLEAN|label:VARCHAR
            1|Ann, "A"|12.50|2024-01-02 03:04:05|true|Ann, "A"#1
            2|Bob|∅|2024-02-03 04:05:06.789|false|Bob#2
            3|Zoé|-3.25|2024-03-04 05:06:07|true|Zoé#3
            """",
        ["parquet/cross/csv"] = """"
            id,name,amount,ts,flag,label
            1,"Ann, ""A""",12.50,2024-01-02 03:04:05.000000,true,"Ann, ""A""#1"
            2,Bob,,2024-02-03 04:05:06.789000,false,Bob#2
            3,Zoé,-3.25,2024-03-04 05:06:07.000000,true,Zoé#3
            """",
        ["parquet/self/jsonl"] = """"
            {"id":1,"name":"\u003CAnn, \u0022A\u0022\u003E","amount":12.50,"ts":"2024-01-02T03:04:05.0000000","flag":true}
            {"id":2,"name":"\u003CBob\u003E","amount":null,"ts":"2024-02-03T04:05:06.7890000","flag":false}
            {"id":3,"name":"\u003CZo\u00E9\u003E","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true}
            """",
        ["parquet/self/parquet"] = """"
            id:INTEGER|name:VARCHAR|amount:DECIMAL(10,2)|ts:TIMESTAMP|flag:BOOLEAN
            1|<Ann, "A">|12.50|2024-01-02 03:04:05|true
            2|<Bob>|∅|2024-02-03 04:05:06.789|false
            3|<Zoé>|-3.25|2024-03-04 05:06:07|true
            """",
        ["parquet/self/csv"] = """"
            id,name,amount,ts,flag
            1,"<Ann, ""A"">",12.50,2024-01-02 03:04:05.000000,true
            2,<Bob>,,2024-02-03 04:05:06.789000,false
            3,<Zoé>,-3.25,2024-03-04 05:06:07.000000,true
            """",
        ["sqlite/none/jsonl"] = """"
            {"id":1,"name":"Ann, \u0022A\u0022","amount":12.5,"ts":"2024-01-02 03:04:05","flag":1}
            {"id":2,"name":"Bob","amount":null,"ts":"2024-02-03 04:05:06.789","flag":0}
            {"id":3,"name":"Zo\u00E9","amount":-3.25,"ts":"2024-03-04 05:06:07","flag":1}
            """",
        ["sqlite/none/parquet"] = """"
            id:BIGINT|name:VARCHAR|amount:DOUBLE|ts:VARCHAR|flag:BIGINT
            1|Ann, "A"|12.5|2024-01-02 03:04:05|1
            2|Bob|∅|2024-02-03 04:05:06.789|0
            3|Zoé|-3.25|2024-03-04 05:06:07|1
            """",
        ["sqlite/none/csv"] = """"
            id,name,amount,ts,flag
            1,"Ann, ""A""",12.5,2024-01-02 03:04:05,1
            2,Bob,,2024-02-03 04:05:06.789,0
            3,Zoé,-3.25,2024-03-04 05:06:07,1
            """",
        ["sqlite/cross/jsonl"] = """"
            {"id":1,"name":"Ann, \u0022A\u0022","amount":12.5,"ts":"2024-01-02 03:04:05","flag":1,"label":"Ann, \u0022A\u0022#1"}
            {"id":2,"name":"Bob","amount":null,"ts":"2024-02-03 04:05:06.789","flag":0,"label":"Bob#2"}
            {"id":3,"name":"Zo\u00E9","amount":-3.25,"ts":"2024-03-04 05:06:07","flag":1,"label":"Zo\u00E9#3"}
            """",
        ["sqlite/cross/parquet"] = """"
            id:BIGINT|name:VARCHAR|amount:DOUBLE|ts:VARCHAR|flag:BIGINT|label:VARCHAR
            1|Ann, "A"|12.5|2024-01-02 03:04:05|1|Ann, "A"#1
            2|Bob|∅|2024-02-03 04:05:06.789|0|Bob#2
            3|Zoé|-3.25|2024-03-04 05:06:07|1|Zoé#3
            """",
        ["sqlite/cross/csv"] = """"
            id,name,amount,ts,flag,label
            1,"Ann, ""A""",12.5,2024-01-02 03:04:05,1,"Ann, ""A""#1"
            2,Bob,,2024-02-03 04:05:06.789,0,Bob#2
            3,Zoé,-3.25,2024-03-04 05:06:07,1,Zoé#3
            """",
        ["sqlite/self/jsonl"] = """"
            {"id":1,"name":"\u003CAnn, \u0022A\u0022\u003E","amount":12.5,"ts":"2024-01-02 03:04:05","flag":1}
            {"id":2,"name":"\u003CBob\u003E","amount":null,"ts":"2024-02-03 04:05:06.789","flag":0}
            {"id":3,"name":"\u003CZo\u00E9\u003E","amount":-3.25,"ts":"2024-03-04 05:06:07","flag":1}
            """",
        ["sqlite/self/parquet"] = """"
            id:BIGINT|name:VARCHAR|amount:DOUBLE|ts:VARCHAR|flag:BIGINT
            1|<Ann, "A">|12.5|2024-01-02 03:04:05|1
            2|<Bob>|∅|2024-02-03 04:05:06.789|0
            3|<Zoé>|-3.25|2024-03-04 05:06:07|1
            """",
        ["sqlite/self/csv"] = """"
            id,name,amount,ts,flag
            1,"<Ann, ""A"">",12.5,2024-01-02 03:04:05,1
            2,<Bob>,,2024-02-03 04:05:06.789,0
            3,<Zoé>,-3.25,2024-03-04 05:06:07,1
            """",
        ["duck/none/jsonl"] = """"
            {"id":1,"name":"Ann, \u0022A\u0022","amount":12.50,"ts":"2024-01-02T03:04:05.0000000","flag":true}
            {"id":2,"name":"Bob","amount":null,"ts":"2024-02-03T04:05:06.7890000","flag":false}
            {"id":3,"name":"Zo\u00E9","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true}
            """",
        ["duck/none/parquet"] = """"
            id:INTEGER|name:VARCHAR|amount:DECIMAL(10,2)|ts:TIMESTAMP|flag:BOOLEAN
            1|Ann, "A"|12.50|2024-01-02 03:04:05|true
            2|Bob|∅|2024-02-03 04:05:06.789|false
            3|Zoé|-3.25|2024-03-04 05:06:07|true
            """",
        ["duck/none/csv"] = """"
            id,name,amount,ts,flag
            1,"Ann, ""A""",12.50,2024-01-02 03:04:05.000000,true
            2,Bob,,2024-02-03 04:05:06.789000,false
            3,Zoé,-3.25,2024-03-04 05:06:07.000000,true
            """",
        ["duck/cross/jsonl"] = """"
            {"id":1,"name":"Ann, \u0022A\u0022","amount":12.50,"ts":"2024-01-02T03:04:05.0000000","flag":true,"label":"Ann, \u0022A\u0022#1"}
            {"id":2,"name":"Bob","amount":null,"ts":"2024-02-03T04:05:06.7890000","flag":false,"label":"Bob#2"}
            {"id":3,"name":"Zo\u00E9","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true,"label":"Zo\u00E9#3"}
            """",
        ["duck/cross/parquet"] = """"
            id:INTEGER|name:VARCHAR|amount:DECIMAL(10,2)|ts:TIMESTAMP|flag:BOOLEAN|label:VARCHAR
            1|Ann, "A"|12.50|2024-01-02 03:04:05|true|Ann, "A"#1
            2|Bob|∅|2024-02-03 04:05:06.789|false|Bob#2
            3|Zoé|-3.25|2024-03-04 05:06:07|true|Zoé#3
            """",
        ["duck/cross/csv"] = """"
            id,name,amount,ts,flag,label
            1,"Ann, ""A""",12.50,2024-01-02 03:04:05.000000,true,"Ann, ""A""#1"
            2,Bob,,2024-02-03 04:05:06.789000,false,Bob#2
            3,Zoé,-3.25,2024-03-04 05:06:07.000000,true,Zoé#3
            """",
        ["duck/self/jsonl"] = """"
            {"id":1,"name":"\u003CAnn, \u0022A\u0022\u003E","amount":12.50,"ts":"2024-01-02T03:04:05.0000000","flag":true}
            {"id":2,"name":"\u003CBob\u003E","amount":null,"ts":"2024-02-03T04:05:06.7890000","flag":false}
            {"id":3,"name":"\u003CZo\u00E9\u003E","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true}
            """",
        ["duck/self/parquet"] = """"
            id:INTEGER|name:VARCHAR|amount:DECIMAL(10,2)|ts:TIMESTAMP|flag:BOOLEAN
            1|<Ann, "A">|12.50|2024-01-02 03:04:05|true
            2|<Bob>|∅|2024-02-03 04:05:06.789|false
            3|<Zoé>|-3.25|2024-03-04 05:06:07|true
            """",
        ["duck/self/csv"] = """"
            id,name,amount,ts,flag
            1,"<Ann, ""A"">",12.50,2024-01-02 03:04:05.000000,true
            2,<Bob>,,2024-02-03 04:05:06.789000,false
            3,<Zoé>,-3.25,2024-03-04 05:06:07.000000,true
            """",
        ["channel/none/jsonl"] = """"
            {"id":1,"name":"Ann, \u0022A\u0022","amount":12.50,"ts":"2024-01-02T03:04:05.0000000","flag":true}
            {"id":2,"name":"Bob","amount":null,"ts":"2024-02-03T04:05:06.7890000","flag":false}
            {"id":3,"name":"Zo\u00E9","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true}
            """",
        ["channel/none/parquet"] = """"
            id:INTEGER|name:VARCHAR|amount:DECIMAL(10,2)|ts:TIMESTAMP|flag:BOOLEAN
            1|Ann, "A"|12.50|2024-01-02 03:04:05|true
            2|Bob|∅|2024-02-03 04:05:06.789|false
            3|Zoé|-3.25|2024-03-04 05:06:07|true
            """",
        ["channel/none/csv"] = """"
            id,name,amount,ts,flag
            1,"Ann, ""A""",12.50,2024-01-02 03:04:05.000000,true
            2,Bob,,2024-02-03 04:05:06.789000,false
            3,Zoé,-3.25,2024-03-04 05:06:07.000000,true
            """",
        ["channel/cross/jsonl"] = """"
            {"id":1,"name":"Ann, \u0022A\u0022","amount":12.50,"ts":"2024-01-02T03:04:05.0000000","flag":true,"label":"Ann, \u0022A\u0022#1"}
            {"id":2,"name":"Bob","amount":null,"ts":"2024-02-03T04:05:06.7890000","flag":false,"label":"Bob#2"}
            {"id":3,"name":"Zo\u00E9","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true,"label":"Zo\u00E9#3"}
            """",
        ["channel/cross/parquet"] = """"
            id:INTEGER|name:VARCHAR|amount:DECIMAL(10,2)|ts:TIMESTAMP|flag:BOOLEAN|label:VARCHAR
            1|Ann, "A"|12.50|2024-01-02 03:04:05|true|Ann, "A"#1
            2|Bob|∅|2024-02-03 04:05:06.789|false|Bob#2
            3|Zoé|-3.25|2024-03-04 05:06:07|true|Zoé#3
            """",
        ["channel/cross/csv"] = """"
            id,name,amount,ts,flag,label
            1,"Ann, ""A""",12.50,2024-01-02 03:04:05.000000,true,"Ann, ""A""#1"
            2,Bob,,2024-02-03 04:05:06.789000,false,Bob#2
            3,Zoé,-3.25,2024-03-04 05:06:07.000000,true,Zoé#3
            """",
        ["channel/self/jsonl"] = """"
            {"id":1,"name":"\u003CAnn, \u0022A\u0022\u003E","amount":12.50,"ts":"2024-01-02T03:04:05.0000000","flag":true}
            {"id":2,"name":"\u003CBob\u003E","amount":null,"ts":"2024-02-03T04:05:06.7890000","flag":false}
            {"id":3,"name":"\u003CZo\u00E9\u003E","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true}
            """",
        ["channel/self/parquet"] = """"
            id:INTEGER|name:VARCHAR|amount:DECIMAL(10,2)|ts:TIMESTAMP|flag:BOOLEAN
            1|<Ann, "A">|12.50|2024-01-02 03:04:05|true
            2|<Bob>|∅|2024-02-03 04:05:06.789|false
            3|<Zoé>|-3.25|2024-03-04 05:06:07|true
            """",
        ["channel/self/csv"] = """"
            id,name,amount,ts,flag
            1,"<Ann, ""A"">",12.50,2024-01-02 03:04:05.000000,true
            2,<Bob>,,2024-02-03 04:05:06.789000,false
            3,<Zoé>,-3.25,2024-03-04 05:06:07.000000,true
            """",
        ["sql/none/jsonl"] = """"
            {"id":1,"name":"Ann, \u0022A\u0022","amount":12.50,"ts":"2024-01-02T03:04:05.0000000","flag":true}
            {"id":2,"name":"Bob","amount":null,"ts":"2024-02-03T04:05:06.7890000","flag":false}
            {"id":3,"name":"Zo\u00E9","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true}
            """",
        ["sql/none/parquet"] = """"
            id:INTEGER|name:VARCHAR|amount:DECIMAL(10,2)|ts:TIMESTAMP|flag:BOOLEAN
            1|Ann, "A"|12.50|2024-01-02 03:04:05|true
            2|Bob|∅|2024-02-03 04:05:06.789|false
            3|Zoé|-3.25|2024-03-04 05:06:07|true
            """",
        ["sql/none/csv"] = """"
            id,name,amount,ts,flag
            1,"Ann, ""A""",12.50,2024-01-02 03:04:05.000000,true
            2,Bob,,2024-02-03 04:05:06.789000,false
            3,Zoé,-3.25,2024-03-04 05:06:07.000000,true
            """",
        ["sql/cross/jsonl"] = """"
            {"id":1,"name":"Ann, \u0022A\u0022","amount":12.50,"ts":"2024-01-02T03:04:05.0000000","flag":true,"label":"Ann, \u0022A\u0022#1"}
            {"id":2,"name":"Bob","amount":null,"ts":"2024-02-03T04:05:06.7890000","flag":false,"label":"Bob#2"}
            {"id":3,"name":"Zo\u00E9","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true,"label":"Zo\u00E9#3"}
            """",
        ["sql/cross/parquet"] = """"
            id:INTEGER|name:VARCHAR|amount:DECIMAL(10,2)|ts:TIMESTAMP|flag:BOOLEAN|label:VARCHAR
            1|Ann, "A"|12.50|2024-01-02 03:04:05|true|Ann, "A"#1
            2|Bob|∅|2024-02-03 04:05:06.789|false|Bob#2
            3|Zoé|-3.25|2024-03-04 05:06:07|true|Zoé#3
            """",
        ["sql/cross/csv"] = """"
            id,name,amount,ts,flag,label
            1,"Ann, ""A""",12.50,2024-01-02 03:04:05.000000,true,"Ann, ""A""#1"
            2,Bob,,2024-02-03 04:05:06.789000,false,Bob#2
            3,Zoé,-3.25,2024-03-04 05:06:07.000000,true,Zoé#3
            """",
        ["sql/self/jsonl"] = """"
            {"id":1,"name":"\u003CAnn, \u0022A\u0022\u003E","amount":12.50,"ts":"2024-01-02T03:04:05.0000000","flag":true}
            {"id":2,"name":"\u003CBob\u003E","amount":null,"ts":"2024-02-03T04:05:06.7890000","flag":false}
            {"id":3,"name":"\u003CZo\u00E9\u003E","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true}
            """",
        ["sql/self/parquet"] = """"
            id:INTEGER|name:VARCHAR|amount:DECIMAL(10,2)|ts:TIMESTAMP|flag:BOOLEAN
            1|<Ann, "A">|12.50|2024-01-02 03:04:05|true
            2|<Bob>|∅|2024-02-03 04:05:06.789|false
            3|<Zoé>|-3.25|2024-03-04 05:06:07|true
            """",
        ["sql/self/csv"] = """"
            id,name,amount,ts,flag
            1,"<Ann, ""A"">",12.50,2024-01-02 03:04:05.000000,true
            2,<Bob>,,2024-02-03 04:05:06.789000,false
            3,<Zoé>,-3.25,2024-03-04 05:06:07.000000,true
            """",
        ["generate/none/jsonl"] = """"
            {"GenerateIndex":0}
            {"GenerateIndex":1}
            {"GenerateIndex":2}
            """",
        ["generate/none/parquet"] = """"
            GenerateIndex:BIGINT
            0
            1
            2
            """",
        ["generate/none/csv"] = """"
            GenerateIndex
            0
            1
            2
            """",
        ["generate/cross/jsonl"] = """"
            {"GenerateIndex":0,"label":"#0"}
            {"GenerateIndex":1,"label":"#1"}
            {"GenerateIndex":2,"label":"#2"}
            """",
        ["generate/cross/parquet"] = """"
            GenerateIndex:BIGINT|label:VARCHAR
            0|#0
            1|#1
            2|#2
            """",
        ["generate/cross/csv"] = """"
            GenerateIndex,label
            0,#0
            1,#1
            2,#2
            """",
        ["generate/self/jsonl"] = """"
            {"GenerateIndex":"\u003C0\u003E"}
            {"GenerateIndex":"\u003C1\u003E"}
            {"GenerateIndex":"\u003C2\u003E"}
            """",
        ["generate/self/parquet"] = """"
            GenerateIndex:VARCHAR
            <0>
            <1>
            <2>
            """",
        ["generate/self/csv"] = """"
            GenerateIndex
            <0>
            <1>
            <2>
            """",
        ["step/format-cross/jsonl"] = """"
            {"id":1,"name":"Ann, \u0022A\u0022","amount":12.50,"ts":"2024-01-02T03:04:05.0000000","flag":true,"label":"Ann, \u0022A\u0022#1"}
            {"id":2,"name":"Bob","amount":null,"ts":"2024-02-03T04:05:06.7890000","flag":false,"label":"Bob#2"}
            {"id":3,"name":"Zo\u00E9","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true,"label":"Zo\u00E9#3"}
            """",
        ["step/format-cross/parquet"] = """"
            id:INTEGER|name:VARCHAR|amount:DECIMAL(10,2)|ts:TIMESTAMP|flag:BOOLEAN|label:VARCHAR
            1|Ann, "A"|12.50|2024-01-02 03:04:05|true|Ann, "A"#1
            2|Bob|∅|2024-02-03 04:05:06.789|false|Bob#2
            3|Zoé|-3.25|2024-03-04 05:06:07|true|Zoé#3
            """",
        ["step/format-cross/csv"] = """"
            id,name,amount,ts,flag,label
            1,"Ann, ""A""",12.50,2024-01-02 03:04:05.000000,true,"Ann, ""A""#1"
            2,Bob,,2024-02-03 04:05:06.789000,false,Bob#2
            3,Zoé,-3.25,2024-03-04 05:06:07.000000,true,Zoé#3
            """",
        ["step/format-cross-chain/jsonl"] = """"
            {"id":1,"name":"Ann, \u0022A\u0022","amount":12.50,"ts":"2024-01-02T03:04:05.0000000","flag":true,"label":"Ann, \u0022A\u0022#1","tag":"[Ann, \u0022A\u0022#1]"}
            {"id":2,"name":"Bob","amount":null,"ts":"2024-02-03T04:05:06.7890000","flag":false,"label":"Bob#2","tag":"[Bob#2]"}
            {"id":3,"name":"Zo\u00E9","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true,"label":"Zo\u00E9#3","tag":"[Zo\u00E9#3]"}
            """",
        ["step/format-cross-chain/parquet"] = """"
            id:INTEGER|name:VARCHAR|amount:DECIMAL(10,2)|ts:TIMESTAMP|flag:BOOLEAN|label:VARCHAR|tag:VARCHAR
            1|Ann, "A"|12.50|2024-01-02 03:04:05|true|Ann, "A"#1|[Ann, "A"#1]
            2|Bob|∅|2024-02-03 04:05:06.789|false|Bob#2|[Bob#2]
            3|Zoé|-3.25|2024-03-04 05:06:07|true|Zoé#3|[Zoé#3]
            """",
        ["step/format-cross-chain/csv"] = """"
            id,name,amount,ts,flag,label,tag
            1,"Ann, ""A""",12.50,2024-01-02 03:04:05.000000,true,"Ann, ""A""#1","[Ann, ""A""#1]"
            2,Bob,,2024-02-03 04:05:06.789000,false,Bob#2,[Bob#2]
            3,Zoé,-3.25,2024-03-04 05:06:07.000000,true,Zoé#3,[Zoé#3]
            """",
        ["step/format-self/jsonl"] = """"
            {"id":1,"name":"\u003CAnn, \u0022A\u0022\u003E","amount":12.50,"ts":"2024-01-02T03:04:05.0000000","flag":true}
            {"id":2,"name":"\u003CBob\u003E","amount":null,"ts":"2024-02-03T04:05:06.7890000","flag":false}
            {"id":3,"name":"\u003CZo\u00E9\u003E","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true}
            """",
        ["step/format-self/parquet"] = """"
            id:INTEGER|name:VARCHAR|amount:DECIMAL(10,2)|ts:TIMESTAMP|flag:BOOLEAN
            1|<Ann, "A">|12.50|2024-01-02 03:04:05|true
            2|<Bob>|∅|2024-02-03 04:05:06.789|false
            3|<Zoé>|-3.25|2024-03-04 05:06:07|true
            """",
        ["step/format-self/csv"] = """"
            id,name,amount,ts,flag
            1,"<Ann, ""A"">",12.50,2024-01-02 03:04:05.000000,true
            2,<Bob>,,2024-02-03 04:05:06.789000,false
            3,<Zoé>,-3.25,2024-03-04 05:06:07.000000,true
            """",
        ["step/format-skip-null/jsonl"] = """"
            {"id":1,"name":"Ann, \u0022A\u0022","amount":12.50,"ts":"2024-01-02T03:04:05.0000000","flag":true,"note":"12.5/12.50"}
            {"id":2,"name":"Bob","amount":null,"ts":"2024-02-03T04:05:06.7890000","flag":false,"note":null}
            {"id":3,"name":"Zo\u00E9","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true,"note":"-3.3/-3.25"}
            """",
        ["step/format-skip-null/parquet"] = """"
            id:INTEGER|name:VARCHAR|amount:DECIMAL(10,2)|ts:TIMESTAMP|flag:BOOLEAN|note:VARCHAR
            1|Ann, "A"|12.50|2024-01-02 03:04:05|true|12.5/12.50
            2|Bob|∅|2024-02-03 04:05:06.789|false|∅
            3|Zoé|-3.25|2024-03-04 05:06:07|true|-3.3/-3.25
            """",
        ["step/format-skip-null/csv"] = """"
            id,name,amount,ts,flag,note
            1,"Ann, ""A""",12.50,2024-01-02 03:04:05.000000,true,12.5/12.50
            2,Bob,,2024-02-03 04:05:06.789000,false,
            3,Zoé,-3.25,2024-03-04 05:06:07.000000,true,-3.3/-3.25
            """",
        ["step/filter/jsonl"] = """"
            {"id":1,"name":"Ann, \u0022A\u0022","amount":12.50,"ts":"2024-01-02T03:04:05.0000000","flag":true}
            {"id":3,"name":"Zo\u00E9","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true}
            """",
        ["step/filter/parquet"] = """"
            id:INTEGER|name:VARCHAR|amount:DECIMAL(10,2)|ts:TIMESTAMP|flag:BOOLEAN
            1|Ann, "A"|12.50|2024-01-02 03:04:05|true
            3|Zoé|-3.25|2024-03-04 05:06:07|true
            """",
        ["step/filter/csv"] = """"
            id,name,amount,ts,flag
            1,"Ann, ""A""",12.50,2024-01-02 03:04:05.000000,true
            3,Zoé,-3.25,2024-03-04 05:06:07.000000,true
            """",
        ["step/filter-script/jsonl"] = """"
            {"id":1,"name":"Ann, \u0022A\u0022","amount":12.50,"ts":"2024-01-02T03:04:05.0000000","flag":true}
            {"id":2,"name":"Bob","amount":null,"ts":"2024-02-03T04:05:06.7890000","flag":false}
            """",
        ["step/filter-script/parquet"] = """"
            id:INTEGER|name:VARCHAR|amount:DECIMAL(10,2)|ts:TIMESTAMP|flag:BOOLEAN
            1|Ann, "A"|12.50|2024-01-02 03:04:05|true
            2|Bob|∅|2024-02-03 04:05:06.789|false
            """",
        ["step/filter-script/csv"] = """"
            id,name,amount,ts,flag
            1,"Ann, ""A""",12.50,2024-01-02 03:04:05.000000,true
            2,Bob,,2024-02-03 04:05:06.789000,false
            """",
        ["step/compute/jsonl"] = """"
            {"id":1,"name":"ANN, \u0022A\u0022","amount":12.50,"ts":"2024-01-02T03:04:05.0000000","flag":true,"total":"2"}
            {"id":2,"name":"BOB","amount":null,"ts":"2024-02-03T04:05:06.7890000","flag":false,"total":"4"}
            {"id":3,"name":"ZO\u00C9","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true,"total":"6"}
            """",
        ["step/compute/parquet"] = """"
            id:INTEGER|name:VARCHAR|amount:DECIMAL(10,2)|ts:TIMESTAMP|flag:BOOLEAN|total:VARCHAR
            1|ANN, "A"|12.50|2024-01-02 03:04:05|true|2
            2|BOB|∅|2024-02-03 04:05:06.789|false|4
            3|ZOÉ|-3.25|2024-03-04 05:06:07|true|6
            """",
        ["step/compute/csv"] = """"
            id,name,amount,ts,flag,total
            1,"ANN, ""A""",12.50,2024-01-02 03:04:05.000000,true,2
            2,BOB,,2024-02-03 04:05:06.789000,false,4
            3,ZOÉ,-3.25,2024-03-04 05:06:07.000000,true,6
            """",
        ["step/compute-typed/jsonl"] = """"
            {"id":1,"name":"Ann, \u0022A\u0022","amount":12.50,"ts":"2024-01-02T03:04:05.0000000","flag":true,"total":2}
            {"id":2,"name":"Bob","amount":null,"ts":"2024-02-03T04:05:06.7890000","flag":false,"total":4}
            {"id":3,"name":"Zo\u00E9","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true,"total":6}
            """",
        ["step/compute-typed/parquet"] = """"
            id:INTEGER|name:VARCHAR|amount:DECIMAL(10,2)|ts:TIMESTAMP|flag:BOOLEAN|total:INTEGER
            1|Ann, "A"|12.50|2024-01-02 03:04:05|true|2
            2|Bob|∅|2024-02-03 04:05:06.789|false|4
            3|Zoé|-3.25|2024-03-04 05:06:07|true|6
            """",
        ["step/compute-typed/csv"] = """"
            id,name,amount,ts,flag,total
            1,"Ann, ""A""",12.50,2024-01-02 03:04:05.000000,true,2
            2,Bob,,2024-02-03 04:05:06.789000,false,4
            3,Zoé,-3.25,2024-03-04 05:06:07.000000,true,6
            """",
        ["step/expand/jsonl"] = """"
            {"id":1,"name":"Ann, \u0022A\u0022","amount":12.50,"ts":"2024-01-02T03:04:05.0000000","flag":true}
            {"id":11,"name":"Ann, \u0022A\u0022","amount":12.50,"ts":"2024-01-02T03:04:05.0000000","flag":true}
            {"id":2,"name":"Bob","amount":null,"ts":"2024-02-03T04:05:06.7890000","flag":false}
            {"id":12,"name":"Bob","amount":null,"ts":"2024-02-03T04:05:06.7890000","flag":false}
            {"id":3,"name":"Zo\u00E9","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true}
            {"id":13,"name":"Zo\u00E9","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true}
            """",
        ["step/expand/parquet"] = """"
            id:INTEGER|name:VARCHAR|amount:DECIMAL(10,2)|ts:TIMESTAMP|flag:BOOLEAN
            1|Ann, "A"|12.50|2024-01-02 03:04:05|true
            11|Ann, "A"|12.50|2024-01-02 03:04:05|true
            2|Bob|∅|2024-02-03 04:05:06.789|false
            12|Bob|∅|2024-02-03 04:05:06.789|false
            3|Zoé|-3.25|2024-03-04 05:06:07|true
            13|Zoé|-3.25|2024-03-04 05:06:07|true
            """",
        ["step/expand/csv"] = """"
            id,name,amount,ts,flag
            1,"Ann, ""A""",12.50,2024-01-02 03:04:05.000000,true
            11,"Ann, ""A""",12.50,2024-01-02 03:04:05.000000,true
            2,Bob,,2024-02-03 04:05:06.789000,false
            12,Bob,,2024-02-03 04:05:06.789000,false
            3,Zoé,-3.25,2024-03-04 05:06:07.000000,true
            13,Zoé,-3.25,2024-03-04 05:06:07.000000,true
            """",
        ["step/window/jsonl"] = """"
            {"id":1,"name":"Ann, \u0022A\u0022!2","amount":12.5,"ts":"2024-01-02T03:04:05.0000000","flag":true}
            {"id":2,"name":"Bob!2","amount":null,"ts":"2024-02-03T04:05:06.7890000","flag":false}
            {"id":3,"name":"Zo\u00E9!1","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true}
            """",
        ["step/window/parquet"] = """"
            id:INTEGER|name:VARCHAR|amount:DECIMAL(38,18)|ts:TIMESTAMP|flag:BOOLEAN
            1|Ann, "A"!2|12.500000000000000000|2024-01-02 03:04:05|true
            2|Bob!2|∅|2024-02-03 04:05:06.789|false
            3|Zoé!1|-3.250000000000000000|2024-03-04 05:06:07|true
            """",
        ["step/window/csv"] = """"
            id,name,amount,ts,flag
            1,"Ann, ""A""!2",12.5,2024-01-02 03:04:05.000000,true
            2,Bob!2,,2024-02-03 04:05:06.789000,false
            3,Zoé!1,-3.25,2024-03-04 05:06:07.000000,true
            """",
        ["step/format-cross-then-filter/jsonl"] = """"
            {"id":3,"name":"Zo\u00E9","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true,"label":"Zo\u00E9#3"}
            """",
        ["step/format-cross-then-filter/parquet"] = """"
            id:INTEGER|name:VARCHAR|amount:DECIMAL(10,2)|ts:TIMESTAMP|flag:BOOLEAN|label:VARCHAR
            3|Zoé|-3.25|2024-03-04 05:06:07|true|Zoé#3
            """",
        ["step/format-cross-then-filter/csv"] = """"
            id,name,amount,ts,flag,label
            3,Zoé,-3.25,2024-03-04 05:06:07.000000,true,Zoé#3
            """",
        ["step/format-cross-then-compute/jsonl"] = """"
            {"id":1,"name":"Ann, \u0022A\u0022","amount":12.50,"ts":"2024-01-02T03:04:05.0000000","flag":true,"label":"Ann, \u0022A\u0022#1","total":"Ann, \u0022A\u0022#1!"}
            {"id":2,"name":"Bob","amount":null,"ts":"2024-02-03T04:05:06.7890000","flag":false,"label":"Bob#2","total":"Bob#2!"}
            {"id":3,"name":"Zo\u00E9","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true,"label":"Zo\u00E9#3","total":"Zo\u00E9#3!"}
            """",
        ["step/format-cross-then-compute/parquet"] = """"
            id:INTEGER|name:VARCHAR|amount:DECIMAL(10,2)|ts:TIMESTAMP|flag:BOOLEAN|label:VARCHAR|total:VARCHAR
            1|Ann, "A"|12.50|2024-01-02 03:04:05|true|Ann, "A"#1|Ann, "A"#1!
            2|Bob|∅|2024-02-03 04:05:06.789|false|Bob#2|Bob#2!
            3|Zoé|-3.25|2024-03-04 05:06:07|true|Zoé#3|Zoé#3!
            """",
        ["step/format-cross-then-compute/csv"] = """"
            id,name,amount,ts,flag,label,total
            1,"Ann, ""A""",12.50,2024-01-02 03:04:05.000000,true,"Ann, ""A""#1","Ann, ""A""#1!"
            2,Bob,,2024-02-03 04:05:06.789000,false,Bob#2,Bob#2!
            3,Zoé,-3.25,2024-03-04 05:06:07.000000,true,Zoé#3,Zoé#3!
            """",
        ["step/format-cross-then-expand/jsonl"] = """"
            {"id":1,"name":"Ann, \u0022A\u0022","amount":12.50,"ts":"2024-01-02T03:04:05.0000000","flag":true,"label":"Ann, \u0022A\u0022#1"}
            {"id":1,"name":"Ann, \u0022A\u0022","amount":12.50,"ts":"2024-01-02T03:04:05.0000000","flag":true,"label":"Ann, \u0022A\u0022#1\u002B"}
            {"id":2,"name":"Bob","amount":null,"ts":"2024-02-03T04:05:06.7890000","flag":false,"label":"Bob#2"}
            {"id":2,"name":"Bob","amount":null,"ts":"2024-02-03T04:05:06.7890000","flag":false,"label":"Bob#2\u002B"}
            {"id":3,"name":"Zo\u00E9","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true,"label":"Zo\u00E9#3"}
            {"id":3,"name":"Zo\u00E9","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true,"label":"Zo\u00E9#3\u002B"}
            """",
        ["step/format-cross-then-expand/parquet"] = """"
            id:INTEGER|name:VARCHAR|amount:DECIMAL(10,2)|ts:TIMESTAMP|flag:BOOLEAN|label:VARCHAR
            1|Ann, "A"|12.50|2024-01-02 03:04:05|true|Ann, "A"#1
            1|Ann, "A"|12.50|2024-01-02 03:04:05|true|Ann, "A"#1+
            2|Bob|∅|2024-02-03 04:05:06.789|false|Bob#2
            2|Bob|∅|2024-02-03 04:05:06.789|false|Bob#2+
            3|Zoé|-3.25|2024-03-04 05:06:07|true|Zoé#3
            3|Zoé|-3.25|2024-03-04 05:06:07|true|Zoé#3+
            """",
        ["step/format-cross-then-expand/csv"] = """"
            id,name,amount,ts,flag,label
            1,"Ann, ""A""",12.50,2024-01-02 03:04:05.000000,true,"Ann, ""A""#1"
            1,"Ann, ""A""",12.50,2024-01-02 03:04:05.000000,true,"Ann, ""A""#1+"
            2,Bob,,2024-02-03 04:05:06.789000,false,Bob#2
            2,Bob,,2024-02-03 04:05:06.789000,false,Bob#2+
            3,Zoé,-3.25,2024-03-04 05:06:07.000000,true,Zoé#3
            3,Zoé,-3.25,2024-03-04 05:06:07.000000,true,Zoé#3+
            """",
        ["step/format-cross-then-window/jsonl"] = """"
            {"id":1,"name":"Ann, \u0022A\u0022","amount":12.5,"ts":"2024-01-02T03:04:05.0000000","flag":true,"label":"Ann, \u0022A\u0022#1/2"}
            {"id":2,"name":"Bob","amount":null,"ts":"2024-02-03T04:05:06.7890000","flag":false,"label":"Bob#2/2"}
            {"id":3,"name":"Zo\u00E9","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true,"label":"Zo\u00E9#3/1"}
            """",
        ["step/format-cross-then-window/parquet"] = """"
            id:INTEGER|name:VARCHAR|amount:DECIMAL(38,18)|ts:TIMESTAMP|flag:BOOLEAN|label:VARCHAR
            1|Ann, "A"|12.500000000000000000|2024-01-02 03:04:05|true|Ann, "A"#1/2
            2|Bob|∅|2024-02-03 04:05:06.789|false|Bob#2/2
            3|Zoé|-3.250000000000000000|2024-03-04 05:06:07|true|Zoé#3/1
            """",
        ["step/format-cross-then-window/csv"] = """"
            id,name,amount,ts,flag,label
            1,"Ann, ""A""",12.5,2024-01-02 03:04:05.000000,true,"Ann, ""A""#1/2"
            2,Bob,,2024-02-03 04:05:06.789000,false,Bob#2/2
            3,Zoé,-3.25,2024-03-04 05:06:07.000000,true,Zoé#3/1
            """",
        ["step/compute-then-format-cross/jsonl"] = """"
            {"id":1,"name":"Ann, \u0022A\u0022","amount":12.50,"ts":"2024-01-02T03:04:05.0000000","flag":true,"total":"2","label":"2@Ann, \u0022A\u0022"}
            {"id":2,"name":"Bob","amount":null,"ts":"2024-02-03T04:05:06.7890000","flag":false,"total":"4","label":"4@Bob"}
            {"id":3,"name":"Zo\u00E9","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true,"total":"6","label":"6@Zo\u00E9"}
            """",
        ["step/compute-then-format-cross/parquet"] = """"
            id:INTEGER|name:VARCHAR|amount:DECIMAL(10,2)|ts:TIMESTAMP|flag:BOOLEAN|total:VARCHAR|label:VARCHAR
            1|Ann, "A"|12.50|2024-01-02 03:04:05|true|2|2@Ann, "A"
            2|Bob|∅|2024-02-03 04:05:06.789|false|4|4@Bob
            3|Zoé|-3.25|2024-03-04 05:06:07|true|6|6@Zoé
            """",
        ["step/compute-then-format-cross/csv"] = """"
            id,name,amount,ts,flag,total,label
            1,"Ann, ""A""",12.50,2024-01-02 03:04:05.000000,true,2,"2@Ann, ""A"""
            2,Bob,,2024-02-03 04:05:06.789000,false,4,4@Bob
            3,Zoé,-3.25,2024-03-04 05:06:07.000000,true,6,6@Zoé
            """",
        ["step/format-cross-then-format-self/jsonl"] = """"
            {"id":1,"name":"\u003CAnn, \u0022A\u0022\u003E","amount":12.50,"ts":"2024-01-02T03:04:05.0000000","flag":true,"label":"\u003CAnn, \u0022A\u0022\u003E#1"}
            {"id":2,"name":"\u003CBob\u003E","amount":null,"ts":"2024-02-03T04:05:06.7890000","flag":false,"label":"\u003CBob\u003E#2"}
            {"id":3,"name":"\u003CZo\u00E9\u003E","amount":-3.25,"ts":"2024-03-04T05:06:07.0000000","flag":true,"label":"\u003CZo\u00E9\u003E#3"}
            """",
        ["step/format-cross-then-format-self/parquet"] = """"
            id:INTEGER|name:VARCHAR|amount:DECIMAL(10,2)|ts:TIMESTAMP|flag:BOOLEAN|label:VARCHAR
            1|<Ann, "A">|12.50|2024-01-02 03:04:05|true|<Ann, "A">#1
            2|<Bob>|∅|2024-02-03 04:05:06.789|false|<Bob>#2
            3|<Zoé>|-3.25|2024-03-04 05:06:07|true|<Zoé>#3
            """",
        ["step/format-cross-then-format-self/csv"] = """"
            id,name,amount,ts,flag,label
            1,"<Ann, ""A"">",12.50,2024-01-02 03:04:05.000000,true,"<Ann, ""A"">#1"
            2,<Bob>,,2024-02-03 04:05:06.789000,false,<Bob>#2
            3,<Zoé>,-3.25,2024-03-04 05:06:07.000000,true,<Zoé>#3
            """",
    };
}
