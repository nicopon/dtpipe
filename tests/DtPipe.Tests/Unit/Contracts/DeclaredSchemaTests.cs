using System.Text.Json;
using Apache.Arrow;
using Apache.Arrow.Types;
using DtPipe.Contracts;
using Microsoft.Data.Sqlite;
using Xunit;

namespace DtPipe.Tests.Unit.Contracts;

/// <summary>
/// A schema a branch declares for its source (<c>--schema-load</c>): the engine holds every source to it before the
/// first row, and a reader that infers its types reads under it instead.
/// </summary>
[Collection("console-serial")]
public sealed class DeclaredSchemaTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("declared-schema-").FullName;

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        Directory.Delete(_dir, recursive: true);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task A_Source_That_Lost_A_Declared_Column_Is_Refused_Before_Its_First_Row(bool sample)
    {
        var database = At("orders.db");
        Execute(database, "CREATE TABLE orders (id INTEGER, city TEXT); INSERT INTO orders VALUES (1, 'Lyon')");
        string[] source = ["-i", $"sqlite:{database}", "--query", "SELECT * FROM orders"];
        var (saved, _) = await RunAsync([.. source, "-o", "null:", "--dry-run", "1", "--contract-save", At("orders.json")]);
        Assert.Equal(0, saved);
        Execute(database, "ALTER TABLE orders DROP COLUMN city");

        string[] bound = sample ? ["--dry-run", "1"] : [];
        var (code, output) = await RunAsync([.. source, "--schema-load", At("orders.json"), "-o", $"csv:{At("out.csv")}", .. bound]);

        Assert.Equal(1, code);
        Assert.Contains("'city'", output);
        Assert.Contains("schema-load", output);
        Assert.False(File.Exists(At("out.csv")));
    }

    public static TheoryData<string, string> Texts() => new()
    {
        { "csv", "id,price,day,name\n1,2.5,2026-01-02,x\n" },
        { "jsonl", "{\"id\":1,\"price\":2.5,\"day\":\"2026-01-02\",\"name\":\"x\"}\n" },
        { "xml", "<r><o><id>1</id><price>2.5</price><day>2026-01-02</day><name>x</name></o></r>" },
    };

    // Types no inference gives these texts: a wider integer, a declared width, a date, a column never null.
    private static readonly Schema Declared = new(
        [
            new Field("id", Int64Type.Default, false),
            new Field("price", new Decimal128Type(10, 2), true),
            new Field("day", Date32Type.Default, true),
            new Field("name", StringType.Default, true),
        ], null);

    [Theory]
    [MemberData(nameof(Texts))]
    public async Task A_Text_Read_Under_A_Declared_Schema_Gives_Its_Hash(string format, string content)
    {
        var (code, output) = await ReadUnderAsync(format, content, Declared);

        Assert.True(code == 0, output);
        Assert.Equal(DataContract.ComputeHash(Declared), DataContract.Read(At("read.json")).Hash);
    }

    /// <summary>The fields inside a column take their declared types too, those of the elements of a list included.</summary>
    [Theory]
    [InlineData("jsonl", "{\"s\":{\"n\":1,\"at\":[\"2026-01-02\"]}}\n")]
    [InlineData("xml", "<r><o><s><n>1</n><at>2026-01-02</at><at>2026-01-03</at></s></o></r>")]
    public async Task A_Nested_Text_Read_Under_A_Declared_Schema_Gives_Its_Fields(string format, string content)
    {
        var declared = new Schema([new Field("s", new StructType(
            [new Field("n", Int64Type.Default, true), new Field("at", new ListType(Date32Type.Default), true)]), true)], null);

        var (code, output) = await ReadUnderAsync(format, content, declared);

        Assert.True(code == 0, output);
        Assert.Empty(ContractDiff.Compare(declared, DataContract.Read(At("read.json")).ToArrowSchema()));
    }

    [Theory]
    [InlineData("csv", "id,price,day,name\n,2.5,2026-01-02,x\n")]
    [InlineData("jsonl", "{\"id\":null,\"price\":2.5,\"day\":\"2026-01-02\",\"name\":\"x\"}\n")]
    [InlineData("xml", "<r><o><price>2.5</price><day>2026-01-02</day><name>x</name></o></r>")]
    public async Task A_Null_In_A_Column_Declared_Never_Null_Stops_The_Run(string format, string content)
    {
        var (code, output) = await ReadUnderAsync(format, content, Declared);

        Assert.Equal(1, code);
        Assert.Contains("'id'", output);
        Assert.False(File.Exists(At("read.json")));
    }

    [Fact]
    public async Task A_Declared_Schema_Beside_Column_Types_Is_Refused()
    {
        var (code, output) = await ReadUnderAsync("csv", "id,price,day,name\n1,2.5,2026-01-02,x\n", Declared, "--auto-column-types");

        Assert.Equal(1, code);
        Assert.Contains("--auto-column-types", output);
    }

    /// <summary>A job that names its schema in the options of its reader needs no rewriting.</summary>
    [Fact]
    public async Task A_Schema_Named_In_The_Options_Of_A_Reader_Is_Still_Declared()
    {
        DataContract.FromSchema(Declared, "batch").Write(At("declared.json"));
        File.WriteAllText(At("data.csv"), "id,price,day\n1,2.5,2026-01-02\n");
        File.WriteAllText(At("job.yaml"), $"""
            main:
              input: csv:{At("data.csv")}
              output: "null:"
              provider-options:
                csv-reader:
                  schema-load: {At("declared.json")}
            """);

        var (code, output) = await RunAsync(["--job", At("job.yaml")]);

        Assert.Equal(1, code);
        Assert.Contains("'name'", output);
    }

    /// <summary>A program that started the run finds the branch by the name its job gives it, alone or not: <c>main</c> is a command line's.</summary>
    [Theory]
    [InlineData(true, "orders")]
    [InlineData(false, "main")]
    public async Task A_Refusal_Names_The_Branch_As_Its_Job_Does(bool file, string branch)
    {
        DataContract.FromSchema(Declared, "batch").Write(At("declared.json"));
        File.WriteAllText(At("data.csv"), "id,price,day\n1,2.5,2026-01-02\n");
        File.WriteAllText(At("job.yaml"), $"orders:\n  input: csv:{At("data.csv")}\n  output: \"null:\"\n  schema-load: {At("declared.json")}\n");
        string[] job = file ? ["--job", At("job.yaml")] : ["-i", $"csv:{At("data.csv")}", "--schema-load", At("declared.json"), "-o", "null:"];

        var (code, output) = await RunAsync([.. job, "--schema-refusal", At("refusal.json")]);

        Assert.Equal(1, code);
        Assert.Contains($"'{branch}' declares the schema of its source", output);
        Assert.Contains($"Branch '{branch}' failed with exit code 1", output);
        using var refusal = JsonDocument.Parse(File.ReadAllText(At("refusal.json")));
        Assert.Equal(branch, refusal.RootElement.GetProperty("branch").GetString());
    }

    private Task<(int Code, string Output)> ReadUnderAsync(string format, string content, Schema declared, params string[] more)
    {
        DataContract.FromSchema(declared, "batch").Write(At("declared.json"));
        File.WriteAllText(At("data." + format), content);
        string[] path = format == "xml" ? ["--path", "//o"] : [];
        return RunAsync(["-i", $"{format}:{At("data." + format)}", .. path, .. more, "--schema-load", At("declared.json"),
            "-o", "null:", "--dry-run", "1", "--contract-save", At("read.json")]);
    }

    private string At(string file) => Path.Combine(_dir, file);

    private static Task<(int Code, string Output)> RunAsync(string[] args) =>
        ConsoleSerialLock.CaptureAsync(() => Program.Main([.. args, "--no-stats"]));

    private static void Execute(string database, string sql)
    {
        using var connection = new SqliteConnection($"Data Source={database}");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }
}
