using DtPipe.Cli.Incremental;
using System.IO;
using DtPipe.Configuration;
using DtPipe.Core.Models;
using Xunit;

namespace DtPipe.Tests.Unit.Cli;

/// <summary>
/// A job carrying 'cursor:' and no interpolation tracks and filters nothing: measured at 50 rows
/// on the first run and 100 on the second, over the same unchanged source.
/// </summary>
[Collection("console-serial")]
public class CursorAdvisoryTests
{
    /// <summary>
    /// The parser already prints the advisory it is the subject of here; the tests read the
    /// returned list, so the print is silenced rather than repeated in the test log.
    /// </summary>
    private static IReadOnlyDictionary<string, JobDefinition> Parse(string yaml)
    {
        var original = Console.Error;
        Console.SetError(TextWriter.Null);
        try { return JobFileParser.ParseContent(yaml); }
        finally { Console.SetError(original); }
    }

    private const string Tracking =
        "main:\n  input: \"csv:orders.csv\"\n  output: \"sqlite:Data Source=out.db\"\n" +
        "  cursor: order_id\n  state: orders.state.json\n";

    [Fact]
    public void A_Cursor_With_Nothing_To_Filter_On_Is_Reported()
    {
        var advisories = CursorAdvisory.Advise(Parse(Tracking), Tracking);

        var only = Assert.Single(advisories);
        Assert.Contains("main", only);
        Assert.Contains("order_id", only);
        Assert.Contains("${{cursor://orders.state.json|VALUE}}", only);
    }

    [Fact]
    public void A_Cursor_Used_In_The_Query_Is_Not_Reported()
    {
        const string filtering =
            "main:\n  input: \"sqlite:Data Source=src.db\"\n  output: \"sqlite:Data Source=out.db\"\n" +
            "  cursor: order_id\n  state: orders.state.json\n  provider-options:\n    sqlite-reader:\n" +
            "      query: \"SELECT * FROM orders WHERE order_id > ${{cursor://orders.state.json|0}}\"\n";

        Assert.Empty(CursorAdvisory.Advise(Parse(filtering), filtering));
    }

    /// <summary>
    /// The filter may live in a file this text cannot read. Reporting then would warn about a
    /// pipeline that works, which costs more than the warning saves.
    /// </summary>
    [Fact]
    public void A_Value_Loaded_From_A_File_Silences_The_Advisory()
    {
        // Parsed from the tracking job so the branches carry a cursor; the text is what the rule
        // reads, and it is the '@' that must silence it — the file's content is out of reach here
        // exactly as it is in production.
        const string fromFile =
            "main:\n  input: \"sqlite:Data Source=src.db\"\n  output: \"sqlite:Data Source=out.db\"\n" +
            "  cursor: order_id\n  state: orders.state.json\n  provider-options:\n    sqlite-reader:\n" +
            "      query: \"@incremental.sql\"\n";

        Assert.Empty(CursorAdvisory.Advise(Parse(Tracking), fromFile));
    }

    [Fact]
    public void A_Job_Without_A_Cursor_Is_Not_Reported()
    {
        const string plain =
            "main:\n  input: \"csv:orders.csv\"\n  output: \"sqlite:Data Source=out.db\"\n";

        Assert.Empty(CursorAdvisory.Advise(Parse(plain), plain));
    }

    /// <summary>
    /// The command line is the other half of the same rule: --export-job turns one into the other,
    /// so a pipeline reported as a job file must be reported as a command line too.
    /// </summary>
    [Theory]
    [InlineData(new[] { "-i", "csv:orders.csv", "--cursor", "order_id", "--state", "orders.state.json", "-o", "null:" }, true)]
    [InlineData(new[] { "-i", "sqlite:Data Source=src.db", "--query", "SELECT * FROM orders WHERE order_id > ${{cursor://orders.state.json|0}}", "--cursor", "order_id", "-o", "null:" }, false)]
    [InlineData(new[] { "-i", "sqlite:Data Source=src.db", "--query", "@incremental.sql", "--cursor", "order_id", "-o", "null:" }, false)]
    public void The_Same_Rule_Reads_A_Command_Line(string[] args, bool reported)
    {
        var advisories = CursorAdvisory.AdviseCommandLine(Parse(Tracking), args);

        Assert.Equal(reported, advisories.Count == 1);
    }

    /// <summary>
    /// A distributed pipeline's sink fragment keeps the cursor its source fragment filters by: its rows arrive over a fragment
    /// link, directly or through a branch of its own. A file read with the same adapter is a source of this job, still reported.
    /// </summary>
    [Theory]
    [InlineData("edge:\n  input: arrow:-\nload:\n  from: edge\n  output: \"sqlite:Data Source=out.db\"\n  cursor: order_id\n", false)]
    [InlineData("load:\n  input: arrow:-\n  output: \"sqlite:Data Source=out.db\"\n  cursor: order_id\n", false)]
    [InlineData("load:\n  input: arrow:orders.arrow\n  output: \"sqlite:Data Source=out.db\"\n  cursor: order_id\n", true)]
    public void A_Cursor_Fed_Over_A_Fragment_Link_Is_Filtered_Where_The_Source_Is(string yaml, bool reported)
    {
        Assert.Equal(reported, CursorAdvisory.Advise(Parse(yaml), yaml).Count == 1);
    }

    /// <summary>
    /// A node's sink brick keeps a cursor and reads nothing: the source it is filtered at is another node's, and the warning would show at
    /// every start of a node that is set up right. A query reads by itself, with no input beside it.
    /// </summary>
    [Theory]
    [InlineData("", false)]
    [InlineData("  provider-options:\n    sqlite-writer:\n      table: orders\n", false)]
    [InlineData("  provider-options:\n    sql:\n      query: SELECT 1 AS order_id\n", true)]
    public void A_Brick_That_Only_Writes_Has_No_Source_To_Filter(string options, bool reported)
    {
        var yaml = $"load:\n  output: \"sqlite:Data Source=out.db\"\n  cursor: order_id\n{options}";

        Assert.Equal(reported, CursorAdvisory.Advise(Parse(yaml), yaml).Count == 1);
    }

    [Fact]
    public void A_Command_Line_Without_A_Cursor_Is_Not_Reported()
    {
        const string plain =
            "main:\n  input: \"csv:orders.csv\"\n  output: \"sqlite:Data Source=out.db\"\n";

        Assert.Empty(CursorAdvisory.AdviseCommandLine(
            Parse(plain), new[] { "-i", "csv:orders.csv", "-o", "null:" }));
    }
}
