using AwesomeAssertions;
using DtPipe.Adapters.Shared.Abstractions;
using DtPipe.Adapters.Sqlite;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters;

/// <summary>
/// A database writer reaches the table its <c>--table</c> says or refuses the name: a name it cannot place is never the
/// literal name of a table of the connection's own database. SQLite plays it in the process, whose one qualifier is
/// <c>main</c>; <c>ServerTableNameTests</c> plays the servers.
/// </summary>
public sealed class QualifiedTableNameTests : IDisposable
{
    private readonly string _dir = Directory.CreateTempSubdirectory("dtpipe-table-name-").FullName;

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        try { Directory.Delete(_dir, recursive: true); } catch { /* best effort */ }
    }

    [Theory]
    [InlineData("a", "a")]
    [InlineData("a.b.c", "a|b|c")]
    [InlineData("a.[b.c]", "a|b.c")]
    [InlineData("\"a.b\".\"c\"\"d\"", "a.b|c\"d")]
    [InlineData("[a]]b].c", "a]b|c")]
    [InlineData("a..c", "a||c")]
    public void A_Name_Splits_At_The_Dots_Outside_Its_Quotes(string text, string parts)
        => string.Join("|", QualifiedTableName.Split(text, '[', ']')).Should().Be(parts);

    [Theory]
    [InlineData("a.")]
    [InlineData(".a")]
    [InlineData("a.\"b")]
    [InlineData("\"a\"b")]
    public void A_Text_That_Is_No_Name_Is_Refused(string text)
        => FluentActions.Invoking(() => QualifiedTableName.Split(text, '"', '"')).Should().Throw<InvalidOperationException>().WithMessage($"*'{text}'*");

    [Theory]
    [InlineData("main.target", "target")]
    [InlineData("target", "target")]
    [InlineData("\"a.b\"", "a.b")]
    public async Task A_Name_The_Connection_Holds_Reaches_Its_Table(string table, string reached)
    {
        await RunAsync(table);
        await using (var writer = Writer(table)) (await writer.InspectTargetAsync())!.Exists.Should().BeTrue();

        Tables().Should().Equal(reached);
    }

    [Theory]
    [InlineData("other.target")]
    [InlineData("a.b.target")]
    public async Task A_Name_Outside_The_Connection_Is_Refused_In_A_Sample_And_In_The_Run(string table)
    {
        await using (var writer = Writer(table))
            (await ((ITargetGate)writer).RefuseAgainstTargetAsync(new Apache.Arrow.Schema([], null))).Should().ContainSingle().Which.Reason.Should().Contain(table);

        await FluentActions.Awaiting(() => RunAsync(table)).Should().ThrowAsync<InvalidOperationException>().WithMessage($"*{table}*");

        Tables().Should().BeEmpty();
    }

    private async Task RunAsync(string table)
    {
        await using var writer = Writer(table);
        await writer.InitializeAsync([new PipeColumnInfo("id", typeof(int), false)]);
        await writer.CompleteAsync();
    }

    private SqliteDataWriter Writer(string table) => new(ConnectionString, new SqliteWriterOptions { Table = table },
        NullLogger<SqliteDataWriter>.Instance, SqliteTypeConverter.Instance);

    private string ConnectionString => $"Data Source={Path.Combine(_dir, "t.sqlite")}";

    private List<string> Tables()
    {
        using var connection = new SqliteConnection(ConnectionString);
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name";
        using var reader = command.ExecuteReader();
        var names = new List<string>();
        while (reader.Read()) names.Add(reader.GetString(0));
        return names;
    }
}
