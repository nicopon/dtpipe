using System.Data;
using System.Data.Common;
using System.Reflection;
using AwesomeAssertions;
using DtPipe.Adapters.Common;
using DtPipe.Adapters.MySql;
using DtPipe.Adapters.Oracle;
using DtPipe.Adapters.PostgreSQL;
using DtPipe.Adapters.Shared.Abstractions;
using DtPipe.Adapters.SqlServer;
using DtPipe.Core.Abstractions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.Common;

/// <summary>
/// The time a server's statement may stay without an answer: what <c>--query-timeout</c> says, else what the connection
/// string says, else no limit. Every driver here gives its commands 30 seconds when it is told nothing.
/// </summary>
public class StatementTimeLimitTests
{
    private static readonly IServiceProvider Services = new ServiceCollection()
        .AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance)
        .AddSingleton(typeof(ILogger<>), typeof(NullLogger<>))
        .BuildServiceProvider();

    [Theory]
    [InlineData("pg", "Host=none", 0)]
    [InlineData("pg", "Host=none;Command Timeout=45", 45)]
    [InlineData("pg", "Host=none;CommandTimeout=30", 30)]
    [InlineData("mssql", "Server=none", 0)]
    [InlineData("mssql", "Server=none;command timeout=45", 45)]
    [InlineData("mysql", "Server=none", 0)]
    [InlineData("mysql", "Server=none;Default Command Timeout=45", 45)]
    [InlineData("mysql", "Server=none;Command Timeout=30", 30)]
    public void A_Statement_Of_A_Writer_Has_The_Limit_Its_Connection_String_Sets(string server, string connection, int limit)
    {
        IProviderDescriptor<IDataWriter> descriptor = server switch
        {
            "pg" => new PostgreSqlWriterDescriptor(),
            "mssql" => new SqlServerWriterDescriptor(),
            _ => new MySqlWriterDescriptor(),
        };
        var writer = descriptor.Create(connection, Activator.CreateInstance(descriptor.OptionsType)!, Services);

        using var opened = (IDbConnection)Hidden(typeof(BaseSqlDataWriter).GetMethod("CreateConnection", Inside)!.Invoke(writer, [connection]));

        opened.CreateCommand().CommandTimeout.Should().Be(limit);
    }

    [Theory]
    [InlineData("mssql", "Server=none", 0)]
    [InlineData("mssql", "Server=none", 7)]
    [InlineData("mysql", "Server=none", 0)]
    [InlineData("mysql", "Server=none", 7)]
    [InlineData("ora", "Data Source=none", 0)]
    [InlineData("ora", "Data Source=none", 7)]
    public void A_Query_Has_The_Limit_Of_Query_Timeout(string server, string connection, int limit)
    {
        IProviderDescriptor<IStreamReader> descriptor = server switch
        {
            "mssql" => new SqlServerReaderDescriptor(),
            "mysql" => new MySqlReaderDescriptor(),
            _ => new OracleReaderDescriptor(),
        };
        var options = (QueryableReaderOptions)Activator.CreateInstance(descriptor.OptionsType)!;
        options.Query = "SELECT 1";
        options.QueryTimeout = limit;

        var reader = descriptor.Create(connection, options, Services);

        ((DbCommand)Hidden(typeof(AdoColumnarReader).GetField("Command", Inside)!.GetValue(reader))).CommandTimeout.Should().Be(limit);
    }

    [Theory]
    [InlineData("Host=none", 0, 0)]
    [InlineData("Host=none", 7, 7)]
    [InlineData("Host=none;Command Timeout=45", 0, 45)]
    [InlineData("Host=none;Command Timeout=45", 7, 7)]
    public void The_Limit_Of_The_Run_Wins_Over_The_One_Of_The_Connection_String(string connection, int asked, int limit)
    {
        var builder = new Npgsql.NpgsqlConnectionStringBuilder(connection);

        var applied = StatementTimeLimit.ApplyTo(builder, "Command Timeout", asked);

        new Npgsql.NpgsqlConnectionStringBuilder(applied).CommandTimeout.Should().Be(limit);
    }

    private const BindingFlags Inside = BindingFlags.Instance | BindingFlags.NonPublic;

    private static object Hidden(object? member) => member ?? throw new InvalidOperationException("The member is null.");
}
