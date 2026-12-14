using Xunit;

namespace DtPipe.Tests.Unit.Core;

/// <summary>
/// F10 — Core boundary deny-list. Concrete infrastructure types must NOT live in the
/// DtPipe.Core assembly: SQL writers and cursor persistence belong to DtPipe.Adapters.Shared,
/// each dialect to its adapter in DtPipe.Adapters, and Arrow bridges outside Core entirely.
/// Each name must also be found in one of those two assemblies, or a stale name passes vacuously.
/// </summary>
public class CoreBoundaryTests
{
    [Theory]
    [InlineData("DtPipe.Adapters.Shared.Abstractions.BaseSqlDataWriter")]
    [InlineData("DtPipe.Adapters.Common.BaseSqlDialect")]
    [InlineData("DtPipe.Adapters.PostgreSQL.PostgreSqlDialect")]
    [InlineData("DtPipe.Adapters.Oracle.OracleDialect")]
    [InlineData("DtPipe.Adapters.SqlServer.SqlServerDialect")]
    [InlineData("DtPipe.Adapters.Sqlite.SqliteDialect")]
    [InlineData("DtPipe.Adapters.DuckDB.DuckDbDialect")]
    [InlineData("DtPipe.Adapters.Shared.Cursor.CursorStateStore")]
    public void Core_Assembly_Does_Not_Contain_Concrete_Infrastructure(string typeName)
    {
        var type = typeof(DtPipe.Core.Options.OptionsRegistry).Assembly.GetType(typeName);
        Assert.True(type is null, $"{typeName} must not be in the DtPipe.Core assembly.");

        var home = typeof(DtPipe.Adapters.Shared.Cursor.CursorStateStore).Assembly.GetType(typeName)
            ?? typeof(DtPipe.Adapters.Common.BaseSqlDialect).Assembly.GetType(typeName);
        Assert.True(home is not null, $"{typeName} must be in DtPipe.Adapters.Shared or DtPipe.Adapters.");
    }

    [Fact]
    public void Core_Assembly_Keeps_Engine_Contracts()
    {
        // Engine contracts remain in Core (compile-time references double as the check).
        Assert.NotNull(typeof(DtPipe.Core.Abstractions.Dag.IDagOrchestrator));
        Assert.NotNull(typeof(DtPipe.Core.Abstractions.Dag.IMemoryChannelRegistry));
        Assert.NotNull(typeof(DtPipe.Core.Abstractions.IStreamReader));
        Assert.NotNull(typeof(DtPipe.Core.Abstractions.ISqlDialect)); // abstraction stays
        Assert.NotNull(typeof(DtPipe.Core.Pipelines.Dag.BranchDefinition));

        // …and they live in the Core assembly, not elsewhere.
        Assert.Equal(typeof(DtPipe.Core.Options.OptionsRegistry).Assembly, typeof(DtPipe.Core.Abstractions.Dag.IDagOrchestrator).Assembly);
        Assert.Equal(typeof(DtPipe.Core.Options.OptionsRegistry).Assembly, typeof(DtPipe.Core.Pipelines.Dag.BranchDefinition).Assembly);
    }
}
