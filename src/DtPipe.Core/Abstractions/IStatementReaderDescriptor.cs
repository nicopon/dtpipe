namespace DtPipe.Core.Abstractions;

/// <summary>
/// A reader descriptor whose reader runs a SQL statement against its source. It takes the statement
/// explicitly, so a bounded scan reaches the reader without the options being rewritten.
/// </summary>
public interface IStatementReaderDescriptor : IHasSqlDialect
{
    /// <summary>Creates the reader of <paramref name="statement"/> over the bound <paramref name="options"/>.</summary>
    IStreamReader Create(string connectionString, object options, SourceStatement statement, IServiceProvider serviceProvider);
}
