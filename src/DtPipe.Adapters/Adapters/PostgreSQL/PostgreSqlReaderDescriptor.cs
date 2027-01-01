using DtPipe.Core.Abstractions;


namespace DtPipe.Adapters.PostgreSQL;

public class PostgreSqlReaderDescriptor : IProviderDescriptor<IStreamReader>, IStatementReaderDescriptor
{
    public string ComponentName => PostgreSqlMetadata.ComponentName;
    public string Category => "Reader Options";
    public Type OptionsType => typeof(PostgreSqlReaderOptions);
    public bool CanHandle(string connectionString) => PostgreSqlMetadata.CanHandle(connectionString);
    public bool SupportsStdio => PostgreSqlMetadata.SupportsStdio;
    public bool RequiresQuery => true;

    public ISqlDialect Dialect => new PostgreSqlDialect();

    public IStreamReader Create(string connectionString, object options, IServiceProvider serviceProvider)
        => Create(connectionString, options, new SourceStatement(((PostgreSqlReaderOptions)options).Query!), serviceProvider);

    public IStreamReader Create(string connectionString, object options, SourceStatement statement, IServiceProvider serviceProvider)
    {
        var opt = (PostgreSqlReaderOptions)options;
        return new PostgreSqlReader(connectionString, statement, opt.QueryTimeout);
    }
}
