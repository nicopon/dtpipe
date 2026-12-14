using DtPipe.Core.Abstractions;
using DtPipe.Core.Options;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;


namespace DtPipe.Adapters.DuckDB;

public class DuckDbReaderDescriptor : IProviderDescriptor<IStreamReader>, IStatementReaderDescriptor
{
    public string ComponentName => DuckDbMetadata.ComponentName;
    public string Category => "Reader Options";
    public Type OptionsType => typeof(DuckDbReaderOptions);
    public bool CanHandle(string connectionString) => DuckDbMetadata.CanHandle(connectionString);
    public bool SupportsStdio => DuckDbMetadata.SupportsStdio;
    public bool RequiresQuery => true;
    public bool YieldsColumnarOutput => true;

    public ISqlDialect Dialect => new DuckDbDialect();

    public IStreamReader Create(string connectionString, object options, IServiceProvider serviceProvider)
        => Create(connectionString, options, new SourceStatement(((DuckDbReaderOptions)options).Query!), serviceProvider);

    public IStreamReader Create(string connectionString, object options, SourceStatement statement, IServiceProvider serviceProvider)
    {
        var opt = (DuckDbReaderOptions)options;
        return new DuckDataSourceReader(DuckDbConnectionHelper.GetConnectionString(connectionString), statement, opt);
    }
}
