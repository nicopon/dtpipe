using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;


namespace DtPipe.Adapters.Oracle;

public class OracleReaderDescriptor : IProviderDescriptor<IStreamReader>, IStatementReaderDescriptor
{
    public string ComponentName => OracleMetadata.ComponentName;
    public string Category => "Reader Options";
    public Type OptionsType => typeof(OracleReaderOptions);
    public bool CanHandle(string connectionString) => OracleMetadata.CanHandle(connectionString);
    public bool SupportsStdio => OracleMetadata.SupportsStdio;
    public bool RequiresQuery => true;
    public bool YieldsColumnarOutput => true;

    public ISqlDialect Dialect => new OracleDialect();

    public IStreamReader Create(string connectionString, object options, IServiceProvider serviceProvider)
        => Create(connectionString, options, new SourceStatement(((OracleReaderOptions)options).Query!), serviceProvider);

    public IStreamReader Create(string connectionString, object options, SourceStatement statement, IServiceProvider serviceProvider)
    {
        var opt = (OracleReaderOptions)options;
        return new OracleReader(connectionString, statement, opt, 0);
    }
}
