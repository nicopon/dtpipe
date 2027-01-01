using DtPipe.Core.Abstractions;

namespace DtPipe.Adapters.Csv;

public class CsvWriterDescriptor : IProviderDescriptor<IDataWriter>
{
    public string ComponentName => CsvMetadata.ComponentName;
    public string Category => "Writer Options";
    public Type OptionsType => typeof(CsvWriterOptions);
    public bool CanHandle(string connectionString) => CsvMetadata.CanHandle(connectionString);
    public bool SupportsStdio => CsvMetadata.SupportsStdio;
    public bool RequiresQuery => false;

    public IDataWriter Create(string connectionString, object options, IServiceProvider serviceProvider)
    {
        var opt = CsvSeparator.Apply(connectionString, (CsvWriterOptions)options);
        return new CsvDataWriter(connectionString, opt);
    }
}
