using DtPipe.Adapters.Common;
using DtPipe.Core.Abstractions;

namespace DtPipe.Adapters.Delta;

public sealed class DeltaWriterDescriptor : IProviderDescriptor<IDataWriter>
{
    public const string Name = "delta";

    public string ComponentName => Name;
    public string Category => "Writer Options";
    public Type OptionsType => typeof(DeltaWriterOptions);
    public bool SupportsStdio => false;
    public bool RequiresQuery => false;

    /// <summary>
    /// A local directory that holds a <c>_delta_log</c> directory is a Delta table, whatever its name; any other
    /// location reaches this writer through its prefix only. A location with a scheme is never claimed: an object
    /// store's provider owns it.
    /// </summary>
    public bool CanHandle(string connectionString)
    {
        if (string.IsNullOrWhiteSpace(connectionString) || ConnectionUri.HasRemoteScheme(connectionString)) return false;
        try
        {
            return Directory.Exists(Path.Combine(connectionString, "_delta_log"));
        }
        catch (Exception ex) when (ex is ArgumentException or IOException or UnauthorizedAccessException)
        {
            return false;
        }
    }

    public IDataWriter Create(string connectionString, object options, IServiceProvider serviceProvider)
        => new DeltaDataWriter(OpenStore(connectionString), (DeltaWriterOptions)options);

    /// <exception cref="NotSupportedException">The location is not a local directory.</exception>
    private static LocalDeltaStore OpenStore(string location)
    {
        // A remote location is never printed: its user information may hold a credential.
        if (ConnectionUri.HasRemoteScheme(location))
            throw new NotSupportedException(
                $"The delta writer writes to a local directory only: a location of scheme '{location[..location.IndexOf(':')]}://' " +
                "is not supported yet. Give the path of a local directory, as in delta:./lake/sales.");
        if (string.IsNullOrWhiteSpace(location) || location == "-")
            throw new NotSupportedException("The delta writer needs the directory of the table, as in delta:./lake/sales.");
        return new LocalDeltaStore(location);
    }
}
