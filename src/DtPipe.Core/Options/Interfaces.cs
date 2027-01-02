namespace DtPipe.Core.Options;

/// <summary>
/// Marker interface for components that require specific CLI options.
/// </summary>
public interface IRequiresOptions<TOptions> where TOptions : class, IOptionSet, new() { }

/// <summary>
/// Base interface for any option set.
/// </summary>
public interface IOptionSet
{
    /// <summary>
    /// The CLI prefix for this option set (e.g. "ora", "csv").
    /// </summary>
    static abstract string Prefix { get; }

    /// <summary>
    /// Display name for help grouping (e.g. "Oracle Reader", "CSV Writer").
    /// </summary>
    static abstract string DisplayName { get; }
}

/// <summary>
/// Options specific to a data provider (Oracle, SQL Server, etc.).
/// </summary>
public interface IProviderOptions : IOptionSet { }

/// <summary>
/// Options specific to a data writer (CSV, Parquet, etc.).
/// </summary>
public interface IWriterOptions : IOptionSet { }

/// <summary>
/// Options specific to a data transformer (Faker, etc.).
/// </summary>
public interface ITransformerOptions : IOptionSet { }

/// <summary>
/// Implemented by reader options that accept a SQL query.
/// Allows CliStreamReaderFactory to propagate the global --query without reflection.
/// </summary>
public interface IQueryAwareOptions
{
    string? Query { get; set; }
}

/// <summary>
/// Implemented by writer options that take the key columns of a row.
/// Allows ProviderConfigurationService to hand over the --key of the branch to options that declare no flag for it.
/// </summary>
public interface IKeyAwareOptions
{
    string? Key { get; set; }
}

/// <summary>
/// Implemented by provider options whose behaviour depends on the "+{variant}" qualifier of the
/// connection selector (e.g. "duck+mysql:" → variant "mysql"). Lets CliProviderFactory hand the
/// variant to the provider after the selector has been stripped, so no adapter has to re-parse a
/// prefix it should never have seen — see <c>ComponentSelector</c>.
/// </summary>
public interface IVariantAwareOptions
{
    string? Variant { get; set; }
}
