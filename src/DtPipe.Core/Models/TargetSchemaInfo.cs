using Apache.Arrow;

namespace DtPipe.Core.Models;

/// <summary>
/// Information about the target schema (table or file).
/// </summary>
/// <param name="Columns">List of columns in the target schema</param>
/// <param name="Exists">Whether the target already exists</param>
/// <param name="RowCount">Approximate number of rows (null if unknown or not applicable)</param>
/// <param name="SizeBytes">Size in bytes (null if unknown or not applicable)</param>
/// <param name="PrimaryKeyColumns">List of primary key column names (null if no PK or unknown)</param>
/// <param name="UniqueColumns">List of columns with a UNIQUE constraint</param>
/// <param name="IsRowCountEstimate">True if RowCount is based on statistics (Oracle, PostgreSQL), false if exact (DuckDB, SQLite)</param>
public sealed record TargetSchemaInfo(
    IReadOnlyList<TargetColumnInfo> Columns,
    bool Exists,
    long? RowCount,
    long? SizeBytes,
    IReadOnlyList<string>? PrimaryKeyColumns,
    IReadOnlyList<string>? UniqueColumns = null,
    bool IsRowCountEstimate = false  // Default false for backward compatibility
);

/// <summary>
/// Information about a single column in the target schema.
/// </summary>
/// <param name="Name">Column name</param>
/// <param name="NativeType">Native database type (e.g., "VARCHAR(100)", "INTEGER", "NUMBER(10)")</param>
/// <param name="InferredClrType">Equivalent CLR type (null if unable to infer)</param>
/// <param name="IsNullable">Whether the column allows NULL values</param>
/// <param name="IsPrimaryKey">Whether the column is part of the primary key</param>
/// <param name="IsUnique">Whether the column has a UNIQUE constraint</param>
/// <param name="MaxLength">Maximum length for string/binary types (null if not applicable)</param>
/// <param name="Precision">Precision for numeric types (null if not applicable)</param>
/// <param name="Scale">Scale for numeric types (null if not applicable)</param>
/// <param name="IsCaseSensitive">Whether the column identifier is explicitly case sensitive</param>
public sealed record TargetColumnInfo(
    string Name,
    string NativeType,
    Type? InferredClrType,
    bool IsNullable,
    bool IsPrimaryKey,
    bool IsUnique,
    int? MaxLength = null,
    int? Precision = null,
    int? Scale = null,
    bool IsCaseSensitive = false
)
{
    /// <summary>What a cell of the column is, or null when the target names no type of its own and takes a value as it comes.</summary>
    public Field? Field { get; init; }

    /// <summary>The digits of a second a time or a timestamp keeps, which its field's unit does not say.</summary>
    public int? FractionDigits { get; init; }

    /// <summary>
    /// The decimals a number keeps, where its field does not say them: a negative count keeps the multiples of that power of
    /// ten (<c>NUMERIC(5,-2)</c>, the hundreds), and a binary float declared with one is rounded to it (<c>DOUBLE(10,2)</c>).
    /// </summary>
    public int? Decimals { get; init; }

    /// <summary>
    /// The bytes the column holds, where it counts them: a binary column, or a text column that is full before its
    /// <see cref="MaxLength"/> characters when some take more than a byte. Null when the catalog reports none.
    /// </summary>
    public int? MaxBytes { get; init; }

    /// <summary>False for a type no value of the pipeline has a form for: the column takes nulls alone.</summary>
    public bool TakesValues { get; init; } = true;
}
