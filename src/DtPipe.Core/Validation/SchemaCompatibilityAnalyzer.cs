using Apache.Arrow.Serialization.Mapping;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Helpers;
using DtPipe.Core.Models;

namespace DtPipe.Core.Validation;

/// <summary>
/// Analyzes compatibility between source schema and target schema.
/// </summary>
public static class SchemaCompatibilityAnalyzer
{
    /// <summary>
    /// Analyzes compatibility between source and target schemas.
    /// </summary>
    /// <param name="sourceSchema">Schema of the data being written (after transformations)</param>
    /// <param name="targetSchema">Schema of the target (null if target doesn't exist)</param>
    /// <param name="dialect">SQL Dialect for identifier matching (optional)</param>
    /// <returns>Compatibility report with warnings and errors</returns>
    public static SchemaCompatibilityReport Analyze(
        IReadOnlyList<PipeColumnInfo> sourceSchema,
        TargetSchemaInfo? targetSchema,
        ISqlDialect? dialect = null)
        => Analyze(sourceSchema, targetSchema, dialect, null);

    /// <summary>
    /// The same analysis, asked of the writer where two types differ: a pair <paramref name="conversion"/> converts is no
    /// error, since the run writes it, and a warning when it judges each value. Null for a writer that has no conversion.
    /// </summary>
    public static SchemaCompatibilityReport Analyze(
        IReadOnlyList<PipeColumnInfo> sourceSchema,
        TargetSchemaInfo? targetSchema,
        ISqlDialect? dialect,
        ITargetConversion? conversion)
    {
        var columns = new List<ColumnCompatibility>();
        var warnings = new List<string>();
        var valueWarnings = new List<string>();
        var errors = new List<string>();
        var missingColumnErrors = new List<string>();

        // If target doesn't exist, all columns are new (will be created)
        if (targetSchema is null || !targetSchema.Exists)
        {
            foreach (var srcCol in sourceSchema)
            {
                columns.Add(new ColumnCompatibility(
                    srcCol.Name,
                    srcCol,
                    null,
                    CompatibilityStatus.WillBeCreated,
                    "Column will be created in new table"));
            }

            return new SchemaCompatibilityReport(targetSchema, columns, warnings, errors);
        }

        // Build lookup for target columns
        // Target columns are PHYSICAL names (usually).
        // If we have a dialect, we should simulate how the DB resolves the source name to a physical name.
        // If no dialect, fallback to fuzzy OrdinalIgnoreCase.

        // Use a mutable list of target columns to track matched ones.
        var remainingTargetCols = targetSchema.Columns.ToList();

        // Check each source column
        foreach (var srcCol in sourceSchema)
        {
            TargetColumnInfo? tgtCol = null;

            // CRITICAL: Use ColumnMatcher as single source of truth
            if (dialect != null)
            {
                tgtCol = Core.Helpers.ColumnMatcher.FindMatchingColumn(
                    srcCol.Name,
                    srcCol.IsCaseSensitive,
                    remainingTargetCols,
                    c => c.Name,
                    dialect);
            }
            // Fallback: Robust Fuzzy match (Always try this as a safety net - T45/T98)
            if (tgtCol == null)
            {
                tgtCol = remainingTargetCols.FirstOrDefault(c => IsFuzzyMatch(srcCol.Name, c.Name));
            }

            if (tgtCol != null)
            {
                var (status, message) = CheckColumnCompatibility(srcCol, tgtCol, conversion);
                columns.Add(new ColumnCompatibility(srcCol.Name, srcCol, tgtCol, status, message));

                if (status == CompatibilityStatus.TypeMismatch)
                {
                    errors.Add($"Column '{srcCol.Name}': {message}");
                }
                else if (status != CompatibilityStatus.Compatible)
                {
                    warnings.Add($"Column '{srcCol.Name}': {message}");
                    if (status == CompatibilityStatus.JudgedByValue) valueWarnings.Add(warnings[^1]);
                }

                remainingTargetCols.Remove(tgtCol);
            }
            else
            {
                // Column missing in target
                columns.Add(new ColumnCompatibility(
                    srcCol.Name,
                    srcCol,
                    null,
                    CompatibilityStatus.MissingInTarget,
                    "Column does not exist in target - data for this column will be skipped"));

                var msg = $"Column '{srcCol.Name}': Missing in target schema (Checked as '{(dialect != null ? (srcCol.IsCaseSensitive || dialect.NeedsQuoting(srcCol.Name) ? srcCol.Name : dialect.Normalize(srcCol.Name)) : srcCol.Name)}') - data for this column will be skipped";
                errors.Add(msg); // Treat missing columns as errors for StrictSchema enforcement
                missingColumnErrors.Add(msg);
            }
        }

        // Check for extra columns in target
        foreach (var tgtCol in remainingTargetCols)
        {
            var refusesTheRow = !tgtCol.IsNullable && !tgtCol.IsFilledByDatabase;
            var status = refusesTheRow
                ? CompatibilityStatus.ExtraInTargetNotNull
                : CompatibilityStatus.ExtraInTarget;

            var message = refusesTheRow ? "Exists in target but not in source - NOT NULL constraint may fail"
                : tgtCol.IsFilledByDatabase ? "Exists in target but not in source (the database fills it)"
                : "Exists in target but not in source (will be NULL)";

            columns.Add(new ColumnCompatibility(tgtCol.Name, null, tgtCol, status, message));

            if (refusesTheRow)
            {
                errors.Add($"Column '{tgtCol.Name}': {message}");
            }
            else
            {
                warnings.Add($"Column '{tgtCol.Name}': {message}");
            }
        }

        // Add warning if table has existing data
        if (targetSchema.RowCount.HasValue && targetSchema.RowCount.Value > 0)
        {
            var sizeInfo = targetSchema.SizeBytes.HasValue
                ? $" • {FormatSize(targetSchema.SizeBytes.Value)}"
                : "";
            warnings.Insert(0, $"Target table already contains {targetSchema.RowCount:N0} rows{sizeInfo}");
        }

        return new SchemaCompatibilityReport(targetSchema, columns, warnings, errors)
        {
            MissingColumnErrors = missingColumnErrors,
            ValueWarnings = valueWarnings
        };
    }

    private static (CompatibilityStatus, string?) CheckColumnCompatibility(
        PipeColumnInfo source, TargetColumnInfo target, ITargetConversion? conversion)
    {
        // No row gave the type and none is written: the writer judges the values of the run that has some.
        if (PipeColumnInfo.IsTypeUnseen(source.Field)) return (CompatibilityStatus.Compatible, null);

        // Check nullability conflict
        if (source.IsNullable && !target.IsNullable && !target.IsPrimaryKey)
        {
            return (CompatibilityStatus.NullabilityConflict,
                $"Source is nullable but target has NOT NULL constraint");
        }

        // Check type compatibility
        if (target.Field is not null)
        {
            var srcType = Nullable.GetUnderlyingType(source.ClrType) ?? source.ClrType;
            var tgtType = ArrowTypeMap.GetClrTypeFromField(target.Field);

            // Direct match
            if (srcType == tgtType)
            {
                return (CompatibilityStatus.Compatible, null);
            }

            // Check for safe conversions
            if (IsNumericUpcast(srcType, tgtType))
            {
                return (CompatibilityStatus.Compatible, null);
            }

            // String to Guid compatibility (common for CSV/String sources to DB UUIDs)
            if ((srcType == typeof(string) && tgtType == typeof(Guid)) ||
                (srcType == typeof(Guid) && tgtType == typeof(string)))
            {
                return (CompatibilityStatus.Compatible, null);
            }

            // Guid <-> byte[] (16) compatibility (common for Oracle RAW(16) or others)
            if ((srcType == typeof(Guid) && tgtType == typeof(byte[])) ||
                (srcType == typeof(byte[]) && tgtType == typeof(Guid)))
            {
                if (target.MaxLength == 16 || !target.MaxLength.HasValue)
                {
                    return (CompatibilityStatus.Compatible, null);
                }
            }

            var converted = conversion?.Judge(source, target) ?? ColumnConversion.None;

            // A text into a shorter one (truncation risk), and so what the writer writes as text
            if ((srcType == typeof(string) || converted != ColumnConversion.None)
                && tgtType == typeof(string) && target.MaxLength > 0)
            {
                return (CompatibilityStatus.PossibleTruncation,
                    $"Source {ArrowTypeMap.Spell(source.Field)} may exceed {target.NativeType} limit");
            }

            var mismatch = $"Type mismatch: {ArrowTypeMap.Spell(source.Field)} → {target.NativeType}";
            return converted switch
            {
                ColumnConversion.Whole => (CompatibilityStatus.Compatible, null),
                ColumnConversion.ByValue => (CompatibilityStatus.JudgedByValue,
                    $"{mismatch}, converted value by value: one the column would not keep stops the run"),
                _ => (CompatibilityStatus.TypeMismatch, mismatch)
            };
        }

        // Cannot determine - assume compatible with warning
        return (CompatibilityStatus.Compatible, null);
    }

    /// <summary>
    /// Whether every value of <paramref name="source"/> fits in <paramref name="target"/> unchanged.
    /// </summary>
    /// <remarks>
    /// Public because <c>ContractDiff</c> reads the same rule. It lives in <see cref="ArrowWidening"/>,
    /// beside the appender it is drawn from, and this member only delegates: a table kept here
    /// disagreed with the appender about which changes lose data.
    /// </remarks>
    public static bool IsNumericUpcast(Type source, Type target) => ArrowWidening.Widens(source, target);

    private static bool IsFuzzyMatch(string name1, string name2)
        => ColumnHelper.IsFuzzyMatch(name1, name2);

    private static string FormatSize(long bytes)
    {
        if (bytes < 1024) return $"{bytes} B";
        if (bytes < 1024 * 1024) return $"{bytes / 1024.0:F1} KB";
        if (bytes < 1024 * 1024 * 1024) return $"{bytes / (1024.0 * 1024):F1} MB";
        return $"{bytes / (1024.0 * 1024 * 1024):F1} GB";
    }
}

/// <summary>
/// Result of schema compatibility analysis.
/// </summary>
/// <param name="TargetInfo">Target schema information (null if target doesn't exist)</param>
/// <param name="Columns">Column-by-column compatibility analysis</param>
/// <param name="Warnings">List of warning messages</param>
/// <param name="Errors">List of error messages</param>
public sealed record SchemaCompatibilityReport(
    TargetSchemaInfo? TargetInfo,
    IReadOnlyList<ColumnCompatibility> Columns,
    IReadOnlyList<string> Warnings,
    IReadOnlyList<string> Errors
)
{
    /// <summary>
    /// The subset of <see cref="Errors"/> raised only because a source column is absent from the
    /// target. They gate StrictSchema like any other error, but auto-migration resolves them —
    /// a caller that is about to migrate must not report them as failures.
    /// </summary>
    public IReadOnlyList<string> MissingColumnErrors { get; init; } = [];

    /// <summary>
    /// The subset of <see cref="Warnings"/> raised because the writer converts a column's values one by one and the target
    /// may not keep one. A caller asked to freeze the schema takes them for errors.
    /// </summary>
    public IReadOnlyList<string> ValueWarnings { get; init; } = [];

    /// <summary>
    /// Returns true if there are no errors (warnings are acceptable).
    /// </summary>
    public bool IsCompatible => Errors.Count == 0;
}

/// <summary>
/// Compatibility information for a single column.
/// </summary>
/// <param name="ColumnName">Name of the column</param>
/// <param name="SourceColumn">Source column info (null if extra in target)</param>
/// <param name="TargetColumn">Target column info (null if missing in target or will be created)</param>
/// <param name="Status">Compatibility status</param>
/// <param name="Message">Optional message explaining the status</param>
public sealed record ColumnCompatibility(
    string ColumnName,
    PipeColumnInfo? SourceColumn,
    TargetColumnInfo? TargetColumn,
    CompatibilityStatus Status,
    string? Message
);

/// <summary>
/// Compatibility status for a column.
/// </summary>
public enum CompatibilityStatus
{
    /// <summary>Types match perfectly or with safe conversion.</summary>
    Compatible,

    /// <summary>Column will be created (target doesn't exist).</summary>
    WillBeCreated,

    /// <summary>Source string may be larger than target allows.</summary>
    PossibleTruncation,

    /// <summary>Two types the writer has no conversion between: the first value that is not null stops the run.</summary>
    TypeMismatch,

    /// <summary>Column exists in source but not in target.</summary>
    MissingInTarget,

    /// <summary>Column exists in target but not in source (it will be NULL, or what the database fills it with).</summary>
    ExtraInTarget,

    /// <summary>Column exists in target but not in source (NOT NULL - will fail).</summary>
    ExtraInTargetNotNull,

    /// <summary>Source allows NULL but target has NOT NULL constraint.</summary>
    NullabilityConflict,

    /// <summary>The types differ and the writer converts each value, refusing one the column would not keep.</summary>
    JudgedByValue
}
