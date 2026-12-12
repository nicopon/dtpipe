namespace DtPipe.Core.Abstractions;

/// <summary>
/// A writer that types each column it creates from the field it is told in <see cref="IDataWriter.InitializeAsync"/>:
/// a file's schema, a table's column. Such a column keeps the values of that field and may not keep those of a batch
/// that arrives under another (a decimal of more decimals, a timestamp of a finer unit), so the engine judges each such
/// batch against the column, by the value, and refuses naming the column what it would not keep exactly. A writer whose
/// columns take any value of their type whatever its scale, unit or width (a text format, a dynamically typed database)
/// does not implement it, nor does one that fixes its columns from its first batch and refuses any other.
/// </summary>
public interface IHoldsDeclaredColumns;
