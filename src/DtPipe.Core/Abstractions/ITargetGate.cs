using Apache.Arrow;

namespace DtPipe.Core.Abstractions;

/// <summary>
/// A writer that says what its target, as it stands, cannot take of the schema it is about to receive: a refusal that
/// needs the target's state (an existing column's type, a table's features), where <see cref="IColumnTypeGate"/> judges
/// the schema alone. The engine asks once per run and per writer, right after the writer is built and before its
/// <see cref="IDataWriter.InitializeAsync"/>, its hooks or any migration, in the real run and in a sample alike: a
/// sample never initialises a writer that leaves the process, so a refusal judged only there passes the sample and
/// fails the run. The engine turns the answer into its text; it converts nothing.
/// </summary>
public interface ITargetGate
{
    /// <summary>
    /// What the target refuses of <paramref name="schema"/>, empty when it takes it all. Read-only: it may read the
    /// target, and it never creates, writes or changes anything, a target that does not exist included. A writer may
    /// keep what it read for its <see cref="IDataWriter.InitializeAsync"/>, so the rule is judged once.
    /// </summary>
    Task<IReadOnlyList<TargetRefusal>> RefuseAgainstTargetAsync(Schema schema, CancellationToken ct = default);
}

/// <summary>
/// One thing the target refuses: the column it is about, or null when it is about the target as a whole, and why,
/// in plain text that says the way out.
/// </summary>
public sealed record TargetRefusal(string? Column, string Reason);

/// <summary>
/// Everything a writer's target refused, raised before the target is touched. <see cref="Exception.Message"/> is
/// plain text the host formats.
/// </summary>
public sealed class TargetRefusedException(string writer, IReadOnlyList<TargetRefusal> refusals, string message)
    : Exception(message)
{
    public string Writer { get; } = writer;
    public IReadOnlyList<TargetRefusal> Refusals { get; } = refusals;
}
