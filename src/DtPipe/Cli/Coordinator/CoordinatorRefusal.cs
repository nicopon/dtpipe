namespace DtPipe.Cli.Coordinator;

/// <summary>What a refusal of the coordinator's side says of what was asked; the host that has a transport words it as a status.</summary>
public enum RefusalKind
{
    /// <summary>What was asked is malformed: an argument missing or of no valid form.</summary>
    Invalid,

    /// <summary>What was asked for is not there: no coordinator connected, no such pipeline.</summary>
    NotFound,

    /// <summary>What was asked is at odds with the state of the link or of the job: nobody signed in, a brick no node offers.</summary>
    Conflict,

    /// <summary>The coordinator did not answer, or answered what the link cannot read.</summary>
    Unreachable,
}

/// <summary>
/// A gesture of the coordinator's side refused, in words a person or a model is given as they are. It carries no transport's status:
/// <c>dtpipe studio</c> maps its <see cref="Kind"/> to one, <c>dtpipe mcp</c> answers the words alone.
/// </summary>
public sealed class CoordinatorRefusal(RefusalKind kind, string message) : Exception(message)
{
    public RefusalKind Kind { get; } = kind;
}
