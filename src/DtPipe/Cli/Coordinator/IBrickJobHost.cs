namespace DtPipe.Cli.Coordinator;

/// <summary>
/// What a host adds to <c>validate-yaml-job</c> and <c>dry-run</c> of a job in which a branch references a brick: the engine has no
/// <c>brick:</c>, so the host binds the job over its own link before either tool sees it (<see cref="BrickSampling.RunnableHere"/>,
/// <see cref="BrickSampling.RunBoundAsync"/>). <c>dtpipe studio</c> binds through its page's paths and its engine slot,
/// <c>dtpipe mcp</c> over the link it was started with. Both are answered in the tools' own words (<c>DtPipeMcpTools.ValidateBoundAsync</c>,
/// <c>DtPipeMcpTools.SampleBoundAsync</c>), so a host words no refusal of its own.
/// </summary>
internal interface IBrickJobHost
{
    /// <summary>The job as the engine reads it once its bricks are bound, or a <see cref="CoordinatorRefusal"/> that says why not.</summary>
    Task<string> BindAsync(string yaml, CancellationToken ct);

    /// <summary>
    /// The sample of the job over <paramref name="rows"/> source rows, each source brick's rows read from its node and each sink
    /// brick bound to a throwaway file, worded as the <c>dry-run</c> tool words it; a <see cref="CoordinatorRefusal"/> when the
    /// job cannot be bound.
    /// </summary>
    Task<string> SampleForModelAsync(string yaml, int rows, CancellationToken ct);
}
