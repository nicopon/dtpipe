namespace DtPipe.Jobs;

/// <summary>
/// How a sample run says it refuses a job whose source could modify data. The engine writes these words and a node reads them in what
/// its child wrote: a brick refused so is not read, which is not a source that fails.
/// </summary>
public static class SampleModeRefusal
{
    public const string Text = "Sample mode refuses this pipeline";
}
