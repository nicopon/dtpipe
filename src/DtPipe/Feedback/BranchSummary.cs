using DtPipe.Core.Models;

namespace DtPipe.Feedback;

public sealed record BranchSummary(
    string? Alias,
    ExportMetrics Metrics,
    List<string> TransformerNames
);
