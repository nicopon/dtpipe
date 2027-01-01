namespace DtPipe.Transformers.Abstract;

/// <summary>The order in which a step writes its templates: <c>--format</c>, and those of <c>--fake</c>.</summary>
internal static class TemplateOrder
{
    /// <summary>
    /// The ranks of <paramref name="templates"/>, each after those of the templates it reads. One that reads its own column reads the
    /// value that came.
    /// </summary>
    /// <param name="step">What the templates are, to open the message of a refusal.</param>
    /// <param name="templates">The column each template writes, by rank, and the columns it reads.</param>
    /// <exception cref="InvalidOperationException">Templates read each other's column.</exception>
    public static int[] Of(string step, IReadOnlyDictionary<int, int[]> templates)
    {
        var order = new List<int>();
        var open = new HashSet<int>();
        foreach (var rank in templates.Keys.Order()) Visit(rank);
        return [.. order];

        void Visit(int rank)
        {
            if (!templates.TryGetValue(rank, out var read) || order.Contains(rank)) return;
            if (!open.Add(rank)) throw new InvalidOperationException($"Cycle detected in {step} dependencies for column index {rank}.");

            foreach (var source in read)
                if (source != rank) Visit(source);
            order.Add(rank);
        }
    }
}
