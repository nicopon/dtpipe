using System;
using System.Collections.Generic;
using System.Linq;
using DtPipe.Contracts;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using DtPipe.Core.Pipelines.Dag;

namespace DtPipe.Cli.Pipeline;

public static class PipelineValidator
{
    /// <summary>
    /// The aliases of a source list are separated by commas and 'ref' is a key of its own: an alias that
    /// carries a bracket or a colon is a list or a key written inside the string of 'from' or 'input'.
    /// </summary>
    private static string MisplacedList(string alias) =>
        alias.IndexOfAny(['[', ']', ':']) < 0
            ? string.Empty
            : " 'from:' takes branch aliases separated by commas, and 'ref:' is a key of its own, a list: "
            + "neither is written inside 'from:' or 'input:'.";

    public static List<string> Validate(JobDagDefinition dag, Dictionary<string, JobDefinition> jobs, IEnumerable<IStreamTransformerFactory> processorFactories)
    {
        var errors = new List<string>();

        // 1. Topology Validation
        var definedAliases = dag.Branches.Select(b => b.Alias).ToHashSet(StringComparer.OrdinalIgnoreCase);
        foreach (var branch in dag.Branches)
        {
            foreach (var from in branch.StreamingAliases)
            {
                if (!definedAliases.Contains(from))
                    errors.Add($"Branch '{branch.Alias}' depends on unknown source '{from}'.{MisplacedList(from)}");
            }

            foreach (var @ref in branch.RefAliases)
            {
                if (!definedAliases.Contains(@ref))
                    errors.Add($"Branch '{branch.Alias}' refers to unknown branch '{@ref}'.{MisplacedList(@ref)}");
            }
        }

        // 2. A source of 'from' / 'ref' must be a branch that publishes a channel, and a branch
        //    publishes one only when it has no 'output:' of its own (DagOrchestrator pre-registers
        //    channels for output-less branches). Without this the run reaches the processor and
        //    dies on "An Arrow channel with the alias 'x' is not registered", which names an
        //    internal object and neither the cause nor the fix. Building two related tables is the
        //    shape that hits it: the table everyone reads must be produced by one branch and
        //    written by another.
        foreach (var branch in dag.Branches)
        {
            var writing = branch.StreamingAliases.Concat(branch.RefAliases)
                .Distinct(StringComparer.OrdinalIgnoreCase)
                .Where(upstream => definedAliases.Contains(upstream)   // an unknown one is reported above
                                   && jobs.TryGetValue(upstream, out var source) && !string.IsNullOrEmpty(source.Output))
                .ToList();
            if (writing.Count == 0) continue;

            // One message per reading branch, however many of its sources write: the same rule
            // repeated once per source reads as several faults and is cut off first when a caller
            // shows only the head of the list.
            var names = string.Join(", ", writing.Select(w => $"'{w}'"));
            var plural = writing.Count > 1;
            errors.Add($"Branch '{branch.Alias}' reads {(plural ? "branches" : "branch")} {names}, but "
                     + $"{(plural ? "each has an" : $"'{writing[0]}' has an")} 'output:' of its own and "
                     + $"therefore publishes nothing to read. A branch either writes to a target or feeds other "
                     + $"branches, never both: drop the 'output:' from {(plural ? "each of them" : $"'{writing[0]}'")} and add "
                     + $"{(plural ? "for each" : "")} a branch that does the writing "
                     + $"({string.Join(", ", writing.Select(w => $"'from: {w}'"))} plus the 'output:'; the old 'output:' "
                     + $"and its provider-options move to that branch, so the target is still written).");
        }

        // 3. A 'ref' is materialised for a stream processor to query, so a branch declaring one
        //    without a processor has no consumer for it: the referenced branch was read in full
        //    and discarded, and the run reported success over a result missing its columns
        //    entirely. Writing '--query' where a processor was meant produces exactly that shape.
        foreach (var branch in dag.Branches)
        {
            if (branch.RefAliases.Count == 0 || branch.HasStreamTransformer) continue;

            var refs = string.Join(",", branch.RefAliases);
            errors.Add($"Branch '{branch.Alias}' declares ref '{refs}' but runs no stream processor, "
                     + $"so '{refs}' would be read and discarded. A ref exists for a processor to query: "
                     + $"add one to this branch{ProcessorTriggers(processorFactories)}, or drop the ref.");
        }

        // 4. A stream-processor branch consumes the branches it names, never an input of its own:
        //    the orchestrator injects no reader into it, and the input is not merely ignored — it
        //    is never opened. Measured: a processor branch pointed at a path that does not exist
        //    runs to completion and exits 0, while the same path without a processor fails on
        //    FileNotFoundException. So an input declared here is a source nothing reads, and
        //    nothing said so.
        //
        //    Written against HasStreamTransformer rather than any flag, so a processor added
        //    later is covered without editing this.
        foreach (var branch in dag.Branches)
        {
            if (!branch.HasStreamTransformer || string.IsNullOrEmpty(branch.Input)) continue;

            var input = DtPipe.Core.Security.ConnectionStringSanitizer.Redact(branch.Input);
            // The sources a caller meant to read are often named inside the input it wrote ('ref: [a, b]'):
            // those that write to a target are the next refusal, so say it now rather than one round later.
            var written = System.Text.RegularExpressions.Regex.Split(branch.Input, @"[^\w\-]+")
                .Where(token => token.Length > 0 && jobs.TryGetValue(token, out var named) && !string.IsNullOrEmpty(named.Output)
                                && !token.Equals(branch.Alias, StringComparison.OrdinalIgnoreCase))
                .Distinct(StringComparer.OrdinalIgnoreCase)
                .ToList();
            var writes = written.Count == 0 ? string.Empty
                : $" {string.Join(", ", written.Select(w => $"'{w}'"))} {(written.Count > 1 ? "write" : "writes")} to a target, "
                + $"so {(written.Count > 1 ? "each" : "it")} must give up its 'output:' to a branch of its own before this branch can read {(written.Count > 1 ? "them" : "it")}.";

            errors.Add($"Branch '{branch.Alias}' runs the '{branch.ProcessorName}' processor and also "
                     + $"declares the input '{input}', which a processor branch never reads — it is not "
                     + $"even opened. Give that source a branch of its own and name it here "
                     + $"(--from <alias> on the command line, 'from:' in a job file), or drop the input.{writes} "
                     + $"A branch that is read has no 'output:' of its own.");
        }

        // 5. Loop detection
        var cyclic = HasCycle(dag);
        if (cyclic)
            errors.Add("Circular dependency detected in pipeline graph.");

        // 6. Cursor state file uniqueness
        errors.AddRange(CursorStateValidator.Validate(dag, jobs));

        // 7. Contract file uniqueness — same rule as the state file, same helper
        BranchPathClaims.RejectShared(
            errors, dag, jobs,
            job => job.ContractSave,
            "Contract file",
            "Each branch produces its own schema, so it needs its own --contract-save path.");

        // 8. A metrics file tells of one branch: written by several, which run at once, it is no JSON, and nothing in it names
        //    the branch it counts.
        var measured = dag.Branches
            .Where(b => jobs.TryGetValue(b.Alias, out var job) && !string.IsNullOrEmpty(job.MetricsPath))
            .Select(b => $"'{b.Alias}'").ToList();
        if (measured.Count > 1)
            errors.Add($"--metrics-path ('metrics-path' in a job file) writes the metrics of one branch, and {measured.Count} branches of "
                     + $"this run would write theirs: {string.Join(", ", measured)}. Drop it, the results printed at the end count the "
                     + "rows of each branch, or give 'metrics-path' to one branch alone in a job file.");

        // 9. A branch with no output that nothing reads writes nowhere: every row it processes is
        //    read and discarded silently. Played 2026-09-23: a two-branch job where one alias was
        //    simply dropped from the command line exited 0 having read and thrown away everything.
        //    Being read via 'from:'/'ref:' is the legitimate output-less shape (check 2 above);
        //    this is what remains once that shape is excluded.
        var readAliases = dag.Branches
            .SelectMany(b => b.StreamingAliases.Concat(b.RefAliases))
            .ToHashSet(StringComparer.OrdinalIgnoreCase);

        foreach (var branch in dag.Branches)
        {
            if (!jobs.TryGetValue(branch.Alias, out var job) || !string.IsNullOrEmpty(job.Output)) continue;
            if (readAliases.Contains(branch.Alias)) continue;

            errors.Add($"Branch '{branch.Alias}' has no output and nothing reads it, so every row it "
                     + "processes would be read and discarded. Write '-o null:' ('output: \"null:\"' "
                     + "in a job file) to read without writing.");
        }

        // 10. At most one branch may read 'arrow:-' (stdin) and at most one may write it (stdout):
        //    each is one process-wide stream. This holds whether or not --bind-input/--bind-output
        //    is used — binding replaces 'arrow:-' with a real location, but two branches left
        //    unbound on the same standard stream is unverified behaviour either way.
        var stdinReaders = dag.Branches.Where(b => jobs.TryGetValue(b.Alias, out var j) && j.Input == "arrow:-")
                                        .Select(b => b.Alias).ToList();
        if (stdinReaders.Count > 1)
            errors.Add($"More than one branch reads 'arrow:-' (stdin): {string.Join(", ", stdinReaders)}. "
                     + "Only one reader of stdin is possible; bind each to its own location with --bind-input.");

        var stdoutWriters = dag.Branches.Where(b => jobs.TryGetValue(b.Alias, out var j) && j.Output == "arrow:-")
                                         .Select(b => b.Alias).ToList();
        if (stdoutWriters.Count > 1)
            errors.Add($"More than one branch writes 'arrow:-' (stdout): {string.Join(", ", stdoutWriters)}. "
                     + "Only one writer of stdout is possible; bind each to its own location with --bind-output.");

        // 11. A step reads a branch once, whatever the branches in between.
        if (!cyclic) errors.AddRange(BranchesReadMoreThanOnce(dag));

        // 12. A schema is declared for a source, so a branch with none of its own would run past it. A contract that stands in for
        //     the source ('from-contract') is held to it as the source is.
        foreach (var branch in dag.Branches)
        {
            if (!jobs.TryGetValue(branch.Alias, out var job)) continue;
            if (DeclaredSchema.ModeRefusal(job.SchemaLoadMode) is { } mode)
                errors.Add($"Branch '{branch.Alias}': {mode}");
            else if (job.SchemaLoadMode is not null && DeclaredSchema.NameIn(job) is null)
                errors.Add($"Branch '{branch.Alias}' sets {DeclaredSchema.ModeKey} and declares no schema: name one with {DeclaredSchema.Key}.");
            if (string.IsNullOrEmpty(job.SchemaLoad)) continue;

            var fedBy = branch.HasStreamTransformer || branch.StreamingAliases.Count > 0 ? "other branches"
                : !string.IsNullOrEmpty(job.FromCheckpoint) ? "a checkpoint"
                : null;
            if (fedBy is not null)
                errors.Add($"Branch '{branch.Alias}' declares {DeclaredSchema.Key} '{job.SchemaLoad}' and reads {fedBy}: a schema is declared "
                         + "for a source, on the branch that reads it.");
        }

        return errors;
    }

    /// <summary>
    /// One refusal for each step two of whose inputs come from one branch, naming the nearest they share.
    /// The rows of a branch go to all its readers batch by batch, through channels that hold a few batches. A step may read
    /// one input to its end before another: the channel of the one that waits fills, stops the branch both come from, and the
    /// run never ends. An alias given twice has one channel, which its second reading finds empty.
    /// </summary>
    private static IEnumerable<string> BranchesReadMoreThanOnce(JobDagDefinition dag)
    {
        var sources = SourcesOf(dag);
        foreach (var branch in dag.Branches)
        {
            var inputs = sources[branch.Alias].Select(alias => (Alias: alias, Origins: OriginsOf(alias, sources))).ToList();
            List<string> ReadingsOf(string origin) =>
                [.. inputs.Where(i => i.Origins.Contains(origin, StringComparer.OrdinalIgnoreCase)).Select(i => $"'{i.Alias}'")];

            var shared = inputs.SelectMany(i => i.Origins).FirstOrDefault(origin => ReadingsOf(origin).Count > 1);
            if (shared is null) continue;

            yield return $"Branch '{branch.Alias}' reads '{shared}' more than once, as {string.Join(" and ", ReadingsOf(shared))}: "
                       + "a step reads a branch once, since one reading can wait for the other without end. Give the second reading a copy of "
                       + $"'{shared}' under another alias, which opens its source again, or do both in one SQL step over "
                       + $"'{shared}', whose query may read a CTE of it several times.";
        }
    }

    /// <summary><paramref name="alias"/>, then the branches its rows come from, the nearest first.</summary>
    private static List<string> OriginsOf(string alias, Dictionary<string, List<string>> sources)
    {
        var origins = new List<string> { alias };
        for (var i = 0; i < origins.Count; i++)
        {
            if (!sources.TryGetValue(origins[i], out var upstream)) continue;
            origins.AddRange(upstream.Except(origins, StringComparer.OrdinalIgnoreCase));
        }
        return origins;
    }

    private static Dictionary<string, List<string>> SourcesOf(JobDagDefinition dag) => dag.Branches.ToDictionary(
        b => b.Alias,
        b => b.StreamingAliases.Concat(b.RefAliases).ToList(),
        StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// The ways in to each processor the catalogue actually carries, in YAML and on the command line.
    /// The validator judges a job whatever surface wrote it, so a message naming only flags misleads a
    /// job file's author. Naming one processor in a message would be wrong the day one is added,
    /// renamed or retired: <see cref="ProcessorActivation"/> reads each factory's own declaration.
    /// </summary>
    private static string ProcessorTriggers(IEnumerable<IStreamTransformerFactory> processorFactories)
    {
        var ways = processorFactories
            .OrderBy(f => f.ComponentName, StringComparer.Ordinal)
            .Select(ProcessorActivation.Describe)
            .ToList();

        return ways.Count == 0 ? string.Empty : $" ({string.Join("; ", ways)})";
    }

    private static bool HasCycle(JobDagDefinition dag)
    {
        var adj = SourcesOf(dag);

        var visited = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var stack = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        foreach (var node in adj.Keys)
        {
            if (CheckCycle(node, adj, visited, stack)) return true;
        }

        return false;
    }

    private static bool CheckCycle(string node, Dictionary<string, List<string>> adj, HashSet<string> visited, HashSet<string> stack)
    {
        if (stack.Contains(node)) return true;
        if (visited.Contains(node)) return false;

        visited.Add(node);
        stack.Add(node);

        if (adj.TryGetValue(node, out var neighbors))
        {
            foreach (var neighbor in neighbors)
            {
                if (CheckCycle(neighbor, adj, visited, stack)) return true;
            }
        }

        stack.Remove(node);
        return false;
    }
}
