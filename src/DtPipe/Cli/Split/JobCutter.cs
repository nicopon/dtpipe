using System.Reflection;
using DtPipe.Cli.Pipeline;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using DtPipe.Core.Pipelines;
using DtPipe.Core.Security;
using DtPipe.Jobs;
using YamlDotNet.Serialization.NamingConventions;

namespace DtPipe.Cli.Split;

/// <summary>The two halves of a cut. Whether a job may be cut at all is <see cref="JobCutter.Inspect"/>'s answer.</summary>
public sealed record CutResult(
    Dictionary<string, JobDefinition> Producer,
    Dictionary<string, JobDefinition> Consumer);

/// <summary>
/// The two grounds on which a job is refused, both of which are properties of the job as written
/// rather than of where it is cut — so they are decidable before it runs, and are.
/// </summary>
public sealed record CutInspection(
    IReadOnlyList<string> Literals,
    IReadOnlyList<string> UnplaceableOptionBlocks)
{
    public bool IsCuttable => Literals.Count == 0 && UnplaceableOptionBlocks.Count == 0;
}

/// <summary>
/// Splits one branch of a job in two at a stage boundary, joining the halves with an Arrow link.
///
/// <para>
/// <b>The producer is the cut branch alone; the consumer is the whole job with that branch's source
/// replaced by the link.</b> A single-branch job yields the obvious pair, and a DAG keeps its other
/// branches on the consumer side instead of being refused.
/// </para>
///
/// <para>
/// Every field crosses unchanged unless the cut determines its side: what governs reading goes to
/// the producer, what governs writing to the consumer. The two diagnostic paths go to neither —
/// one path cannot describe two runs.
/// </para>
///
/// <para>
/// A provider-options block is placed by which side's component owns it, resolved through
/// <see cref="ComponentSelector"/> like every other routing site. A block neither component owns is
/// not guessed at: a <c>--duck-init</c> mounting a third database may serve either half, and the
/// cut stops naming the block. Guessing is how a credential reaches the wrong team's repository,
/// which is the whole reason this gate exists.
/// </para>
/// </summary>
public static class JobCutter
{
    /// <summary>
    /// What the halves meet on. Arrow, and not a user choice: a text link loses the types — a
    /// <c>DECIMAL(18,4)</c> arrives as a <c>Double</c> through JSONL, and <c>NULL</c> cannot be told
    /// from an empty string through CSV — and with them the one schema both halves agree on, which
    /// is what a contract is derived from. Being no one's option is also what lets it be replaced
    /// by a hub without any command line changing.
    /// </summary>
    public const string Link = "arrow:-";

    /// <summary>
    /// Asks whether the job can be cut at all, without saying where. Neither ground depends on the
    /// cut index, so neither needs the run that establishes it.
    /// </summary>
    public static CutInspection Inspect(
        Dictionary<string, JobDefinition> jobs,
        string alias,
        IEnumerable<IStreamReaderFactory> readerFactories,
        IEnumerable<IDataWriterFactory> writerFactories)
        => new(FindLiterals(jobs),
               SplitProviderOptions(jobs[alias], readerFactories, writerFactories).Unplaceable);

    public static CutResult Cut(
        Dictionary<string, JobDefinition> jobs,
        string alias,
        int at,
        IEnumerable<IStreamReaderFactory> readerFactories,
        IEnumerable<IDataWriterFactory> writerFactories)
    {
        var job = jobs[alias];
        var transformers = job.Transformers ?? new List<TransformerConfig>();
        var upstream = transformers.Take(at).ToList();
        var downstream = transformers.Skip(at).ToList();

        var options = SplitProviderOptions(job, readerFactories, writerFactories);

        // The producer has no target of its own; the consumer reads a finished stream, so nothing
        // there still has a source to bound, resume from or sample.
        var producerJob = Without(job, BranchSides.Write.Concat(BranchSides.Diagnostics)) with
        {
            Output = Link,
            Transformers = upstream.Count > 0 ? upstream : null,
            ProviderOptions = options.Reader,
        };

        var consumerJob = Without(job, BranchSides.Read.Concat(BranchSides.Diagnostics)) with
        {
            Input = Link,
            Transformers = downstream.Count > 0 ? downstream : null,
            ProviderOptions = options.Writer,
        };

        var consumer = new Dictionary<string, JobDefinition>(jobs, StringComparer.OrdinalIgnoreCase)
        {
            [alias] = consumerJob,
        };
        var producer = new Dictionary<string, JobDefinition>(StringComparer.OrdinalIgnoreCase)
        {
            [alias] = producerJob,
        };

        return new CutResult(producer, consumer);
    }

    /// <summary>
    /// Every credential the job spells out, across <b>all</b> its branches: the cut copies the
    /// branches it did not touch into the consumer file verbatim, so one of theirs lands in a
    /// repository just as surely as the cut branch's own.
    /// </summary>
    private static List<string> FindLiterals(Dictionary<string, JobDefinition> jobs)
    {
        var found = new List<string>();

        foreach (var (alias, job) in jobs.OrderBy(kv => kv.Key, StringComparer.Ordinal))
        {
            if (ConnectionStringSanitizer.CarriesLiteralSecret(job.Input)) found.Add($"{alias}.input");
            if (ConnectionStringSanitizer.CarriesLiteralSecret(job.Output)) found.Add($"{alias}.output");

            if (job.ProviderOptions is null) continue;
            foreach (var (block, entries) in job.ProviderOptions.OrderBy(kv => kv.Key, StringComparer.Ordinal))
                foreach (var (key, value) in entries.OrderBy(kv => kv.Key, StringComparer.Ordinal))
                    if (ConnectionStringSanitizer.CarriesLiteralSecret(value as string))
                        found.Add($"{alias}.provider-options.{block}.{key}");
        }

        return found;
    }

    private static (Dictionary<string, Dictionary<string, object?>>? Reader,
                    Dictionary<string, Dictionary<string, object?>>? Writer,
                    List<string> Unplaceable)
        SplitProviderOptions(
            JobDefinition job,
            IEnumerable<IStreamReaderFactory> readerFactories,
            IEnumerable<IDataWriterFactory> writerFactories)
    {
        var unplaceable = new List<string>();
        if (job.ProviderOptions is not { Count: > 0 }) return (null, null, unplaceable);

        var owners = OwnersOf(job.Input, job.Output, job.ProviderOptions.Keys, readerFactories, writerFactories);
        unplaceable.AddRange(owners.Unplaceable);

        var readerBlocks = new Dictionary<string, Dictionary<string, object?>>(StringComparer.OrdinalIgnoreCase);
        var writerBlocks = new Dictionary<string, Dictionary<string, object?>>(StringComparer.OrdinalIgnoreCase);

        foreach (var (key, entries) in job.ProviderOptions)
        {
            if (owners.Reader.Contains(key)) readerBlocks[key] = entries;
            else if (owners.Writer.Contains(key)) writerBlocks[key] = entries;
        }

        return (readerBlocks.Count > 0 ? readerBlocks : null,
                writerBlocks.Count > 0 ? writerBlocks : null,
                unplaceable);
    }

    /// <summary>
    /// Which of a branch's provider-options blocks its reader owns and which its writer owns, from
    /// the components behind <paramref name="input"/> and <paramref name="output"/>. A block neither
    /// owns is listed in <c>Unplaceable</c>, never guessed at. The one reading of a block's side,
    /// for a cut and for the designer's source and sink cards.
    /// </summary>
    public static (IReadOnlySet<string> Reader, IReadOnlySet<string> Writer, IReadOnlyList<string> Unplaceable) OwnersOf(
        string? input,
        string? output,
        IEnumerable<string> blocks,
        IEnumerable<IStreamReaderFactory> readerFactories,
        IEnumerable<IDataWriterFactory> writerFactories)
    {
        var reader = PipelineToJobConverter.ResolveFactory(input, readerFactories);
        var writer = PipelineToJobConverter.ResolveFactory(output, writerFactories);

        var readerKeys = KeysOwnedBy(reader?.ComponentName, "-reader", reader?.BorrowedOptionTypesFor(input));
        var writerKeys = KeysOwnedBy(writer?.ComponentName, "-writer", writer?.BorrowedOptionTypesFor(output));

        // The plain key belongs to whichever side answers to it — unless both do, which is why the
        // exporter suffixes both entries when a csv: reader feeds a csv: writer, and why an azure: block
        // between an az:// reader and a Delta table in Azure is not guessed at. A plain key that survives
        // that case is owned by neither side in a way anyone can read off it.
        foreach (var shared in readerKeys.Where(writerKeys.Contains).ToList())
        {
            readerKeys.Remove(shared);
            writerKeys.Remove(shared);
        }

        var unplaceable = blocks.Where(b => !readerKeys.Contains(b) && !writerKeys.Contains(b)).ToList();
        return (readerKeys, writerKeys, unplaceable);
    }

    private static readonly JobDefinition Unset = new();

    private static readonly Dictionary<string, PropertyInfo> KeyProperties = typeof(JobDefinition).GetProperties()
        .ToDictionary(p => HyphenatedNamingConvention.Instance.Apply(p.Name), StringComparer.Ordinal);

    /// <summary>
    /// A copy of the job with each key, named as a job file names it, back at its default. A key
    /// <see cref="JobDefinition"/> does not have throws: a side list that names nothing is a list
    /// that drifted.
    /// </summary>
    internal static JobDefinition Without(JobDefinition job, IEnumerable<string> keys)
    {
        var copy = job with { };
        foreach (var key in keys)
        {
            var property = KeyProperties.TryGetValue(key, out var p) ? p
                : throw new InvalidOperationException($"'{key}' is not a branch key.");
            property.SetValue(copy, property.GetValue(Unset));
        }
        return copy;
    }

    /// <summary>
    /// The blocks a side answers to: its component's, plain and suffixed, and those of the providers it borrows options from
    /// (<see cref="IDataFactory.BorrowedOptionTypesFor"/>: a Delta table in Azure answers to <c>azure</c> and <c>azure-writer</c>).
    /// </summary>
    private static HashSet<string> KeysOwnedBy(string? component, string suffix, IEnumerable<Type>? borrowed)
    {
        var keys = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        if (string.IsNullOrEmpty(component)) return keys;
        keys.Add(component);
        keys.Add(component + suffix);
        foreach (var prefix in (borrowed ?? []).Select(FlagNameDeriver.GetPrefix).Where(p => p.Length > 0))
        {
            keys.Add(prefix);
            keys.Add(prefix + suffix);
        }
        return keys;
    }
}
