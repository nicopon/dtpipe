using System;
using System.Collections.Generic;
using System.ComponentModel;
using System.IO;
using System.Linq;
using System.Reflection;
using System.Text.Json;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Attributes;
using DtPipe.Core.Options;
using DtPipe.Cli.Infrastructure;
using DtPipe.Cli.Pipeline;
using DtPipe.Jobs;

namespace DtPipe.Cli.Mcp;

public class McpHelpService : IMcpHelpService
{
    private readonly IEnumerable<IStreamReaderFactory> _readerFactories;
    private readonly IEnumerable<IDataTransformerFactory> _transformerFactories;
    private readonly IEnumerable<IDataWriterFactory> _writerFactories;
    private readonly IEnumerable<IStreamTransformerFactory> _processorFactories;

    public McpHelpService(
        IEnumerable<IStreamReaderFactory> readerFactories,
        IEnumerable<IDataTransformerFactory> transformerFactories,
        IEnumerable<IDataWriterFactory> writerFactories,
        IEnumerable<IStreamTransformerFactory> processorFactories)
    {
        _readerFactories = readerFactories;
        _transformerFactories = transformerFactories;
        _writerFactories = writerFactories;
        _processorFactories = processorFactories;
    }

    public string GetGeneralHelp()
    {
        using var sw = new StringWriter();
        sw.WriteLine("dtpipe — Data streaming & anonymization engine");
        sw.WriteLine();
        // No execution tool is named here. The planner role is told 'execute-yaml-job' is
        // unavailable to it and must not be looked for (F1), and this text is served to it too:
        // naming the tool made the first call of a planning session contradict its own role prompt.
        sw.WriteLine("YAML JOB USAGE (RECOMMENDED FOR AGENTS):");
        sw.WriteLine("  A pipeline is described as a YAML job, and every tool taking a pipeline takes one.");
        sw.WriteLine("  This is highly structured and completely avoids command-line quoting or shell escaping issues.");
        sw.WriteLine();
        sw.WriteLine("YAML JOB STRUCTURE:");
        sw.WriteLine("  A YAML job configuration is defined by named branches (typically 'main' for simple pipelines):");
        sw.WriteLine("  main:");
        sw.WriteLine("    input: \"<adapter-prefix>:<connection-string-or-file>\"");
        sw.WriteLine("    output: \"<adapter-prefix>:<connection-string-or-file>\"");
        sw.WriteLine("    provider-options:           # Optional: adapter-specific settings");
        sw.WriteLine("      <adapter-name>-reader:");
        sw.WriteLine("        <option-name>: <option-value>");
        sw.WriteLine("      <adapter-name>-writer:");
        sw.WriteLine("        <option-name>: <option-value>");
        sw.WriteLine("    transformers:               # Optional: list of transformers");
        sw.WriteLine("      - type: <transformer-name>");
        sw.WriteLine("        mappings:               # Column-level transformations");
        sw.WriteLine("          <column-name>: <expression_or_faker>");
        sw.WriteLine("        options:                # Transformer-level options");
        sw.WriteLine("          <option-name>: <option-value>");
        sw.WriteLine();
        sw.WriteLine("CONNECTION STRINGS:");
        sw.WriteLine("  - Connection strings follow the format '<provider-prefix>:<path-or-connection-string>'.");
        sw.WriteLine("  - File providers read/write file paths or '-' for STDIN/STDOUT.");
        sw.WriteLine("  - Database providers use ADO.NET connection strings (semicolon-separated Key=Value; pairs).");
        sw.WriteLine("  - An adapter's example shows the minimum keys required, not the full set. ADO.NET fixes the");
        sw.WriteLine("    Key=Value form but not the vocabulary: the complete option list belongs to that provider's");
        sw.WriteLine("    .NET driver, named in its adapter help.");
        sw.WriteLine("  - Call 'get-adapter-help <adapter-name>' to inspect the exact connection string syntax and options for any adapter.");
        sw.WriteLine();
        sw.WriteLine("DAG TOPOLOGIES & ROUTING IN YAML:");
        sw.WriteLine("  dtpipe can execute multi-branch pipelines forming a Directed Acyclic Graph (DAG) by defining multiple named branches.");
        sw.WriteLine("  Note: Branch aliases are used as table names in SQL queries. Prefer simple alphanumeric alias names without hyphens (e.g. 'branch1', 'sales') or enclose hyphenated names in double quotes in SQL (e.g. \"sales-branch\").");
        sw.WriteLine("  branch1:");
        sw.WriteLine("    input: \"<adapter1>:<source1>\"");
        sw.WriteLine("  branch2:");
        sw.WriteLine("    input: \"<adapter2>:<source2>\"");
        sw.WriteLine("  main:");
        sw.WriteLine("    from: \"branch1\"            # Streaming alias source");
        sw.WriteLine("    ref: [ \"branch2\" ]         # Preloaded lookup references");
        sw.WriteLine("    provider-options:");
        sw.WriteLine("      <processor-key>:           # a branch with 'ref' runs a stream processor: see STREAM PROCESSORS");
        sw.WriteLine("        <processor-option>: <value>");
        sw.WriteLine("    output: \"<adapter3>:<target>\"");
        // The rule that decides whether a topology can exist at all, and the one the grammar above
        // does not show: branch1 and branch2 are readable precisely because neither has an output.
        sw.WriteLine("  A branch is readable ('from'/'ref') only while it has NO 'output:' of its own:");
        sw.WriteLine("  a branch either writes to a target or feeds other branches, never both. To write");
        sw.WriteLine("  a table AND join on it, produce it in one branch and write it from a second:");
        sw.WriteLine("    products:        { input: \"...\" }                    # produces, writes nothing");
        sw.WriteLine("    write_products:  { from: products, output: \"...\" }   # writes it");
        sw.WriteLine("    sales:           { from: seed, ref: [products], ... } # joins on it");
        // A brick reference is the one form of a branch the engine never sees; the scheme is read from BrickRef, and the text
        // names no tool of a host, since this help is served by every host.
        sw.WriteLine($"  A branch can read or write a brick that a node of a distributed pipeline exposes: a source is 'input: {BrickRef.Format("<node>", "<brick>")}' alone,");
        sw.WriteLine($"  a sink is 'output: {BrickRef.Format("<node>", "<brick>")}' with the one branch it reads in 'from'. The node composes the rest of the branch, so it carries no other key.");
        // What a runner refuses is RunnerReach's list, so the help cannot name a key the check does not refuse, or miss one.
        sw.WriteLine("  In a job that reads or writes a brick, every source and every target is a brick: each other branch runs on a runner");
        sw.WriteLine("  of the coordinator, which holds no data. Such a branch reads only 'from'/'ref', writes only to the branches that read it,");
        sw.WriteLine($"  and has no 'input', 'output', {string.Join(", ", RunnerReach.Places.Select(p => $"'{p}'"))} or '{RunnerReach.InitScript}' of its own.");
        sw.WriteLine("  A source or a target no node offers yet is declared by whoever runs a node that holds it, under a node identity a");
        sw.WriteLine("  coordinator administrator grants: 'dtpipe node -o <adapter>:<target> --alias <brick> --coordinator <url>' (a sink),");
        sw.WriteLine("  '-i' for a source. A job with no brick runs on the machine that runs it.");
        WriteStreamProcessors(sw);
        sw.WriteLine();
        sw.WriteLine("VALUE RESOLUTION & INLINE INTERPOLATION:");
        sw.WriteLine("  Values are resolved sequentially prior to execution:");
        sw.WriteLine("  - @/path/to/file             Loads full content from file.");
        sw.WriteLine("  - keyring://<alias>          Loads secret value from OS Keyring.");
        sw.WriteLine("  - ${{ENV_VAR}}               Substitutes environment variable.");
        sw.WriteLine("  - ${{keyring://<alias>}}     Substitutes inline keyring secret.");
        sw.WriteLine("  - ${{cursor://path|default}}  Substitutes incremental cursor value from a state file.");
        sw.WriteLine();
        // The two keys were listed alone, and that is what a job written from this block does:
        // it tracks and filters nothing, so every run re-reads the source and appends it again —
        // 50 rows, then 100. The interpolation is the half that filters; naming the keys without
        // it teaches the duplicate.
        sw.WriteLine("INCREMENTAL SYNC (load only what is new since the last run):");
        sw.WriteLine("  Define these keys directly in the branch root:");
        sw.WriteLine("  - cursor: <column_name>        Track the highest value seen in this column.");
        sw.WriteLine("  - state: <path_to_state_file>  Where that value is kept between runs.");
        sw.WriteLine("  These two only TRACK. What FILTERS is ${{cursor://<path_to_state_file>|<default>}},");
        sw.WriteLine("  which you place yourself:");
        sw.WriteLine("  - in the reader's query, for a source that takes one — the source does the filtering;");
        sw.WriteLine("  - otherwise in a filter transformer expression — every row is read, then dropped.");
        sw.WriteLine("  Without it, every run re-reads the whole source and writes it again.");
        sw.WriteLine("  Call 'list-cursors' for the state files a workspace already holds.");
        sw.WriteLine();

        // 'list-checkpoints' and 'read-checkpoint' describe reading a checkpoint and say nothing
        // about producing one, and this text said nothing at all — so the branch keys that create
        // it were reachable only by guessing. Asked to iterate on a transformation without
        // re-reading the source, a recorded session built its own Arrow files in a temp directory
        // and failed three dry-runs on channels it had invented.
        sw.WriteLine("CHECKPOINTS (iterate on a transformation without re-reading the source):");
        sw.WriteLine("  Define these keys directly in the branch root:");
        sw.WriteLine("  - checkpoint: <name>         Materialise this branch's output in the session store.");
        sw.WriteLine("  - from-checkpoint: <key>     Read from a stored checkpoint instead of 'input'.");
        sw.WriteLine("  - session: <name>            Session the checkpoints belong to (optional).");
        sw.WriteLine("  Call 'list-checkpoints' for the keys a session already holds.");
        sw.WriteLine();

        sw.WriteLine("ADAPTERS:");
        foreach (var a in Adapters())
            sw.WriteLine($"  {a.Name.PadRight(14)} ({a.Roles}) {a.Description}");
        sw.WriteLine("  To see connection string rules, YAML schema options, and examples for a specific adapter, call 'get-adapter-help <adapter-name>'.");
        sw.WriteLine();

        sw.WriteLine("TRANSFORMERS:");
        foreach (var t in Transformers())
            sw.WriteLine($"  {t.Name.PadRight(14)} {t.Description}");
        sw.WriteLine("  To see YAML schema mappings, options, and examples for a specific transformer, call 'get-transformer-help <transformer-name>'.");
        sw.WriteLine();

        return sw.ToString();
    }

    /// <summary>
    /// The adapter catalogue as a caller discovering it sees it. The description is the
    /// component's own <see cref="DescriptionAttribute"/> — the same one
    /// <see cref="GetAdapterHelp"/> prints — so a listing cannot drift from the detailed help.
    /// The reader's is preferred when both roles carry one; the roles say which are available.
    /// </summary>
    public IReadOnlyList<ComponentSummary> Adapters()
    {
        var readers = _readerFactories.ToDictionary(f => f.ComponentName.ToLowerInvariant(), f => f.OptionsType, StringComparer.OrdinalIgnoreCase);
        var writers = _writerFactories.ToDictionary(f => f.ComponentName.ToLowerInvariant(), f => f.OptionsType, StringComparer.OrdinalIgnoreCase);

        return readers.Keys.Union(writers.Keys, StringComparer.OrdinalIgnoreCase)
            .OrderBy(n => n, StringComparer.Ordinal)
            .Select(name =>
            {
                var hasReader = readers.TryGetValue(name, out var readerType);
                var hasWriter = writers.TryGetValue(name, out var writerType);
                var roles = hasReader && hasWriter ? "reader, writer" : hasReader ? "reader" : "writer";
                return new ComponentSummary(name, roles, Describe(hasReader ? readerType : writerType));
            })
            .ToList();
    }

    /// <inheritdoc />
    public IReadOnlyList<ComponentSummary> Transformers()
        => _transformerFactories
            .Select(f => new ComponentSummary(f.ComponentName.ToLowerInvariant(), "transformer", Describe(f.OptionsType)))
            .OrderBy(c => c.Name, StringComparer.Ordinal)
            .ToList();

    /// <inheritdoc />
    public IReadOnlyList<ProcessorSummary> Processors()
        => _processorFactories
            .GroupBy(f => f.ComponentName, StringComparer.OrdinalIgnoreCase)
            .Select(g => g.First())
            .OrderBy(f => f.ComponentName, StringComparer.Ordinal)
            .Select(f => new ProcessorSummary(
                f.ComponentName.ToLowerInvariant(),
                f.Description,
                ProcessorActivation.YamlKey(f),
                ProcessorActivation.CliForms(f),
                ProcessorActivation.Arity(f.MinStreams, f.MaxStreams),
                ProcessorActivation.Arity(f.MinLookups, f.MaxLookups),
                f.UsageNotes))
            .ToList();

    /// <summary>
    /// The processors' section of the general help, read off each factory: what selects it, what it
    /// asks of the branches around it, and the notes it owns. Nothing here names a processor.
    /// </summary>
    private void WriteStreamProcessors(TextWriter sw)
    {
        var processors = Processors();
        if (processors.Count == 0) return;

        sw.WriteLine();
        sw.WriteLine("STREAM PROCESSORS (what a branch with 'from'/'ref' runs; the provider-options key selects it):");
        sw.WriteLine("  Write ONE 'provider-options:' mapping per branch: the processor's key sits beside the adapter keys,");
        sw.WriteLine("  and a second 'provider-options:' in the same branch is refused.");
        foreach (var p in processors)
        {
            sw.WriteLine();
            sw.WriteLine($"  {p.Name}{(p.Description.Length == 0 ? string.Empty : " - " + p.Description)}");
            sw.WriteLine($"    YAML key: provider-options.{p.YamlKey}" +
                         (p.CliFlags.Count == 0 ? string.Empty : $"    CLI: {string.Join(", ", p.CliFlags)}"));
            sw.WriteLine($"    'from' (streamed): {p.Streams}    'ref' (loaded in memory): {p.Lookups}");
            foreach (var line in p.UsageNotes.Split('\n', StringSplitOptions.RemoveEmptyEntries))
                sw.WriteLine("    " + line.TrimEnd('\r'));
        }
    }

    private static string Describe(Type? optionsType)
        => optionsType?.GetCustomAttribute<DescriptionAttribute>()?.Description ?? string.Empty;

    public string GetAdapterHelp(string adapterName)
    {
        if (string.IsNullOrWhiteSpace(adapterName))
            return JsonSerializer.Serialize(new { error = "Adapter name cannot be empty." });

        var normalized = adapterName.Trim().ToLowerInvariant();
        var readers = _readerFactories.Where(f => f.ComponentName.Equals(normalized, StringComparison.OrdinalIgnoreCase)).ToList();
        var writers = _writerFactories.Where(f => f.ComponentName.Equals(normalized, StringComparison.OrdinalIgnoreCase)).ToList();

        if (readers.Count == 0 && writers.Count == 0)
            return Unknown("adapter", adapterName, AdapterNames(), TransformerNames(), "transformer");

        using var sw = new StringWriter();
        sw.WriteLine($"ADAPTER: {normalized}");
        sw.WriteLine(new string('=', normalized.Length + 9));
        sw.WriteLine();

        // Reader and writer each carry their own [Description] and [ComponentHelp]. Both are
        // emitted: taking only the first left every writer's usage notes unreachable, which for a
        // database adapter is where the upsert key requirement and bulk-load prerequisites live.
        var roleTypes = readers.Select(r => (Role: "Reader", r.OptionsType))
            .Concat(writers.Select(w => (Role: "Writer", w.OptionsType)))
            .GroupBy(x => x.OptionsType)
            .Select(g => (Roles: string.Join(" / ", g.Select(x => x.Role).Distinct()), OptionsType: g.Key))
            .ToList();

        var described = false;
        foreach (var (roles, type) in roleTypes)
        {
            var descAttr = type.GetCustomAttribute<DescriptionAttribute>();
            if (descAttr == null) continue;
            sw.WriteLine(roleTypes.Count > 1 ? $"{roles}: {descAttr.Description}" : descAttr.Description);
            described = true;
        }
        if (described) sw.WriteLine();

        sw.WriteLine("YAML Provider Options Configuration:");
        sw.WriteLine($"  Place these under 'provider-options' -> '{normalized}' (or specific role suffix '{normalized}-reader' / '{normalized}-writer'):");

        WriteRole(sw, "  Role: Reader (Data Source)", readers);
        WriteRole(sw, "  Role: Writer (Data Destination)", writers);

        WriteIncrementalReads(sw, readers.Select(r => r.OptionsType));

        foreach (var (roles, type) in roleTypes)
        {
            FormatComponentHelp(sw, type, roleTypes.Count > 1 ? roles : null);
        }

        return sw.ToString();
    }

    /// <summary>
    /// Where a cursor filter goes for THIS adapter, read off the reader's options.
    ///
    /// <para>
    /// An adapter that accepts a query can push the filter to the server; one that cannot must
    /// read every row and drop it afterwards. That difference is the adapter's own, so it belongs
    /// here rather than in the general help — which states the rule once and cannot know which
    /// half applies. Both halves are written: told only that a cursor exists, a caller puts the
    /// two branch keys on a CSV source and gets a job that re-reads and duplicates.
    /// </para>
    /// </summary>
    private static void WriteIncrementalReads(TextWriter writer, IEnumerable<Type> readerOptionsTypes)
    {
        var types = readerOptionsTypes.ToList();
        if (types.Count == 0) return;

        writer.WriteLine("Incremental reads:");
        if (types.Any(t => typeof(IQueryAwareOptions).IsAssignableFrom(t)))
        {
            writer.WriteLine("  This reader takes a query, so the filter runs at the source: put");
            writer.WriteLine("  ${{cursor://<state-file>|<default>}} in it, with 'cursor:' and 'state:' in the branch root.");
        }
        else
        {
            writer.WriteLine("  This reader takes no query. 'cursor:' and 'state:' still track the highest value");
            writer.WriteLine("  seen, but they filter nothing here: put ${{cursor://<state-file>|<default>}} in a");
            writer.WriteLine("  filter transformer expression, and every row is read before being dropped.");
        }
        writer.WriteLine();
    }

    /// <summary>A role's option list, written only when it has one. An adapter whose sole property
    /// is undocumented — checksum's output-path, which the writer overwrites with the connection
    /// string — would otherwise print a header over nothing.</summary>
    private static void WriteRole(TextWriter writer, string header, IEnumerable<IDataFactory> factories)
    {
        using var section = new StringWriter();
        var wrote = false;
        foreach (var factory in factories)
        {
            wrote |= FormatOptionProperties(section, factory.OptionsType, "    ");
            foreach (var extraType in factory.AllOptionTypes.Where(t => t != factory.OptionsType).Distinct())
            {
                using var sub = new StringWriter();
                if (!FormatOptionProperties(sub, extraType, "    ")) continue;
                section.WriteLine($"    # Format-specific options ({extraType.Name}, selected by file extension):");
                section.Write(sub.ToString());
                wrote = true;
            }
        }

        if (!wrote) return;

        writer.WriteLine(header);
        writer.Write(section.ToString());
        writer.WriteLine();
    }

    /// <summary>
    /// The answer to a name that is not there. It names what is, and — when the name exists as
    /// another kind of component — says so.
    ///
    /// <para>
    /// Both matter, and a recorded session shows why. <c>list-providers</c> returns readers,
    /// transformers and writers in one payload, so a caller reading it takes a name away without
    /// its role; one asked for transformer help on <c>generate</c>, which is a reader, was told
    /// only that it did not exist, and spent three more turns rediscovering where it had seen the
    /// name. An error that closes the door without pointing at one costs more calls than it saves.
    /// </para>
    /// </summary>
    private static string Unknown(string kind, string requested,
        IReadOnlyList<string> available, IReadOnlyList<string> elsewhere, string elsewhereKind)
    {
        var normalized = requested.Trim().ToLowerInvariant();
        var otherRole = elsewhere.Any(n => n.Equals(normalized, StringComparison.OrdinalIgnoreCase))
            ? $"'{normalized}' is a {elsewhereKind}, not a {kind}."
            : null;

        return JsonSerializer.Serialize(new
        {
            error = $"Unknown {kind} '{requested}'.",
            hint = otherRole,
            available,
        });
    }

    private IReadOnlyList<string> AdapterNames() =>
        _readerFactories.Select(f => f.ComponentName)
            .Concat(_writerFactories.Select(f => f.ComponentName))
            .Distinct(StringComparer.OrdinalIgnoreCase)
            .OrderBy(n => n, StringComparer.Ordinal).ToList();

    private IReadOnlyList<string> TransformerNames() =>
        _transformerFactories.Select(f => f.ComponentName)
            .Distinct(StringComparer.OrdinalIgnoreCase)
            .OrderBy(n => n, StringComparer.Ordinal).ToList();

    public string GetTransformerHelp(string transformerName)
    {
        if (string.IsNullOrWhiteSpace(transformerName))
            return JsonSerializer.Serialize(new { error = "Transformer name cannot be empty." });

        var normalized = transformerName.Trim().ToLowerInvariant();
        var factory = _transformerFactories.FirstOrDefault(f => f.ComponentName.Equals(normalized, StringComparison.OrdinalIgnoreCase));
        if (factory == null)
            return Unknown("transformer", transformerName, TransformerNames(), AdapterNames(), "adapter");

        using var sw = new StringWriter();
        sw.WriteLine($"TRANSFORMER: {normalized}");
        sw.WriteLine(new string('=', normalized.Length + 13));
        sw.WriteLine();

        var descAttr = factory.OptionsType.GetCustomAttribute<DescriptionAttribute>();
        if (descAttr != null)
        {
            sw.WriteLine(descAttr.Description);
            sw.WriteLine();
        }

        // What 'mappings:' encodes is not an 'options:' key. The list comes from the option type,
        // never written by hand and keyed on the component name: such a list hides an option that
        // works while publishing one that binds and does nothing.
        var primary = OptionObjectExporter.PrimaryMappingPropertyFor(factory.OptionsType);
        var skipNames = primary is null ? Array.Empty<string>() : new[] { primary.ToKebabCase() };
        using (var section = new StringWriter())
        {
            if (FormatOptionProperties(section, factory.OptionsType, "  ", skipNames))
            {
                sw.WriteLine("YAML Options Configuration:");
                sw.WriteLine("  Place these options under the 'options' block of the transformer:");
                sw.Write(section.ToString());
                sw.WriteLine();
            }
        }

        FormatComponentHelp(sw, factory.OptionsType);

        if (normalized == "fake")
        {
            sw.WriteLine(GetAnonymizationHelp());
        }

        return sw.ToString();
    }

    public string GetAnonymizationHelp()
    {
        using var sw = new StringWriter();
        sw.WriteLine("ANONYMIZATION VIA FAKERS (YAML SCHEMA):");
        sw.WriteLine("  dtpipe uses the 'Bogus' library for generating fake data.");
        sw.WriteLine("  Specify column-level fakers in the 'mappings' section of the 'fake' transformer.");
        sw.WriteLine("  Syntax (under mappings):");
        sw.WriteLine("    <column_name>: <dataset>.<method>");
        sw.WriteLine("  A value that is not one of the paths below is refused: 'firstName' is an error,");
        sw.WriteLine("  'name.firstName' is the path. A '{Column}' template is also accepted.");
        sw.WriteLine("  Example YAML:");
        sw.WriteLine("    transformers:");
        sw.WriteLine("      - type: fake");
        sw.WriteLine("        mappings:");
        sw.WriteLine("          Email: internet.email");
        sw.WriteLine("          Name: name.fullName");
        sw.WriteLine();
        sw.WriteLine("AVAILABLE DATASETS & METHODS (DYNAMICALLY RESOLVED), each with one sample value:");

        var fakerRegistry = new DtPipe.Transformers.Arrow.Fake.FakerRegistry();
        foreach (var group in fakerRegistry.ListAll())
        {
            sw.WriteLine($"  - {group.Dataset.ToLowerInvariant()}");
            foreach (var method in group.Methods)
            {
                var paddedMethod = method.Method.PadRight(25);
                var desc = string.IsNullOrEmpty(method.Description) ? "" : $" {method.Description}";
                // A sample says what a description cannot: whether this faker suits the column.
                var sample = fakerRegistry.Sample($"{group.Dataset}.{method.Method}");
                var shown = sample is null ? "" : $" -> {sample}";
                sw.WriteLine($"    - {paddedMethod}{desc}{shown}");
            }
        }

        sw.WriteLine();
        sw.WriteLine("ANONYMIZATION OPTIONS (DYNAMICALLY RESOLVED FROM COMPONENT OPTIONS):");
        var fakeOptions = typeof(DtPipe.Transformers.Arrow.Fake.FakeOptions);
        FormatOptionProperties(sw, fakeOptions, "  ",
            new[] { OptionObjectExporter.PrimaryMappingPropertyFor(fakeOptions)!.ToKebabCase() });
        return sw.ToString();
    }

    /// <returns>True when at least one option was written, so a caller can drop an empty role header.</returns>
    private static bool FormatOptionProperties(TextWriter writer, Type optionsType, string indent, IEnumerable<string>? skipNames = null)
    {
        var wrote = false;
        var skipSet = skipNames != null ? new HashSet<string>(skipNames, StringComparer.OrdinalIgnoreCase) : null;
        var properties = optionsType.GetProperties(BindingFlags.Public | BindingFlags.Instance)
            .Where(p => p.CanWrite)
            .ToList();

        foreach (var prop in properties)
        {
            var kebabName = prop.Name.ToKebabCase();
            if (skipSet != null && skipSet.Contains(kebabName))
                continue;

            var cliOptionAttr = prop.GetCustomAttribute<ComponentOptionAttribute>();
            var descriptionAttr = prop.GetCustomAttribute<DescriptionAttribute>();
            var desc = CliOptionBuilder.ResolveDescription(cliOptionAttr, descriptionAttr);

            // A public settable property is not an option until someone has documented it. Listing
            // every one of them published six keys with no explanation at all — including DuckDB's
            // 'variant', which the router sets and a caller must never supply, and 'expand-types',
            // whose effect nobody could state. An option a caller can set without knowing what it
            // does is worse than one they cannot see.
            if (string.IsNullOrEmpty(desc)) continue;

            writer.WriteLine($"{indent}{kebabName}: {ValuePlaceholder(prop.PropertyType)}");
            writer.WriteLine($"{indent}  # {desc}");
            WriteEnumMembers(writer, prop.PropertyType, indent);
            wrote = true;
        }

        return wrote;
    }

    /// <summary>
    /// What each member of an enum option does, when the enum documents its members with
    /// <see cref="DescriptionAttribute"/>. Generic: any option whose members carry a description gets
    /// the lines, and one whose members carry none gets nothing.
    /// </summary>
    private static void WriteEnumMembers(TextWriter writer, Type propertyType, string indent)
    {
        var underlying = Nullable.GetUnderlyingType(propertyType) ?? propertyType;
        if (!underlying.IsEnum) return;

        foreach (var name in Enum.GetNames(underlying))
        {
            var description = underlying.GetField(name)?.GetCustomAttribute<DescriptionAttribute>()?.Description;
            if (!string.IsNullOrWhiteSpace(description))
                writer.WriteLine($"{indent}  #   {name}: {description}");
        }
    }

    /// <summary>
    /// What may stand on the right of an option. A closed set of values is knowable by reflection,
    /// so it is printed rather than described: a hand-written list in a Description is unverified
    /// and drifts — sqlite's named three of its six write strategies while the example beside it
    /// used a fourth, leaving Upsert, DeleteThenInsert and Ignore invisible to a caller.
    /// </summary>
    private static string ValuePlaceholder(Type propertyType)
    {
        var underlying = Nullable.GetUnderlyingType(propertyType) ?? propertyType;

        if (underlying.IsEnum)
            return string.Join(" | ", Enum.GetNames(underlying));
        if (underlying == typeof(bool))
            return "true | false";
        return "<value>";
    }

    /// <param name="role">Section label when one adapter exposes more than one role, else null.</param>
    private static void FormatComponentHelp(TextWriter writer, Type optionsType, string? role = null)
    {
        var helpAttr = optionsType.GetCustomAttribute<ComponentHelpAttribute>();
        if (helpAttr == null) return;

        var suffix = role is null ? string.Empty : $" ({role})";

        if (!string.IsNullOrWhiteSpace(helpAttr.UsageNotes))
        {
            writer.WriteLine($"YAML Usage & Notes{suffix}:");
            writer.WriteLine($"  {helpAttr.UsageNotes}");
            writer.WriteLine();
        }

        if (helpAttr.Examples != null && helpAttr.Examples.Length > 0)
        {
            writer.WriteLine($"YAML Example Configuration{suffix}:");
            foreach (var ex in helpAttr.Examples)
            {
                writer.WriteLine(ex);
            }
            writer.WriteLine();
        }
    }
}
