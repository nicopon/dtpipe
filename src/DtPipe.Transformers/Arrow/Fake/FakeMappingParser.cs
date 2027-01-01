using System.Text.RegularExpressions;

namespace DtPipe.Transformers.Arrow.Fake;

/// <summary>
/// Parses --fake option mappings in format COLUMN:faker.method or COLUMN:{OTHER_COLUMN}.
/// Validates faker paths against FakerRegistry.
/// </summary>
public sealed partial class FakeMappingParser
{
    private readonly FakerRegistry _registry;
    private readonly Dictionary<string, string> _mappings = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>A column named in braces.</summary>
    [GeneratedRegex(@"\{([^{}]+)\}")]
    internal static partial Regex TemplatePattern();

    public FakeMappingParser(FakerRegistry registry)
    {
        _registry = registry;
    }

    /// <summary>
    /// Gets the parsed mappings (column name -> faker path or template).
    /// </summary>
    public IReadOnlyDictionary<string, string> Mappings => _mappings;

    /// <summary>
    /// Indicates whether any mappings are configured.
    /// </summary>
    public bool HasMappings => _mappings.Count > 0;

    /// <summary>
    /// A method the dataset lacks, refused with those it has: the message is read from the CLI, the MCP tools and the Studio alike,
    /// so it points at no listing only one of them has.
    /// </summary>
    private InvalidOperationException UnknownMethod(string path, string datasetName)
    {
        var methods = _registry.ListAll()
            .Where(g => g.Dataset.Equals(datasetName, StringComparison.OrdinalIgnoreCase))
            .SelectMany(g => g.Methods.Select(m => $"{g.Dataset}.{m.Method}"))
            .ToList();

        return new InvalidOperationException(
            $"Unknown faker method '{path}' for dataset '{datasetName}'. "
          + (methods.Count == 0
                ? $"Dataset '{datasetName}' has no methods."
                : $"Available in '{datasetName}': {string.Join(", ", methods)}."));
    }

    /// <summary>
    /// A value that names no generator, refused rather than written into every row: a method given without its dataset
    /// ('firstName' for 'name.firstName') would pass for anonymised data. Writing a constant is another transformer's job.
    /// </summary>
    private InvalidOperationException UnknownPath(string path) =>
        new($"Unknown faker path '{path}'. A 'fake' mapping value is '<dataset>.<method>' "
          + "(e.g. 'name.firstName'), optionally suffixed '#variant', or a '{Column}' template. "
          + $"Datasets: {string.Join(", ", _registry.ListAll().Select(g => g.Dataset))}.");

    /// <summary>Parses a mapping: <c>COLUMN:dataset.method</c>, or <c>COLUMN:</c> and a template.</summary>
    public void Parse(string mapping)
    {
        var separatorIndex = mapping.IndexOf(':');
        var column = separatorIndex < 0 ? "" : mapping[..separatorIndex].Trim();
        var value = mapping[(separatorIndex + 1)..].Trim();

        // One that lacks either replaces nothing, and the value it was to hide would leave as it came.
        if (column.Length == 0 || value.Length == 0)
            throw new InvalidOperationException($"Invalid fake format: '{mapping}'. Expected 'COLUMN:dataset.method'.");

        // For templates, store as-is
        if (IsTemplate(value))
        {
            _mappings[column] = value;
            return;
        }

        // For fakers/strings, apply validation logic
        // Extract variant suffix (#xxx) if present - used for same-faker different values
        var hashIndex = value.IndexOf('#');
        var baseFakerPath = hashIndex >= 0 ? value[..hashIndex] : value;
        var variant = hashIndex >= 0 ? value[(hashIndex + 1)..] : null;

        var parts = baseFakerPath.Split('.', 2);
        var datasetName = parts.Length > 0 ? parts[0] : string.Empty;

        if (_registry.HasDataset(datasetName))
        {
            if (!_registry.HasGenerator(baseFakerPath))
                throw UnknownMethod(baseFakerPath, datasetName);

            // Store full path including variant for distinct hashing
            _mappings[column] = value;
            return;
        }

        // A colon where the dot belongs ("finance:iban") spells the same path.
        if (baseFakerPath.Contains(':'))
        {
            var normalized = baseFakerPath.Replace(':', '.');
            if (_registry.HasGenerator(normalized))
            {
                // Keep variant if present
                _mappings[column] = variant is not null ? $"{normalized}#{variant}" : normalized;
                return;
            }

            var normalizedDataset = normalized.Split('.', 2)[0];
            throw _registry.HasDataset(normalizedDataset)
                ? UnknownMethod(normalized, normalizedDataset)
                : UnknownPath(baseFakerPath);
        }

        throw UnknownPath(baseFakerPath);
    }

    /// <summary>Parses every mapping and reports every one it refuses, not the first alone: one round trip corrects them all.</summary>
    public void ParseAll(IEnumerable<string>? mappings)
    {
        if (mappings is null) return;

        List<string>? refused = null;
        foreach (var mapping in mappings)
        {
            try
            {
                Parse(mapping);
            }
            catch (InvalidOperationException ex)
            {
                (refused ??= []).Add(ex.Message);
            }
        }

        if (refused is { Count: > 0 })
            throw new InvalidOperationException(string.Join(" ", refused));
    }

    /// <summary>
    /// Determines if a value is a template (contains {COLUMN} references).
    /// </summary>
    public static bool IsTemplate(string value) => TemplatePattern().IsMatch(value);

    /// <summary>
    /// Extracts referenced column names from a template.
    /// </summary>
    public static HashSet<string> ExtractReferencedColumns(string template)
    {
        var matches = TemplatePattern().Matches(template);
        var result = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (Match match in matches)
        {
            result.Add(match.Groups[1].Value);
        }
        return result;
    }
}
