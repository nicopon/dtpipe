using System.ComponentModel;
using DtPipe.Adapters.Common;
using DtPipe.Core.Attributes;
using DtPipe.Core.Options;

namespace DtPipe.Adapters.Xml;

[Description("Reads data from an XML file, extracting records at a configurable element path.")]
[ComponentHelp(
    usageNotes: "Connection string is a file path ending in '.xml' (or the 'xml:' prefix; '-' for stdin). '--path' selects the records to extract: an absolute slash-path (e.g. '/Catalog/Product') matches from the root, while a leading '//' (e.g. '//Product') recursively matches by element name at any depth; attributes are exposed as fields prefixed with '--xml-attribute-prefix' (default '_'). The schema is inferred from the first 1000 records ('--max-sample'); '--max-sample 0' turns inference off and requires a schema from '--schema-load' or '--column-types'. A record that holds an element, an attribute or a text ('_value') the inferred or loaded schema has no column for stops the run, naming it; '--column-types' keeps the columns it names and leaves the others out; a name none of the sampled records has is then refused, unless '--max-sample 0' takes the names as they are.",
    examples: new[] {
        "main:\n  input: \"catalog.xml\"\n  provider-options:\n    xml:\n      path: \"//Product\"\n      auto-column-types: true\n  output: \"<adapter-prefix>:<target>\""
    })]
public class XmlReaderOptions : NavigableSourceOptions, IOptionSet
{
    public static string Prefix => XmlConstants.ProviderName;
    public static string DisplayName => "XML Reader";

    /// <summary>Records sampled to infer the schema when '--max-sample' is not given.</summary>
    public const int DefaultMaxSample = 1000;

    public XmlReaderOptions()
    {
        MaxSample = DefaultMaxSample;
    }

    [Description("Namespace mappings in prefix=uri format (comma separated)")]
    public string? Namespaces { get; set; }

    [Description("Prefix for XML attributes in the resulting data structure")]
    public string AttributePrefix { get; set; } = "_";

    [Description("File read buffer size in bytes")]
    public int BufferSize { get; set; } = 1024 * 1024;
}
