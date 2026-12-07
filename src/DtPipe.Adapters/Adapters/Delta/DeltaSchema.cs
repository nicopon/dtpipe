using System.Buffers;
using System.Globalization;
using System.Text.Json;
using System.Text.RegularExpressions;

namespace DtPipe.Adapters.Delta;

/// <summary>A Delta column type, as the schema serialization of the protocol (Spark's JSON StructType) spells it.</summary>
internal abstract record DeltaType
{
    /// <summary>The type as a schema spells a primitive, or its kind for a nested one: what a message names.</summary>
    public abstract string Spell();
}

/// <summary>
/// A type named by a string: <c>string</c>, <c>long</c>, <c>integer</c>, <c>short</c>, <c>byte</c>, <c>float</c>,
/// <c>double</c>, <c>boolean</c>, <c>binary</c>, <c>date</c>, <c>timestamp</c>, <c>timestamp_ntz</c>, and any name
/// the protocol adds (<c>variant</c>, <c>void</c>), kept as read so the mapping can refuse it by name.
/// </summary>
internal sealed record DeltaPrimitiveType(string Name) : DeltaType
{
    public override string Spell() => Name;
}

internal sealed record DeltaDecimalType(int Precision, int Scale) : DeltaType
{
    public override string Spell() => string.Create(CultureInfo.InvariantCulture, $"decimal({Precision},{Scale})");
}

internal sealed record DeltaArrayType(DeltaType ElementType, bool ContainsNull) : DeltaType
{
    public override string Spell() => $"array<{ElementType.Spell()}>";
}

internal sealed record DeltaMapType(DeltaType KeyType, DeltaType ValueType, bool ValueContainsNull) : DeltaType
{
    public override string Spell() => $"map<{KeyType.Spell()},{ValueType.Spell()}>";
}

internal sealed record DeltaStructType(IReadOnlyList<DeltaStructField> Fields) : DeltaType
{
    public override string Spell() => "struct";

    /// <summary>Every field at any depth, those inside an array's element or a map's key and value included.</summary>
    public IEnumerable<DeltaStructField> AllFields()
    {
        foreach (var field in Fields)
        {
            yield return field;
            foreach (var nested in Nested(field.Type))
                yield return nested;
        }
    }

    private static IEnumerable<DeltaStructField> Nested(DeltaType type) => type switch
    {
        DeltaStructType s => s.AllFields(),
        DeltaArrayType a => Nested(a.ElementType),
        DeltaMapType m => Nested(m.KeyType).Concat(Nested(m.ValueType)),
        _ => []
    };
}

/// <summary>
/// A column. Its metadata is kept as read, since the keys the protocol defines there decide what a writer must do:
/// <see cref="DeltaSchema.PhysicalNameKey"/>, <see cref="DeltaSchema.InvariantsKey"/>,
/// <see cref="DeltaSchema.GenerationExpressionKey"/>, <see cref="DeltaSchema.IdentityKeyPrefix"/>,
/// <see cref="DeltaSchema.DefaultKey"/>, <see cref="DeltaSchema.TypeChangesKey"/>.
/// </summary>
internal sealed record DeltaStructField(string Name, DeltaType Type, bool Nullable, IReadOnlyDictionary<string, JsonElement> Metadata)
{
    public DeltaStructField(string name, DeltaType type, bool nullable)
        : this(name, type, nullable, new Dictionary<string, JsonElement>())
    {
    }

    public bool HasMetadata(string key) => Metadata.ContainsKey(key);

    public bool HasMetadataPrefix(string prefix) => Metadata.Keys.Any(k => k.StartsWith(prefix, StringComparison.Ordinal));

    /// <summary>The column's name in the data files under column mapping, or null when the schema gives none.</summary>
    public string? PhysicalName
        => Metadata.TryGetValue(DeltaSchema.PhysicalNameKey, out var name) && name.ValueKind == JsonValueKind.String ? name.GetString() : null;
}

/// <summary>Reads and writes <c>metaData.schemaString</c>.</summary>
internal static partial class DeltaSchema
{
    public const string PhysicalNameKey = "delta.columnMapping.physicalName";
    public const string InvariantsKey = "delta.invariants";
    public const string GenerationExpressionKey = "delta.generationExpression";
    public const string IdentityKeyPrefix = "delta.identity.";
    public const string DefaultKey = "CURRENT_DEFAULT";
    public const string TypeChangesKey = "delta.typeChanges";

    /// <exception cref="InvalidDataException">The text is not a struct type of the schema serialization.</exception>
    public static DeltaStructType Parse(string schemaString)
    {
        try
        {
            using var document = JsonDocument.Parse(schemaString);
            return ReadType(document.RootElement) as DeltaStructType
                   ?? throw new InvalidDataException("A Delta table schema is a struct type.");
        }
        catch (Exception ex) when (ex is JsonException or KeyNotFoundException or InvalidOperationException or FormatException or OverflowException)
        {
            throw new InvalidDataException($"The Delta table schema is not a schema the protocol defines: {ex.Message}");
        }
    }

    public static string Write(DeltaStructType schema)
    {
        var buffer = new ArrayBufferWriter<byte>();
        using (var writer = new Utf8JsonWriter(buffer, DeltaLogJson.WriterOptions))
            WriteType(writer, schema);
        return System.Text.Encoding.UTF8.GetString(buffer.WrittenSpan);
    }

    private static DeltaType ReadType(JsonElement element)
    {
        if (element.ValueKind == JsonValueKind.String)
        {
            var name = element.GetString()!;
            var decimalMatch = DecimalName().Match(name);
            if (decimalMatch.Success)
                return new DeltaDecimalType(
                    int.Parse(decimalMatch.Groups["p"].ValueSpan, CultureInfo.InvariantCulture),
                    int.Parse(decimalMatch.Groups["s"].ValueSpan, CultureInfo.InvariantCulture));
            // Spark's bare name is its default width.
            return name == "decimal" ? new DeltaDecimalType(10, 0) : new DeltaPrimitiveType(name);
        }

        var kind = element.GetProperty("type").GetString();
        return kind switch
        {
            "struct" => new DeltaStructType(element.GetProperty("fields").EnumerateArray().Select(ReadField).ToList()),
            "array" => new DeltaArrayType(ReadType(element.GetProperty("elementType")), element.GetProperty("containsNull").GetBoolean()),
            "map" => new DeltaMapType(
                ReadType(element.GetProperty("keyType")),
                ReadType(element.GetProperty("valueType")),
                element.GetProperty("valueContainsNull").GetBoolean()),
            // A nested object naming a primitive (`{"type":"variant"}`).
            _ => new DeltaPrimitiveType(kind ?? "")
        };
    }

    private static DeltaStructField ReadField(JsonElement element)
    {
        var metadata = new Dictionary<string, JsonElement>();
        if (element.TryGetProperty("metadata", out var meta) && meta.ValueKind == JsonValueKind.Object)
        {
            foreach (var property in meta.EnumerateObject())
                metadata[property.Name] = property.Value.Clone();
        }

        return new DeltaStructField(
            element.GetProperty("name").GetString()!,
            ReadType(element.GetProperty("type")),
            !element.TryGetProperty("nullable", out var nullable) || nullable.GetBoolean(),
            metadata);
    }

    private static void WriteType(Utf8JsonWriter writer, DeltaType type)
    {
        switch (type)
        {
            case DeltaPrimitiveType or DeltaDecimalType:
                writer.WriteStringValue(type.Spell());
                break;

            case DeltaArrayType array:
                writer.WriteStartObject();
                writer.WriteString("type", "array");
                writer.WritePropertyName("elementType");
                WriteType(writer, array.ElementType);
                writer.WriteBoolean("containsNull", array.ContainsNull);
                writer.WriteEndObject();
                break;

            case DeltaMapType map:
                writer.WriteStartObject();
                writer.WriteString("type", "map");
                writer.WritePropertyName("keyType");
                WriteType(writer, map.KeyType);
                writer.WritePropertyName("valueType");
                WriteType(writer, map.ValueType);
                writer.WriteBoolean("valueContainsNull", map.ValueContainsNull);
                writer.WriteEndObject();
                break;

            case DeltaStructType structType:
                writer.WriteStartObject();
                writer.WriteString("type", "struct");
                writer.WriteStartArray("fields");
                foreach (var field in structType.Fields)
                {
                    writer.WriteStartObject();
                    writer.WriteString("name", field.Name);
                    writer.WritePropertyName("type");
                    WriteType(writer, field.Type);
                    writer.WriteBoolean("nullable", field.Nullable);
                    writer.WriteStartObject("metadata");
                    foreach (var (key, value) in field.Metadata)
                    {
                        writer.WritePropertyName(key);
                        value.WriteTo(writer);
                    }
                    writer.WriteEndObject();
                    writer.WriteEndObject();
                }
                writer.WriteEndArray();
                writer.WriteEndObject();
                break;

            default:
                throw new ArgumentOutOfRangeException(nameof(type), type, "Not a Delta type.");
        }
    }

    [GeneratedRegex(@"^decimal\(\s*(?<p>[0-9]+)\s*,\s*(?<s>[0-9]+)\s*\)$", RegexOptions.CultureInvariant)]
    private static partial Regex DecimalName();
}
