using Apache.Arrow;
using Apache.Arrow.Arrays;
using Apache.Arrow.Types;
using Apache.Arrow.Serialization.Mapping;

namespace DtPipe.Core.Infrastructure.Arrow;

/// <summary>
/// Centralized mapper for CLR to Arrow types and vice-versa.
/// Provides unified logic for schema generation, builder creation, and value extraction.
///
/// Extensions (like arrow.uuid) are processed strictly via explicit metadata.
/// There are no heuristics or default Guid-inference logic.
///
/// IMPORTANT – inheritance order in switches:
///   Decimal128Type/Decimal256Type inherit from FixedSizeBinaryType.
///   Decimal128Array/Decimal256Array inherit from FixedSizeBinaryArray.
///   Always match Decimal variants BEFORE FixedSizeBinary in switch arms.
/// </summary>
public static class ArrowTypeMapper
{
    // ── UUID byte-order helpers ──────────────────────────────────────────────

    /// <summary>
    /// Converts a .NET Guid (little-endian first 3 components) to RFC 4122 big-endian bytes
    /// suitable for canonical Arrow UUID storage.
    /// </summary>
    public static byte[] ToArrowUuidBytes(Guid guid) => ArrowTypeMap.ToArrowUuidBytes(guid);

    /// <summary>
    /// Converts RFC 4122 big-endian UUID bytes (from an Arrow binary column) back to a .NET Guid.
    /// </summary>
    public static Guid FromArrowUuidBytes(ReadOnlySpan<byte> b) => ArrowTypeMap.FromArrowUuidBytes(b);

    // ── Type mappings ────────────────────────────────────────────────────────

    /// <summary>
    /// Returns the CLR type for a given Arrow type.
    /// Performs only unambiguous, direct mappings — no heuristics.
    /// <see cref="FixedSizeBinaryType"/> always maps to <c>typeof(byte[])</c> regardless of byte width;
    /// use <see cref="GetClrTypeFromField"/> to resolve semantic types via extension metadata (e.g. arrow.uuid → Guid).
    /// </summary>
    public static Type GetClrType(IArrowType type) => Apache.Arrow.Serialization.Mapping.ArrowTypeMap.GetClrType(type);

    /// <summary>
    /// Returns the CLR type for a given Arrow <see cref="Field"/>, checking extension metadata first.
    /// Unlike <see cref="GetClrType(IArrowType)"/>, this method resolves semantic extension types:
    /// a field with storage type <see cref="FixedSizeBinaryType"/>(16) and metadata
    /// <c>ARROW:extension:name = arrow.uuid</c> returns <c>typeof(Guid)</c>.
    /// Falls through to <see cref="GetClrType(IArrowType)"/> for all other types.
    /// </summary>
    public static Type GetClrTypeFromField(Field field) => Apache.Arrow.Serialization.Mapping.ArrowTypeMap.GetClrTypeFromField(field);

    /// <summary>
    /// Extracts the value at <paramref name="index"/> from <paramref name="array"/>,
    /// resolving extension types from <paramref name="field"/> metadata when available.
    /// For a field with <c>arrow.uuid</c> extension and a <see cref="FixedSizeBinaryArray"/>,
    /// returns a <see cref="Guid"/> (converted via <see cref="FromArrowUuidBytes"/>).
    /// Falls through to <see cref="GetValue(IArrowArray,int)"/> for all other cases.
    /// </summary>
    public static object? GetValueForField(IArrowArray array, Field field, int index)
        => ArrowTypeMap.GetValue(array, index, field);

    /// <summary>
    /// One reader per column of <paramref name="batch"/>, each returning what
    /// <see cref="GetValueForField"/> returns for a row: a caller that walks the batch row by row
    /// compiles once and pays no type dispatch per cell.
    /// </summary>
    public static Func<int, object?>[] CompileValueReaders(RecordBatch batch)
    {
        var readers = new Func<int, object?>[batch.ColumnCount];
        for (var i = 0; i < readers.Length; i++)
            readers[i] = ArrowTypeMap.CompileValueReader(batch.Column(i), batch.Schema.GetFieldByIndex(i));
        return readers;
    }

    /// <summary>
    /// Maps a CLR type to its Arrow type. Collections become a <see cref="ListType"/>; everything
    /// else stays <see cref="ArrowTypeMap"/>'s business, which still throws for a type dtpipe
    /// cannot represent.
    /// </summary>
    /// <remarks>
    /// Deliberately NOT delegated to <c>ArrowReflectionEngine.GetLogicalType</c>, which never
    /// throws: it turns any unrecognised type into a StructType of its public properties. Routing
    /// through it would replace a fail-closed schema error with a reflected shape — a Postgres
    /// 'point' would silently become a struct of Npgsql's internals rather than being refused.
    /// </remarks>
    public static Apache.Arrow.Serialization.Mapping.ArrowTypeResult GetLogicalType(Type clrType)
    {
        if (TryGetCollectionElementType(clrType, out var elementType))
        {
            var item = ArrowTypeMap.GetField("item", GetLogicalType(elementType), isNullable: true);
            return new Apache.Arrow.Serialization.Mapping.ArrowTypeResult(new ListType(item));
        }

        return ArrowTypeMap.GetLogicalType(clrType);
    }

    /// <summary>
    /// The same mapping, answering instead of throwing, so a reader can ask whether a column type
    /// has an Arrow form before it builds a schema around it.
    /// </summary>
    /// <remarks>
    /// This is a question, not a conversion: it decides nothing about what an adapter should do
    /// with a type Arrow cannot express. A DuckDB STRUCT arrives as a <c>Dictionary</c>, which has
    /// no Arrow form here, and the adapter that asked renders it as JSON — in the adapter, which
    /// is where such a decision belongs.
    /// </remarks>
    public static bool TryGetLogicalType(Type clrType, out Apache.Arrow.Serialization.Mapping.ArrowTypeResult result)
    {
        if (!TryGetCollectionElementType(clrType, out var elementType))
            return ArrowTypeMap.TryGetLogicalType(clrType, out result);

        if (!TryGetLogicalType(elementType, out var element))
        {
            result = default;
            return false;
        }

        result = new Apache.Arrow.Serialization.Mapping.ArrowTypeResult(
            new ListType(ArrowTypeMap.GetField("item", element, isNullable: true)));
        return true;
    }

    /// <summary>
    /// True for CLR collections that represent an Arrow list. <see cref="byte"/>[] and
    /// <see cref="string"/> are excluded on purpose: both are collections in CLR terms, and both
    /// already have their own Arrow encoding (Binary and Utf8).
    /// </summary>
    private static bool TryGetCollectionElementType(Type type, out Type elementType)
    {
        elementType = typeof(object);
        var bare = Nullable.GetUnderlyingType(type) ?? type;

        if (bare == typeof(byte[]) || bare == typeof(string)) return false;

        if (bare.IsArray)
        {
            elementType = bare.GetElementType()!;
            return true;
        }

        if (!bare.IsGenericType) return false;

        var definition = bare.GetGenericTypeDefinition();
        if (definition != typeof(List<>) && definition != typeof(IList<>) &&
            definition != typeof(IReadOnlyList<>) && definition != typeof(ICollection<>) &&
            definition != typeof(IEnumerable<>) && definition != typeof(HashSet<>))
            return false;

        elementType = bare.GetGenericArguments()[0];
        return true;
    }

    public static Apache.Arrow.Field GetField(string name, Type clrType, bool isNullable = true) =>
        Apache.Arrow.Serialization.Mapping.ArrowTypeMap.GetField(name, GetLogicalType(clrType), isNullable);

    /// <summary>
    /// Same field, given what the source declared about a numeric column. Only a decimal reads
    /// <paramref name="precision"/> and <paramref name="scale"/>; every other type maps from the
    /// CLR type alone. A column whose source declares nothing takes
    /// <see cref="ArrowTypeMap.DefaultDecimalType"/>, marked undeclared.
    /// </summary>
    public static Apache.Arrow.Field GetField(string name, Type clrType, bool isNullable, int? precision, int? scale) =>
        Apache.Arrow.Serialization.Mapping.ArrowTypeMap.GetField(
            name, GetLogicalType(clrType, precision, scale), isNullable);

    /// <inheritdoc cref="ArrowTypeMap.GetLogicalType(Type, int?, int?)"/>
    public static Apache.Arrow.Serialization.Mapping.ArrowTypeResult GetLogicalType(Type clrType, int? precision, int? scale)
    {
        // A list's width is its element's.
        if (TryGetCollectionElementType(clrType, out var elementType))
        {
            var item = ArrowTypeMap.GetField("item", GetLogicalType(elementType, precision, scale), isNullable: true);
            return new Apache.Arrow.Serialization.Mapping.ArrowTypeResult(new ListType(item));
        }

        return ArrowTypeMap.GetLogicalType(clrType, precision, scale);
    }


    /// <summary>Whether a step can write a column of this type from values (<see cref="ArrowTypeMap.HasAppender"/>).</summary>
    public static bool HasAppender(IArrowType type) => ArrowTypeMap.HasAppender(type);

    /// <summary>
    /// The column's builder and the rule a value meets to enter it, resolved once for the column:
    /// <see cref="ArrowTypeMap.CompileAppender"/>, which refuses a value of another type naming the column.
    /// Hold it for the column's lifetime and append each cell to it.
    /// </summary>
    public static ArrowAppender CreateAppender(Field field) => ArrowTypeMap.CompileAppender(field);

    public static object? GetValue(IArrowArray array, int index)
        => ArrowTypeMap.GetValue(array, index);
}
