using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using DtPipe.Core.Infrastructure.Arrow;

namespace DtPipe.Core.Models;

/// <summary>
/// A column of a stream, described by its Arrow <see cref="Field"/>: its name, the type of its cells (unit, zone,
/// width and extension included) and its nullability. The CLR type a cell reads as and the width a decimal declares
/// are read off the field, never kept beside it. A step that leaves a column alone hands on this instance; a step
/// that rewrites it gives a new one whose field describes what the step produces. The nullability is the source's:
/// a step whose script may return null declares its batches nullable without saying so here.
/// </summary>
public sealed record PipeColumnInfo
{
    /// <summary>
    /// Field metadata key marking a column its source declares text whatever its cells hold: a struct, a list or a
    /// map a reader of nested text (JSONL, XML) carries as it read it. Its CLR type is <see cref="object"/>: a writer
    /// writes it as text (JSON), and a script receives the value as it came.
    /// </summary>
    public const string DeclaredTextKey = "DtPipe:declared-type";

    private const string DeclaredTextValue = "text";

    /// <summary>
    /// Field metadata key marking a column whose type its source reads off the rows and which it read none of: the type of the
    /// field stands for one nobody knows. A source that has given a row, even a null, never marks a column.
    /// </summary>
    public const string UnseenTypeKey = "DtPipe:unseen-type";

    private const string UnseenTypeValue = "true";

    // The parameters keep the names of the properties they set, which callers name as arguments.
    /// <param name="Field">What the column's cells are, as every batch of the stream declares them.</param>
    /// <param name="IsCaseSensitive">Whether the column name requires case-sensitive handling (must be quoted).</param>
    /// <param name="OriginalName">Original column name if normalization occurred (e.g. from UPPERCASE to Normal case).</param>
    public PipeColumnInfo(Field Field, bool IsCaseSensitive = false, string? OriginalName = null)
    {
        this.Field = Field ?? throw new ArgumentNullException(nameof(Field));
        this.IsCaseSensitive = IsCaseSensitive;
        this.OriginalName = OriginalName;
        ClrType = ClrTypeOf(Field);
        (Precision, Scale) = ArrowSchemaFactory.DeclaredWidth(Field);
    }

    /// <summary>
    /// The column of the values of <paramref name="ClrType"/>, its field the one <see cref="ArrowTypeMapper.GetField(string, Type, bool, int?, int?)"/>
    /// gives that type and the width a decimal declares; a column of <see cref="object"/> is text, declared so
    /// (<see cref="DeclaredTextKey"/>). A type with no Arrow form is refused.
    /// </summary>
    public PipeColumnInfo(string Name, Type ClrType, bool IsNullable, bool IsCaseSensitive = false, string? OriginalName = null,
        int? Precision = null, int? Scale = null)
        : this(ClrType == typeof(object)
                ? DeclaredText(ArrowTypeMapper.GetField(Name, typeof(string), IsNullable))
                : ArrowTypeMapper.GetField(Name, ClrType, IsNullable, Precision, Scale),
            IsCaseSensitive, OriginalName)
    {
    }

    /// <summary>What the column's cells are.</summary>
    public Field Field { get; }

    public string Name => Field.Name;

    /// <summary>
    /// The type a cell of the column reads as: the one <see cref="ArrowTypeMapper.GetClrTypeFromField"/> names, whatever
    /// the reader (a list is the <c>List&lt;T&gt;</c> of its element's type), and <see cref="object"/> for a column declared
    /// text (<see cref="DeclaredTextKey"/>).
    /// </summary>
    public Type ClrType { get; }

    public bool IsNullable => Field.IsNullable;

    /// <summary>Numeric precision the field declares, null when it declares none (<see cref="ArrowSchemaFactory.DeclaredWidth"/>).</summary>
    public int? Precision { get; }

    /// <summary>Numeric scale the field declares, null when it declares none.</summary>
    public int? Scale { get; }

    public bool IsCaseSensitive { get; init; }

    public string? OriginalName { get; init; }

    /// <summary>The same column under <paramref name="name"/>: its cells, nullability and spelling unchanged.</summary>
    public PipeColumnInfo Renamed(string name)
        => new(new Field(name, Field.DataType, Field.IsNullable, Field.HasMetadata ? Field.Metadata : null), IsCaseSensitive, OriginalName);

    /// <summary>The same column, whose cells a step may leave null.</summary>
    public PipeColumnInfo Nullable() => IsNullable ? this : Rewritten(WithNullability(Field, true));

    /// <summary><paramref name="field"/>, its cells declared nullable or never null.</summary>
    public static Field WithNullability(Field field, bool nullable)
        => field.IsNullable == nullable ? field : new Field(field.Name, field.DataType, nullable, field.HasMetadata ? field.Metadata : null);

    /// <summary>The column with the cells <paramref name="field"/> describes, under the same name and spelling.</summary>
    public PipeColumnInfo Rewritten(Field field) => new(field, IsCaseSensitive, OriginalName);

    /// <summary><paramref name="field"/>, marked as a column its source declares text (<see cref="DeclaredTextKey"/>).</summary>
    public static Field DeclaredText(Field field) => Marked(field, DeclaredTextKey, DeclaredTextValue);

    /// <summary><paramref name="field"/>, marked as a column whose type no row gave (<see cref="UnseenTypeKey"/>).</summary>
    public static Field UnseenType(Field field) => Marked(field, UnseenTypeKey, UnseenTypeValue);

    private static Field Marked(Field field, string key, string value)
    {
        var metadata = field.HasMetadata ? new Dictionary<string, string>(field.Metadata) : new Dictionary<string, string>();
        metadata[key] = value;
        return new Field(field.Name, field.DataType, field.IsNullable, metadata);
    }

    /// <summary>Whether <paramref name="field"/> is marked as a column its source declares text (<see cref="DeclaredTextKey"/>).</summary>
    public static bool IsDeclaredText(Field field)
        => field.HasMetadata && field.Metadata.TryGetValue(DeclaredTextKey, out var value) && value == DeclaredTextValue;

    /// <summary>Whether <paramref name="field"/> is marked as a column whose type no row gave (<see cref="UnseenTypeKey"/>).</summary>
    public static bool IsTypeUnseen(Field field)
        => field.HasMetadata && field.Metadata.TryGetValue(UnseenTypeKey, out var value) && value == UnseenTypeValue;

    private static Type ClrTypeOf(Field field)
        => IsDeclaredText(field) ? typeof(object) : ArrowTypeMapper.GetClrTypeFromField(field);

    // Two columns are one when their fields read their cells alike and say the same of them: a Field has no equality of its own.
    public bool Equals(PipeColumnInfo? other)
        => other is not null
           && (ReferenceEquals(this, other)
               || (IsCaseSensitive == other.IsCaseSensitive
                   && OriginalName == other.OriginalName
                   && SameField(Field, other.Field)));

    public override int GetHashCode() => HashCode.Combine(Name, IsNullable, Field.DataType.TypeId, IsCaseSensitive, OriginalName);

    private static bool SameField(Field a, Field b)
        => ReferenceEquals(a, b)
           || (a.Name == b.Name
               && a.IsNullable == b.IsNullable
               && ArrowTypeEquality.Same(a.DataType, b.DataType)
               && ArrowTypeEquality.SameMetadata(a, b));
}
