using Apache.Arrow;
using Apache.Arrow.Types;
using DtPipe.Adapters.Shared.Infrastructure;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using NpgsqlTypes;

namespace DtPipe.Adapters.PostgreSQL;

/// <summary>
/// The correspondence between PostgreSQL column types and dtpipe's columns, in both directions, and the one place a
/// PostgreSQL type is declared. A column's Arrow field reaches a row through the CLR type the engine derives from it
/// (<see cref="ArrowTypeMapper.GetClrTypeFromField"/>), which is how every other adapter's columns are keyed. The table
/// answers what the reader makes of a type the server reports, the type a <c>CREATE TABLE</c> spells, the type a value is
/// written under (the COPY's), and the integer columns the writer refuses for want of a row.
/// </summary>
/// <remarks>
/// Not every facet of a row is present in every row: a type the reader only reads as text has no spelling of its own
/// (a column of it is created as <c>TEXT</c>, the default), and <c>interval</c> and <c>char</c> are spelled and written but
/// not read as themselves. A CLR type with no row is created as <c>TEXT</c> and written as text: a list or a struct
/// reaches the writer as JSON, and the gate has already refused what no column can hold.
/// </remarks>
internal static class PostgreSqlColumns
{
    /// <summary>How a declared decimal is spelled, and the bare type that holds any decimal exactly.</summary>
    public static readonly DecimalSpelling Numeric = new("NUMERIC", 1000, 1000, BareIsExact: true);

    /// <summary>
    /// One PostgreSQL type. <see cref="Keyword"/> is what a <c>CREATE TABLE</c> spells for the CLR type, <see cref="Db"/> the
    /// type a value is written under, <see cref="Names"/> the lower-case names a target's column reports (its
    /// <c>udt_name</c> and its <c>data_type</c>), <see cref="Reads"/> the types the server reports that the reader reads as
    /// this row, and <see cref="InArray"/> whether an array of it is read.
    /// </summary>
    internal sealed record Row(string Keyword, NpgsqlDbType Db, Type Clr, params string[] Names)
    {
        public IReadOnlyList<NpgsqlDbType> Reads { get; init; } = [Db];

        /// <summary>Read as a string under the reported type, which Npgsql decodes itself (a jsonb keeps its version byte as raw text).</summary>
        public bool AsText { get; init; }

        public bool InArray { get; init; }
    }

    private static readonly Row[] Rows =
    [
        new("BOOLEAN", NpgsqlDbType.Boolean, typeof(bool), "boolean", "bool") { InArray = true },
        new("SMALLINT", NpgsqlDbType.Smallint, typeof(short), "smallint", "int2") { InArray = true },
        new("INTEGER", NpgsqlDbType.Integer, typeof(int), "integer", "int", "int4") { InArray = true },
        new("BIGINT", NpgsqlDbType.Bigint, typeof(long), "bigint", "int8") { InArray = true },
        new("REAL", NpgsqlDbType.Real, typeof(float), "real", "float4") { InArray = true },
        new("DOUBLE PRECISION", NpgsqlDbType.Double, typeof(double), "double precision", "float8") { InArray = true },
        new(Numeric.Undeclared, NpgsqlDbType.Numeric, typeof(decimal), "numeric", "decimal") { InArray = true },
        new("TIMESTAMP", NpgsqlDbType.Timestamp, typeof(DateTime), "timestamp", "timestamp without time zone") { InArray = true },
        // Npgsql reports timestamptz as DateTime, which would make the column a zone-less Arrow timestamp: the instant
        // would then be written and read back as a wall clock, which the server resolves against the session's zone.
        new("TIMESTAMPTZ", NpgsqlDbType.TimestampTz, typeof(DateTimeOffset), "timestamptz", "timestamp with time zone") { InArray = true },
        new("DATE", NpgsqlDbType.Date, typeof(DateOnly), "date") { InArray = true },
        new("TIME", NpgsqlDbType.Time, typeof(TimeOnly), "time", "time without time zone"),
        // Spelled and written, never read: the reader has no form for it, so a column of it is refused with its cast.
        new("INTERVAL", NpgsqlDbType.Interval, typeof(TimeSpan), "interval") { Reads = [] },
        new("UUID", NpgsqlDbType.Uuid, typeof(Guid), "uuid"),
        new("BYTEA", NpgsqlDbType.Bytea, typeof(byte[]), "bytea"),
        new("TEXT", NpgsqlDbType.Text, typeof(string), "text", "varchar", "character varying", "char", "character")
        {
            AsText = true,
            InArray = true,
            Reads =
            [
                NpgsqlDbType.Text, NpgsqlDbType.Varchar, NpgsqlDbType.Char, NpgsqlDbType.Name, NpgsqlDbType.Citext,
                NpgsqlDbType.Xml, NpgsqlDbType.Json, NpgsqlDbType.Jsonb, NpgsqlDbType.JsonPath, NpgsqlDbType.LTree,
                NpgsqlDbType.LQuery, NpgsqlDbType.LTxtQuery, NpgsqlDbType.Bit, NpgsqlDbType.Varbit,
            ]
        },
        // A char the pipeline carries is created and written as one character; the server's char is read as text.
        new("CHAR(1)", NpgsqlDbType.Char, typeof(char)) { Reads = [] },
    ];

    // A type declared twice is a fault the table cannot answer, so each index refuses a repeated key as it is built.
    private static readonly Dictionary<Type, Row> ByClr = Rows.ToDictionary(r => r.Clr);
    private static readonly Dictionary<string, Row> ByName = Rows.SelectMany(r => r.Names.Select(n => (n, r))).ToDictionary(p => p.n, p => p.r);
    private static readonly Dictionary<NpgsqlDbType, Row> ByReported = Rows.SelectMany(r => r.Reads.Select(t => (t, r))).ToDictionary(p => p.t, p => p.r);

    private static readonly Row Default = ByClr[typeof(string)];

    // The types the reader reads as text whose binary form is not that text: a COPY sends a text to one under its own type,
    // which Npgsql encodes (a jsonb, a jsonpath and an ltree take a version byte first, a bit string its length).
    private static readonly Dictionary<string, NpgsqlDbType> Encoded = new(StringComparer.Ordinal)
    {
        ["jsonb"] = NpgsqlDbType.Jsonb,
        ["jsonpath"] = NpgsqlDbType.JsonPath,
        ["ltree"] = NpgsqlDbType.LTree,
        ["lquery"] = NpgsqlDbType.LQuery,
        ["ltxtquery"] = NpgsqlDbType.LTxtQuery,
        ["bit"] = NpgsqlDbType.Bit,
        ["varbit"] = NpgsqlDbType.Varbit,
    };

    /// <summary>The row that reads the type the server reports, or null when the reader has none: the column is refused.</summary>
    public static Row? Reading(NpgsqlDbType reported) => ByReported.GetValueOrDefault(reported);

    /// <summary>Whether an array of this row's CLR type is read.</summary>
    public static bool ReadsInArray(Type clr) => ByClr.TryGetValue(clr, out var row) && row.InArray;

    /// <summary>The spelling a <c>CREATE TABLE</c> gives a column of this CLR type; text when the table names none.</summary>
    public static string KeywordOf(Type clrType) => RowOf(clrType).Keyword;

    /// <summary>The type a value of this CLR type is written under; text when the table names none.</summary>
    public static NpgsqlDbType WriteTypeOf(Type clrType) => RowOf(clrType).Db;

    /// <summary>
    /// The type a value is written under into a column a target reports by this name: the column's own where a text is
    /// not its binary form, else the CLR type's.
    /// </summary>
    public static NpgsqlDbType WriteTypeOf(Type clrType, string providerType) =>
        clrType == typeof(string) && Encoded.TryGetValue(BareName(providerType), out var encoded) ? encoded : WriteTypeOf(clrType);

    /// <summary>
    /// The CLR type of a column a target reports by this name (<c>udt_name</c> or <c>data_type</c>, a length or precision
    /// ignored), a string when the table names none.
    /// </summary>
    public static Type ClrOf(string providerType) => ByName.GetValueOrDefault(BareName(providerType), Default).Clr;

    /// <summary>
    /// Whether the table names a type a target reports by this name. One it does not name is taken for text, which the
    /// server alone confirms (<see cref="TakesText"/>).
    /// </summary>
    public static bool Names(string providerType) => ByName.ContainsKey(BareName(providerType)) || Encoded.ContainsKey(BareName(providerType));

    /// <summary>
    /// The SQL condition that a value of the type <c>t</c> of <c>pg_type</c> has its own text as its binary form, so a
    /// COPY takes a text for it: a string type or an enum by its category, an extension's included, else a type whose
    /// receive function reads a text. A text sent for any other is read as the bytes of its number, in code 0 when the
    /// lengths agree: the eight characters of <c>12345.67</c> are a <c>money</c>.
    /// </summary>
    public const string TakesText =
        "(t.typcategory IN ('S', 'E') OR t.typreceive::text IN ('textrecv', 'json_recv', 'xml_recv', 'charrecv'))";

    /// <summary>
    /// The way out of an integer column the table has no row for: PostgreSQL has no 8-bit and no unsigned integer
    /// (<see cref="ColumnTypeRefusals.UnheldInteger"/>).
    /// </summary>
    public static IReadOnlyList<IArrowType>? Refusal(Field field) => ColumnTypeRefusals.UnheldInteger(field, ByClr.ContainsKey);

    private static string BareName(string providerType) => providerType.Split('(')[0].Trim().ToLowerInvariant();

    private static Row RowOf(Type clrType) => ByClr.GetValueOrDefault(Nullable.GetUnderlyingType(clrType) ?? clrType, Default);
}
