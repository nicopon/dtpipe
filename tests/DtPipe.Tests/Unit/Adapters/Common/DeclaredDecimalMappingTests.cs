using DtPipe.Adapters.DuckDB;
using DtPipe.Adapters.MySql;
using DtPipe.Adapters.Oracle;
using DtPipe.Adapters.PostgreSQL;
using DtPipe.Adapters.SqlServer;
using DtPipe.Adapters.Sqlite;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.Common;

/// <summary>
/// One rule for every SQL dialect: a decimal the source declares a precision and scale for is
/// created at that width within what the engine accepts; anything else takes the dialect's type
/// for the CLR type. SQLite has no fixed-point type to honour a declaration with.
/// </summary>
public class DeclaredDecimalMappingTests
{
    /// <summary>One dialect under test; <see cref="ToString"/> names it in the test's display name.</summary>
    public sealed record DialectCase(string Name, ITypeMapper Mapper, bool HonoursDeclaration)
    {
        public override string ToString() => Name;
    }

    public static TheoryData<DialectCase> Dialects => new()
    {
        new DialectCase("postgresql", PostgreSqlTypeConverter.Instance, true),
        new DialectCase("mysql", MySqlTypeConverter.Instance, true),
        new DialectCase("sqlserver", SqlServerTypeConverter.Instance, true),
        new DialectCase("oracle", OracleTypeConverter.Instance, true),
        new DialectCase("duckdb", DuckDbTypeConverter.Instance, true),
        new DialectCase("sqlite", SqliteTypeConverter.Instance, false),
    };

    [Theory]
    [MemberData(nameof(Dialects))]
    public void A_Declared_Decimal_Is_Created_At_Its_Width(DialectCase d)
    {
        var type = d.Mapper.NativeTypeOf(Column(typeof(decimal), 18, 9).Field);

        if (d.HonoursDeclaration)
            Assert.Contains("(18,9)", type.Replace(" ", ""));
        else
            Assert.Equal(d.Mapper.NativeTypeOf(Column(typeof(decimal), null, null).Field), type);
    }

    [Theory]
    [MemberData(nameof(Dialects))]
    public void A_Nullable_Declared_Decimal_Is_Treated_Like_A_Decimal(DialectCase d)
    {
        var type = d.Mapper.NativeTypeOf(Column(typeof(decimal?), 10, 2).Field);

        Assert.Equal(d.HonoursDeclaration, type.Replace(" ", "").Contains("(10,2)"));
    }

    [Theory]
    [MemberData(nameof(Dialects))]
    public void A_Declaration_Out_Of_Range_Takes_The_Type_Of_The_Clr_Decimal(DialectCase d)
    {
        var fallback = d.Mapper.NativeTypeOf(Column(typeof(decimal), null, null).Field);

        Assert.Equal(fallback, d.Mapper.NativeTypeOf(Column(typeof(decimal), 0, 0).Field));
        Assert.Equal(fallback, d.Mapper.NativeTypeOf(Column(typeof(decimal), 10, 11).Field));
        Assert.Equal(fallback, d.Mapper.NativeTypeOf(Column(typeof(decimal), 10, -1).Field));
        Assert.Equal(fallback, d.Mapper.NativeTypeOf(Column(typeof(decimal), 10, null).Field));
    }

    [Fact]
    public void A_Width_Past_38_Digits_Takes_The_Default_Of_Every_Engine()
    {
        // A column travels at 38 digits at most: one that declares more declares no width.
        foreach (var narrow in new ITypeMapper[] { PostgreSqlTypeConverter.Instance, MySqlTypeConverter.Instance, SqlServerTypeConverter.Instance, OracleTypeConverter.Instance, DuckDbTypeConverter.Instance })
            Assert.Equal(narrow.NativeTypeOf(Column(typeof(decimal), null, null).Field), Map(narrow, 60, 2));

        // MySQL stops at 30 decimals whatever the precision.
        Assert.Equal(MySqlTypeConverter.Instance.NativeTypeOf(Column(typeof(decimal), null, null).Field), Map(MySqlTypeConverter.Instance, 38, 31));
    }

    private static string Map(ITypeMapper mapper, int precision, int scale)
        => mapper.NativeTypeOf(Column(typeof(decimal), precision, scale).Field);

    [Theory]
    [MemberData(nameof(Dialects))]
    public void A_Declaration_On_Another_Type_Changes_Nothing(DialectCase d)
        => Assert.Equal(d.Mapper.NativeTypeOf(Column(typeof(long), null, null).Field), d.Mapper.NativeTypeOf(Column(typeof(long), 18, 9).Field));

    private static PipeColumnInfo Column(Type clr, int? precision, int? scale)
        => new("c", clr, true, Precision: precision, Scale: scale);
}
