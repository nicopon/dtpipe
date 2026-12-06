using DtPipe.Jobs;
using Xunit;
using YamlDotNet.RepresentationModel;

namespace DtPipe.Tests.Unit.Jobs;

/// <summary>
/// The one rule of a branch's parameters: the values each type admits, which no type lets out of the place of its token, and the
/// union of several branches. Whoever launches a run chooses the value, so the type alone confines it.
/// </summary>
public sealed class ParameterValuesTests
{
    private static ParameterDeclaration Declared(string type) =>
        new("p", type, type == ParameterValues.Enum ? ["EU", "US"] : [], null);

    [Theory]
    [InlineData(ParameterValues.Enum, "EU", true)]
    [InlineData(ParameterValues.Enum, "FR", false)]
    [InlineData(ParameterValues.Integer, "42", true)]
    [InlineData(ParameterValues.Integer, "-42", false)]
    [InlineData(ParameterValues.Integer, "1; DROP TABLE t", false)]
    [InlineData(ParameterValues.Date, "2024-06-01", true)]
    [InlineData(ParameterValues.Date, "2024-06-01' OR '1'='1", false)]
    [InlineData(ParameterValues.Instant, "2024-06-01T10:30:00.123+02:00", true)]
    [InlineData(ParameterValues.Instant, "2024-06-01T10:30:00Z\n", false)]
    public void A_Value_Is_Admitted_Only_As_Its_Type(string type, string value, bool admitted) =>
        Assert.Equal(admitted, ParameterValues.Refusal(Declared(type), value) is null);

    [Fact]
    public void Two_Branches_Unite_On_One_Declaration_And_A_Conflict_Names_Both()
    {
        var one = new ParameterDeclaration("region", ParameterValues.Enum, ["EU", "US"], "EU");
        var same = new ParameterDeclaration("region", ParameterValues.Enum, ["US", "EU"], "EU");
        var other = new ParameterDeclaration("region", ParameterValues.Enum, ["EU", "US", "APAC"], "EU");

        var (union, refusal) = ParameterValues.Union([("shop/orders", [one]), ("lake/landing", [same])]);
        Assert.Null(refusal);
        Assert.Equal(one, Assert.Single(union).Value);

        var (_, conflict) = ParameterValues.Union([("shop/orders", [one]), ("lake/landing", [other])]);
        Assert.Contains("'region'", conflict);
        Assert.Contains("shop/orders", conflict);
        Assert.Contains("lake/landing", conflict);
    }

    private static string Branch(string spec) => $"input: csv:f-${{{{param://p}}}}.csv\nparameters:\n  p: {{ {spec} }}\n";

    [Theory]
    [InlineData(ParameterValues.CursorPerValue)]
    [InlineData(ParameterValues.CursorShared)]
    public void A_Declaration_Reads_Its_Cursor_Marker(string marker)
    {
        var (declarations, refusal) = ParameterValues.Read("b", JobYaml.ParseBranch(Branch($"type: enum, values: [EU, US], default: EU, cursor: {marker}")));
        Assert.Null(refusal);
        Assert.Equal(marker, Assert.Single(declarations).Cursor);
    }

    [Fact]
    public void A_Declaration_Without_A_Marker_Has_None()
    {
        var (declarations, _) = ParameterValues.Read("b", JobYaml.ParseBranch(Branch("type: enum, values: [EU, US], default: EU")));
        Assert.Null(Assert.Single(declarations).Cursor);
    }

    [Fact]
    public void A_Cursor_Marker_Other_Than_The_Two_Is_Refused_Naming_Them()
    {
        var refusal = ParameterValues.Read("b", JobYaml.ParseBranch(Branch("type: enum, values: [EU, US], cursor: each"))).Refusal;
        Assert.Contains(ParameterValues.CursorPerValue, refusal);
        Assert.Contains(ParameterValues.CursorShared, refusal);
    }

    [Theory]
    [InlineData("type: integer, default: 1")]
    [InlineData("type: date, default: 2024-06-01")]
    [InlineData("type: instant, default: 2024-06-01T10:30:00")]
    public void Per_Value_Is_Refused_On_A_Type_Other_Than_Enum(string spec)
    {
        var refusal = ParameterValues.Read("b", JobYaml.ParseBranch(Branch(spec + ", cursor: per-value"))).Refusal;
        Assert.Contains(ParameterValues.CursorPerValue, refusal);
        Assert.Contains("only an enum", refusal);
    }

    [Theory]
    [InlineData("type: enum, values: [EU, US], default: EU")]
    [InlineData("type: integer, default: 1")]
    [InlineData("type: date, default: 2024-06-01")]
    [InlineData("type: instant, default: 2024-06-01T10:30:00")]
    public void Shared_Is_Admitted_On_Every_Type(string spec)
    {
        var (declarations, refusal) = ParameterValues.Read("b", JobYaml.ParseBranch(Branch(spec + ", cursor: shared")));
        Assert.Null(refusal);
        Assert.Equal(ParameterValues.CursorShared, Assert.Single(declarations).Cursor);
    }

    [Fact]
    public void The_Unknown_Key_Refusal_Names_The_Cursor_Key()
    {
        var refusal = ParameterValues.Read("b", JobYaml.ParseBranch(Branch("type: integer, extra: 1"))).Refusal;
        Assert.Contains(ParameterValues.CursorKey, refusal);
    }

    [Fact]
    public void Two_Declarations_Of_A_Name_That_Differ_By_Their_Marker_Conflict_And_The_Message_Shows_It()
    {
        var none = new ParameterDeclaration("region", ParameterValues.Enum, ["EU", "US"], "EU");
        var perValue = none with { Cursor = ParameterValues.CursorPerValue };
        var shared = none with { Cursor = ParameterValues.CursorShared };

        Assert.Null(ParameterValues.Union([("a", [perValue]), ("b", [perValue])]).Refusal);
        foreach (var (first, second) in new[] { (none, perValue), (perValue, none), (perValue, shared) })
        {
            var (_, conflict) = ParameterValues.Union([("a", [first]), ("b", [second])]);
            Assert.Contains("'region'", conflict);
            Assert.Contains(first.Cursor is null ? "no cursor marker" : $"cursor {first.Cursor}", conflict);
            Assert.Contains(second.Cursor is null ? "no cursor marker" : $"cursor {second.Cursor}", conflict);
        }
    }

    private static string? Refused(string branch) => ParameterValues.Read("b", JobYaml.ParseBranch(branch)).Refusal;

    // Values each type other than enum admits, at its shortest and its longest forms; the test explores every value one character
    // away from them.
    private static readonly Dictionary<string, string[]> Admitted = new()
    {
        [ParameterValues.Integer] = ["0", "999999999999999999"],
        [ParameterValues.Date] = ["2024-06-01"],
        [ParameterValues.Instant] = ["2024-06-01T10:30:00", "2024-06-01 10:30:00.1234567+02:00", "2024-06-01T10:30:00Z"],
    };

    private static readonly char[] Structure = ['\'', '"', '`', ';', '/', '\\', '@', '?', '#', '%', '='];

    // A value that, written beside a literal, closes a quote, leaves a path, opens a comment or an option: a structure character,
    // a pair of dots, or an end that forms "--" or "/*" with the neighbouring text.
    private static bool Confined(string value) =>
        value.IndexOfAny(Structure) < 0 && !value.Contains("..")
        && value[0] is not ('-' or '/' or '*') && value[^1] is not ('-' or '/' or '*');

    // Every value one character away from `sample`: one UTF-16 unit inserted, substituted or removed, at every position.
    private static IEnumerable<string> Neighbours(string sample)
    {
        yield return sample;
        for (var at = 0; at <= sample.Length; at++)
        {
            for (var c = 0; c <= char.MaxValue; c++)
            {
                var unit = ((char)c).ToString();
                yield return sample.Insert(at, unit);
                if (at < sample.Length) yield return sample.Remove(at, 1).Insert(at, unit);
            }
            if (at < sample.Length) yield return sample.Remove(at, 1);
        }
    }

    [Fact]
    public void No_Type_Admits_A_Value_That_Leaves_The_Place_Of_Its_Token()
    {
        foreach (var type in ParameterValues.Types.Where(t => t != ParameterValues.Enum))
        {
            Assert.True(Admitted.TryGetValue(type, out var samples), $"the type '{type}' is not covered by this test: add its admitted values.");
            var declaration = Declared(type);
            foreach (var sample in samples!)
            {
                Assert.Null(ParameterValues.Refusal(declaration, sample));
                var escaping = Neighbours(sample).Where(m => m.Length > 0 && ParameterValues.Refusal(declaration, m) is null && !Confined(m)).Take(3).ToList();
                Assert.True(escaping.Count == 0, $"the type '{type}' admits {string.Join(", ", escaping.Select(m => $"'{m}'"))}.");
            }
        }
    }

    // The exact characters a value of each type other than enum may hold. An instant holds ':', '+' and a space, so it belongs in a
    // quoted literal and never in a path or a URI; a path takes a date.
    private static readonly Dictionary<string, string> Characters = new()
    {
        [ParameterValues.Integer] = "0123456789",
        [ParameterValues.Date] = "0123456789-",
        [ParameterValues.Instant] = "0123456789-T :.Z+",
    };

    [Fact]
    public void A_Type_Admits_Exactly_The_Characters_The_Rule_Names()
    {
        foreach (var type in ParameterValues.Types.Where(t => t != ParameterValues.Enum))
        {
            Assert.True(Characters.TryGetValue(type, out var named), $"the type '{type}' is not covered by this test: add its characters.");
            Assert.True(Admitted.TryGetValue(type, out var samples), $"the type '{type}' is not covered by this test: add its admitted values.");
            var declaration = Declared(type);
            var seen = new HashSet<char>();
            foreach (var sample in samples!)
            {
                foreach (var value in Neighbours(sample).Where(m => ParameterValues.Refusal(declaration, m) is null))
                    seen.UnionWith(value);
            }
            var message = $"the type '{type}' admits {{0}}: the rule 'A parameter value is confined by its type' in .claude/rules/engine-invariants.md, " +
                          "the guide docs/guides/parameters.md and the summary of ParameterValues name these characters, so read them before changing this set.";
            var added = new string(seen.Except(named!).Order().ToArray());
            var missing = new string(named!.Except(seen).Order().ToArray());
            Assert.True(added.Length == 0, string.Format(message, $"'{added}' beyond '{named}'"));
            Assert.True(missing.Length == 0, string.Format(message, $"no longer '{missing}' of '{named}'"));
        }
    }

    [Fact]
    public void A_Token_Its_Branch_Does_Not_Declare_Is_Refused_By_Name()
    {
        var refusal = Refused("input: pg:Host=db\nprovider-options:\n  pg:\n    query: SELECT * FROM t WHERE region = '${{param://region}}'\n");

        Assert.Contains("${{param://region}}", refusal);
        Assert.Contains("parameters:", refusal);
    }

    [Theory]
    [InlineData("parameters:\n  r: { type: segment, default: a }\n", "none of")]
    [InlineData("parameters:\n  r: { type: integer, values: [1, 2], default: 1 }\n", "only an enum lists")]
    [InlineData("parameters:\n  r: { type: date, default: yesterday }\n", "its type refuses")]
    [InlineData("parameters:\n  1r: { type: integer, default: 1 }\n", "a name is")]
    [InlineData("parameters:\n  r: { type: enum, values: [EU], default: '${{REGION}}' }\n", "never interpolated")]
    [InlineData("parameters:\n  r: { type: enum, values: [EU], default: EU }\n  unused: { type: integer, default: 1 }\n", "cites it nowhere")]
    public void A_Faulty_Declaration_Is_Refused_By_Name(string declaration, string expected)
    {
        var refusal = Refused("output: az://c/d/${{param://r}}/x.parquet\n" + declaration);

        Assert.Contains(expected, refusal);
    }

    [Fact]
    public void A_Branch_That_References_A_Brick_Declares_Nothing()
    {
        var branch = JobYaml.ParseBranch("input: brick:shop/orders\nparameters:\n  r: { type: enum, values: [EU], default: EU }\n");

        Assert.Equal(ParameterValues.BrickReferenceRefusal("b"), ParameterValues.Read("b", branch).Refusal);
        Assert.Equal(ParameterValues.BrickReferenceRefusal("b"), BrickRef.Misuse("b", branch));
    }
}
