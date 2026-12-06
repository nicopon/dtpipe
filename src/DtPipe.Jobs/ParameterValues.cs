using System.Text.RegularExpressions;
using YamlDotNet.RepresentationModel;

namespace DtPipe.Jobs;

/// <summary>
/// A parameter a branch declares under <c>parameters:</c>. <see cref="Values"/> is empty unless the type is
/// <see cref="ParameterValues.Enum"/>. Two declarations are equal when they have the same name, type and default and
/// admit the same set of values, in whatever order they are written, and say the same of a cursor: what
/// <see cref="ParameterValues.Union"/> compares. <see cref="Cursor"/> is what the declaration says a value of the parameter does to a
/// cursor, <see cref="ParameterValues.CursorPerValue"/> (an <c>enum</c> only) or <see cref="ParameterValues.CursorShared"/>; null when it
/// says nothing, which differs from both.
/// </summary>
public sealed record ParameterDeclaration(string Name, string Type, IReadOnlyList<string> Values, string? Default, string? Cursor = null)
{
    public bool Equals(ParameterDeclaration? other) =>
        other is not null && Name == other.Name && Type == other.Type && Default == other.Default && Cursor == other.Cursor
        && Values.ToHashSet(StringComparer.Ordinal).SetEquals(other.Values);

    public override int GetHashCode() =>
        HashCode.Combine(Name, Type, Default, Cursor, string.Join('\n', Values.Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal)));
}

/// <summary>
/// The one rule of a branch's parameters, shared by the CLI's loader, a node's bricks, the coordinator and the studio: what a
/// declaration may say, which values a parameter admits, which declaration each <c>${{param://name}}</c> of a branch cites, and
/// the union of the declarations of several branches. A value is substituted as text by whoever launches a run, not by whoever
/// wrote the branch, so what it may be is decided by its type alone: a type other than <see cref="Enum"/> admits no quote, no
/// statement separator and no end that forms a comment, so a value never leaves a quoted literal, whatever quotes the author put
/// around it. An <c>instant</c> does admit <c>:</c>, <c>+</c> and a space, so it belongs in a quoted literal and never in a path or a
/// URI: a path takes a <c>date</c>. Where the token stands is the author's choice and is never judged: a token written where it composes a table, a
/// bucket or a server delegates that choice to whoever launches the run, as a literal there would. An adapter never sees a
/// parameter, only the text once substituted.
/// </summary>
public static partial class ParameterValues
{
    /// <summary>The scheme of a parameter's token, compared without case like every scheme of a job.</summary>
    public const string Scheme = "param://";

    /// <summary>
    /// The variable a pipeline node gives the <c>dtpipe</c> it starts: the run's values, a JSON object of name to value, read
    /// once for that process. The node and the CLI both read the name here, so the two cannot name different variables.
    /// </summary>
    public const string Variable = "DTPIPE_PARAMETERS";

    public const string Enum = "enum";
    public const string Integer = "integer";
    public const string Date = "date";
    public const string Instant = "instant";

    /// <summary>The longest value admitted, and the longest value an enum may list.</summary>
    public const int MaxLength = 64;

    /// <summary>Every type a parameter may declare.</summary>
    public static IReadOnlyList<string> Types { get; } = [Enum, Integer, Date, Instant];

    /// <summary>The key of a declaration that says what a value of the parameter does to a cursor.</summary>
    public const string CursorKey = "cursor";

    /// <summary>A cursor is kept for each value of the parameter. Admitted on an <see cref="Enum"/> only.</summary>
    public const string CursorPerValue = "per-value";

    /// <summary>One cursor serves every value of the parameter. Admitted on any type.</summary>
    public const string CursorShared = "shared";

    private const string TypeKey = "type";
    private const string ValuesKey = "values";
    private const string DefaultKey = "default";

    private static readonly YamlScalarNode ParametersNode = new(JobKeys.Parameters);

    /// <summary>Why <paramref name="value"/> is not a value of <paramref name="declaration"/>, or <c>null</c> when it is.</summary>
    public static string? Refusal(ParameterDeclaration declaration, string? value)
    {
        var name = declaration.Name;
        if (string.IsNullOrEmpty(value)) return $"the value of '{name}' is empty.";
        if (value.Length > MaxLength) return $"the value of '{name}' is longer than {MaxLength} characters.";
        var admitted = declaration.Type switch
        {
            Enum => declaration.Values.Contains(value, StringComparer.Ordinal),
            Integer => IntegerPattern().IsMatch(value),
            Date => DatePattern().IsMatch(value),
            Instant => InstantPattern().IsMatch(value),
            _ => false,
        };
        return admitted ? null : declaration.Type switch
        {
            Enum => $"the value of '{name}' is none of {string.Join(", ", declaration.Values)}.",
            Integer => $"the value of '{name}' is not an unsigned integer of at most 18 digits.",
            Date => $"the value of '{name}' is not an ISO 8601 date (YYYY-MM-DD).",
            Instant => $"the value of '{name}' is not an ISO 8601 instant (YYYY-MM-DDThh:mm:ss, a fraction and an offset optional).",
            _ => $"'{name}' is of the type '{declaration.Type}', which admits no value.",
        };
    }

    /// <summary>
    /// The value a run gives <paramref name="declaration"/>: <paramref name="given"/> when there is one, the default otherwise;
    /// or why there is none (no default and none given) or why its type refuses it. Never a stand-in value.
    /// </summary>
    public static (string? Value, string? Refusal) Resolve(ParameterDeclaration declaration, string? given)
    {
        var value = given ?? declaration.Default;
        if (value is null)
            return (null, $"the value of '{declaration.Name}' is missing: it declares no default and none was given.");
        return Refusal(declaration, value) is { } refusal ? (null, refusal) : (value, null);
    }

    /// <summary>
    /// The value every parameter of <paramref name="union"/> takes in a run that is <paramref name="given"/> these values: the given
    /// value, else the default, judged by <see cref="Resolve(ParameterDeclaration, string?)"/>. Or why the run cannot be: a name given
    /// that <paramref name="union"/> does not hold (refused first, naming what it holds), then the first parameter, by name, whose
    /// value is missing or refused by its type. <paramref name="owner"/> says whose parameters they are, for that first sentence.
    /// </summary>
    public static (IReadOnlyDictionary<string, string> Values, string? Refusal) ResolveAll(
        IReadOnlyDictionary<string, ParameterDeclaration> union, IReadOnlyDictionary<string, string>? given, string owner)
    {
        var none = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var name in (given?.Keys ?? []).Order(StringComparer.Ordinal))
        {
            if (!union.ContainsKey(name))
                return (none, $"{owner} declares no parameter '{name}'"
                    + (union.Count == 0 ? "." : $" (it declares {string.Join(", ", union.Keys.Order(StringComparer.Ordinal))})."));
        }
        var values = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var declaration in union.Values.OrderBy(d => d.Name, StringComparer.Ordinal))
        {
            // A name given with no text is a value the type refuses, never a request for the default.
            string? asked = given is not null && given.TryGetValue(declaration.Name, out var text) ? text ?? "" : null;
            var (value, refusal) = Resolve(declaration, asked);
            if (value is null) return (none, refusal);
            values[declaration.Name] = value;
        }
        return (values, null);
    }

    /// <summary>
    /// <paramref name="text"/> with every <c>${{param://name}}</c> replaced by the value its parameter takes, for an execution
    /// that no job file arms: the value <paramref name="given"/> for it, else its declaration's default (<see cref="Resolve(ParameterDeclaration, string?)"/>);
    /// or why it cannot be: a token whose parameter is not declared, has no default and no given value, or is given a value its type
    /// refuses. A name in <paramref name="given"/> that no token cites is not judged here (<see cref="ResolveAll"/> judges the whole).
    /// Any other <c>${{…}}</c> is left for whoever resolves it.
    /// </summary>
    public static (string Text, string? Refusal) Substitute(
        string text, IReadOnlyList<ParameterDeclaration> declarations, IReadOnlyDictionary<string, string>? given = null)
    {
        var builder = new System.Text.StringBuilder();
        var last = 0;
        foreach (var token in VariableTokens.Of(text))
        {
            if (!token.Expression.StartsWith(Scheme, StringComparison.OrdinalIgnoreCase)) continue;
            var name = token.Expression[Scheme.Length..].Trim();
            var declaration = declarations.FirstOrDefault(d => d.Name == name);
            if (declaration is null) return (text, $"{Cited(name)} names no parameter this branch declares.");
            var (value, refusal) = Resolve(declaration, given is not null && given.TryGetValue(name, out var chosen) ? chosen ?? "" : null);
            if (value is null) return (text, refusal);
            builder.Append(text, last, token.Index - last).Append(value);
            last = token.Index + token.Length;
        }
        return (builder.Append(text, last, text.Length - last).ToString(), null);
    }

    /// <summary>
    /// The parameters of a run made of several branches, each named by <c>Owner</c> (a branch's alias, or a node's brick), or why
    /// they cannot be one: a name declared differently by two owners is refused, naming both, since a run gives one value to every
    /// branch that declares the name.
    /// </summary>
    public static (IReadOnlyDictionary<string, ParameterDeclaration> Union, string? Refusal) Union(
        IEnumerable<(string Owner, IReadOnlyList<ParameterDeclaration> Declarations)> owners)
    {
        var union = new Dictionary<string, (string Owner, ParameterDeclaration Declaration)>(StringComparer.Ordinal);
        foreach (var (owner, declarations) in owners)
        {
            foreach (var declaration in declarations)
            {
                if (!union.TryGetValue(declaration.Name, out var first))
                {
                    union[declaration.Name] = (owner, declaration);
                    continue;
                }
                if (!first.Declaration.Equals(declaration))
                    return (new Dictionary<string, ParameterDeclaration>(StringComparer.Ordinal),
                        $"The parameter '{declaration.Name}' is declared by '{first.Owner}' as {Describe(first.Declaration)} and by "
                        + $"'{owner}' as {Describe(declaration)}: a run gives one value to every branch that declares a name, so both "
                        + "declare it alike.");
            }
        }
        return (union.ToDictionary(kv => kv.Key, kv => kv.Value.Declaration, StringComparer.Ordinal), null);
    }

    /// <summary>
    /// The declarations of each of <paramref name="branches"/>, under its alias, each read by <see cref="Read"/>; or the first
    /// refusal. Each branch is judged alone: two branches that declare a name differently are <see cref="Union"/>'s to refuse,
    /// once they run together.
    /// </summary>
    public static (IReadOnlyList<(string Owner, IReadOnlyList<ParameterDeclaration> Declarations)> Branches, string? Refusal) Declared(
        IEnumerable<(string Alias, YamlMappingNode Branch)> branches)
    {
        var declared = new List<(string Owner, IReadOnlyList<ParameterDeclaration> Declarations)>();
        foreach (var (alias, branch) in branches)
        {
            var (declarations, refusal) = Read(alias, branch);
            if (refusal is not null) return ([], refusal);
            declared.Add((alias, declarations));
        }
        return (declared, null);
    }

    /// <summary>
    /// The parameters of a run of <paramref name="branches"/> and of what <paramref name="beside"/> declares elsewhere (a brick, on
    /// its node): each branch read by <see cref="Read"/>, then all joined by <see cref="Union"/>. Or the first refusal of either.
    /// </summary>
    public static (IReadOnlyDictionary<string, ParameterDeclaration> Union, string? Refusal) Of(
        IEnumerable<(string Alias, YamlMappingNode Branch)> branches,
        IEnumerable<(string Owner, IReadOnlyList<ParameterDeclaration> Declarations)>? beside = null)
    {
        var (declared, refusal) = Declared(branches);
        return refusal is null
            ? Union(declared.Concat(beside ?? []))
            : (new Dictionary<string, ParameterDeclaration>(StringComparer.Ordinal), refusal);
    }

    /// <summary>
    /// The parameters <paramref name="branch"/> declares, or why its declaration or its tokens are refused. A declaration is
    /// read as written and never interpolated; every <c>${{param://name}}</c> of the branch names a parameter the branch itself
    /// declares and every declared parameter is cited. A branch that references a brick declares nothing: the brick declares on
    /// its node.
    /// </summary>
    public static (IReadOnlyList<ParameterDeclaration> Declarations, string? Refusal) Read(string alias, YamlMappingNode branch)
    {
        branch.Children.TryGetValue(ParametersNode, out var node);
        if (node is not null && ReferencesABrick(branch)) return ([], BrickReferenceRefusal(alias));

        var declarations = new List<ParameterDeclaration>();
        if (node is not null && Declare(alias, node, declarations) is { } declared) return ([], declared);

        var cited = new HashSet<string>(StringComparer.Ordinal);
        foreach (var (key, value) in branch.Children)
        {
            if (key is YamlScalarNode { Value: JobKeys.Parameters }) continue;
            foreach (var token in Texts(key).Concat(Texts(value)).SelectMany(VariableTokens.Of))
            {
                if (!token.Expression.StartsWith(Scheme, StringComparison.OrdinalIgnoreCase)) continue;
                var name = token.Expression[Scheme.Length..].Trim();
                if (!VariableTokens.IsName(name))
                    return ([], $"'{alias}' cites ${{{{{token.Expression}}}}}: a parameter is cited as {Cited("name")}, and its default lives in its declaration.");
                if (declarations.All(d => d.Name != name))
                    return ([], $"'{alias}' cites {Cited(name)} and declares no parameter '{name}': a branch declares its parameters under "
                        + $"{JobKeys.Parameters}:, in a job file (--job).");
                cited.Add(name);
            }
        }

        if (declarations.FirstOrDefault(d => !cited.Contains(d.Name)) is { } unused)
            return ([], $"'{alias}' declares the parameter '{unused.Name}' and cites it nowhere: a run would ask for a value nothing uses.");
        return (declarations, null);
    }

    /// <summary>Why a branch that references a brick may not declare parameters: the one sentence every reader of a job gives.</summary>
    public static string BrickReferenceRefusal(string alias) =>
        $"'{alias}' references a brick and declares {JobKeys.Parameters}: the brick declares its own on its node.";

    private static bool ReferencesABrick(YamlMappingNode branch) =>
        new[] { JobKeys.Input, JobKeys.Output }.Any(key => JobYaml.Scalar(branch, key)?.StartsWith(BrickRef.Scheme, StringComparison.Ordinal) == true);

    private static string? Declare(string alias, YamlNode node, List<ParameterDeclaration> declarations)
    {
        if (Texts(node).Any(text => VariableTokens.Of(text).Any()))
            return $"'{alias}' writes a ${{{{…}}}} in its {JobKeys.Parameters}: a declaration is never interpolated.";
        if (node is not YamlMappingNode map || map.Children.Count == 0)
            return $"'{alias}' declares {JobKeys.Parameters}: and no parameter: write name: {{ type, values, default }} under it.";

        foreach (var (key, value) in map.Children)
        {
            var name = (key as YamlScalarNode)?.Value ?? "";
            if (!VariableTokens.IsName(name))
                return $"'{alias}' declares a parameter named '{name}': a name is letters, digits and underscores, not starting with a digit.";
            if (value is not YamlMappingNode spec)
                return $"'{alias}' declares '{name}' without its properties: write {name}: {{ type, values, default }}.";

            var unknown = spec.Children.Keys.Select(k => (k as YamlScalarNode)?.Value ?? "")
                .Where(k => k is not (TypeKey or ValuesKey or DefaultKey or CursorKey)).ToList();
            if (unknown.Count > 0)
                return $"'{alias}' declares '{name}' with {string.Join(", ", unknown)}: a declaration says {TypeKey}, {ValuesKey}, {DefaultKey} and {CursorKey}, nothing else.";

            if (Scalar(spec, TypeKey) is not { } type)
                return $"'{alias}' declares '{name}' without a {TypeKey}: write one of {string.Join(", ", Types)}.";
            if (!Types.Contains(type, StringComparer.Ordinal))
                return $"'{alias}' declares '{name}' of the type '{type}', which is none of {string.Join(", ", Types)}.";

            var values = new List<string>();
            var listed = spec.Children.TryGetValue(new YamlScalarNode(ValuesKey), out var valuesNode);
            if (listed && type != Enum)
                return $"'{alias}' lists {ValuesKey} for '{name}', of the type {type}: only an {Enum} lists its values.";
            if (type == Enum)
            {
                if (valuesNode is not YamlSequenceNode { Children.Count: > 0 } list)
                    return $"'{alias}' declares the {Enum} '{name}' without its {ValuesKey}: write {ValuesKey}: [A, B].";
                foreach (var item in list.Children)
                {
                    if (item is not YamlScalarNode { Value: { } listedValue } || !EnumValuePattern().IsMatch(listedValue))
                        return $"'{alias}' lists a value of the {Enum} '{name}' that is not 1 to {MaxLength} letters, digits, '_', '.' or '-'.";
                    values.Add(listedValue);
                }
            }

            string? fallback = null;
            if (spec.Children.TryGetValue(new YamlScalarNode(DefaultKey), out var defaultNode))
            {
                if (defaultNode is not YamlScalarNode { Value: { } given })
                    return $"'{alias}' declares a {DefaultKey} of '{name}' that is not one value.";
                fallback = given;
            }
            string? cursor = null;
            if (spec.Children.TryGetValue(new YamlScalarNode(CursorKey), out var cursorNode))
            {
                if (cursorNode is not YamlScalarNode { Value: CursorPerValue or CursorShared } marker)
                    return $"'{alias}' declares a {CursorKey} of '{name}' that is neither {CursorPerValue} nor {CursorShared}.";
                if (marker.Value == CursorPerValue && type != Enum)
                    return $"'{alias}' declares {CursorKey}: {CursorPerValue} for '{name}', of the type {type}: only an {Enum} has values to keep a cursor for.";
                cursor = marker.Value;
            }
            var declaration = new ParameterDeclaration(name, type, values, fallback, cursor);
            if (fallback is not null && Refusal(declaration, fallback) is { } wrong)
                return $"'{alias}' declares a {DefaultKey} that its type refuses: {wrong}";
            declarations.Add(declaration);
        }
        return null;
    }

    private static string Describe(ParameterDeclaration declaration) =>
        declaration.Type
        + (declaration.Type == Enum ? $" [{string.Join(", ", declaration.Values)}]" : "")
        + (declaration.Default is null ? ", no default" : $", default {declaration.Default}")
        + (declaration.Cursor is null ? ", no cursor marker" : $", {CursorKey} {declaration.Cursor}");

    private static string Cited(string name) => "${{" + Scheme + name + "}}";

    private static string? Scalar(YamlMappingNode map, string key) =>
        map.Children.TryGetValue(new YamlScalarNode(key), out var node) && node is YamlScalarNode { Value: { } value } ? value : null;

    /// <summary>Every scalar of a node, keys included.</summary>
    private static IEnumerable<string> Texts(YamlNode node)
    {
        switch (node)
        {
            case YamlScalarNode { Value: { } value }:
                yield return value;
                break;
            case YamlSequenceNode sequence:
                foreach (var text in sequence.Children.SelectMany(Texts)) yield return text;
                break;
            case YamlMappingNode map:
                foreach (var (key, value) in map.Children)
                {
                    foreach (var text in Texts(key)) yield return text;
                    foreach (var text in Texts(value)) yield return text;
                }
                break;
        }
    }

    [GeneratedRegex(@"^[0-9]{1,18}\z")]
    private static partial Regex IntegerPattern();

    // The date and instant shapes a cursor's value takes, so a date reads the same wherever dtpipe substitutes one.
    [GeneratedRegex(@"^[0-9]{4}-[0-9]{2}-[0-9]{2}\z")]
    private static partial Regex DatePattern();

    [GeneratedRegex(@"^[0-9]{4}-[0-9]{2}-[0-9]{2}[T ][0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,7})?(Z|[+-][0-9]{2}:[0-9]{2})?\z")]
    private static partial Regex InstantPattern();

    [GeneratedRegex(@"^[A-Za-z0-9_.-]{1,64}\z")]
    private static partial Regex EnumValuePattern();
}
