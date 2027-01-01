using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Text;
using Bogus;
using Bogus.Bson;

namespace DtPipe.Transformers.Arrow.Fake;

/// <summary>A list of words held as one buffer of UTF-8, with no string kept.</summary>
internal sealed class Utf8StringList
{
    private readonly byte[] _bytes;
    private readonly int[] _ends;

    public Utf8StringList(IReadOnlyCollection<string> words)
    {
        _bytes = Encoding.UTF8.GetBytes(string.Concat(words));
        _ends = new int[words.Count + 1];
        int word = 0;
        foreach (var text in words)
        {
            _ends[word + 1] = _ends[word] + Encoding.UTF8.GetByteCount(text);
            word++;
        }
    }

    /// <summary>One of the words, or an empty one when the list has none.</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public ReadOnlySpan<byte> Pick(ref SplitMix64 random)
    {
        if (_ends.Length == 1) return default;
        int word = random.NextInt(_ends.Length - 1);
        int start = _ends[word];
        return _bytes.AsSpan(start, _ends[word + 1] - start);
    }
}

/// <summary>
/// The words of a locale and the sources of its addresses, read from <see cref="Database"/>. A list the locale lacks is the
/// English one.
/// </summary>
internal sealed class LocaleLexicon
{
    private const string English = "en";

    private static readonly string[] Locales = [.. Database.GetAllLocales().Order(StringComparer.Ordinal)];
    private static readonly ConcurrentDictionary<string, Lazy<LocaleLexicon>> Loaded = new();

    private readonly string _locale;

    public Utf8StringList FirstNames { get; }
    public Utf8StringList LastNames { get; }
    public Utf8StringList LoremWords { get; }

    /// <summary>Null when the locale's own list is empty or is made of templates.</summary>
    public Utf8StringList? NamePrefixes { get; }

    // What an address or a domain can spell of the names and the words.
    public Utf8StringList FirstNamesAscii { get; }
    public Utf8StringList LastNamesAscii { get; }
    public Utf8StringList DomainWordsAscii { get; }

    // Null when a template of the locale names what no list holds.
    public TextSource? City { get; }
    public TextSource? StreetName { get; }
    public TextSource? StreetAddress { get; }

    /// <summary>The lexicon of a locale, loaded once in the process. A name Bogus holds no data under is refused.</summary>
    public static LocaleLexicon Of(string locale)
        => Locales.Contains(locale)
            ? Loaded.GetOrAdd(locale, static name => new Lazy<LocaleLexicon>(() => new LocaleLexicon(name))).Value
            : throw new InvalidOperationException($"Unknown locale '{locale}' for --fake-locale. Use one of: {string.Join(", ", Locales)}.");

    private LocaleLexicon(string locale)
    {
        _locale = locale;
        // Bogus loads a locale when it is first read: done here, before columns read it in parallel.
        Database.GetLocale(English);
        var names = Database.GetLocale(locale)["name"] as BObject;

        var firstNames = FirstNamesOf(names);
        var lastNames = Words("name", "last_name");
        var loremWords = Words("lorem", "words");
        FirstNames = new Utf8StringList(firstNames);
        LastNames = new Utf8StringList(lastNames);
        LoremWords = new Utf8StringList(loremWords);
        NamePrefixes = PlainWords("name", "prefix");

        FirstNamesAscii = Ascii(firstNames.Select(LoginPart), english => english.FirstNamesAscii);
        LastNamesAscii = Ascii(lastNames.Select(LoginPart), english => english.LastNamesAscii);
        DomainWordsAscii = Ascii(loremWords.Select(DomainPart), english => english.DomainWordsAscii);

        var tokens = new Dictionary<string, TextSource?>(StringComparer.OrdinalIgnoreCase) { ["name.first_name"] = TextSources.Word(FirstNames) };
        City = Template("address", "city", tokens);
        StreetName = Template("address", "street_name", tokens);
        StreetAddress = Template("address", "street_address", tokens);
    }

    /// <summary>A list of Bogus by its category and its key.</summary>
    public Utf8StringList List(string category, string key) => new(Words(category, key));

    private List<string> Words(string category, string key)
        => Strings(Database.Get(category, key, _locale, English)) is { Count: > 0 } words
            ? words
            : Strings(Database.Get(category, key, English, English));

    private static List<string> Strings(BValue? value)
    {
        var strings = new List<string>();
        if (value is BArray list)
        {
            for (int i = 0; i < list.Count; i++)
                if (list[i]?.StringValue is { Length: > 0 } text) strings.Add(text);
        }
        return strings;
    }

    // The words of a list that holds neither nothing nor a template.
    private Utf8StringList? PlainWords(string category, string key)
    {
        var words = Strings(Database.Get(category, key, _locale, English));
        return words.Count == 0 || words.Exists(w => w.Contains("#{", StringComparison.Ordinal) || w.Contains("{{", StringComparison.Ordinal))
            ? null
            : new Utf8StringList(words);
    }

    // A locale such as "fr" has a list a gender and none for both, which Bogus.Database would answer with the English one.
    private List<string> FirstNamesOf(BObject? names)
    {
        List<string> own = names is null ? [] : Strings(names["first_name"]);
        if (own.Count == 0 && names is not null)
            own = [.. Strings(names["male_first_name"]), .. Strings(names["female_first_name"])];
        return own.Count > 0 ? own : Words("name", "first_name");
    }

    // A locale written in another script leaves too few of them: the English ones then.
    private Utf8StringList Ascii(IEnumerable<string> parts, Func<LocaleLexicon, Utf8StringList> ofEnglish)
    {
        var words = parts.Where(p => p.Length > 0).ToList();
        return words.Count >= 5 || _locale == English ? new Utf8StringList(words) : ofEnglish(Of(English));
    }

    private static string LoginPart(string name)
        => string.Join('.', FoldAscii(name.Replace(' ', '.'), "._-").Split('.', StringSplitOptions.RemoveEmptyEntries));

    private static string DomainPart(string word)
        => FoldAscii(word, "-").Trim('-') is { Length: > 1 } part ? part : "";

    /// <summary>The ASCII letters in lower case, a letter with a mark as its base, the digits and <paramref name="kept"/>; nothing else.</summary>
    private static string FoldAscii(string text, string kept)
    {
        var folded = new StringBuilder(text.Length);
        foreach (var c in text.Normalize(NormalizationForm.FormD))
        {
            if (char.IsAsciiLetterOrDigit(c) || kept.Contains(c))
                folded.Append(char.ToLowerInvariant(c));
        }
        return folded.ToString();
    }

    // How deep a template may name another.
    private const int MaxDepth = 3;

    /// <summary>
    /// One of the templates of a key, a <c>#{category.key}</c> in it replaced by what <paramref name="tokens"/> or the lists give for
    /// it; null when one of them cannot be.
    /// </summary>
    private TextSource? Template(string category, string key, Dictionary<string, TextSource?> tokens, int depth = 0)
    {
        if (depth > MaxDepth || Database.Get(category, key, _locale, English) is not BArray { Count: > 0 } templates) return null;

        var alternatives = new TextSource[templates.Count];
        for (int i = 0; i < alternatives.Length; i++)
        {
            if (templates[i]?.StringValue is not { Length: > 0 } template || Parse(template) is not { } parsed) return null;
            alternatives[i] = parsed;
        }
        return TextSources.OneOf(alternatives);

        TextSource? Parse(string template)
        {
            if (template.Contains("{{", StringComparison.Ordinal)) return null;

            var parts = new List<TextSource>();
            int read = 0;
            while (template.IndexOf("#{", read, StringComparison.Ordinal) is var start and >= 0)
            {
                int end = template.IndexOf('}', start);
                if (end < 0) return null;
                if (start > read) parts.Add(Literal(template[read..start]));

                var token = template[(start + 2)..end];
                int dot = token.IndexOf('.');
                var source = dot > 0
                    ? Token(token[..dot].ToLowerInvariant(), token[(dot + 1)..])
                    : Token(category, token);
                if (source is null) return null;
                parts.Add(source);
                read = end + 1;
            }
            if (read < template.Length) parts.Add(Literal(template[read..]));
            return TextSources.Sequence([.. parts]);
        }

        static TextSource Literal(string text) => TextSources.Literal(Encoding.UTF8.GetBytes(text));

        TextSource? Token(string tokenCategory, string tokenKey)
        {
            var name = $"{tokenCategory}.{tokenKey}";
            if (tokens.TryGetValue(name, out var known)) return known;

            return tokens[name] = PlainWords(tokenCategory, tokenKey) is not { } words
                ? Template(tokenCategory, tokenKey, tokens, depth + 1)
                : tokenKey is "building_number" or "postcode" or "formats" ? TextSources.Pattern(words) : TextSources.Word(words);
        }
    }
}
