using Apache.Arrow;
using Apache.Arrow.Types;
using DtPipe.Transformers.Services;

namespace DtPipe.Transformers.Arrow.Fake;

/// <summary>Writes one text, whatever it draws taken from <paramref name="random"/>: a row's seed fixes its text.</summary>
internal delegate void TextSource(ref SplitMix64 random, Utf8ColumnWriter text);

/// <summary>A column of texts: a string column holds them, and any other what <see cref="ProducedValue"/> reads from them.</summary>
internal sealed class TextGenerator(TextSource source) : IFakeColumnGenerator
{
    public IArrowArray GenerateColumn(Field targetField, FakeRows rows)
    {
        if (targetField.DataType is StringType) return rows.Texts(source);

        using var texts = rows.Texts(source);
        var column = ProducedColumn.For(targetField);
        for (int i = 0; i < texts.Length; i++)
            column.Append(texts.GetString(i));
        return column.Build();
    }
}

/// <summary>The texts a fake column holds, and the parts they are made of.</summary>
internal static class TextSources
{
    private static readonly byte[] HexDigits = "0123456789abcdef"u8.ToArray();

    public static TextSource Word(Utf8StringList words) => (ref random, text) => text.Add(words.Pick(ref random));

    /// <summary>One word of each list, apart by <paramref name="separator"/>.</summary>
    public static TextSource Joined(char separator, params Utf8StringList[] lists) => (ref random, text) =>
    {
        for (int i = 0; i < lists.Length; i++)
        {
            if (i > 0) text.Add(separator);
            text.Add(lists[i].Pick(ref random));
        }
    };

    /// <summary>One of the patterns, where a <c>#</c> is a digit, a <c>!</c> a digit from 2 and a <c>?</c> a capital letter.</summary>
    public static TextSource Pattern(Utf8StringList patterns) => (ref random, text) =>
    {
        var pattern = patterns.Pick(ref random);
        var cells = text.Take(pattern.Length);
        for (int i = 0; i < pattern.Length; i++)
        {
            cells[i] = pattern[i] switch
            {
                (byte)'#' => (byte)('0' + random.NextInt(10)),
                (byte)'!' => (byte)('2' + random.NextInt(8)),
                (byte)'?' => (byte)('A' + random.NextInt(26)),
                var character => character,
            };
        }
    };

    public static TextSource Characters(int count, ReadOnlySpan<byte> alphabet)
    {
        var characters = alphabet.ToArray();
        return (ref random, text) =>
        {
            foreach (ref var cell in text.Take(count))
                cell = characters[random.NextInt(characters.Length)];
        };
    }

    public static TextSource Hex(int count) => (ref random, text) =>
    {
        var cells = text.Take(count);
        ulong bits = 0;
        for (int i = 0; i < cells.Length; i++, bits >>= 4)
        {
            if (i % 16 == 0) bits = random.NextUInt64();
            cells[i] = HexDigits[(int)(bits & 0xF)];
        }
    };

    public static TextSource Literal(ReadOnlySpan<byte> utf8)
    {
        var bytes = utf8.ToArray();
        return (ref random, text) => text.Add(bytes);
    }

    /// <summary>Every part, in order.</summary>
    public static TextSource Sequence(params TextSource[] parts) => (ref random, text) =>
    {
        foreach (var part in parts) part(ref random, text);
    };

    /// <summary>One of the alternatives.</summary>
    public static TextSource OneOf(TextSource[] alternatives) => (ref random, text) =>
        alternatives[random.NextInt(alternatives.Length)](ref random, text);

    public static TextSource Sentences(Utf8StringList words, int count) => (ref random, text) => AddSentences(ref random, text, words, count);

    public static TextSource Paragraphs(Utf8StringList words, int count) => (ref random, text) =>
    {
        for (int i = 0; i < count; i++)
        {
            if (i > 0) text.Add("\n\n"u8);
            AddSentences(ref random, text, words, random.NextInt(3, 6));
        }
    };

    private static void AddSentences(ref SplitMix64 random, Utf8ColumnWriter text, Utf8StringList words, int count)
    {
        for (int i = 0; i < count; i++)
        {
            if (i > 0) text.Add(' ');
            int last = random.NextInt(3, 11) - 1;
            for (int w = 0; w <= last; w++)
            {
                var word = words.Pick(ref random);
                var cells = text.Take(word.Length + 1);
                word.CopyTo(cells);
                cells[^1] = (byte)(w < last ? ' ' : '.');
                if (w == 0 && cells[0] is >= (byte)'a' and <= (byte)'z') cells[0] -= 'a' - 'A';
            }
        }
    }

    public static TextSource Email(Utf8StringList firstNames, Utf8StringList lastNames, Utf8StringList domains) => (ref random, text) =>
    {
        var first = firstNames.Pick(ref random);
        var last = lastNames.Pick(ref random);
        var domain = domains.Pick(ref random);
        AddLogin(ref random, text, first, last, random.NextInt(4));
        text.Add('@');
        text.Add(domain);
    };

    public static TextSource UserName(Utf8StringList firstNames, Utf8StringList lastNames) => (ref random, text) =>
    {
        var first = firstNames.Pick(ref random);
        var last = lastNames.Pick(ref random);
        AddLogin(ref random, text, first, last, random.NextInt(3));
    };

    // ada.lovelace, ada_lovelace, ada42 or ada.lovelace42.
    private static void AddLogin(ref SplitMix64 random, Utf8ColumnWriter text, ReadOnlySpan<byte> first, ReadOnlySpan<byte> last, int style)
    {
        text.Add(first);
        if (style != 2)
        {
            text.Add(style == 1 ? '_' : '.');
            text.Add(last);
        }
        if (style >= 2) Utf8ColumnWriter.WriteTwoDigits(text.Take(2), random.NextInt(100));
    }

    public static TextSource Url(Utf8StringList words, Utf8StringList suffixes) => (ref random, text) =>
    {
        var word = words.Pick(ref random);
        var suffix = suffixes.Pick(ref random);
        text.Add((random.NextUInt64() & 1) == 0 ? "https://"u8 : "http://"u8);
        text.Add(word);
        text.Add('.');
        text.Add(suffix);
    };

    public static void Ipv4(ref SplitMix64 random, Utf8ColumnWriter text)
    {
        ulong bits = random.NextUInt64();
        for (int i = 0; i < 4; i++, bits >>= 8)
        {
            if (i > 0) text.Add('.');
            text.AddNumber((byte)bits);
        }
    }

    public static void Ipv6(ref SplitMix64 random, Utf8ColumnWriter text)
    {
        for (int i = 0; i < 2; i++)
        {
            if (i > 0) text.Add(':');
            AddHexGroups(text, random.NextUInt64(), groups: 4, bytesEach: 2);
        }
    }

    public static void Mac(ref SplitMix64 random, Utf8ColumnWriter text) => AddHexGroups(text, random.NextUInt64(), groups: 6, bytesEach: 1);

    // Groups of bytes apart by a colon, from the lowest of the bits up.
    private static void AddHexGroups(Utf8ColumnWriter text, ulong bits, int groups, int bytesEach)
    {
        for (int i = 0; i < groups; i++, bits >>= 8 * bytesEach)
        {
            if (i > 0) text.Add(':');
            for (int digit = 2 * bytesEach - 1; digit >= 0; digit--)
                text.Add((char)HexDigits[(int)(bits >> (4 * digit)) & 0xF]);
        }
    }

    public static void UserAgent(ref SplitMix64 random, Utf8ColumnWriter text)
    {
        switch (random.NextInt(4))
        {
            case 0:
                text.Add("Mozilla/5.0 (Windows NT 10.0; Win64; x64)"u8);
                AddChrome(ref random, text);
                break;
            case 1:
                int version = random.NextInt(110, 135);
                text.Add("Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:"u8);
                text.AddNumber(version);
                text.Add(".0) Gecko/20100101 Firefox/"u8);
                text.AddNumber(version);
                text.Add(".0"u8);
                break;
            case 2:
                text.Add("Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/"u8);
                text.AddNumber(random.NextInt(15, 19));
                text.Add('.');
                text.AddNumber(random.NextInt(7));
                text.Add(" Safari/605.1.15"u8);
                break;
            default:
                text.Add("Mozilla/5.0 (X11; Linux x86_64)"u8);
                AddChrome(ref random, text);
                break;
        }
    }

    private static void AddChrome(ref SplitMix64 random, Utf8ColumnWriter text)
    {
        text.Add(" AppleWebKit/537.36 (KHTML, like Gecko) Chrome/"u8);
        text.AddNumber(random.NextInt(110, 135));
        text.Add(".0."u8);
        text.AddNumber(random.NextInt(4000, 7000));
        text.Add('.');
        text.AddNumber(random.NextInt(10, 200));
        text.Add(" Safari/537.36"u8);
    }

    public static void Semver(ref SplitMix64 random, Utf8ColumnWriter text)
    {
        for (int i = 0; i < 3; i++)
        {
            if (i > 0) text.Add('.');
            text.AddNumber(random.NextInt(10));
        }
    }

    /// <summary>An EAN barcode: its check is a modulo 10 of the digits, weighted 3 and 1 in turn from the last of them.</summary>
    public static TextSource Ean(int length) => (ref random, text) =>
    {
        var digits = text.Take(length);
        int sum = 0;
        for (int i = 0; i < length - 1; i++)
        {
            int digit = random.NextInt(10);
            digits[i] = (byte)('0' + digit);
            sum += (length - i) % 2 == 0 ? 3 * digit : digit;
        }
        digits[^1] = (byte)('0' + (10 - sum % 10) % 10);
    };

    /// <summary>A Visa or a Mastercard number: its check is the Luhn one.</summary>
    public static void CreditCardNumber(ref SplitMix64 random, Utf8ColumnWriter text)
    {
        var digits = text.Take(16);
        bool visa = (random.NextUInt64() & 1) == 0;
        digits[0] = visa ? (byte)'4' : (byte)'5';
        if (!visa) digits[1] = (byte)('1' + random.NextInt(5));
        for (int i = visa ? 1 : 2; i < 15; i++)
            digits[i] = (byte)('0' + random.NextInt(10));

        int sum = 0;
        for (int i = 0; i < 15; i++)
        {
            int digit = digits[i] - '0';
            if (i % 2 == 0) digit = digit < 5 ? 2 * digit : 2 * digit - 9;
            sum += digit;
        }
        digits[15] = (byte)('0' + (10 - sum % 10) % 10);
    }

    // A country, and how many digits its account numbers have.
    private static readonly (char First, char Second, int Digits)[] IbanCountries =
    [
        ('F', 'R', 23), ('D', 'E', 18), ('G', 'B', 18), ('E', 'S', 20), ('I', 'T', 23), ('N', 'L', 14),
        ('B', 'E', 12), ('C', 'H', 17), ('P', 'T', 21), ('A', 'T', 16), ('I', 'E', 18), ('L', 'U', 16),
        ('P', 'L', 24), ('S', 'E', 20), ('D', 'K', 14), ('N', 'O', 11), ('F', 'I', 14), ('C', 'Z', 20),
    ];

    /// <summary>An IBAN of digits alone: its check is that of ISO 13616, modulo 97 of the account, the country (A is 10) and 00.</summary>
    public static void Iban(ref SplitMix64 random, Utf8ColumnWriter text)
    {
        var (first, second, digits) = IbanCountries[random.NextInt(IbanCountries.Length)];
        var iban = text.Take(4 + digits);
        iban[0] = (byte)first;
        iban[1] = (byte)second;

        int rest = 0;
        foreach (ref var cell in iban[4..])
        {
            int digit = random.NextInt(10);
            cell = (byte)('0' + digit);
            rest = (rest * 10 + digit) % 97;
        }
        rest = (rest * 100 + first - 'A' + 10) % 97;
        rest = (rest * 100 + second - 'A' + 10) % 97;
        Utf8ColumnWriter.WriteTwoDigits(iban[2..], 98 - rest * 100 % 97);
    }
}
