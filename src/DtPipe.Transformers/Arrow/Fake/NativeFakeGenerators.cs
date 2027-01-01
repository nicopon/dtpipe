using static DtPipe.Transformers.Arrow.Fake.TextSources;

namespace DtPipe.Transformers.Arrow.Fake;

/// <summary>
/// The generators written against Arrow's own buffers, by the path of a faker. A path with none, or whose locale has no list
/// to draw from, is null: Bogus makes that column (<see cref="BogusFallbackGenerator"/>).
/// </summary>
internal static partial class NativeFakeGenerators
{
    public static IFakeColumnGenerator? TryCreate(string path, LocaleLexicon lexicon)
    {
        Utf8StringList List(string category, string key) => lexicon.List(category, key);
        TextSource WordOf(string category, string key) => Word(List(category, key));

        path = path.ToLowerInvariant();
        IFakeColumnGenerator? typed = path switch
        {
            "address.latitude" => new CoordinateGenerator(limit: 90),
            "address.longitude" => new CoordinateGenerator(limit: 180),
            "commerce.price" => new AmountGenerator(fromCents: 100, madeAsText: true),
            "date.past" => new DateGenerator(days: -365),
            "date.future" => new DateGenerator(days: 365),
            "date.recent" => new DateGenerator(days: -1),
            "date.soon" => new DateGenerator(days: 1),
            "finance.amount" => new AmountGenerator(fromCents: 1, madeAsText: false),
            "random.bool" => new BooleanGenerator(),
            "random.guid" or "random.uuid" => new UuidGenerator(),
            "random.number" => new NumberGenerator(),
            _ => null,
        };
        if (typed is not null) return typed;

        TextSource? text = path switch
        {
            "name.firstname" => Word(lexicon.FirstNames),
            "name.lastname" => Word(lexicon.LastNames),
            "name.fullname" => Joined(' ', lexicon.FirstNames, lexicon.LastNames),
            "name.prefix" => lexicon.NamePrefixes is { } prefixes ? Word(prefixes) : null,
            "name.suffix" => WordOf("name", "suffix"),
            "name.jobtitle" => Joined(' ', List("name", "title.descriptor"), List("name", "title.level"), List("name", "title.job")),
            "name.jobdescriptor" => WordOf("name", "title.descriptor"),
            "name.jobarea" => WordOf("name", "title.level"),
            "name.jobtype" => WordOf("name", "title.job"),

            "address.city" => lexicon.City,
            "address.streetname" => lexicon.StreetName,
            "address.streetaddress" => lexicon.StreetAddress,
            "address.zipcode" => Pattern(List("address", "postcode")),
            "address.country" => WordOf("address", "country"),
            "address.countrycode" => WordOf("address", "country_code"),
            "address.state" => WordOf("address", "state"),
            "address.stateabbr" => WordOf("address", "state_abbr"),
            "address.buildingnumber" => Pattern(List("address", "building_number")),
            "address.fulladdress" => lexicon is { StreetAddress: { } street, City: { } city }
                ? Sequence(street, Literal(", "u8), city, Literal(", "u8), WordOf("address", "state"), Literal(" "u8), Pattern(List("address", "postcode")))
                : null,

            "internet.email" => Email(lexicon.FirstNamesAscii, lexicon.LastNamesAscii, List("internet", "free_email")),
            "internet.exampleemail" => Email(lexicon.FirstNamesAscii, lexicon.LastNamesAscii, List("internet", "example_email")),
            "internet.username" => UserName(lexicon.FirstNamesAscii, lexicon.LastNamesAscii),
            "internet.domainname" => Joined('.', lexicon.DomainWordsAscii, List("internet", "domain_suffix")),
            "internet.url" => Url(lexicon.DomainWordsAscii, List("internet", "domain_suffix")),
            "internet.ip" => Ipv4,
            "internet.ipv6" => Ipv6,
            "internet.mac" => Mac,
            "internet.password" => Characters(10, "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ_-"u8),
            "internet.useragent" => UserAgent,

            "phone.phonenumber" => Pattern(List("phone_number", "formats")),

            "company.companyname" => Joined(' ', lexicon.LastNames, List("company", "suffix")),
            "company.catchphrase" => Joined(' ', List("company", "adjective"), List("company", "descriptor"), List("company", "noun")),
            "company.bs" => Joined(' ', List("company", "bs_verb"), List("company", "bs_adjective"), List("company", "bs_noun")),
            "company.companysuffix" => WordOf("company", "suffix"),

            "commerce.productname" => Joined(' ', List("commerce", "product_name.adjective"), List("commerce", "product_name.material"), List("commerce", "product_name.product")),
            "commerce.department" => WordOf("commerce", "department"),
            "commerce.product" => WordOf("commerce", "product_name.product"),
            "commerce.color" => WordOf("commerce", "color"),
            "commerce.ean8" => Ean(8),
            "commerce.ean13" => Ean(13),

            "finance.account" => Characters(8, "0123456789"u8),
            "finance.accountname" => Sequence(WordOf("finance", "account_type"), Literal(" Account"u8)),
            "finance.iban" => Iban,
            "finance.bic" => Sequence(Characters(4, "ABCDEFGHIJKLMNOPQRSTUVWXYZ"u8), WordOf("address", "country_code"), Characters(2, "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"u8)),
            "finance.bitcoinaddress" => Sequence(Literal("1"u8), Characters(33, "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"u8)),
            "finance.ethereumaddress" => Sequence(Literal("0x"u8), Hex(40)),
            "finance.creditcardnumber" => CreditCardNumber,
            "finance.creditcardcvv" => Characters(3, "0123456789"u8),

            "lorem.word" or "random.word" => Word(lexicon.LoremWords),
            "lorem.words" or "random.words" => Joined(' ', lexicon.LoremWords, lexicon.LoremWords, lexicon.LoremWords),
            "lorem.slug" => Joined('-', lexicon.LoremWords, lexicon.LoremWords, lexicon.LoremWords),
            "lorem.sentence" => Sentences(lexicon.LoremWords, 1),
            "lorem.sentences" => Sentences(lexicon.LoremWords, 3),
            "lorem.paragraph" or "lorem.text" => Paragraphs(lexicon.LoremWords, 1),
            "lorem.paragraphs" => Paragraphs(lexicon.LoremWords, 3),

            "date.month" => WordOf("date", "month.wide"),
            "date.weekday" => WordOf("date", "weekday.wide"),

            "random.hash" => Hex(40),
            "random.alphanumeric" => Characters(10, "0123456789abcdefghijklmnopqrstuvwxyz"u8),

            "vehicle.vin" => Characters(17, "0123456789ABCDEFGHJKLMNPRSTUVWXYZ"u8),
            "vehicle.manufacturer" => WordOf("vehicle", "manufacturer"),
            "vehicle.model" => WordOf("vehicle", "model"),
            "vehicle.type" => WordOf("vehicle", "type"),
            "vehicle.fuel" => WordOf("vehicle", "fuel"),

            "hacker.abbreviation" => WordOf("hacker", "abbreviation"),
            "hacker.adjective" => WordOf("hacker", "adjective"),
            "hacker.noun" => WordOf("hacker", "noun"),
            "hacker.verb" => WordOf("hacker", "verb"),

            "system.directorypath" => WordOf("system", "directoryPaths"),
            "system.semver" => Semver,

            "database.column" => WordOf("database", "column"),
            "database.type" => WordOf("database", "type"),
            "database.collation" => WordOf("database", "collation"),
            "database.engine" => WordOf("database", "engine"),

            _ => null,
        };
        return text is null ? null : new TextGenerator(text);
    }
}
