namespace DtPipe.Adapters.Common;

/// <summary>An object-storage location, <c>scheme://authority/key</c>, in its three parts as typed.</summary>
internal readonly record struct ObjectAddress(string Scheme, string Authority, string Key)
{
    /// <summary>
    /// The parts of <paramref name="location"/>, or null when its scheme is none of <paramref name="schemes"/> or one of them is
    /// missing: a bucket on its own is not a location, there are no bytes to read or write.
    /// </summary>
    public static ObjectAddress? Of(string location, IReadOnlySet<string> schemes)
    {
        if (string.IsNullOrWhiteSpace(location)) return null;

        var schemeEnd = location.IndexOf("://", StringComparison.Ordinal);
        if (schemeEnd <= 0 || !schemes.Contains(location[..schemeEnd])) return null;

        var rest = location[(schemeEnd + 3)..];
        var slash = rest.IndexOf('/');
        return slash <= 0 || slash == rest.Length - 1
            ? null
            : new ObjectAddress(location[..schemeEnd], rest[..slash], rest[(slash + 1)..]);
    }
}
