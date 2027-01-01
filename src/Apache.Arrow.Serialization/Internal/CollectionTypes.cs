namespace Apache.Arrow.Serialization.Internal;

/// <summary>What a collection's CLR type says of its contents, read once for the serializer and the deserializer.</summary>
internal static class CollectionTypes
{
    /// <summary>The type of a collection's elements: an array's, else the one its <see cref="IEnumerable{T}"/> names; null when it names none.</summary>
    public static Type? ElementOf(Type type)
        => type.IsArray ? type.GetElementType() : ArgumentsOf(type, typeof(IEnumerable<>))?[0];

    /// <summary>The key and the value types of a dictionary; null for a type that is none.</summary>
    public static Type[]? EntryOf(Type type) => ArgumentsOf(type, typeof(IDictionary<,>));

    // The type may be the interface itself, which its own interfaces do not list.
    private static Type[]? ArgumentsOf(Type type, Type definition)
        => type.GetInterfaces().Prepend(type).FirstOrDefault(i => i.IsGenericType && i.GetGenericTypeDefinition() == definition)?.GetGenericArguments();
}
