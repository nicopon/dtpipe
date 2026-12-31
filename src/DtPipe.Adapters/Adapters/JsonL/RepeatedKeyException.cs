using System.Runtime.InteropServices;
using System.Text.Json;

namespace DtPipe.Adapters.JsonL;

/// <summary>
/// A key one object of a record writes twice, each time with a value: what is read from the object holds one value a key, so the
/// other would be lost. It is raised where the objects are read, since nothing tells afterwards that there were two, and
/// climbs to the record, which <see cref="JsonLStreamReader"/> names.
/// </summary>
internal sealed class RepeatedKeyException(string path) : Exception($"Key '{path}' is written twice.")
{
    /// <summary>The key, by its path from the object the exception has climbed to; an item of a list is <c>[]</c>.</summary>
    public string Path { get; } = path;

    /// <summary>The same fault one object further out, whose <paramref name="member"/> holds the object it comes from.</summary>
    public RepeatedKeyException Under(JsonProperty member)
        => new($"{member.Name}{(member.Value.ValueKind == JsonValueKind.Array ? "[]" : "")}.{Path}");

    /// <summary>
    /// Gives <paramref name="key"/> its value in <paramref name="read"/>. Null and absent are one thing in a column, so a null
    /// takes the place of no value and a value takes the place of a null.
    /// </summary>
    public static void Set(Dictionary<string, object?> read, string key, object? value)
    {
        ref var held = ref CollectionsMarshal.GetValueRefOrAddDefault(read, key, out _);
        if (value is null) return;
        if (held is not null) throw new RepeatedKeyException(key);
        held = value;
    }
}
