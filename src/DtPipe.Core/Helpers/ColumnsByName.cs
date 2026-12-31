using System.Diagnostics.CodeAnalysis;

namespace DtPipe.Core.Helpers;

/// <summary>What a refusal says of a name that <see cref="ColumnsByName{T}"/> finds several columns under.</summary>
public static class ColumnsByName
{
    /// <summary>The sentence that refuses <paramref name="what"/>, given the names of the columns it may stand for.</summary>
    public static string Ambiguous(string what, IReadOnlyList<string> names)
        => names.Distinct(StringComparer.Ordinal).Count() == 1
            ? $"{what}, and {names.Count} columns have that name: nothing tells them apart. Give each one a name of its own at the source (AS in a query)."
            : $"{what}, which differs by case alone from several columns ({string.Join(", ", names.Select(n => $"'{n}'"))}). Spell it as one of them.";
}

/// <summary>
/// Columns by the name a record, a script or an option gives: those spelled so, else those that differ from it by case alone.
/// The spelling comes first, so two columns that differ by case stay apart; more than one column under a name is for the
/// caller to refuse.
/// </summary>
/// <typeparam name="T">What the caller holds of a column.</typeparam>
public sealed class ColumnsByName<T>
{
    private readonly Dictionary<string, List<T>> _spelled = new(StringComparer.Ordinal);
    private readonly Dictionary<string, List<T>> _anyCase = new(StringComparer.OrdinalIgnoreCase);

    public void Add(string name, T column)
    {
        Append(_spelled, name, column);
        Append(_anyCase, name, column);
    }

    /// <summary>Adds the column unless one is there under this very spelling.</summary>
    public bool TryAdd(string name, T column)
    {
        if (_spelled.ContainsKey(name)) return false;
        Add(name, column);
        return true;
    }

    /// <summary>The columns <paramref name="name"/> stands for: none, one, or several when it does not tell them apart.</summary>
    public IReadOnlyList<T> Named(string name)
        => _spelled.TryGetValue(name, out var columns) || _anyCase.TryGetValue(name, out columns) ? columns : [];

    /// <summary>The one column <paramref name="name"/> stands for; false when there is none or several.</summary>
    public bool TryGetValue(string name, [MaybeNullWhen(false)] out T column)
    {
        if ((_spelled.TryGetValue(name, out var columns) || _anyCase.TryGetValue(name, out columns)) && columns.Count == 1)
        {
            column = columns[0];
            return true;
        }
        column = default;
        return false;
    }

    private static void Append(Dictionary<string, List<T>> index, string name, T column)
    {
        if (index.TryGetValue(name, out var columns)) columns.Add(column);
        else index[name] = [column];
    }
}
