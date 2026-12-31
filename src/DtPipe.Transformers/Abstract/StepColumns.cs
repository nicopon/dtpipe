using DtPipe.Core.Helpers;
using DtPipe.Core.Models;

namespace DtPipe.Transformers.Abstract;

/// <summary>
/// The columns of a step by the name an option or a script gives. A name stands for the column spelled so, else for the one that
/// differs from it by case alone; one that several columns bear is refused, since a step that took the last of them read or
/// wrote a column the author may not have meant, and lost the other in code 0.
/// </summary>
internal sealed class StepColumns
{
    private readonly ColumnsByName<int> _ranks = new();
    private readonly List<string> _names = [];

    public StepColumns(IReadOnlyList<PipeColumnInfo> input)
    {
        foreach (var column in input) Add(column.Name);
    }

    /// <summary>Adds a column the step creates, and gives its rank.</summary>
    public int Add(string name)
    {
        _ranks.Add(name, _names.Count);
        _names.Add(name);
        return _names.Count - 1;
    }

    public string NameOf(int rank) => _names[rank];

    public bool Holds(string name) => _ranks.Named(name).Count > 0;

    /// <summary>
    /// The rank of the one column <paramref name="flag"/> reads or writes as <paramref name="name"/>; false when there is none.
    /// A step that acts on every column of a name does not ask.
    /// </summary>
    /// <exception cref="InvalidOperationException">Several columns go by this name.</exception>
    public bool TryFind(string flag, string name, out int rank)
    {
        if (_ranks.TryGetValue(name, out rank)) return true;
        if (_ranks.Named(name) is not { Count: > 1 } several) return false;
        throw new InvalidOperationException(Ambiguous($"{flag} names '{name}'", [.. several.Select(NameOf)]));
    }

    /// <summary>The sentence that refuses <paramref name="what"/>, given the names of the columns it may stand for.</summary>
    public static string Ambiguous(string what, IReadOnlyList<string> names)
        => names.Distinct(StringComparer.Ordinal).Count() == 1
            ? $"{what}, and {names.Count} columns of its input have that name: nothing tells them apart. Give each one a name of its own at the source (AS in a query)."
            : $"{what}, which differs by case alone from several columns of its input ({string.Join(", ", names.Select(n => $"'{n}'"))}). Spell it as one of them.";
}
