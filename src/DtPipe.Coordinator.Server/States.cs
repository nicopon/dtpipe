using System.Text.Json;
using System.Text.Json.Serialization;

namespace DtPipe.Coordinator.Server;

/// <summary>Where a deployment stands. Its word is the lowercase name (<see cref="StateWords.Word(DeploymentState)"/>).</summary>
public enum DeploymentState { Deploying, Ready, Failed }

/// <summary>Where a run stands. Its word is the lowercase name, written by the converter on the property that carries it.</summary>
public enum RunState { Queued, Running, Succeeded, Failed, Cancelled, Refused, Error }

/// <summary>
/// Writes an enum as its camel-case name, one lowercase word for the states above, and refuses a number. It sits on the
/// property that carries a state: the converter the server adds to every enum writes a name as it is declared, and wins over
/// one placed on the type.
/// </summary>
public sealed class WireEnumConverter<T>() : JsonStringEnumConverter<T>(JsonNamingPolicy.CamelCase, allowIntegerValues: false)
    where T : struct, Enum;

/// <summary>The word of a state where no property carries it: an event built on the fly, a message, a request. The same policy as <see cref="WireEnumConverter{T}"/>.</summary>
public static class StateWords
{
    public static string Word(this DeploymentState state) => JsonNamingPolicy.CamelCase.ConvertName(state.ToString());

    public static string Word(this RunState state) => JsonNamingPolicy.CamelCase.ConvertName(state.ToString());

    /// <summary>The state a request names by its word, null when it names none; a word that is no state is refused with the words that are.</summary>
    internal static (RunState? State, string? Refusal) RunStateOf(string? word)
    {
        if (string.IsNullOrEmpty(word)) return default;
        // A table of the words, not Enum.TryParse, which takes "1" for a value.
        var words = Enum.GetValues<RunState>().ToDictionary(Word, state => state, StringComparer.OrdinalIgnoreCase);
        return words.TryGetValue(word, out var state) ? (state, null) : (null, $"'{word}' is no run state: {string.Join(", ", words.Keys)}.");
    }
}
