namespace DtPipe.Adapters.Shared.Cursor;

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Serialization;
using DtPipe.Core.Cursor;

/// <summary>
/// Reads and writes cursor state files (JSON). A file keeps one entry per key: the values of the parameters that key its cursor,
/// empty when none does. The top of the file is the entry written last, with its <c>key</c> when it has one, and <c>entries</c>
/// lists the others; a file whose top has no <c>key</c> and that lists none, the only form a cursor no parameter keys is written
/// in, is the entry of the empty key alone. A node reads the top of the file its child wrote, so a run's entry is always written
/// there. Writing reads the file, replaces the entry of its key and keeps the others: two processes that write one file at once
/// lose one entry, as they lose one value of a file that keeps one.
/// Thread-safe for sequential calls (not concurrent).
/// </summary>
public static class CursorStateStore
{
    /// <summary>
    /// An entry of a state file: the key it is kept under (empty for the entry of the empty key), the cursor, and the values of the
    /// parameters it was kept with that do not key it (null when none).
    /// </summary>
    public sealed record Entry(IReadOnlyDictionary<string, string> Key, CursorValue Cursor, IReadOnlyDictionary<string, string>? Parameters);

    private static readonly IReadOnlyDictionary<string, string> NoKey = new Dictionary<string, string>(StringComparer.Ordinal);

    private class EntryDto
    {
        [JsonPropertyName("key")]
        [JsonPropertyOrder(1)]
        [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        public Dictionary<string, string>? Key { get; set; }

        [JsonPropertyName("cursor")]
        [JsonPropertyOrder(2)]
        public CursorDto? Cursor { get; set; }

        [JsonPropertyName("last_run")]
        [JsonPropertyOrder(3)]
        public LastRunDto? LastRun { get; set; }

        [JsonPropertyName("parameters")]
        [JsonPropertyOrder(4)]
        [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        public Dictionary<string, string>? Parameters { get; set; }
    }

    private sealed class StateFileDto : EntryDto
    {
        [JsonPropertyName("version")]
        [JsonPropertyOrder(0)]
        public int Version { get; set; } = 1;

        [JsonPropertyName("entries")]
        [JsonPropertyOrder(5)]
        [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        public List<EntryDto>? Entries { get; set; }
    }

    private class CursorDto
    {
        [JsonPropertyName("column")]
        public string Column { get; set; } = "";

        [JsonPropertyName("value")]
        public string Value { get; set; } = "";

        [JsonPropertyName("type")]
        public string Type { get; set; } = "";
    }

    private class LastRunDto
    {
        [JsonPropertyName("started_at")]
        public DateTime StartedAt { get; set; }

        [JsonPropertyName("completed_at")]
        public DateTime CompletedAt { get; set; }

        [JsonPropertyName("rows_transferred")]
        public long RowsTransferred { get; set; }

        [JsonPropertyName("status")]
        public string Status { get; set; } = "";
    }

    private static CursorType ParseType(string typeStr)
    {
        return typeStr?.ToLowerInvariant() switch
        {
            "datetime" => CursorType.DateTime,
            "integer" => CursorType.Integer,
            _ => CursorType.String
        };
    }

    private static string FormatType(CursorType type)
    {
        return type switch
        {
            CursorType.DateTime => "datetime",
            CursorType.Integer => "integer",
            _ => "string"
        };
    }

    /// <summary>
    /// The cursor of the entry of <paramref name="key"/> (the empty key when null), or null if the file does not exist, is invalid or
    /// keeps no entry of that key.
    /// </summary>
    public static CursorValue? Read(string statePath, IReadOnlyDictionary<string, string>? key = null) => Find(statePath, key)?.Cursor;

    /// <summary>
    /// The parameter values the entry of <paramref name="key"/> (the empty key when null) was kept with, as its writer gave them; none
    /// for an entry that keeps none, a file that keeps no such entry, does not exist or is invalid, as a run that gives none keeps none.
    /// </summary>
    public static IReadOnlyDictionary<string, string>? ReadParameters(string statePath, IReadOnlyDictionary<string, string>? key = null) =>
        Find(statePath, key)?.Parameters;

    /// <summary>
    /// Every entry of the file, the one written last first; none for a file that does not exist or is invalid. An entry with no
    /// cursor, and an entry whose key one before it holds already, are left out.
    /// </summary>
    public static IReadOnlyList<Entry> Entries(string statePath)
    {
        var entries = new List<Entry>();
        if (Load(statePath) is not { } file) return entries;
        foreach (var dto in Listed(file))
        {
            if (dto.Cursor is null) continue;
            var key = KeyOf(dto);
            if (entries.Any(e => SameKey(e.Key, key))) continue;
            entries.Add(new Entry(key, new CursorValue(dto.Cursor.Column, dto.Cursor.Value, ParseType(dto.Cursor.Type)), dto.Parameters));
        }
        return entries;
    }

    private static Entry? Find(string statePath, IReadOnlyDictionary<string, string>? key) =>
        Entries(statePath).FirstOrDefault(e => SameKey(e.Key, key ?? NoKey));

    /// <summary>The top of the file, then the entries it lists, in the order they were last written.</summary>
    private static IEnumerable<EntryDto> Listed(StateFileDto file) => new EntryDto[] { file }.Concat(file.Entries ?? []);

    private static IReadOnlyDictionary<string, string> KeyOf(EntryDto dto) =>
        dto.Key is { Count: > 0 } key ? new Dictionary<string, string>(key, StringComparer.Ordinal) : NoKey;

    private static bool SameKey(IReadOnlyDictionary<string, string> a, IReadOnlyDictionary<string, string> b) =>
        a.Count == b.Count && a.All(p => b.TryGetValue(p.Key, out var value) && value == p.Value);

    private static StateFileDto? Load(string statePath)
    {
        if (string.IsNullOrEmpty(statePath) || !File.Exists(statePath))
        {
            return null;
        }

        try
        {
            return JsonSerializer.Deserialize<StateFileDto>(File.ReadAllText(statePath));
        }
        catch (Exception)
        {
            return null;
        }
    }

    /// <summary>
    /// Writes the cursor value and run metadata as the entry of <paramref name="key"/> (the empty key when null or empty), with the
    /// parameter values the cursor is kept with that do not key it (<paramref name="parameters"/>; none are written when there are
    /// none). The entry goes to the top of the file; the entries of other keys the file keeps stay as they were, listed under
    /// <c>entries</c>. Creates the file, or replaces one that cannot be read.
    /// </summary>
    public static void Save(
        string statePath, CursorValue cursor, CursorRunMetadata metadata, IReadOnlyDictionary<string, string>? parameters = null,
        IReadOnlyDictionary<string, string>? key = null)
    {
        if (string.IsNullOrEmpty(statePath))
        {
            throw new ArgumentException("State path cannot be null or empty.", nameof(statePath));
        }

        var dir = Path.GetDirectoryName(statePath);
        if (!string.IsNullOrEmpty(dir) && !Directory.Exists(dir))
        {
            Directory.CreateDirectory(dir);
        }

        var written = key is { Count: > 0 } ? key : NoKey;
        var others = Load(statePath) is { } kept
            ? Listed(kept).Where(e => e.Cursor is not null && !SameKey(KeyOf(e), written))
                .Select(e => new EntryDto { Key = e.Key is { Count: > 0 } ? e.Key : null, Cursor = e.Cursor, LastRun = e.LastRun, Parameters = e.Parameters })
                .ToList()
            : [];

        var dto = new StateFileDto
        {
            Version = 1,
            Key = written.Count > 0 ? written.OrderBy(p => p.Key, StringComparer.Ordinal).ToDictionary(p => p.Key, p => p.Value, StringComparer.Ordinal) : null,
            Cursor = new CursorDto
            {
                Column = cursor.Column,
                Value = cursor.Value,
                Type = FormatType(cursor.Type)
            },
            LastRun = new LastRunDto
            {
                StartedAt = metadata.StartedAt,
                CompletedAt = metadata.CompletedAt,
                RowsTransferred = metadata.RowsTransferred,
                Status = metadata.Status
            },
            Parameters = parameters is { Count: > 0 } ? new Dictionary<string, string>(parameters, StringComparer.Ordinal) : null,
            Entries = others.Count > 0 ? others : null
        };

        var options = new JsonSerializerOptions
        {
            WriteIndented = true,
            // The file is read by people: an instant keeps its '+01:00' rather than '+01:00'.
            Encoder = System.Text.Encodings.Web.JavaScriptEncoder.UnsafeRelaxedJsonEscaping
        };

        var json = JsonSerializer.Serialize(dto, options);
        File.WriteAllText(statePath, json);
    }
}
