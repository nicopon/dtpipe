namespace DtPipe.Adapters.Shared.Cursor;

using System;
using System.Collections.Generic;
using System.IO;
using System.Text.Json;
using System.Text.Json.Serialization;
using DtPipe.Core.Cursor;

/// <summary>
/// Reads and writes cursor state files (JSON).
/// Thread-safe for sequential calls (not concurrent).
/// </summary>
public static class CursorStateStore
{
    private class StateFileDto
    {
        [JsonPropertyName("version")]
        public int Version { get; set; } = 1;

        [JsonPropertyName("cursor")]
        public CursorDto? Cursor { get; set; }

        [JsonPropertyName("last_run")]
        public LastRunDto? LastRun { get; set; }

        [JsonPropertyName("parameters")]
        [JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        public Dictionary<string, string>? Parameters { get; set; }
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

    /// <summary>Reads the cursor value from a state file, or null if the file does not exist or is invalid.</summary>
    public static CursorValue? Read(string statePath)
    {
        var dto = Load(statePath);
        return dto?.Cursor == null ? null : new CursorValue(dto.Cursor.Column, dto.Cursor.Value, ParseType(dto.Cursor.Type));
    }

    /// <summary>
    /// The parameter values the file's cursor was kept with, as its writer gave them; none for a file that keeps none, does not
    /// exist or is invalid, as a run that gives none keeps none.
    /// </summary>
    public static IReadOnlyDictionary<string, string>? ReadParameters(string statePath) => Load(statePath)?.Parameters;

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
    /// Writes the cursor value and run metadata to a state file, with the parameter values the cursor is kept with
    /// (<paramref name="parameters"/>; none are written when there are none). Creates or overwrites.
    /// </summary>
    public static void Save(string statePath, CursorValue cursor, CursorRunMetadata metadata, IReadOnlyDictionary<string, string>? parameters = null)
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

        var dto = new StateFileDto
        {
            Version = 1,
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
            Parameters = parameters is { Count: > 0 } ? new Dictionary<string, string>(parameters, StringComparer.Ordinal) : null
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
