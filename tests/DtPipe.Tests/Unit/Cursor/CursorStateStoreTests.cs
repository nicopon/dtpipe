using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;
using DtPipe.Adapters.Shared.Cursor;
using DtPipe.Core.Cursor;
using Xunit;

namespace DtPipe.Tests.Unit.Cursor;

public class CursorStateStoreTests : IAsyncLifetime
{
    private string? _tempDir;

    public ValueTask InitializeAsync()
    {
        _tempDir = Path.Combine(Path.GetTempPath(), "DtPipe_CursorStateStoreTests_" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(_tempDir);
        return ValueTask.CompletedTask;
    }

    public ValueTask DisposeAsync()
    {
        if (_tempDir != null && Directory.Exists(_tempDir))
        {
            Directory.Delete(_tempDir, true);
        }
        return ValueTask.CompletedTask;
    }

    private string GetTempPath(string relativePath)
    {
        return Path.Combine(_tempDir!, relativePath);
    }

    [Fact]
    public void Read_FileDoesNotExist_ReturnsNull()
    {
        var path = GetTempPath("nonexistent.sync");
        var result = CursorStateStore.Read(path);
        Assert.Null(result);
    }

    [Fact]
    public void Save_ThenRead_RoundTrips()
    {
        var path = GetTempPath("test.sync");
        var cursor = new CursorValue("updated_at", "2026-06-16T12:00:00Z", CursorType.DateTime);
        var meta = new CursorRunMetadata(DateTime.UtcNow.AddMinutes(-5), DateTime.UtcNow, 42, "success");

        CursorStateStore.Save(path, cursor, meta);
        var readCursor = CursorStateStore.Read(path);

        Assert.NotNull(readCursor);
        Assert.Equal("updated_at", readCursor.Column);
        Assert.Equal("2026-06-16T12:00:00Z", readCursor.Value);
        Assert.Equal(CursorType.DateTime, readCursor.Type);
    }

    [Fact]
    public void Save_CreatesDirectoryIfNeeded()
    {
        var path = GetTempPath("subdir/test.sync");
        var cursor = new CursorValue("id", "12345", CursorType.Integer);
        var meta = new CursorRunMetadata(DateTime.UtcNow, DateTime.UtcNow, 0, "success");

        CursorStateStore.Save(path, cursor, meta);
        Assert.True(File.Exists(path));

        var readCursor = CursorStateStore.Read(path);
        Assert.NotNull(readCursor);
        Assert.Equal("id", readCursor.Column);
        Assert.Equal("12345", readCursor.Value);
        Assert.Equal(CursorType.Integer, readCursor.Type);
    }

    [Fact]
    public void Save_OverwritesExisting()
    {
        var path = GetTempPath("overwrite.sync");
        var cursor1 = new CursorValue("val", "foo", CursorType.String);
        var meta1 = new CursorRunMetadata(DateTime.UtcNow, DateTime.UtcNow, 1, "success");
        CursorStateStore.Save(path, cursor1, meta1);

        var cursor2 = new CursorValue("val", "bar", CursorType.String);
        var meta2 = new CursorRunMetadata(DateTime.UtcNow, DateTime.UtcNow, 2, "success");
        CursorStateStore.Save(path, cursor2, meta2);

        var readCursor = CursorStateStore.Read(path);
        Assert.NotNull(readCursor);
        Assert.Equal("val", readCursor.Column);
        Assert.Equal("bar", readCursor.Value);
        Assert.Equal(CursorType.String, readCursor.Type);
    }

    [Fact]
    public void Read_InvalidJson_ReturnsNull()
    {
        var path = GetTempPath("invalid.sync");
        File.WriteAllText(path, "{ invalid json }");

        var result = CursorStateStore.Read(path);
        Assert.Null(result);
    }

    [Fact]
    public void Read_V1Format_ParsesCorrectly()
    {
        var path = GetTempPath("v1.sync");
        var json = @"{
  ""version"": 1,
  ""cursor"": {
    ""column"": ""updated_at"",
    ""value"": ""2026-06-15T23:59:59.000"",
    ""type"": ""datetime""
  },
  ""last_run"": {
    ""started_at"": ""2026-06-16T02:00:00Z"",
    ""completed_at"": ""2026-06-16T02:03:42Z"",
    ""rows_transferred"": 1234,
    ""status"": ""success""
  }
}";
        File.WriteAllText(path, json);

        var result = CursorStateStore.Read(path);
        Assert.NotNull(result);
        Assert.Equal("updated_at", result.Column);
        Assert.Equal("2026-06-15T23:59:59.000", result.Value);
        Assert.Equal(CursorType.DateTime, result.Type);
        Assert.Null(CursorStateStore.ReadParameters(path));
        var entry = Assert.Single(CursorStateStore.Entries(path));
        Assert.Empty(entry.Key);
    }

    [Fact]
    public void A_File_That_Keeps_Parameters_With_One_Cursor_Is_The_Entry_Of_The_Empty_Key()
    {
        var path = GetTempPath("parameters.sync");
        File.WriteAllText(path, """
            {
              "version": 1,
              "cursor": { "column": "id", "value": "4", "type": "integer" },
              "last_run": { "started_at": "2026-06-16T02:00:00Z", "completed_at": "2026-06-16T02:03:42Z", "rows_transferred": 5, "status": "success" },
              "parameters": { "region": "EU" }
            }
            """);

        var entry = Assert.Single(CursorStateStore.Entries(path));

        Assert.Empty(entry.Key);
        Assert.Equal(("4", "EU"), (entry.Cursor.Value, entry.Parameters!["region"]));
        Assert.Equal("EU", CursorStateStore.ReadParameters(path)!["region"]);
        Assert.Null(CursorStateStore.Read(path, new Dictionary<string, string> { ["region"] = "EU" }));
    }

    [Fact]
    public void A_Cursor_No_Parameter_Keys_Is_Written_In_The_Form_Of_A_File_That_Keeps_One()
    {
        var path = GetTempPath("form.sync");
        var meta = new CursorRunMetadata(DateTime.UtcNow, DateTime.UtcNow, 5, "success");

        CursorStateStore.Save(path, new CursorValue("id", "4", CursorType.Integer), meta, new Dictionary<string, string> { ["region"] = "EU" }, new Dictionary<string, string>());
        var withParameters = Names(path);
        CursorStateStore.Save(path, new CursorValue("id", "5", CursorType.Integer), meta);

        Assert.Equal(["version", "cursor", "last_run", "parameters"], withParameters);
        Assert.Equal(["version", "cursor", "last_run"], Names(path));
        Assert.Equal(["column", "value", "type"], Names(path, "cursor"));
        Assert.Equal(["started_at", "completed_at", "rows_transferred", "status"], Names(path, "last_run"));
    }

    [Fact]
    public void Writing_An_Entry_Keeps_The_Others_And_Puts_It_At_The_Top()
    {
        var path = GetTempPath("entries.sync");
        var meta = new CursorRunMetadata(DateTime.UtcNow, DateTime.UtcNow, 5, "success");
        void Save(string value, string? region) => CursorStateStore.Save(
            path, new CursorValue("id", value, CursorType.Integer), meta, new Dictionary<string, string> { ["since"] = "2026-01-01" },
            region is null ? null : new Dictionary<string, string> { ["region"] = region });

        Save("1", null);
        Save("2", "EU");
        Save("3", "US");
        Save("4", "EU");

        Assert.Equal(["region=EU:4", "region=US:3", "no values:1"],
            CursorStateStore.Entries(path).Select(e => $"{DtPipe.Jobs.ParameterSets.Show(e.Key)}:{e.Cursor.Value}"));
        Assert.Equal(["version", "key", "cursor", "last_run", "parameters", "entries"], Names(path));
        using var document = JsonDocument.Parse(File.ReadAllText(path));
        Assert.Equal("4", document.RootElement.GetProperty("cursor").GetProperty("value").GetString());
        Assert.Equal("EU", document.RootElement.GetProperty("key").GetProperty("region").GetString());
        Assert.Equal("since=2026-01-01", DtPipe.Jobs.ParameterSets.Show(CursorStateStore.ReadParameters(path, new Dictionary<string, string> { ["region"] = "US" })));
        Assert.Equal("1", CursorStateStore.Read(path)!.Value);
    }

    /// <summary>The names of the properties of the file's top, or of one of its objects, in the order they are written.</summary>
    private static string[] Names(string path, string? inside = null)
    {
        using var document = JsonDocument.Parse(File.ReadAllText(path));
        var element = inside is null ? document.RootElement : document.RootElement.GetProperty(inside);
        return element.EnumerateObject().Select(p => p.Name).ToArray();
    }

    [Fact]
    public void Save_Keeps_The_Parameter_Values_Of_The_Run_And_Writes_None_Without_Them()
    {
        var path = GetTempPath("params.sync");
        var cursor = new CursorValue("id", "4", CursorType.Integer);
        var meta = new CursorRunMetadata(DateTime.UtcNow, DateTime.UtcNow, 5, "success");

        CursorStateStore.Save(path, cursor, meta, new Dictionary<string, string> { ["region"] = "EU" });
        Assert.Equal("EU", CursorStateStore.ReadParameters(path)!["region"]);

        CursorStateStore.Save(path, cursor, meta);
        Assert.Null(CursorStateStore.ReadParameters(path));
        Assert.DoesNotContain("parameters", File.ReadAllText(path));
    }
}
