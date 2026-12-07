using System.Text.Json;
using DtPipe.Adapters.Common;
using DtPipe.Adapters.Delta;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.Delta;

/// <summary>
/// The Delta tables under Data/Source/delta, which real engines wrote (tests/scripts/fixtures/generate_delta_fixtures.sh).
/// </summary>
internal static class DeltaFixtures
{
    public static string PathOf(string table) => Path.Combine(AppContext.BaseDirectory, "Data", "Source", "delta", table);

    public static LocalDeltaStore Store(string table) => new(PathOf(table));

    public static async Task<DeltaSnapshot> ReplayAsync(string table)
        => await DeltaLogReplay.ReadLatestAsync(Store(table), TestContext.Current.CancellationToken)
           ?? throw new InvalidOperationException($"Fixture '{table}' holds no Delta table.");

    /// <summary>A copy of a fixture to change, under <paramref name="parent"/>.</summary>
    public static string CopyTo(string table, string parent)
    {
        var target = Path.Combine(parent, table);
        foreach (var file in Directory.EnumerateFiles(PathOf(table), "*", SearchOption.AllDirectories))
        {
            var copy = Path.Combine(target, Path.GetRelativePath(PathOf(table), file));
            Directory.CreateDirectory(Path.GetDirectoryName(copy)!);
            File.Copy(file, copy);
        }
        return target;
    }

    /// <summary>The rows a snapshot's files hold, from their statistics: physical rows, deletion vectors not applied.</summary>
    public static long Records(DeltaSnapshot snapshot)
        => snapshot.Files.Values.Sum(f => JsonDocument.Parse(f.Stats!).RootElement.GetProperty("numRecords").GetInt64());
}

/// <summary>A store that records the keys whose content was read and the key each listing started from.</summary>
internal sealed class RecordingDeltaStore(IDeltaStore inner) : IDeltaStore
{
    public List<string> Read { get; } = [];

    public List<string> ListedFrom { get; } = [];

    public string Location => inner.Location;

    public IAsyncEnumerable<DeltaStoreFile> ListAsync(string prefix, string startFrom, CancellationToken ct)
    {
        ListedFrom.Add(startFrom);
        return inner.ListAsync(prefix, startFrom, ct);
    }

    public Task<byte[]?> ReadAllBytesAsync(string key, CancellationToken ct)
    {
        Read.Add(key);
        return inner.ReadAllBytesAsync(key, ct);
    }

    public ReaderInput OpenRead(string key)
    {
        Read.Add(key);
        return inner.OpenRead(key);
    }

    public WriterOutput OpenWrite(string key) => inner.OpenWrite(key);

    public Task<bool> CreateIfAbsentAsync(string key, ReadOnlyMemory<byte> content, CancellationToken ct)
        => inner.CreateIfAbsentAsync(key, content, ct);

    public Task DeleteAsync(string key, CancellationToken ct) => inner.DeleteAsync(key, ct);
}
