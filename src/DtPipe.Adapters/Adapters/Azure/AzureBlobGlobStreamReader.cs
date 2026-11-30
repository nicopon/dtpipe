using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Apache.Arrow;
using Azure.Storage.Blobs;
using Azure.Storage.Blobs.Models;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;

namespace DtPipe.Adapters.Azure;

/// <summary>
/// Streams every blob matching a glob pattern on an Azure container in ordinal key order,
/// verifying that every matched blob carries the same columns in the same order.
/// </summary>
internal class AzureBlobGlobStreamReader : IStreamReader
{
    private readonly BlobContainerClient _containerClient;
    private readonly AzureBlobUri _uri;
    private readonly Func<string, IStreamReader> _openBlobReader;
    private readonly Func<string?, string> _redact;

    private List<string> _matches = [];
    private IStreamReader? _current;
    private int _index = -1;

    public AzureBlobGlobStreamReader(
        BlobContainerClient containerClient,
        AzureBlobUri uri,
        Func<string, IStreamReader> openBlobReader,
        Func<string?, string> redact)
    {
        _containerClient = containerClient;
        _uri = uri;
        _openBlobReader = openBlobReader;
        _redact = redact;
    }

    public IReadOnlyList<PipeColumnInfo>? Columns { get; private set; }

    protected IStreamReader Current => _current ?? throw new InvalidOperationException("Call OpenAsync first.");

    public async Task OpenAsync(CancellationToken ct = default)
    {
        var matches = new List<string>();
        var prefix = _uri.GlobPrefix();
        try
        {
            await foreach (var item in _containerClient.GetBlobsAsync(
                BlobTraits.None,
                BlobStates.None,
                prefix: string.IsNullOrEmpty(prefix) ? null : prefix,
                cancellationToken: ct).ConfigureAwait(false))
            {
                if (AzureBlobUri.MatchesGlob(item.Name, _uri.Key))
                {
                    matches.Add(item.Name);
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            throw new InvalidOperationException($"Failed to list '{_uri.DisplayUri}': {_redact(ex.Message)}");
        }

        matches.Sort(StringComparer.Ordinal);
        if (matches.Count == 0)
        {
            throw new FileNotFoundException($"No blob matches '{_uri.DisplayUri}'.");
        }

        _matches = matches;
        await AdvanceAsync(ct).ConfigureAwait(false);
        Columns = Current.Columns;
        OnFirstOpened(Current);
    }

    protected virtual void OnFirstOpened(IStreamReader first) { }

    public async IAsyncEnumerable<ReadOnlyMemory<object?[]>> ReadBatchesAsync(
        int batchSize,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        while (true)
        {
            await foreach (var batch in Current.ReadBatchesAsync(batchSize, ct).ConfigureAwait(false))
            {
                yield return batch;
            }

            if (!await MoveToNextAsync(ct).ConfigureAwait(false)) yield break;
        }
    }

    protected async Task<bool> MoveToNextAsync(CancellationToken ct)
    {
        if (_index + 1 >= _matches.Count) return false;

        var expected = Columns;
        await AdvanceAsync(ct).ConfigureAwait(false);
        EnsureSchemaMatches(expected);
        return true;
    }

    private async Task AdvanceAsync(CancellationToken ct)
    {
        if (_current is not null)
        {
            await _current.DisposeAsync().ConfigureAwait(false);
        }

        _index++;
        _current = _openBlobReader(_matches[_index]);
        await _current.OpenAsync(ct).ConfigureAwait(false);
    }

    private void EnsureSchemaMatches(IReadOnlyList<PipeColumnInfo>? expected)
    {
        var actual = Current.Columns;
        if (expected is null || actual is null) return;

        var mismatch = actual.Count != expected.Count;
        for (var i = 0; !mismatch && i < expected.Count; i++)
        {
            mismatch = !string.Equals(expected[i].Name, actual[i].Name, StringComparison.OrdinalIgnoreCase);
        }

        if (mismatch)
        {
            throw new InvalidOperationException(
                $"'{_matches[_index]}' has columns [{Describe(actual)}] but '{_matches[0]}' has [{Describe(expected)}]. " +
                "Every blob a glob matches must carry the same columns, in the same order.");
        }
    }

    private static string Describe(IReadOnlyList<PipeColumnInfo> columns)
        => string.Join(", ", columns.Select(c => c.Name));

    public async ValueTask DisposeAsync()
    {
        if (_current is not null)
        {
            await _current.DisposeAsync().ConfigureAwait(false);
            _current = null;
        }
        GC.SuppressFinalize(this);
    }
}

internal sealed class AzureBlobGlobColumnarStreamReader : AzureBlobGlobStreamReader, IColumnarStreamReader
{
    public AzureBlobGlobColumnarStreamReader(
        BlobContainerClient containerClient,
        AzureBlobUri uri,
        Func<string, IStreamReader> openBlobReader,
        Func<string?, string> redact)
        : base(containerClient, uri, openBlobReader, redact)
    {
    }

    public Schema? Schema { get; private set; }

    protected override void OnFirstOpened(IStreamReader first)
        => Schema = ((IColumnarStreamReader)first).Schema;

    public async IAsyncEnumerable<RecordBatch> ReadRecordBatchesAsync(
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        while (true)
        {
            await foreach (var batch in ((IColumnarStreamReader)Current).ReadRecordBatchesAsync(ct).ConfigureAwait(false))
            {
                yield return batch;
            }

            if (!await MoveToNextAsync(ct).ConfigureAwait(false)) yield break;
        }
    }
}
