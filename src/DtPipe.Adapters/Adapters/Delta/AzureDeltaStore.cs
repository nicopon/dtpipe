using System.Runtime.CompilerServices;
using Azure;
using Azure.Storage.Blobs;
using Azure.Storage.Blobs.Models;
using Azure.Storage.Blobs.Specialized;
using DeltaLake;
using DtPipe.Adapters.Azure;
using DtPipe.Adapters.Common;

namespace DtPipe.Adapters.Delta;

/// <summary>
/// A Delta table under a prefix of an Azure Blob container (an <c>abfss://</c> filesystem included).
/// </summary>
/// <remarks>
/// A file is created only if absent by an upload that sends <c>If-None-Match: *</c>, which the service makes atomic:
/// of the writers that race for one name, one wins and the others are refused, so a commit is never overwritten.
/// A faulty call never carries the SDK's exception, which can quote a credential: it goes through
/// <see cref="ObjectStorageFault"/>.
/// </remarks>
internal sealed class AzureDeltaStore : IDeltaStore
{
    private const string FolderMarker = "hdi_isfolder";

    private readonly BlobContainerClient _container;
    private readonly string _root;
    private readonly string _location;
    private readonly Func<string?, string> _redact;

    /// <param name="container">The container that holds the table.</param>
    /// <param name="rootKey">The blob key of the table's directory in the container, with or without a trailing slash.</param>
    /// <param name="location">The table as a person reads it: it never carries a credential.</param>
    /// <param name="redact">Masks the credentials of a message.</param>
    public AzureDeltaStore(BlobContainerClient container, string rootKey, string location, Func<string?, string> redact)
    {
        _container = container;
        var trimmed = rootKey.Trim('/');
        _root = trimmed.Length == 0 ? string.Empty : trimmed + "/";
        _location = location;
        _redact = redact;
    }

    public string Location => _location;

    /// <summary>
    /// Whether a refused creation means a file already has the name: 412 (the condition failed) or 409 for a blob that
    /// exists. Another 409 (a directory in the way, a deleted container) is a fault, not a lost race.
    /// </summary>
    internal static bool IsNameTaken(int status, string? errorCode)
        => status == 412 || (status == 409 && (errorCode is null || errorCode == BlobErrorCode.BlobAlreadyExists.ToString()));

    /// <summary>Whether a listed entry is a directory, which a hierarchical namespace lists beside the files.</summary>
    internal static bool IsDirectory(IDictionary<string, string>? metadata)
        => metadata is not null && metadata.TryGetValue(FolderMarker, out var value)
           && string.Equals(value, "true", StringComparison.OrdinalIgnoreCase);

    public async IAsyncEnumerable<DeltaStoreFile> ListAsync(string prefix, string startFrom, [EnumeratorCancellation] CancellationToken ct)
    {
        var first = _root + startFrom;
        var options = new GetBlobsOptions
        {
            Prefix = _root + prefix,
            StartFrom = first.Length == 0 ? null : first,
            Traits = BlobTraits.Metadata,
        };

        await using var entries = _container.GetBlobsAsync(options, ct).GetAsyncEnumerator(ct);
        while (true)
        {
            BlobItem item;
            try
            {
                if (!await entries.MoveNextAsync().ConfigureAwait(false)) yield break;
                item = entries.Current;
            }
            catch (Exception) when (ct.IsCancellationRequested)
            {
                throw new OperationCanceledException(ct);
            }
            catch (Exception ex)
            {
                throw ObjectStorageFault.List(_location, _redact, ex);
            }

            if (IsDirectory(item.Metadata)) continue;
            var key = item.Name[_root.Length..];
            // The service honours startFrom; a store that did not would rewind the replay.
            if (string.CompareOrdinal(key, startFrom) < 0) continue;
            yield return new DeltaStoreFile(key, item.Properties.ContentLength ?? 0, item.Properties.LastModified ?? default);
        }
    }

    public async Task<byte[]?> ReadAllBytesAsync(string key, CancellationToken ct)
    {
        try
        {
            var response = await _container.GetBlobClient(_root + key).DownloadContentAsync(ct).ConfigureAwait(false);
            return response.Value.Content.ToArray();
        }
        catch (RequestFailedException ex) when (ex.Status == 404)
        {
            return null;
        }
        catch (Exception) when (ct.IsCancellationRequested)
        {
            throw new OperationCanceledException(ct);
        }
        catch (Exception ex)
        {
            throw ObjectStorageFault.Read(Display(key), _redact, ex);
        }
    }

    public DeltaStoreInput OpenRead(string key)
        => new AzureBlobReaderInput(_container.GetBlobClient(_root + key), Display(key), _redact).AsStoreInput();

    public DeltaStoreOutput OpenWrite(string key)
    {
        var blob = _container.GetBlockBlobClient(_root + key);
        var display = Display(key);
        return new ObjectWriterOutput(() => new BlockBlobWriteStream(blob, display, _redact)).AsStoreOutput();
    }

    public async Task<bool> CreateIfAbsentAsync(string key, ReadOnlyMemory<byte> content, CancellationToken ct)
    {
        var options = new BlobUploadOptions { Conditions = new BlobRequestConditions { IfNoneMatch = ETag.All } };
        try
        {
            await _container.GetBlobClient(_root + key)
                .UploadAsync(BinaryData.FromBytes(content), options, ct).ConfigureAwait(false);
            return true;
        }
        catch (RequestFailedException ex) when (IsNameTaken(ex.Status, ex.ErrorCode))
        {
            return false;
        }
        catch (Exception) when (ct.IsCancellationRequested)
        {
            throw new OperationCanceledException(ct);
        }
        catch (Exception ex)
        {
            throw ObjectStorageFault.Write(Display(key), _redact, ex);
        }
    }

    public async Task DeleteAsync(string key, CancellationToken ct)
    {
        try
        {
            await _container.GetBlobClient(_root + key).DeleteIfExistsAsync(cancellationToken: ct).ConfigureAwait(false);
        }
        catch (Exception) when (ct.IsCancellationRequested)
        {
            throw new OperationCanceledException(ct);
        }
        catch (Exception ex)
        {
            throw ObjectStorageFault.Write(Display(key), _redact, ex);
        }
    }

    private string Display(string key) => $"{_location.TrimEnd('/')}/{key}";
}
