using System;
using System.Collections.Generic;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Azure.Storage.Blobs.Specialized;
using DtPipe.Adapters.Common;

namespace DtPipe.Adapters.Azure;

/// <summary>
/// The <see cref="PartedUploadStream"/> of an Azure block blob: parts are staged via <c>StageBlock</c> /
/// <c>StageBlockAsync</c>, and the commit is the block list. An abandoned upload needs no call: Azure expires
/// uncommitted blocks.
/// </summary>
internal sealed class BlockBlobWriteStream : PartedUploadStream
{
    private readonly BlockBlobClient _blobClient;
    private readonly string _writeId = Guid.NewGuid().ToString("N");
    private readonly List<string> _blockIds = new();

    public BlockBlobWriteStream(
        BlockBlobClient blobClient,
        string displayTarget,
        Func<string?, string> redact,
        int blockSize = DefaultPartSize)
        : base(displayTarget, redact, blockSize)
    {
        _blobClient = blobClient;
    }

    protected override void StagePart(ArraySegment<byte> part, int partNumber)
    {
        var blockId = FormatBlockId(partNumber);
        using var payload = Payload(part);
        _blobClient.StageBlock(blockId, payload);
        _blockIds.Add(blockId);
    }

    protected override async ValueTask StagePartAsync(ArraySegment<byte> part, int partNumber, CancellationToken ct)
    {
        var blockId = FormatBlockId(partNumber);
        using var payload = Payload(part);
        await _blobClient.StageBlockAsync(blockId, payload, cancellationToken: ct).ConfigureAwait(false);
        _blockIds.Add(blockId);
    }

    protected override async ValueTask CommitUploadAsync(ArraySegment<byte> tail, int stagedParts, CancellationToken ct)
    {
        if (tail.Count > 0)
        {
            await StagePartAsync(tail, stagedParts + 1, ct).ConfigureAwait(false);
        }

        ct.ThrowIfCancellationRequested();
        await _blobClient.CommitBlockListAsync(_blockIds, cancellationToken: ct).ConfigureAwait(false);
    }

    private static MemoryStream Payload(ArraySegment<byte> part)
        => new(part.Array!, part.Offset, part.Count, writable: false);

    private string FormatBlockId(int partNumber)
        => Convert.ToBase64String(Encoding.ASCII.GetBytes($"{_writeId}-{partNumber:D6}"));
}
