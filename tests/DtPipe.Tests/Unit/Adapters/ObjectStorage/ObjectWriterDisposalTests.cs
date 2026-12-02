using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Apache.Arrow;
using DtPipe.Adapters.Common;
using DtPipe.Adapters.Csv;
using DtPipe.Adapters.JsonL;
using DtPipe.Adapters.Parquet;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.ObjectStorage;

/// <summary>What a format writer disposed without completing sends to an object store.</summary>
public class ObjectWriterDisposalTests
{
    private static readonly List<PipeColumnInfo> Columns = [new("Name", typeof(string), true)];

    // One byte per part: any byte an encoder writes after the abandon would be staged.
    private sealed class CountingUpload() : PartedUploadStream("s3://b/k", text => text ?? "", partSize: 1)
    {
        public int Stages { get; private set; }
        public int Commits { get; private set; }
        public bool Abandoned { get; private set; }
        public int StagesAfterAbandon { get; private set; }

        protected override ValueTask StagePartAsync(ArraySegment<byte> part, int partNumber, CancellationToken ct)
        {
            Stages++;
            if (Abandoned) StagesAfterAbandon++;
            return ValueTask.CompletedTask;
        }

        protected override ValueTask CommitUploadAsync(ArraySegment<byte> tail, int stagedParts, CancellationToken ct)
        {
            Commits++;
            return ValueTask.CompletedTask;
        }

        protected override ValueTask AbandonUploadAsync()
        {
            Abandoned = true;
            return ValueTask.CompletedTask;
        }
    }

    private static RecordBatch Batch()
    {
        var names = new StringArray.Builder();
        names.Append("a").Append("b");
        return new RecordBatch(ArrowSchemaFactory.Create(Columns), [names.Build()], 2);
    }

    [Theory]
    [InlineData("parquet")]
    [InlineData("csv")]
    [InlineData("jsonl")]
    public async Task Disposal_Without_Completion_Abandons_And_Sends_Nothing_More(string format)
    {
        var upload = new CountingUpload();
        var output = new ObjectWriterOutput(() => upload);
        IDataWriter writer = format switch
        {
            "parquet" => new ParquetDataWriter(output),
            "csv" => new CsvDataWriter(output, new CsvWriterOptions()),
            _ => new JsonLDataWriter(output, new JsonLWriterOptions()),
        };
        await writer.InitializeAsync(Columns);
        if (writer is IColumnarDataWriter columnar) await columnar.WriteRecordBatchAsync(Batch());
        else await ((IRowDataWriter)writer).WriteBatchAsync([["a"], ["b"]]);
        var stagedBefore = upload.Stages;

        await writer.DisposeAsync();

        Assert.True(upload.Abandoned);
        Assert.Equal(0, upload.StagesAfterAbandon);
        Assert.Equal(stagedBefore, upload.Stages);
        Assert.Equal(0, upload.Commits);
    }

    private sealed class FailingStream : MemoryStream
    {
        public bool Failing { get; set; }
        public bool Disposed { get; private set; }

        public override void Write(byte[] buffer, int offset, int count)
        {
            if (Failing) throw new IOException("broken");
            base.Write(buffer, offset, count);
        }

        public override void Write(ReadOnlySpan<byte> buffer)
        {
            if (Failing) throw new IOException("broken");
            base.Write(buffer);
        }

        public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken)
            => Failing ? throw new IOException("broken") : base.WriteAsync(buffer, offset, count, cancellationToken);

        public override ValueTask WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
            => Failing ? throw new IOException("broken") : base.WriteAsync(buffer, cancellationToken);

        protected override void Dispose(bool disposing)
        {
            Disposed = true;
            base.Dispose(disposing);
        }
    }

    private sealed class FailingOutput(FailingStream stream) : WriterOutput
    {
        public override bool IsLocal => false;
        public override string? LocalPath => null;
        public override Stream Open() => stream;
    }

    [Fact]
    public async Task A_Parquet_Footer_That_Cannot_Be_Written_Still_Disposes_The_Stream()
    {
        var stream = new FailingStream();
        var writer = new ParquetDataWriter(new FailingOutput(stream));
        await writer.InitializeAsync(Columns);
        await writer.WriteRecordBatchAsync(Batch());
        stream.Failing = true;

        await Assert.ThrowsAnyAsync<IOException>(async () => await writer.DisposeAsync());

        Assert.True(stream.Disposed);
    }
}
