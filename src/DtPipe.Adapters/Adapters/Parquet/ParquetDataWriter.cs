using System.IO;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow;
using Apache.Arrow.Types;
using DtPipe.Adapters.Common;
using DtPipe.Adapters.Shared.Infrastructure;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Helpers;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using EngineeredWood.Parquet;

namespace DtPipe.Adapters.Parquet;

/// <summary>
/// Writes Arrow batches to a Parquet file. A batch is encoded into the open row group's pages as it comes, so the size of
/// a row group does not depend on that of the batches, and nothing of a batch is kept once it is written.
/// Supports safe dry-run inspection.
/// </summary>
public sealed class ParquetDataWriter : IDataWriter, IRequiresOptions<ParquetWriterOptions>, ISchemaInspector, IColumnTypeGate, IHoldsDeclaredColumns
{
    /// <summary>The estimated encoded size at which a row group closes, unless the caller asks for another.</summary>
    /// <remarks>
    /// The open row group is held in memory, at several times this estimate for a column whose dictionary the library has not
    /// decided on yet: a larger bound runs out of memory on a table of many columns or in a small container, a smaller one
    /// repeats more dictionaries and gives a reader more row groups to open.
    /// </remarks>
    internal const long RowGroupMaxBytes = 8L * 1024 * 1024;

    private readonly WriterOutput _output;
    private readonly long _rowGroupMaxBytes;
    private readonly ParquetPageProfile _pages;
    private Stream? _outputStream;

    private ParquetFileWriter? _writer;
    private IReadOnlyList<PipeColumnInfo>? _columns;
    private Schema? _schema;
    private ParquetColumnWriting[]? _writings;
    private Schema? _writtenFrom;
    private bool _firstBatchChecked;

    public ParquetDataWriter(string outputPath, ParquetPageProfile? pages = null)
        : this(WriterOutput.ForLocalFile(
            outputPath,
            createDirectory: true,
            requireRedirectedStdio: true,
            redirectedStdioError: "Refusing to write binary Parquet data to the console. Redirect output with > or use a file path.",
            defaultFileName: "export.parquet",
            defaultExtension: ".parquet"),
            pages: pages)
    {
    }

    /// <param name="output">Where the file goes.</param>
    /// <param name="rowGroupMaxBytes">The estimated encoded size at which a row group closes.</param>
    /// <param name="pages">The pages and encodings of the file; <see cref="ParquetWriterOptions.DefaultPages"/> when none.</param>
    internal ParquetDataWriter(WriterOutput output, long rowGroupMaxBytes = RowGroupMaxBytes, ParquetPageProfile? pages = null)
    {
        _output = output;
        _rowGroupMaxBytes = rowGroupMaxBytes;
        _pages = pages ?? ParquetWriterOptions.DefaultPages;
    }

    public bool RequiresTargetInspection => false;

    public async Task<TargetSchemaInfo?> InspectTargetAsync(CancellationToken ct = default)
    {
        if (!_output.IsLocal)
        {
            return null;
        }

        var outputPath = _output.LocalPath;

        if (outputPath == "-")
        {
            return new TargetSchemaInfo([], false, null, null, null);
        }

        if (string.IsNullOrEmpty(outputPath))
        {
            throw new InvalidOperationException("Output path is required. Use '-' for standard output.");
        }

        if (!File.Exists(outputPath))
        {
            return new TargetSchemaInfo([], false, null, null, null);
        }

        try
        {
            await using var reader = new ParquetStreamReader(ReaderInput.ForLocalFile(outputPath, validateAccess: true, missingErrorPrefix: "Parquet file"));
            await reader.OpenAsync(ct);

            var columns = reader.Columns!
                .Select(c => new TargetColumnInfo(
                    c.Name,
                    c.ClrType.Name,
                    c.ClrType,
                    c.IsNullable,
                    IsPrimaryKey: false,
                    IsUnique: false,
                    MaxLength: null,
                    Precision: null,
                    Scale: null))
                .ToList();

            return new TargetSchemaInfo(columns, true, await reader.CountRowsAsync(ct), new FileInfo(outputPath).Length, null);
        }
        catch
        {
            // If file is corrupted or unreadable
            return null;
        }
    }

    /// <summary>
    /// The library's own pages and encodings for <see cref="ParquetPageProfile.V2"/>; version 1 pages with plain
    /// integers and booleans for <see cref="ParquetPageProfile.V1Plain"/>, which a reader of any age takes.
    /// </summary>
    private ParquetWriteOptions WriteOptions() => _pages switch
    {
        // The file carries no schema of ours: another reader reads the Parquet one.
        ParquetPageProfile.V2 => new ParquetWriteOptions { WriteArrowSchema = false, RowGroupMaxBytes = _rowGroupMaxBytes },
        ParquetPageProfile.V1Plain => new ParquetWriteOptions
        {
            WriteArrowSchema = false,
            RowGroupMaxBytes = _rowGroupMaxBytes,
            DataPageVersion = DataPageVersion.V1,
            IntegerEncoding = IntegerEncoding.Plain,
            BooleanEncoding = BooleanEncoding.Plain,
        },
        _ => throw new InvalidOperationException($"Unknown Parquet page profile {_pages}."),
    };

    public ValueTask InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default)
    {
        _columns = columns;

        // The file's schema is judged before the target exists: a column the file has no form for creates no file.
        var refusals = RefuseColumns(new Schema(columns.Where(c => c.ClrType != typeof(object)).Select(c => c.Field).ToList(), null));
        if (refusals.Count > 0)
            throw Refused(refusals);

        _schema = new Schema(columns.Select(ParquetColumnWriting.FileField).ToList(), null);
        _outputStream = _output.Open();
        _writer = new ParquetFileWriter(new StreamSequentialFile(_outputStream), ownsFile: false, WriteOptions());
        _writer.DeclareSchema(_schema);
        return default;
    }

    public async ValueTask WriteRecordBatchAsync(RecordBatch batch, CancellationToken ct = default)
    {
        if (_writer is null || _schema is null || _columns is null)
            throw new InvalidOperationException("Call InitializeAsync first.");

        using (batch)
        {
            // The engine asked before InitializeAsync on the schema it computed; the first batch is
            // what the format receives, so it is asked again, and a refusal leaves no file behind.
            if (!_firstBatchChecked)
            {
                _firstBatchChecked = true;
                var refusals = RefuseColumns(FormatSchema(batch.Schema));
                if (refusals.Count > 0)
                {
                    await DiscardFileAsync();
                    throw Refused(refusals);
                }
            }

            // Parquet carries a LIST, a STRUCT and a MAP natively, so a column declared as one keeps its shape. A
            // composite the schema declared as text, because its source named no shape for it, becomes JSON rather than
            // failing the write: the declared field is what decides, and it was fixed at InitializeAsync.
            using var payload = CompositeCellJson.RenderComposites(
                batch, (index, _) => _schema.GetFieldByIndex(index).DataType is NestedType);

            if (!ReferenceEquals(payload.Batch.Schema, _writtenFrom))
            {
                var fields = payload.Batch.Schema.FieldsList;
                _writings = new ParquetColumnWriting[fields.Count];
                for (var i = 0; i < _writings.Length; i++)
                    _writings[i] = ParquetColumnWriting.Of(fields[i], _columns[i]);
                _writtenFrom = payload.Batch.Schema;
            }

            var arrays = new IArrowArray[payload.Batch.ColumnCount];
            var built = new List<IDisposable>();
            try
            {
                for (var i = 0; i < arrays.Length; i++)
                    arrays[i] = _writings![i].Write(payload.Batch.Column(i), built);

                // Not disposed: its arrays share their buffers with the batch's, or are those built here.
                await _writer.WriteBatchAsync(new RecordBatch(_schema, arrays, payload.Batch.Length), ct);
            }
            finally
            {
                foreach (var array in built) array.Dispose();
            }
        }
    }

    /// <summary>
    /// The estimated encoded size of the row group still open, which is not yet in the file: what the writer holds for
    /// it. Zero when no file is open.
    /// </summary>
    internal long OpenRowGroupBytes => _writer?.OpenRowGroupBytes ?? 0;

    /// <summary>
    /// Parquet carries every integer width, signed or not, a date, a time of day and an instant under their own logical
    /// type, and a list, a struct and a map of them. It has no duration type, so a duration column is refused. The writer
    /// has no form for a column of nulls, a struct with no field or a dictionary, nor, under a parent, for a decimal of
    /// another width or a type that is not its storage. Two columns of one name have no place in a file.
    /// </summary>
    public IReadOnlyList<ColumnTypeRefusal> RefuseColumns(Schema schema)
    {
        var refusals = ColumnTypeRefusals.Collect(schema, f => f.DataType switch
        {
            DurationType => [Int64Type.Default, StringType.Default],
            _ when !ParquetColumnWriting.Writes(f) => [StringType.Default],
            _ => ColumnTypeRefusals.WideInteger(f)
        }).ToList();

        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var field in schema.FieldsList)
            if (!seen.Add(field.Name))
                refusals.Add(new ColumnTypeRefusal(field, [], "two columns have this name, which a Parquet file cannot tell apart: rename one of them at the source"));

        return refusals;
    }

    // What the format receives, for the first batch's check: a column the writer declared as text, because
    // its source named no shape for it, is rendered as JSON whatever its Arrow type.
    private Schema FormatSchema(Schema batch)
        => new(batch.FieldsList.Where((_, i) => _columns![i].ClrType != typeof(object)), null);

    private static ColumnTypeRefusedException Refused(IReadOnlyList<ColumnTypeRefusal> refusals)
        => new("parquet", refusals,
            "Parquet cannot write: " + string.Join(", ", refusals.Select(r => $"'{r.Received.Name}' ({ArrowTypeMap.Spell(r.Received)})")));

    private async ValueTask DiscardFileAsync()
    {
        await _output.AbandonAsync();
        if (_writer != null) { await _writer.DisposeAsync(); _writer = null; }
        if (_outputStream != null) { await _outputStream.DisposeAsync(); _outputStream = null; }
        _output.Discard();
    }

    public async ValueTask CompleteAsync(CancellationToken ct = default)
    {
        // The footer is written by closing the writer, before the output is committed and the stream disposed.
        if (_writer != null)
        {
            await _writer.CloseAsync(ct);
            await _writer.DisposeAsync();
            _writer = null;
        }

        await _output.CommitAsync(ct);

        if (_outputStream != null)
        {
            await _outputStream.DisposeAsync();
            _outputStream = null;
        }
    }

    public ValueTask ExecuteCommandAsync(string command, CancellationToken ct = default)
    {
        throw new NotSupportedException("Executing raw commands is not supported for Parquet targets.");
    }

    public async ValueTask DisposeAsync()
    {
        // An output nothing committed is abandoned before the encoder is torn down, which writes no footer.
        await _output.AbandonAsync();
        try
        {
            if (_writer != null)
            {
                await _writer.DisposeAsync();
                _writer = null;
            }
        }
        finally
        {
            if (_outputStream != null)
            {
                await _outputStream.DisposeAsync();
                _outputStream = null;
            }
        }
    }
}
