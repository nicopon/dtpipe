using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Apache.Arrow;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using DtPipe.Core.Security;
using Microsoft.Extensions.Logging;

namespace DtPipe.Adapters.Checksum;

public sealed class ChecksumDataWriter : IDataWriter, IRequiresOptions<ChecksumWriterOptions>, IColumnTypeGate
{
    /// <summary>The writer hashes the reading of every value, so it refuses only a type with no reading.</summary>
    public IReadOnlyList<ColumnTypeRefusal> RefuseColumns(Schema schema)
        => DtPipe.Adapters.Shared.Infrastructure.ColumnTypeRefusals.Collect(schema, _ => null);

    private readonly ChecksumWriterOptions _options;
    private readonly ILogger _logger;
    private readonly StringBuilder _buffer = new();
    private readonly SHA256 _hasher = SHA256.Create();
    // Uses incremental hash chaining to ensure both data integrity and row order.
    // Computation: running_hash = SHA256(running_hash + SHA256(current_row))
    private byte[] _currentHash = new byte[32]; // Start with zeroed

    public ChecksumDataWriter(string connectionString, ChecksumWriterOptions options, ILogger<ChecksumDataWriter> logger)
    {
        _options = options;
        _options.OutputPath = connectionString;
        _logger = logger;
    }

    public ValueTask InitializeAsync(IReadOnlyList<PipeColumnInfo> columns, CancellationToken ct = default)
    {
        if (_logger.IsEnabled(LogLevel.Information))
        {
            _logger.LogInformation("Initializing Checksum Writer to {Path}", ConnectionStringSanitizer.Redact(_options.OutputPath));
        }
        return ValueTask.CompletedTask;
    }

    public ValueTask WriteRecordBatchAsync(RecordBatch batch, CancellationToken ct = default)
    {
        using (batch)
        {
            // One reader per column of the batch, as GetValueForField reads a cell: uuid and bool8 included.
            var readers = ArrowTypeMapper.CompileValueReaders(batch);
            for (int r = 0; r < batch.Length; r++)
            {
                // Canonicalize the record to a string: "val1|val2|val3"
                _buffer.Clear();
                for (int c = 0; c < readers.Length; c++)
                {
                    if (c > 0) _buffer.Append('|');
                    AppendValue(readers[c](r));
                }
                HashRecord();
            }
        }
        return ValueTask.CompletedTask;
    }

    private void AppendValue(object? val)
    {
        if (val == null || val == DBNull.Value)
        {
            _buffer.Append("NULL");
        }
        else if (val is DateTime dt)
        {
            // Use fixed format for consistency across providers
            _buffer.Append(dt.ToString("yyyy-MM-dd HH:mm:ss.fff"));
        }
        else if (val is double d)
        {
            // Use fixed culture
            _buffer.Append(d.ToString("G", System.Globalization.CultureInfo.InvariantCulture));
        }
        else if (val is byte[] bytes)
        {
            _buffer.Append(Convert.ToBase64String(bytes));
        }
        else if (val is System.Collections.IDictionary dictionary)
        {
            _buffer.Append(JsonSerializer.Serialize(dictionary));
        }
        else if (val is System.Collections.IEnumerable sequence and not string)
        {
            // Under its runtime type, as against IEnumerable the serializer emits an empty object.
            // ToString() here would hash the name of the type, the same for every value of a column.
            _buffer.Append(JsonSerializer.Serialize(sequence, sequence.GetType()));
        }
        else
        {
            _buffer.Append(val.ToString());
        }
    }

    private void HashRecord()
    {
        var rowBytes = Encoding.UTF8.GetBytes(_buffer.ToString());

        // Hash current record
        var rowHash = SHA256.HashData(rowBytes);

        // Update running hash: running = Hash(running + rowHash)
        var combined = new byte[_currentHash.Length + rowHash.Length];
        Buffer.BlockCopy(_currentHash, 0, combined, 0, _currentHash.Length);
        Buffer.BlockCopy(rowHash, 0, combined, _currentHash.Length, rowHash.Length);

        _currentHash = SHA256.HashData(combined);
    }

    public async ValueTask CompleteAsync(CancellationToken ct = default)
    {
        var finalHash = Convert.ToHexString(_currentHash);
        if (_logger.IsEnabled(LogLevel.Information))
        {
            _logger.LogInformation("Final Checksum: {Hash}", finalHash);
        }

        if (!string.IsNullOrEmpty(_options.OutputPath) && _options.OutputPath != "-")
        {
            var output = _options.OutputPath;
            await File.WriteAllTextAsync(output, finalHash, ct);
        }
        else
        {
            Console.WriteLine(finalHash);
        }
    }

    public ValueTask ExecuteCommandAsync(string command, CancellationToken ct = default)
    {
        throw new NotSupportedException("Executing raw commands is not supported for Checksum targets.");
    }

    public ValueTask DisposeAsync()
    {
        _hasher.Dispose();
        return ValueTask.CompletedTask;
    }
}
