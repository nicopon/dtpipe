using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;

namespace DtPipe.Adapters.Common;

/// <summary>
/// Source stream abstraction for format readers (Parquet, CSV, JSONL) so decoding stays
/// independent of whether bytes come from a local file, stdin, or a remote object store.
/// </summary>
internal abstract class ReaderInput
{
    public abstract bool IsLocal { get; }

    public abstract bool IsStdio { get; }

    public abstract bool CanReopen { get; }

    public abstract string DisplayName { get; }

    public abstract Task<Stream> OpenReadAsync(CancellationToken ct = default);

    /// <summary>
    /// The object behind this input, fetched by range and pinned to the version its stream reads, for a reader that
    /// asks for several ranges at once; null when the source is a stream with one position (a local file, stdin).
    /// </summary>
    public virtual Task<PinnedObject?> OpenRangesAsync(CancellationToken ct = default) => Task.FromResult<PinnedObject?>(null);

    public static ReaderInput ForLocalFile(
        string filePath,
        bool validateAccess = false,
        string? missingErrorPrefix = null,
        int bufferSize = 4096,
        FileOptions fileOptions = FileOptions.None,
        bool requireRedirectedStdio = false,
        string? stdioErrorMessage = null)
        => new LocalReaderInput(
            filePath,
            validateAccess,
            missingErrorPrefix,
            bufferSize,
            fileOptions,
            requireRedirectedStdio,
            stdioErrorMessage);

    private sealed class LocalReaderInput(
        string filePath,
        bool validateAccess,
        string? missingErrorPrefix,
        int bufferSize,
        FileOptions fileOptions,
        bool requireRedirectedStdio,
        string? stdioErrorMessage) : ReaderInput
    {
        private readonly bool _isStdio = string.IsNullOrEmpty(filePath) || filePath == "-";

        public override bool IsLocal => true;

        public override bool IsStdio => _isStdio;

        public override bool CanReopen => !_isStdio;

        public override string DisplayName => _isStdio ? "-" : filePath;

        public override async Task<Stream> OpenReadAsync(CancellationToken ct = default)
        {
            if (_isStdio)
            {
                if (requireRedirectedStdio && !Console.IsInputRedirected)
                {
                    throw new InvalidOperationException(
                        stdioErrorMessage ?? "Input (STDIN) is not redirected.");
                }
                return Console.OpenStandardInput();
            }

            if (validateAccess)
            {
                await ValidateFileAccessAsync(ct).ConfigureAwait(false);
            }

            return fileOptions == FileOptions.None
                ? new FileStream(filePath, FileMode.Open, FileAccess.Read, FileShare.Read)
                : new FileStream(filePath, FileMode.Open, FileAccess.Read, FileShare.Read, bufferSize, fileOptions);
        }

        private async Task ValidateFileAccessAsync(CancellationToken ct)
        {
            if (!File.Exists(filePath))
                throw new FileNotFoundException($"{missingErrorPrefix ?? "File"} not found: {filePath}", filePath);

            // Retry loop to handle transient locks or filesystem lag (especially on Mac/Unix)
            int retries = 5;
            while (retries > 0)
            {
                try
                {
                    await using var testStream = new FileStream(filePath, FileMode.Open, FileAccess.Read, FileShare.Read, bufferSize: 1, FileOptions.None);
                    var buffer = new byte[1];
                    _ = await testStream.ReadAsync(buffer.AsMemory(0, 1), ct).ConfigureAwait(false);
                    return;
                }
                catch (Exception ex) when (retries > 1 && (ex is IOException || ex.GetType().Name == "AccessViolationException"))
                {
                    retries--;
                    await Task.Delay(100, ct).ConfigureAwait(false);
                }
                catch
                {
                    if (retries <= 1) throw;
                    retries--;
                    await Task.Delay(100, ct).ConfigureAwait(false);
                }
            }
        }
    }
}
