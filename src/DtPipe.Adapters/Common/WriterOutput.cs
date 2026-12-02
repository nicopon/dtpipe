using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;

namespace DtPipe.Adapters.Common;

/// <summary>
/// Target sink abstraction for format writers (Parquet, CSV, JSONL) so encoding stays
/// independent of whether bytes land in a local file, stdout, or a remote object store.
/// </summary>
internal abstract class WriterOutput
{
    public abstract bool IsLocal { get; }

    public abstract string? LocalPath { get; }

    public abstract Stream Open();

    public virtual ValueTask CommitAsync(CancellationToken ct = default) => ValueTask.CompletedTask;

    /// <summary>
    /// Ends an output that is not going to be committed, so that nothing written to its stream afterwards is
    /// sent anywhere. No effect after <see cref="CommitAsync"/>, nor on a local file, which keeps what it holds.
    /// </summary>
    public virtual ValueTask AbandonAsync() => ValueTask.CompletedTask;

    public virtual void Discard() { }

    public static WriterOutput ForLocalFile(
        string outputPath,
        bool createDirectory = true,
        bool requireRedirectedStdio = false,
        string? redirectedStdioError = null,
        string? defaultFileName = null,
        string? defaultExtension = null,
        int bufferSize = 4096,
        FileOptions fileOptions = FileOptions.None)
        => new LocalWriterOutput(
            outputPath,
            createDirectory,
            requireRedirectedStdio,
            redirectedStdioError,
            defaultFileName,
            defaultExtension,
            bufferSize,
            fileOptions);

    private sealed class LocalWriterOutput(
        string outputPath,
        bool createDirectory,
        bool requireRedirectedStdio,
        string? redirectedStdioError,
        string? defaultFileName,
        string? defaultExtension,
        int bufferSize,
        FileOptions fileOptions) : WriterOutput
    {
        private string _resolvedPath = outputPath;
        private bool _createdFile;

        public override bool IsLocal => true;

        public override string? LocalPath => _resolvedPath;

        public override Stream Open()
        {
            if (_resolvedPath == "-")
            {
                if (requireRedirectedStdio && !Console.IsOutputRedirected)
                {
                    throw new InvalidOperationException(
                        redirectedStdioError ?? "Refusing to write binary output to the console.");
                }
                return Console.OpenStandardOutput();
            }

            if (defaultFileName is not null &&
                (Directory.Exists(_resolvedPath) || _resolvedPath.EndsWith("/") || _resolvedPath.EndsWith("\\")))
            {
                _resolvedPath = Path.Combine(_resolvedPath, defaultFileName);
            }
            else if (defaultExtension is not null && !Path.HasExtension(_resolvedPath))
            {
                _resolvedPath += defaultExtension;
            }

            if (createDirectory)
            {
                var directory = Path.GetDirectoryName(_resolvedPath);
                if (!string.IsNullOrEmpty(directory))
                    Directory.CreateDirectory(directory); // no-op if already exists
            }

            Stream stream = fileOptions == FileOptions.None
                ? new FileStream(_resolvedPath, FileMode.Create, FileAccess.Write, FileShare.None)
                : new FileStream(_resolvedPath, FileMode.Create, FileAccess.Write, FileShare.None, bufferSize, fileOptions);
            _createdFile = true;
            return stream;
        }

        public override void Discard()
        {
            if (_createdFile && File.Exists(_resolvedPath))
                File.Delete(_resolvedPath);
        }
    }
}
