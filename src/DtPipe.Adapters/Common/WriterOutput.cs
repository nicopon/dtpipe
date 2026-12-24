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
    /// sent anywhere. No effect after <see cref="CommitAsync"/>. A local file that held nothing keeps what was
    /// written to it; one that held data is left as it was.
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

    /// <summary>
    /// A local file. The target is opened without being emptied, under a lock that refuses a file this pipeline or
    /// another run reads or writes. A target that holds nothing (a new file, a device, a pipe) is written in place. One
    /// that holds data is replaced by a complete file only: the content goes beside it and takes its name in
    /// <see cref="CommitAsync"/>, so a query that opens the target by itself, which the lock does not see, reads it
    /// whole, and a run that fails leaves it as it was.
    /// </summary>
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
        private const string PartialSuffix = ".dtpipe-partial";

        private string _resolvedPath = outputPath;
        private bool _createdFile;
        // Both null when the target is written in place: the target, held for its lock, and the file written beside it.
        private FileStream? _held;
        private FileStream? _beside;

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

            var target = Create(_resolvedPath, FileMode.OpenOrCreate);
            if (!target.CanSeek || target.Length == 0)
            {
                _createdFile = true;
                return target;
            }

            _held = target;
            // Beside the file itself, never beside a link to it, whose name the replacement would take.
            var file = File.ResolveLinkTarget(Path.GetFullPath(_resolvedPath), returnFinalTarget: true)?.FullName ?? _resolvedPath;
            return _beside = Create(file + PartialSuffix, FileMode.Create);
        }

        private FileStream Create(string path, FileMode mode)
            => new(path, mode, FileAccess.Write, FileShare.None, bufferSize, fileOptions);

        public override async ValueTask CommitAsync(CancellationToken ct = default)
        {
            if (_beside is not { } beside) return;
            await beside.DisposeAsync();
            var file = beside.Name[..^PartialSuffix.Length];
            if (!OperatingSystem.IsWindows()) File.SetUnixFileMode(beside.Name, File.GetUnixFileMode(file));
            await _held!.DisposeAsync();
            try { File.Move(beside.Name, file, overwrite: true); }
            catch (IOException)
            {
                // A file mounted by itself in a container cannot be renamed over: it takes the content instead.
                File.Copy(beside.Name, file, overwrite: true);
                File.Delete(beside.Name);
            }
            _beside = null;
        }

        public override async ValueTask AbandonAsync()
        {
            if (_beside is { } beside)
            {
                await beside.DisposeAsync();
                File.Delete(beside.Name);
                _beside = null;
            }
            // Held alone when the file beside it could not be created.
            if (_held is not null) await _held.DisposeAsync();
        }

        public override void Discard()
        {
            if (_createdFile && File.Exists(_resolvedPath))
                File.Delete(_resolvedPath);
        }
    }
}
