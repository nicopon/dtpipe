using System.Text;

namespace DtPipe.Adapters.Common;

/// <summary>An input holds bytes its encoding does not decode.</summary>
internal sealed class UndecodableTextException(string message) : Exception(message);

/// <summary>
/// How every text reader decodes its input. Bytes the encoding does not decode stop the read, naming the line and the
/// option that says the encoding; a framework decoder left to its default hands on U+FFFD instead, a wrong value in code
/// 0. The characters before the fault are handed on first, so a read bounded before it is not refused. A byte order mark
/// says the encoding, whatever the option names.
/// </summary>
internal static class TextDecoding
{
    /// <summary>The text of <paramref name="stream"/>, for a reader that takes characters.</summary>
    public static StreamReader Read(Stream stream, string encoding, string format, string name, int bufferSize = -1, bool leaveOpen = false) =>
        new(stream, new CheckedEncoding(encoding, format, name), detectEncodingFromByteOrderMarks: false, bufferSize, leaveOpen);

    /// <summary>The same text in UTF-8, for a reader that takes bytes. The stream stays its owner's to dispose.</summary>
    public static Stream ReadUtf8(Stream stream, string encoding, string format, string name) =>
        Encoding.CreateTranscodingStream(stream, new CheckedEncoding(encoding, format, name), new UTF8Encoding(false), leaveOpen: true);

    public static UndecodableTextException Refusal(string format, string name, long line, string encoding) =>
        new($"{format} line {line} of {SourceName(name)} holds bytes that are not text in {encoding}. "
            + "Give the encoding the text is written in with '--encoding' (windows-1252, UTF-16…).");

    /// <summary>What a refusal calls the source a reader was given as <paramref name="name"/>.</summary>
    public static string SourceName(string name) => name is "" or "-" ? "the standard input" : name;

    /// <summary>
    /// An encoding by its name. The framework knows a code page (windows-1252, shift_jis) through its provider alone, asked
    /// here rather than registered: a registration counts for the whole process, and is the host's to make.
    /// </summary>
    private static Encoding Of(string name) => CodePagesEncodingProvider.Instance.GetEncoding(name) ?? Encoding.GetEncoding(name);

    // UTF-32 before UTF-16, whose mark opens the other's.
    private static readonly Encoding[] _marked = [Of("utf-8"), Of("utf-32"), Of("utf-32BE"), Of("utf-16"), Of("utf-16BE")];

    /// <summary>An encoding as a <see cref="StreamReader"/> and a transcoding stream take one: only its decoder is asked for.</summary>
    private sealed class CheckedEncoding(string named, string format, string name) : Encoding
    {
        private readonly Encoding _named = Of(named);

        public override Decoder GetDecoder() => new CheckedDecoder(_named, (line, encoding) => Refusal(format, name, line, encoding));

        // The mark may name another encoding than the option, and the bytes held to look for one come out with the next block.
        public override int GetMaxCharCount(int byteCount) => Math.Max(_named.GetMaxCharCount(byteCount), byteCount) + CheckedDecoder.HeadLength;

        public override int GetMaxByteCount(int charCount) => _named.GetMaxByteCount(charCount);
        public override int GetByteCount(char[] chars, int index, int count) => throw new NotSupportedException();
        public override int GetBytes(char[] chars, int charIndex, int charCount, byte[] bytes, int byteIndex) => throw new NotSupportedException();
        public override int GetCharCount(byte[] bytes, int index, int count) => throw new NotSupportedException();
        public override int GetChars(byte[] bytes, int byteIndex, int byteCount, char[] chars, int charIndex) => throw new NotSupportedException();
    }

    private sealed class CheckedDecoder(Encoding named, Func<long, string, Exception> refusal) : Decoder
    {
        /// <summary>The bytes the longest byte order mark takes.</summary>
        public const int HeadLength = 4;

        private readonly byte[] _head = new byte[HeadLength];
        private int _held;
        private readonly FaultMark _fault = new();
        private Encoding _encoding = named;
        private Decoder? _decoder;
        private long _line = 1;
        private bool _stopped;

        public override int GetChars(ReadOnlySpan<byte> bytes, Span<char> chars, bool flush)
        {
            var written = 0;
            if (_decoder is null)
            {
                var taken = Math.Min(HeadLength - _held, bytes.Length);
                bytes[..taken].CopyTo(_head.AsSpan(_held));
                _held += taken;
                bytes = bytes[taken..];
                if (_held < HeadLength && !flush) return 0;

                written = Decode(Unmarked(_head.AsSpan(0, _held)), chars, flush: false);
            }
            if (!_stopped) written += Decode(bytes, chars[written..], flush);

            // Handed on before the refusal, which the next call gives; a flush has no next call.
            return _stopped && (written == 0 || flush) ? throw refusal(_line, _encoding.WebName) : written;
        }

        /// <summary>Opens the decoder the byte order mark names, or the option's, on what follows the mark.</summary>
        private ReadOnlySpan<byte> Unmarked(ReadOnlySpan<byte> head)
        {
            var mark = 0;
            foreach (var marked in _marked)
            {
                if (!head.StartsWith(marked.Preamble)) continue;
                _encoding = marked;
                mark = marked.Preamble.Length;
                break;
            }
            _encoding = (Encoding)_encoding.Clone();
            _encoding.DecoderFallback = _fault;
            _decoder = _encoding.GetDecoder();
            return head[mark..];
        }

        private int Decode(ReadOnlySpan<byte> bytes, Span<char> chars, bool flush)
        {
            var written = _decoder!.GetChars(bytes, chars, flush);
            if (_fault.Met)
            {
                // The decoder went on past the fault: what follows it is left out.
                written = chars[..written].IndexOf(FaultMark.Sign);
                _stopped = true;
            }
            _line += chars[..written].Count('\n');
            return written;
        }

        public override int GetChars(byte[] bytes, int byteIndex, int byteCount, char[] chars, int charIndex) =>
            GetChars(bytes, byteIndex, byteCount, chars, charIndex, flush: false);

        public override int GetChars(byte[] bytes, int byteIndex, int byteCount, char[] chars, int charIndex, bool flush) =>
            GetChars(bytes.AsSpan(byteIndex, byteCount), chars.AsSpan(charIndex), flush);

        public override int GetCharCount(byte[] bytes, int index, int count) => throw new NotSupportedException();
    }

    /// <summary>
    /// What one decoder writes for the bytes it does not decode: a sign, which shows where the first fault stands. The place a
    /// decoder gives its fallback is no help: it is wrong for a character of gb18030 that two blocks share.
    /// </summary>
    private sealed class FaultMark : DecoderFallback
    {
        /// <summary>Unicode's own non-character. One the text holds all the same is no fault: <see cref="Met"/> says if there is one.</summary>
        public const char Sign = '\uFFFF';

        public bool Met { get; private set; }

        public override int MaxCharCount => 1;

        public override DecoderFallbackBuffer CreateFallbackBuffer() => new Buffer(this);

        private sealed class Buffer(FaultMark mark) : DecoderFallbackBuffer
        {
            private int _signs;

            public override bool Fallback(byte[] bytesUnknown, int index)
            {
                mark.Met = true;
                _signs = 1;
                return true;
            }

            public override int Remaining => _signs;

            public override char GetNextChar()
            {
                if (_signs == 0) return '\0';
                _signs = 0;
                return Sign;
            }

            public override bool MovePrevious() => false;
            public override void Reset() => _signs = 0;
        }
    }
}
