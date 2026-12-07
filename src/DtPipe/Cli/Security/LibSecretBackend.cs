using System;
using System.Collections.Generic;
using System.Runtime.InteropServices;
using System.Runtime.Versioning;

namespace DtPipe.Cli.Security;

/// <summary>The Secret Service failed or cannot be reached; the message says what the person can do about it.</summary>
public sealed class KeyringUnavailableException(string message, Exception? inner = null) : InvalidOperationException(message, inner);

/// <summary>
/// The Linux keyring through the system's libsecret, on every architecture: KeySharp's own native library exists for
/// linux-x64 only. Entries keep KeySharp's shape (schema named after the service, no flags, string attributes
/// <c>service</c> and <c>username</c>), so a keyring KeySharp wrote reads back unchanged; a different shape reads as
/// no secret at all. Only the non-variadic <c>…v_sync</c> calls are used: a variadic call through P/Invoke is not
/// portable across ABIs. A read of an entry that does not exist throws, as KeySharp does.
/// </summary>
[SupportedOSPlatform("linux")]
internal sealed class LibSecretBackend : IKeyringBackend
{
    private const string LibSecret = "libsecret-1.so.0";
    private const string LibGlib = "libglib-2.0.so.0";
    private const string ServiceName = "dtpipe";

    // SecretSchema on LP64: name (8), flags (4 + 4 padding), 32 attributes of { name (8), type (4 + 4) }, reserved
    // (4 + 4), seven reserved pointers.
    private const int SchemaSize = 16 + 32 * 16 + 8 + 7 * 8;
    private const int SchemaAttributesOffset = 16;
    private const int AttributeSize = 16;
    private const int SchemaAttributeString = 0;

    // GError: domain (4), code (4), message (8).
    private const int GErrorMessageOffset = 8;

    public string? Get(string userName)
    {
        using var call = new Call(userName);
        var password = secret_password_lookupv_sync(call.Schema, call.Attributes, IntPtr.Zero, out var error);
        ThrowOnError(error, "read");
        if (password == IntPtr.Zero)
            throw new KeyNotFoundException($"The keyring holds no entry '{userName}' for {ServiceName}.");
        try
        {
            return Marshal.PtrToStringUTF8(password);
        }
        finally
        {
            secret_password_free(password);
        }
    }

    public void Set(string userName, string value)
    {
        using var call = new Call(userName);
        var stored = secret_password_storev_sync(call.Schema, call.Attributes, null, $"{ServiceName}/{userName}", value,
            IntPtr.Zero, out var error);
        ThrowOnError(error, "write");
        if (!stored)
            throw new KeyringUnavailableException($"The Secret Service refused to store the {ServiceName} entry '{userName}'.");
    }

    public void Delete(string userName)
    {
        using var call = new Call(userName);
        var removed = secret_password_clearv_sync(call.Schema, call.Attributes, IntPtr.Zero, out var error);
        ThrowOnError(error, "delete");
        if (!removed)
            throw new KeyNotFoundException($"The keyring holds no entry '{userName}' for {ServiceName}.");
    }

    private static void ThrowOnError(IntPtr error, string verb)
    {
        if (error == IntPtr.Zero) return;
        var message = Marshal.PtrToStringUTF8(Marshal.ReadIntPtr(error, GErrorMessageOffset)) ?? "no message";
        g_error_free(error);
        throw new KeyringUnavailableException(
            $"The keyring could not {verb} dtpipe's secrets: {message}. dtpipe secret needs a Secret Service (gnome-keyring, " +
            "KeePassXC) running and unlocked on the D-Bus session bus.");
    }

    /// <summary>The schema and the attribute table of one call, in unmanaged memory, released together.</summary>
    private sealed class Call : IDisposable
    {
        private readonly List<IntPtr> _strings = new();

        public IntPtr Schema { get; }
        public IntPtr Attributes { get; }

        public Call(string userName)
        {
            try
            {
                Schema = Marshal.AllocHGlobal(SchemaSize);
                for (var offset = 0; offset < SchemaSize; offset += IntPtr.Size)
                    Marshal.WriteIntPtr(Schema, offset, IntPtr.Zero);
                Marshal.WriteIntPtr(Schema, 0, Utf8(ServiceName));
                WriteAttribute(0, "service");
                WriteAttribute(1, "username");

                Attributes = Glib.NewStringTable();
                g_hash_table_insert(Attributes, Utf8("service"), Utf8(ServiceName));
                g_hash_table_insert(Attributes, Utf8("username"), Utf8(userName));
            }
            catch (DllNotFoundException ex)
            {
                Dispose();
                throw new KeyringUnavailableException(
                    "dtpipe secret needs libsecret and GLib on Linux (Debian, Ubuntu: apt install libsecret-1-0).", ex);
            }
            catch
            {
                Dispose();
                throw;
            }
        }

        private void WriteAttribute(int index, string name)
        {
            var at = SchemaAttributesOffset + index * AttributeSize;
            Marshal.WriteIntPtr(Schema, at, Utf8(name));
            Marshal.WriteInt32(Schema, at + IntPtr.Size, SchemaAttributeString);
        }

        private IntPtr Utf8(string text)
        {
            var pointer = Marshal.StringToCoTaskMemUTF8(text);
            _strings.Add(pointer);
            return pointer;
        }

        public void Dispose()
        {
            // The table holds the strings without owning them: it goes before them.
            if (Attributes != IntPtr.Zero) g_hash_table_unref(Attributes);
            if (Schema != IntPtr.Zero) Marshal.FreeHGlobal(Schema);
            foreach (var pointer in _strings) Marshal.FreeCoTaskMem(pointer);
            _strings.Clear();
        }
    }

    /// <summary>
    /// A GHashTable keyed by C strings needs g_str_hash and g_str_equal as function pointers, read once. Loading libsecret
    /// here too makes a missing library fail in <see cref="Call"/>, where it is worded, rather than at the first P/Invoke.
    /// </summary>
    private static class Glib
    {
        private static readonly Lazy<(IntPtr Hash, IntPtr Equal)> Functions = new(() =>
        {
            NativeLibrary.Load(LibSecret);
            var glib = NativeLibrary.Load(LibGlib);
            return (NativeLibrary.GetExport(glib, "g_str_hash"), NativeLibrary.GetExport(glib, "g_str_equal"));
        });

        public static IntPtr NewStringTable()
        {
            var (hash, equal) = Functions.Value;
            return g_hash_table_new(hash, equal);
        }
    }

    [DllImport(LibSecret)]
    private static extern IntPtr secret_password_lookupv_sync(IntPtr schema, IntPtr attributes, IntPtr cancellable, out IntPtr error);

    [DllImport(LibSecret)]
    [return: MarshalAs(UnmanagedType.Bool)]
    private static extern bool secret_password_storev_sync(IntPtr schema, IntPtr attributes,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string? collection, [MarshalAs(UnmanagedType.LPUTF8Str)] string label,
        [MarshalAs(UnmanagedType.LPUTF8Str)] string password, IntPtr cancellable, out IntPtr error);

    [DllImport(LibSecret)]
    [return: MarshalAs(UnmanagedType.Bool)]
    private static extern bool secret_password_clearv_sync(IntPtr schema, IntPtr attributes, IntPtr cancellable, out IntPtr error);

    [DllImport(LibSecret)]
    private static extern void secret_password_free(IntPtr password);

    [DllImport(LibGlib)]
    private static extern IntPtr g_hash_table_new(IntPtr hashFunc, IntPtr equalFunc);

    [DllImport(LibGlib)]
    private static extern void g_hash_table_insert(IntPtr table, IntPtr key, IntPtr value);

    [DllImport(LibGlib)]
    private static extern void g_hash_table_unref(IntPtr table);

    [DllImport(LibGlib)]
    private static extern void g_error_free(IntPtr error);
}
