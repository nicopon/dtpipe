using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Readers;
using DtPipe.Core.Options;

namespace DtPipe.Adapters.Common;

/// <summary>
/// What the descriptors of the object-storage providers share: a provider's own options stand beside those of
/// the format a location's extension names, and a glob reads as its objects in turn.
/// </summary>
internal static class ObjectStorageDescriptors
{
    /// <param name="providerOptions">The provider's own options type.</param>
    /// <param name="extension">The extension of the location, or null when it is not one of the provider's.</param>
    public static IReadOnlyList<Type> ReaderOptionTypes(Type providerOptions, string? extension)
        => extension is not null && ObjectFormats.TryGet(extension, out var format)
            ? [providerOptions, format.ReaderOptionsType]
            : [providerOptions];

    /// <inheritdoc cref="ReaderOptionTypes"/>
    public static IReadOnlyList<Type> WriterOptionTypes(Type providerOptions, string? extension)
        => extension is not null && ObjectFormats.TryGet(extension, out var format)
            ? [providerOptions, format.WriterOptionsType]
            : [providerOptions];

    /// <summary>
    /// The reader of a location: of its one object, or of every object its glob matches, listed when the reader
    /// opens and read in turn through the format's reader.
    /// </summary>
    /// <param name="format">The format the location's extension names.</param>
    /// <param name="key">The key part of the location.</param>
    /// <param name="hasGlob">Whether <paramref name="key"/> is a pattern.</param>
    /// <param name="open">The input of one object.</param>
    /// <param name="list">The keys the pattern matches, in the order to read them.</param>
    /// <param name="registry">The run's options, for the format's reader.</param>
    /// <param name="serviceProvider">Services of the format's reader.</param>
    public static IStreamReader OpenReader(
        ObjectFormat format,
        string key,
        bool hasGlob,
        Func<string, ReaderInput> open,
        Func<CancellationToken, Task<IReadOnlyList<string>>> list,
        OptionsRegistry registry,
        IServiceProvider serviceProvider)
    {
        IStreamReader OpenSingle(string objectKey)
            => format.OpenReader(open(objectKey), objectKey, registry, serviceProvider);

        if (!hasGlob) return OpenSingle(key);

        return format.IsColumnar
            ? new ConcatenatedColumnarStreamReader(list, OpenSingle)
            : new ConcatenatedStreamReader(list, OpenSingle);
    }
}
