using System;
using System.Collections.Generic;

namespace DtPipe.Adapters.Common;

/// <summary>
/// What the descriptors of the object-storage providers share: a provider's own options stand beside those of
/// the format a location's extension names.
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
}
