using DtPipe.Core.Expressions;

namespace DtPipe.Adapters.Common;

/// <summary>The values of the options an adapter hands to an SDK.</summary>
internal static class OptionValues
{
    /// <summary>
    /// What an option's value stands for: <c>${{NAME}}</c>, <c>${{keyring://alias}}</c> and <c>@file</c> resolve
    /// as they do in every other value of a pipeline, so a credential is never typed on the command line. An
    /// option is read once, when its provider is created, which is why the wait is synchronous.
    /// </summary>
    public static string? Resolve(IStringContentResolver? resolver, string? value)
        => resolver is null || string.IsNullOrWhiteSpace(value)
            ? value
            : resolver.ResolveAsync(value).GetAwaiter().GetResult();
}
