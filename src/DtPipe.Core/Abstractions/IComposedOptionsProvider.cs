using System;
using System.Collections.Generic;

namespace DtPipe.Core.Abstractions;

/// <summary>
/// Implemented by a transport provider (descriptor or factory) whose active options compose
/// secondary option sets selected from the connection string (for example, format-specific
/// reader/writer options determined by file extension).
/// </summary>
public interface IComposedOptionsProvider
{
    /// <summary>
    /// Every secondary options type this provider may compose across all supported targets.
    /// Used for help generation and template validation when the endpoint is not concrete yet.
    /// </summary>
    IReadOnlyList<Type> PossibleAdditionalOptionTypes { get; }

    /// <summary>
    /// Returns the secondary option types that apply to <paramref name="connectionString"/>.
    /// </summary>
    IReadOnlyList<Type> GetAdditionalOptionTypes(string? connectionString);

    /// <summary>
    /// Returns <paramref name="factory"/>'s primary <see cref="IComponentDescriptor.OptionsType"/>
    /// followed by any distinct additional option types for <paramref name="connectionString"/>.
    /// </summary>
    public static IReadOnlyList<Type> GetAllOptionTypes(IDataFactory factory, string? connectionString)
    {
        if (factory is not IComposedOptionsProvider composed)
        {
            return [factory.OptionsType];
        }

        var extra = composed.GetAdditionalOptionTypes(connectionString);
        if (extra.Count == 0)
        {
            return [factory.OptionsType];
        }

        var list = new List<Type>(1 + extra.Count) { factory.OptionsType };
        foreach (var type in extra)
        {
            if (!list.Contains(type))
            {
                list.Add(type);
            }
        }
        return list;
    }
}
