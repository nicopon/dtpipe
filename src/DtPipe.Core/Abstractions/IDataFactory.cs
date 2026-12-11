namespace DtPipe.Core.Abstractions;

using System;
using System.Collections.Generic;
using DtPipe.Core.Abstractions.Dag;

/// <summary>
/// Base factory interface for data components (Readers/Writers) that can be selected via connection string.
/// </summary>
public interface IDataFactory : IComponentDescriptor
{

    /// <summary>
    /// Indicates if this provider supports standard input/output pipes (-).
    /// Default is false.
    /// </summary>
    bool SupportsStdio => false;

    /// <summary>
    /// When non-null, this factory transports data over internal memory channels of
    /// the given kind. Lets typed endpoint routing select the transport without
    /// adapter-identity string comparisons.
    /// </summary>
    InternalChannelKind? CapabilityKind => null;

    /// <summary>
    /// Determines if this factory can handle the given connection string or file path as a fallback.
    /// <para>
    /// <b>WARNING:</b> This method receives the RAW, unparsed connection string directly from the user
    /// (e.g. <c>--output "dirty:Host=..."</c>).
    /// It is NOT stripped of any prefixes if the prefix didn't match the <see cref="IComponentDescriptor.ComponentName"/>.
    /// Because of this, implementations SHOULD NOT check for their own prefixes here,
    /// as it would lead to passing dirty/unstripped connection strings to ADO.NET providers.
    /// Instead, <c>CanHandle</c> should only test for file extensions (e.g. <c>.csv</c>)
    /// or database-specific keywords (e.g. <c>Data Source=</c>, <c>Host=</c>).
    /// </para>
    /// </summary>
    bool CanHandle(string connectionString);

    /// <summary>
    /// The option types bound for <paramref name="connectionString"/>: <see cref="IComponentDescriptor.OptionsType"/>
    /// first, then the options of whatever the connection resolves to (a transport provider
    /// binds those of its file format), each type once.
    /// </summary>
    IReadOnlyList<Type> OptionTypesFor(string? connectionString) => [OptionsType];

    /// <summary>
    /// The option types of <see cref="OptionTypesFor"/> that this component borrows from another provider, and that a job may
    /// therefore also set in that provider's own provider-options block (<c>azure:</c>, <c>azure-writer:</c>), beside this
    /// component's block, which wins a key both carry: a Delta table in Azure takes the Azure provider's credentials. Empty for
    /// most components, and for a transport whose secondary options (its file format) are set in its own block only.
    /// </summary>
    IReadOnlyList<Type> BorrowedOptionTypesFor(string? connectionString) => [];

    /// <summary>
    /// Every option type this factory may bind for any connection: help, the flag catalogue and
    /// the validation of a connection that is still a template read it.
    /// </summary>
    IReadOnlyList<Type> AllOptionTypes => [OptionsType];
}
