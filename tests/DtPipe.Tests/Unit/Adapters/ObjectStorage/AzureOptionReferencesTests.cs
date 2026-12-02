using System;
using System.Collections.Generic;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using DtPipe.Adapters.Azure;
using DtPipe.Core.Expressions;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.ObjectStorage;

public class AzureOptionReferencesTests
{
    private sealed class MapResolver(Dictionary<string, string> values) : IStringContentResolver
    {
        public Task<string?> ResolveAsync(string? value, CancellationToken ct = default)
            => Task.FromResult(value is null
                ? null
                : Regex.Replace(value, @"\$\{\{([^}]+)\}\}", m => values[m.Groups[1].Value]));
    }

    [Fact]
    public void References_In_The_Options_Resolve_Before_The_Client_Is_Built_And_Their_Values_Are_Redacted()
    {
        var resolver = new MapResolver(new() { ["name"] = "account", ["key"] = "QUtFWQ==", ["sas"] = "sv=1&sig=SIGSENTINEL" });
        var options = new AzureReaderOptions { AccountName = "${{name}}", AccountKey = "${{key}}", SasToken = "${{sas}}" };

        var resolved = AzureBlobClientFactory.ResolveReferences(options, resolver);
        var client = AzureBlobClientFactory.Resolve(options, resolver: resolver);

        Assert.Equal(("account", "QUtFWQ==", "sv=1&sig=SIGSENTINEL"), (resolved.AccountName, resolved.AccountKey, resolved.SasToken));
        Assert.Equal("failed *** and ***", client.Redact("failed QUtFWQ== and SIGSENTINEL"));
        Assert.Equal("${{key}}", options.AccountKey);
    }
}
